"""The relink pass's plan: the link each kind of row gets, the cursor a pass leaves, and
the worker's place in the registry."""

from __future__ import annotations

import asyncio
import json
import re
from dataclasses import replace
from datetime import datetime
from typing import Any

import pytest

from server.core.errors import BackendTimeoutError
from server.memory.app import graph_support
from server.memory.domain import graph_relink as plan
from server.memory.domain import triples_follow_rows as tfr
from server.memory.domain.graph_relink import Candidate, Cursor, PairLink
from server.workers import pass_context, status_store

ROW_ID = "7f4d7a5e-3a0e-4c53-9c0c-1f6d2b9d2a11"
JAZZ = ("user", "like", "jazz")
ROCK = ("user", "like", "rock")
SHA = "a" * 64


def _key(memory_key: str = "k") -> tfr.SortKey:
    return tfr.SortKey("bot", "u1", "s1", memory_key)


KEY = _key()


def _row(memory_id: str, fact: tuple[str, ...], key: str = "k") -> Candidate:
    return Candidate(memory_id, _key(key), SHA, fact)


def test_a_triple_its_row_holds_is_linked_at_the_rows_value_as_the_plane_links_it() -> None:
    # Fails when a held triple is linked as one the row's extractor stated: the row
    # would then read as linked, and hold none of the triples a later page names.
    links = plan.key_triple_links([_row("m1", JAZZ)], {JAZZ: {"m1"}})
    assert links == [tfr.RowLink("m1", SHA, KEY, JAZZ, True)]


def test_a_triple_its_row_does_not_hold_is_linked_at_no_value() -> None:
    # Fails when a triple another row holds, or no row does, is linked at this row's
    # current value, or as a link the triple plane wrote for the row.
    links = plan.key_triple_links([_row("m1", JAZZ), _row("m1", ROCK)], {JAZZ: {"m2"}})
    assert links == [
        tfr.RowLink("m1", "", KEY, JAZZ, False),
        tfr.RowLink("m1", "", KEY, ROCK, False),
    ]


def test_a_row_linked_at_another_value_is_linked_only_for_what_it_holds_by_its_key() -> None:
    # Fails when a triple the row dropped is linked at its current value.
    links = plan.held_triple_links([_row("m1", JAZZ), _row("m1", ROCK)], {JAZZ: {"m1"}})
    assert links == [tfr.RowLink("m1", SHA, KEY, JAZZ, True)]


def test_a_pair_is_linked_at_the_rows_value_only_when_the_row_holds_it() -> None:
    # Fails when a pair the row does not hold is linked at its value, or a held one at
    # no value.
    held = {("m1", "alice", "bob")}
    links = plan.key_pair_links([_row("m1", ("alice", "bob")), _row("m2", ("alice", "bob"))], held)
    assert links == [
        PairLink("m1", SHA, KEY, ("alice", "bob")),
        PairLink("m2", "", KEY, ("alice", "bob")),
    ]


def test_a_pair_linked_at_another_value_is_linked_only_when_the_row_names_both() -> None:
    # Fails when a pair one of whose entities the row no longer names, or a pair of a
    # row that stores no entity, is linked at the row's current value.
    candidates = [
        _row("m1", ("alice", "bob")),
        _row("m1", ("alice", "paris")),
        _row("m2", ("alice", "bob")),
    ]
    links = plan.declared_pair_links(candidates, {"m1": ["alice", "bob"], "m2": []})
    assert links == [PairLink("m1", SHA, KEY, ("alice", "bob"))]


def test_a_planned_link_carries_the_sort_key_of_the_row_it_was_read_from() -> None:
    # Fails when a link the pass plans names another row's key, or none: a read by key
    # would find no row behind it.
    row = Candidate("m1", tfr.SortKey("bot", "u9", "s9", "k9"), SHA, ("alice", "bob"))
    (pair,) = plan.key_pair_links([row], {("m1", "alice", "bob")})
    (declared,) = plan.declared_pair_links([row], {"m1": ["alice", "bob"]})
    triple = Candidate("m1", row.key, SHA, JAZZ)
    (kept,) = plan.key_triple_links([triple], {JAZZ: {"m1"}})
    (held,) = plan.held_triple_links([triple], {JAZZ: {"m1"}})
    assert {pair.key, declared.key, kept.key, held.key} == {row.key}


def test_a_page_that_reads_every_row_of_its_key_links_is_not_cut() -> None:
    rows = [_row("m1", JAZZ, "k1"), _row("m2", JAZZ, "k1"), _row("m3", ROCK, "k2")]
    assert plan.whole_key_links(rows, 3) == (rows, None)
    assert plan.whole_key_links([], 3) == ([], None)


def test_a_page_ends_between_two_key_links() -> None:
    # Fails when a page judges some rows of a key link and leaves the others to the
    # next page: the links the first page wrote would change how the others are judged.
    rows = [
        _row("m1", JAZZ, "k1"),
        _row("m2", ROCK, "k2"),
        _row("m3", ROCK, "k2"),  # one more than the page: its key link is cut
    ]
    kept, after = plan.whole_key_links(rows, 2)
    assert kept == rows[:1]
    assert after == (*JAZZ, "k1", "")  # the next page starts after the last whole key link


def test_a_key_link_with_more_rows_than_a_page_is_read_a_page_at_a_time() -> None:
    # Fails when a key more rows share than a page holds stops the leg, or gives one
    # page all of its rows.
    rows = [_row("m1", JAZZ, "k1"), _row("m2", JAZZ, "k1"), _row("m3", JAZZ, "k1")]
    kept, after = plan.whole_key_links(rows, 2)
    assert kept == rows[:2]
    assert after == (*JAZZ, "k1", "m2")  # the rest of the key link, after its last row read


def test_the_rows_to_complete_are_those_holding_a_pair() -> None:
    held = {("m1", "alice", "bob")}
    candidates = [_row("m1", ("alice", "bob")), _row("m2", ("alice", "cara"))]
    assert plan.rows_to_complete(candidates, held) == {"m1"}


def test_an_insert_never_cuts_a_rows_links() -> None:
    # Fails when two links of one row land in two inserts: between them the row reads
    # as linked and holds only the first.
    links = [PairLink(m, SHA, KEY, ("a", str(i))) for m in ("m1", "m2", "m3") for i in range(3)]
    cut = plan.batches(links, 2)
    assert [[link.memory_id for link in batch] for batch in cut] == [
        ["m1"] * 3,
        ["m2"] * 3,
        ["m3"] * 3,
    ]
    assert plan.batches(links, 100) == [links] and plan.batches([], 2) == []


@pytest.mark.parametrize(
    "cursor",
    [
        Cursor(),
        Cursor(2),
        Cursor(0, "acme", "team"),
        Cursor(0, "acme", "team", plan.PAIR_KEYS, ("alice", "bob", "k1")),
        Cursor(1, "acme", "team", plan.CARRIED, ("7f4d7a5e-3a0e-4c53-9c0c-1f6d2b9d2a11",)),
        Cursor(0, "acme", "team", plan.TRIPLE_KEYS, ("é", 'a"b', "c,d", "k")),
        Cursor(0, "acme", "team", plan.TRIPLE_KEYS, ("user", "like", "jazz", "k", "")),
        Cursor(1, "acme", "team", plan.KEPT, ("bot", "u1", "s1", "k")),
        Cursor(2, "acme", "team", plan.DECLARED, (), "2031-05-01T10:00:00", "2031-05-01T08:00:00"),
        Cursor(3, since="2031-05-01T10:00:00"),
        Cursor(3, since="2031-05-01T10:00:00", keyed=2),
        Cursor(4, "acme", "team", plan.TRIPLE_LINK_KEYS, (ROW_ID,), keyed=1),
        Cursor(0, "acme", "team", plan.PAIR_LINK_KEYS, (ROW_ID,)),
        Cursor(5, "acme", "team", plan.CARRIED, since="2031-05-01T08:00:00", orgs_since=7),
        Cursor(6, began="2031-05-01T10:00:00", keyed=1, orgs_began=9, orgs_since=7),
    ],
)
def test_a_cursor_is_read_back_as_it_was_stored(cursor: Cursor) -> None:
    text = cursor.text()
    assert text and len(text) <= plan.MAX_CURSOR
    assert Cursor.parse(text) == cursor


def test_a_key_too_long_to_store_restarts_its_leg_and_keeps_the_namespace() -> None:
    # Fails when a long key cuts the cursor in the store, which would read as no cursor
    # and send the sweep back to its first namespace.
    cursor = Cursor(0, "acme", "team", plan.PAIR_KEYS, ("x" * 600, "y", "k"))
    text = cursor.text()
    assert len(text) <= plan.MAX_CURSOR
    assert Cursor.parse(text) == Cursor(0, "acme", "team", plan.PAIR_KEYS)
    # The sweep's times stay when the namespace itself is too long to store.
    lost = Cursor(1, "o" * 600, "team", began="2031-05-01T10:00:00", since="2031-05-01T08:00:00")
    assert Cursor.parse(lost.text()) == Cursor(
        1, began="2031-05-01T10:00:00", since="2031-05-01T08:00:00"
    )
    # A namespace too long to store leaves the org: the pass starts at its first one.
    assert Cursor.parse(Cursor(1, "acme", "n" * 600, keyed=1).text()) == Cursor(1, "acme", keyed=1)


def _stored_before(cursor: Cursor) -> str:
    """`cursor` as the build before this one stores it: seven elements, no `keyed`."""
    return json.dumps(json.loads(cursor.text())[:7])


@pytest.mark.parametrize(
    "stored",
    [
        Cursor(3, since="2031-05-01T10:00:00"),
        Cursor(
            3, "acme", "team", plan.CARRIED, (ROW_ID,), "2031-05-02T10:00:00", "2031-05-01T10:00:00"
        ),
    ],
)
def test_a_cursor_without_keyed_is_the_start_of_a_sweep_with_nothing_passed(stored: Cursor) -> None:
    # Fails when a cursor written before a sweep keyed links reads as past a
    # namespace: its links have no key, so every walk there would read empty.
    read = Cursor.parse(_stored_before(stored))
    assert read == Cursor(3, since="2031-05-01T10:00:00")
    assert read.keyed == 0 and not read.passed("acme", "a") and not read.passed("", "")


def test_the_stored_cursor_keeps_the_form_of_the_build_before_in_its_first_eight() -> None:
    # Fails when the registry seqs move an element the build before reads by position:
    # it would read another sweep count, time, namespace or `keyed`.
    cursor = Cursor(
        2,
        "acme",
        "team",
        plan.KEPT,
        ("bot", "u1", "s1", "k"),
        "2031-05-02T10:00:00",
        "2031-05-01T10:00:00",
        1,
    )
    parts = json.loads(cursor.text())
    assert parts[:7] == [
        2,
        "2031-05-02T10:00:00",
        "2031-05-01T10:00:00",
        "acme",
        "team",
        plan.KEPT,
        ["bot", "u1", "s1", "k"],
    ]
    assert parts[7:] == [1, 0, 0]
    # Every stored form has the ten, the ones cut to fit too.
    for long in (Cursor(1, "acme", "team", plan.KEPT, ("x" * 600,)), Cursor(1, "o" * 600)):
        assert len(json.loads(long.text())) == 10
        assert json.loads(replace(long, orgs_began=9, orgs_since=7).text())[7:] == [0, 9, 7]


@pytest.mark.parametrize("leg", [plan.TRIPLE_LINK_KEYS, plan.PAIR_LINK_KEYS])
def test_a_key_legs_place_is_no_place_inside_a_leg_of_the_build_before(leg: str) -> None:
    # The build before reads an unknown leg as `triple_keys` and keeps its place, and
    # five elements are a place inside that leg: it would skip the key links before it.
    assert plan.LEGS.index(leg) < plan.LEGS.index(plan.TRIPLE_KEYS)
    parts = json.loads(Cursor(0, "acme", "team", leg, (ROW_ID,)).text())
    assert parts[5] == leg and len(parts[6]) < 5


def test_the_stored_cursor_is_as_wide_as_the_status_row_keeps() -> None:
    # Fails when the stored width shrinks: the cursor would be cut in the store, read
    # back as none, and the count of finished sweeps would return to 0.
    assert plan.MAX_CURSOR == pass_context.MAX_CURSOR == status_store._CURSOR_LIMIT


def test_a_first_sweep_reads_every_row_and_a_later_one_those_written_since() -> None:
    # Fails when a first sweep skips rows by their time, or a later sweep reads from
    # the time it began itself, which would miss a row written while it ran.
    assert Cursor().written_since() is None
    assert Cursor(0, began="2031-05-01T10:00:00").written_since() is None
    later = Cursor(1, began="2031-05-01T10:00:00", since="2031-05-01T08:00:00")
    assert later.written_since() == datetime(2031, 5, 1, 7, 55)
    assert Cursor(1, since="not a time").written_since() is None


@pytest.mark.parametrize("text", ["", "not json", "{}", "[]", '["a"]', '[0, "acme"]', "[-3]"])
def test_a_cursor_this_pass_did_not_write_starts_a_first_sweep(text: str) -> None:
    assert Cursor.parse(text).sweeps == 0
    assert not Cursor.parse(text).passed("acme", "team")


def test_a_namespace_is_passed_once_the_sweep_is_in_a_later_one() -> None:
    at = Cursor(0, "acme", "team", plan.CARRIED)
    assert at.passed("acme", "a-team") and at.passed("aardvark", "zoo")
    # The namespace the sweep is in, and those after it, are not.
    assert not at.passed("acme", "team") and not at.passed("acme", "team2")
    assert not at.passed("zeta", "a")
    assert Cursor(keyed=1).passed("zeta", "a")
    # Sweeps finished before links were keyed open no namespace.
    assert not Cursor(3).passed("zeta", "a")


@pytest.mark.relink_cursor
async def test_the_gate_never_moves_back(monkeypatch: pytest.MonkeyPatch) -> None:
    # Fails when a lost or older cursor row closes a namespace's gate again.
    stored = [[Cursor(0, "acme", "team").text()], [], [Cursor(0, "acme", "a").text()]]

    async def cursor_rows(worker: str, **_: object) -> list[str]:
        assert worker == plan.WORKER
        return stored.pop(0)

    monkeypatch.setattr(status_store, "read_resume_cursors", cursor_rows)
    monkeypatch.setattr(graph_support, "_REFRESH_SECONDS", 0.0)
    assert await graph_support.applies("acme", "b")
    assert not await graph_support.applies("acme", "zoo")  # reads the lost row
    assert not await graph_support.applies("acme", "zoo")  # reads the older row
    assert await graph_support.applies("acme", "b") and not stored


@pytest.mark.relink_cursor
async def test_a_stale_row_newer_than_a_further_one_does_not_move_the_gate_back(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # A pass cancelled at a lease handover writes its row when it stops, after the new
    # holder wrote a later place. Fails when the gate takes the newest row alone: a
    # process started then reads the namespaces between the two as before the sweep.
    stale, further = Cursor(0, "acme", "b").text(), Cursor(0, "acme", "team").text()

    async def cursor_rows(worker: str, **_: object) -> list[str]:
        return [stale, further]  # newest first

    monkeypatch.setattr(status_store, "read_resume_cursors", cursor_rows)
    assert plan.furthest([stale, further]) == further
    assert await graph_support.applies("acme", "c")
    # A finished key sweep is further than any place inside the sweep before it.
    done = Cursor(1, keyed=1).text()
    assert plan.furthest([further, done, stale]) == done
    assert plan.furthest([]) == ""


@pytest.mark.relink_cursor
async def test_a_cursor_that_cannot_be_read_raises_and_is_read_again_by_the_next_call(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # Fails when a failed read answers as before the sweep, or is trusted for the
    # refresh period: a swept namespace would follow every open pair meanwhile.
    reads: list[str] = []

    async def cursor_rows(worker: str, **_: object) -> list[str]:
        reads.append(worker)
        if len(reads) == 1:
            raise ConnectionError("cursor unread")
        return [Cursor(1, keyed=1).text()]

    monkeypatch.setattr(status_store, "read_resume_cursors", cursor_rows)
    with pytest.raises(ConnectionError, match="cursor unread"):
        await graph_support.applies("acme", "team")
    # The refresh period has not passed: only a read that answered starts it.
    assert await graph_support.applies("acme", "team")
    assert reads == [plan.WORKER, plan.WORKER]


async def test_the_cursor_read_raises_where_a_loops_read_starts_afresh() -> None:
    # Fails when the read a graph read's switch and the relink pass use swallows a
    # store that cannot answer, or when a worker's loop stops starting afresh on one.
    class _Down:
        async def query_one(self, sql: str, params: dict[str, Any]) -> dict[str, Any]:
            raise ConnectionError("store down")

    class _Stored:
        async def query_one(self, sql: str, params: dict[str, Any]) -> dict[str, Any]:
            assert sql == status_store.RESUME_CURSOR_SQL and params == {"worker": plan.WORKER}
            return {"cursor": Cursor(2).text()}

    with pytest.raises(ConnectionError, match="store down"):
        await status_store.read_resume_cursor(plan.WORKER, ch=_Down())
    assert await status_store.resume_cursor(plan.WORKER, ch=_Down()) == ""
    for read in (status_store.read_resume_cursor, status_store.resume_cursor):
        assert await read(plan.WORKER, ch=_Stored()) == Cursor(2).text()


async def test_the_read_of_the_newest_cursors_is_one_statement_and_raises() -> None:
    # Fails when the gate's read swallows a store that cannot answer, reads more than
    # once, or stops bounding its wait as the read of one cursor does.
    class _Down:
        async def query_all(self, sql: str, params: dict[str, Any]) -> list[dict[str, Any]]:
            raise ConnectionError("store down")

    class _Stored:
        calls = 0

        async def query_all(self, sql: str, params: dict[str, Any]) -> list[dict[str, Any]]:
            assert sql == status_store.RESUME_CURSORS_SQL and params == {"worker": plan.WORKER}
            _Stored.calls += 1
            return [{"cursor": Cursor(2).text()}, {"cursor": Cursor(1, "acme", "team").text()}]

    class _SlowRows:
        async def query_all(self, sql: str, params: dict[str, Any]) -> list[dict[str, Any]]:
            await asyncio.sleep(5.0)
            return []

    with pytest.raises(ConnectionError, match="store down"):
        await status_store.read_resume_cursors(plan.WORKER, ch=_Down())
    assert await status_store.read_resume_cursors(plan.WORKER, ch=_Stored()) == [
        Cursor(2).text(),
        Cursor(1, "acme", "team").text(),
    ]
    assert _Stored.calls == 1
    assert f"LIMIT {status_store._CURSOR_ROWS}" in status_store.RESUME_CURSORS_SQL
    assert "ORDER BY version DESC" in status_store.RESUME_CURSORS_SQL
    with pytest.raises(BackendTimeoutError):
        await status_store.read_resume_cursors(plan.WORKER, ch=_SlowRows(), timeout_s=0.01)


class _Slow:
    """A store whose cursor read does not answer in the time a test gives it."""

    async def query_one(self, sql: str, params: dict[str, Any]) -> dict[str, Any]:
        await asyncio.sleep(5.0)
        return {"cursor": Cursor(2).text()}


async def test_a_cursor_read_past_its_bound_raises_the_stores_timeout() -> None:
    # Fails when the bound of the read raises the builtin `TimeoutError`: a walk would
    # answer 500 where a statement past its deadline answers 504, and the supervisor
    # would take the relink pass for one cut at its deadline.
    with pytest.raises(BackendTimeoutError) as late:
        await status_store.read_resume_cursor(plan.WORKER, ch=_Slow(), timeout_s=0.01)
    assert not isinstance(late.value, TimeoutError)
    assert late.value.to_detail() == {
        "code": "BACKEND_TIMEOUT",
        "message": f"the cursor of {plan.WORKER} was not read in 0.01 s",
        "statement_class": "read",
        "timeout_s": 0.01,
    }
    # The read a worker's loop makes still starts afresh on it.
    assert await status_store.resume_cursor(plan.WORKER, ch=_Slow(), timeout_s=0.01) == ""


async def test_a_cursor_read_cut_from_outside_is_not_the_stores_timeout() -> None:
    # Fails when a deadline around the read, a cancelled task or a timeout the read
    # itself raised is reported as the read's own bound.
    with pytest.raises(TimeoutError) as outer:
        async with asyncio.timeout(0.01):
            await status_store.read_resume_cursor(plan.WORKER, ch=_Slow(), timeout_s=5.0)
    assert not isinstance(outer.value, BackendTimeoutError)

    reading = asyncio.ensure_future(
        status_store.read_resume_cursor(plan.WORKER, ch=_Slow(), timeout_s=5.0)
    )
    await asyncio.sleep(0.01)
    reading.cancel()
    with pytest.raises(asyncio.CancelledError):
        await reading

    class _TimesOut:
        async def query_one(self, sql: str, params: dict[str, Any]) -> dict[str, Any]:
            raise TimeoutError("the connection timed out")

    with pytest.raises(TimeoutError, match="the connection timed out"):
        await status_store.read_resume_cursor(plan.WORKER, ch=_TimesOut(), timeout_s=5.0)


def test_the_worker_is_always_on_at_its_interval(monkeypatch: pytest.MonkeyPatch) -> None:
    # Fails when the worker leaves the registry, gains a switch that defaults off, or
    # stops reading its interval setting.
    from server.settings import settings
    from server.workers import registry

    monkeypatch.setattr(settings, "graph_relink_interval_s", 120)
    (spec,) = [s for s in registry.enabled_workers() if s.name == plan.WORKER]
    # A pass that stopped inside a sweep is followed soon; a finished sweep waits the
    # setting.
    assert spec.idle_interval_seconds == 120
    assert spec.interval_seconds < 120
    assert spec.first_pass_due is not None
    assert registry.worker_meta()[plan.WORKER]["enabled"] is True


class _Store:
    """The relink pass's reads over one namespace: `unlinked` triples its key links name
    and no row link does, `unkeyed` triple links without their row's key of which the
    fill leaves `left`, nothing else to link, no org whose registry row changed, and
    `stored`, the cursor the worker's status row holds."""

    def __init__(
        self, monkeypatch: pytest.MonkeyPatch, unlinked: list[Candidate], *, stored: str = ""
    ) -> None:
        from server.core import org_registry
        from server.memory.app import graph_relink, triple_follow, triple_projections
        from server.memory.store import graph_relink as store

        self.unlinked = {store.TRIPLES: unlinked, store.PAIRS: []}
        self.linked: list[tfr.RowLink] = []
        self.stored = stored
        self.cursor_reads = 0
        self.unkeyed = self.left = 0
        self.fills: list[tuple[str, str]] = []
        monkeypatch.setattr(status_store, "read_resume_cursors", self.read_resume_cursors)
        monkeypatch.setattr(store, "key_slice", self.key_slice)
        monkeypatch.setattr(store, "key_links", self.key_links)
        monkeypatch.setattr(store, "namespaces_from", self.namespaces_from)
        monkeypatch.setattr(store, "unlinked_page", self.unlinked_page)
        monkeypatch.setattr(store, "rows_linking_another_value", self.no_page)
        monkeypatch.setattr(store, "retired_page", self.no_retired)
        monkeypatch.setattr(store, "triple_links_of", self.none)
        monkeypatch.setattr(triple_follow, "kept_links", self.none)
        monkeypatch.setattr(graph_relink, "_triples_held_by_key", self.held)
        monkeypatch.setattr(triple_projections, "link_rows", self.link_rows)
        monkeypatch.setattr(org_registry, "changed_since", self.none)

    async def read_resume_cursors(self, worker: str, **_: Any) -> list[str]:
        assert worker == plan.WORKER
        self.cursor_reads += 1
        return [self.stored] if self.stored else []

    async def key_slice(
        self, ch: Any, tables: Any, *, after: str, limit: int = 0, last: str = "", **_: Any
    ) -> Any:
        from server.memory.store.graph_relink import TRIPLES, KeySlice

        if after or tables is not TRIPLES or not self.unkeyed:
            return KeySlice("", 0)  # one slice holds the namespace's triple links
        return KeySlice(ROW_ID, self.left if last else self.unkeyed)

    async def key_links(self, ch: Any, tables: Any, *, after: str, last: str, **_: Any) -> None:
        self.fills.append((after, last))

    async def namespaces_from(self, ch: Any, *, org: str, namespace: str, limit: int) -> list:
        return [n for n in [("acme", "team")] if n >= (org, namespace)][:limit]

    async def unlinked_page(self, ch: Any, tables: Any, **_: Any) -> Any:
        from server.memory.store.graph_relink import Page

        return Page(False, (), self.unlinked[tables])

    async def no_page(self, *a: Any, **k: Any) -> Any:
        from server.memory.store.graph_relink import Page

        return Page(False, (), [])

    async def no_retired(self, *a: Any, **k: Any) -> Any:
        from server.memory.store.graph_relink import Retired

        return Retired(False, (), [])

    async def none(self, *a: Any, **k: Any) -> list:
        return []

    async def held(self, ch: Any, at: Cursor, candidates: list[Candidate]) -> dict:
        return {}

    async def link_rows(self, scope: Any, links: list[tfr.RowLink], *, ch: Any) -> None:
        self.linked += links


def _deadline(monkeypatch: pytest.MonkeyPatch, seconds: float) -> None:
    from server.workers import registry

    monkeypatch.setattr(registry, "pass_deadline_seconds", lambda name: seconds)


async def test_a_pass_stopped_at_its_budget_stores_where_it_stopped(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # Fails when a pass cut at its budget leaves the cursor of its last full page, or
    # none: the next pass would start at the first namespace again.
    from server.memory.workers import graph_relink as worker

    _Store(monkeypatch, [_row("m1", JAZZ)])
    _deadline(monkeypatch, 0.0)
    ctx = pass_context.begin(plan.WORKER)
    try:
        outcome = await worker.run_pass(ch=object())
    finally:
        pass_context.clear()

    stopped = Cursor.parse(ctx.cursor)
    assert (stopped.sweeps, stopped.org, stopped.namespace) == (0, "acme", "team")
    assert stopped.began and not ctx.idle
    assert (outcome["items_planned"], outcome["swept"]) == (0, False)


async def test_the_gauge_reads_the_facts_a_pass_found_unlinked(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # The gauge is `items_planned` of the worker's last status row, which the
    # supervisor fills from the pass's outcome. Fails when the outcome stops stating
    # the facts found under that key, or a pass that found none is not `idle` (the
    # gauge reads rows whose status is ok, idle or partial).
    from server.memory.workers import graph_relink as worker

    store = _Store(monkeypatch, [_row("m1", JAZZ), _row("m2", ROCK)])
    _deadline(monkeypatch, 900.0)
    ctx = pass_context.begin(plan.WORKER)
    try:
        outcome = await worker.run_pass(ch=object())
        assert status_store.counts(outcome) == (2, 2, 2) and len(store.linked) == 2
        assert status_store.classify(success=True, outcome=outcome) == "ok"
        # A finished sweep waits the long interval, and its cursor starts the next.
        after = Cursor.parse(ctx.cursor)
        assert ctx.idle and (after.sweeps, after.org, after.began) == (1, "", "")
        assert after.since and after.keyed == 1

        # The pass after one that linked everything finds nothing.
        store.unlinked = dict.fromkeys(store.unlinked, [])
        ctx = pass_context.begin(plan.WORKER, resume_cursor=ctx.cursor)
        outcome = await worker.run_pass(ch=object())
    finally:
        pass_context.clear()
    assert status_store.counts(outcome)[0] == 0
    assert status_store.classify(success=True, outcome=outcome) == "idle"
    assert Cursor.parse(ctx.cursor).sweeps == 2
    # Only the first pass, handed no cursor, read the stored one.
    assert store.cursor_reads == 1


async def test_the_gauge_adds_the_links_a_pass_keyed_and_not_those_it_left(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    # Fails when a link the pass gave its row's key is not counted on the gauge, when a
    # link it left (its row is gone) is, or when the links left are not logged.
    from server.memory.workers import graph_relink as worker

    store = _Store(monkeypatch, [_row("m1", JAZZ)])
    store.unkeyed, store.left = 5, 2
    _deadline(monkeypatch, 900.0)
    ctx = pass_context.begin(plan.WORKER)
    try:
        with caplog.at_level("INFO", logger=worker.__name__):
            outcome = await worker.run_pass(ch=object())
        # One fact linked and three links keyed; the fill ran once, over the slice read.
        assert status_store.counts(outcome) == (4, 4, 4)
        assert store.fills == [("", ROW_ID)]
        assert "2 links left without a key" in caplog.text
        assert (outcome["keyed"], Cursor.parse(ctx.cursor).keyed) == (1, 1)

        # A sweep that finds the two it left again keys nothing and reads 0.
        store.unkeyed, store.unlinked = 2, dict.fromkeys(store.unlinked, [])
        ctx = pass_context.begin(plan.WORKER, resume_cursor=ctx.cursor)
        outcome = await worker.run_pass(ch=object())
    finally:
        pass_context.clear()
    assert status_store.counts(outcome)[0] == 0
    assert status_store.classify(success=True, outcome=outcome) == "idle"


async def test_a_slice_with_no_link_to_key_costs_one_read(monkeypatch: pytest.MonkeyPatch) -> None:
    # Fails when a slice whose links all carry a key runs the fill: its join reads the
    # namespace's key columns on every sweep.
    from server.memory.app import graph_relink
    from server.memory.store import graph_relink as relink_store

    reads: list[dict[str, Any]] = []

    async def key_slice(ch: Any, tables: Any, **asked: Any) -> Any:
        reads.append(asked)
        done = bool(asked["after"])
        return relink_store.KeySlice("" if done else ROW_ID, 0)

    async def key_links(*a: Any, **k: Any) -> None:
        raise AssertionError("the fill ran over a slice with nothing to key")

    monkeypatch.setattr(relink_store, "key_slice", key_slice)
    monkeypatch.setattr(relink_store, "key_links", key_links)
    progress = graph_relink.Progress(Cursor(0, "acme", "team"))
    at = progress.cursor
    page = await graph_relink._key_pair_links(object(), at, progress, graph_relink.PAGE)
    assert (page.more, page.after, progress.keyed, progress.left) == (True, (ROW_ID,), 0, 0)
    assert [r["limit"] for r in reads] == [graph_relink.KEY_ROWS]


async def test_a_pass_handed_no_cursor_fails_when_the_stored_one_cannot_be_read(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # A loop that could not read its cursor hands the pass none. Fails when that pass
    # starts a sweep at zero: its status row would carry a sweep count behind one
    # already written, and a new process would read a swept namespace as before the
    # sweep.
    from server.memory.workers import graph_relink as worker

    store = _Store(monkeypatch, [_row("m1", JAZZ)])

    async def unread(name: str, **_: object) -> str:
        raise ConnectionError("cursor unread")

    monkeypatch.setattr(status_store, "read_resume_cursors", unread)
    _deadline(monkeypatch, 900.0)
    ctx = pass_context.begin(plan.WORKER)
    try:
        with pytest.raises(ConnectionError, match="cursor unread"):
            await worker.run_pass(ch=object())
    finally:
        pass_context.clear()
    assert (ctx.cursor, ctx.idle, store.linked) == ("", False, [])


async def test_a_pass_handed_no_cursor_continues_from_the_stored_one(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # Fails when a pass handed no cursor starts at zero where its status row holds
    # one: the fact in a namespace the stored sweep is past would be linked, and the
    # sweeps already finished counted from zero again.
    from server.memory.workers import graph_relink as worker

    store = _Store(monkeypatch, [_row("m1", JAZZ)], stored=Cursor(1, "acme", "zoo", keyed=1).text())
    _deadline(monkeypatch, 900.0)
    ctx = pass_context.begin(plan.WORKER)
    try:
        outcome = await worker.run_pass(ch=object())
    finally:
        pass_context.clear()
    assert (store.cursor_reads, store.linked) == (1, [])
    assert (Cursor.parse(ctx.cursor).sweeps, outcome["sweeps"]) == (2, 2)


async def test_a_pass_handed_no_cursor_starts_at_zero_when_none_is_stored(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # Fails when a pass handed no cursor starts its sweep without reading the stored
    # one, or when a worker that has stored none does not start a first sweep.
    from server.memory.workers import graph_relink as worker

    store = _Store(monkeypatch, [_row("m1", JAZZ)])
    _deadline(monkeypatch, 900.0)
    ctx = pass_context.begin(plan.WORKER)
    try:
        outcome = await worker.run_pass(ch=object())
    finally:
        pass_context.clear()
    assert (store.cursor_reads, len(store.linked)) == (1, 1)
    assert (Cursor.parse(ctx.cursor).sweeps, outcome["sweeps"]) == (1, 1)


@pytest.mark.parametrize(
    ("postgres", "owed", "began"),
    [
        (False, datetime(2031, 5, 1, 9, 0, 7, 250000), "2031-05-01T10:00:00"),
        (True, datetime(2031, 5, 1, 9, 0, 7, 250000), "2031-05-01T09:00:07"),
        (True, datetime(2031, 5, 1, 10, 2), "2031-05-01T10:00:00"),
        (True, None, "2031-05-01T10:00:00"),
    ],
)
async def test_a_sweep_under_postgres_begins_at_the_oldest_row_postgres_owes(
    monkeypatch: pytest.MonkeyPatch, postgres: bool, owed: datetime | None, began: str
) -> None:
    # Fails when a sweep under Postgres begins at its own clock while Postgres still owes
    # ClickHouse an older memory row: published after the sweep passed its namespace, the
    # row is older than the next sweep's window. Under ClickHouse a write is in ClickHouse
    # when it answers: the sweep begins now and asks Postgres nothing.
    from server.core import org_registry, pg
    from server.memory.app import graph_relink
    from server.memory.store import pg_memory

    asked = 0

    async def suspended() -> list[str]:
        return ["paused"]

    async def oldest(refused: list[str]) -> datetime | None:
        nonlocal asked
        assert refused == ["paused"]  # the orgs the sweep passes hold nothing back
        asked += 1
        return owed

    monkeypatch.setattr(pg, "enabled", lambda: postgres)
    monkeypatch.setattr(pg_memory, "oldest_owed_row_commit", oldest)
    monkeypatch.setattr(org_registry, "work_refused", suspended)
    monkeypatch.setattr(graph_relink, "naive_utc_now", lambda: datetime(2031, 5, 1, 10, 0, 0, 5))
    _Store(monkeypatch, [_row("m1", JAZZ)])
    progress = await graph_relink.relink(object(), Cursor(), pages=0)
    assert (progress.cursor.began, asked) == (began, int(postgres))
    # A pass that continues a sweep keeps the time it began.
    progress = await graph_relink.relink(object(), progress.cursor, pages=0)
    assert (progress.cursor.began, asked) == (began, int(postgres))


async def test_a_pass_the_shut_gate_turns_away_asks_postgres_nothing(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # Fails when the sweep's start is read before the cell gate: a pass that may take
    # nothing would fail on an unreachable Postgres instead of returning quietly.
    from server.core import org_registry, pg
    from server.memory.app import graph_relink
    from server.memory.store import pg_memory

    async def unreachable(refused: list[str]) -> datetime | None:
        raise pg.PostgresUnavailableError("Postgres is unreachable")

    async def shut() -> None:
        return None

    monkeypatch.setattr(pg, "enabled", lambda: True)
    monkeypatch.setattr(pg_memory, "oldest_owed_row_commit", unreachable)
    monkeypatch.setattr(org_registry, "work_refused", shut)
    progress = await graph_relink.relink(object(), Cursor(), pages=0)
    assert progress.cursor == Cursor()


# When a sweep began, when the one before it did, and when the one after it did.
_BEGAN, _BEFORE, _LATER = "2031-05-01T10:00:00", "2031-05-01T08:00:00", "2031-05-01T11:00:00"


# A read of `loom.memory` under FINAL, and what picks its rows when it does so by the
# whole sort key.
_FINAL_READ = re.compile(r"FROM loom\.memory(?: AS \w+)? FINAL")
_BY_SORT_KEY = re.compile(
    r"\s+PREWHERE org = \{org:String\} AND namespace = \{ns:String\}"
    r"\s+AND \(agent, user_id, session_id, memory_key\) IN"
)


@pytest.mark.parametrize("since", ["", "2031-05-01T10:00:00"])
async def test_a_later_sweep_reads_the_key_links_seen_since_and_a_page_its_own_heads(
    since: str,
) -> None:
    # Fails when a sweep after the first reads every key link of a namespace again, or
    # when a page reads its heads under FINAL by an id or a key name alone: FINAL then
    # merges the namespace's heads, once a page. Each leg finds a candidate, so the
    # page also runs the write path's judgement of it, which reads heads too.
    from server.memory.app import graph_relink
    from server.memory.store import graph_relink as store
    from tests.unit.ch_fake import RecordingCH

    head = {"agent": "bot", "user_id": "u1", "session_id": "s1", "memory_key": "k1"}
    found = {**head, "size": 1, "id": ROW_ID, "sha": SHA}
    triple = dict(zip(("subject", "relation", "object"), JAZZ, strict=True))
    pair = {"entity_a": "jazz", "entity_b": "user"}
    winner = "0b5e7c1d-2f3a-4b6c-8d9e-0a1b2c3d4e5f"
    ch = (
        RecordingCH(strict=False)
        .on(
            "status = 'superseded'",
            lambda sql, params: (
                [{"id": ROW_ID, "superseded_by": winner}] if "FINAL" in sql else [head]
            ),
        )
        # A page of key links, then a page of rows, of each kind, and the facts a row links.
        .on(
            "max((subject, relation, object, memory_key))",
            lambda sql, params: [{**found, **triple, "last": (*JAZZ, "k1")}],
        )
        .on(
            "max((entity_a, entity_b, memory_key))",
            lambda sql, params: [{**found, **pair, "last": ("jazz", "user", "k1")}],
        )
        .on(
            "FROM loom.entity_triple_rows AS l",
            lambda sql, params: [{**found, **triple, "last": ROW_ID}],
        )
        .on(
            "FROM loom.entity_edge_rows AS l",
            lambda sql, params: [{**found, **pair, "last": ROW_ID}],
        )
        .on("SELECT DISTINCT subject, relation, object", lambda sql, params: [triple])
    )
    cursor = Cursor(1, "acme", "team", since=since)

    progress = await graph_relink.relink_namespace(ch, cursor)

    assert progress.finished
    keys = [
        *ch.statements("max((subject, relation, object, memory_key))"),
        *ch.statements("max((entity_a, entity_b, memory_key))"),
    ]
    assert len(keys) == 2
    for read in keys:
        assert ("seen_at >= {since:DateTime}" in read.sql) == bool(since)
        assert read.params.get("since") == cursor.written_since()
    # The judgement of the candidates: the key links of their triples and pairs, the
    # links of the facts their rows carry, and the rows along their retirements.
    for judged in ("live AS (", "held_by_key AS (", "FROM links AS l", "AS holds_facts"):
        assert ch.statements(judged), judged
    # What a page whose pair a row holds reads of the rest of that row's pairs.
    await store.unlinked_of_rows(ch, store.PAIRS, org="acme", namespace="team", rows=[ROW_ID])
    finals = [(s.sql, m.end()) for s in ch.statements() for m in _FINAL_READ.finditer(s.sql)]
    # Seven of the pass's own (both key legs, the carried and declared legs, the retired
    # rows, a row's values and the rest of its pairs) and seven of the judgement's (two
    # of the triples and three of the pairs a row holds by its key's link, the links of
    # what a row carries, the rows along a retirement).
    assert len(finals) == 14
    assert all(_BY_SORT_KEY.match(sql, end) for sql, end in finals), [
        sql[end : end + 120] for sql, end in finals if not _BY_SORT_KEY.match(sql, end)
    ]


async def test_a_suspended_org_holds_no_other_orgs_window_back_and_is_read_whole_once_back(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # Fails when a sweep that passed a suspended org holds the next window back for
    # every org, or when the sweep after the org's registry row changed reads it from
    # that window: what it wrote before it was suspended would then be read by no sweep.
    # Fails too when a sweep keeps the seq of its last pass: the first pass is cut after
    # the suspended org and judges orgs by an older map than the pass after it.
    from server.core import org_registry
    from server.memory.app import graph_relink
    from server.memory.store import graph_relink as store
    from server.memory.store.graph_relink import Page

    refusals, seqs = [["paused"], ["paused"], []], [7, 9, 12]
    asked: list[tuple[int, datetime | None]] = []
    reads: list[tuple[str, datetime | None]] = []

    async def work_refused() -> list[str]:
        return refusals.pop(0)

    async def changed_since(seq: int, at: datetime) -> list[str]:
        asked.append((seq, at))
        return ["paused"] if seq == 7 else []

    async def namespaces_from(ch: Any, *, org: str, namespace: str, limit: int) -> list:
        names = [("acme", "team"), ("paused", "team"), ("zeta", "team")]
        return [n for n in names if n >= (org, namespace)][:limit]

    async def unlinked_page(ch: Any, tables: Any, *, org: str, since: Any, **_: Any) -> Page:
        reads.append((org, since))
        return Page(False, (), [])

    async def sweep_start(refused: list[str]) -> str:
        return _LATER

    _Store(monkeypatch, [])
    monkeypatch.setattr(store, "namespaces_from", namespaces_from)
    monkeypatch.setattr(store, "unlinked_page", unlinked_page)
    monkeypatch.setattr(graph_relink, "_sweep_start", sweep_start)
    monkeypatch.setattr(org_registry, "work_refused", work_refused)
    monkeypatch.setattr(org_registry, "work_seq", lambda: seqs.pop(0))
    monkeypatch.setattr(org_registry, "changed_since", changed_since)
    window = Cursor(since=_BEFORE).written_since()

    # A page per leg in the first namespace, then the cut in the third.
    cursor = Cursor(1, began=_BEGAN, since=_BEFORE, keyed=1, orgs_began=9, orgs_since=3)
    cut = await graph_relink.relink(object(), cursor, pages=len(plan.LEGS))
    assert (cut.swept, cut.cursor.org) == (False, "zeta")
    done = await graph_relink.relink(object(), Cursor.parse(cut.cursor.text()))

    assert done.swept and done.cursor == Cursor(2, since=_BEGAN, keyed=2, orgs_since=7)
    assert asked == [(3, window), (3, window)]
    assert reads == [("acme", window)] * 2 + [("zeta", window)] * 2

    # Active again, its row changed past the seq the sweep before judged it by.
    asked.clear()
    reads.clear()
    back = await graph_relink.relink(object(), done.cursor)

    assert back.swept and back.cursor == Cursor(3, since=_LATER, keyed=3, orgs_since=12)
    window = Cursor(since=_BEGAN).written_since()
    assert asked == [(7, window)]
    assert reads == [("acme", window)] * 2 + [("paused", None)] * 2 + [("zeta", window)] * 2


async def test_a_gate_that_shuts_mid_pass_holds_the_cursor_at_the_namespace(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # Fails when a pass steps past the namespaces a shut cell gate refuses, as it steps
    # past a suspended org's: it would end the sweep and move the window past what those
    # active orgs wrote, which no later sweep reads.
    from server.core import cell, org_registry
    from server.memory.app import graph_relink
    from server.memory.store import graph_relink as store
    from server.memory.store.graph_relink import Page
    from server.settings import settings

    reason = {"now": ""}
    reads: list[str] = []

    async def namespaces_from(ch: Any, *, org: str, namespace: str, limit: int) -> list:
        names = [("acme", "team"), ("beta", "team"), ("zeta", "team")]
        return [n for n in names if n >= (org, namespace)][:limit]

    async def unlinked_page(ch: Any, tables: Any, *, org: str, **_: Any) -> Page:
        reads.append(org)
        if org == "acme":  # the cell's rows go unread past the stale bound
            reason["now"] = "the cell's rows were last read 601 s ago"
        return Page(False, (), [])

    _Store(monkeypatch, [])
    monkeypatch.setattr(store, "namespaces_from", namespaces_from)
    monkeypatch.setattr(store, "unlinked_page", unlinked_page)
    monkeypatch.setattr(settings, "cell", "eu-1")
    monkeypatch.setattr(org_registry, "_holds", True)
    monkeypatch.setattr(org_registry, "_orgs", dict.fromkeys(["acme", "beta", "zeta"], "active"))
    monkeypatch.setattr(org_registry, "_cursor", 9)
    monkeypatch.setattr(cell, "gate_reason", lambda: reason["now"])
    cursor = Cursor(1, began=_BEGAN, since=_BEFORE, keyed=1, orgs_began=9, orgs_since=3)

    held = await graph_relink.relink(object(), cursor)

    assert not held.swept and reads == ["acme"] * 2
    assert held.cursor == replace(cursor, org="beta", namespace="team")
    # Open again: the next pass reads on from there and ends the sweep.
    reason["now"] = ""
    done = await graph_relink.relink(object(), held.cursor)

    assert done.swept and done.cursor == Cursor(2, since=_BEGAN, keyed=2, orgs_since=9)
    assert reads == ["acme"] * 2 + ["beta"] * 2 + ["zeta"] * 2


async def test_the_pair_leg_reads_a_row_s_value_of_any_depth(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Fails when the pair leg does not read a stored value of any depth the parser
    reads: the leg links the pair the value names and returns its page."""
    from server.memory.app import graph_relink
    from server.memory.store import graph_relink as store

    value: Any = "alice wrote to bob"
    for level in range(5_000):
        value = [value] if level % 2 else {"note": value}
    read = store.Page(False, (), [_row(ROW_ID, ("alice", "bob"))])
    inserted: list[PairLink] = []

    async def page(*_a: Any, **_k: Any) -> Any:
        return read

    async def values_of(*_a: Any, **_k: Any) -> dict[str, tuple[Any, list[str]]]:
        return {ROW_ID: (json.dumps(value), ["alice", "bob"])}

    async def insert(ch: Any, at: Cursor, links: list[PairLink]) -> None:
        inserted.extend(links)

    monkeypatch.setattr(store, "rows_linking_another_value", page)
    monkeypatch.setattr(store, "values_of", values_of)
    monkeypatch.setattr(graph_relink, "_insert_pair_links", insert)
    at = Cursor(org="acme", namespace="team")
    progress = graph_relink.Progress(at)
    assert await graph_relink._link_declared_pairs(None, at, progress, 10) is read
    assert inserted == [PairLink(ROW_ID, SHA, KEY, ("alice", "bob"))]
    assert progress.found == 1
