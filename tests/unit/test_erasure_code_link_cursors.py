"""Erasing a user or namespace rewrites the code-link worker's cursors that name them."""

from __future__ import annotations

import json
from typing import Any

import pytest

from server.core.ch import sequential_reads_active
from server.erasure.store import steps_memory as steps

_QUEUE = [17, 3, "o", "ns", "agent", "alice", "s1", "k"]
_BACKFILL = {"after": ["o", "ns", "agent", "alice", "s1", "k"]}
_SWEEP = {"after": ["o", "code", "a.py", "a::f", "ns", "1f3d0b0e-0000-0000-0000-000000000001"]}


def test_a_cursor_naming_an_erased_memory_loses_the_identity() -> None:
    assert json.loads(steps._scrubbed("queue", json.dumps(_QUEUE), "o", set(), "alice")) == [
        17,
        3,
        *[""] * 6,
    ]
    backfill = steps._scrubbed("backfill", json.dumps(_BACKFILL), "o", {"ns"}, "")
    assert json.loads(backfill or "") == {"after": ["o", "ns", "", "", "", ""]}
    sweep = steps._scrubbed("sweep", json.dumps(_SWEEP), "o", set(), "alice")
    assert json.loads(sweep or "")["after"][-1] == steps._NO_MEMORY
    seen = steps._scrubbed("seen/o/code", json.dumps(_SWEEP), "o", set(), "alice")
    assert json.loads(seen or "")["after"][-1] == steps._NO_MEMORY
    # another org, user or namespace: left as it was
    assert steps._scrubbed("queue", json.dumps(_QUEUE), "o", set(), "bob") is None
    assert steps._scrubbed("backfill", json.dumps(_BACKFILL), "p", {"ns"}, "") is None
    assert steps._scrubbed("recheck/o/code", '{"head": "c1"}', "o", {"ns"}, "") is None
    assert steps._scrubbed("queue", "[]", "o", set(), "alice") is None  # an empty queue


_EVENT_SWEEP = {"after": ["o", "ns", "1f3d0b0e-0000-0000-0000-000000000001", "code", "12"]}


def test_the_event_cursors_lose_the_identity_as_the_link_cursors_do() -> None:
    event = {"after": _BACKFILL["after"], "done": False, "cue_version": 1}
    scrubbed = steps._scrubbed("event_backfill", json.dumps(event), "o", set(), "alice")
    assert json.loads(scrubbed or "") == event | {"after": ["o", "ns", "", "", "", ""]}
    sweep = steps._scrubbed("event_sweep", json.dumps(_EVENT_SWEEP), "o", {"ns"}, "")
    assert json.loads(sweep or "")["after"] == ["o", "ns", steps._NO_MEMORY, "code", "12"]
    assert steps._scrubbed("event_backfill", json.dumps(event), "o", set(), "bob") is None
    assert steps._scrubbed("event_sweep", json.dumps(_EVENT_SWEEP), "p", {"ns"}, "") is None


def test_event_backfill_catch_up_is_scrubbed() -> None:
    """Once the scan is done its cursor has no `after`, and the queue position of its
    catch-up is scrubbed as the queue's."""
    event = {"done": True, "cue_version": 1, "catch_up": _QUEUE}
    scrubbed = steps._scrubbed("event_backfill", json.dumps(event), "o", set(), "alice")
    assert json.loads(scrubbed or "") == event | {"catch_up": [17, 3, *[""] * 6]}
    assert steps._scrubbed("event_backfill", json.dumps(event), "o", {"other"}, "") is None


class _CH:
    def __init__(self, queue: list[Any] = _QUEUE) -> None:
        self.queue = queue
        self.sql: list[tuple[str, dict[str, Any]]] = []
        self.inserted: list[dict[str, Any]] = []
        self.sequential: list[bool] = []  # whether each read ran under sequential_reads()

    async def query_all(self, sql: str, params: Any = None) -> list[dict[str, Any]]:
        self.sql.append((sql, dict(params or {})))
        self.sequential.append(sequential_reads_active())
        if "code_index_state" in sql:
            return [{"state_key": "queue", "state_value": json.dumps(self.queue), "version": 9}]
        return []

    async def execute(self, sql: str, params: Any = None) -> None:
        self.sql.append((sql, dict(params or {})))

    async def insert(self, table: str, rows: list[dict[str, Any]]) -> None:
        self.inserted.extend(rows)


@pytest.mark.asyncio
async def test_the_scrub_writes_the_cursor_anew_and_deletes_what_it_was() -> None:
    ch = _CH()
    await steps._scrub_link_cursors("o", set(), "alice", ch)  # type: ignore[arg-type]
    (row,) = ch.inserted
    assert (row["state_key"], row["version"], json.loads(row["state_value"])[2:]) == (
        "queue",
        10,
        [""] * 6,
    )
    delete, params = ch.sql[-1]
    assert delete.startswith("DELETE FROM loom.code_index_state") and params["v"] == 10


@pytest.mark.asyncio
async def test_the_scrub_deletes_older_versions_when_the_current_one_names_someone_else() -> None:
    # FINAL reads bob's position; an older version not merged away yet may hold alice's
    ch = _CH([*_QUEUE[:5], "bob", *_QUEUE[6:]])
    await steps._scrub_link_cursors("o", set(), "alice", ch)  # type: ignore[arg-type]
    assert ch.inserted == []
    delete, params = ch.sql[-1]
    assert delete.startswith("DELETE FROM loom.code_index_state")
    assert (params["key"], params["v"]) == ("queue", 9)
    read, params = ch.sql[0]
    assert params["keys"] == ["queue", "backfill", "sweep", "event_backfill", "event_sweep"]
    # the erasing org's checkpoints only: another org's cannot name the erased memory,
    # and each cursor read costs a synchronous delete
    assert "startsWith(state_key, {seen:String})" in read
    assert params["seen"] == f"{steps._SEEN_PREFIX}o/"
    # a stale read sees an older version, and the delete leaves the worker's newer one
    assert ch.sequential == [True]


class _RescanCH(_CH):
    """The cursors of `_CH` and, under Postgres, the org's rescan entries."""

    def __init__(self, entries: dict[str, Any]) -> None:
        super().__init__()
        self.entries = entries

    async def query_all(self, sql: str, params: Any = None) -> list[dict[str, Any]]:
        if "{entries:String}" in sql:
            self.sql.append((sql, dict(params or {})))
            self.sequential.append(sequential_reads_active())
            return [
                {"state_key": k, "state_value": json.dumps(v), "version": 5}
                for k, v in self.entries.items()
            ]
        return await super().query_all(sql, params)


@pytest.mark.asyncio
@pytest.mark.parametrize(("namespaces", "user"), [({"ns"}, ""), (set(), "alice")])
async def test_under_postgres_a_rescan_entry_naming_an_erased_memory_reads_from_its_start(
    monkeypatch: pytest.MonkeyPatch, namespaces: set[str], user: str
) -> None:
    # Fails on main: nothing reads the rescan entries, whose `after` names a memory.
    from server.core import pg

    monkeypatch.setattr(pg, "enabled", lambda: True)
    entries = {
        "rescan/o/": {"after": _BACKFILL["after"]},
        "rescan/o/other": {"after": ["o", "other", "agent", "bob", "s1", "k"]},
    }
    ch = _RescanCH(entries)
    await steps._scrub_link_cursors("o", namespaces, user, ch)  # type: ignore[arg-type]
    assert [(r["state_key"], r["state_value"], r["version"]) for r in ch.inserted[-1:]] == [
        ("rescan/o/", "{}", 6)
    ]
    read = next(params for sql, params in ch.sql if "{entries:String}" in sql)
    assert read["entries"] == "rescan/o/"  # the erasing org's entries only
    # both reads, the cursors' and the entries', are sequential: a stale one would keep an
    # older version, and the delete drop the worker's last write
    assert ch.sequential == [True, True]
    # every entry read drops its older versions, the one naming bob too, in one delete
    (params,) = [p for sql, p in ch.sql if sql.startswith("DELETE") and "current" in p]
    assert params["keys"] == ["rescan/o/", "rescan/o/other"]
    assert params["current"] == [("rescan/o/", 6), ("rescan/o/other", 5)]


@pytest.mark.asyncio
async def test_under_postgres_thousands_of_rescan_entries_cost_one_insert_and_few_deletes(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from server.core import pg

    monkeypatch.setattr(pg, "enabled", lambda: True)
    entries: dict[str, Any] = {f"rescan/o/n{i:04}": {} for i in range(5000)}
    entries["rescan/o/n0007"] = {"after": ["o", "n0007", "agent", "alice", "s1", "k"]}
    ch = _RescanCH(entries)
    await steps._scrub_link_cursors("o", set(), "alice", ch)  # type: ignore[arg-type]
    assert [r["state_key"] for r in ch.inserted] == ["queue", "rescan/o/n0007"]
    deletes = [p for sql, p in ch.sql if sql.startswith("DELETE") and "current" in p]
    assert 1 < len(deletes) <= 10  # one a parameter's worth of entries
    assert sum(len(p["keys"]) for p in deletes) == 5000
    assert ("rescan/o/n0007", 6) in [c for p in deletes for c in p["current"]]


@pytest.mark.asyncio
async def test_clickhouse_only_scrubs_no_rescan_entry() -> None:
    ch = _RescanCH({"rescan/o/": {"after": _BACKFILL["after"]}})
    await steps._scrub_link_cursors("o", {"ns"}, "", ch)  # type: ignore[arg-type]
    assert not any("{entries:String}" in sql for sql, _ in ch.sql)


@pytest.mark.asyncio
async def test_under_postgres_a_namespace_erasure_deletes_its_cursor_and_rescan_entry(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from server.core import pg

    monkeypatch.setattr(pg, "enabled", lambda: True)
    ch = _RescanCH({})

    async def counted(*args: Any, **kwargs: Any) -> int:
        return 0

    monkeypatch.setattr(steps, "count_then_mutate", counted)
    await steps.delete_code_links_by_namespace("o", ["ns", "ns2"], ch=ch)  # type: ignore[arg-type]
    (delete, params), *_ = [(s, p) for s, p in ch.sql if "state_key IN" in s and "DELETE" in s]
    assert params["keys"] == ["rescan/o/ns", "rescan/o/ns2", "seq/o/ns", "seq/o/ns2"]
    assert "lightweight_deletes_sync = 2" in delete
