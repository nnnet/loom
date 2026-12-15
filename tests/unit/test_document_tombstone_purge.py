"""The purge of old tombstones of what documents derive (`knowledge_retired_purge`'s
second leg, `document_purge`): pages of keys per org and table from a cursor, the keys
read without FINAL and purged through `tombstone_purge.purge_tombstones`.

A defect these fail on: a page read past its cursor's key or without its age bound, a
cursor that does not move on (the same page read every pass) or that stays at the end
after a short page, a leg that runs past the pass's budget, and a purge that reads a
key's versions under another type than its column's (the open marks' `cause`)."""

from __future__ import annotations

import json
import time
import uuid
from typing import Any

import pytest

from server.knowledge.store import document_purge, documents
from server.knowledge.workers import retired_purge as worker
from tests.unit.ch_fake import RecordingCH

ORG = "acme"


async def test_a_page_reads_the_orgs_old_tombstones_after_its_cursor(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(document_purge, "PAGE_KEYS", 2)
    keys = [("docs", "doc://a.md", "s1", "code"), ("docs", "doc://b.md", "s1", "source")]
    ch = RecordingCH().on(
        "FROM loom.document_open_marks WHERE",
        [
            dict(
                zip(
                    ("org", "namespace", "source_uri", "section_key", "cause"),
                    (ORG, *k),
                    strict=True,
                )
            )
            for k in keys
        ],
    )
    purged: list[Any] = []

    async def purge(ch_: Any, table: str, key: Any, ks: list[Any]) -> int:
        purged.append((table, [t for _, t in key], ks))
        return len(ks)

    monkeypatch.setattr(document_purge, "purge_tombstones", purge)
    after = ("docs", "doc://0.md", "s0", "code")
    nxt, n = await document_purge.purge_page(ORG, "loom.document_open_marks", after, ch=ch)  # type: ignore[arg-type]
    (read,) = ch.statements("FROM loom.document_open_marks")
    assert "FINAL" not in read.sql
    assert "tombstoned_at < now64(3) - INTERVAL {days:UInt32} DAY" in read.sql
    assert read.params["slice_org"] == ORG and read.params["days"] == 7
    assert "ORDER BY org, namespace, source_uri, section_key, cause" in read.sql
    # a full page: the next starts after its last key
    assert (nxt, n) == (keys[-1], 2)
    ((table, types, ks),) = purged
    assert table == "loom.document_open_marks" and ks == [(ORG, *k) for k in keys]
    assert types[-1] == "Enum8('code' = 1, 'source' = 2, 'decision' = 3)"


async def test_a_short_page_ends_the_walk(monkeypatch: pytest.MonkeyPatch) -> None:
    ch = RecordingCH().on("FROM loom.document_parses", [])

    async def purge(*a: Any) -> int:
        return 0

    monkeypatch.setattr(document_purge, "purge_tombstones", purge)
    assert await document_purge.purge_page(ORG, "loom.document_parses", None, ch=ch) == (None, 0)  # type: ignore[arg-type]


async def test_a_link_page_stores_its_next_start_with_the_edge_id_as_text(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """An edge id is read as a UUID; the cursor is JSON and the next page binds it back as
    its column's type."""
    monkeypatch.setattr(document_purge, "PAGE_KEYS", 1)
    edge = uuid.UUID("1d2c3a4e-1b2c-4d5e-8f90-123456789abc")
    row = {"org": ORG, "namespace": "docs", "source_uri": "doc://a.md", "kind": "derived_from"}
    ch = RecordingCH().on("FROM loom.document_links WHERE", [row | {"edge_id": edge}])

    async def purge(ch_: Any, table: str, key: Any, ks: list[Any]) -> int:
        assert ks == [(ORG, "docs", "doc://a.md", "derived_from", edge)]
        kind = "Enum8('derived_from' = 1, 'replaces' = 2, 'rests_on' = 3)"
        assert [t for _, t in key][-2:] == [kind, "UUID"]
        return 1

    monkeypatch.setattr(document_purge, "purge_tombstones", purge)
    nxt, n = await document_purge.purge_page(ORG, "loom.document_links", None, ch=ch)  # type: ignore[arg-type]
    assert (nxt, n) == (("docs", "doc://a.md", "derived_from", str(edge)), 1)
    assert json.loads(json.dumps(nxt)) == list(nxt)
    await document_purge.purge_page(ORG, "loom.document_links", nxt, ch=ch)  # type: ignore[arg-type]
    (_, second) = ch.statements("FROM loom.document_links")
    assert "{slice_after_3:UUID}" in second.sql and second.params["slice_after_3"] == str(edge)


class _Cursor:
    store: dict[str, Any] = {}

    def __init__(self, name: str) -> None:
        self.name = name

    async def read(self) -> Any:
        return self.store.get(self.name, {})

    async def write(self, value: Any) -> None:
        self.store[self.name] = value

    async def clear(self) -> None:
        self.store[self.name] = {}


@pytest.fixture
def leg(monkeypatch: pytest.MonkeyPatch) -> list[tuple[str, str, Any]]:
    _Cursor.store = {}
    pages: list[tuple[str, str, Any]] = []

    async def orgs(**_: Any) -> list[str]:
        return [ORG]

    async def page(org: str, table: str, after: Any, **_: Any) -> tuple[Any, int]:
        pages.append((org, table, after))
        # two full pages, then a short one
        done = sum(1 for _, t, _ in pages if t == table)
        return ((f"k{done}",), 3) if done < 3 else (None, 1)

    monkeypatch.setattr(documents, "document_orgs", orgs)
    monkeypatch.setattr(document_purge, "purge_page", page)
    monkeypatch.setattr(worker, "_tombstone_cursor", lambda t, o: _Cursor(f"purge/{t}/{o}"))
    return pages


async def test_the_leg_walks_each_table_to_its_end_and_starts_over_next_time(
    leg: list[tuple[str, str, Any]],
) -> None:
    n = await worker.purge_document_tombstones(object(), until=time.monotonic() + 60)  # type: ignore[arg-type]
    assert n == (3 + 3 + 1) * len(document_purge.DOCUMENT_KEYS)
    tables = list(document_purge.DOCUMENT_KEYS)
    assert [(t, a) for _, t, a in leg] == [(t, a) for t in tables for a in (None, ("k1",), ("k2",))]
    # every table reached its end: its cursor starts over
    assert all(v == {} for v in _Cursor.store.values())


async def test_the_leg_stops_at_its_budget_and_resumes_from_its_cursor(
    leg: list[tuple[str, str, Any]],
) -> None:
    assert await worker.purge_document_tombstones(object(), until=time.monotonic() - 1) == 0  # type: ignore[arg-type]
    assert leg == []
    _Cursor.store[f"purge/loom.document_parses/{ORG}"] = {"after": ["docs", "doc://m.md"]}
    await worker.purge_document_tombstones(object(), until=time.monotonic() + 60)  # type: ignore[arg-type]
    assert leg[0] == (ORG, "loom.document_parses", ("docs", "doc://m.md"))


async def test_each_pass_starts_one_org_further_on(monkeypatch: pytest.MonkeyPatch) -> None:
    """A budget that covers few orgs' walks a pass still reaches every org in turn."""
    import itertools

    _Cursor.store = {}
    walked: list[str] = []

    async def orgs(**_: Any) -> list[str]:
        return ["a", "b", "c"]

    async def page(org: str, table: str, after: Any, **_: Any) -> tuple[Any, int]:
        walked.append(org)
        return None, 0

    monkeypatch.setattr(documents, "document_orgs", orgs)
    monkeypatch.setattr(document_purge, "purge_page", page)
    monkeypatch.setattr(worker, "_tombstone_cursor", lambda t, o: _Cursor(f"purge/{t}/{o}"))
    monkeypatch.setattr(worker, "_tombstone_turns", itertools.count())
    firsts = []
    for _ in range(4):
        walked.clear()
        await worker.purge_document_tombstones(object(), until=time.monotonic() + 60)  # type: ignore[arg-type]
        firsts.append(walked[0])
    assert firsts == ["a", "b", "c", "a"]
