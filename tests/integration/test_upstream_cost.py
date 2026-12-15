"""What the upstream-note reads cost beside a million edges, from `system.query_log` on
the configured ClickHouse. A search reads one primary-key range of edges in each
namespace it serves rows from, whose granules follow the served keys and not the
namespace's edges, and reads no history where no served row has a counted edge. The
worklist's walk reads a bounded number of edge rows a window, whatever share of them is
counted. `memory.health` answers 0 after one statement where no counted edge exists;
where one may exist, its count ends inside its slice and, cut, answers a floor and says
so.

The edges are generated in ClickHouse (`numbers()`) and dated over three month
partitions. Handlers run in-process; skips without LOOM_CH_HOST (house rule).
"""

from __future__ import annotations

import asyncio
import time
import uuid
from collections.abc import AsyncIterator, Iterator
from contextlib import contextmanager
from dataclasses import dataclass
from typing import Any

import pytest

from server.core import ch_names
from server.core.ch import query_tag
from tests.integration._in_process import stores
from tests.integration._resources import unique_org

# `oldest_clickhouse`: the bounds are a release's granule selection and read-ahead.
pytestmark = [
    pytest.mark.asyncio,
    pytest.mark.oldest_clickhouse,
    pytest.mark.usefixtures("ch_target_required"),
]

ORG = unique_org("upstream-cost")
AGENT = "bot"
EDGES = 1_000_000
MONTHS = 3
# `loom.operator_edges`' index granularity.
GRANULE = 8_192
# The rows one block of a key-order read takes from a part: `max_block_size` (65,409)
# rounded up to whole granules.
BLOCK = 65_536
# The times a FINAL read may read one selected granule: it splits the parts' ranges into
# layers read apart, and a granule a layer's border crosses is read in each layer.
FINAL_READS = 2
# What the count may run past its slice: the cut statement's return and the event loop's
# turn.
CUT_WITHIN_S = 0.25
QUERY = "ledger writers row lock balance update"
# The rows of the mixed namespace that rest on its revised upstream.
NOTES = 3

# A `precedes` chain: `notes/0000000` -> `notes/0000001` -> ...
_CHAIN = (
    "concat('notes/', leftPad(toString(number), 7, '0')),"
    " concat('notes/', leftPad(toString(number + 1), 7, '0')), 'precedes'"
)
# A chain whose every tenth edge is instead a `depends_on` into one of 100 upstream keys,
# a thousand edges each. No row is stored at either end of these edges.
_MIXED = (
    "concat('k/', leftPad(toString(number), 7, '0')),"
    " if(number % 10 = 0, concat('up/', toString(intDiv(number, 10) % 100)),"
    " concat('k/', leftPad(toString(number + 1), 7, '0'))),"
    " if(number % 10 = 0, 'depends_on', 'precedes')"
)


@pytest.fixture(scope="module")
async def ch() -> AsyncIterator[Any]:
    async with stores() as client:
        yield client


async def _edges(ch: Any, namespace: str, columns: str) -> None:
    """`EDGES` edges in `namespace`, `columns` giving each one's `from_key, to_key,
    relation` from `number`; a third of them in each of the last `MONTHS` months."""
    await ch.execute(
        f"""
        INSERT INTO loom.operator_edges
            (org, namespace, from_key, to_key, relation, author, created_at)
        SELECT {{org:String}}, {{ns:String}}, {columns}, 'fixture',
               now() - toIntervalMonth(number % {MONTHS})
        FROM numbers({EDGES})
        """,
        params={"org": ORG, "ns": namespace},
    )


async def _set(namespace: str, key: str, value: str) -> None:
    from server.memory.api.models_crud import MemorySetInput
    from server.memory.app.write import handle_memory_set

    await handle_memory_set(
        MemorySetInput(org=ORG, namespace=namespace, agent=AGENT, memory_key=key, value=value)
    )


async def _link(namespace: str, from_key: str, to_key: str) -> None:
    from server.memory.api.models_graph import MemoryLinkInput
    from server.memory.app.ops import handle_memory_link

    out = await handle_memory_link(
        MemoryLinkInput(
            org=ORG, namespace=namespace, from_key=from_key, to_key=to_key, relation="depends_on"
        )
    )
    assert out.linked


def _namespace(label: str) -> str:
    return f"cost-{label}-{uuid.uuid4().hex[:6]}"


def _run() -> str:
    return f"it.upstream_cost.{uuid.uuid4().hex[:8]}"


async def _logged(ch: Any, run: str) -> list[dict[str, Any]]:
    """The finished statements tagged `run` or `run.<more>`, each with its tag alone (a
    statement digest may follow it), what it read and whether it reads the edges."""
    await ch.execute("SYSTEM FLUSH LOGS query_log")
    rows: list[dict[str, Any]] = await ch.query_all(
        """
        SELECT splitByChar(' ', log_comment)[1] AS tag, read_rows, read_bytes,
               ProfileEvents['SelectedMarks'] AS marks, ProfileEvents['SelectedParts'] AS parts,
               has(tables, {edges:String}) AS edges
        FROM system.query_log
        WHERE type = 'QueryFinish' AND event_date >= yesterday()
          AND startsWith(log_comment, {run:String})
        ORDER BY event_time_microseconds
        """,
        params={"run": run, "edges": f"{ch_names.physical('loom')}.operator_edges"},
    )
    return rows


@dataclass(frozen=True)
class Page:
    """Two namespaces holding the same keys: `chained` beside a million `precedes` edges
    whose keys sort among them, `bare` with no edge."""

    chained: str
    bare: str
    keys: tuple[str, ...]


@pytest.fixture(scope="module")
async def page(ch: Any) -> Page:
    # Each key sorts just after a chain key, so in each part it falls inside a granule
    # of chain edges.
    keys = tuple(f"notes/{i * 150_000:07d}-ledger" for i in range(6))
    chained, bare = _namespace("chained"), _namespace("bare")
    for ns in (chained, bare):
        for i, key in enumerate(keys):
            await _set(ns, key, f"Ledger writers {ns} note {i}: the row lock before update {i}.")
    await _edges(ch, chained, _CHAIN)
    return Page(chained, bare, keys)


@pytest.fixture(scope="module")
async def mixed(ch: Any) -> str:
    """A million edges, a tenth of them counted, and `NOTES` rows resting on an upstream
    revised after they were linked to it. Their keys sort before every other edge's, so
    a walk's first window reads them."""
    ns = _namespace("mixed")
    await _set(ns, "up/real", "What up/real says first.")
    for i in range(NOTES):
        await _set(ns, f"dep/{i}", f"dep/{i} rests on up/real.")
        await _link(ns, f"dep/{i}", "up/real")
    await _edges(ch, ns, _MIXED)
    await asyncio.sleep(1.1)  # the second the links were written has passed
    await _set(ns, "up/real", "What up/real says now.")
    return ns


@pytest.fixture(scope="module")
async def tombstoned(ch: Any) -> str:
    """A million `precedes` edges, and the row `dep/gone`, whose `depends_on` edge to
    `up/gone` was deleted a month after it was written. The edge's older row stays in the
    month partition before, which no merge joins. `up/gone` is revised after `dep/gone`
    was written, so a read that took the older row for the edge gives `dep/gone` a note,
    and a walk's first window reads it."""
    ns = _namespace("tombstoned")
    await _set(ns, "up/gone", "What up/gone says first.")
    await _set(ns, "dep/gone", "dep/gone rests on up/gone.")
    await _edges(ch, ns, _CHAIN)
    await ch.execute(
        """
        INSERT INTO loom.operator_edges
            (org, namespace, from_key, to_key, relation, author, created_at, tombstoned_at)
        SELECT {org:String}, {ns:String}, 'dep/gone', 'up/gone', 'depends_on', 'fixture',
               now() - toIntervalMonth(number), if(number = 0, now(), NULL)
        FROM numbers(2)
        """,
        params={"org": ORG, "ns": ns},
    )
    await asyncio.sleep(1.1)  # the second dep/gone was written has passed
    await _set(ns, "up/gone", "What up/gone says now.")
    return ns


@contextmanager
def _reader_of(*namespaces: str) -> Iterator[None]:
    """In-process calls in this block act as a writer token holding `namespaces`, so a
    search of `all_mine` reads them all."""
    from server.auth.context import current_auth, set_current_auth
    from server.auth.jwt import AuthInfo
    from server.operations.base import Role

    before = current_auth()
    set_current_auth(
        AuthInfo(
            subject="upstream-cost@loom.test",
            org=ORG,
            namespaces=namespaces,
            roles=(Role.WRITER,),
            is_service_account=False,
        )
    )
    try:
        yield
    finally:
        set_current_auth(before)


async def test_no_edge_page(ch: Any, page: Page, monkeypatch: pytest.MonkeyPatch) -> None:
    """Fails when a search over namespaces without a counted edge reads the edges more
    than once in a namespace it serves rows from, selects more than one granule of a
    part for each served key, or reads the served rows' histories."""
    from server.memory.api.models_search import MemorySearchInput
    from server.memory.app.search.handler import handle_memory_search
    from server.memory.store import operator_edges, upstream_reads

    run = _run()
    counted_edges, ladder_versions = operator_edges.counted_edges, upstream_reads.ladder_versions
    ladders: list[Any] = []

    async def edges_of(org: str, namespace: str, *args: Any, **kwargs: Any) -> Any:
        with query_tag(f"{run}.edges.{namespace}"):
            return await counted_edges(org, namespace, *args, **kwargs)

    async def ladder(*args: Any, **kwargs: Any) -> Any:
        ladders.append(args)
        return await ladder_versions(*args, **kwargs)

    monkeypatch.setattr(operator_edges, "counted_edges", edges_of)
    monkeypatch.setattr(upstream_reads, "ladder_versions", ladder)
    with query_tag(run), _reader_of(page.chained, page.bare):
        out = await handle_memory_search(
            MemorySearchInput(
                org=ORG,
                namespace=page.chained,
                query=QUERY,
                search_mode="lexical",
                namespace_scope="all_mine",
                top_k=2 * len(page.keys),
            )
        )
    served = {
        ns: {h.memory_key for h in out.results if h.namespace == ns}
        for ns in (page.chained, page.bare)
    }
    assert all(served.values()), served
    reads = [r for r in await _logged(ch, run) if r["edges"]]
    assert sorted(r["tag"] for r in reads) == sorted(f"{run}.edges.{ns}" for ns in served)
    for r in reads:
        ns = r["tag"].removeprefix(f"{run}.edges.")
        if ns == page.chained:
            # The million edges are there: the served keys fall in every month's part.
            assert r["parts"] >= MONTHS, r
        # A served key holds no edge, so in a part it falls inside one granule.
        assert r["marks"] <= len(served[ns]) * r["parts"], r
        assert r["read_rows"] <= FINAL_READS * r["marks"] * GRANULE, r
    assert ladders == []


async def test_lister_rows_read(ch: Any, mixed: str, monkeypatch: pytest.MonkeyPatch) -> None:
    """Fails when the worklist's walk over a million edges, nine in ten not counted,
    reads more edge rows in a window than `SCAN_ROWS` and what a read takes around its
    range in each part, takes more windows than the edge rows make, or misses a note."""
    from server.identity.domain.read_scope import WHOLE_NAMESPACE
    from server.memory.app import upstream_worklist
    from server.memory.app.upstream_worklist import SCAN_ROWS
    from server.memory.store import operator_edges

    run = _run()
    windows = 0
    window_end, counted_edge_window = operator_edges.window_end, operator_edges.counted_edge_window

    async def end(*args: Any, **kwargs: Any) -> Any:
        nonlocal windows
        windows += 1
        with query_tag(f"{run}.end.{windows}"):
            return await window_end(*args, **kwargs)

    async def window(*args: Any, **kwargs: Any) -> Any:
        with query_tag(f"{run}.window.{windows}"):
            return await counted_edge_window(*args, **kwargs)

    monkeypatch.setattr(operator_edges, "window_end", end)
    monkeypatch.setattr(operator_edges, "counted_edge_window", window)
    with query_tag(run):
        found = await upstream_worklist.evaluate(
            ORG, mixed, scope=WHOLE_NAMESPACE, slice_s=120, mode="list", op="namespace.worklist"
        )
    assert not found.capped
    assert sorted(f.row.memory_key for f in found.flagged) == [f"dep/{i}" for i in range(NOTES)]
    # No key holds two edges, so a window holds SCAN_ROWS + 1 edge rows, the last one
    # the rest: ten windows for the namespace's EDGES + NOTES.
    assert windows == -(-(EDGES + NOTES) // (SCAN_ROWS + 1))
    reads = [r for r in await _logged(ch, run) if r["edges"]]
    assert sorted(r["tag"] for r in reads) == sorted(
        f"{run}.{step}.{i}" for step in ("end", "window") for i in range(1, windows + 1)
    )
    for r in reads:
        if ".end." in r["tag"]:
            # Read in key order: each part's stream takes up to two blocks past the rows
            # the window's end is found in.
            assert r["read_rows"] <= SCAN_ROWS + 1 + 2 * r["parts"] * BLOCK, r
        else:
            # Under FINAL, the window's key range: its rows and, in each part, a granule
            # at either end.
            assert r["marks"] <= (SCAN_ROWS + 1) // GRANULE + 1 + 2 * r["parts"], r
            assert r["read_rows"] <= FINAL_READS * r["marks"] * GRANULE, r


async def _health(ch: Any, namespace: str, monkeypatch: pytest.MonkeyPatch) -> Any:
    """`memory.health`'s answer on `namespace`, the statements it read the edges with, and
    the slice and duration of each count it ran."""
    from server.memory.api.models_admin import MemoryHealthInput
    from server.memory.app import upstream_worklist
    from server.memory.app.health import handle_memory_health

    run = _run()
    counts: list[tuple[float, float]] = []
    evaluate = upstream_worklist.evaluate

    async def timed(*args: Any, **kwargs: Any) -> Any:
        began = time.perf_counter()
        try:
            return await evaluate(*args, **kwargs)
        finally:
            counts.append((kwargs["slice_s"], time.perf_counter() - began))

    monkeypatch.setattr(upstream_worklist, "evaluate", timed)
    with query_tag(run):
        out = await handle_memory_health(MemoryHealthInput(org=ORG, namespace=namespace))
    reads = [r for r in await _logged(ch, run) if r["edges"]]
    return out.staleness, reads, counts


async def test_health_without_a_counted_edge(
    ch: Any, page: Page, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fails when `memory.health` on a namespace of a million edges, none counted, reads
    the edges more than once, reads past the namespace's own edges or counts notes."""
    staleness, reads, counts = await _health(ch, page.chained, monkeypatch)
    assert (staleness.upstream_flagged, staleness.upstream_flagged_lower_bound) == (0, False)
    assert staleness.upstream_edges is False
    assert counts == []
    [read] = reads
    # Finding no counted edge, the read scans the namespace's edges, and only them.
    assert EDGES <= read["read_rows"] <= EDGES + 2 * read["parts"] * GRANULE, read


async def _cut_count(ch: Any, namespace: str, monkeypatch: pytest.MonkeyPatch) -> Any:
    """`memory.health`'s staleness on `namespace`, which may hold a counted edge, once
    its one count ended inside its slice."""
    from server.memory.app.upstream_worklist import HEALTH_SLICE_S

    staleness, _, counts = await _health(ch, namespace, monkeypatch)
    assert staleness.upstream_edges is True
    [(slice_s, took)] = counts
    assert slice_s <= HEALTH_SLICE_S
    assert took <= slice_s + CUT_WITHIN_S, (took, slice_s)
    return staleness


async def test_health_slice(ch: Any, mixed: str, monkeypatch: pytest.MonkeyPatch) -> None:
    """Fails when `memory.health`'s count on a namespace of a million edges, a tenth of
    them counted, runs past its slice, or answers more than the notes there are or,
    cut, does not say it is a floor. A walk of the whole namespace takes many times the
    slice, so the count is cut."""
    staleness = await _cut_count(ch, mixed, monkeypatch)
    assert staleness.upstream_flagged_lower_bound
    assert staleness.upstream_flagged is not None and staleness.upstream_flagged <= NOTES


async def test_health_slice_after_a_deletion(
    ch: Any, tombstoned: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fails when `memory.health`'s count on a namespace of a million edges whose one
    counted edge was deleted in a later month partition runs past its slice or counts the
    note the edge's older row would give: that row makes the namespace one that may hold
    a counted edge."""
    staleness = await _cut_count(ch, tombstoned, monkeypatch)
    assert staleness.upstream_flagged == 0
