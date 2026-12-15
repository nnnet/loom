"""A search page's turn-map read costs one granule of each read column per cited
revision: 2,000 maps of 600 turns (about 40 KB each) in one org, and the maps of 50
revisions spread across them read in one keyed `FINAL` read. Measured from
system.query_log on the configured ClickHouse; skips without LOOM_CH_HOST.

A defect this fails on: a table whose granules hold 8,192 rows (a page would read about
250 MB), a read that scans the org's maps instead of seeking each key, and a read that
takes the map columns in a second pass."""

from __future__ import annotations

import secrets
from typing import Any

import pytest

from tests.integration._resources import unique_org

pytestmark = pytest.mark.usefixtures("ch_target_required")

_MAPS = 2_000
_TURNS = 600
_PAGE = 50
_NAMESPACES = 5


@pytest.fixture
async def ch() -> Any:
    from server.core.ch import CHClient

    c = CHClient()
    await c.connect()
    yield c
    await c.disconnect()


async def _seed(ch: Any, org: str) -> None:
    """`_MAPS` maps of `_TURNS` turns, spread over `_NAMESPACES` namespaces."""
    turns = f"range({_TURNS})"
    await ch.execute(
        f"""
        INSERT INTO loom.discussion_turns
            (org, namespace, source_uri, revision, doc_id, kind, item_type, time_precision,
             turn_speaker, turn_speaker_ref, turn_start_ms, turn_end_ms, turn_file,
             turn_said_at, turn_char_start, turn_char_end, turn_permalink, turn_confidence,
             version)
        SELECT {{org:String}}, concat('ns', toString(number % {_NAMESPACES})),
               concat('https://api.zoom.us/v2/meetings/', toString(number), '/recordings'),
               1, generateUUIDv4(), 'meeting', 'recording', 'turn',
               arrayMap(i -> concat('Speaker ', toString(i % 4)), {turns}),
               arrayMap(i -> toInt32(i % 4), {turns}),
               arrayMap(i -> toInt64(i * 2000), {turns}),
               arrayMap(i -> toInt64(i * 2000 + 1500), {turns}),
               arrayMap(i -> toUInt16(1), {turns}),
               arrayMap(i -> toNullable(toDateTime64('2026-11-03 14:00:00', 3, 'UTC')
                   + toIntervalSecond(i * 2)), {turns}),
               arrayMap(i -> toUInt32(i * 60), {turns}),
               arrayMap(i -> toUInt32(i * 60 + 58), {turns}),
               arrayMap(i -> concat('turn-', toString(i)), {turns}),
               arrayMap(i -> toFloat32(0.9), {turns}),
               1
        FROM numbers({_MAPS})
        """,
        params={"org": org},
    )


async def _logged(ch: Any, tag: str) -> list[dict[str, Any]]:
    await ch.execute("SYSTEM FLUSH LOGS query_log")
    return await ch.query_all(
        """
        SELECT read_rows, read_bytes
        FROM system.query_log
        WHERE type = 'QueryFinish'
          AND (log_comment = {tag:String} OR startsWith(log_comment, {tag_sp:String}))
        """,
        params={"tag": tag, "tag_sp": f"{tag} "},  # a statement digest may follow the tag
    )


async def test_a_page_of_fifty_cited_revisions_reads_one_granule_each(ch: Any) -> None:
    from server.core.ch import set_query_tag
    from server.knowledge.store import discussion_turns

    org = unique_org("turn-cost")
    await _seed(ch, org)
    keys = [
        (
            f"ns{n % _NAMESPACES}",
            f"https://api.zoom.us/v2/meetings/{n}/recordings",
            1,
        )
        for n in range(0, _MAPS, _MAPS // _PAGE)
    ]
    tag = f"it.turn_cost.{secrets.token_hex(4)}"
    set_query_tag(tag)
    try:
        maps = await discussion_turns.turn_maps_many(org, keys, ch=ch)
    finally:
        set_query_tag("")
    assert len(maps) == _PAGE and all(len(m.turns) == _TURNS for m in maps.values())

    logged = await _logged(ch, tag)
    assert logged, "the read was not logged under its tag"
    rows = sum(int(q["read_rows"]) for q in logged)
    read = sum(int(q["read_bytes"]) for q in logged)
    print(f"{len(logged)} statements: {rows} rows, {read} B")
    # One 16-row granule per key at most; uncompressed bytes, about 32 MB for 50 maps.
    assert rows <= _PAGE * 16
    assert read <= 40 * 1024 * 1024
