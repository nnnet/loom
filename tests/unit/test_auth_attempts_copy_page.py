"""The upgrade's copy of ClickHouse's attempt rows (`attempts._copy_page`), on
clickhouse-local over the production table: each kind's rows still inside the longest
window it counts over (an hour, a day for `DAY_KINDS` and their releases), as 10-second
buckets of counts, in key order a page at a time from the last key copied, each page
reading from its cursor by the primary key."""

from __future__ import annotations

import asyncio
from datetime import UTC, datetime

import pytest

from server.auth import attempts
from tests.unit.clickhouse_local import CLICKHOUSE, LocalCH, ddl, run

pytestmark = pytest.mark.skipif(CLICKHOUSE is None, reason="needs the clickhouse binary")

A, B = "a" * 64, "b" * 64


def _rows(*values: tuple[str, str, int]) -> str:
    """Rows of (kind, key, seconds before the start of now's 10-second bucket): offsets
    31 and 32 share a bucket, as 30 and 31 would not."""
    listed = ", ".join(
        f"('{kind}', '{key}', toStartOfInterval(now64(3), toIntervalSecond(10)) - {ago})"
        for kind, key, ago in values
    )
    return f"INSERT INTO loom.auth_attempts (kind, key_sha256, at) VALUES {listed}"


def _page(ch: LocalCH, after: list[object] | None, limit: int) -> list[tuple[str, str, int]]:
    rows = asyncio.run(attempts._copy_page(ch, after, limit))
    assert all(r["bucket"].tzinfo == UTC for r in rows)
    return [(r["kind"], r["key_sha256"][:1], r["n"]) for r in rows]


def test_a_page_carries_what_each_kind_still_counts_in_key_order() -> None:
    ch = LocalCH(
        ddl("auth_attempts"),
        _rows(
            ("login.address", B, 31),
            ("login.address", A, 31),
            ("login.address", A, 32),  # the same bucket as the row before
            ("login.address", A, 601),
            ("login.address", A, 3700),  # past the hour every other kind counts over
            ("invite.mail.address", A, 3700),  # a day kind: kept
            ("invite.mail.address.ok", A, 3700),
            ("invite.mail.address", A, 90000),  # past the day
        ),
    )
    assert _page(ch, None, 100) == [
        ("invite.mail.address", "a", 1),
        ("invite.mail.address.ok", "a", 1),
        ("login.address", "a", 1),
        ("login.address", "a", 2),
        ("login.address", "b", 1),
    ]


def test_pages_go_on_from_the_last_key_copied() -> None:
    ch = LocalCH(
        ddl("auth_attempts"),
        _rows(("login.address", A, 30), ("login.address", A, 600), ("login.address", B, 30)),
    )
    first = asyncio.run(attempts._copy_page(ch, None, 2))
    assert [(r["key_sha256"][:1], r["n"]) for r in first] == [("a", 1), ("a", 1)]
    after = attempts.COPY.key(first[-1])
    assert after[:2] == ["login.address", A]
    assert datetime.fromtimestamp(after[2], UTC) == first[-1]["bucket"]
    assert _page(ch, after, 2) == [("login.address", "b", 1)]
    assert _page(ch, attempts.COPY.key(asyncio.run(attempts._copy_page(ch, after, 2))[-1]), 2) == []


def test_a_page_reads_from_its_cursor_by_the_primary_key() -> None:
    """The cursor prunes granules by the primary key and the buckets are counted in key
    order, so a page stops at its limit instead of reading every row after the cursor."""
    sent: list[tuple[str, dict[str, object]]] = []

    class Recorder:
        async def query_all(self, sql: str, params: dict[str, object], **_: object) -> list[object]:
            sent.append((sql, params))
            return []

    asyncio.run(attempts._copy_page(Recorder(), ["login.address", A, 0], 10))
    ((sql, params),) = sent
    setup = [ddl("auth_attempts"), _rows(("login.address", A, 30))]

    def explain(kind: str) -> str:
        return "\n".join(r["explain"] for r in run(setup, f"EXPLAIN {kind} {sql}", params))

    keys = [line for line in explain("indexes = 1").splitlines() if "Condition" in line]
    assert any("(key_sha256 in [" in line for line in keys), keys
    assert "AggregatingInOrderTransform" in explain("PIPELINE")
