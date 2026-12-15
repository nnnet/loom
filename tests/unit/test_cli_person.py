"""What the person commands share: times and days as the dashboard writes them, tables cut
to a terminal's width, the not-served check and the refusal line."""

from __future__ import annotations

from datetime import UTC, date, datetime
from types import SimpleNamespace
from typing import Any

import pytest
from loom import cli_person
from loom.errors import LoomError

NOW = datetime(2026, 12, 15, 12, 0, tzinfo=UTC).timestamp()


@pytest.mark.parametrize(
    ("seconds", "said"),
    [
        (30, "just now"),
        (59, "just now"),
        (5 * 60, "5 min ago"),
        (59 * 60, "59 min ago"),
        (3 * 3600, "3 h ago"),
        (23 * 3600, "23 h ago"),
        (24 * 3600, "1 d ago"),
        (30 * 3600, "1 d ago"),
        (47 * 3600, "1 d ago"),
        (2 * 86400, "2 d ago"),
    ],
)
def test_ago_rounds_down_to_whole_units(seconds: int, said: str) -> None:
    assert cli_person.ago(NOW - seconds, now=NOW) == said


def test_ago_reads_iso_text_and_datetimes_and_dashes_what_is_no_time() -> None:
    assert cli_person.ago("2026-12-15T09:00:00Z", now=NOW) == "3 h ago"
    assert cli_person.ago("2026-12-15 11:55:00", now=NOW) == "5 min ago"
    assert cli_person.ago(datetime(2026, 12, 14, 12, 0), now=NOW) == "1 d ago"
    for unreadable in ("", "soon", None, True, object()):
        assert cli_person.ago(unreadable, now=NOW) == "-"


@pytest.mark.parametrize(
    ("day", "said"),
    [
        (date(2026, 12, 3), "Dec 3"),
        (date(2026, 1, 31), "Jan 31"),
        (date(2025, 9, 20), "Sep 20, 2025"),
    ],
)
def test_day_names_the_year_only_outside_this_one(day: date, said: str) -> None:
    assert cli_person.day(day, today=date(2026, 12, 15)) == said


HEADER = ("PR", "TITLE", "AUTHOR", "MERGED")
ROWS = [
    ("#812", "Fix rounding of invoice totals in every currency", "alice-the-maintainer", "Dec 3"),
    ("#9", "Docs", "bob", "Nov 30"),
]


def test_a_table_pads_each_column_to_its_widest_cell() -> None:
    lines = cli_person.table(HEADER, ROWS)
    title, author = len(ROWS[0][1]), len(ROWS[0][2])
    assert lines[0] == f"PR    {'TITLE':<{title}}  {'AUTHOR':<{author}}  MERGED"
    assert lines[2] == f"#9    {'Docs':<{title}}  {'bob':<{author}}  Nov 30"
    assert all(line == line.rstrip() for line in lines)


def test_a_table_is_cut_to_the_width_in_the_order_given_and_never_below_a_floor() -> None:
    lines = cli_person.table(HEADER, ROWS, width=60, shrink=[1, (2, 8)])
    assert max(map(len, lines)) <= 60
    title = lines[1].split("  ")[1]
    assert title.endswith("…") and len(title) >= cli_person.CELL_FLOOR
    # the title alone was cut far enough; the author kept whole
    assert "alice-the-maintainer" in lines[1]
    narrow = cli_person.table(HEADER, ROWS, width=30, shrink=[1, (2, 8)])
    assert [len(c) for c in narrow[1].split("  ")[1:3]] == [cli_person.CELL_FLOOR, 8]
    assert len(narrow[1]) > 30  # the floors do not fit: printed whole past them
    assert cli_person.table(HEADER, ROWS, width=0, shrink=[1]) == cli_person.table(HEADER, ROWS)


def test_a_drop_column_is_left_out_below_its_width_and_kept_at_it() -> None:
    assert "AUTHOR" not in cli_person.table(HEADER, ROWS, width=99, drop={2: 100})[0]
    assert "AUTHOR" in cli_person.table(HEADER, ROWS, width=100, drop={2: 100})[0]
    assert "AUTHOR" in cli_person.table(HEADER, ROWS, drop={2: 100})[0]  # no width: no drop


class _Agent:
    def __init__(self, ops: set[str]) -> None:
        self.ops = ops

    async def capabilities(self) -> Any:
        return SimpleNamespace(has=lambda op: op in self.ops)


async def test_an_op_the_server_does_not_serve_exits_2(capsys) -> None:
    assert await cli_person.require_op(_Agent({"code.why"}), "why", "code.why") is None
    assert await cli_person.require_op(_Agent(set()), "why", "code.why") == 2
    assert capsys.readouterr().err == "loom why: the server does not serve code.why\n"


def test_a_refusal_prints_its_message_and_reason(capsys) -> None:
    err = LoomError("forbidden")
    err.detail = {"message": "no read on code-x", "reason": "FORBIDDEN"}
    assert cli_person.refused("why", err) == 2
    assert capsys.readouterr().err == "loom why: no read on code-x (FORBIDDEN)\n"
