"""What the commands a person reads at a terminal share: the session, the check that the
server serves an op, the sentences they print, and how they print times, days and
tables, the way the dashboard writes them."""

from __future__ import annotations

import argparse
import contextlib
import shutil
import sys
import time
from collections.abc import AsyncIterator, Mapping, Sequence
from datetime import UTC, date, datetime
from typing import TYPE_CHECKING

from loom.cli_docs import EXIT_FAILED, _escaped, docs_session

if TYPE_CHECKING:
    from loom.agent import Agent
    from loom.errors import LoomError

# The sentences these commands print, each once; the dashboard and the coding-agent
# plugins print the same words.
TEXT: Mapping[str, str] = {
    "no_readable_run": (
        "No run you can read is linked. Runs are shared through a team namespace or a grant."
    ),
    "pr_history_off": (
        "PR history is off on this deployment: an operator sets LOOM_CODE_PR_HISTORY_ENABLED=true."
    ),
    "repo_not_indexed": (
        "This repository is not indexed on this Loom: add it with Add repository on the "
        "Repositories page."
    ),
    "before_pr_history": "These lines were last changed before Loom's PR history begins ({since}).",
    "details_hidden": (
        "Details hidden: ask {person} for read on {namespace}, or share a team namespace"
    ),
    "no_such_run": "No run you can read has this id",
    "not_served": "loom {cmd}: the server does not serve {op}",
}
# The narrowest a `table` cell is cut to, unless the caller names another.
CELL_FLOOR = 12
_ELLIPSIS = "…"


@contextlib.asynccontextmanager
async def person_session(
    args: argparse.Namespace, base_url: str | None, *, consumer: str = ""
) -> AsyncIterator[Agent]:
    """An agent with the stored session on `--namespace` and `--org`, each from the token
    unless given, labelled `consumer` ('' leaves the label to the token), closed on the
    way out."""
    async with docs_session(args, base_url, consumer=consumer) as agent:
        yield agent


async def require_op(agent: Agent, cmd: str, *ops: str) -> int | None:
    """2, with the refusal printed, when the server does not serve one of `ops`; None
    when it serves them all."""
    caps = await agent.capabilities()
    for op in ops:
        if not caps.has(op):
            print(_escaped(TEXT["not_served"].format(cmd=cmd, op=op)), file=sys.stderr)
            return EXIT_FAILED
    return None


def refused(cmd: str, err: LoomError) -> int:
    """Print a refusal of the server, or why it could not be reached, with its reason (the
    error code when it names none); exit 2."""
    message = err.detail.get("message") or str(err)
    reason = err.detail.get("reason") or err.code
    print(_escaped(f"loom {cmd}: {message} ({reason})"), file=sys.stderr)
    return EXIT_FAILED


def _seconds(at: object) -> float | None:
    """Unix seconds of a datetime, an ISO-8601 text or a number; None when it is none."""
    if isinstance(at, datetime):
        stamp = at if at.tzinfo else at.replace(tzinfo=UTC)
        return stamp.timestamp()
    if isinstance(at, int | float) and not isinstance(at, bool):
        return float(at)
    if isinstance(at, str) and at.strip():
        try:
            return _seconds(datetime.fromisoformat(at.strip().replace(" ", "T")))
        except ValueError:
            return None
    return None


def ago(at: object, *, now: float | None = None) -> str:
    """How long ago `at` was, as the dashboard says it: "just now" under a minute, then
    whole units rounded down ("4 min ago", "3 h ago", "2 d ago"); "-" when `at` is not a
    time."""
    when = _seconds(at)
    if when is None:
        return "-"
    gone = (time.time() if now is None else now) - when
    if gone < 60:
        return "just now"
    if gone < 3600:
        return f"{int(gone // 60)} min ago"
    if gone < 86400:
        return f"{int(gone // 3600)} h ago"
    return f"{int(gone // 86400)} d ago"


def day(d: date, *, today: date | None = None) -> str:
    """A day as a list row writes it: "Dec 3", or "Dec 3, 2025" in another year than
    `today`'s (the UTC day for None)."""
    this_year = (today or datetime.now(UTC).date()).year
    text = f"{d:%b} {d.day}"
    return text if d.year == this_year else f"{text}, {d.year}"


def _cut(cell: str, width: int) -> str:
    return cell if len(cell) <= width else cell[: max(width - 1, 0)] + _ELLIPSIS


def table(
    header: Sequence[str],
    rows: Sequence[Sequence[str]],
    *,
    width: int = 0,
    shrink: Sequence[int | tuple[int, int]] = (),
    drop: Mapping[int, int] | None = None,
) -> list[str]:
    """The header, then one line per row: each column padded to its widest cell, columns
    two spaces apart, each line right-stripped. With `width` above 0, each column of
    `drop` is left out first when `width` is below its value; then the `shrink` columns
    are cut in the order given, each no narrower than its floor (an index alone:
    CELL_FLOOR; or `(index, floor)`), ending in "…", until the lines fit. A line the
    floors cannot fit prints whole past them."""
    kept = [i for i in range(len(header)) if not (width > 0 and drop and width < drop.get(i, 0))]
    lines = [[str(line[i]) for i in kept] for line in (header, *rows)]
    widths = [max(len(line[c]) for line in lines) for c in range(len(kept))]
    if width > 0:
        for spec in shrink:
            column, floor = spec if isinstance(spec, tuple) else (spec, CELL_FLOOR)
            if column not in kept:
                continue
            c = kept.index(column)
            over = sum(widths) + 2 * (len(widths) - 1) - width
            if over <= 0:
                break
            widths[c] = max(min(floor, widths[c]), widths[c] - over)
    return [
        "  ".join(_cut(cell, w).ljust(w) for cell, w in zip(line, widths, strict=True)).rstrip()
        for line in lines
    ]


def terminal_width() -> int:
    """The terminal's width when standard output is one; 0 when it is piped, whose output
    is never cut."""
    return shutil.get_terminal_size().columns if sys.stdout.isatty() else 0
