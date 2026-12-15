"""`loom agent-use`: how coding agents used the code index, one line per repository.

  loom agent-use
  loom agent-use --repo-group platform --days 7
  loom agent-use --namespace code-api --branch code-api-release --client codex
  loom agent-use --json

The command asks `code.agent_use` for every repository you can read, a repository group
(`--repo-group`) or one repository (`--namespace`, any branch namespace of it; with
`--branch`, that branch alone), over the last `--days` days (1 to 180, default 28), for
every client or the one `--client` names.

It prints the report's summary, then one line per repository, busiest first: the reads
and searches code hooks checked, how many the index answered of those it could have, how
many answers the agent re-ran or worked around, and the estimated tokens the answers
saved, net of their size and of the reads that followed them. A repository's line adds
up its rows of every client and week. "not measured" stands where no client of the
repository has a measured saving. Then the report's notes, one per line, and how the
saving is estimated.

`--json` prints the server's answer as served. Without it, what the answer says the
server did not apply or could not read is printed on standard error, after the report.

Exit 0 for an answer, an empty one included: its summary says why it is empty. Exit 1
when the server refuses the request, as it does with SCOPE_TOO_LARGE when the scope holds
too many events for the op's budget: ask for fewer `--days`, one `--branch` or one
`--client`.
Exit 2 for `--branch` without `--namespace`, and with no stored session and no `--org`.
"""

from __future__ import annotations

import argparse
import asyncio
import json
import sys
from collections.abc import Mapping
from typing import Any

from loom.cli_curator import _line, _session_options
from loom.cli_output import login_words, print_notes, printed_command
from loom.cli_repo_groups import _agent

OP = "code.agent_use"
# The server's client ids (server/code/domain/clients.py CLIENT_IDS); a test holds them equal.
CLIENT_IDS = (
    "claude-code",
    "codex",
    "cursor",
    "copilot",
    "gemini",
    "opencode",
    "mcp",
    "sdk",
    "dashboard",
    "unknown",
)
_HEADER = (
    "REPO",
    "CHECKED",
    "ANSWERED (OF ELIGIBLE)",
    "RE-RAN OR WORKED AROUND (OF ANSWERS)",
    "EST. TOKENS SAVED",
)
# The columns of counts, aligned right.
_RIGHT = (False, True, False, False, True)


def _days(text: str) -> int:
    try:
        days = int(text)
    except ValueError:
        days = 0
    if not 1 <= days <= 180:
        raise argparse.ArgumentTypeError(f"a number of days from 1 to 180, got {text!r}")
    return days


def add_parser(sub: Any) -> None:
    p = sub.add_parser(
        "agent-use",
        help="print how coding agents used the code index, one line per repository",
        description=__doc__,
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    scope = p.add_mutually_exclusive_group()
    scope.add_argument(
        "--namespace", metavar="NS", help="one repository: any branch namespace of it"
    )
    scope.add_argument("--repo-group", metavar="GROUP", help="the repositories of a group")
    p.add_argument(
        "--branch", metavar="NS", help="one branch namespace of --namespace's repository"
    )
    p.add_argument(
        "--days", type=_days, default=28, metavar="N", help="days back from now (default 28)"
    )
    p.add_argument("--client", choices=CLIENT_IDS, help="report one client only")
    p.add_argument("--json", action="store_true", help="print the server's answer")
    _session_options(p)


def _ratio(value: object) -> tuple[int, int]:
    return (
        (int(value.get("num") or 0), int(value.get("den") or 0))
        if isinstance(value, Mapping)
        else (0, 0)
    )


def _repositories(rows: list[Any]) -> list[tuple[str, ...]]:
    """One line per repository, in the served order: its rows of every client and week
    added up, counts and each ratio's two counts alike; the saving of the rows that
    measure one, or "not measured" when none does."""
    sums: dict[str, list[int]] = {}
    saved: dict[str, int | None] = {}
    for r in rows:
        if not isinstance(r, Mapping):
            continue
        repo = str(r.get("repo") or "")
        counts = (
            int(r.get("checked") or 0),
            *_ratio(r.get("answered_of_eligible")),
            *_ratio(r.get("re_ran_or_worked_around")),
        )
        sums[repo] = [a + b for a, b in zip(sums.get(repo, [0] * 5), counts, strict=True)]
        net = r.get("tokens_saved_net")
        if isinstance(net, int):
            saved[repo] = (saved.get(repo) or 0) + net
        else:
            saved.setdefault(repo, None)
    return [
        (
            _line(repo),
            f"{checked:,}",
            f"{answered:,} of {eligible:,}",
            f"{undone:,} of {answers:,}",
            "not measured" if saved[repo] is None else f"{saved[repo]:,}",
        )
        for repo, (checked, answered, eligible, undone, answers) in sums.items()
    ]


def render(answer: Mapping[str, Any]) -> str:
    """The summary, the table of repositories, the notes and the method, apart by blank
    lines; the table and the notes only when the report has some."""
    blocks = [_line(answer.get("summary") or "")]
    rows = answer.get("rows")
    if lines := _repositories(rows if isinstance(rows, list) else []):
        cells = [_HEADER, *lines]
        widths = [max(len(line[i]) for line in cells) for i in range(len(_HEADER))]
        blocks.append(
            "\n".join(
                "  ".join(
                    cell.rjust(width) if right else cell.ljust(width)
                    for cell, width, right in zip(line, widths, _RIGHT, strict=True)
                ).rstrip()
                for line in cells
            )
        )
    notes = answer.get("notes")
    if texts := [
        _line(n.get("text")) for n in notes or [] if isinstance(n, Mapping) and n.get("text")
    ]:
        blocks.append("\n".join(["Notes:", *texts]))
    if method := answer.get("method"):
        blocks.append(_line(method))
    return "\n\n".join(blocks)


async def _run(args: argparse.Namespace, base_url: str | None) -> int:
    async with _agent(args, base_url) as agent:
        if not args.org and not agent.transport.has_credential:
            login = printed_command(["loom", "login"], login_words(args))
            print(f"loom agent-use: not signed in; run `{login}`, or pass --org", file=sys.stderr)
            return 2
        body = {
            "namespace": args.namespace or "",
            "branch": args.branch or "",
            "repo_group": args.repo_group or "",
            "since_days": args.days,
            "client": args.client or "",
        }
        answer = await agent.call(OP, body)
        print(json.dumps(answer, indent=2, default=str) if args.json else render(answer))
        if not args.json:
            print_notes(answer)
        return 0


def run(args: argparse.Namespace, base_url: str | None) -> int:
    """Run `loom agent-use`; a request the server refuses raises, as every command's
    does, and exits 1."""
    if args.branch and not args.namespace:
        print(
            "loom agent-use: --branch needs --namespace, the repository it is a branch of",
            file=sys.stderr,
        )
        return 2
    return asyncio.run(_run(args, base_url))
