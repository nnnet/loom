"""`loom why`: why lines of a file exist, from the merged pull requests that last changed
them to the runs that made those changes and the decisions linked to the file.

  loom why src/billing/rounding.py:40-60
  loom why src/billing/rounding.py:42 --at 1a2b3c4d
  loom why lib/x.py:10-12 --repo github.com/acme/api --json

In a checkout the repository is the checkout's origin, the path is read from the current
directory, and the lines are read as of the newest commit of HEAD that the origin's
default branch holds (`--at` names another commit). The server places those lines at the
commit it indexed, so lines your branch moved still name the right change. A file that
differs from that commit in the checkout is named on standard error: its line numbers
may not be the ones read. When the indexed commit does not contain that commit yet, as
right after a pull, the lines are read at the indexed commit, where the checkout's line
numbers may name other lines: standard error says so, and `--json` adds
`at_commit_refused` to the answer. Outside a checkout, with `--namespace` and no
`--repo`, or with a `--repo` that names another repository than the checkout's origin,
`--repo` or `--namespace` (a code namespace, such as a release branch's) names the
repository, the path is the file's path in it, and the lines are read at the indexed
commit.

The answer names each pull request with the runs you can read linked to it: their goal,
what they did and dropped, the decisions they recorded, their checks and the
requirements no check covered. A run in a namespace you cannot read is not shown or
counted. Then the decisions and constraints linked to the file. When no change can be
named, each reason is printed. A part of the answer that could not be read, such as the
runs of the pull requests, is named on standard error. `--json` prints the server's
answer as served, with `at_commit_refused` added as above.

Exit 0 for every answer, one that names no change included. Exit 2 when the command
could not run: a malformed range, no repository named outside a checkout, a refusal of
the server, a server out of reach, or a server that does not serve `code.why`.
"""

from __future__ import annotations

import argparse
import asyncio
import json
import re
import sys
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, replace
from datetime import date
from typing import TYPE_CHECKING, Any

from loom import _checkout
from loom.cli_curator import _session_options
from loom.cli_docs import EXIT_FAILED, _escaped, line, refuse_not_applied
from loom.cli_output import print_note_lines, print_notes
from loom.cli_person import TEXT, ago, day, person_session, refused, require_op
from loom.errors import LoomError, NotAppliedError, ValidationError

if TYPE_CHECKING:
    from loom.agent import Agent

OP = "code.why"
# Why no change could be named, by the answer's cause, in the words the dashboard prints
# (tests/fixtures/code_words.json holds them for both).
WHY_CAUSE_WORDS: Mapping[str, str] = {
    "no_ledger": "PR history has recorded no merged pull request yet.",
    "path_not_at_head": "This file is not at the indexed commit.",
    "line_changed_since_at": "These lines changed after the commit they were read at.",
    "range_past_end": "These lines are past the end of the file at the indexed commit.",
    "blame_timed_out": "Reading the history of these lines took too long. Try fewer lines.",
    "window_unresolved": "Loom could not tell which merges to read for these lines.",
}
WHY_FALLBACK = "Loom could not tell which change wrote these lines ({cause})."
# The causes `TEXT` words.
_TEXT_CAUSES = ("pr_history_off", "repo_not_indexed")
# The `reason` of the server's refusal of an `at_commit` the indexed head does not contain.
_OUTSIDE_HEAD = "outside_indexed_head"
_RANGE = re.compile(r"(\d+)(?:-(\d+))?")


def _commit(text: str) -> str:
    if not _checkout.COMMIT.fullmatch(text):
        raise argparse.ArgumentTypeError(f"a commit sha of 7 to 40 hex characters, got {text!r}")
    return text


def _limit(text: str) -> int:
    value = int(text) if text.isdigit() else 0
    if not 1 <= value <= 5:
        raise argparse.ArgumentTypeError(f"a number from 1 to 5, got {text!r}")
    return value


def add_parser(sub: Any) -> None:
    p = sub.add_parser(
        "why",
        help="print why lines of a file exist: the pull requests, runs and decisions behind them",
        description=__doc__,
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    p.add_argument("target", metavar="PATH:L1[-L2]", help="the file and its lines, 1-based")
    p.add_argument(
        "--repo",
        help="the repository: owner/name, host/owner/name, a remote URL or a code namespace "
        "(default: the checkout's origin)",
    )
    p.add_argument(
        "--at", type=_commit, metavar="SHA", help="the commit the line numbers are read at"
    )
    p.add_argument(
        "--limit-prs",
        type=_limit,
        default=3,
        metavar="N",
        help="at most N pull requests, 1 to 5 (default 3)",
    )
    p.add_argument(
        "--namespace",
        metavar="NS",
        help="the code namespace to read, such as a release branch's; without --repo, PATH "
        "is the file's path in the repository",
    )
    p.add_argument("--json", action="store_true", help="print the server's answer")
    _session_options(p)


def parse_target(target: str) -> tuple[str, int, int] | None:
    """(path, first line, last line) of `PATH:L1` or `PATH:L1-L2`; None unless
    `L2 >= L1 >= 1`."""
    path, sep, lines = target.rpartition(":")
    found = _RANGE.fullmatch(lines) if sep and path else None
    if found is None:
        return None
    first = int(found.group(1))
    last = int(found.group(2) or first)
    return (path, first, last) if last >= first >= 1 else None


def _usage(message: str) -> int:
    print(_escaped(f"loom why: {message}"), file=sys.stderr)
    return EXIT_FAILED


@dataclass(frozen=True, slots=True)
class _Ask:
    """What one `loom why` sends, and what it knows of the commit the lines are read at."""

    path: str
    lines: tuple[int, int]
    repo: str
    at: str = ""
    # `at` is the checkout's pushed commit, not one `--at` named: when the indexed head
    # does not contain it yet, the lines are read again at the indexed head.
    pushed: bool = False
    # The checkout's file differs from its copy in `at`.
    differs: bool = False


def run(args: argparse.Namespace, base_url: str | None) -> int:
    """Run `loom why`; its exit code."""
    parsed = parse_target(args.target)
    if parsed is None:
        return _usage(f"{args.target}: name the lines as PATH:L1 or PATH:L1-L2, L2 not below L1")
    path, first, last = parsed
    repo, at, pushed, differs = args.repo or "", args.at or "", False, False
    checkout = _checkout.find()
    if checkout is not None and _reads_checkout(repo, args.namespace, checkout):
        try:
            path = _checkout.relative_path(checkout, path)
        except ValueError as e:
            return _usage(str(e))
        # the canonical remote, never a URL `--repo` named: it can hold a credential
        repo, pushed = checkout.remote, not at
        at = at or _checkout.pushed_commit(checkout)
        differs = bool(at) and _checkout.differs(checkout, path, at)
    else:
        repo = _checkout.canonical_remote(repo) or repo
    if not repo and not args.namespace:
        where = (
            "this checkout has no origin that names a repository"
            if checkout is not None
            else "this directory is not a checkout of a repository"
        )
        return _usage(f"pass --repo; {where}")
    ask = _Ask(path, (first, last), repo, at, pushed=pushed, differs=differs)
    return asyncio.run(_run(args, base_url, ask))


def _reads_checkout(repo: str, namespace: str | None, checkout: _checkout.Checkout) -> bool:
    """Whether the path and commit come from `checkout`: `--repo` names the checkout's
    origin (its host/owner/name, or its owner/name when it names no host), or neither
    `--repo` nor `--namespace` is given. A code namespace, named by either, or another
    repository is read as outside a checkout: the server resolves its repository."""
    if not repo:
        return not namespace
    if not checkout.remote:
        return False
    full = _checkout.canonical_remote(repo)
    if full:
        return full == checkout.remote
    return _checkout.owner_name(repo) == _checkout.owner_name(checkout.remote)


async def _run(args: argparse.Namespace, base_url: str | None, ask: _Ask) -> int:
    refusal: dict[str, str] = {}
    try:
        async with person_session(args, base_url) as agent:
            if (code := await require_op(agent, "why", OP)) is not None:
                return code
            try:
                answer = await _why(agent, args, ask)
            except ValidationError as e:
                if not (ask.pushed and e.detail.get("reason") == _OUTSIDE_HEAD):
                    raise
                # The indexed head does not contain the checkout's pushed commit yet, as
                # right after a pull: the lines are read at the head. Any other refusal
                # (no file at the path, a change too large to place) exits 2.
                refusal = {"at_commit": ask.at, "message": str(e.detail.get("message") or e)}
                ask = replace(ask, at="", differs=False)
                answer = await _why(agent, args, ask)
    except NotAppliedError as e:
        return refuse_not_applied(e.fields, what="printed")
    except LoomError as e:
        return refused("why", e)
    if refusal:
        print(
            _escaped(
                f"The indexed head does not contain {refusal['at_commit'][:7]} yet: the lines "
                "are read at the indexed head, where this checkout's line numbers may name "
                "other lines"
            ),
            file=sys.stderr,
        )
    if ask.differs:
        at7 = ask.at[:7]
        print(
            _escaped(
                f"{ask.path} differs from {at7} in this checkout: the lines are read as of {at7}"
            ),
            file=sys.stderr,
        )
    if args.json:
        shown = {**answer, "at_commit_refused": refusal} if refusal else answer
        print(json.dumps(shown, indent=2, default=str))
        return 0
    for text in render(answer, ask.lines):
        print(line(text))
    noted = _unworded(answer.get("causes")) if _names_changes(answer) else []
    print_note_lines(f"degraded: {_escaped(c)}" for c in noted)
    print_notes(answer)
    return 0


async def _why(agent: Agent, args: argparse.Namespace, ask: _Ask) -> dict[str, Any]:
    return await agent.code.why(
        ask.path,
        ask.lines[0],
        ask.lines[1],
        repo=ask.repo,
        at_commit=ask.at,
        limit_prs=args.limit_prs,
        namespace=args.namespace or "",
    )


def cause_words(cause: str, since: str = "") -> str:
    """The sentence a cause prints."""
    if cause == "before_pr_history":
        return TEXT[cause].format(since=_day_text(since) or since)
    if cause in _TEXT_CAUSES:
        return TEXT[cause]
    return WHY_CAUSE_WORDS.get(cause) or WHY_FALLBACK.format(cause=cause)


def _names_changes(answer: Mapping[str, Any]) -> bool:
    """Whether the answer names the changes behind the lines: a `found` or
    `no_readable_run` verdict, or an `unknown` one that keeps its pull requests because
    their runs could not be read (`links_unread`)."""
    return answer.get("verdict") != "unknown" or bool(answer.get("prs"))


def _unworded(causes: object) -> list[str]:
    """The causes of an answer that names its changes which no sentence words: parts of
    the answer that were not read."""
    named = causes if isinstance(causes, list) else []
    return [str(c) for c in named if c not in WHY_CAUSE_WORDS]


def _day_text(text: object) -> str:
    try:
        return day(date.fromisoformat(str(text)[:10]))
    except ValueError:
        return ""


def render(answer: Mapping[str, Any], asked: tuple[int, int]) -> list[str]:
    """The answer as lines: where the lines moved, then each pull request with its runs,
    the direct pushes' runs and the related decisions; the sentence of a verdict that
    names no run, or one per cause of one that names no change. The causes no sentence
    words (`links_unread`) are the caller's degraded notes."""
    out: list[str] = []
    mapped = answer.get("mapped")
    if isinstance(mapped, Mapping) and mapped:
        out.append(
            f"Lines {asked[0]}-{asked[1]} at {str(mapped.get('from_commit'))[:7]} are lines "
            f"{mapped.get('start_line')}-{mapped.get('end_line')} at the indexed head "
            f"({str(mapped.get('to_commit'))[:7]})"
        )
    verdict = answer.get("verdict")
    causes = [str(c) for c in answer.get("causes") or []]
    if not _names_changes(answer):
        since = str(answer.get("pr_history_from") or "")
        return [*out, *(cause_words(c, since) for c in causes)] or [
            WHY_FALLBACK.format(cause="unknown")
        ]
    runs = [r for r in answer.get("runs") or [] if isinstance(r, Mapping)]
    for pr in answer.get("prs") or []:
        out.extend(_pr_lines(pr))
        out.extend(_runs_lines([r for r in runs if r.get("pr_number") == pr.get("pr_number")]))
    if direct := [r for r in runs if not r.get("pr_number")]:
        out.append("Pushed straight to the default branch:")
        out.extend(_runs_lines(direct))
    if verdict == "no_readable_run":
        out.append(TEXT["no_readable_run"])
    out.extend(WHY_CAUSE_WORDS[c] for c in causes if c in WHY_CAUSE_WORDS)
    if related := [d for d in answer.get("related_decisions") or [] if isinstance(d, Mapping)]:
        out.append("Related decisions:")
        out.extend(f"  {d.get('kind') or 'decision'}: {d.get('line') or ''}" for d in related)
    return out


def _pr_lines(pr: Mapping[str, Any]) -> list[str]:
    merged = _day_text(pr.get("merged_at"))
    when = f", merged {merged}" if merged else ""
    head = (
        f"#{pr.get('pr_number')} {pr.get('title') or ''} ({pr.get('author') or '-'}{when}) "
        f"lines {pr.get('lines_blamed') or 0}"
    )
    return [head, *([f"  {pr['url']}"] if pr.get("url") else [])]


def _runs_lines(runs: Sequence[Mapping[str, Any]]) -> list[str]:
    out: list[str] = []
    for r in runs:
        client = f" ({r['client']})" if r.get("client") else ""
        started = ago(r.get("started_at")) if r.get("started_at") else "-"
        source = f" [{r['link_source']}]" if r.get("link_source") else ""
        out.append(
            f"  run {r.get('run_id')} by {r.get('started_by') or '-'}{client}, started "
            f"{started}, {r.get('outcome') or '-'}{source}"
        )
        if r.get("presence_only"):
            out.extend(_checks_lines(r))
            hidden = TEXT["details_hidden"].format(
                person=r.get("started_by") or "its person", namespace=r.get("namespace")
            )
            out.append(f"    {hidden}")
            continue
        if r.get("goal"):
            out.append(f"    goal: {r['goal']}")
        summary = r.get("summary") or {}
        if summary.get("done"):
            out.append(f"    done: {summary['done']}")
        out.extend(f"    dropped: {d}" for d in summary.get("dropped") or [])
        for d in r.get("decisions") or []:
            out.append(f"    decision: {d.get('outcome') or d.get('scenario') or ''}")
            if d.get("alternatives"):
                out.append(f"      alternatives: {'; '.join(map(str, d['alternatives']))}")
            if d.get("answered_via"):
                out.append(f"      answered via {d['answered_via']}")
        out.extend(_checks_lines(r))
        uncovered = [q.get("id") for q in r.get("requirements") or [] if not q.get("covered")]
        if uncovered:
            out.append(f"    not covered: {', '.join(map(str, uncovered))}")
    return out


def _checks_lines(run: Mapping[str, Any]) -> list[str]:
    checks = [c for c in run.get("checks") or [] if isinstance(c, Mapping)]
    if not checks:
        return []
    return ["    checks: " + ", ".join(f"{c.get('name')} {c.get('latest')}" for c in checks)]
