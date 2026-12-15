"""`loom rename-plan`: the code index's plan to rename a definition, a page at a time, or
with `--patch` the whole diff for `git apply`.

  loom rename-plan Foo Account --namespace code-api
  loom rename-plan pkg/models.py:12 Account --namespace code-api --offset 40
  loom rename-plan Foo Account --namespace code-api --patch \\
    | git -C "$(git rev-parse --show-toplevel)" apply --3way

The command asks `code.rename_plan` to rename the definition NAME (its name, or the
path:line of its own line; `--symbol-id` names it by its index id instead) to NEW_NAME at
the commit the index holds, `as_of`. The server writes nothing: it answers the diff and
the sites it could not bind.

Without `--patch` it prints one page of the plan as the server's JSON; the page's
`next_offset` is the `--offset` of the next one.

`--patch` runs inside a checkout of the repository. It sends the files that differ from
`as_of` there, tracked or untracked, as `changed_paths`, so the diff leaves them alone and
lists their sites, and prints every page's diff on standard output byte for byte. On
standard error it prints the verdict and the counts, then each cause of the sites the
plan could not bind with its next step once and those sites below it, then the
`local_check` line to run after applying, then what the server did not apply or could
not read.

`--include-mentions` also lists the comments, strings and docs that still name it.

Exit 0 for a complete plan. Exit 1 when the plan leaves sites to rename by hand, or is a
TypeScript or JavaScript plan, which is never complete (`scope_only`: run the project's
type check and tests after applying); with `--patch` the diff is printed. Exit 2 for a
usage error, a request the server refuses as invalid, and `--patch` outside a checkout.
Exit 3 when the server refuses the rename or the rename is over a plan's caps; with
`--patch` nothing is printed on standard output and standard error says why. Exit 4 when
`as_of` is not in this clone (`git fetch`, then run it again) or git cannot list the
files that differ from it. Exit 5 when the server needs a session and none is stored
(`loom login`), when the server answers an error or cannot be reached, and when the
index's commit or the files changed in the checkout keep moving while the plan is made.
"""

from __future__ import annotations

import argparse
import asyncio
import contextlib
import json
import re
import sys
from collections.abc import Mapping
from typing import Any

from loom import _checkout, cli_output
from loom.cli_curator import _line, _plural, _session_options
from loom.cli_repo_groups import _agent, _mappings
from loom.errors import AuthInvalid, ValidationError

OP = "code.rename_plan"
# The server's limit on `changed_paths` (CodeRenamePlanInput); a test holds them equal.
CHANGED_PATHS_MAX = 5_000
# Calls one --patch run makes: the plan, the plan without the checkout's changed files,
# and once more when the index's commit or the files changed in the checkout moved
# between those two, or past the server's limit the second plan edited a changed file
# its call left out.
_CALLS = 3
# Listing the checkout's changes reads every file's metadata; a hung git still ends.
_LIST_TIMEOUT_S = 60.0
_EXIT = {"complete": 0, "review_unresolved": 1}  # any other verdict exits 3
_SITE = re.compile(r"(.*?):(\d+):(.*)", re.DOTALL)  # path:line:text
# The server words this step for an agent that reads the reply; this command has a flag.
_STEPS = {"mentions_unlisted": "run again with --include-mentions to list them"}


def _offset(text: str) -> int:
    try:
        offset = int(text)
    except ValueError:
        offset = -1
    if offset < 0:
        raise argparse.ArgumentTypeError(f"a file offset of 0 or more, got {text!r}")
    return offset


def add_parser(sub: Any) -> None:
    p = sub.add_parser(
        "rename-plan",
        help="print a rename plan, or with --patch the whole diff for git apply",
        description=__doc__,
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    p.add_argument(
        "name", metavar="NAME", help="the definition: its name, or the path:line of its own line"
    )
    p.add_argument("new_name", metavar="NEW_NAME", help="the new identifier")
    p.add_argument("--namespace", required=True, metavar="NS", help="the repository's namespace")
    p.add_argument(
        "--symbol-id", default="", metavar="ID", help="the definition's index id; wins over NAME"
    )
    output = p.add_mutually_exclusive_group()
    output.add_argument(
        "--patch",
        action="store_true",
        help="print every page's diff for git apply, leaving out the files this checkout "
        "changed since as_of",
    )
    output.add_argument(
        "--offset",
        type=_offset,
        metavar="N",
        help="print the page that starts at this file: the next_offset of the page before "
        "(default 0)",
    )
    p.add_argument(
        "--include-mentions",
        action="store_true",
        help="list the comments, strings and docs that still name it",
    )
    _session_options(p)


def run(args: argparse.Namespace, base_url: str | None) -> int:
    """Run `loom rename-plan`; the exit code, one per outcome."""
    top = _checkout.toplevel() if args.patch else None
    if args.patch and top is None:
        print("loom rename-plan: --patch runs inside a checkout of the repository", file=sys.stderr)
        return 2
    try:
        return asyncio.run(_run(args, base_url, top))
    except cli_output.FAILURES as e:
        cli_output.report("rename-plan", e)
        return 2 if isinstance(e, ValidationError) else 5


async def _run(args: argparse.Namespace, base_url: str | None, top: str | None) -> int:
    body = {
        "namespace": args.namespace,
        "name": args.name,
        "symbol_id": args.symbol_id,
        "new_name": args.new_name,
        "include_mentions": args.include_mentions,
    }
    async with contextlib.AsyncExitStack() as stack:
        try:
            agent = await stack.enter_async_context(_agent(args, base_url))
        except ValueError as e:
            # Options that contradict each other, such as --profile and another --server.
            cli_output.report("rename-plan", e)
            return 2
        try:
            if top is not None:
                return await _patch(agent, {**body, "format": "patch"}, top, args)
            reply = await agent.call(OP, {**body, "offset": args.offset or 0})
        except AuthInvalid:
            # A single-user server answers a call without a session, so only its refusal
            # says that one is needed.
            if agent.transport.has_credential:
                raise
            server = cli_output.server_shown(agent.transport.base_url)
            login = cli_output.printed_command(["loom", "login"], cli_output.login_words(args))
            print(f"loom: not signed in to {_line(server)}; run {login}", file=sys.stderr)
            return 5
        print(json.dumps(reply, indent=2))
        return _EXIT.get(str(reply.get("verdict")), 3)


async def _patch(agent: Any, body: dict[str, Any], top: str, args: argparse.Namespace) -> int:
    """The whole plan, made without the files that differ from its `as_of` in the
    checkout at `top`: its diff on standard output, its report on standard error."""
    changed: list[str] = []
    edited: set[str] = set()  # the files any reply's plan edited
    for _ in range(_CALLS):
        reply = await agent.call(OP, body)
        verdict = str(reply.get("verdict"))
        if verdict not in _EXIT:
            print(_summary(reply, args), file=sys.stderr)
            cli_output.print_notes(reply)
            return 3
        as_of = str(reply.get("as_of") or "")
        if not _in_clone(top, as_of):
            print(
                f"loom: {_line(as_of)} is not in this clone; git fetch, then run again",
                file=sys.stderr,
            )
            return 4
        now = _changed(top, as_of)
        if now is None:
            print(
                f"loom rename-plan: git could not list the files that differ from {as_of}",
                file=sys.stderr,
            )
            return 4
        touched = {str(f.get("path")) for f in _mappings(reply.get("files"))}
        # The plan was asked to leave out every file that differs from its as_of, and its
        # diff edits none of them: past the server's limit a call sends only some.
        if now == changed and not touched.intersection(now):
            # Bytes, so a CRLF file's carriage returns reach git apply on every platform.
            sys.stdout.buffer.write(str(reply.get("diff") or "").encode("utf-8"))
            sys.stdout.flush()
            print(_summary(reply, args), file=sys.stderr)
            cli_output.print_notes(reply)
            return _EXIT[verdict]
        changed = now
        edited |= touched
        body = {**body, "changed_paths": _sent(changed, edited)}
    print(
        "loom rename-plan: the index's commit or the files changed in this checkout kept "
        "moving while the plan was made; run it again",
        file=sys.stderr,
    )
    return 5


def _in_clone(top: str, as_of: str) -> bool:
    """Whether `as_of` is a commit of the clone at `top`. A value that is not a commit id
    never reaches git, which could read it as an option."""
    return (
        bool(_checkout.COMMIT.fullmatch(as_of))
        and _checkout.git(["cat-file", "-e", f"{as_of}^{{commit}}"], top) is not None
    )


def _changed(top: str, as_of: str) -> list[str] | None:
    """The paths of the checkout at `top` that differ from `as_of`: tracked ones, a
    deleted or renamed file under its old name too, then untracked ones git does not
    ignore; repository-relative, sorted. A path that is not UTF-8 is left out, since a
    request cannot carry it. None when git fails or does not finish."""
    paths: set[str] = set()
    for args in (
        ["diff", "-z", "--name-only", "--no-renames", as_of, "--"],
        ["ls-files", "-z", "-o", "--exclude-standard"],
    ):
        done = _checkout.run_git(args, top, _LIST_TIMEOUT_S)
        if done is None or done[0] != 0:
            return None
        for raw in filter(None, done[1].split(b"\0")):
            with contextlib.suppress(UnicodeDecodeError):
                paths.add(raw.decode("utf-8"))
    return sorted(paths)


def _sent(changed: list[str], edited: set[str]) -> list[str]:
    """The changed paths a call sends: all of them, or past the server's limit first the
    files a reply edited, so the next plan leaves those out."""
    if len(changed) <= CHANGED_PATHS_MAX:
        return changed
    return sorted(changed, key=lambda path: path not in edited)[:CHANGED_PATHS_MAX]


def _list(value: object) -> list[Any]:
    return value if isinstance(value, list) else []


def _site(site: object) -> str:
    """A `path:line:text` site as its report line: `  path:line  text`."""
    text = str(site or "")
    found = _SITE.fullmatch(text)
    return "  " + _line(f"{found[1]}:{found[2]}  {found[3]}".rstrip() if found else text)


def _summary(reply: Mapping[str, Any], args: argparse.Namespace) -> str:
    """What `--patch` prints on standard error: the verdict and the counts; each cause
    with its next step, once, and its sites below it; an ambiguous name's candidates; the
    mentions listed; and, with a diff, the `local_check` line."""
    target = reply.get("target")
    target = target if isinstance(target, Mapping) else {}
    verdict = str(reply.get("verdict"))
    old, new = target.get("old_name") or args.name, target.get("new_name") or args.new_name
    as_of = f" at {reply['as_of']}" if reply.get("as_of") else ""
    lines = [
        _line(
            f"{verdict}: {old} -> {new}{as_of}: {_plural(reply.get('files_count') or 0, 'file')}, "
            f"{_plural(reply.get('edits_count') or 0, 'edit')}, "
            f"{reply.get('unresolved_count') or 0} unresolved, "
            f"{_plural(reply.get('mentions_count') or 0, 'mention')}"
        )
    ]
    sites: dict[str, list[str]] = {}
    for row in _mappings(reply.get("unresolved")):
        sites.setdefault(str(row.get("cause") or ""), []).append(_site(row.get("site")))
    steps = reply.get("next_steps")
    steps = steps if isinstance(steps, Mapping) else {}
    for cause in dict.fromkeys([*_list(reply.get("causes")), *sites]):
        if cause == "crlf_file":  # a step for a typed patch: this command writes the bytes
            continue
        step = _STEPS.get(cause) or steps.get(cause) or ""
        lines.append(_line(f"{cause}: {step}".rstrip()))
        lines += sites.get(cause, [])
    if candidates := _mappings(reply.get("candidates")):
        lines.append("candidates: run again with --symbol-id set to the one to rename")
        lines += [
            "  " + _line(f"{c.get('symbol_id')}  {c.get('site')}  {c.get('qualified_name')}")
            for c in candidates
        ]
    if mentions := _list(reply.get("mentions")):
        lines.append("mentions: comments, strings and docs that still name it")
        lines += [_site(m) for m in mentions]
    if verdict in _EXIT and reply.get("local_check"):
        lines.append(f"local_check: {_line(reply['local_check'])}")
    return "\n".join(lines)
