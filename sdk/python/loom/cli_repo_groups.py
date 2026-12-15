"""`loom repo-group`: list, set and delete the repository groups of an org.

  loom repo-group list
  loom repo-group list --namespace code-orders --json
  loom repo-group set platform --member code-orders --member code-web --description "Checkout"
  loom repo-group set platform --add code-billing --remove code-web
  loom repo-group delete platform

A repository group is a named set of 2 to 16 code namespaces of one org. A maintainer
(admin) of every member, old and new, sets or deletes it; the server names each member
you do not maintain.

`list` prints one line for each group with a member you read: its name, how many of its
members you read out of those you can see or count, whether you maintain it, and its
description. With `--namespace`, only the groups holding that namespace.

`set` with `--member` replaces the members, in the order given, and the description:
without `--description` the group has none. `--add` and `--remove`, together or apart,
change the members of the group as you read it, keep its description unless
`--description` gives one, and send the version read, or `--if-version` when given. An
added member goes last. When the group changed since the version read, the command says
so and exits 1: run it again. `--add` on a name no group has creates the group. A member
no longer indexed is not in the list, so such an edit drops it and prints it as removed.

`delete` asks before it deletes when it runs in a terminal, and needs `--yes` when it
does not. It prints the command that sets the group again.

`--json` prints the server's answer, and for a `set` that changes nothing, which sends
nothing, the group as read. Without it, what the answer printed says the server did not
apply or could not read is printed on standard error, after the text.

Exit 0 when the command did what it printed, also when no member changed. Exit 1 when
the server refuses, when the group changed meanwhile and when a delete is not
confirmed. Exit 2 with no stored session and no `--org`, for `--member` with `--add` or
`--remove`, and for a delete with no terminal and no `--yes`.
"""

from __future__ import annotations

import argparse
import asyncio
import contextlib
import json
import sys
from collections.abc import AsyncIterator, Mapping, Sequence
from typing import Any

from loom import cli_output
from loom.cli_curator import _line, _session_options
from loom.cli_declaration import agent_options
from loom.cli_output import print_notes
from loom.errors import PreconditionFailed

LIST, SET, DELETE = "code.repo_group.list", "code.repo_group.set", "code.repo_group.delete"
_HEADER = ("GROUP", "MEMBERS", "MAINTAINER", "DESCRIPTION")
_YES = ("y", "yes")


def add_parser(sub: Any) -> None:
    p = sub.add_parser(
        "repo-group",
        help="list, set and delete repository groups",
        description=__doc__,
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    actions = p.add_subparsers(dest="action", required=True)
    listing = actions.add_parser("list", help="one line for each group with a member you read")
    listing.add_argument("--namespace", help="only the groups holding this code namespace")
    setting = actions.add_parser("set", help="create a group, or set or change its members")
    setting.add_argument("name", help="the group: lowercase letters, digits and '-'")
    setting.add_argument(
        "--member",
        action="append",
        metavar="NS",
        help="a member, in the order replies list them (repeatable); replaces the members",
    )
    setting.add_argument(
        "--add", action="append", metavar="NS", help="add a member, last (repeatable)"
    )
    setting.add_argument("--remove", action="append", metavar="NS", help="remove a member")
    setting.add_argument("--description", help="the group's description, at most 280 characters")
    setting.add_argument(
        "--if-version",
        type=int,
        metavar="N",
        help="set only while the group is at version N (0: only create it)",
    )
    deleting = actions.add_parser("delete", help="delete a group")
    deleting.add_argument("name", help="the group")
    deleting.add_argument("--yes", action="store_true", help="delete without asking")
    for action in (listing, setting, deleting):
        action.add_argument("--json", action="store_true", help="print the server's answer")
        _session_options(action)


@contextlib.asynccontextmanager
async def _agent(args: argparse.Namespace, base_url: str | None) -> AsyncIterator[Any]:
    """An agent with the stored session, in `--org`, else the token's org; '' (the
    server's code org) for a token that names none or every org."""
    from loom.agent import Agent

    agent = Agent(
        args.org or "", "", "loom-cli", base_url=base_url, profile=args.profile, **agent_options()
    )
    try:
        if not args.org:
            claims = agent.transport.token_claims()
            org = claims.org if claims else None
            agent.org = org if org and org != "*" else ""
        yield agent
    finally:
        await agent.close()


def _mappings(value: object) -> list[Mapping[str, Any]]:
    return [v for v in value if isinstance(v, Mapping)] if isinstance(value, list) else []


async def _read(agent: Any, name: str) -> Mapping[str, Any] | None:
    """The group as the caller sees it; None when it sees no group of that name."""
    answer = await agent.call(LIST, {})
    return next((g for g in _mappings(answer.get("groups")) if g.get("repo_group") == name), None)


def _counted(group: Mapping[str, Any]) -> int:
    """The members a group holds that the caller can see or count."""
    return len(group.get("members") or []) + int(group.get("hidden_members") or 0)


def render_list(answer: Mapping[str, Any]) -> str:
    groups = _mappings(answer.get("groups"))
    if not groups:
        return "No repository group you can see."
    cells = [_HEADER]
    for g in groups:
        read = len(g.get("members") or []) - len(g.get("unreadable") or [])
        cells.append(
            (
                _line(g.get("repo_group")),
                f"{read}/{_counted(g)}",
                "yes" if g.get("maintainer") else "no",
                _line(g.get("description") or "-"),
            )
        )
    widths = [max(len(row[i]) for row in cells) for i in range(len(_HEADER))]
    return "\n".join(
        "  ".join(cell.ljust(width) for cell, width in zip(row, widths, strict=True)).rstrip()
        for row in cells
    )


def render_set(answer: Mapping[str, Any]) -> str:
    group = answer.get("group") or {}
    name = _line(group.get("repo_group"))
    if answer.get("created"):
        return f"created {name}: {len(group.get('members') or [])} members"
    added, removed = answer.get("added") or [], answer.get("removed") or []
    changes = [
        f"{verb} {', '.join(_line(m) for m in names)}"
        for verb, names in (("added", added), ("removed", removed))
        if names
    ]
    said = "; ".join(changes) or "no member changed"
    line = f"updated {name} (version {group.get('version')}): {said}"
    if removed:
        line += "\nremoved members no longer take part in repo_group reads"
    return line


def render_delete(answer: Mapping[str, Any], session: Sequence[str] = ()) -> str:
    """What was deleted, and the command that makes the group again, which ends with
    `session`, the session options the run was given."""
    name = str(answer.get("repo_group") or "")
    again = ["loom", "repo-group", "set", name]
    for member in answer.get("members") or []:
        again += ["--member", str(member)]
    return f"deleted {_line(name)}; recreate with: {cli_output.printed_command(again, session)}"


def _changed(
    args: argparse.Namespace, group: Mapping[str, Any] | None
) -> tuple[list[str], list[str]]:
    """The members `--add` and `--remove` leave of `group`, and a line for each that
    changes nothing."""
    members = [str(m) for m in (group or {}).get("members") or []]
    notes: list[str] = []
    for m in args.add or []:
        if m in members:
            notes.append(f"{m} is already a member of {args.name}")
        else:
            members.append(m)
    for m in args.remove or []:
        if m in members:
            members.remove(m)
        else:
            notes.append(f"{m} is not a member of {args.name}")
    return members, notes


async def _set(args: argparse.Namespace, agent: Any) -> int:
    body: dict[str, Any] = {"repo_group": args.name}
    group = None
    if args.member:
        body.update(members=args.member, description=args.description or "")
    else:
        group = await _read(agent, args.name)
        members, notes = _changed(args, group)
        for note in notes:
            print(_line(note), file=sys.stderr)
        held = group or {}
        description = held.get("description", "") if args.description is None else args.description
        if group and members == group.get("members") and description == group.get("description"):
            # Nothing to send: the group as read stands for the answer.
            print(
                json.dumps(group, indent=2, default=str)
                if args.json
                else f"no member changed in {_line(args.name)}"
            )
            return 0
        body.update(members=members, description=description, if_version=held.get("version", 0))
    if args.if_version is not None:
        body["if_version"] = args.if_version
    try:
        answer = await agent.call(SET, body)
    except PreconditionFailed:
        # Only a version this command read is worth reading again; the server's
        # answer explains a 409 on a create or on an `--if-version` the caller gave.
        if group is None or args.if_version is not None:
            raise
        print(f"{_line(args.name)} changed meanwhile; run again", file=sys.stderr)
        return 1
    print(json.dumps(answer, indent=2, default=str) if args.json else render_set(answer))
    if not args.json:
        print_notes(answer)
    return 0


def _confirmed(name: str, group: Mapping[str, Any] | None) -> bool:
    count = f" ({_counted(group)} members)" if group else ""
    print(f"Delete repository group {_line(name)}{count}? [y/N] ", end="", file=sys.stderr)
    sys.stderr.flush()
    return sys.stdin.readline().strip().lower() in _YES


async def _delete(args: argparse.Namespace, agent: Any) -> int:
    if not args.yes:
        if not _confirmed(args.name, await _read(agent, args.name)):
            print(f"kept {_line(args.name)}", file=sys.stderr)
            return 1
    answer = await agent.call(DELETE, {"repo_group": args.name})
    session = cli_output.session_words(args)
    print(
        json.dumps(answer, indent=2, default=str) if args.json else render_delete(answer, session)
    )
    if not args.json:
        print_notes(answer)
    return 0


async def _run(args: argparse.Namespace, base_url: str | None) -> int:
    async with _agent(args, base_url) as agent:
        if not args.org and not agent.transport.has_credential:
            login = cli_output.printed_command(["loom", "login"], cli_output.login_words(args))
            print(f"loom repo-group: not signed in; run `{login}`, or pass --org", file=sys.stderr)
            return 2
        if args.action == "list":
            body = {"member": args.namespace} if args.namespace else {}
            answer = await agent.call(LIST, body)
            print(json.dumps(answer, indent=2, default=str) if args.json else render_list(answer))
            if not args.json:
                print_notes(answer)
            return 0
        if args.action == "set":
            return await _set(args, agent)
        return await _delete(args, agent)


def run(args: argparse.Namespace, base_url: str | None) -> int:
    """Run `loom repo-group`; a request the server refuses raises, as every command's
    does, and exits 1."""
    if args.action == "set" and args.member and (args.add or args.remove):
        print(
            "loom repo-group set: --member replaces the members and --add and --remove "
            "change them; pass one or the other",
            file=sys.stderr,
        )
        return 2
    if args.action == "set" and not (args.member or args.add or args.remove):
        print(
            "loom repo-group set: name the members with --member, --add or --remove",
            file=sys.stderr,
        )
        return 2
    if args.action == "delete" and not args.yes and not sys.stdin.isatty():
        print("loom repo-group delete: pass --yes to delete without a terminal", file=sys.stderr)
        return 2
    return asyncio.run(_run(args, base_url))
