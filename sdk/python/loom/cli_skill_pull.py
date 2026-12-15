"""`loom skill pull` and `loom skill status`: write a namespace's skill to a folder, and
compare the folders a pull wrote with what the server serves.

`pull` reads one revision with every file (`skill.get`) and hands the answer to
`loom.skills.write_skill`, which checks it and writes `<dir>/<name>/` beside a lock
file. The read names no consumer, so the server counts it as a fetch of the skill.
Exit 0 when the folder was written, 1 when there is no such skill or revision or the
pull was refused, 2 when the skill is not named `<namespace>/<name>`, `--to` names no
folder, the folder cannot be written or the server does not serve `skill.get`.

`status` reads each `<dir>/<name>/.loom-skill.json` under the folders given and one
page of `skill.list` for each namespace the locks name: the published skills of that
namespace alone. It reads no skill's text, and asks nothing about a copy pulled from
another server. Exit 0 when every copy is current and unchanged, 1 when one is not, 2
on an error.

Neither command installs a skill or changes a setting of the client that reads the
folder.
"""

from __future__ import annotations

import argparse
import json
import sys
from collections.abc import Sequence
from pathlib import Path
from typing import Any

import httpx

from loom import cli_output
from loom.cli_output import print_notes
from loom.cli_skill import GET_OP, LIST_OP, _action, _ask, _caller_flags, _named, _shown, _texts
from loom.credentials import signed_in_server
from loom.errors import AuthInsufficient, LoomError, NotFound
from loom.skills import (
    CURRENT,
    NAMESPACE_TOKEN,
    NOT_SERVED,
    FolderError,
    Lock,
    PullError,
    _same_server,
    edited,
    read_lock,
    served_state,
    write_skill,
)

_PULL_HELP = """Write a namespace's published skill to a folder, for a client that reads a
skills folder and loads no Loom context.

  loom skill pull team/deploy-notes --to skills
  loom skill pull team/deploy-notes --to skills --revision 2
  loom skill pull team/deploy-notes --to skills --raw

The files go to DIR/<name>/ beside a lock file, .loom-skill.json, which records the
server, the skill, the revision and its content_sha256, and no credential. DIR is the
folder the client reads skills from, and it must exist. The command writes text files,
marks none executable and changes no setting of the client.

Without --revision the published revision is written. --revision N writes a revision
that was published before; one that was never published (a draft, a rejected one) only
with --unreviewed.

{{loom.skill_namespace}} in the text is replaced with the namespace's name, because a
client that reads a folder is told nothing about the token. --raw writes the stored
bytes: the copy to edit and save.

A folder at DIR/<name>/ is replaced when its lock names this server and skill and its
files are the ones pulled. --force replaces a folder with no lock, with another
skill's lock or with edited files.

Nothing is written unless the files hash to the revision's content_sha256 and every
path stays inside the folder.

What the server did not apply or could not read is printed on standard error, also
with --json, whose object describes the folder written and holds neither.

Exit 0 when the folder was written, 1 when there is no such skill or revision or the
pull was refused, 2 when the skill is not named <namespace>/<name>, DIR is not a
folder, the folder cannot be written or the server does not serve skill.get.
"""

_STATUS_HELP = """Compare the skill folders `loom skill pull` wrote with what the server
serves.

  loom skill status skills
  loom skill status skills ../other/skills --json

For each <dir>/<name>/.loom-skill.json: whether the files are the ones pulled
(unchanged, or edited locally) and whether the revision is the published one (current,
behind, or no longer served). A copy that is behind is followed by the command that
writes the published revision. A copy pulled with --unreviewed says not reviewed.

The command reads the list of the published skills of each namespace the locks name,
and no skill's text. A skill that list does not hold is no longer served: archived,
deleted, or not readable with this token. A copy pulled from another server is
reported and not asked about.

What the server did not apply or could not read in the lists is printed on standard
error, each line once, also with --json, whose list of copies holds neither.

Exit 0 when every copy is current and unchanged, 1 when one is behind, edited locally,
no longer served or pulled from another server, 2 on an error: a folder or a lock that
cannot be read, a request that failed, or a server that does not serve skill.list.
"""

# One page holds every published skill of a namespace: 200 is the op's largest page and
# the most skills a namespace holds.
_LISTING: dict[str, Any] = {
    "namespace_scope": "this",
    "kind": "team",
    "state": "published",
    "limit": 200,
}
_UNCHANGED, _EDITED, _ELSEWHERE = "unchanged", "edited locally", "pulled from another server"


def add_parsers(actions: Any) -> None:
    pull = _action(actions, "pull", "write a published skill to a folder", _PULL_HELP)
    pull.add_argument("skill", help="<namespace>/<name>")
    pull.add_argument(
        "--to", required=True, metavar="DIR", help="the folder the client reads skills from"
    )
    pull.add_argument(
        "--revision", type=int, metavar="N", help="write revision N (default: the published one)"
    )
    pull.add_argument(
        "--unreviewed", action="store_true", help="write a revision that was never published"
    )
    pull.add_argument(
        "--raw", action="store_true", help="write the stored bytes, the namespace token kept"
    )
    pull.add_argument(
        "--force", action="store_true", help="replace a folder the command would refuse"
    )
    _caller_flags(pull)
    status = _action(actions, "status", "compare pulled folders with the server", _STATUS_HELP)
    status.add_argument("dirs", nargs="+", metavar="dir", help="a folder that holds pulled skills")
    _caller_flags(status)


def _configured(args: argparse.Namespace, server: str | None) -> str:
    """The server these commands ask, as `_ask` resolves it; '' when the profile named
    holds no session."""
    return server or signed_in_server(args.profile) or ""


def render_pulled(folder: Path, lock: Lock, answer: dict[str, Any]) -> str:
    """What a pull wrote: the folder, the revision and its hash, then what a reader of
    the folder is not told by its files."""
    count = len(_texts(answer))
    lines = [
        f"wrote {folder}: {lock.namespace}/{lock.name} revision {lock.revision} "
        f"({lock.revision_state}), {count} file{'' if count == 1 else 's'}",
        f"content_sha256  {lock.content_sha256}",
    ]
    if lock.token_replaced:
        lines.append(
            f"{NAMESPACE_TOKEN} was replaced with {lock.namespace}: this copy is not the "
            "stored text, and --raw writes the copy to edit."
        )
    if not lock.reviewed:
        lines.append("Not reviewed: read this copy to review it, not to follow it.")
    lines.append(_notice(answer))
    return "\n".join(_shown(line) for line in lines if line)


def _notice(answer: dict[str, Any]) -> str:
    """The server's words on a token that reads the namespace the text names and may
    not write to it; '' for a caller who may write there and for a text without the
    namespace token. A client that reads the folder is given no notice, so the command
    prints it."""
    writable = (answer.get("binding") or {}).get("writable")
    if writable or not any(NAMESPACE_TOKEN in text for text in _texts(answer).values()):
        return ""
    return str(answer.get("notice") or "")


def pull(args: argparse.Namespace, server: str | None) -> int:
    named = _named(args)
    if named is None:
        return 2
    namespace, name = named
    if args.revision is not None and args.revision < 1:
        print(
            "loom skill pull: --revision takes a number from 1; leave it out for the "
            "published revision",
            file=sys.stderr,
        )
        return 2
    # Before the request: a pull that has nowhere to write is not a fetch of the skill.
    if not Path(args.to).is_dir():
        print(f"loom skill pull: {_shown(args.to)}: not a folder", file=sys.stderr)
        return 2
    # No consumer is named: this read is a fetch of the skill, and the server counts it.
    asked = {"name": name, "include_files": True, "revision": args.revision or 0}
    answer, _ = _ask(args, server, GET_OP, asked, namespace)
    if answer is None:
        return 2
    refusal = _unwritable(args, answer, namespace, name)
    if refusal:
        print_notes(answer)
        print(f"loom skill pull: {refusal}", file=sys.stderr)
        return 1
    try:
        lock = write_skill(
            answer,
            args.to,
            server=_configured(args, server),
            raw=args.raw,
            unreviewed=args.unreviewed,
            force=args.force,
        )
    except PullError as e:
        print_notes(answer)
        print(f"loom skill pull: {_shown(e)}; nothing was written", file=sys.stderr)
        return 1
    except OSError as e:
        print_notes(answer)
        print(f"loom skill pull: {_shown(e)}; the folder was not changed", file=sys.stderr)
        return 2
    folder = Path(args.to) / name
    if args.json:
        printed = {"path": str(folder), **lock.as_json(), "notice": _notice(answer)}
        print(json.dumps(printed, indent=2))
    else:
        print(render_pulled(folder, lock, answer))
    # The object is built from the lock and holds neither key, so the read's notes
    # follow it with `--json` too.
    print_notes(answer)
    return 0


def _unwritable(args: argparse.Namespace, answer: dict[str, Any], namespace: str, name: str) -> str:
    """Why the answer holds no revision of the skill asked for, '' when it holds one."""
    if not answer.get("found"):
        return "no such skill or revision; nothing was written"
    if (answer.get("namespace"), answer.get("name")) != (namespace, name):
        return "the server answered another skill; nothing was written"
    if answer.get("revision"):
        return ""
    words = ["loom", "skill", "pull", args.skill, "--to", args.to, "--revision", "N"]
    return (
        f"no revision of {_shown(args.skill)} is published; nothing was written. To write a "
        "revision by its number:\n"
        f"  {cli_output.printed_command(words, cli_output.session_words(args))}"
    )


def _locks(dirs: list[str]) -> tuple[list[tuple[Path, Lock]], list[str]]:
    """Every folder under `dirs` that holds a lock, with the lock, by path; and what
    could not be read: a `dirs` entry that is no folder or cannot be listed, a lock of
    another format."""
    found: list[tuple[Path, Lock]] = []
    unread: list[str] = []
    for directory in dirs:
        root = Path(directory)
        if not root.is_dir():
            unread.append(f"{directory}: not a folder")
            continue
        try:
            folders = sorted(root.iterdir())
        except OSError as e:
            unread.append(str(e))
            continue
        for folder in folders:
            if folder.name.startswith("."):
                continue
            try:
                lock = read_lock(folder)
            except (FolderError, OSError) as e:
                unread.append(str(e))
                continue
            if lock is not None:
                found.append((folder, lock))
    return found, unread


def _published(
    args: argparse.Namespace, server: str | None, namespaces: list[str]
) -> tuple[dict[str, dict[str, Any]], list[dict[str, Any]]] | None:
    """The published skills of each of `namespaces` as `skill.list` answers them to
    this caller, by `(namespace, name)` joined with `/`, and the answers they were read
    from; None when the server does not serve the op. A namespace the caller is refused
    lists nothing: the answer is the one an archived or a deleted skill gets."""
    rows: dict[str, dict[str, Any]] = {}
    answers: list[dict[str, Any]] = []
    for namespace in namespaces:
        try:
            answer, _ = _ask(args, server, LIST_OP, _LISTING, namespace)
        except (AuthInsufficient, NotFound):
            continue
        if answer is None:
            return None
        answers.append(answer)
        for row in answer.get("skills") or []:
            if row.get("namespace") == namespace:
                rows[f"{namespace}/{row.get('name')}"] = row
    return rows, answers


def copy_report(
    folder: Path,
    lock: Lock,
    configured: str,
    rows: dict[str, dict[str, Any]],
    session: Sequence[str],
) -> dict[str, Any]:
    """One pulled folder: its files against its lock, and its lock against the
    listing. A copy pulled from another server is not compared with this one's. The
    `pull` command of a copy that is behind ends with `session`, the session options the
    run was given."""
    skill = f"{lock.namespace}/{lock.name}"
    ours = _same_server(lock.server, configured)
    row = rows.get(skill) if ours else None
    served = served_state(lock, row) if ours else _ELSEWHERE
    behind = ours and served not in (CURRENT, NOT_SERVED)
    pull = ["loom", "skill", "pull", skill]
    return {
        "path": str(folder),
        "server": lock.server,
        "skill": skill,
        "revision": lock.revision,
        "files": _EDITED if edited(folder, lock) else _UNCHANGED,
        "served": served,
        "published_revision": int((row or {}).get("published_revision") or 0),
        # A copy of the published revision holds reviewed bytes, however it was pulled.
        "reviewed": lock.reviewed or served == CURRENT,
        "pull": cli_output.shell_command([*pull, "--to", str(folder.parent)], session)
        if behind
        else "",
    }


def render_status(reports: list[dict[str, Any]]) -> str:
    """One line a copy, the command that refreshes one that is behind, then the count."""
    lines = []
    for r in reports:
        served = r["served"]
        if r["pull"]:
            served += f": revision {r['published_revision']} is published"
        elif served == _ELSEWHERE:
            served += f" ({r['server']})"
        line = f"{r['path']}  {r['skill']} revision {r['revision']}  {r['files']}, {served}"
        lines.append(line if r["reviewed"] else f"{line}, not reviewed")
        if r["pull"]:
            lines.append(f"  {r['pull']}")
    good = sum(_good(r) for r in reports)
    lines.append(f"{len(reports)} pulled skills, {good} current and unchanged")
    return "\n".join(_shown(line) for line in lines)


def _good(report: dict[str, Any]) -> bool:
    return bool(report["served"] == CURRENT and report["files"] == _UNCHANGED)


def status(args: argparse.Namespace, server: str | None) -> int:
    configured = _configured(args, server)
    if not configured:
        login = cli_output.printed_command(["loom", "login"], cli_output.login_words(args))
        print(f"loom skill status: not signed in; run `{login}`", file=sys.stderr)
        return 2
    found, unread = _locks(args.dirs)
    for line in unread:
        print(f"loom skill status: {_shown(line)}", file=sys.stderr)
    # Only the configured server is asked, and only about the namespaces its locks name.
    namespaces = sorted(
        {lock.namespace for _, lock in found if _same_server(lock.server, configured)}
    )
    try:
        published = _published(args, server, namespaces)
    except (LoomError, httpx.HTTPError, OSError, ValueError) as e:
        print(f"loom skill status: {_shown(e)}", file=sys.stderr)
        return 2
    if published is None:
        return 2
    rows, answers = published
    session = cli_output.session_words(args)
    reports = [copy_report(folder, lock, configured, rows, session) for folder, lock in found]
    print(json.dumps(reports, indent=2) if args.json else render_status(reports))
    # The reports are built from the lists and hold neither key, so the lists' notes
    # follow them with `--json` too.
    print_notes(*answers)
    if unread:
        return 2
    return 0 if all(_good(r) for r in reports) else 1
