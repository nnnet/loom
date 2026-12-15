"""`loom history restore`: write an earlier version of a memory key back as a new
version on top of the current text.

  loom history restore deploy_window --namespace team --version 1893456000000000000
  loom history restore deploy_window --namespace team --version 1893456000000000000 \\
      --apply --if-match-sha256 SHA256

The command reads the key's current text and the version with the stamp `loom history
versions` prints, both with `memory.get`. It prints the two texts, the content hash of
the current text and the command that writes. It writes only with `--apply` and
`--if-match-sha256`, the hash of the current text as that run printed it: a text that
changed since is not written over.

The write is `memory.update_by_id` and needs the writer role on the namespace. The
earlier text becomes a new version. No version is removed or rewritten, and the row
keeps its tags, pin, files, expiry and character cap.

A redacted version, a withheld one and the record of a delete hold no text to restore.
A version is written back only over the row it is a version of: when several agents,
users or sessions hold the key, `--agent`, `--user-id` and `--session-id` name the row.
A `read_only` lock refuses the write until an administrator of the namespace unlocks
the key.

A memory that instruction files carry is listed with each file (`in file:`); the next
instructions plan rewrites its line there.

`memory.restore` is another operation: it reverses an automatic retirement and writes
no earlier text back.

`--json` prints the answers of the operations the run called: the two reads, as
`{"head": ..., "version": ...}`, when no write was sent, and the answer of
`memory.update_by_id` when one was. The lines written for a person go to standard error.

Exit 0 when the command to write was printed, when the version was written, or when the
version is already the current text, which writes nothing. Exit 1 when nothing was
written: the server refused, the version holds no text, the two reads name two rows,
the key is locked, the current text changed, or the server did not read the version.
Exit 2 for a usage error, which `--apply` without `--if-match-sha256` is.
"""

from __future__ import annotations

import argparse
import asyncio
import json
import sys
from collections.abc import Mapping
from typing import Any

from loom import cli_output
from loom.cli_apply import add_apply_flags
from loom.cli_curator import _line, _session, _session_options
from loom.cli_output import notes
from loom.cli_skill import _text
from loom.errors import LoomError, PastTimeNotAnswered

GET_OP = "memory.get"
UPDATE_OP = "memory.update_by_id"

# The instruction-ref states in which a file carries the memory's line.
_IN_FILE = ("present", "kept")
# The fields that name the row an answer read.
_ROW = ("agent", "user_id", "session_id")


class _Refused(Exception):
    """Why nothing was restored, as the lines the command prints."""


def add_restore(actions: Any) -> None:
    """The `restore` command: an earlier version of one key, written back."""
    p = actions.add_parser(
        "restore",
        help="write an earlier version of one key back as a new version",
        description=__doc__,
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    p.add_argument("key", metavar="MEMORY_KEY", help="the key whose version is restored")
    p.add_argument("--namespace", required=True, help="the key's namespace")
    p.add_argument(
        "--version",
        type=int,
        required=True,
        metavar="STAMP",
        help="the version stamp to restore, as `loom history versions` prints it",
    )
    p.add_argument("--agent", default="*", help="the agent the key is under (default: any)")
    p.add_argument("--user-id", help="the user the key is under (default: none)")
    p.add_argument("--session-id", help="the session the key is under (default: none)")
    add_apply_flags(
        p,
        sends="write the version back as a new version",
        dry_run="print both texts, the hash of the current text and the command; send nothing",
    )
    p.add_argument(
        "--if-match-sha256",
        dest="if_match_sha256",
        metavar="SHA256",
        help="the content hash of the current text as you read it; --apply needs it",
    )
    p.add_argument("--json", action="store_true", help="print the operations' answers")
    _session_options(p)


def command_line(args: argparse.Namespace, sha256: str) -> str:
    """The command that writes the version over the text with this hash: the flags the
    person gave, then `--apply` and the hash."""
    words = ["loom", "history", "restore", args.key, "--namespace", args.namespace]
    words += ["--version", str(args.version)]
    if args.agent != "*":
        words += ["--agent", args.agent]
    for flag in ("user_id", "session_id"):
        if getattr(args, flag):
            words += [f"--{flag.replace('_', '-')}", getattr(args, flag)]
    after = ["--apply", "--if-match-sha256", sha256]
    return cli_output.shell_command(words, cli_output.session_words(args), after)


def version_marks(row: Mapping[str, Any]) -> list[str]:
    """The parts of a `loom history versions` line a revision has only sometimes: the
    world-time period it holds for, that it amends a past period, when and why it was
    redacted, and why its text is withheld."""
    marks = []
    start, end = row.get("valid_from"), row.get("valid_to")
    if start:
        basis = f" ({_line(row['valid_basis'])})" if row.get("valid_basis") else ""
        marks.append(f"holds from {_line(start)}{basis}" + (f" to {_line(end)}" if end else ""))
    elif end:
        marks.append(f"holds until {_line(end)}")
    if row.get("amend"):
        marks.append("amended")
    if row.get("redacted_at"):
        reason = row.get("redaction_reason")
        why = f" ({_line(reason)})" if reason else ""
        marks.append(f"redacted {_line(row['redacted_at'])}{why}")
    if row.get("withheld"):
        marks.append(f"text withheld: {_line(row['withheld'])}")
    return marks


async def _reads(agent: Any, args: argparse.Namespace) -> tuple[dict[str, Any], dict[str, Any]]:
    """The key's current row, then the version by its stamp. An answer to the second that
    carries no coverage is today's text and is refused."""
    body: dict[str, Any] = {"memory_key": args.key, "agent": args.agent}
    for name in ("user_id", "session_id"):
        if getattr(args, name):
            body[name] = getattr(args, name)
    head: dict[str, Any] = await agent.call(GET_OP, body)
    try:
        version: dict[str, Any] = await agent.call(GET_OP, {**body, "version": args.version})
    except PastTimeNotAnswered:
        raise _Refused(
            f"the server's answer carries no coverage, so it did not read version "
            f"{args.version} (a server that does not read memory at another time answers "
            "today's state); nothing was sent"
        ) from None
    return head, version


def _no_text(args: argparse.Namespace, version: Mapping[str, Any]) -> str:
    """Why the version read holds no text to write back; "" when it holds one."""
    stamp = f"version {args.version}"
    if not version.get("found"):
        verdict = str(version.get("verdict") or "")
        why = f"{stamp} of {args.key!r} serves no text ({_line(verdict)})"
        # A read by version answers this verdict for a stamp never written and for a delete.
        missing = verdict == "no_recorded_assertion"
        return why + (": no such version is recorded, or it records a delete" if missing else "")
    if version.get("withheld"):
        withheld = _line(version["withheld"])
        return f"{stamp} is withheld ({withheld}): its text matches a deletion and is not served"
    if version.get("verdict") == "redacted":
        at, reason = version.get("redacted_at"), version.get("redaction_reason")
        when = f" {_line(at)}" if at else ""
        why = f" ({_line(reason)})" if reason else ""
        return f"{stamp} was redacted{when}{why}: it holds no text to restore"
    return f"{stamp} holds no text to restore" if version.get("value") is None else ""


def _row_named(answer: Mapping[str, Any]) -> str:
    """The row an answer read, by the three fields that name it."""
    agent, user, session = (_line(answer.get(f) or "") for f in _ROW)
    return f"agent {agent}, user {user}, session {session}"


def _lock_lines(key: str, lock: Mapping[str, Any]) -> str:
    """The two lines of a restore a lock refuses, from the lock fields of the current
    row's answer or of the refusal's detail. They name who unlocks, never a command."""
    reason = _line(lock.get("lock_reason") or "no reason recorded")
    line = f"{key!r} is locked {_line(lock.get('lock_mode'))} ({reason})"
    for word, field in (("by", "locked_by"), ("until", "lock_until")):
        if lock.get(field):
            line += f" {word} {_line(lock[field])}"
    return (
        f"{line}; nothing was restored\n"
        "  an administrator of the namespace unlocks it (memory.unlock); run this command "
        "again after that"
    )


def _check(args: argparse.Namespace, head: Mapping[str, Any], version: Mapping[str, Any]) -> bool:
    """Whether the version is already the current text, which is not written. Raises
    `_Refused` when the version cannot be written over the current row."""
    if not head.get("found"):
        raise _Refused(
            f"no live row carries {args.key!r} in {args.namespace!r}: there is no current "
            "text to restore over"
        )
    if why := _no_text(args, version):
        raise _Refused(why)
    if any(head.get(f) != version.get(f) for f in _ROW):
        # The write is addressed by the current row's id alone: a version of another
        # agent's, user's or session's row of the key must not land on this one.
        raise _Refused(
            f"version {args.version} of {args.key!r} is of the row under "
            f"{_row_named(version)}; the current text is of another row ({_row_named(head)}). "
            "Name the row with --agent, --user-id and --session-id"
        )
    sha256 = version.get("content_sha256")
    if sha256 and sha256 == head.get("content_sha256"):
        return True
    if head.get("lock_mode") == "read_only":
        raise _Refused(_lock_lines(args.key, head))
    return False


def _shown(value: Any) -> str:
    """A stored value for the terminal: text as it is, any other value as indented JSON."""
    return _text(value if isinstance(value, str) else json.dumps(value, indent=2, default=str))


def _would(args: argparse.Namespace, head: Mapping[str, Any], version: Mapping[str, Any]) -> str:
    """What a dry run prints above its closing lines: the version and the current row,
    the hash of the current text, the files that carry it, and both texts."""
    lines = [
        f"would restore version {args.version} of {_line(args.key)} in {_line(args.namespace)}",
        f"  version {args.version}  recorded {_line(version.get('recorded_at') or '')}"
        f"  by {_line(version.get('actor') or '-')}",
        f"  current version {_line(head.get('version'))}"
        f"  written {_line(head.get('updated_at') or '')}  by {_line(head.get('actor') or '-')}",
        f"  current sha256: {_line(head.get('content_sha256') or '')}",
    ]
    for ref in head.get("instruction_refs") or []:
        if ref.get("state") in _IN_FILE:
            where = f"{_line(ref.get('path') or 'an instruction file')} of "
            where += _line(ref.get("repo_name") or ref.get("repo") or "")
            lines.append(f"  in file: {where}{'' if ref.get('current') else ' (older wording)'}")
    lines += ["", "text to restore:", _shown(version.get("value"))]
    lines += ["", "current text:", _shown(head.get("value"))]
    return "\n".join(lines)


def _closing(args: argparse.Namespace, head: Mapping[str, Any]) -> list[str]:
    """The last lines of a dry run: the command that writes, under a line that says when
    the hash the person gave is not the current text's."""
    sha256 = str(head.get("content_sha256") or "")
    other = args.if_match_sha256 not in (None, sha256)
    return [
        *(["--if-match-sha256 is not the hash of the current text"] if other else []),
        "nothing was sent; to write it:",
        f"  {_line(command_line(args, sha256))}",
    ]


async def _write(
    agent: Any, args: argparse.Namespace, head: Mapping[str, Any], version: Mapping[str, Any]
) -> dict[str, Any]:
    """Post the one revision: the version's value over the current row, under the hash
    the person gave. The cap is passed back, since a revision without it removes it."""
    body: dict[str, Any] = {
        "memory_id": head.get("memory_id"),
        "value": version["value"],
        "if_match_sha256": args.if_match_sha256,
    }
    if head.get("char_limit") is not None:
        body["char_limit"] = head["char_limit"]
    try:
        answer: dict[str, Any] = await agent.call(UPDATE_OP, body)
    except LoomError as e:
        # Read by code: a 409 of any code arrives as the class of a changed text.
        if e.code == "PRECONDITION_FAILED":
            raise _Refused(
                f"the current text of {args.key!r} changed since it was read, so nothing "
                "was restored; run the command without --apply to read it again"
            ) from None
        if e.code == "LOCKED":
            raise _Refused(_lock_lines(args.key, e.detail)) from None
        raise
    return answer


async def _restore(
    args: argparse.Namespace, base_url: str | None
) -> tuple[dict[str, Any], dict[str, Any], bool, dict[str, Any] | None]:
    """Both reads, the checks and, with `--apply`, the write: the two answers read,
    whether the version is already the current text, and the write's answer, None when
    no write was sent."""
    async with _session(args, base_url) as agent:
        head, version = await _reads(agent, args)
        same = _check(args, head, version)
        wrote = None if same or args.dry_run else await _write(agent, args, head, version)
        return head, version, same, wrote


def _print_reads(
    args: argparse.Namespace, head: Mapping[str, Any], version: Mapping[str, Any], same: bool
) -> None:
    """What a run that sent no write prints: the dry run, or the one line of a version
    that is already the current text. With `--json` the two answers go to standard
    output and the closing lines to standard error."""
    if same:
        text: list[str] = []
        key = _line(args.key)
        closing = [f"version {args.version} is the current text of {key}: nothing to restore"]
    else:
        text, closing = [_would(args, head, version), ""], _closing(args, head)
    if args.json:
        print(json.dumps({"head": head, "version": version}, indent=2, default=str))
        sys.stdout.flush()
        print("\n".join(closing), file=sys.stderr)
        return
    print("\n".join([*text, *closing]))
    # After the text, and on standard error: a script reads the text alone.
    sys.stdout.flush()
    for note in dict.fromkeys([*notes(head), *notes(version)]):
        print(note, file=sys.stderr)


def _print_write(args: argparse.Namespace, answer: Mapping[str, Any]) -> int:
    """What the write answered, and the exit code that follows `updated`."""
    key, namespace = _line(args.key), _line(args.namespace)
    if args.json:
        print(json.dumps(answer, indent=2, default=str))
    elif answer.get("updated"):
        print(
            f"restored version {args.version} of {key} in {namespace} "
            f"as version {_line(answer.get('new_version'))}\n"
            f"  sha256: {_line(answer.get('content_sha256') or '')}"
        )
    sys.stdout.flush()
    if not answer.get("updated"):
        # The call carries the run's session options and no `--namespace`: the row it
        # revises is in another namespace than the run's.
        revise = ["loom", "call", "memory.update"]
        call = cli_output.printed_command(revise, cli_output.session_words(args))
        print(
            "loom history restore: nothing was restored: the memory id reaches no one live "
            "row this token can write. The row was deleted since it was read, the token is "
            f"not a writer of {args.namespace!r}, or another namespace it writes holds the "
            f"same id (revise that row by its key with {call})",
            file=sys.stderr,
        )
    for note in [] if args.json else notes(answer):
        print(note, file=sys.stderr)
    return 0 if answer.get("updated") else 1


def run_restore(args: argparse.Namespace, base_url: str | None) -> int:
    """Run `loom history restore`; a refusal of the server this command has no line for
    raises, as every command's does, and the caller exits 1."""
    if not args.dry_run and not args.if_match_sha256:
        print(
            "loom history restore: --apply needs --if-match-sha256, the hash of the current "
            "text you read; run the command without --apply to print it",
            file=sys.stderr,
        )
        return 2
    try:
        head, version, same, wrote = asyncio.run(_restore(args, base_url))
    except _Refused as e:
        print(f"loom history restore: {e}", file=sys.stderr)
        return 1
    if wrote is not None:
        return _print_write(args, wrote)
    _print_reads(args, head, version, same)
    return 0
