"""`loom definitions`: list the names whose definitions in a namespace differ, and record
by hash that two both apply or that they disagree, or withdraw that record.

  loom definitions disputes --namespace team
  loom definitions disputes --namespace team --term "refund window"
  loom definitions allow "refund window" --namespace team --reason "Each region has its own."
  loom definitions confirm "refund window" --namespace team --reason "The periods differ."
  loom definitions withdraw "refund window" --namespace team --reason "The EU text changed."

Two or more live definitions saved for a whole namespace that hold one name and differ in
text are a dispute. `disputes` prints each one as `memory.definitions.disputes` serves it:
its names and its state, then each definition with its key, memory id, content hash,
names, writer, source, what it applies to and the open reports on it, then the decisions
recorded about two of them. With `--term NAME` it prints the one dispute that holds the
name, with each definition's text.

A dispute's state is one of:

  suspected     nothing recorded covers every pair that differs
  alternatives  the definitions declare different teams, products or periods
  allowed       an admin recorded that both apply
  confirmed     an admin recorded that they disagree, and nothing is settled

`allow` records that two definitions both apply, and `confirm` that they disagree. An
allow or a confirm changes no definition. A record is `current` until either definition
is edited and counts for nothing after. Definitions for different teams, products or
periods are told apart by their `applies_to`, which is written with `memory.set`.

A decision is about the two texts that were read:

  1. `loom definitions disputes --namespace NS --term NAME` prints both texts.
  2. `loom definitions allow NAME --namespace NS --reason TEXT` sends nothing: it prints
     both texts with their hashes and the command that records the decision.
  3. That command, with `--sha256`, `--peer-sha256` and `--apply`, records it. When
     either definition changed after it was read, the server refuses the command and
     nothing is recorded.

`--keys KEY KEY` names the two definitions when more than two hold the name. `--sha256` is
the hash of the one `disputes` lists first and `--peer-sha256` of the other, whatever
order `--keys` names them in.

`withdraw` removes an allow or a confirmation that `disputes` lists for the name, and is
a dry run without `--apply`; `--keys KEY KEY` names the pair when the name holds more
than one record. An exception stored while a conflict was settled is not listed there: it
is removed with `loom call conflicts.allowlist_remove`.

The server keeps the first 512 characters of a decision's reason and the first 256 of a
withdrawal's.

`disputes` needs the viewer role. `allow` and `confirm` need a token that itself holds
the admin role on the namespace, and a person's token where the namespace requires
independent review. `withdraw` needs the admin role on the namespace. The three writes
are audited.

There is no `list`. `loom call memory.definitions.list --namespace NS` prints the
namespace's shared definitions as they are now (an admin's call), and
`loom history list --definitions --namespace NS --known-as-of <time>` as they were known
at that time. `loom worklist --kind definition_dispute --namespace NS` lists the names
that wait for a decision, and `loom reports show <report_id> --namespace NS` opens a
report a definition lists.

`--json` prints the operation's answer: the dispute read's for `disputes` and for a run
without `--apply`, and the write's with `--apply`.

Exit 0 when the disputes were printed, also when none differ, when a run without
`--apply` printed what it would send, and when the write was recorded. Exit 1 when the
server refused the call or the call failed, when no dispute holds the name, when no
record is there to withdraw, when the server recorded or removed nothing, and when a
definition changed after it was read. Exit 2 for a usage error: `--apply` without both
hashes, and `--keys` that do not fit what was read.
"""

from __future__ import annotations

import argparse
import asyncio
import json
import shlex
import sys
from collections.abc import Callable, Mapping, Sequence
from typing import Any

from loom import cli_output
from loom.cli_apply import APPLY_HINT, add_apply_flags
from loom.cli_curator import _line, _plural, _session, _session_options
from loom.cli_output import notes
from loom.cli_proposals import _age
from loom.errors import PreconditionFailed

DISPUTES_OP = "memory.definitions.disputes"
RESOLVE_OP = "conflicts.resolve"
REMOVE_OP = "conflicts.allowlist_remove"

# The keys of `applies_to` that tell two definitions apart, with the word each prints as.
_SCOPE = (
    ("team", "team"),
    ("product", "product"),
    ("effective_from", "from"),
    ("effective_to", "to"),
)
# The request fields that carry the approved hashes: the server names one in
# `ignored_args` when it settled a marked conflict instead of deciding by hash.
_HASH_FIELDS = ("approved_sha256", "peer_approved_sha256")
# By a record's kind as it prints: the dispute's field that lists it, and the record's
# fields for who recorded it and when.
_RECORDS = {
    "allowed": ("exceptions", "allowed_by", "allowed_at"),
    "confirmed": ("confirmations", "confirmed_by", "confirmed_at"),
}

# A recorded decision with its kind, and the two definitions a decision is about.
_Record = tuple[str, Mapping[str, Any]]
_Pair = tuple[Mapping[str, Any], Mapping[str, Any]]


class _Stop(Exception):
    """A command that ends with `why` on standard error and the exit `code`. `answer` is
    the write's answer when the server gave one: its notes follow the line."""

    def __init__(self, code: int, why: str, answer: Mapping[str, Any] | None = None) -> None:
        super().__init__(why)
        self.code = code
        self.why = why
        self.answer = answer


def _reason(value: str) -> str:
    """The reason as given. A blank one is refused, and one that holds a line break or
    another character that is not printable: the command a dry run prints carries it."""
    if not value.strip() or not value.isprintable():
        raise argparse.ArgumentTypeError("say why, on one line")
    return value


def _action(actions: Any, name: str, help: str) -> argparse.ArgumentParser:
    """One action with the options every one takes."""
    p: argparse.ArgumentParser = actions.add_parser(
        name,
        help=help,
        description=__doc__,
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    p.add_argument(
        "--namespace", required=True, metavar="NS", help="the namespace of the definitions"
    )
    p.add_argument("--json", action="store_true", help="print the operation's answer")
    _session_options(p)
    return p


def _disputes_parser(actions: Any) -> None:
    p = _action(actions, "disputes", "the names whose definitions differ, with each definition")
    p.add_argument(
        "--term",
        metavar="NAME",
        help="print only the dispute that holds this name, with each definition's text",
    )


def _write_parser(
    actions: Any, name: str, help: str, *, sends: str, keys: str
) -> argparse.ArgumentParser:
    """An action that writes: the name, the reason, the pair and the dry-run flags."""
    p = _action(actions, name, help)
    p.add_argument("term", metavar="NAME", help="a term or an alias of the disputed name")
    p.add_argument(
        "--reason",
        required=True,
        type=_reason,
        metavar="TEXT",
        help="why, on one line; stored with the record",
    )
    p.add_argument("--keys", nargs=2, metavar="KEY", help=keys)
    add_apply_flags(p, sends=sends)
    return p


def _decision_parser(actions: Any, name: str, help: str) -> None:
    p = _write_parser(
        actions,
        name,
        help,
        sends="record the decision",
        keys="the keys of the two definitions, when more than two hold the name",
    )
    p.add_argument(
        "--sha256",
        metavar="SHA256",
        help="the hash, as it was read, of the definition `disputes` lists first of the two",
    )
    p.add_argument(
        "--peer-sha256", metavar="SHA256", help="the hash, as it was read, of the other definition"
    )


def add_parser(sub: Any) -> None:
    p = sub.add_parser(
        "definitions",
        help="list the names whose definitions differ, and allow, confirm or withdraw a decision",
        description=__doc__,
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    # The family as it was run (`loom definitions`, `python -m loom definitions`), for
    # the commands the output prints. Every action's namespace holds it.
    p.set_defaults(command=p.prog)
    actions = p.add_subparsers(dest="action", required=True)
    _disputes_parser(actions)
    _decision_parser(
        actions, "allow", "record that two definitions both apply; a dry run without --apply"
    )
    _decision_parser(
        actions, "confirm", "record that two definitions disagree; a dry run without --apply"
    )
    _write_parser(
        actions,
        "withdraw",
        "remove a recorded allow or confirmation; a dry run without --apply",
        sends="withdraw the record",
        keys="the two keys of the record, when the name holds more than one",
    )


def _rows(value: object) -> list[Mapping[str, Any]]:
    """The objects of a list the answer holds; none for a missing or malformed one."""
    return [row for row in value if isinstance(row, Mapping)] if isinstance(value, list) else []


def _field(label: str, value: object) -> str:
    """One labelled line of a definition, its value on one terminal line."""
    return f"    {label:<12}{_line(value)}"


def _applies_to(claim: Mapping[str, Any]) -> str:
    """What a definition declares it applies to: its team, product and period."""
    if claim.get("applies_to_invalid"):
        return "scope not valid"
    scope = claim.get("applies_to")
    if not isinstance(scope, Mapping):
        return "not declared"
    return ", ".join(f"{word} {scope[key]}" for key, word in _SCOPE if scope.get(key)) or (
        "not declared"
    )


def _text_lines(claim: Mapping[str, Any], session: Sequence[str]) -> list[str]:
    """A definition's text under its label, or the call that prints a value with none,
    with the options of `session`."""
    body = claim.get("body")
    if not isinstance(body, str):
        read = ["loom", "call", "memory.get_by_id", f"memory_id={claim.get('memory_id')}"]
        return [
            _field(
                "text",
                "none: it has no text field and is compared by its whole value "
                f"({cli_output.printed_command(read, session)})",
            )
        ]
    return ["    text", *(f"      {_line(row)}" for row in body.splitlines())]


def _claim_lines(claim: Mapping[str, Any], session: Sequence[str], *, text: bool) -> list[str]:
    """One definition: its key, then a line for each thing the answer holds about it, and
    with `text` what it says. `session` is the options a printed command carries."""
    names = [claim.get("term") or "-", *(claim.get("aliases") or [])]
    lines = [
        f"  {_line(claim.get('memory_key'))}",
        _field("memory id", claim.get("memory_id") or "-"),
        _field("sha256", claim.get("content_sha256") or "-"),
        _field("names", ", ".join(map(str, names))),
    ]
    if claim.get("actor"):
        entered = f" ({claim['source_class']})" if claim.get("source_class") else ""
        lines.append(_field("written by", f"{claim['actor']}{entered}"))
    if claim.get("source_resource_id"):
        lines.append(_field("source", claim["source_resource_id"]))
    lines.append(_field("applies to", _applies_to(claim)))
    scope = claim.get("applies_to")
    if isinstance(scope, Mapping) and scope.get("note"):
        lines.append(_field("note", scope["note"]))
    reports = [
        f"{r.get('report_id')} {r.get('kind')} {r.get('state')}"
        for r in _rows(claim.get("reports"))
    ]
    if claim.get("reports_incomplete"):
        reports.append("more not listed")
    if reports:
        lines.append(_field("reports", "; ".join(reports)))
    return lines + (_text_lines(claim, session) if text else [])


def _records(dispute: Mapping[str, Any]) -> list[_Record]:
    """The decisions recorded about two of a dispute's definitions, each with its kind:
    the allows, then the confirmations."""
    return [
        (kind, record)
        for kind, (listed, _by, _at) in _RECORDS.items()
        for record in _rows(dispute.get(listed))
    ]


def _pair(record: Mapping[str, Any]) -> tuple[str, str]:
    return str(record.get("memory_key_a")), str(record.get("memory_key_b"))


def _record_line(kind: str, record: Mapping[str, Any]) -> str:
    """One decision: its kind, its two keys, whether it still counts, who recorded it,
    when, and the reason."""
    _listed, by, at = _RECORDS[kind]
    first, second = _pair(record)
    cells = [
        f"{kind:<12}{_line(first)} and {_line(second)}",
        "current" if record.get("current") else "not current",
        f"by {_line(record.get(by) or '-')}",
        f"{_line(record.get(at))} ({_age(record.get(at))} ago)",
    ]
    if record.get("reason"):
        cells.append(_line(record["reason"]))
    return "  ".join(cells)


def _names(dispute: Mapping[str, Any]) -> str:
    names = dispute.get("names")
    return ", ".join(_line(name) for name in names) if isinstance(names, list) else ""


def _state(dispute: Mapping[str, Any]) -> str:
    return _line(dispute.get("state") or "suspected")


def _dispute_lines(dispute: Mapping[str, Any], session: Sequence[str], *, text: bool) -> list[str]:
    """One dispute: its names and state, its definitions, then its recorded decisions."""
    lines = [f"{_names(dispute)}  {_state(dispute)}"]
    for claim in _rows(dispute.get("claims")):
        lines += _claim_lines(claim, session, text=text)
    return lines + [f"  {_record_line(kind, record)}" for kind, record in _records(dispute)]


def _closing(
    answer: Mapping[str, Any], found: int, term: str | None, *, filtered: bool
) -> list[str]:
    """The lines after the disputes: how many names differ among how many definitions,
    then what the read did not compare. `filtered` says the answer is `term`'s alone."""
    compared = _line(answer.get("compared", 0))
    listed = answer.get("unread_names")
    unread = listed if isinstance(listed, list) else []
    if found:
        lines = [f"names with definitions that differ: {found}; definitions compared: {compared}"]
    elif filtered and unread:
        # The name's definitions were not read, so nothing says they agree: the line for
        # the names not compared is the answer.
        lines = []
    elif filtered:
        lines = [f'No definitions of "{_line(term)}" differ.']
    else:
        lines = [f"No name has definitions that differ, among {compared} compared."]
    if answer.get("capped"):
        lines.append("More definitions exist than were compared.")
    skipped = answer.get("skipped")
    if isinstance(skipped, int) and skipped > 0:
        lines.append(
            f"{_plural(skipped, 'definition')} not compared: no valid term or aliases, names "
            "too long to compare, a high sensitivity label, or a change during the read."
        )
    if unread:
        hint = "" if term is not None else " Read one with --term."
        names = ", ".join(_line(name) for name in unread)
        lines.append(f"Not compared, too much text to read at once: {names}.{hint}")
    if answer.get("reports_unread"):
        lines.append("The reports on these definitions could not be read.")
    return lines


def render_disputes(answer: Mapping[str, Any], term: str | None, session: Sequence[str]) -> str:
    """The dispute read as lines: each dispute, with its definitions' texts when the
    answer is the one of `term`, then the closing lines. `session` is the `--org`,
    `--server` and `--profile` of the run, which a printed command carries."""
    disputes = _rows(answer.get("disputes"))
    # An answer the server did not filter by the name is the namespace's listing, which
    # prints no text.
    filtered = term is not None and "term" not in (answer.get("ignored_args") or [])
    lines: list[str] = []
    for dispute in disputes:
        lines += _dispute_lines(dispute, session, text=filtered)
    return "\n".join(lines + _closing(answer, len(disputes), term, filtered=filtered))


def _dump(answer: Mapping[str, Any]) -> str:
    return json.dumps(answer, indent=2, default=str)


def _print_notes(answer: Mapping[str, Any]) -> None:
    """What the server did not apply and what the answer is missing, after the text and
    on standard error: a script reads the text alone."""
    sys.stdout.flush()
    for note in notes(answer):
        print(note, file=sys.stderr)


def _command(
    args: argparse.Namespace, action: str, words: list[str], after: Sequence[str] = ()
) -> str:
    """A command of this family as one line a shell takes: the family as it was run, in
    its own words, then the action and its arguments, the session options the run was
    given, and the arguments in `after`."""
    named = [*args.command.split(), action, *words]
    return cli_output.printed_command(named, cli_output.session_words(args), after)


def _disputes(args: argparse.Namespace, base_url: str | None) -> int:
    async def read() -> dict[str, Any]:
        async with _session(args, base_url) as agent:
            body = {} if args.term is None else {"term": args.term}
            answer: dict[str, Any] = await agent.call(DISPUTES_OP, body)
            return answer

    answer = asyncio.run(read())
    if args.json:
        print(_dump(answer))
        return 0
    print(render_disputes(answer, args.term, cli_output.session_words(args)))
    _print_notes(answer)
    return 0


def _check_flags(args: argparse.Namespace) -> None:
    """Refuse, before any request, what the parser alone cannot."""
    if args.keys and args.keys[0] == args.keys[1]:
        raise _Stop(2, "--keys names two different keys")
    if args.action == "withdraw" or args.dry_run:
        return
    if not (args.sha256 and args.peer_sha256):
        raise _Stop(
            2,
            "--apply needs --sha256 and --peer-sha256, the hashes of the two texts you read; "
            "run the command without --apply to print them",
        )


def _named_dispute(args: argparse.Namespace, answer: Mapping[str, Any]) -> Mapping[str, Any]:
    """The dispute that holds the name, from a read filtered by it: a name is in at most
    one dispute. A read the server did not filter, and one that found none, stop the
    command."""
    name = _line(args.term)
    if "term" in (answer.get("ignored_args") or []):
        raise _Stop(
            1,
            f'the server did not apply the name filter, so the definitions of "{name}" cannot '
            "be told from the others. Nothing was sent.",
        )
    disputes = _rows(answer.get("disputes"))
    if disputes:
        return disputes[0]
    if answer.get("unread_names"):
        raise _Stop(
            1,
            f'the definitions of "{name}" hold more text than one read takes and were not compared',
        )
    by_keys = (
        "; a pair is removed by its keys with: loom call conflicts.allowlist_remove "
        f"memory_key_a=<key> memory_key_b=<key> --namespace {_line(shlex.quote(args.namespace))}"
        # Text, not words: a shell quote would change the `<key>` placeholders.
        + cli_output.session_tail(cli_output.session_words(args))
        if args.action == "withdraw"
        else ""
    )
    raise _Stop(1, f'no definitions of "{name}" differ in {_line(args.namespace)}{by_keys}')


def _two_claims(args: argparse.Namespace, dispute: Mapping[str, Any]) -> _Pair:
    """The two definitions a decision is about, in the dispute's own order: the two
    `--keys` names, or the only two that hold the name."""
    claims = _rows(dispute.get("claims"))
    keys = [str(claim.get("memory_key")) for claim in claims]
    listed = ", ".join(map(_line, keys))
    name = _line(args.term)
    if not args.keys:
        if len(claims) != 2:
            raise _Stop(
                2, f'{len(claims)} definitions hold "{name}"; name two with --keys: {listed}'
            )
        return claims[0], claims[1]
    for key in args.keys:
        if key not in keys:
            raise _Stop(
                2, f'{_line(key)} is not one of the definitions that hold "{name}": {listed}'
            )
    first, second = sorted(keys.index(key) for key in args.keys)
    return claims[first], claims[second]


def _one_record(args: argparse.Namespace, dispute: Mapping[str, Any]) -> _Record:
    """The decision to withdraw: the one `--keys` names, in either order, or the only
    one recorded for the name."""
    records = _records(dispute)
    name = _line(args.term)
    if not records:
        raise _Stop(1, f'no decision is recorded for the definitions of "{name}"')
    if args.keys:
        for kind, record in records:
            if set(_pair(record)) == set(args.keys):
                return kind, record
        first, second = map(_line, args.keys)
        raise _Stop(2, f"no decision is recorded for {first} and {second}")
    if len(records) != 1:
        pairs = "; ".join(
            f"{' '.join(map(_line, _pair(record)))} ({kind})" for kind, record in records
        )
        raise _Stop(
            2,
            f'{len(records)} decisions are recorded for "{name}"; name one pair with --keys: '
            f"{pairs}",
        )
    return records[0]


def _changed(args: argparse.Namespace) -> str:
    """What a decision refused for a hash says: the read to make again."""
    words = ["--namespace", args.namespace, "--term", args.term]
    return (
        "a definition changed after it was read, so nothing was recorded. Read the name "
        "again and decide on the text as it reads now:\n"
        f"  {_command(args, 'disputes', words)}"
    )


def _would_decide(
    args: argparse.Namespace, dispute: Mapping[str, Any], pair: _Pair
) -> tuple[list[str], list[str]]:
    """A decision that was not sent, as lines: the two definitions with their texts, the
    decisions recorded about the two and the reason; then the lines that say how to send
    it: a hash flag that is not the hash read, and the command with both hashes read."""
    keys = [str(claim.get("memory_key")) for claim in pair]
    hashes = [str(claim.get("content_sha256")) for claim in pair]
    where = f"({_state(dispute)}) in {_line(args.namespace)}"
    if args.action == "allow":
        shown = [f"would allow both definitions of {_names(dispute)} {where}"]
    else:
        shown = [f"would confirm that the definitions of {_names(dispute)} disagree {where}"]
    session = cli_output.session_words(args)
    for claim in pair:
        shown += _claim_lines(claim, session, text=True)
    shown += [
        f"  {_record_line(kind, record)}"
        for kind, record in _records(dispute)
        if set(_pair(record)) == set(keys)
    ]
    shown.append(f"  {'reason':<12}{_line(args.reason)}")
    given = (("--sha256", args.sha256), ("--peer-sha256", args.peer_sha256))
    send = [
        f"{flag} is not the hash of {_line(key)} as it reads now"
        for (flag, value), key, read in zip(given, keys, hashes, strict=True)
        if value and value != read
    ]
    after = ["--keys", *keys, "--reason", args.reason]
    after += ["--sha256", hashes[0], "--peer-sha256", hashes[1], "--apply"]
    send += [
        "nothing was sent. To record it for these two texts, run:",
        f"  {_command(args, args.action, [args.term, '--namespace', args.namespace], after)}",
    ]
    return shown, send


def _decided(args: argparse.Namespace, keys: list[str], written: Mapping[str, Any]) -> int:
    """What the server answered a decision with: the line of a recorded one, else the
    stop that says why it is not the decision the command asked for."""
    if args.json:
        print(_dump(written))
    if not written.get("resolved"):
        raise _Stop(
            1,
            "not recorded. A definition is gone, the two were once marked as a conflict, your "
            f"token holds no admin role of its own on {_line(args.namespace)}, or this server "
            "records the decision for conflicting memories only. After a conflict, declare "
            "what each applies to, or edit or delete one.",
            written,
        )
    if set(_HASH_FIELDS) & set(written.get("ignored_args") or []):
        raise _Stop(
            1,
            "the server did not read the hashes: it settled a conflict that marks the two "
            "memories and stored an exception by key, which holds for any text until it is "
            "removed.",
            written,
        )
    if args.json:
        return 0
    first, second = map(_line, keys)
    if args.action == "allow":
        print(
            f"allowed: {first} and {second} both apply as they read now. An edit to either "
            "ends the decision."
        )
    else:
        print(
            f"confirmed: {first} and {second} disagree as they read now. Nothing is settled, "
            "and an edit to either ends the record."
        )
    _print_notes(written)
    return 0


def _decide(args: argparse.Namespace, base_url: str | None) -> int:
    """`allow` and `confirm`: read the dispute, then print the decision and the command
    that records it, or with `--apply` record it under the hashes the flags name."""

    async def calls() -> tuple[dict[str, Any], Mapping[str, Any], _Pair, Any]:
        async with _session(args, base_url) as agent:
            answer: dict[str, Any] = await agent.call(DISPUTES_OP, {"term": args.term})
            dispute = _named_dispute(args, answer)
            first, second = _two_claims(args, dispute)
            if args.dry_run:
                return answer, dispute, (first, second), None
            # The read names the two rows; the hashes are the ones the flags carry, of
            # the texts that were read before this run.
            body = {
                "memory_id": first.get("memory_id"),
                "peer_id": second.get("memory_id"),
                "decision": args.action,
                "reason": args.reason,
                "approved_sha256": args.sha256,
                "peer_approved_sha256": args.peer_sha256,
            }
            try:
                written = await agent.call(RESOLVE_OP, body)
            except PreconditionFailed as e:
                # Any other 409 arrives as this class too: only the hash check is a
                # change of the text, and it is not sent again.
                if e.code != PreconditionFailed.code:
                    raise
                raise _Stop(1, _changed(args)) from None
            return answer, dispute, (first, second), written

    _check_flags(args)
    answer, dispute, pair, written = asyncio.run(calls())
    if written is not None:
        return _decided(args, [str(claim.get("memory_key")) for claim in pair], written)
    shown, send = _would_decide(args, dispute, pair)
    if args.json:
        # The lines that say how to send it go to stderr, so stdout holds the JSON alone.
        print(_dump(answer))
        print("\n".join(send), file=sys.stderr)
        return 0
    print("\n".join(shown + send))
    _print_notes(answer)
    return 0


def _would_withdraw(args: argparse.Namespace, answer: Mapping[str, Any], found: _Record) -> int:
    kind, record = found
    if args.json:
        # The hint goes to stderr, so stdout holds the JSON alone.
        print(_dump(answer))
        print(APPLY_HINT, file=sys.stderr)
        return 0
    lines = [
        f"would withdraw: {_record_line(kind, record)}",
        f"  {'reason':<12}{_line(args.reason)}",
    ]
    if record.get("current"):
        lines.append("The name needs review again once it is withdrawn.")
    print("\n".join([*lines, APPLY_HINT]))
    _print_notes(answer)
    return 0


def _withdraw(args: argparse.Namespace, base_url: str | None) -> int:
    """`withdraw`: read the dispute, then print the record it would remove, or with
    `--apply` remove it by the two keys the record names."""

    async def calls() -> tuple[dict[str, Any], _Record, Any]:
        async with _session(args, base_url) as agent:
            answer: dict[str, Any] = await agent.call(DISPUTES_OP, {"term": args.term})
            found = _one_record(args, _named_dispute(args, answer))
            if args.dry_run:
                return answer, found, None
            first, second = _pair(found[1])
            body = {"memory_key_a": first, "memory_key_b": second, "reason": args.reason}
            return answer, found, await agent.call(REMOVE_OP, body)

    _check_flags(args)
    answer, found, written = asyncio.run(calls())
    if written is None:
        return _would_withdraw(args, answer, found)
    first, second = map(_line, _pair(found[1]))
    if args.json:
        print(_dump(written))
    if not written.get("removed"):
        why = f"no live record joins {first} and {second}; nothing was withdrawn"
        raise _Stop(1, why, written)
    if not args.json:
        print(f"withdrawn: the {found[0]} record of {first} and {second}")
        _print_notes(written)
    return 0


_RUNNERS: Mapping[str, Callable[[argparse.Namespace, str | None], int]] = {
    "disputes": _disputes,
    "allow": _decide,
    "confirm": _decide,
    "withdraw": _withdraw,
}


def run(args: argparse.Namespace, base_url: str | None) -> int:
    """Run `loom definitions <action>`. A stop of the command's own prints its line and
    exits with its code; a request that fails raises, as every command's does."""
    try:
        return _RUNNERS[args.action](args, base_url)
    except _Stop as stop:
        # After anything printed, and on standard error.
        sys.stdout.flush()
        print(f"loom definitions {args.action}: {stop.why}", file=sys.stderr)
        if stop.answer is not None and not args.json:
            for note in notes(stop.answer):
                print(note, file=sys.stderr)
        return stop.code
