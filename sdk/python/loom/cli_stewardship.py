"""`loom stewardship`: who answers for a namespace's shared memories and documents, and
the review of one by the hash of the content read.

  loom stewardship list --namespace team --mine
  loom stewardship show --kind memory glossary/sla --agent support-bot --namespace team
  loom stewardship assign --kind document handbook/refunds.md --namespace team \\
      --steward ana@example.com --every 90 --apply
  loom stewardship review --kind memory glossary/sla --agent support-bot \\
      --namespace team --result confirmed --sha256 <content_sha256> --apply

`list` and `show` need the viewer role. `assign` needs an admin of the namespace and is
audited. `review` needs a signed-in person who can write the namespace, never a service
account or an agent's token, and is audited; being named the steward grants nothing.

A target is one of three kinds. A memory is named by its key and `--agent`, the agent
that wrote it, which `list` prints. A document is named by its `source_uri`. The
namespace's steward (`--kind namespace`, no key) is the fallback for the items whose own
steward cannot act. Only a row the namespace shares is a target: one user's or one
session's memory and one user's document are not.

Each item has a state, the first of these that holds:

  missing               it has no content a steward can review
  never_reviewed        nobody has reviewed it
  out_of_date           the content changed after its newest review
  correction_requested  the newest review asked for a correction
  needs_evidence        the newest review asked for evidence
  overdue               the interval has passed since the newest confirming review
  due                   the interval passes within 14 days
  current               reviewed, unchanged and inside the interval

and a problem when its steward cannot act:

  unassigned            it has no steward
  steward_revoked       the steward can no longer sign in
  steward_no_grant      the steward holds no direct writer or admin grant on the namespace
  group_inactive        the steward is a group that no longer exists or has no member

A state changes nothing about how the item is served or ranked.

`list` prints one line an item: its kind, its key, its agent, its steward and who acts
in the steward's place, the interval, the state, the next review and the problem; then
the counts over every item and the fallback steward. `--mine` lists the items you are
responsible for and `--problems` the ones whose steward has a problem. `list` takes the
op's other fields as `name=value` after the flags (`state=overdue`, one token a state);
`loom call stewardship.list --help` lists them. `fields=<name>` narrows the items and
goes with `--json`.

`assign` names the steward (`--steward`), the days between reviews (`--every`), or both;
a flag left out keeps what is stored. A steward is a Loom account with a direct writer
or admin grant on the namespace, or `group:<id>`. The interval is 30 to 730 days.
`--every 0 --steward ''` ends stewardship of an item and removes its steward. Without
`--apply` it prints the change and stores nothing.

A review is a loop: `list --mine`, then `show`, then the command `show` printed. A
review binds the hash served with the content: `show` and `review` without `--apply`
print it with the text, the command computes no hash, and content that changed since is
refused. `review --apply` needs `--sha256` and sends one request.

`--result` says what you found. `confirmed` records that the content is still right and
attests a memory as `memory.verify` does. `correction-requested` records that it needs a
correction and `needs-evidence` that it needs a source; each removes a live attestation
of a memory. A document has no attestation. A review holds no text: what is wrong is
said in a report filed first with `loom reports file`, and `review --result
correction-requested` without `--apply` prints that command.

`show` and `review` without `--apply` read the content with `memory.get` or
`knowledge.get`, a read like any other. `loom worklist --kind review` lists the items
whose review waits and `loom curator status` counts them.

`--json` prints the operation's answer: of `stewardship.list` for `list`, of
`stewardship.get` for `show` and for `assign` without `--apply`, the content read for
`review` without `--apply`, and the write's answer with `--apply`.

Exit 0 when a listing, an item or a dry run was printed, when an assignment was stored
or was already stored, and when a review was recorded. Exit 1 for `show` of a target
that was never assigned, for `review` without `--apply` when there is nothing to review,
for content that changed after it was read, and when the server refused the call or the
call failed. Exit 2 for a usage error, before any request.
"""

from __future__ import annotations

import argparse
import asyncio
import json
import sys
from collections.abc import Awaitable, Callable, Mapping, Sequence
from typing import Any

from loom import cli_fields, cli_output
from loom.cli_apply import APPLY_HINT, add_apply_flags
from loom.cli_curator import _WAITING_STATES, _line, _plural, _session, _session_options
from loom.cli_proposals import _age
from loom.cli_reports import _given, _scope, _table
from loom.cli_skill import _text
from loom.errors import PreconditionFailed

LIST_OP = "stewardship.list"
GET_OP = "stewardship.get"
ASSIGN_OP = "stewardship.assign"
REVIEW_OP = "stewardship.review"
MEMORY_OP = "memory.get"
DOCUMENT_OP = "knowledge.get"

KINDS = ("memory", "document", "namespace")
# A review's result as the flag spells it; the op's value writes each `-` as `_`.
RESULTS = ("confirmed", "correction-requested", "needs-evidence")
# The states in the order the server derives them.
STATES = (*_WAITING_STATES, "current")
# A write is sent once: a refusal during a rollout names a wait of its own, and is
# printed at once.
_ONCE = {"max_attempts": 1}
# The list's filters: a listing that sent one says so when it is empty.
_FILTERS = ("mine", "problems_only", "state")
_UNAVAILABLE = {
    "memory": (
        "unavailable for review: the memory was deleted, renamed, replaced by another, "
        "marked as wrong or sensitive, or grew past 16 KiB"
    ),
    "document": (
        "unavailable for review: the document was deleted or moved, was written again by "
        "one user, or is stored without a content hash"
    ),
}
_ENDED = (
    "not under stewardship: its stewardship was ended, and it takes no review until a "
    "namespace admin assigns an interval"
)
_NO_HASH = "the server sent no content hash with it"
_REWRITTEN = "text stored again since the review"
_COVERS = (
    "the title and the extracted text below; an edit to spacing or line breaks alone keeps a review"
)
_RECORD = "nothing was sent. To record this review of the content above, run:"
_REPORT_FIRST = (
    "A review holds no text. To say what is wrong, file a report on this content before "
    "the review (type the problem, then end the input):"
)
_CHANGED = (
    "the content changed after it was read, so no review was recorded. Read it again and "
    "review what it says now:"
)


def _action(
    actions: Any, family: argparse.ArgumentParser, name: str, help: str
) -> argparse.ArgumentParser:
    """One subcommand with the options every one takes."""
    p: argparse.ArgumentParser = actions.add_parser(
        name, help=help, description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    p.add_argument("--namespace", required=True, metavar="NS", help="the namespace of the items")
    p.add_argument("--json", action="store_true", help="print the operation's answer")
    _session_options(p)
    # The family as it was run (`loom stewardship`, `python -m loom stewardship`), for
    # the commands the output prints.
    p.set_defaults(command=family.prog)
    return p


def _target_options(p: argparse.ArgumentParser, kinds: Sequence[str]) -> None:
    """The options that name one target. Which of them a kind needs is checked when the
    command runs: the parser takes a memory without `--agent`."""
    p.add_argument("--kind", required=True, choices=kinds, help="what the target is")
    p.add_argument(
        "key",
        nargs="?",
        metavar="KEY",
        help="a memory's key or a document's source_uri; none for the namespace",
    )
    p.add_argument("--agent", metavar="AGENT", help="for a memory: the agent that wrote it")


def _list_parser(actions: Any, family: argparse.ArgumentParser) -> None:
    p = _action(actions, family, "list", "the items under stewardship, one line each")
    p.set_defaults(tokens_op=LIST_OP)
    p.add_argument("--mine", action="store_true", help="only the items you are responsible for")
    p.add_argument(
        "--problems", action="store_true", help="only the items whose steward has a problem"
    )
    p.add_argument(
        "--limit", type=int, metavar="N", help="list at most N (default: the operation's)"
    )


def _assign_parser(actions: Any, family: argparse.ArgumentParser) -> None:
    p = _action(actions, family, "assign", "name a target's steward, its review interval, or both")
    _target_options(p, KINDS)
    p.add_argument(
        "--steward", metavar="SUBJECT", help="a Loom account or group:<id>; '' names nobody"
    )
    p.add_argument(
        "--every",
        type=int,
        metavar="DAYS",
        help="the days between reviews, 30 to 730; 0 ends stewardship of the item",
    )
    add_apply_flags(p, sends="store the assignment")


def _review_parser(actions: Any, family: argparse.ArgumentParser) -> None:
    p = _action(actions, family, "review", "record your review of the content you read")
    _target_options(p, KINDS[:2])
    p.add_argument("--result", required=True, choices=RESULTS, help="what the review found")
    p.add_argument(
        "--sha256",
        metavar="HASH",
        help="the content hash printed with the text you read; --apply needs it",
    )
    add_apply_flags(p, sends="record the review")


def add_parser(sub: Any) -> None:
    family = sub.add_parser(
        "stewardship",
        help=(
            "list who answers for a namespace's shared memories and documents, read one, "
            "assign a steward and record a review"
        ),
        description=__doc__,
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    actions = family.add_subparsers(dest="action", required=True)
    _list_parser(actions, family)
    show = _action(actions, family, "show", "one item with its reviews and the content to review")
    _target_options(show, KINDS)
    _assign_parser(actions, family)
    _review_parser(actions, family)


def _target_error(args: argparse.Namespace) -> str:
    """Why the flags name no target; "" when they name one."""
    kind = args.kind
    if kind != "namespace" and not args.key:
        return f"--kind {kind} needs a key: a memory's key, or a document's source_uri"
    if kind == "memory" and not args.agent:
        return (
            "a memory is named by its key and the agent that wrote it: add --agent (the list "
            "prints it)"
        )
    if kind != "memory" and args.agent is not None:
        return f"--agent names the agent that wrote a memory; a {kind} target has none"
    if kind == "namespace" and args.key is not None:
        return "--kind namespace takes no key"
    return ""


def _usage_error(args: argparse.Namespace) -> str:
    """Why a command cannot be sent as given; "" when it can."""
    if args.action == "list":
        # The lines print fields the server leaves out of a narrowed item.
        if args.token_fields.get("fields") and not args.json:
            return "fields narrows the items of the JSON answer: add --json"
        return ""
    if why := _target_error(args):
        return why
    if args.action == "assign":
        if args.steward is None and args.every is None:
            return "name a steward with --steward, an interval with --every, or both"
        if args.kind == "namespace" and args.every is not None:
            return "the namespace takes a fallback steward and no interval"
    if args.action == "review" and not args.dry_run and not args.sha256:
        return (
            "--apply needs --sha256, the hash of the content you read; run the command "
            "without --apply to print it"
        )
    return ""


def _target_fields(args: argparse.Namespace) -> dict[str, Any]:
    """The target as an op reads it. A document and the namespace are one row whatever
    agent the call carries, so only a memory names one."""
    if args.kind == "memory":
        return {"target_kind": "memory", "target_key": args.key, "agent": args.agent}
    if args.kind == "document":
        return {"target_kind": "document", "target_key": args.key}
    return {"target_kind": "namespace"}


def _name(args: argparse.Namespace) -> str:
    """The target as every line names it."""
    if args.kind == "memory":
        return f"memory {_line(args.key)} (agent {_line(args.agent)})"
    if args.kind == "document":
        return f"document {_line(args.key)}"
    return f"namespace {_line(args.namespace)}"


def _command(args: argparse.Namespace, action: str, *flags: str) -> str:
    """The command that runs `action` on this target, as one indented shell line. A key
    that begins with `-` goes last, after `--`: anywhere else it reads as an option."""
    key = "" if args.kind == "namespace" else args.key
    words = [*args.command.split(), action, "--kind", args.kind]
    if key and not key.startswith("-"):
        words.append(key)
    if args.kind == "memory":
        words += cli_output.option("--agent", args.agent)
    words += ["--namespace", args.namespace]
    after = [*flags, *(["--", key] if key.startswith("-") else [])]
    return f"  {cli_output.printed_command(words, cli_output.session_words(args), after)}"


def _fact(label: str, value: object) -> str:
    """One labelled line of an item, its value on one terminal line."""
    return f"  {label:<13}{_line(value)}"


def _steward(item: Mapping[str, Any]) -> str:
    return str(item.get("steward") or "nobody")


def _falls_to(item: Mapping[str, Any]) -> str:
    """Who acts in the steward's place; "" when the steward does, or nobody can."""
    responsible = item.get("responsible") or ""
    return "" if responsible == item.get("steward") else str(responsible)


def _next_review(item: Mapping[str, Any]) -> str:
    """When the confirmed review runs out, with how long ago for an overdue item; ""
    without one."""
    at = item.get("next_review_at")
    if not at:
        return ""
    return f"{at} (overdue {_age(at)})" if item.get("state") == "overdue" else str(at)


def _when(at: object) -> str:
    return f"{at} ({_age(at)} ago)"


def _row(item: Mapping[str, Any]) -> tuple[str, ...]:
    """The cells of one line of `list`."""
    falls = _falls_to(item)
    notes = [item.get("problem"), _REWRITTEN if item.get("rewritten_since_review") else ""]
    return (
        _line(item.get("target_kind") or "-"),
        _line(item.get("target_key") or "-"),
        _line(item.get("agent") or "-"),
        _line(_steward(item) + (f", falls to {falls}" if falls else "")),
        _line(f"{item.get('review_every_days', 0)}d"),
        _line(item.get("state") or "-"),
        _line(_next_review(item) or "-"),
        _line(", ".join(str(note) for note in notes if note)),
    )


def _counts_line(counts: Mapping[str, Any], namespace: str) -> str:
    """How many items the namespace holds, by state and by problem, whatever the filters."""
    by_state = counts.get("by_state") or {}
    states = [s for s in STATES if s in by_state] + [s for s in by_state if s not in STATES]
    parts = [f"{by_state[s]} {s}" for s in states]
    parts += [f"{count} {problem}" for problem, count in (counts.get("by_problem") or {}).items()]
    if (counts.get("nobody_to_act") or 0) > 0:
        parts.append(f"{counts['nobody_to_act']} with nobody to act")
    total = f"{_plural(counts.get('total') or 0, 'item')} under stewardship in {namespace}"
    return _line(f"{total}: {', '.join(parts)}" if parts else total)


def render_list(answer: Mapping[str, Any], namespace: str, *, filtered: bool) -> str:
    """The listing as lines: one an item, each column as wide as its widest cell, then
    the counts, the fallback steward and a line when more match than were listed."""
    rows = [_row(item) for item in answer.get("items") or [] if isinstance(item, Mapping)]
    if rows:
        lines = _table(rows)
    elif filtered:
        lines = ["No item matches the filters."]
    else:
        lines = ["No item is under stewardship in this namespace."]
    lines.append(_counts_line(answer.get("counts") or {}, namespace))
    problem = answer.get("fallback_problem")
    fallback = f"{answer.get('fallback_steward') or 'none'}{f' ({problem})' if problem else ''}"
    lines.append(_line(f"fallback steward: {fallback}"))
    if answer.get("truncated"):
        lines.append(
            f"the first {len(rows)} matching items are listed: raise --limit (at most 500), or "
            "narrow with --mine, --problems or state=<state>"
        )
    return "\n".join(lines)


def _review_lines(item: Mapping[str, Any], reviews: Sequence[Any] | None) -> list[str]:
    """The reviews of an item: each one the read served, newest first, or without a list
    the item's last one."""
    if reviews is None:
        last = item.get("last_review")
        if not isinstance(last, Mapping):
            return []
        said = (
            f"{last.get('result')} by {last.get('reviewed_by')} at {_when(last.get('reviewed_at'))}"
        )
        return [_fact("last review", said)]
    if not reviews:
        return [_fact("reviews", "none recorded")]
    lines = ["  reviews"]
    for review in reviews:
        cells = [
            str(review.get("result")),
            f"by {review.get('reviewed_by')}",
            _when(review.get("reviewed_at")),
        ]
        if review.get("of_current_content") is False:
            cells.append("of earlier content")
        lines.append(f"    {_line('  '.join(cells))}")
    return lines


def _item_lines(
    args: argparse.Namespace, item: Mapping[str, Any], reviews: Sequence[Any] | None = None
) -> list[str]:
    """One item: the target and its state, then a line a fact it holds. The namespace
    takes neither an interval nor a review, so it prints neither."""
    fallback = args.kind == "namespace"
    state = "fallback steward" if fallback else item.get("state") or "not under stewardship"
    lines = [f"{_name(args)}  {_line(state)}", _fact("steward", _steward(item))]
    if falls := _falls_to(item):
        lines.append(_fact("falls to", falls))
    if item.get("problem"):
        lines.append(_fact("problem", item["problem"]))
    if not fallback:
        days = item.get("review_every_days")
        lines.append(_fact("interval", f"every {days} days" if days else "none: stewardship ended"))
    if item.get("assigned_at"):
        by = f"by {item.get('assigned_by')} at {_when(item['assigned_at'])}"
        lines.append(_fact("assigned", by))
    if due := _next_review(item):
        lines.append(_fact("next review", due))
    if item.get("rewritten_since_review"):
        lines.append(_fact("note", f"{_REWRITTEN}; the words are the reviewed ones"))
    return lines if fallback else lines + _review_lines(item, reviews)


async def _read_content(args: argparse.Namespace, agent: Any) -> tuple[dict[str, Any], str]:
    """The content of the target as its read op answers it, and why that answer is not
    the target's reviewable content ("" when it is). A memory read that answers another
    agent's, user's or session's row is not the target's: `memory.get` falls back to the
    key under any agent."""
    if args.kind == "memory":
        read: dict[str, Any] = await agent.call(
            MEMORY_OP, {"memory_key": args.key, "agent": args.agent}
        )
        shared = (read.get("user_id") or "-", read.get("session_id") or "-") == ("-", "-")
        if not (read.get("found") and read.get("agent") == args.agent and shared):
            return read, (
                f"no live shared memory {_line(args.key)} of agent {_line(args.agent)} was read"
            )
    else:
        read = await agent.call(DOCUMENT_OP, {"source_uri": args.key})
        if not read.get("found"):
            return read, f"no live document {_line(args.key)} was read"
    return read, "" if read.get("content_sha256") else _NO_HASH


def _partial(coverage: object) -> str:
    """What the extraction left out of a document's text; "" when it read all of it."""
    if not isinstance(coverage, Mapping):
        return ""
    total, extracted, lost = coverage.get("total"), coverage.get("extracted"), coverage.get("lost")
    if isinstance(total, int | float) and isinstance(extracted, int | float):
        short = extracted < total
        read = f"the extraction read {extracted} of {total} {coverage.get('unit') or 'units'}"
    else:
        short = False
        read = "the extraction did not read the whole file"
    if not short and not coverage.get("failed") and not lost:
        return ""
    return read + (f"; not kept: {', '.join(map(str, lost))}" if lost else "")


def _verified(read: Mapping[str, Any]) -> str:
    verification = read.get("verification")
    if verification in ("human", "process"):
        return f"by {read.get('verified_by')}"
    return "no: edited since it was verified" if verification == "stale" else "no"


def _content_lines(kind: str, read: Mapping[str, Any]) -> list[str]:
    """The content under review: its hash and what names the write, then the text."""
    lines = ["content", _fact("sha256", read.get("content_sha256"))]
    if kind == "memory":
        if read.get("version_text"):
            lines.append(_fact("version", read["version_text"]))
        lines.append(_fact("verified", _verified(read)))
        value = read.get("value")
        text = (
            value
            if isinstance(value, str)
            else json.dumps(value, indent=2, ensure_ascii=False, default=str)
        )
    else:
        lines.append(_fact("revision", f"{read.get('revision')}, document id {read.get('doc_id')}"))
        lines.append(_fact("covers", _COVERS))
        if partial := _partial(read.get("coverage")):
            lines.append(_fact("partial", partial))
        content = str(read.get("content") or "")
        # The hash covers the title, so the title is part of what is reviewed.
        text = f"{read['title']}\n\n{content}" if read.get("title") else content
    return [*lines, "", _text(text)]


def _report_command(args: argparse.Namespace, read: Mapping[str, Any]) -> str:
    """The `loom reports file` command that reports the content read as incorrect: the
    write it names is the one the read served."""
    if args.kind == "memory":
        named = {
            "agent": args.agent,
            "target_version": read.get("version_text"),
            "target_sha256": read.get("content_sha256"),
        }
    else:
        named = {"target_doc_id": read.get("doc_id"), "target_version": read.get("revision")}
    words = [*args.command.split()[:-1], "reports", "file", "--namespace", args.namespace]
    after = ["--kind", "incorrect", "--target-kind", args.kind]
    after += [*cli_output.option("--target-key", args.key), "--problem", "@-"]
    after += [f"{name}={value}" for name, value in named.items() if value not in (None, "")]
    return f"  {cli_output.printed_command(words, cli_output.session_words(args), after)}"


def _print(
    args: argparse.Namespace,
    shown: Mapping[str, Any],
    lines: Sequence[str],
    answers: Sequence[Mapping[str, Any]],
    after: Sequence[str] = (),
) -> int:
    """Print what a command answers and exit 0: with `--json` the answer `shown`
    unchanged and the lines `after` it on standard error; else `lines`, then `after`,
    then on standard error what the server did not apply and what `answers` are missing."""
    if args.json:
        print(json.dumps(shown, indent=2, default=str))
        for line in after:
            print(line, file=sys.stderr)
        return 0
    print("\n".join([*lines, *after]))
    # After the text, and on standard error: a script reads the text alone.
    sys.stdout.flush()
    for answer in answers:
        for note in cli_output.notes(answer):
            print(note, file=sys.stderr)
    return 0


def _refuse(args: argparse.Namespace, *lines: str) -> int:
    """Say on standard error why nothing was printed; exit 1."""
    print(f"loom stewardship {args.action}: {lines[0]}", file=sys.stderr)
    for line in lines[1:]:
        print(line, file=sys.stderr)
    return 1


async def _list(args: argparse.Namespace, agent: Any) -> int:
    flags = {**_scope(args), "mine": args.mine, "problems_only": args.problems, "limit": args.limit}
    body = cli_fields.with_flags(_given(flags), args.token_fields)
    answer: dict[str, Any] = await agent.call(LIST_OP, body)
    filtered = any(body.get(name) for name in _FILTERS)
    text = render_list(answer, args.namespace, filtered=filtered)
    return _print(args, answer, [text], [answer])


async def _show(args: argparse.Namespace, agent: Any) -> int:
    got: dict[str, Any] = await agent.call(GET_OP, _target_fields(args))
    item = got.get("item")
    if not got.get("found") or not isinstance(item, Mapping):
        if args.kind == "namespace":
            return _refuse(args, f"{_line(args.namespace)} has no fallback steward")
        never = f"no steward was ever assigned to {_name(args)} in {_line(args.namespace)}"
        words = [*args.command.split(), "list", *cli_output.option("--namespace", args.namespace)]
        listing = f"`{cli_output.printed_command(words, cli_output.session_words(args))}`"
        named = f"a memory is named by its key and the agent that wrote it; {listing} prints both"
        hint = [f"{named} for every item under stewardship"] if args.kind == "memory" else []
        return _refuse(args, never, *hint)
    lines = _item_lines(args, item, got.get("reviews") or [])
    answers = [got]
    if args.json or args.kind == "namespace":
        return _print(args, got, lines, answers)
    if not item.get("review_every_days"):
        lines.append(_ENDED)
    elif item.get("state") == "missing":
        lines.append(_UNAVAILABLE[args.kind])
    else:
        read, why = await _read_content(args, agent)
        answers.append(read)
        lines += [f"no content to review: {why}"] if why else _reviewable(args, read)
    return _print(args, got, lines, answers)


def _reviewable(args: argparse.Namespace, read: Mapping[str, Any]) -> list[str]:
    """The content `show` read, and the command that records that it is still right."""
    confirm = ("--result", "confirmed", "--sha256", str(read["content_sha256"]), "--apply")
    return [
        "",
        *_content_lines(args.kind, read),
        "",
        "To record that this content is still right, run:",
        _command(args, "review", *confirm),
        "For another result, write correction-requested or needs-evidence in place of confirmed.",
    ]


def _change(stored: str, new: str | None) -> str:
    """A stored value beside the one a flag names, or kept when no flag names one."""
    return f"{stored} (kept)" if new is None else f"{stored} -> {new}"


async def _assign(args: argparse.Namespace, agent: Any) -> int:
    if args.dry_run:
        return await _assign_preview(args, agent)
    body = _target_fields(args)
    if args.steward is not None:
        body["steward"] = args.steward
    if args.every is not None:
        body["review_every_days"] = args.every
    answer: dict[str, Any] = await agent.call(ASSIGN_OP, body, retry=_ONCE)
    item = answer.get("item")
    said = "saved" if answer.get("changed") else "unchanged"
    if isinstance(item, Mapping):
        block = _item_lines(args, item)
        lines = [f"{said}: {block[0]}", *block[1:]]
    elif answer.get("changed"):
        lines = [f"saved: {_name(args)}"]
    else:
        lines = [f"unchanged: no steward was ever assigned to {_name(args)}"]
    return _print(args, answer, lines, [answer])


async def _assign_preview(args: argparse.Namespace, agent: Any) -> int:
    """What `assign --apply` would change, beside the assignment stored now."""
    got: dict[str, Any] = await agent.call(GET_OP, _target_fields(args))
    item = got.get("item") if got.get("found") else None
    stored = item if isinstance(item, Mapping) else {}
    lines = [f"would assign {_name(args)}"]
    if not stored:
        lines.append("  no steward was ever assigned")
    steward = None if args.steward is None else args.steward.strip() or "nobody"
    lines.append(_fact("steward", _change(_steward(stored), steward)))
    if args.kind != "namespace":
        days = stored.get("review_every_days")
        every = None
        if args.every is not None:
            every = (
                f"every {args.every} days" if args.every else "none: stewardship of the item ends"
            )
        lines.append(_fact("interval", _change(f"every {days} days" if days else "none", every)))
    return _print(args, got, lines, [got], after=[APPLY_HINT])


async def _review(args: argparse.Namespace, agent: Any) -> int:
    if args.dry_run:
        return await _review_preview(args, agent)
    # The hash is the flag's: this run read no content, and the server compares it.
    sent = {"result": args.result.replace("-", "_"), "if_match_sha256": args.sha256}
    try:
        answer: dict[str, Any] = await agent.call(
            REVIEW_OP, {**_target_fields(args), **sent}, retry=_ONCE
        )
    except PreconditionFailed as e:
        if e.code != PreconditionFailed.code:
            raise
        # The refusal's hash is of content nobody read: it is not printed.
        return _refuse(args, _CHANGED, _command(args, "show"))
    item = answer.get("item")
    held = item if isinstance(item, Mapping) else {}
    due = held.get("next_review_at") or "none until a review confirms the content"
    lines = [
        f"recorded {args.result}: {_name(args)}",
        _fact("state", held.get("state") or "-"),
        _fact("next review", due),
    ]
    return _print(args, answer, lines, [answer])


async def _review_preview(args: argparse.Namespace, agent: Any) -> int:
    """The item and the content a review would be of, with the command that records it.
    Nothing is written, and nothing is printed for a target that takes no review."""
    got: dict[str, Any] = await agent.call(GET_OP, _target_fields(args))
    item = got.get("item")
    if not got.get("found") or not isinstance(item, Mapping) or not item.get("review_every_days"):
        return _refuse(
            args,
            f"{_name(args)} is not under stewardship in {_line(args.namespace)}; a namespace "
            "admin assigns a review interval first",
        )
    if item.get("state") == "missing":
        return _refuse(args, f"{_name(args)} is {_UNAVAILABLE[args.kind]}")
    read, why = await _read_content(args, agent)
    if why:
        return _refuse(args, f"{why}; nothing to review")
    sha = str(read["content_sha256"])
    closing: list[str] = []
    if args.sha256 and args.sha256 != sha:
        closing.append("--sha256 is not the hash of this content as it reads now")
    if args.result == "correction-requested":
        closing += [_REPORT_FIRST, _report_command(args, read)]
    record = ("--result", args.result, "--sha256", sha, "--apply")
    closing += [_RECORD, _command(args, "review", *record)]
    lines = [
        f"would record {args.result} for:",
        *_item_lines(args, item, got.get("reviews") or []),
        "",
        *_content_lines(args.kind, read),
        "",
    ]
    return _print(args, read, lines, [got, read], after=closing)


_RUNNERS: Mapping[str, Callable[[argparse.Namespace, Any], Awaitable[int]]] = {
    "list": _list,
    "show": _show,
    "assign": _assign,
    "review": _review,
}


async def _run(args: argparse.Namespace, base_url: str | None) -> int:
    async with _session(args, base_url) as agent:
        return await _RUNNERS[args.action](args, agent)


def run(args: argparse.Namespace, base_url: str | None) -> int:
    """Run `loom stewardship <action>`. A target the flags do not name, a field named
    twice and a write with nothing to send are exit 2 before any request; a request that
    fails raises, as every command's does."""
    if why := _usage_error(args):
        print(f"loom stewardship {args.action}: {why}", file=sys.stderr)
        return 2
    try:
        return asyncio.run(_run(args, base_url))
    except cli_fields.FieldError as e:
        print(f"loom stewardship {args.action}: {e}", file=sys.stderr)
        return 2
