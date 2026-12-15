"""`loom review`: read a decision with the quote it was mined from, its confirmation and
its review history, and confirm it or withdraw your confirmation.

  loom review show 6b47c9b7-1f0e-4c51-9d2a-0d3c2f6e8a11 --namespace eng --save d.json
  loom review show 6b47c9b7-1f0e-4c51-9d2a-0d3c2f6e8a11 --namespace eng --history
  loom review confirm 6b47c9b7-1f0e-4c51-9d2a-0d3c2f6e8a11 --namespace eng --from d.json --apply
  loom review confirm 6b47c9b7-1f0e-4c51-9d2a-0d3c2f6e8a11 --namespace eng
  loom review withdraw 6b47c9b7-1f0e-4c51-9d2a-0d3c2f6e8a11 --namespace eng --apply

`show` reads the decision with memory.get_by_id and prints it, its origin, the quote with
its speaker, offset and UTC time, its check flags, its confirmation and the full
content_sha256. `--save FILE` writes {memory_id, namespace, content_sha256}.
`--history` adds the review records, oldest first: who confirmed, corrected, marked it
wrong or withdrew, when, and for a correction the text before and after it. A reject's
reason and a reviewer's note are printed to writers of the namespace only. When the
server could not read the review records, the confirmation and the history say so; when
a review is closed to you, why. `--json` prints the server's answer.

`confirm` sends decision.review with the hash given by --sha256 or read from --from FILE.
Without --apply nothing is sent: the command prints the operation's arguments. At a
terminal you may leave the hash out: the command reads the decision, prints it with its
full content_sha256 and asks before it sends that hash. Off a terminal a hash is
required. A confirm of a meeting or Slack decision says the conversation decided it, as
written; it does not say you agree. A confirm of a document or recorded decision says it
is right, as written. `withdraw` undoes your own confirmation; the text stays as it is.
Writers of the namespace confirm any decision; a person whose verified email is on the
meeting's attendee list, or among the people of the Slack conversation, confirms with
read access.

Exit codes of `show`: 0 for a decision printed, 1 when no decision with that id can be
read, 2 when the server refused the read or could not be reached. Of `confirm` and
`withdraw`: 0 for a review sent, or without --apply its arguments printed; 1 when the
server answered the review with an error, nothing was sent, no decision with that id can
be read at a terminal, or --from FILE holds no hash; 2 when the server refused the read
or could not be reached, or a confirm off a terminal names no hash.
"""

from __future__ import annotations

import argparse
import asyncio
import json
import sys
from collections.abc import Mapping, Sequence
from datetime import UTC, datetime
from pathlib import Path
from typing import TYPE_CHECKING, Any

from loom.cli_apply import APPLY_HINT, add_apply_flags
from loom.cli_curator import _session_options
from loom.cli_docs import _escaped, line
from loom.cli_output import print_notes
from loom.cli_person import person_session, refusal, refused, require_op
from loom.cli_text import actor_text
from loom.errors import LoomError

if TYPE_CHECKING:
    from loom.agent import Agent

OP = "memory.get_by_id"
REVIEW = "decision.review"
# The actions that send a review; those naming the text they review take its hash.
REVIEWS = ("confirm", "withdraw")
HASHED = ("confirm",)
_YES = ("y", "yes")
NOTHING_SENT = "Nothing was sent."
WITHDRAWN = "Confirmation withdrawn. The decision's text stays as it is."
# Where a decision came from, as the dashboard's origin badge words it.
ORIGIN_WORDS: Mapping[str, str] = {
    "meeting": "From a meeting transcript",
    "chat": "From Slack",
    "document": "From a document",
    "recorded": "Recorded",
}
# What each review record did, as its history line words it.
ACTION_WORDS: Mapping[str, str] = {
    "confirm": "confirmed",
    "correct": "corrected",
    "reject": "marked wrong",
    "withdraw": "withdrew",
    "cleared": "cleared",
    "process_checked": "checked",
    "needs_evidence": "asked for evidence",
}
# A withdraw of a reject reopens the decision.
REOPENED = "reopened"
FLAG_WORDS: Mapping[str, str] = {
    "number": "the number",
    "name": "the name",
    "term": "the term",
    "term_near": "the term",
}
NO_TEXT = "(text no longer kept)"
AS_ADMIN = "as_admin"
# Printed for a confirmation, or a history, the server did not read: never "unconfirmed"
# or no line at all, which read as a decision nobody reviewed.
REVIEWS_UNREAD = "reviews could not be read"
HISTORY_UNREAD = "The review history could not be read."
# The `degraded` notes of a read whose review records were not folded.
_UNREAD_NOTES = ("decision_trust: review_records_unread", "decision_trust: review_records_over_cap")


def add_parser(sub: Any) -> None:
    p = sub.add_parser(
        "review",
        help="read a meeting or chat decision with its quote, confirmation and review history",
        description=__doc__,
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    actions = p.add_subparsers(dest="action", required=True)
    show = actions.add_parser(
        "show",
        help="print a decision with its quote, check flags, confirmation and content_sha256",
        description=__doc__,
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    show.add_argument("memory_id", metavar="MEMORY_ID", help="the decision's memory_id")
    show.add_argument("--namespace", help="its namespace (default: the token's)")
    show.add_argument(
        "--save",
        metavar="FILE",
        help="write the decision's memory_id, namespace and content_sha256 to FILE as JSON",
    )
    show.add_argument("--history", action="store_true", help="add the review records, oldest first")
    show.add_argument("--json", action="store_true", help="print the server's answer")
    _session_options(show)
    confirm = actions.add_parser(
        "confirm",
        help="confirm a decision as written, by the hash of the text you read",
        description=__doc__,
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    withdraw = actions.add_parser(
        "withdraw",
        help="withdraw your own confirmation of a decision; its text stays as it is",
        description=__doc__,
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    for p_action in (confirm, withdraw):
        p_action.add_argument("memory_id", metavar="ID", help="the decision's memory_id")
        p_action.add_argument("--namespace", required=True, help="its namespace")
        if p_action is confirm:
            given = p_action.add_mutually_exclusive_group()
            given.add_argument(
                "--sha256", help="the content_sha256 of the text you read (loom review show)"
            )
            given.add_argument(
                "--from",
                dest="from_file",
                metavar="FILE",
                help="read the content_sha256 from a file `loom review show --save` wrote",
            )
        p_action.add_argument("--note", default="", help="a note kept with the review")
        add_apply_flags(p_action, sends="send decision.review")
        p_action.add_argument("--json", action="store_true", help="print the server's answer")
        _session_options(p_action)


def run(args: argparse.Namespace, base_url: str | None) -> int:
    """Run `loom review <action>`; its exit code."""
    if args.action in REVIEWS:
        return _review(args, base_url)
    answer = asyncio.run(_read(args, base_url))
    return answer if isinstance(answer, int) else _show(args, answer)


async def _read(args: argparse.Namespace, base_url: str | None) -> dict[str, Any] | int:
    """The decision as memory.get_by_id answers it, or the exit code of a refusal."""
    body: dict[str, Any] = {"memory_id": args.memory_id}
    if args.history:
        body["include_reviews"] = True
    try:
        async with person_session(args, base_url) as agent:
            if (code := await require_op(agent, "review", OP)) is not None:
                return code
            return dict(await agent.call(OP, body))
    except LoomError as e:
        return refused("review", e)


def _show(args: argparse.Namespace, answer: dict[str, Any]) -> int:
    if args.json:
        print(json.dumps(answer, indent=2, default=str))
        print_notes(answer)
        return 0 if answer.get("found") else 1
    if not answer.get("found") or answer.get("memory_type") != "decision":
        print(
            _escaped(f"loom review show: no decision {args.memory_id} that you can read"),
            file=sys.stderr,
        )
        return 1
    print(line("\n".join(render_show(answer, history=args.history))))
    if args.save:
        memory_id = str(answer.get("memory_id") or args.memory_id)
        namespace = str(answer.get("namespace") or "")
        saved = {
            "memory_id": memory_id,
            "namespace": namespace,
            "content_sha256": str(answer.get("content_sha256") or ""),
        }
        Path(args.save).write_text(json.dumps(saved, indent=2) + "\n", encoding="utf-8")
        then = f"loom review confirm {memory_id} --namespace {namespace} --from {args.save} --apply"
        print(line(f"Saved {args.save}. Confirm with: {then}"))
    print_notes(answer)
    return 0


def _review(args: argparse.Namespace, base_url: str | None) -> int:
    """`loom review confirm|withdraw`: without --apply the arguments it would send; a
    confirm names the hash of the text reviewed, or at a terminal reads the decision and
    asks before it sends that hash."""
    body: dict[str, Any] = {"memory_id": args.memory_id, "action": args.action}
    if args.note:
        body["note"] = args.note
    if args.action in HASHED:
        given = _given_hash(args)
        if isinstance(given, int):
            return given
        if not given and not sys.stdin.isatty():
            print(
                f"loom review: `{args.action}` needs --sha256 or --from FILE off a terminal: "
                "read the hash with loom review show.",
                file=sys.stderr,
            )
            return 2
        if given:
            body["if_match_sha256"] = given
    if "if_match_sha256" not in body and args.action in HASHED:
        return asyncio.run(_asked(args, base_url, body))
    if args.dry_run:
        _would_send(args, body)
        return 0
    return asyncio.run(_send(args, base_url, body))


def _given_hash(args: argparse.Namespace) -> str | int:
    """The hash --sha256 names or --from FILE holds; '' for neither; 1, with why
    printed, for a file without one."""
    if args.sha256:
        return str(args.sha256)
    if not args.from_file:
        return ""
    try:
        saved = json.loads(Path(args.from_file).read_text(encoding="utf-8"))
    except (OSError, ValueError) as e:
        print(_escaped(f"loom review: cannot read {args.from_file}: {e}"), file=sys.stderr)
        return 1
    sha = saved.get("content_sha256") if isinstance(saved, dict) else None
    if not sha:
        print(_escaped(f"loom review: {args.from_file} holds no content_sha256"), file=sys.stderr)
        return 1
    return str(sha)


def _would_send(args: argparse.Namespace, body: Mapping[str, Any]) -> None:
    sent = {"namespace": args.namespace, **body}
    if args.json:
        # The hint goes to stderr, so stdout holds the JSON alone.
        print(json.dumps(sent, indent=2))
        print(APPLY_HINT, file=sys.stderr)
        return
    print(line(f"would send {REVIEW} {json.dumps(sent)}"))
    print(APPLY_HINT)


async def _asked(args: argparse.Namespace, base_url: str | None, body: dict[str, Any]) -> int:
    """The terminal path: read the decision, print it with its full hash, and send the
    review of that hash only when the person answers yes; the answer stands for --apply."""
    try:
        async with person_session(args, base_url) as agent:
            if (code := await require_op(agent, "review", OP, REVIEW)) is not None:
                return code
            answer = dict(await agent.call(OP, {"memory_id": args.memory_id}))
            sha = str(answer.get("content_sha256") or "")
            if not answer.get("found") or answer.get("memory_type") != "decision" or not sha:
                print(
                    _escaped(f"loom review: no decision {args.memory_id} that you can read"),
                    file=sys.stderr,
                )
                return 1
            if args.json:
                print(json.dumps(answer, indent=2, default=str))
            else:
                print(line("\n".join(render_show(answer))))
            if not _yes(f"Send {args.action} for this text? [y/N] "):
                print(NOTHING_SENT, file=sys.stderr)
                return 1
            return await _sent(args, agent, {**body, "if_match_sha256": sha})
    except LoomError as e:
        return refused("review", e)


def _yes(question: str) -> bool:
    print(question, end="", file=sys.stderr)
    sys.stderr.flush()
    return sys.stdin.readline().strip().lower() in _YES


async def _send(args: argparse.Namespace, base_url: str | None, body: dict[str, Any]) -> int:
    try:
        async with person_session(args, base_url) as agent:
            if (code := await require_op(agent, "review", REVIEW)) is not None:
                return code
            return await _sent(args, agent, body)
    except LoomError as e:
        return refused("review", e)


async def _sent(args: argparse.Namespace, agent: Agent, body: dict[str, Any]) -> int:
    """Send the review and print what it did; 1, with the server's message and reason
    printed, when it answered with an error."""
    try:
        answer = await agent.call(REVIEW, body)
    except LoomError as e:
        print(refusal("review", e), file=sys.stderr)
        return 1
    if args.json:
        print(json.dumps(dict(answer), indent=2, default=str))
    else:
        print(line(review_text(args.action, answer)))
    print_notes(dict(answer))
    return 0


def review_text(action: str, answer: Mapping[str, Any]) -> str:
    """What a sent review did, in words: who the confirm is recorded under and the check
    flags it marked as checked, or that the confirmation was withdrawn."""
    if action == "withdraw":
        return WITHDRAWN
    actor = str(answer.get("actor") or "")
    if actor.startswith("process:"):
        return f"Checked by {actor_text(actor)}."
    who = actor_text(actor) + (" (participant)" if answer.get("participant") else "")
    out = f"Confirmed by {who}." if actor else "Confirmed."
    flags = int(answer.get("check_flags_reviewed") or 0)
    if flags:
        out += f" {flags} check flag{'s' if flags != 1 else ''} marked as checked."
    return out


def render_show(answer: Mapping[str, Any], *, history: bool = False) -> list[str]:
    """The lines `show` prints for a decision as memory.get_by_id answers it."""
    out = [_statement(answer.get("value"))]
    origin = str(answer.get("origin") or "recorded")
    confirmation = REVIEWS_UNREAD if reviews_unread(answer) else confirmation_text(answer)
    out.append(" · ".join([ORIGIN_WORDS.get(origin, origin), confirmation]))
    # Why a review is closed to the caller, in the server's words: the CLI keeps none.
    refusals = answer.get("review_refusal_text")
    if isinstance(refusals, Mapping):
        out.extend(dict.fromkeys(str(t) for t in refusals.values() if t))
    quote = answer.get("quote")
    if isinstance(quote, Mapping):
        out.extend(_quote_lines(quote))
    if answer.get("source_gone"):
        out.append("Its source was removed: the quote can no longer be checked.")
    for flag in answer.get("check_flags") or ():
        out.append(_flag_line(flag, quote if isinstance(quote, Mapping) else None))
    if sha := answer.get("content_sha256"):
        out.append(f"content_sha256 {sha}")
    if history:
        # No list: the records went unread or past the cap, or a server a release behind
        # ignored include_reviews.
        reviews = answer.get("reviews")
        out.extend(history_lines(reviews) if isinstance(reviews, list) else [HISTORY_UNREAD])
    return out


def reviews_unread(answer: Mapping[str, Any]) -> bool:
    """The answer's confirmation is not the records': its `degraded` notes say they went
    unread or past the cap, or it serves none (a server a release behind)."""
    degraded = answer.get("degraded")
    notes = degraded if isinstance(degraded, list) else ()
    return not isinstance(answer.get("confirmation"), Mapping) or any(
        str(n).startswith(_UNREAD_NOTES) for n in notes
    )


def _statement(value: object) -> str:
    return value if isinstance(value, str) else json.dumps(value, ensure_ascii=False)


def confirmation_text(answer: Mapping[str, Any]) -> str:
    """The decision's confirmation, in words: its state, who stands behind it, and what
    else holds (a process's check, a request for evidence, a standing mark)."""
    c = answer.get("confirmation") or {}
    names = [_person(b) for b in c.get("by") or ()]
    state = str(c.get("state") or "unconfirmed")
    if state == "corrected" and names:
        parts = [f"corrected by {_joined(names)}"]
    elif state == "confirmed" and names:
        parts = [f"confirmed by {_joined(names)}"]
    else:
        parts = ["unconfirmed"]
        if c.get("stale_review"):
            parts.append("confirmed at an earlier text")
    if c.get("process_checked"):
        parts.append("checked by a process")
    if c.get("needs_evidence"):
        parts.append("a steward asked for evidence")
    if mark := c.get("marked_wrong"):
        parts.append(f"marked wrong by {actor_text(str(mark.get('actor') or ''))}")
    return " · ".join(parts)


def _person(by: Mapping[str, Any]) -> str:
    name = actor_text(str(by.get("actor") or ""))
    return f"{name} (participant)" if by.get("participant") else name


def _joined(names: Sequence[str]) -> str:
    return names[0] if len(names) == 1 else ", ".join(names[:-1]) + " and " + names[-1]


def _quote_lines(quote: Mapping[str, Any]) -> list[str]:
    """The quote's heading (speaker, offset as served, UTC time), its words indented, and
    its link; a recording link opens the recording at its start."""
    head = [
        p
        for p in (
            str(quote.get("speaker") or ""),
            str(quote.get("offset_text") or ""),
            _utc(quote.get("said_at")),
        )
        if p
    ]
    out = [("Quote, " + " · ".join(head) if head else "Quote") + ":"]
    out.extend(f"  {t}" for t in str(quote.get("text") or "").splitlines() or [""])
    if link := quote.get("link"):
        start = " (opens at the start)" if quote.get("link_kind") == "recording" else ""
        out.append(f"Open: {link}{start}")
    return out


def _flag_line(flag: Mapping[str, Any], quote: Mapping[str, Any] | None) -> str:
    """A check flag: the word to check and, when its time is the outcome quote's, where
    in the recording, as the quote's offset is served."""
    category = str(flag.get("category") or "")
    text = f"Check {FLAG_WORDS.get(category, 'the word')} {flag.get('text') or ''}"
    if category == "term_near" and flag.get("suggestion"):
        text += f" (close to {flag['suggestion']})"
    at = flag.get("offset_ms")
    if quote and at is not None and at == quote.get("offset_start_ms") and quote.get("offset_text"):
        text += f" at {quote['offset_text']}"
    elif said := _utc(flag.get("said_at")):
        text += f", said {said}"
    return text


def history_lines(reviews: Sequence[Mapping[str, Any]]) -> list[str]:
    """One line per review record, oldest first, with a correction's text before and after
    it, and a reason or note when the server served them."""
    actions = {str(r.get("review_id") or ""): str(r.get("action") or "") for r in reviews}
    out: list[str] = []
    for r in reviews:
        action = str(r.get("action") or "")
        word = ACTION_WORDS.get(action, action)
        if action == "withdraw" and actions.get(str(r.get("withdraws") or "")) == "reject":
            word = REOPENED
        who = actor_text(str(r.get("actor") or ""))
        if r.get("participant"):
            who += " (participant)"
        if AS_ADMIN in (r.get("fields") or ()):
            who += " (namespace admin)"
        head = f"{_utc(r.get('at'))}  {word:<14}  {who}"
        if action == "correct" and r.get("fields"):
            head += f"  changed: {', '.join(r['fields'])}"
        if r.get("reason"):
            head += f"  reason: {r['reason']}"
        out.append(head)
        if action == "correct":
            out.append(f"    before: {_text(r.get('before'))}")
            out.append(f"    after:  {_text(r.get('after'))}")
        if r.get("note"):
            out.append(f"    note: {r['note']}")
    return out


def _text(value: object) -> str:
    return NO_TEXT if value is None else str(value)


def _utc(raw: object) -> str:
    """An ISO-8601 time or a datetime as `YYYY-MM-DD HH:MM UTC`; '' for none."""
    at = raw
    if isinstance(raw, str) and raw:
        try:
            at = datetime.fromisoformat(raw.replace("Z", "+00:00"))
        except ValueError:
            return raw
    if not isinstance(at, datetime):
        return ""
    at = at if at.tzinfo else at.replace(tzinfo=UTC)
    return at.astimezone(UTC).strftime("%Y-%m-%d %H:%M UTC")
