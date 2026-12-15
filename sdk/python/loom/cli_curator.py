"""`loom curator status`: what in a namespace needs a person, from `curator.status`.

  loom curator status --namespace support
  loom curator status --namespace support --section flagged --section stale --limit 50
  loom curator status --namespace support --json

Prints whether the curator's scheduled pass runs in the namespace, what it still needs
there with who can change each, and how its newest pass ended, then one line per section
and one per finding: why the fact is listed, its key and the operation that fixes it.
A fact with an open report that it is incorrect or outdated is listed first, with the
id of its newest report; after the flagged facts come one line per reported document,
the namespace's open reports counted by kind with the age of the oldest, and how many
reported items are not listed. The primer line gives the tokens the guide and the
pinned facts spend of their startup budgets. A pin candidate's line says the days of
the last 7 it was served on, then the readers it was served to and their sessions, as
counts: "served on 5 of 7 days to 4 readers in 9 sessions"; it says the days alone when
the readers were not counted, and the pin line then says that facts read by many
readers are not listed. For a namespace
in `assist` mode it also prints what the model work of the
newest pass did, how many of its questions (the questions people keep asking and the
open missing-knowledge reports) it drafted an answer to,
how many a shared document could answer and why not the others, in a namespace with a
mirrored document source which searches count there and how many questions wait for
searches recorded before that rule to expire, what the curator spent
of its share of the namespace's daily cost cap, and one line per opinion: whether the
model read the pending proposal as fitting the namespace's guide, why, and the
proposal's key, then how many proposals need a new opinion with one line each: whether
the text or the guide changed since the model read them, and the key; one line for the
namespace's newest request for opinions, in any mode: its id, its state, how many of
the proposals it names were answered and what its calls cost; and one line per
drafted answer that waits for review: its id, its key, whether
its question is still kept, or the id of the missing-knowledge report it answers, and
whether its quotes stand in the document it cites; `loom learnings show ID` prints a
draft's text, its hash and the command that accepts it. Under the proposals line it
prints the proposals accepted and rejected in the last 7 and 30 days and how many decisions
people made against the model's opinion; with the drafts, those accepted, rejected and
rewritten in the last 30 days. The
last lines count the items under stewardship that wait, by state,
and say which task inbox receives the weekly reminder, or that reminders are off or not
posted. The newest reminder is a task: its line holds its week, its status, when it
was posted and its task id. Under it are the command that reads it,
`loom tasks show`, and, while it waits, the one that closes it,
`loom tasks dismiss`. No fact's value, no
question and no passage of a document is printed. `--json` prints the
operation's answer, which holds each write's arguments and, for a drafted answer, its
question and the passage it quotes. The caller is a namespace admin.

`--section` computes and prints only the sections named: `proposals`, `flagged`,
`stale`, `primer`, `pin`, `unpin`, `opinions`, `budget`, `stewardship` or `drafts`.
Without it every section is computed. The lines on whether the curator runs, what it
still needs and its newest pass are printed with every choice; the budget line needs
the `budget` section.

`--limit` is the most findings, reported documents and opinions a section lists,
1 to 50, and 20 when it is not given. It does not cut the drafts. A list as long as
the limit says that it shows the first of them and that there may be more; the
opinions say how many there are when the answer also holds the `proposals` section.

What the server did not apply or could not read is printed on standard error, after the
report.

`loom curator opinions`: ask the deployment's model about chosen pending proposals.

  loom curator opinions --namespace support deploy-window refund-window
  loom curator opinions --namespace support deploy-window refund-window --apply

`loom curator mode`: whether the curator's scheduled pass reads a namespace.

  loom curator mode --namespace support findings
  loom curator mode --namespace support findings --apply

`loom curator reminders`: the task inbox that receives a namespace's weekly reminder.

  loom curator reminders --namespace support --inbox support-reviews
  loom curator reminders --namespace support --off --apply
"""

from __future__ import annotations

import argparse
import contextlib
import json
import math
import sys
from collections.abc import AsyncIterator, Mapping, Sequence
from datetime import UTC, datetime, timedelta
from typing import Any

from loom import cli_output
from loom.cli_apply import APPLY_HINT, add_apply_flags
from loom.cli_declaration import agent_options
from loom.cli_output import _entries, notes, print_notes
from loom.errors import LoomError

# The sections `curator.status` computes, in the server's order: the names `--section`
# takes.
STATUS_SECTIONS = (
    "proposals",
    "flagged",
    "stale",
    "primer",
    "pin",
    "unpin",
    "opinions",
    "budget",
    "stewardship",
    "drafts",
)
# The entries a section lists when the call names no limit, and the most a call lists:
# the operation's bounds.
LIMIT_DEFAULT = 20
LIMIT_MAX = 50
# The time the curator's spend is counted over: the window of the daily cost cap.
BUDGET_WINDOW = "over the current hour and the 24 before it"
# The producer `loom learnings` reads the curator's drafted answers under.
DRAFT_SOURCE_KIND = "curator_draft"

# The sections in the order they are printed; `proposals` and `primer` are counts,
# `opinions` lists the model's answers, `drafts` the drafted answers that wait for
# review, `stewardship` counts the items that wait and names the reminder's inbox, the
# others list findings.
_SECTIONS = (
    "proposals",
    "opinions",
    "drafts",
    "flagged",
    "stale",
    "primer",
    "pin",
    "unpin",
    "stewardship",
)
# The days a pin candidate's days and readers are counted over: the server's window.
PIN_WINDOW_DAYS = 7
# The days the decided proposals and drafts are counted over, and the decisions against
# the model's opinion: the server's window.
DECISION_WINDOW_DAYS = 30
# The stewardship states that wait for a person, in the order the server lists them; a
# state this build does not know is printed after them.
_WAITING_STATES = (
    "missing",
    "never_reviewed",
    "out_of_date",
    "correction_requested",
    "needs_evidence",
    "overdue",
    "due",
)
# The modes `namespace.register` takes in `curator_mode`.
MODES = ("off", "findings", "assist")
# The most proposals one request for opinions names; the server refuses more.
OPINIONS_MAX = 20
_OPINIONS_OVER = f"at most {OPINIONS_MAX} proposals a request"
# The most rows one `memory.proposals` listing answers.
_LISTING_MAX = 500

_OPINIONS_DOC = """Ask the deployment's model whether chosen pending proposals fit the guide.

  loom curator opinions --namespace support deploy-window refund-window
  loom curator opinions --namespace support deploy-window refund-window --apply
  loom curator opinions --namespace support deploy-window --id <memory_id> --apply

A proposal is named by its key, as `loom proposals list` prints it. A key several
pending proposals hold needs `--id` with the id of one of them; the command lists
their ids. `--id` alone names a proposal without its key. A request names at most 20
proposals.

Prints the plan: the proposals the model would be asked about, the ones passed over
with why, the estimated cost of the calls and how long the request waits for the
curator's worker. Nothing is sent to a model without `--apply`.

With `--apply` the request is filed. The curator then sends the namespace's guide and
the text of each named proposal, cut to 2,000 characters, to the deployment's model
provider. A sent request cannot be withdrawn. `loom curator status` shows the
request's state and the opinions. An opinion is for the reviewer: it accepts and
rejects nothing.

What the server did not apply or could not read is printed on standard error, after the
text; with `--json`, which prints the operation's answer, it is in `ignored_args` and
`degraded`. The caller is a namespace admin.
"""

_MODE_DOC = """Set whether the curator's scheduled pass reads a namespace.

  loom curator mode --namespace support findings
  loom curator mode --namespace support findings --apply

`findings` lets the pass report what `loom curator status` reports; it calls no model.
`assist` does the same, then asks a model whether each pending proposal fits the
namespace's guide, and to draft an answer to a question people keep asking, or to an
open missing-knowledge report, from a shared document that answers it. In this mode
the curator sends content of this namespace to the deployment's model provider:

  - the namespace's guide;
  - the text of each pending proposal of its shared scope that is not marked `high`,
    cut to 2,000 characters;
  - the questions people keep asking that no search answered;
  - the text of open missing-knowledge reports, cut to 600 characters;
  - the passages of its shared documents that answer them;
  - each reported fact of its shared scope that is not marked `high`, with the words
    of the report about it and the passages of its shared documents on the subject.

The model's answer is an opinion for the reviewer: it accepts and rejects nothing. An
answer it drafts waits in the review queue until a namespace admin accepts it, and a
correction it prepares for a reported fact changes nothing until a person accepts it.
`off` stops the pass. The mode records the namespace's choice: a pass also needs the
deployment's own switch. A person's own namespace takes only `off`.

Reads the namespace with `namespace.get` and prints the row it would send. With
`--apply` it sends that row with `namespace.register`: the stored owner and tags and
the new mode, so every other setting keeps its stored value. The caller is a namespace
admin.

What the server did not apply or could not read of that write is printed on standard
error, after the row. With `--apply` the command exits 1 when the server did not apply
the mode.
"""

_REMINDERS_DOC = """Name the task inbox that receives a namespace's weekly reminder, or turn it off.

  loom curator reminders --namespace support --inbox support-reviews
  loom curator reminders --namespace support --inbox support-reviews --apply
  loom curator reminders --namespace support --off --apply

The inbox receives the namespace's weekly reminder: a task that says how much in the
namespace waits for a person and which accounts should act. It is a task inbox the
namespace owns, and everyone who reads that inbox reads the reminder. Naming the inbox
turns the reminder on and `--off` turns it off. The reminder does not depend on the
curator's mode or on the curator's scheduled pass being switched on. The reminder is a
task: `loom curator status` prints its id, `loom tasks show` reads it and
`loom tasks dismiss` closes it.

Reads the namespace with `namespace.get` and prints the row it would send. With
`--apply` it sends that row with `namespace.register`: the stored owner and tags and
the inbox, so every other setting keeps its stored value. The caller is a namespace
admin.

What the server did not apply or could not read of that write is printed on standard
error, after the row. With `--apply` the command exits 1 when the server did not apply
the inbox.
"""


def add_parser(sub: Any) -> None:
    p = sub.add_parser(
        "curator",
        help=(
            "report what in a namespace needs a person, ask a model about chosen "
            "proposals, set its curator mode and name its reminders inbox"
        ),
        description=__doc__,
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    actions = p.add_subparsers(dest="action", required=True)
    status = actions.add_parser(
        "status",
        help="the proposal queue, the facts that need a second look and the startup budget",
        description=__doc__,
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    status.add_argument("--namespace", required=True, help="the namespace to report on")
    status.add_argument(
        "--section",
        action="append",
        dest="sections",
        metavar="NAME",
        choices=STATUS_SECTIONS,
        help="compute and print only this section; repeat it for more (default: every section)",
    )
    status.add_argument(
        "--limit",
        type=int,
        dest="limit",
        metavar="N",
        help="list at most N findings a section, 1 to 50 (default: the operation's 20)",
    )
    status.add_argument("--json", action="store_true", help="print the operation's answer")
    _session_options(status)
    # The command as it was run (`loom curator status`, `python -m loom curator status`),
    # for the hints the report prints.
    status.set_defaults(command=status.prog)
    opinions = actions.add_parser(
        "opinions",
        help="ask the deployment's model for its opinion on chosen pending proposals",
        description=_OPINIONS_DOC,
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    opinions.add_argument("key", nargs="*", metavar="KEY", help="the key of a pending proposal")
    opinions.add_argument(
        "--id",
        action="append",
        default=[],
        metavar="MEMORY_ID",
        help="a pending proposal by its id: one of those a key holds, or one with no key named",
    )
    opinions.add_argument("--namespace", required=True, help="the namespace the proposals wait in")
    add_apply_flags(
        opinions, sends="ask the model", dry_run="print the plan and its cost, send nothing"
    )
    opinions.add_argument("--json", action="store_true", help="print the operation's answer")
    _session_options(opinions)
    # The status command as this one was run, for the line that says where the request's
    # state is shown.
    opinions.set_defaults(command=status.prog)
    mode = actions.add_parser(
        "mode",
        help="set whether the curator's scheduled pass reads the namespace",
        description=_MODE_DOC,
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    mode.add_argument("mode", choices=MODES, help="the mode to set")
    mode.add_argument("--namespace", required=True, help="the namespace to set it on")
    add_apply_flags(mode, sends="send the row with namespace.register")
    _session_options(mode)
    reminders = actions.add_parser(
        "reminders",
        help="name the task inbox that receives the namespace's weekly reminder, or turn it off",
        description=_REMINDERS_DOC,
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    reminders.add_argument("--namespace", required=True, help="the namespace to set it on")
    target = reminders.add_mutually_exclusive_group(required=True)
    target.add_argument("--inbox", type=_inbox_name, help="a task inbox the namespace owns")
    target.add_argument("--off", action="store_true", help="send no reminder")
    add_apply_flags(reminders, sends="send the row with namespace.register")
    _session_options(reminders)


def _inbox_name(value: str) -> str:
    """The name as given. A blank one is refused: the server reads it as off."""
    if not value.strip():
        raise argparse.ArgumentTypeError("name an inbox, or pass --off")
    return value


def _session_options(p: argparse.ArgumentParser) -> None:
    p.add_argument("--org", help="its org (default: the token's)")
    p.add_argument(
        "--server",
        help="server URL (default: LOOM_BASE_URL, else the one `loom login` signed in to)",
    )
    p.add_argument("--profile", help="credentials profile (default: LOOM_PROFILE or 'default')")


@contextlib.asynccontextmanager
async def _session(args: argparse.Namespace, base_url: str | None) -> AsyncIterator[Any]:
    """An agent on `--namespace` with the stored session, closed on the way out."""
    from loom.agent import Agent

    agent = Agent(
        args.org or "",
        args.namespace,
        "loom-cli",
        base_url=base_url,
        profile=args.profile,
        **agent_options(),
    )
    try:
        if not args.org:
            # The org, from the token unless given, as `loom call` reads it.
            claims = agent.transport.token_claims()
            agent.org = (claims.org if claims else None) or "dev"
        yield agent
    finally:
        await agent.close()


def _status_body(args: argparse.Namespace) -> dict[str, Any]:
    """The `curator.status` inputs the flags name: the sections given, each once in the
    order given, and the limit. A flag that was not given sends nothing, so the default
    is the operation's."""
    body: dict[str, Any] = {}
    if args.sections:
        body["sections"] = list(dict.fromkeys(args.sections))
    if args.limit is not None:
        body["limit"] = args.limit
    return body


async def status(args: argparse.Namespace, base_url: str | None) -> dict[str, Any]:
    """The `curator.status` answer for `--namespace`, with the stored session."""
    async with _session(args, base_url) as agent:
        answer: dict[str, Any] = await agent.call("curator.status", _status_body(args))
        return answer


async def _register_setting(
    args: argparse.Namespace, base_url: str | None, field: str, value: str
) -> tuple[dict[str, Any], dict[str, Any] | None]:
    """The `namespace.register` row that sets one field on `--namespace`: the stored owner
    and tags, which a register replaces, and the field; then the answer of sending it,
    None for a dry run, which sends nothing."""
    # Imported here: `cli_namespace` imports this module when it loads.
    from loom.cli_namespace import register_row, stored_row

    async with _session(args, base_url) as agent:
        stored = await stored_row(agent, args.namespace)
        row = register_row(agent.org, args.namespace, stored, {field: value})
        answer = None if args.dry_run else await agent.call("namespace.register", row)
        return row, answer


async def set_mode(
    args: argparse.Namespace, base_url: str | None
) -> tuple[dict[str, Any], dict[str, Any] | None]:
    """The row that sets the curator's mode on `--namespace`, and the write's answer."""
    return await _register_setting(args, base_url, "curator_mode", args.mode)


async def set_reminders(
    args: argparse.Namespace, base_url: str | None
) -> tuple[dict[str, Any], dict[str, Any] | None]:
    """The row that names the reminder inbox of `--namespace`, or clears it, and the
    write's answer."""
    return await _register_setting(args, base_url, "reminder_inbox", "" if args.off else args.inbox)


def _line(text: object) -> str:
    """`text` on one terminal line: a key is its writer's text, so a line break or a
    control character in it is shown escaped."""
    return "".join(c if c.isprintable() else repr(c)[1:-1] for c in str(text))


async def _named(agent: Any, keys: Sequence[str], ids: Sequence[str]) -> list[str]:
    """The ids of the proposals the command names, each once: for each key the pending
    proposal that holds it, from one listing of the keys, then the ids given. Of the
    several proposals a key holds, the ones an id names. Raises ValueError for a key no
    pending proposal holds and for one several hold and no id chooses from."""
    named: list[str] = []
    if keys:
        listed = await agent.call(
            "memory.proposals", {"memory_keys": list(keys), "limit": _LISTING_MAX}
        )
        if listed.get("next_cursor"):
            raise ValueError(
                "more proposals wait under these keys than one listing reads; "
                "name each proposal with --id"
            )
        held: dict[str, list[str]] = {key: [] for key in keys}
        for row in listed.get("proposals") or []:
            if row.get("memory_key") in held:
                held[row["memory_key"]].append(str(row.get("memory_id")))
        for key, rows in held.items():
            if not rows:
                raise ValueError(f"no pending proposal holds {_line(key)}")
            chosen = rows if len(rows) == 1 else [i for i in rows if i in ids]
            if not chosen:
                raise ValueError(
                    f"{_line(key)} is held by {len(rows)} pending proposals; name one with "
                    f"--id: {', '.join(map(_line, rows))}"
                )
            named += chosen
    return list(dict.fromkeys([*named, *ids]))


def _refusal(e: LoomError) -> str:
    """What a refused request says before the dispatcher prints the server's message:
    the prerequisite that does not hold with who can change it, or the request that is
    open in the namespace. '' for any other refusal."""
    detail = e.detail
    if e.status != 409:
        return ""
    if detail.get("gate") == "mode":
        # The gate's title says the mode is on, which it is in `findings`; the server's
        # message names the mode and the one opinions are asked for in.
        return ""
    if detail.get("gate") and detail.get("title"):
        who = str(detail.get("changed_by") or "")
        return (
            f"not met: {_line(detail['title'])}; {_line(_CHANGED_BY.get(who, who))} can change it"
        )
    if detail.get("request_id"):
        return f"a request is already {_line(detail.get('state'))}: {_line(detail['request_id'])}"
    return ""


async def request_opinions(args: argparse.Namespace, base_url: str | None) -> dict[str, Any]:
    """The `curator.opinions_request` answer for the proposals the command names: the
    plan, or with `--apply` the request that was filed. More proposals than a request
    takes stop the command before the operation is called."""
    keys, ids = list(dict.fromkeys(args.key)), list(dict.fromkeys(args.id))
    if not keys and not ids:
        raise ValueError("name a proposal by its KEY or with --id")
    # Each key and each id names at least one proposal.
    if max(len(keys), len(ids)) > OPINIONS_MAX:
        raise ValueError(_OPINIONS_OVER)
    async with _session(args, base_url) as agent:
        named = await _named(agent, keys, ids)
        if len(named) > OPINIONS_MAX:
            raise ValueError(_OPINIONS_OVER)
        try:
            answer: dict[str, Any] = await agent.call(
                "curator.opinions_request", {"memory_ids": named, "dry_run": args.dry_run}
            )
        except LoomError as e:
            if said := _refusal(e):
                print(said, file=sys.stderr)
            raise
        return answer


def _plural(count: int, noun: str) -> str:
    """`count` of `noun`, in words: "1 call", "3 calls"."""
    return f"{count} {noun}" if count == 1 else f"{count} {noun}s"


def render_request(
    answer: Mapping[str, Any],
    command: str,
    namespace: str,
    *,
    sent: bool,
    session: Sequence[str],
) -> str:
    """The plan of a request for opinions as lines: the proposals asked about with
    their ids, the ones passed over with why, the estimated cost and the wait; then the
    dry-run line, or for a request that was `sent` its id and the `command` that shows
    its state, which ends with `session`, the session options the run was given. An
    answer that asks about nothing says so and lists what it passed over."""
    asked = [a for a in answer.get("asked") or [] if isinstance(a, Mapping)]
    passed = [
        f"  {_line(p.get('memory_key') or p.get('memory_id'))}: "
        f"{_line(p.get('title') or p.get('code'))}"
        for p in answer.get("passed_over") or []
        if isinstance(p, Mapping)
    ]
    if not asked:
        return "\n".join(["nothing to ask: every proposal named was passed over", *passed])
    keys = [_line(a.get("memory_key")) for a in asked]
    width = max(map(len, keys))
    verb = "asks" if sent else "would ask"
    out = [f"{verb} the model about {_plural(len(asked), 'proposal')}:"]
    out += [
        f"  {key.ljust(width)}  {_line(a.get('memory_id'))}"
        for key, a in zip(keys, asked, strict=True)
    ]
    out += [f"passed over {len(passed)}:", *passed] if passed else []
    estimate = answer.get("estimate")
    priced = estimate if isinstance(estimate, Mapping) else {}
    usd = priced.get("usd")
    cost = (
        f"${usd:.4f}" if isinstance(usd, int | float) else "unknown (the model has no listed price)"
    )
    minutes = math.ceil(_count(answer.get("starts_within_s")) / 60)
    out += [
        f"estimated cost: {cost} for {_plural(_count(priced.get('calls')), 'call')}",
        f"starts at the curator's next check, within {_plural(minutes, 'minute')}; "
        "a sent request cannot be withdrawn",
    ]
    if not sent:
        return "\n".join([*out, APPLY_HINT])
    out += [
        f"sent: request {_line(answer.get('request_id'))} is queued",
        f"`{command} --namespace {namespace}{cli_output.session_tail(session)}` "
        "shows its state and the opinions",
    ]
    return "\n".join(out)


# What the state line says after each `state` of the answer. `{due}` is the answer's
# `next_due_at`; a state this build has no words for is printed as its code alone.
_STATES = {
    "off": "no scheduled pass reads this namespace, and the findings are computed on every call",
    "deployment_off": "an operator has not turned the curator on for this deployment",
    "waiting": "the first pass is due {due}",
    "overdue": "a pass was due {due} (the worker is behind or stopped)",
    "failed": "the last pass failed, and the next is due {due}",
    "ok": "the next pass is due {due}",
}


# What a prerequisite is needed for and who can change it, by the answer's codes; a code
# this build has no words for is printed as it is.
_NEEDED_FOR = {
    "pass": "a pass",
    "opinions": "model opinions",
    "drafts": "a draftable question",
    "repeated_questions": "a draft from a repeated question",
}
_CHANGED_BY = {
    "operator": "an operator",
    "org_admin": "an org admin",
    "namespace_admin": "a namespace admin",
}


def _unmet(answer: Mapping[str, Any]) -> list[str]:
    """One line for each thing the namespace's mode needs that is not met, with who can
    change it: what a pass needs in a mode that is on, what the model's opinions and a
    draftable question need as well while the mode is `assist`. No line for a namespace
    whose mode is `off`,
    which asks for no pass, none when each is met, and none from a server that lists
    none."""
    setup, mode = answer.get("setup"), answer.get("mode")
    out: list[str] = []
    if not mode or mode == "off":
        return out
    for entry in setup if isinstance(setup, list) else ():
        if not isinstance(entry, Mapping) or entry.get("met") is not False:
            continue
        needed_for = str(entry.get("needed_for") or "")
        if needed_for != "pass" and mode != "assist":
            continue
        who = str(entry.get("changed_by") or "")
        out.append(
            f"not met: {_line(entry.get('title') or entry.get('code'))} "
            f"(needed for {_line(_NEEDED_FOR.get(needed_for, needed_for))}; "
            f"{_line(_CHANGED_BY.get(who, who))} can change it)"
        )
    return out


def _budget(answer: Mapping[str, Any]) -> list[str]:
    """The budget line of a namespace in `assist` mode: what the curator spent over the
    cap's window, the current hour and the 24 before it, of its share of the
    namespace's daily cost cap, and what the namespace spent of the cap. No line in
    another mode, which spends nothing on a model."""
    budget = answer.get("budget")
    if answer.get("mode") != "assist" or not isinstance(budget, Mapping):
        return []
    if budget.get("unavailable"):
        return [f"budget: not computed ({_line(budget['unavailable'])})"]
    cap = float(budget.get("cap_usd") or 0.0)
    spent = float(budget.get("spent_24h_usd") or 0.0)
    own = float(budget.get("curator_spent_24h_usd") or 0.0)
    if cap <= 0:
        return [
            f"budget: the curator spent ${own:.4f} of the namespace's ${spent:.4f} "
            f"{BUDGET_WINDOW}; the namespace has no daily cost cap"
        ]
    share = float(budget.get("curator_cap_usd") or 0.0)
    return [
        f"budget: the curator spent ${own:.4f} of its ${share:.4f} share {BUDGET_WINDOW}; "
        f"the namespace ${spent:.4f} of its ${cap:.4f} daily cost cap"
    ]


def _state(answer: Mapping[str, Any]) -> list[str]:
    """The state line and what the curator still needs, then the newest pass's line when
    the namespace has one, then the budget's. A server on a build without the state
    sends none, and no line is printed."""
    state = answer.get("state")
    if not state:
        return []
    mode = "" if state == "off" else f", mode {_line(answer.get('mode') or 'unknown')}"
    words = _STATES.get(str(state), "").format(due=_line(answer.get("next_due_at")))
    out = [f"curator: {_line(state)}{mode}" + (f"; {words}" if words else "")]
    out += _unmet(answer)
    last = answer.get("last_pass")
    if isinstance(last, Mapping):
        outcome = f" ({_line(last['outcome'])})" if last.get("outcome") else ""
        took = f", {_line(last['duration_ms'])} ms" if last.get("duration_ms") else ""
        counts = last.get("counts")
        counted = (
            "; counted " + ", ".join(f"{_line(k)} {_line(v)}" for k, v in counts.items())
            if isinstance(counts, Mapping) and counts
            else ""
        )
        out.append(
            f"last pass: {_line(last.get('run_id'))}, started {_line(last.get('started_at'))}, "
            f"{_line(last.get('status'))}{outcome}{took}{counted}"
        )
        out += _model(last) + _questions(last) + _corrections(last)
    return out + _mirrored(answer) + _budget(answer)


# What the model line says after each `model` code of the newest pass; a code this build
# has no words for is printed alone.
_MODEL = {
    "ok": "the model answered",
    "not_called": "no call was made",
    "no_provider": "the deployment has no model provider",
    "off": "the org's model calls are switched off, or the switch could not be read",
    "over_cap": "the curator's share of the namespace's daily cost cap is spent",
    "unavailable": "three calls in a row failed",
}


def _model(last: Mapping[str, Any]) -> list[str]:
    """The model line of a pass that ran in `assist` mode: how its model work ended,
    the calls it made and what they cost. No line for a pass in another mode, which
    calls no model."""
    code = last.get("model")
    if last.get("mode") != "assist" or not code:
        return []
    words = _MODEL.get(str(code), "")
    calls = int(last.get("llm_calls") or 0)
    spend = float(last.get("spend_usd") or 0.0)
    return [
        f"model: {_line(code)}" + (f"; {words}" if words else "") + f"; {calls} calls, ${spend:.4f}"
    ]


def _questions(last: Mapping[str, Any]) -> list[str]:
    """The questions line of a pass that decided the namespace's repeated questions:
    how many it gave each code, with the title the server sends for the code. No line
    for a pass that decided none, and none from a server that sends no such counts."""
    counted = last.get("questions")
    entries = [e for e in counted if isinstance(e, Mapping)] if isinstance(counted, list) else []
    if not entries:
        return []
    return [
        "questions: "
        + ", ".join(
            f"{int(e.get('count') or 0)} {_line(e.get('code'))}"
            + (f" ({_line(e['title'])})" if e.get("title") else "")
            for e in entries
        )
    ]


def _corrections(last: Mapping[str, Any]) -> list[str]:
    """The corrections line of a pass that took up the namespace's reported facts: how
    many it ended each way, in the server's words for the code and in the order sent.
    No line for a pass that took up none, and none from a server that sends no such
    counts."""
    counted = last.get("corrections")
    entries = [e for e in counted if isinstance(e, Mapping)] if isinstance(counted, list) else []
    if not entries:
        return []
    return [
        "corrections: "
        + ", ".join(
            f"{int(e.get('count') or 0)} {_line(e.get('title') or e.get('code'))}" for e in entries
        )
    ]


def _mirrored(answer: Mapping[str, Any]) -> list[str]:
    """For a namespace in `assist` mode with a mirrored source: the server's note on
    which searches count there, then how many questions of the newest pass wait for
    searches recorded before the rule to expire. No line in another mode, without a
    mirrored source, or from a server that sends no note; no waiting line at 0."""
    note = answer.get("mirrored_source_note")
    if answer.get("mode") != "assist" or not answer.get("mirrored_source") or not note:
        return []
    last = answer.get("last_pass")
    counted = last.get("questions") if isinstance(last, Mapping) else None
    waiting = sum(
        int(e.get("count") or 0)
        for e in (counted if isinstance(counted, list) else ())
        if isinstance(e, Mapping) and e.get("code") == "older_misses"
    )
    out = [_line(note)]
    if waiting > 0:
        said = _plural(waiting, "question")
        out.append(f"Waiting for {said} recorded before this rule to expire.")
    return out


def _titled(code: object) -> str:
    """A code the answer sends with its title: the title, else the code."""
    if isinstance(code, Mapping):
        return _line(code.get("title") or code.get("code") or "")
    return _line(code or "")


def _opinion(item: Mapping[str, Any]) -> str:
    """One opinion: the verdict, the reason and the proposal's key."""
    return (
        f"  {_titled(item.get('verdict'))} ({_titled(item.get('reason'))}): "
        f"{_line(item.get('memory_key'))}"
    )


# What an item marked `earlier_guide` reads as. A server one release behind serves an
# opinion given under an earlier revision of the guide that way, and lists none as
# withheld.
_EARLIER_GUIDE = {"reason": "evidence_changed", "title": "Guide changed since opinion"}


def _cut(listed: int, asked: int, total: int | None = None, what: str = "") -> list[str]:
    """The line under a list the answer cut, or may have cut, at the limit `asked`: the
    entries shown of the `total` the answer holds for the list, or without one that
    there may be more than the `listed`, then how to list more. No line for a list
    that holds its total, or without a total for one shorter than the limit."""
    if total is None:
        if listed < asked:
            return []
        head = f"showing the first {listed}{what}, and there may be more"
    elif total <= listed:
        return []
    else:
        head = f"showing the first {listed}{what} of {total}"
    if asked < LIMIT_MAX:
        return [f"  {head}; --limit N lists up to {LIMIT_MAX} a section"]
    return [f"  {head}; {LIMIT_MAX} is the most a call lists"]


def _opinions(section: Mapping[str, Any], proposals: object, asked: int) -> list[str]:
    """The model's reading of the pending proposals: one line a served verdict, then
    the proposals whose opinion is withheld, counted and one line each with why. The
    count is the one the `proposals` section carries, else the entries listed. Each
    list cut at the limit `asked` says so, with the total the `proposals` section
    carries for it. No write applies an opinion, and a namespace with none prints no
    line."""
    items = [i for i in section.get("items") or [] if isinstance(i, Mapping)]
    served = [i for i in items if not i.get("earlier_guide")]
    withheld = [w for w in section.get("withheld") or [] if isinstance(w, Mapping)]
    withheld += [
        {**_EARLIER_GUIDE, "memory_key": i.get("memory_key")}
        for i in items
        if i.get("earlier_guide")
    ]
    counts = proposals if isinstance(proposals, Mapping) else {}
    with_opinion, counted = counts.get("with_opinion"), counts.get("opinion_withheld")
    # A server that marks an item `earlier_guide` counts it in `with_opinion`, and it is
    # listed as withheld here: that answer's totals are of neither list.
    totals = len(served) == len(items)
    out: list[str] = []
    if served:
        total = with_opinion if totals and type(with_opinion) is int else None
        out = [f"opinions: {len(served)}", *_cut(len(served), asked, total)]
        out += map(_opinion, served)
    count = counted if type(counted) is int else len(withheld)
    if not count and not withheld:
        return out
    out.append(f"needs a new opinion: {count}")
    out += _cut(len(withheld), asked, counted if totals and type(counted) is int else None)
    out += [
        f"  {_line(w.get('title') or w.get('reason') or '')}: {_line(w.get('memory_key'))}"
        for w in withheld
    ]
    return out


def _request(section: Mapping[str, Any]) -> list[str]:
    """The line of the namespace's newest request for opinions: its id and state, how
    many of the proposals it names were answered, and what its calls cost, which a
    `queued` request has none of. The model's words follow for a request that stopped
    before its last proposal. No line for a namespace with no request, and none from a
    server that sends none."""
    request = section.get("request")
    if not isinstance(request, Mapping):
        return []
    state = request.get("state")
    asked, answered = _count(request.get("asked")), _count(request.get("answered"))
    said = f"request {_line(request.get('request_id'))}: {_line(state)}, "
    said += f"{answered} of {asked} answered"
    if state != "queued":
        usd = request.get("usd")
        said += f", ${usd:.4f}" if isinstance(usd, int | float) else ", cost unknown"
    if answered < asked and request.get("model_title"):
        said += f" ({_line(request['model_title'])})"
    return [said]


def _drafts_decided(section: Mapping[str, Any], *, zeros: bool = True) -> list[str]:
    """The line of the drafts decided in the last 30 days: accepted, rejected and
    rewritten by their reviewer. No line from a server that sends no such counts, and
    without `zeros` none when no draft was decided."""
    if "accepted_30d" not in section:
        return []
    accepted, rejected, rewritten = (
        _count(section.get(name)) for name in ("accepted_30d", "rejected_30d", "rewritten_30d")
    )
    if not (zeros or accepted or rejected or rewritten):
        return []
    return [
        f"  decided: {accepted} accepted, {rejected} rejected, {rewritten} rewritten "
        f"in the last {DECISION_WINDOW_DAYS} days"
    ]


def _drafts(
    section: Mapping[str, Any], program: str, namespace: str, session: Sequence[str]
) -> list[str]:
    """The drafted answers that wait for review, against the most that may, then the
    drafts decided in the last 30 days, then one line a
    draft with its id, its key, whether its question is still kept, or the report it
    answers, and the verdict of the quote check, with the reason of one that is not
    `found`; then the `program`'s commands that read one draft by its id and list them
    all, when a line holds an id. A
    namespace with none that waits and none decided prints no line. The question and
    the passage are left to `--json`, the text and its hash to the command named."""
    items = [i for i in section.get("items") or [] if isinstance(i, Mapping)]
    waiting = _count(section.get("open"))
    if not waiting and not items and not _drafts_decided(section, zeros=False):
        return []
    out = [
        f"drafts: {waiting} of {_count(section.get('cap'))} waiting for review",
        *_drafts_decided(section),
    ]
    pointed = False
    for item in items:
        evidence = item.get("evidence")
        checked = evidence if isinstance(evidence, Mapping) else {}
        reason = f" ({_line(checked['reason'])})" if checked.get("reason") else ""
        asked = (
            f"report {_line(item['report_id'])}"
            if item.get("report_id")
            else f"question {_line(item.get('question_state') or 'unknown')}"
        )
        candidate = item.get("candidate_id")
        pointed = pointed or bool(candidate)
        out.append(
            f"  {f'{_line(candidate)}  ' if candidate else ''}"
            f"{_line(item.get('memory_key'))}: {asked}, evidence "
            f"{_line(checked.get('verdict') or 'unchecked')}{reason}"
        )
    if pointed:
        scope = f"--namespace {namespace} --source-kind {DRAFT_SOURCE_KIND}"
        scope += cli_output.session_tail(session)
        out += [
            f"  read one with `{program} learnings show ID {scope}`",
            f"  list them with `{program} learnings list {scope}`",
        ]
    return out


def _decided(section: Mapping[str, Any], now: datetime) -> list[str]:
    """The line under the proposals line: the proposals accepted and rejected in the
    last 7 and the last 30 days, then the decisions people made against the model's
    opinion, with the time they are counted from when the stored opinions reach back
    less than 30 days before `now`, or why they were not counted. A namespace with no
    stored opinion gets no clause on them, and a server that sends no such counts no
    line."""
    if "accepted_30d" not in section:
        return []
    said = (
        f"  decided: {_count(section.get('accepted_7d'))} accepted, "
        f"{_count(section.get('rejected_7d'))} rejected in the last 7 days; "
        f"{_count(section.get('accepted_30d'))} accepted, "
        f"{_count(section.get('rejected_30d'))} rejected in the last {DECISION_WINDOW_DAYS} days"
    )
    code, since = section.get("overridden_unavailable"), section.get("overridden_since")
    against = _count(section.get("overridden_30d"))
    if code:
        said += f"; decisions against the model's opinion not computed ({_line(code)})"
    elif since or against > 0:
        said += f"; {against} against the model's opinion"
        counted_from = _time(since)
        if counted_from and counted_from > now - timedelta(days=DECISION_WINDOW_DAYS):
            said += f" since {_line(since)}"
    return [said]


def _proposals(section: Mapping[str, Any], now: datetime) -> list[str]:
    out = [
        f"proposals: {section.get('pending', 0)} pending, oldest "
        f"{section.get('oldest_days', 0)} days; {section.get('filed_7d', 0)} filed and "
        f"{section.get('decided_7d', 0)} decided in the last 7 days"
    ]
    out += _decided(section, now)
    if section.get("over_scan_cap"):
        out.append("  more are pending than memory.proposals lists at once")
    return out


def _served(item: Mapping[str, Any]) -> str:
    """What a pin candidate was served on and to: its days of the window, then its
    readers and their sessions. Days alone when the answer counts no readers for it, as
    one from a server that sends none does; no sessions when no read named one."""
    said = f"served on {_count(item.get('count'))} of {PIN_WINDOW_DAYS} days"
    readers = item.get("readers")
    if type(readers) is not int:
        return said
    said += f" to {readers} {'reader' if readers == 1 else 'readers'}"
    sessions = _count(item.get("sessions"))
    if sessions:
        said += f" in {sessions} {'session' if sessions == 1 else 'sessions'}"
    return said


def _correction(item: Mapping[str, Any]) -> str:
    """The newest correction on a reported fact's report: its id, then where it stands
    in the server's codes, the plan's state first, else how the correction ended, else
    its state. '' for a fact with none, as every fact is from a server that sends none."""
    link = item.get("correction")
    if not isinstance(link, Mapping) or not link.get("correction_id"):
        return ""
    stands = link.get("plan_state") or link.get("result") or link.get("state")
    return f"  correction {_line(link['correction_id'])}" + (
        f" ({_line(stands)})" if stands else ""
    )


def _finding(item: Mapping[str, Any]) -> str:
    if item.get("code") == "served_often":
        count = f" ({_served(item)})"
    else:
        count = f" ({item['count']})" if item.get("count") else ""
    # A reported fact's `ref` is a report's id, and says so.
    report = "report " if item.get("code") == "problem_reported" else ""
    ref = f" ({report}{_line(item['ref'])})" if item.get("ref") else ""
    apply = item.get("apply") or {}
    fix = f"fix with {_line(apply['op'])}" if apply.get("op") else "no guarded write"
    return f"  {_line(item.get('title') or item.get('code'))}{count}: " + (
        f"{_line(item.get('memory_key'))}{ref}  {fix}{_correction(item)}"
    )


def _time(at: object) -> datetime | None:
    """`at`, a time in UTC as the server sends it; None for no time and for text that
    is no time."""
    if not isinstance(at, str) or not at:
        return None
    try:
        sent = datetime.fromisoformat(at.replace("Z", "+00:00"))
    except ValueError:
        return None
    return sent if sent.tzinfo is not None else sent.replace(tzinfo=UTC)


def _age_days(at: object, now: datetime) -> int | None:
    """The whole days from `at`, a time in UTC as the server sends it, to `now`; None for
    no time and for text that is no time."""
    filed = _time(at)
    return None if filed is None else max((now - filed).days, 0)


def _reports(reports: object, now: datetime, asked: int) -> list[str]:
    """The lines of the namespace's open problem reports, under the flagged facts: one
    per reported document, with the cut line when they are as many as the limit
    `asked`, then the open reports by kind with the age of the oldest in
    whole days at `now`, then how many reported items are not listed. With more reported
    items than the server lists, the counts line says so. Reports that were not read
    print the code and no number. No line for a server that sends no reports, and none
    when no report is open."""
    if not isinstance(reports, Mapping):
        return []
    code = reports.get("unavailable")
    if code and code != "too_large":
        return [f"reports: not computed ({_line(code)})"]
    documents = [d for d in reports.get("documents") or [] if isinstance(d, Mapping)]
    incorrect, outdated, missing = (
        _count(reports.get(kind)) for kind in ("incorrect", "outdated", "missing")
    )
    unlisted = _count(reports.get("not_listed"))
    if not (code or incorrect or outdated or missing or documents or unlisted):
        return []
    out = [
        f"  Reported document ({_count(d.get('count'))}): {_line(d.get('source_uri'))} "
        f"(report {_line(d.get('ref'))})"
        for d in documents
    ]
    out += _cut(len(documents), asked, what=" reported documents")
    said = f"reports: {incorrect} incorrect, {outdated} outdated, {missing} missing knowledge"
    age = _age_days(reports.get("oldest_at"), now)
    if age is not None:
        said += f"; oldest {age} days"
    out.append(said + ("; too many reported items to list" if code else ""))
    if unlisted:
        items = "1 reported item is" if unlisted == 1 else f"{unlisted} reported items are"
        out.append(f"reports: {items} not listed")
    return out


def _primer(section: Mapping[str, Any]) -> list[str]:
    """The guide's tokens, which the answer always holds, then the pinned facts' or why
    they were not computed."""
    pinned = (
        f"pinned facts not computed ({_line(section['unavailable'])})"
        if section.get("unavailable")
        else f"{section.get('pinned', 0)} pinned, {section.get('pinned_tokens', 0)} of "
        f"{section.get('pinned_budget_tokens', 0)} tokens"
    )
    over = "; over budget" if section.get("over") else ""
    return [
        f"primer: guide {section.get('guide_tokens', 0)} of "
        f"{section.get('guide_budget_tokens', 0)} tokens; {pinned}{over}"
    ]


def _count(value: object) -> int:
    """A count the answer sends; 0 for anything that is no number."""
    return int(value) if isinstance(value, int | float) else 0


def _program(command: str) -> str:
    """The program `command` was run as: `command` less its last two words, the
    family and the action."""
    return " ".join(command.split(" ")[:-2])


def _stewardship(
    section: Mapping[str, Any], program: str, namespace: str, session: Sequence[str]
) -> list[str]:
    """The stewardship lines: the items that wait by state, `current` left out, then the
    items nobody can act on; the reminder's inbox, or that reminders are off or not
    posted; and the newest reminder: its week and status, when it was posted and its
    task's id, then the `program`'s command that reads the task and, while the reminder
    waits, the one that closes it. No command for a task in an inbox the namespace does
    not own. A section that was not computed says why: with
    `too_large` the reminder lines follow, with any other code nothing does."""
    code = section.get("unavailable")
    if code:
        out = [f"stewardship: not computed ({_line(code)})"]
        if code != "too_large":
            return out
    else:
        by_state = section.get("by_state")
        counts = {str(k): _count(v) for k, v in (by_state or {}).items()}
        states = [s for s in _WAITING_STATES if s in counts]
        states += [s for s in counts if s not in _WAITING_STATES and s != "current"]
        parts = [f"{counts[s]} {_line(s.replace('_', ' '))}" for s in states if counts[s] > 0]
        nobody = _count(section.get("nobody_to_act"))
        if nobody > 0:
            parts.append(f"{nobody} with nobody to act")
        out = ["stewardship: " + (", ".join(parts) or "nothing waits")]
    inbox = section.get("reminder_inbox")
    if not inbox:
        out.append("reminders: off")
    elif section.get("inbox_ok"):
        out.append(f"reminders: inbox {_line(inbox)}")
    else:
        out.append("reminders: not posted, the inbox is not this namespace's")
    last = section.get("last_reminder")
    if isinstance(last, Mapping):
        task = last.get("task_id")
        said = f"  last reminder: {_line(last.get('week'))}, {_line(last.get('status'))}"
        said += f", posted {_line(last['created_at'])}" if last.get("created_at") else ""
        out.append(said + (f", task {_line(task)}" if task else ""))
        if task and section.get("inbox_ok"):
            # The id is the answer's text: one quoted, escaped word of each command, on
            # the program as run.
            tasks = [*program.split(), "tasks"]
            named = [str(task), *cli_output.option("--namespace", namespace)]
            read = cli_output.printed_command([*tasks, "show", *named], session)
            out.append(f"  read it with `{read}`")
            if last.get("status") == "blocked":
                # A reminder waits `blocked` on a person: no claim takes it.
                close = [*tasks, "dismiss", *named, "--reason", "TEXT"]
                out.append(f"  close it with `{cli_output.printed_command(close, session)}`")
    return out


def _findings(
    name: str, section: Mapping[str, Any], asked: int, at: datetime
) -> tuple[int, list[str]]:
    """A section that lists findings: how many it lists, and its lines. The section's
    line with what it says of itself, the cut line when the findings are as many as
    the limit `asked`, one line a finding, and under the flagged facts the open
    reports."""
    items = [i for i in section.get("items") or [] if isinstance(i, Mapping)]
    # What a listed section leaves out, in the server's words.
    partial = f" ({_titled(section['partial'])})" if section.get("partial") else ""
    out = [f"{name}: {len(items)}{partial}"]
    if section.get("citing_unavailable"):
        # The stale section lists its other facts and none for its cited document.
        code = _line(section["citing_unavailable"])
        out.append(f"  facts that cite a document: not computed ({code})")
    if name == "flagged" and section.get("corrections_unavailable"):
        # No row then names a correction, which is not a fact with none.
        out.append("  prepared corrections: not read")
    out += _cut(len(items), asked)
    out += [_finding(i) for i in items]
    out += _reports(section.get("reports"), at, asked) if name == "flagged" else []
    return len(items), out


def render(
    answer: Mapping[str, Any],
    command: str,
    namespace: str,
    *,
    now: datetime | None = None,
    sections: Sequence[str] = (),
    limit: int | None = None,
    session: Sequence[str] = (),
) -> str:
    """The report as lines: the state and the newest pass, then each section the
    answer holds with its findings. `now` is the time the oldest open report's age is
    counted to, and the one the reach of the stored opinions is compared with: this
    machine's clock in UTC unless given. `sections` and `limit` are what the call
    sent, for the last line's command; a list as long as the limit, the operation's
    default when none was sent, says that it may be cut. `session` holds the session
    options the run was given, which each command the report prints ends with."""
    out = _state(answer)
    at = now or datetime.now(UTC)
    asked = LIMIT_DEFAULT if limit is None else limit
    program = _program(command)
    listed = 0
    for name in _SECTIONS:
        section = answer.get(name)
        if not isinstance(section, Mapping):
            continue
        if name == "primer":
            out += _primer(section)
            continue
        if name == "stewardship":
            out += _stewardship(section, program, namespace, session)
            continue
        if section.get("unavailable"):
            out.append(f"{name}: not computed ({_line(section['unavailable'])})")
            # The open reports are served with a flagged section that lists nothing, and
            # the newest request with opinions that were not computed.
            out += _reports(section.get("reports"), at, asked) if name == "flagged" else []
            out += _request(section) if name == "opinions" else []
            # The decided drafts are counted apart from the drafts that wait. Counts
            # of 0 are not printed here: a failed read of them sends zeros too.
            out += _drafts_decided(section, zeros=False) if name == "drafts" else []
            continue
        if name == "proposals":
            out += _proposals(section, at)
            continue
        if name == "drafts":
            out += _drafts(section, program, namespace, session)
            continue
        if name == "opinions":
            out += _opinions(section, answer.get("proposals"), asked) + _request(section)
            continue
        count, lines = _findings(name, section, asked, at)
        out += lines
        listed += count
    if listed:
        # The command that prints the answer this report was made from.
        flags = "".join(f" --section {name}" for name in sections)
        flags += "" if limit is None else f" --limit {limit}"
        flags += f" --json{cli_output.session_tail(session)}"
        out.append(f"`{command} --namespace {namespace}{flags}` prints each write's arguments.")
    return "\n".join(out)


def run(args: argparse.Namespace, base_url: str | None) -> int:
    """Run `loom curator <action>`: prints its text, and after it, on standard error,
    what the answer says the server did not apply or could not read; a request that
    fails raises, as every command's does."""
    if args.action != "status":
        return _printed(args, base_url)
    import asyncio

    answer = asyncio.run(status(args, base_url))
    if args.json:
        # The answer holds its own notes.
        print(json.dumps(answer, indent=2, default=str))
        return 0
    sections = _status_body(args).get("sections", ())
    session = cli_output.session_words(args)
    print(
        render(
            answer,
            args.command,
            args.namespace,
            sections=sections,
            limit=args.limit,
            session=session,
        )
    )
    # After the report, and on standard error: a script reads the report alone.
    sys.stdout.flush()
    for note in notes(answer):
        print(note, file=sys.stderr)
    return 0


def _printed(args: argparse.Namespace, base_url: str | None) -> int:
    """Print what `loom curator opinions`, `loom curator reminders` and `loom curator
    mode` print, then on standard error the notes of the answer printed, or of the write
    a setter sent. Exit 1 when that write's answer names the setting among the fields the
    server did not apply: `sent:` says what was sent, not what is stored."""
    import asyncio

    if args.action == "opinions":
        plan = asyncio.run(request_opinions(args, base_url))
        if args.json:
            if args.dry_run:
                # The hint goes to stderr, so stdout holds the JSON alone.
                print(APPLY_HINT, file=sys.stderr)
            # The answer holds its own notes.
            print(json.dumps(plan, indent=2, default=str))
            return 0
        session = cli_output.session_words(args)
        print(
            render_request(
                plan, args.command, args.namespace, sent=not args.dry_run, session=session
            )
        )
        print_notes(plan)
        return 0
    if args.action == "reminders":
        field = "reminder_inbox"
        row, answer = asyncio.run(set_reminders(args, base_url))
        inbox = "are off" if args.off else f"go to inbox {_line(args.inbox)}"
        said = f"sent: reminders {inbox}"
    else:
        field = "curator_mode"
        row, answer = asyncio.run(set_mode(args, base_url))
        said = f"sent: the curator mode is {args.mode}"
    print(f"{json.dumps(row, indent=2)}\n{APPLY_HINT if args.dry_run else said}")
    print_notes(answer)
    return 1 if field in _entries(answer, "ignored_args") else 0
