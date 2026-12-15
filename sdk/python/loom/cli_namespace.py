"""`loom namespace`: the namespaces you reach, a namespace's settings, its tune drafts and
taking a namespace up.

  loom namespace list
  loom namespace show support
  loom namespace set support retention_days=30 proposal_policy.mode=auto --apply
  loom namespace tune support --out drafts.json
  loom namespace tune support --from drafts.json --only 1 --apply
  loom namespace take-up support

`list` prints one line for each namespace you reach: your role on it, its kind and
whether it is in your sessions. A join request that waits for an admin is printed as
`<role> requested, waiting`, not as a role you hold.

`show` prints the settings a namespace's row holds, one line a field, each value as the
token that sets it: the owner, the tags, the visibility, the retention, the review rule,
the curator's mode, the reminder inbox, the proposal rule, the user-correction switch
and the coverage sweep first, then every other field the server answers.

`set` changes settings of a registered namespace, written as `name=value` tokens. It
reads the row and sends the stored owner and tags with only the fields that differ, so
every other setting keeps its value. It is a dry run until `--apply`, which sends a
person's change (`protected_prefixes`) only once the person at the terminal agrees.

`tune` reads the drafts of changes to the namespace's guide, categories and other
settings, and writes nothing. `--out FILE` keeps them with the values they were read
with. `--from FILE` prints the drafts you choose, and with `--apply` sends their ids,
never a text, so the server applies only a draft it still proposes.

`take-up` records your visit to a namespace, which puts a namespace you hold a grant on
in your sessions.

Every action takes `--json`, which prints what the server answered, or for a dry run of
`set` and of `tune --from` the body `--apply` would send, and `--org`, `--server` and
`--profile`; `loom namespace <action> --help` describes each action.

Exit codes: 0 when the row, a dry run, a listing or the drafts were printed, a change
was applied or had nothing to change, every chosen draft is `applied` or `noop`, or the
visit was recorded; 1 when the namespace has no row, the server refused the call or
did not apply a changed field, the person at the terminal said no, or a chosen draft
is `refused`, `not_proposed`, `not_applicable` or `failed`; 2 for a usage error,
before any request, or a person's change with no terminal.
"""

from __future__ import annotations

import argparse
import asyncio
import difflib
import json
import math
import os
import shlex
import sys
from collections.abc import Callable, Mapping, Sequence
from pathlib import Path
from typing import Any

from loom import cli_output
from loom._person_only import person_only_reason, require_terminal
from loom.cli_apply import APPLY_HINT, add_apply_flags
from loom.cli_curator import _line, _plural, _session, _session_options
from loom.cli_declaration import agent_options
from loom.cli_fields import forms
from loom.cli_memory import _write_owner_only
from loom.cli_output import notes
from loom.cli_skill import _shown
from loom.cli_suites import _ask

OP = "namespace.list_mine"
GET_OP = "namespace.get"
REGISTER_OP = "namespace.register"
TUNE_OP = "namespace.tune"
TUNE_APPLY_OP = "namespace.tune_apply"
MARK_SEEN_OP = "namespace.mark_seen"
# The settings `show` prints first, in this order.
POLICY_FIELDS = (
    "owner_email",
    "tags",
    "visibility",
    "retention_days",
    "review_policy",
    "curator_mode",
    "reminder_inbox",
    "proposal_policy",
    "user_corrections",
    "coverage_sweep",
)
# The fields of `namespace.register` that `set` takes no token for: the org is `--org`,
# the namespace is the first argument, and the op merges `tag_registry` entry by entry.
NOT_SET = ("org", "namespace", "tag_registry")
# The settings `namespace.register` stores a null for, which returns them to the
# inherited value. It reads a null for any other setting as "keep the stored value".
NULL_INHERITS = ("capture_generation_io", "coverage_sweep", "conflict_threshold")
# The draft targets `namespace.tune_apply` writes.
APPLIED_TARGETS = ("namespace.guide", "namespace.category")
# The most drafts one `namespace.tune_apply` names; the server refuses more.
MAX_APPLIED = 20
_HEADER = ("NAMESPACE", "ROLE", "KIND", "IN YOUR SESSIONS")
# What the last column prints for the served `in_sessions`; anything else is a dash.
_SAYS = {True: "yes", False: "no"}
# The keys of an answer that `notes` prints on standard error.
_NOTED = ("ignored_args", "did_you_mean", "degraded")
# The statuses of a `namespace.tune_apply` result, in the order the head counts them.
_STATUSES = ("applied", "noop", "refused", "not_proposed", "not_applicable", "failed")
_DONE = ("applied", "noop")
_NOT_A_SETTING = "the namespace is the first argument and the org is --org"
_ASSIST_NOTE = (
    "curator_mode assist sends content of this namespace to the deployment's model "
    "provider; `loom curator mode --help` lists what is sent."
)
# `{listing}` is the command that lists the caller's namespaces, as a run prints it.
_TAKEN_UP_NOTE = (
    "`{listing}` shows whether it is in your sessions: a memory namespace you "
    "hold no grant on, or a namespace a token inherits, is not."
)
# What `set` prints as the stored value of a field the `namespace.get` answer lacks.
_NOT_SERVED = "(not served)"
_GUIDE_UNDO = "undo available"
_CATEGORY_UNDO = "no undo: corrected by registering it again"

_LIST_DOC = """The namespaces you reach, and whether each is in your sessions.

  loom namespace list
  loom namespace list --org acme
  loom namespace list --json

The command prints one line for each row `namespace.list_mine` answers: the namespace,
your role on it, its kind, and whether it is in your sessions (`in_sessions`). A
namespace is in your sessions once you took it up: a session's context pack then reads a
memory namespace's guide and pinned memories at session start, and the coding plugins'
file hook offers a collection's or personal namespace's documents that cover the file
being edited. A grant alone does not take a namespace up.

A join request that is not approved yet gives no access: its role cell reads
`<role> requested, waiting`. A request for a higher role on a namespace you already
reach reads `<role> (<higher role> requested, waiting)`. Where the server names the
admins who can approve, a line under the table lists them.

The last column is `yes`, `no`, or `-` where the server states nothing: nothing reads
the row's take-up (a repository, a tracker, or a collection or personal namespace whose
kind the server's knowledge search does not span), its grant is a request that is not
approved yet, the state could not be read, or the server serves no such field.

When a row reads `no`, the output ends with the command that takes the first such
namespace up. A namespace a client token inherits from the person who made it is taken
up by that person, not by the token, so such a row is named in no command.

`--json` prints the rows as the server answered them.
"""

_SHOW_DOC = """Print the settings a namespace's row holds.

  loom namespace show support
  loom namespace show support --json

The command posts `namespace.get` and prints one line a field: its name and its value.
A setting is named as `namespace.register` takes it and its value is the token that sets
it; the answer also holds fields no setting changes, such as `own`, `classification` and
`guide_revision`. A text is printed as it is; an empty text, a number, a switch, a list,
an object and `null` are printed as JSON, the form `name:=json` takes. First come the
owner, the tags, the visibility, the retention, the review rule, the curator's mode, the
reminder inbox, the proposal rule, the user-correction switch and the coverage sweep;
then, after a blank line, every other field the server answers, in its order. A field
the server does not serve prints no line.

`--json` prints the operation's answer. The caller is a viewer of the namespace.

Exit codes: 0 when the row was printed, 1 when the namespace has no row or the server
refused the call, 2 for a usage error.
"""

_SET_DOC = """Change settings of a registered namespace.

  loom namespace set support retention_days=30 visibility=public
  loom namespace set support retention_days=30 visibility=public --apply
  loom namespace set support tags=team tags=billing --apply
  loom namespace set support proposal_policy.mode=auto proposal_policy.reject_after_fails=3
  loom namespace set support coverage_sweep:=null --apply

A setting is one token: `name=text`, or `name:=json` for a list, an object or any JSON
value. A list takes one `name=text` token for each element, and `a.b=text` sets one
key of an object. The names are the fields of `namespace.register`:
`loom call namespace.register --help` lists them with their types and choices.

The command reads the namespace's row with `namespace.get` and prints each setting
given with its stored value and the new one. With `--apply` it sends one
`namespace.register`: the stored owner and tags, which a register replaces, and only
the fields that differ from the stored row, so every other setting keeps its value.
When nothing differs it sends nothing. It creates no namespace.

What the settings `loom namespace show` prints first take:

  owner_email       the owner; an account with a login keeps its stored owner
  tags              the labels; the list is replaced whole (`tags=a tags=b`)
  visibility        `private` or `public`
  retention_days    the days rows are kept; `retention_days=0` inherits the
                    deployment's retention
  review_policy     `off` or `independent`; only a signed-in person who administers
                    the namespace changes it
  curator_mode      `off`, `findings` or `assist`; `loom curator mode --help` lists
                    what `assist` sends to the deployment's model provider
  reminder_inbox    a task inbox the namespace owns; `reminder_inbox=` with nothing
                    after it turns the reminder off
  proposal_policy   `proposal_policy.mode` (`manual` or `auto`), `.min_passes`,
                    `.max_fails` and `.reject_after_fails`
  user_corrections  `user_corrections=false` counts no user correction from the
                    namespace's sessions
  coverage_sweep    `true` or `false` forces the extraction coverage sweep on or
                    off; `coverage_sweep:=null` lets the density gates decide

An object given is laid over the stored one, so `proposal_policy.reject_after_fails=3`
keeps the stored mode; `name:='{}'` clears the object. `name:=null` is taken only by
`capture_generation_io`, `coverage_sweep` and `conflict_threshold`, which it returns to
the inherited value. It is refused for every other setting, where the operation reads
a null as "keep the stored value". `tag_registry` is not set here: the operation adds or
replaces an entry and removes none, so it goes through `loom call namespace.register`.
`protected_prefixes` is a person's change: `--apply` asks the person at the terminal
before it sends one, and without a terminal sends nothing and exits 2.
The namespace is the first argument and the org is `--org`: neither is a token.

`--json` prints the row a dry run would send, and with `--apply` the operation's answer.
The caller is an admin of the namespace; a refusal is printed as the server gave it.

Exit codes: 0 when the dry run was printed, the change was applied or nothing differed;
1 when the namespace has no row, the server refused the call or did not apply a changed
field, or the person at the terminal said no; 2 for a usage error, before any request,
or a person's change with no terminal.
"""

_TUNE_DOC = """Read the drafts of changes to a namespace's settings, and apply the ones you choose.

  loom namespace tune support
  loom namespace tune support min_rows=10 max_category_proposals=10 --out drafts.json
  loom namespace tune support --from drafts.json --only 1 --only 2
  loom namespace tune support --from drafts.json --only 1 --only 2 --apply

Without `--from` the command posts `namespace.tune` and prints one line for each draft:
its index, its target, its title and whether this command applies it. It reads drafts
and writes nothing. The operation's inputs are tokens: `min_rows=10`,
`max_category_proposals=10`, `max_ontology_proposals=3`, `draft_entity_types=true`,
`window_seconds=` and `sample_limit=` (`loom call namespace.tune --help` lists them).
`--out FILE` keeps the drafts with the values they were read with, in a file only its
owner reads: it holds the guide's text and memory keys.

`--from FILE` reads such a file and never posts `namespace.tune`. It prints the chosen
drafts: a guide draft as a diff of the current and the proposed text, a category draft
as its name and its two descriptions. `--only INDEX` chooses a draft by its index in
the file and is repeated for more; with none, every draft this command applies is
chosen. With `--apply` it sends one `namespace.tune_apply` with the ids of the chosen
drafts and the values they were read with, never a text, so the server computes the
drafts again and applies only a draft it still proposes.

The command applies guide drafts and category drafts, at most 20 in one call. A guide
draft has an undo, which the result prints as the two calls to make; a category draft
has none and is corrected by registering the category again. Every other draft's line
names the operation and the role that apply it.

`--json` prints the operation's answer, and for a `--from` dry run the body `--apply`
would send. Reading takes a viewer of the namespace, applying a writer.

Exit codes: 0 when the drafts or the dry run were printed, or every chosen draft is
`applied` or `noop`; 1 when the server refused the call or a chosen draft is `refused`,
`not_proposed`, `not_applicable` or `failed`; 2 for a usage error, before any request.
"""

_TAKE_UP_DOC = """Take a namespace up: record your visit to it.

  loom namespace take-up support
  loom namespace take-up support --json

A namespace is in your sessions once you took it up: a session's context pack then
reads a memory namespace's guide and pinned memories, and the coding plugins' file hook
offers a collection's documents that cover the file being edited. The command posts
`namespace.mark_seen`, which records the caller's visit. A visit takes up a namespace
you hold a grant on, and a collection you reach through the grant of a collection above
it, of a group or of the org.

The visit does nothing for a memory namespace you hold no grant on, and nothing for a
namespace a client token inherits from the person who made it: that person takes it up.
`loom namespace list` shows whether the namespace is in your sessions.

`--json` prints the operation's answer.

Exit codes: 0 when the visit was recorded, 1 when the server refused the call, 2 for a
usage error.
"""


class _Usage(Exception):
    """A mistake in the command line that an action finds before any request; exit 2."""


def _action(actions: Any, name: str, help: str, description: str) -> argparse.ArgumentParser:
    """The parser of one action on a namespace: NS, its first argument."""
    p: argparse.ArgumentParser = actions.add_parser(
        name,
        help=help,
        description=description,
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    p.add_argument("namespace", metavar="NS", help="the namespace")
    return p


def _common(p: argparse.ArgumentParser, json_help: str = "print the operation's answer") -> None:
    p.add_argument("--json", action="store_true", help=json_help)
    _session_options(p)


def _set_parser(actions: Any) -> None:
    p = _action(actions, "set", "change settings of a registered namespace", _SET_DOC)
    add_apply_flags(p, sends=f"send the changed settings with {REGISTER_OP}")
    _common(p, "print the row a dry run would send, or the operation's answer")
    p.set_defaults(tokens_op=REGISTER_OP)


def _tune_parser(actions: Any) -> None:
    p = _action(
        actions,
        "tune",
        "read the drafts of changes to the namespace's settings, and apply chosen ones",
        _TUNE_DOC,
    )
    file = p.add_mutually_exclusive_group()
    file.add_argument("--out", metavar="FILE", help="keep the drafts read in FILE")
    file.add_argument(
        "--from",
        dest="drafts",
        metavar="FILE",
        help="print the drafts of FILE, a file --out wrote, and read none from the server",
    )
    p.add_argument(
        "--only",
        action="append",
        type=int,
        metavar="INDEX",
        help="with --from: choose this draft of the file; repeat it for more",
    )
    add_apply_flags(
        p,
        sends=f"send the chosen drafts with {TUNE_APPLY_OP}",
        dry_run="print the chosen drafts, send nothing",
    )
    _common(p)
    p.set_defaults(tokens_op=TUNE_OP)


def add_parser(sub: Any) -> None:
    p = sub.add_parser(
        "namespace",
        help=(
            "list the namespaces you reach, show and set a namespace's settings, list and "
            "apply its tune drafts, and take a namespace up"
        ),
        description=__doc__,
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    actions = p.add_subparsers(dest="action", required=True)
    listing = actions.add_parser(
        "list",
        help="one line for each namespace you reach, with whether it is in your sessions",
        description=_LIST_DOC,
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    _common(listing, "print the rows as served")
    _common(_action(actions, "show", "print the settings a namespace's row holds", _SHOW_DOC))
    _set_parser(actions)
    _tune_parser(actions)
    _common(_action(actions, "take-up", "record your visit to a namespace", _TAKE_UP_DOC))


async def stored_row(agent: Any, namespace: str) -> dict[str, Any]:
    """The `namespace.get` answer for the agent's namespace. Raises ValueError when the
    namespace has no row."""
    stored: dict[str, Any] = await agent.call(GET_OP, {})
    if stored.get("found") is not True:
        raise ValueError(f"namespace {namespace!r} is not registered")
    return stored


def register_row(
    org: str, namespace: str, stored: Mapping[str, Any], changes: Mapping[str, Any]
) -> dict[str, Any]:
    """The `namespace.register` row that changes `changes` on a stored row. A register
    replaces the tag list whole and requires the owner, so both ride with every write."""
    return {
        "org": org,
        "namespace": namespace,
        "owner_email": stored["owner_email"],
        "tags": list(stored.get("tags") or []),
        **changes,
    }


def _say(text: str, answer: object = None) -> None:
    """Print `text`, then on standard error what `answer` says the server did not apply
    or could not read: a script reads the output alone."""
    if text:
        print(text)
    sys.stdout.flush()
    for note in notes(answer):
        print(note, file=sys.stderr)


def _json(shown: object) -> str:
    return json.dumps(shown, indent=2, default=str)


async def _mine(args: argparse.Namespace, base_url: str | None) -> tuple[str, dict[str, Any]]:
    """The org asked about and what `namespace.list_mine` answers for it."""
    from loom.agent import Agent

    agent = Agent(
        args.org or "",
        "",
        "loom-cli",
        base_url=base_url,
        profile=args.profile,
        **agent_options(),
    )
    try:
        # The identity an op needs, from the token unless given, as `loom call` reads it.
        claims = agent.transport.token_claims()
        agent.org = args.org or (claims.org if claims else None) or "dev"
        agent.namespace = claims.namespaces[0] if claims and claims.namespaces else "local"
        answer: dict[str, Any] = await agent.call(OP, {})
        return agent.org, answer
    finally:
        await agent.close()


def _in_sessions(row: Mapping[str, Any]) -> str:
    """`yes` or `no` for a served true or false; a dash for null and for no field."""
    state = row.get("in_sessions")
    return _SAYS[state] if isinstance(state, bool) else "-"


def _role(row: Mapping[str, Any]) -> str:
    """The role cell. A `pending` row is a join request with no access yet, whose role
    is the one asked for; an active row may wait for a higher one."""
    role = _line(row.get("role") or "-")
    if row.get("status") == "pending":
        return f"{role} requested, waiting"
    if asked := row.get("pending_role"):
        return f"{role} ({_line(asked)} requested, waiting)"
    return role


def render(org: str, rows: list[Any], session: Sequence[str]) -> str:
    """The table, then who can approve each waiting request, then the command that takes
    up the first namespace that reads `no` and whose taking up is the caller's own act,
    then who takes up an inherited one. `session` is the `--org`, `--server` and
    `--profile` this command was given."""
    served = [r for r in rows if isinstance(r, Mapping)]
    if not served:
        return f"You reach no namespace in {_line(org)}."
    cells = [
        _HEADER,
        *(
            (_line(r.get("namespace")), _role(r), _line(r.get("kind") or "-"), _in_sessions(r))
            for r in served
        ),
    ]
    widths = [max(len(line[i]) for line in cells) for i in range(len(_HEADER))]
    lines = [
        "  ".join(cell.ljust(width) for cell, width in zip(line, widths, strict=True)).rstrip()
        for line in cells
    ]
    for r in served:
        admins = r.get("pending_admins")
        if isinstance(admins, list) and admins:
            waits = ", ".join(_line(a) for a in admins)
            lines.append(f"{_line(r.get('namespace'))}: the request waits for an admin: {waits}")
    missing = [r for r in served if r.get("in_sessions") is False]
    own = next((r for r in missing if not r.get("inherited")), None)
    if own is not None:
        # The name is the answer's text: one quoted, escaped word, as the printer writes it.
        take_up = ["loom", "namespace", "take-up", str(own.get("namespace"))]
        lines.append(f"Take one up: {cli_output.printed_command(take_up, session)}")
    if any(r.get("inherited") for r in missing):
        lines.append(
            "A namespace this token inherits is taken up by the person who made the token."
        )
    return "\n".join(lines)


def _list(args: argparse.Namespace, base_url: str | None) -> int:
    org, answer = asyncio.run(_mine(args, base_url))
    served = answer.get("rows")
    rows = served if isinstance(served, list) else []
    # `--json` prints the rows alone, so the answer's notes are printed with it too.
    session = cli_output.session_words(args)
    _say(_json(rows) if args.json else render(org, rows, session), answer)
    return 0


def _value(value: object) -> str:
    """A served value as the token that would set it: a text that is not empty as it is,
    anything else as JSON, so `""`, `null`, `true`, `0`, a list and an object are told
    apart."""
    if isinstance(value, str) and value:
        return _line(value)
    return _line(json.dumps(value, ensure_ascii=False, default=str))


def render_show(answer: Mapping[str, Any]) -> str:
    """The namespace, then one line for each field of its row that the answer holds: the
    policy fields first, then the rest in the order served."""
    policy = [name for name in POLICY_FIELDS if name in answer]
    left_out = {*POLICY_FIELDS, "found", "namespace", *_NOTED}
    rest = [name for name in answer if name not in left_out]
    width = max((len(name) for name in (*policy, *rest)), default=0)

    def rows(names: Sequence[str]) -> list[str]:
        return [f"  {_line(name).ljust(width)}  {_value(answer[name])}" for name in names]

    lines = [_line(answer.get("namespace")), *rows(policy)]
    if rest:
        lines += ["", *rows(rest)]
    return "\n".join(lines)


def _show(args: argparse.Namespace, base_url: str | None) -> int:
    async def go() -> dict[str, Any]:
        async with _session(args, base_url) as agent:
            return await stored_row(agent, args.namespace)

    answer = asyncio.run(go())
    if args.json:
        print(_json(answer))
    else:
        _say(render_show(answer), answer)
    return 0


def _refused_setting(args: argparse.Namespace, given: Mapping[str, Any]) -> None:
    """Refuse the tokens `set` cannot send as a change that is stored as printed."""
    call = ["loom", "call", REGISTER_OP]
    if not given:
        # The op's help reads no org: the server options alone.
        listing = cli_output.printed_command([*call, "--help"], cli_output.server_words(args))
        raise _Usage(f"name at least one setting, as name=value; `{listing}` lists them")
    allowed = {f.field for f in forms(REGISTER_OP)} - set(NOT_SET)
    for name, value in given.items():
        if name == "tag_registry":
            # The run's namespace: a call that names none writes to the token's first.
            call += cli_output.option("--namespace", args.namespace)
            raise _Usage(
                f"tag_registry is not set here: {REGISTER_OP} adds or replaces an entry by "
                "its memory_type and removes none, so no before and after can be printed; "
                f"send it with {cli_output.printed_command(call, cli_output.session_words(args))}"
            )
        if name not in allowed:
            raise _Usage(
                f"{_line(name)} is not a field of {REGISTER_OP} this command takes; "
                f"{_NOT_A_SETTING}"
            )
        if value is None and name not in NULL_INHERITS:
            raise _Usage(
                f"{name}:=null changes nothing: {REGISTER_OP} reads a null there as "
                f'"keep the stored value"; only {", ".join(NULL_INHERITS[:-1])} and '
                f"{NULL_INHERITS[-1]} take null, which returns them to the inherited value"
            )


def _same(before: object, after: object) -> bool:
    """Whether the row holds `after`. `conflict_threshold` and `daily_cost_cap_usd` are
    single-precision columns, so a stored 0.7 is served as 0.699999988079071."""
    if isinstance(before, float) and isinstance(after, float):
        return math.isclose(before, after, rel_tol=1e-6)
    return before == after


def _changes(
    stored: Mapping[str, Any], given: Mapping[str, Any]
) -> tuple[dict[str, tuple[str, Any]], list[str]]:
    """The fields given that differ from the stored row, each with its stored value as
    printed and its new value, in the order given; and the names of the ones the row
    already holds. An object given is laid over the stored one, one level, since the op
    replaces an object whole; an empty one is sent as given, which clears."""
    changed: dict[str, tuple[str, Any]] = {}
    held: list[str] = []
    for name, value in given.items():
        if name not in stored:
            changed[name] = (_NOT_SERVED, value)
            continue
        before = stored[name]
        after = value
        if isinstance(value, dict) and value and isinstance(before, dict):
            after = {**before, **value}
        if not _same(before, after):
            changed[name] = (_value(before), after)
        else:
            held.append(name)
    return changed, held


def _set_lines(
    namespace: str,
    changed: Mapping[str, tuple[str, Any]],
    held: Sequence[str],
    answer: Mapping[str, Any] | None,
) -> list[str]:
    """What `set` prints for the fields that differ: each with its stored and its new
    value, the fields the row already held, and for a dry run how to send them."""
    width = max(map(len, changed))
    head = "would send" if answer is None else "sent"
    lines = [
        f"{head} {REGISTER_OP} for {_line(namespace)}:",
        *(
            f"  {name.ljust(width)}  {before} -> {_value(after)}"
            for name, (before, after) in changed.items()
        ),
    ]
    if held:
        lines.append(f"already held, not sent: {', '.join(held)}")
    if answer is not None:
        if applies_by := answer.get("retention_applies_by"):
            lines.append(
                f"the new retention reaches the rows written before it by about {_line(applies_by)}"
            )
        return lines
    if changed.get("curator_mode", ("", None))[1] == "assist":
        lines.append(_ASSIST_NOTE)
    return [*lines, APPLY_HINT]


def _set(args: argparse.Namespace, base_url: str | None) -> int:
    given: dict[str, Any] = args.token_fields
    _refused_setting(args, given)

    async def go() -> tuple[dict[str, Any], dict[str, tuple[str, Any]], list[str], Any]:
        async with _session(args, base_url) as agent:
            stored = await stored_row(agent, args.namespace)
            changed, held = _changes(stored, given)
            after = {name: value for name, (_, value) in changed.items()}
            body = register_row(str(agent.org), args.namespace, stored, after)
            answer = None
            if changed and not args.dry_run:
                if reason := person_only_reason(REGISTER_OP, body):
                    # an agent's shell may hold this session
                    tokenless = agent.transport.token_claims() is None
                    require_terminal("loom namespace set", reason, tokenless=tokenless)
                # One attempt: a refusal is printed at once.
                answer = await agent.call(REGISTER_OP, body, retry={"max_attempts": 1})
            return body, changed, held, answer

    body, changed, held, answer = asyncio.run(go())
    if not changed:
        said = f"no change: {_line(args.namespace)} already holds every value given"
        print(said, file=sys.stderr if args.json else sys.stdout)
        return 0
    if not args.json:
        _say("\n".join(_set_lines(args.namespace, changed, held, answer)), answer)
    elif answer is None:
        print(_json(body))
        # The hint goes to standard error, so standard output holds the JSON alone.
        print(APPLY_HINT, file=sys.stderr)
    else:
        print(_json(answer))
    ignored = answer.get("ignored_args") if answer is not None else None
    # A changed field the answer names as ignored was not applied by the server.
    return 1 if isinstance(ignored, list) and any(name in changed for name in ignored) else 0


def _how(draft: Mapping[str, Any]) -> Mapping[str, Any]:
    """The write a draft names (`apply`)."""
    how = draft.get("apply")
    return how if isinstance(how, Mapping) else {}


def _applies(draft: Mapping[str, Any]) -> bool:
    """Whether `namespace.tune_apply` writes this draft: a guide or a category whose
    write is a Loom op with its whole arguments."""
    how = _how(draft)
    return (
        draft.get("target") in APPLIED_TARGETS
        and (how.get("via") or "op") == "op"
        and how.get("args_complete") is not False
    )


def _undo(draft: Mapping[str, Any]) -> str:
    return _GUIDE_UNDO if draft.get("target") == "namespace.guide" else _CATEGORY_UNDO


def _drafts(answer: Mapping[str, Any]) -> list[Mapping[str, Any]]:
    found = answer.get("proposals")
    return [d for d in found if isinstance(d, Mapping)] if isinstance(found, list) else []


def render_drafts(
    answer: Mapping[str, Any], namespace: str, out: str | None, session: Sequence[str]
) -> str:
    """One line for each draft `namespace.tune` answered: its place in `proposals`, from
    1, its target, its title and whether this command applies it; then the sections
    that drafted nothing, then what to run next. `session` is the `--org`, `--server`
    and `--profile` this command was given."""
    drafts = _drafts(answer)
    name = _line(namespace)
    lines = [f"No draft for {name}."]
    if drafts:
        index = len(str(len(drafts)))
        target = max(len(_line(d.get("target"))) for d in drafts)
        count = _plural(len(drafts), "draft")
        lines = [f"{count} for {name}, read {_line(answer.get('computed_at'))}:"]
        for at, d in enumerate(drafts, 1):
            how = _how(d)
            said = (
                f"applies; {_undo(d)}"
                if _applies(d)
                else f"not applied here: {_line(how.get('op'))}, {_line(how.get('required_role'))}"
            )
            lines.append(
                f"  {str(at).rjust(index)}  {_line(d.get('target')).ljust(target)}  "
                f"{_line(d.get('title'))}  [{said}]"
            )
    skipped = answer.get("skipped")
    lines += [f"skipped: {_line(s)}" for s in (skipped if isinstance(skipped, list) else [])]
    if out is not None:
        file = _line(shlex.quote(out))
        lines.append(
            f"written to {file}; read the chosen drafts with "
            f"`loom namespace tune {name}{cli_output.session_tail(session)} "
            f"--from {file} --only INDEX`, "
            "then add --apply"
        )
    elif any(_applies(d) for d in drafts):
        lines.append("add --out FILE to keep the drafts: --from FILE applies the ones you choose")
    return "\n".join(lines)


def _tune_read(args: argparse.Namespace, base_url: str | None) -> int:
    inputs: dict[str, Any] = args.token_fields
    allowed = {f.field for f in forms(TUNE_OP)} - {"org", "namespace"}
    for name in inputs:
        if name not in allowed:
            raise _Usage(
                f"{_line(name)} is not a field of {TUNE_OP} this command takes; {_NOT_A_SETTING}"
            )
    if args.out is not None:
        folder = Path(args.out).parent
        if not folder.is_dir():
            raise _Usage(f"--out: the folder of {_line(args.out)} does not exist")
        if Path(args.out).is_dir() or not os.access(folder, os.W_OK | os.X_OK):
            raise _Usage(f"--out: {_line(args.out)} cannot be written")
    answer = _ask(args, base_url, TUNE_OP, inputs)
    if args.out is not None:
        kept = {"inputs": inputs, "answer": answer}
        _write_owner_only(args.out, json.dumps(kept, indent=2, ensure_ascii=False) + "\n")
    if args.json:
        print(_json(answer))
    else:
        session = cli_output.session_words(args)
        _say(render_drafts(answer, args.namespace, args.out, session), answer)
    return 0


def _read_drafts(path: str) -> tuple[Mapping[str, Any], Mapping[str, Any]]:
    """The `inputs` and the `answer` of a file `--out` wrote."""
    try:
        with open(path, encoding="utf-8") as f:
            held = json.load(f)
    except (OSError, ValueError):
        held = None
    inputs = held.get("inputs") if isinstance(held, dict) else None
    answer = held.get("answer") if isinstance(held, dict) else None
    drafts = answer.get("proposals") if isinstance(answer, dict) else None
    if (
        not isinstance(inputs, dict)
        or not isinstance(answer, dict)
        or not isinstance(drafts, list)
        or not all(isinstance(d, dict) for d in drafts)
    ):
        raise _Usage(f"{_line(path)} is not a drafts file written by --out")
    return inputs, answer


def _chosen(args: argparse.Namespace, drafts: Sequence[Mapping[str, Any]]) -> list[int]:
    """The indexes of the drafts to apply, from 1: the ones `--only` names, each once and
    in the order given, else every draft of the file that this command applies."""
    file = _line(args.drafts)
    chosen = [at for at, d in enumerate(drafts, 1) if _applies(d)]
    if args.only:
        chosen = list(dict.fromkeys(args.only))
        for at in chosen:
            if not 1 <= at <= len(drafts):
                raise _Usage(f"{file} holds no draft {at}: it has {len(drafts)}")
            draft = drafts[at - 1]
            if not _applies(draft):
                raise _Usage(
                    f"draft {at} ({_line(draft.get('target'))}) is not applied by this "
                    f"command: {_line(_how(draft).get('op'))} applies it"
                )
    if len(chosen) > MAX_APPLIED:
        raise _Usage(f"at most {MAX_APPLIED} drafts in one call: name them with --only")
    return chosen


def _chosen_lines(at: int, draft: Mapping[str, Any]) -> list[str]:
    """What a `--from` dry run prints for one chosen draft: a guide's change as a diff,
    a category's name and its two descriptions, and whether the write has an undo."""
    head = f"{at}  {_line(draft.get('target'))}  {_line(draft.get('title'))}"
    current = str(draft.get("current") or "")
    if draft.get("target") == "namespace.guide":
        diff = difflib.unified_diff(
            current.splitlines(),
            str(draft.get("proposed") or "").splitlines(),
            f"current guide, revision {draft.get('current_revision')}",
            "proposed guide",
            lineterm="",
        )
        change = [_shown(line, keep="\t") for line in diff]
        return [head, *(change or ["the guide already holds this text"]), "  undo: available"]
    sent = _how(draft).get("args")
    named: Mapping[str, Any] = sent if isinstance(sent, Mapping) else {}
    return [
        head,
        f"  name      {_line(named.get('name', ''))}",
        f"  current   {_line(current or '(none)')}",
        f"  proposed  {_line(named.get('description', ''))}",
        f"  {_CATEGORY_UNDO}",
    ]


def _undo_line(undo: Mapping[str, Any]) -> str:
    """The two calls that put an applied guide draft back."""
    restore, expected = undo.get("restore_revision"), _line(undo.get("expected_revision"))
    if restore == 0:
        return (
            'undo: there was no guide; clear it with namespace.guide_set, content "" and '
            f"expected_revision {expected}"
        )
    return (
        f"undo: read revision {_line(restore)} with namespace.guide_get and save its content "
        f"with namespace.guide_set, expected_revision {expected}"
    )


def _results(answer: Mapping[str, Any]) -> list[Mapping[str, Any]]:
    found = answer.get("results")
    return [r for r in found if isinstance(r, Mapping)] if isinstance(found, list) else []


def render_applied(answer: Mapping[str, Any], namespace: str, chosen: Sequence[int]) -> str:
    """What `namespace.tune_apply` did: the statuses it counts, in the server's words,
    then one line a result in the order sent, under the draft's index in the file."""
    counted = [f"{answer[s]} {s}" for s in _STATUSES if (answer.get(s) or 0) > 0]
    lines = [f"{TUNE_APPLY_OP} for {_line(namespace)}: {', '.join(counted) or 'no result'}"]
    results = _results(answer)
    index = max((len(str(at)) for at in chosen), default=1)
    target = max((len(_line(r.get("target"))) for r in results), default=0)
    for at, r in zip(chosen, results, strict=False):
        cells = [f"  {str(at).rjust(index)}  {_line(r.get('target')).ljust(target)}"]
        cells.append(_line(r.get("status")))
        if r.get("revision") is not None:
            cells.append(f"revision {_line(r.get('revision'))}")
        code, detail = r.get("code"), r.get("detail")
        if code or detail:
            cells.append(_line(f"{code}: {detail}" if code and detail else code or detail))
        lines.append("  ".join(cells))
        if isinstance(undo := r.get("undo"), Mapping):
            lines.append(f"{' ' * (index + 6)}{_undo_line(undo)}")
    return "\n".join(lines)


def _tune_apply(args: argparse.Namespace, base_url: str | None) -> int:
    if args.token_fields:
        raise _Usage(
            "--from takes the drafts and the values they were read with from the file: "
            "name no field"
        )
    inputs, held = _read_drafts(args.drafts)
    drafts = _drafts(held)

    async def go() -> tuple[list[int], dict[str, Any], dict[str, Any] | None]:
        async with _session(args, base_url) as agent:
            ours = (str(agent.org), args.namespace)
            theirs = (held.get("org"), held.get("namespace"))
            if theirs != ours:
                raise _Usage(
                    f"{_line(args.drafts)} holds the drafts of "
                    f"{_line(theirs[0])}/{_line(theirs[1])}, not of "
                    f"{_line(ours[0])}/{_line(ours[1])}"
                )
            chosen = _chosen(args, drafts)
            # The ids and revisions alone: the server computes the drafts again, with
            # the values the file was read with, and writes only one it still proposes.
            body: dict[str, Any] = {
                "proposals": [
                    {
                        name: drafts[at - 1].get(name)
                        for name in ("target", "id", "current_revision")
                    }
                    for at in chosen
                ],
                **{n: inputs[n] for n in ("min_rows", "max_category_proposals") if n in inputs},
            }
            answer: dict[str, Any] | None = None
            if chosen and not args.dry_run:
                answer = await agent.call(TUNE_APPLY_OP, body)
            return chosen, body, answer

    chosen, body, answer = asyncio.run(go())
    return _applied(args, drafts, chosen, body, answer)


def _applied(
    args: argparse.Namespace,
    drafts: Sequence[Mapping[str, Any]],
    chosen: Sequence[int],
    body: Mapping[str, Any],
    answer: Mapping[str, Any] | None,
) -> int:
    """Print what the `--from` form chose, would send or sent; the exit code."""
    if not chosen:
        said = f"nothing to apply: {_line(args.drafts)} holds no guide or category draft"
        print(said, file=sys.stderr if args.json else sys.stdout)
        return 0
    if answer is None:
        if args.json:
            print(_json(body))
            # The hint goes to standard error, so standard output holds the JSON alone.
            print(APPLY_HINT, file=sys.stderr)
            return 0
        lines = [line for at in chosen for line in _chosen_lines(at, drafts[at - 1])]
        count = _plural(len(chosen), "draft")
        would = f"would send {TUNE_APPLY_OP} for {count} of {_line(args.namespace)}"
        print("\n".join([*lines, would, APPLY_HINT]))
        return 0
    if args.json:
        print(_json(answer))
    else:
        _say(render_applied(answer, args.namespace, chosen), answer)
    return 0 if all(r.get("status") in _DONE for r in _results(answer)) else 1


def _tune(args: argparse.Namespace, base_url: str | None) -> int:
    if args.drafts is not None:
        return _tune_apply(args, base_url)
    if args.only or not args.dry_run:
        raise _Usage(
            "--only and --apply take a drafts file: read with --out FILE, then run --from FILE"
        )
    return _tune_read(args, base_url)


def _take_up(args: argparse.Namespace, base_url: str | None) -> int:
    answer = _ask(args, base_url, MARK_SEEN_OP, {})
    if args.json:
        print(_json(answer))
        return 0
    seen = _line(answer.get("seen_at"))
    listing = cli_output.printed_command(
        ["loom", "namespace", "list"], cli_output.session_words(args)
    )
    note = _TAKEN_UP_NOTE.format(listing=listing)
    _say(f"Took up {_line(args.namespace)} (visit recorded {seen}).\n{note}", answer)
    return 0


_RUNNERS: dict[str, Callable[[argparse.Namespace, str | None], int]] = {
    "list": _list,
    "show": _show,
    "set": _set,
    "tune": _tune,
    "take-up": _take_up,
}


def run(args: argparse.Namespace, base_url: str | None) -> int:
    """Run `loom namespace <action>`: prints its text and returns the exit code. A
    mistake in the command line that an action finds is exit 2 before any request; a
    request that fails raises, as every command's does."""
    try:
        return _RUNNERS[args.action](args, base_url)
    except _Usage as e:
        print(f"loom namespace {args.action}: {e}", file=sys.stderr)
        return 2
