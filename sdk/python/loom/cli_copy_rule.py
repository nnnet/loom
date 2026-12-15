"""`loom copy-rule save | pause | resume | delete | run | schedule | list | runs`: save,
pause, resume and delete a namespace's copy rules, preview or run one, consent to its
schedule, and list the rules and their past previews and runs.

  loom copy-rule save --namespace team --from rule.json
  loom copy-rule save --namespace team --from rule.json --apply
  loom copy-rule pause runbooks --namespace team
  loom copy-rule resume runbooks --namespace team
  loom copy-rule delete runbooks --namespace team --apply
  loom copy-rule run runbooks --namespace team
  loom copy-rule run runbooks --namespace team --limit 500
  loom copy-rule run runbooks --namespace team --apply --revision 3
  loom copy-rule schedule runbooks --namespace team --every 1d --revision 3
  loom copy-rule schedule runbooks --namespace team --off
  loom copy-rule list --namespace team
  loom copy-rule runs --namespace team --rule runbooks

`save` reads the rule from a file, or from standard input with `--from -`: one JSON
object that holds `rule_id`, `from_namespace` and `conditions`, and may hold `enabled`,
`schedule_hours` and `schedule_revision`. The org and the namespace come from `--org`
and `--namespace`.

  {"rule_id": "runbooks", "from_namespace": "alice-notes",
   "conditions": {"key_prefix": "runbook/", "tags_all": ["runbook"]}, "enabled": true}

Without `--apply`, `save` reads the stored rule and prints what a save would change:
the source, the conditions beside the stored ones, and whether the rule is enabled. A
file without `enabled` pauses the rule. Changed conditions store a new revision and end
the rule's schedule. A dry run does not tell whether the server takes the conditions:
the save with `--apply` does. A signed-in person saves a rule, and only its owner
saves a stored one.

`pause` and `resume` write at once. Each reads the rule and saves it back as stored
with the state alone, so the rule keeps its revision and its schedule; a paused rule
makes no run. The caller is the rule's owner. When the rule changed between the read
and the save, the save stores a new revision: the command says so and exits 1.

`delete` is a dry run until `--apply`. It deletes no memory: the copies the rule
proposed stay. The rule's owner or an administrator of the namespace deletes it.

Without `--apply`, `run` previews the rule with `memory.copy_rule.run`: it prints the
rule's revision, how many source memories the rule selects and what a run would do
with them, then one line per memory with its status, the reason and its key. Nothing is
written, and no memory's text is printed. `--limit` lists up to 1000 memories; the
counts cover every memory either way.

With `--apply` it runs the rule: each new match is written as a proposal under the
owner's name, for another administrator of the namespace to accept or reject. A rule
holds at most 25 undecided proposals: a run writes up to that bound and reports the
rest as `deferred`. Two callers run a rule, and the server refuses any other:

- The rule's owner, signed in, for an enabled rule. The run names the revision it
  previewed with `--revision`, and is refused when the rule changed since.
- A service account that writes the namespace, for a rule whose owner consented to a
  schedule that is live and due. It runs without `--revision`; one it passes is checked.
  The run is made on the owner's authority and recorded: the command prints `outcome:`
  with what it was recorded as, and exits 1 for `refused` and `failed`. An account
  that does not read the rule's source is printed the proposals written and no count
  over the source.

`schedule` stores your consent that the rule may run unattended every `--every` hours
or days (`1h` to `720h`, `1d` to `30d`) at the revision you previewed, named with
`--revision`; `--off` turns the schedule off. It reads the rule and saves it back as
stored with the schedule, at once. The caller is the rule's owner. A consent for a
revision the rule is not at is refused, a change of the rule's conditions ends the
schedule, and a pause keeps it. Storing a schedule runs nothing.

`list` prints two lines a rule, by id: its revision, source, whether it is enabled, its
owner, its schedule, its last unattended run and when it is next due; then what it
selects, as JSON. The reason of a last run is printed for the rule's owner and for a
caller who reads the rule's source. While the deployment makes no unattended run
(`LOOM_COPY_RULE_RUNS_ENABLED` is off), `list`, `schedule` and `resume` print one line
that says so, and `list` prints no due time.

`runs` reads the namespace's audit log (`audit.list`): the previews and runs of the
last 90 days, newest first, 50 records a page. It takes the op's other fields as
`name=value` (`since=`, `cursor=`, `actor=`, `limit=`; `loom call audit.list --help`
lists them). `--rule` prints one rule's records from the page that was read, and the
count line says how many records the page held. A caller who does not read a rule's
source is printed `source counts withheld` in place of the counts over that source.

With `--json`, every action but `schedule` prints the op's answer and nothing else on
standard output. A dry run of `save` or `delete` with `--json` sends no request and
prints the body `--apply` would send, and `runs --rule` keeps that rule's records in
`rows`. Without `--json`, the fields a server did not apply and the parts of an answer
that could not be read are printed on standard error.

Exit codes: 0 for a listing, a dry run, a preview, a save, a pause or resume, a delete
or a rule already deleted, and a run recorded `ran` or `waiting`. 1 when the server
refused or the call failed, the namespace holds no such rule, a run was recorded
`refused` or `failed`, a pause or resume stored a new revision, or the server does not
serve copy rules. 2 for a rule file that cannot be read or is not a rule, and for a
field set by a flag and by a `name=value`.
"""

from __future__ import annotations

import argparse
import asyncio
import json
import re
import sys
from collections.abc import Awaitable, Callable, Mapping, Sequence
from datetime import UTC, datetime, timedelta
from typing import Any, TypeVar

from loom.cli_apply import APPLY_HINT, add_apply_flags
from loom.cli_declaration import agent_options
from loom.cli_fields import FieldError, with_flags
from loom.cli_output import notes, option, printed_command, session_words
from loom.errors import AuthInsufficient, NotFound
from loom.ops import MemoryCopyRuleSetBody

# The counts of the answer, in the order they are printed.
_COUNTS = ("would_apply", "applied", "failed", "noop", "refused", "already_copied")
# The counts that add up to the memories an answer's rows are drawn from.
_LISTED = ("would_apply", "applied", "failed", "noop", "refused")
# `--every`: a whole number of hours or days.
_EVERY = re.compile(r"([1-9][0-9]*)([hd])")
# What `list`, `schedule` and `resume` print while the deployment makes no unattended run.
RUNS_OFF = (
    "Scheduled and requested runs are turned off on this deployment "
    "(LOOM_COPY_RULE_RUNS_ENABLED). No rule runs unattended; schedules are kept."
)
# The audit event a preview or a run of a rule leaves, and the fields of it `runs` prints.
_RUN_EVENT = "memory.copy_rule.run"
_RUN_FIELDS = ("ts", "actor", "subject", "request_id")
# The days `runs` reads back when no `since=` is given.
PAST_DAYS = 90
# The keys of a rule file: the body of `memory.copy_rule.set` less the scope the flags
# name, read from the SDK's table so a field a later SDK adds is taken.
_FILE_KEYS = tuple(
    k for k in MemoryCopyRuleSetBody.__annotations__ if k not in ("org", "namespace")
)
_REQUIRED = tuple(k for k in _FILE_KEYS if k in MemoryCopyRuleSetBody.__required_keys__)
_OPTIONAL = tuple(k for k in _FILE_KEYS if k not in _REQUIRED)

# Sends one op for the command's namespace and answers its result.
_Call = Callable[[str, dict[str, Any]], Awaitable[dict[str, Any]]]
_T = TypeVar("_T")


class _Usage(Exception):
    """A rule file that cannot be read or is not a rule. Its text names the file and
    quotes only the file's own keys."""


def _add_target(p: Any, *, namespace: str) -> None:
    p.add_argument("--namespace", required=True, help=namespace)
    p.add_argument("--org", help="its org (default: the token's)")
    p.add_argument(
        "--server",
        help="server URL (default: LOOM_BASE_URL, else the one `loom login` signed in to)",
    )
    p.add_argument("--profile", help="credentials profile (default: LOOM_PROFILE or 'default')")


def _action(actions: Any, name: str, says: str) -> Any:
    """The parser of one action. Every action's help is the family's."""
    return actions.add_parser(
        name,
        help=says,
        description=__doc__,
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )


def _add_json(p: Any) -> None:
    p.add_argument("--json", action="store_true", help="print the answer as JSON")


def _add_writes(actions: Any) -> None:
    """`save`, `pause`, `resume` and `delete`."""
    keeps = "the namespace that keeps the rule"
    save = _action(
        actions,
        "save",
        "save a copy rule from a JSON file: a dry run that says what changes, "
        "or the save with --apply",
    )
    save.add_argument(
        "--from",
        dest="rule_file",
        metavar="FILE",
        required=True,
        help="the rule as one JSON object; - reads standard input",
    )
    add_apply_flags(
        save, sends="save the rule", dry_run="print what a save would change, save nothing"
    )
    _add_json(save)
    _add_target(save, namespace=keeps)
    states = (
        ("pause", "pause a copy rule: it keeps its revision and its schedule and makes no run"),
        ("resume", "enable a paused copy rule"),
    )
    for name, says in states:
        state = _action(actions, name, says)
        state.add_argument("rule_id", help=f"the rule to {name}")
        _add_json(state)
        _add_target(state, namespace=keeps)
    delete = _action(actions, "delete", "delete a copy rule with --apply; no memory is deleted")
    delete.add_argument("rule_id", help="the rule to delete")
    add_apply_flags(
        delete,
        sends="delete the rule",
        dry_run="print the rule a delete would remove, delete nothing",
    )
    _add_json(delete)
    _add_target(delete, namespace=keeps)


def _add_reads(actions: Any) -> None:
    """`list` and `runs`."""
    listing = _action(
        actions,
        "list",
        "list a namespace's copy rules with what each selects, its schedule and its last run",
    )
    _add_json(listing)
    _add_target(listing, namespace="the namespace whose rules to list")
    runs = _action(
        actions, "runs", "list the namespace's past previews and runs of copy rules, newest first"
    )
    runs.add_argument(
        "--rule",
        metavar="RULE_ID",
        help="print this rule's records alone, from the page that was read",
    )
    runs.add_argument(
        "--limit",
        type=int,
        metavar="N",
        help="read at most N records, 1 to 500 (default: the server's 50)",
    )
    _add_json(runs)
    _add_target(runs, namespace="the namespace whose past previews and runs to list")
    # The other fields of the op are `name=value` tokens.
    runs.set_defaults(tokens_op="audit.list")


def add_parser(sub: Any) -> None:
    p = sub.add_parser(
        "copy-rule",
        help="save, pause, resume, delete, preview, run and schedule a namespace's copy "
        "rules, and list them and their past runs",
        description=__doc__,
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    actions = p.add_subparsers(dest="action", required=True)
    _add_writes(actions)
    run = _action(
        actions, "run", "preview what a copy rule would propose, or propose it with --apply"
    )
    run.add_argument("rule_id", help="the rule to run")
    run.add_argument(
        "--revision",
        type=int,
        help="the revision a preview printed; the owner's run with --apply needs it",
    )
    run.add_argument(
        "--limit",
        type=int,
        metavar="N",
        help="list at most N rows, 1 to 1000 (default: the server's 100); "
        "the counts cover every memory either way",
    )
    add_apply_flags(run, sends="propose each new match")
    _add_json(run)
    _add_target(run, namespace="the namespace that keeps the rule")
    schedule = _action(
        actions,
        "schedule",
        "consent that a copy rule runs unattended at the revision previewed, or turn it off",
    )
    schedule.add_argument("rule_id", help="the rule to schedule")
    schedule.add_argument(
        "--every", metavar="<n>h|<n>d", help="the interval: 1h to 720h, or 1d to 30d"
    )
    schedule.add_argument(
        "--revision", type=int, help="the revision a preview printed; required with --every"
    )
    schedule.add_argument("--off", action="store_true", help="turn the rule's schedule off")
    _add_target(schedule, namespace="the namespace that keeps the rule")
    _add_reads(actions)


async def _calls(
    args: argparse.Namespace,
    base_url: str | None,
    steps: Callable[[_Call], Awaitable[_T]],
) -> _T:
    """What `steps` answers, given a call that sends one op with the stored session."""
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
        return await steps(agent.call)
    finally:
        await agent.close()


def _one(
    args: argparse.Namespace, base_url: str | None, op: str, body: dict[str, Any]
) -> dict[str, Any]:
    """The answer of one call of `op`."""
    return asyncio.run(_calls(args, base_url, lambda call: call(op, body)))


def _line(text: object) -> str:
    """`text` on one terminal line: a key is its writer's text, so a line break or a
    control character in it is shown escaped."""
    return "".join(c if c.isprintable() else repr(c)[1:-1] for c in str(text))


def _print_notes(*answers: object) -> None:
    """On standard error, what the server did not apply and what each of `answers` is
    missing: each line once, so a read and a save that say the same say it once."""
    for line in dict.fromkeys(line for answer in answers for line in notes(answer)):
        print(line, file=sys.stderr)


def _show(args: argparse.Namespace, shown: object, text: str, *answers: object) -> None:
    """Print what an action answers: with `--json`, `shown` and nothing else, since the
    answer holds its own notes; else `text`, when there is some, then the notes of
    `answers`."""
    if getattr(args, "json", False):
        print(json.dumps(shown, indent=2, default=str))
        return
    if text:
        print(text)
    # After the text, and on standard error: a script reads the text alone.
    sys.stdout.flush()
    _print_notes(*answers)


def _dry_json(body: object) -> int:
    """A dry run with `--json`: the body `--apply` would send, alone on standard output,
    and no request."""
    print(json.dumps(body, indent=2, default=str), flush=True)
    print(APPLY_HINT, file=sys.stderr)
    return 0


def _whole(value: object) -> bool:
    return isinstance(value, int) and not isinstance(value, bool) and value >= 0


def _state(enabled: object) -> str:
    return "enabled" if enabled else "paused"


def _rule_head(rule: Mapping[str, Any]) -> str:
    """A rule on one line: its id, revision, source, state, owner and schedule."""
    schedule = rule.get("schedule")
    words = "none"
    if isinstance(schedule, Mapping):
        words = (
            f"every {_line(schedule.get('every_hours'))}h "
            f"for revision {_line(schedule.get('revision'))}, "
            f"consented {_line(schedule.get('consented_at'))}, "
            f"{'live' if schedule.get('live') else 'not live'}"
        )
    return (
        f"{_line(rule.get('rule_id'))} revision {_line(rule.get('revision'))}, "
        f"from {_line(rule.get('from_namespace'))}, "
        f"{_state(rule.get('enabled'))}, "
        f"owner {_line(rule.get('owner'))}; schedule: {words}"
    )


def _conditions(value: object) -> str:
    """Conditions as JSON on one line with sorted keys: exact, and what a rule file
    takes, so a condition a later build adds prints as served. A character that is not
    printable is written as JSON escapes it, so the line stays JSON."""
    text = json.dumps(value, sort_keys=True, ensure_ascii=False)
    return "".join(c if c.isprintable() else json.dumps(c)[1:-1] for c in text)


def _selects(rule: Mapping[str, Any]) -> str:
    """What a rule selects, as the line under the rule's."""
    unread = " (this server cannot read these conditions: the rule selects nothing here)"
    marked = unread if rule.get("readable") is False else ""
    return f"  selects: {_conditions(rule.get('conditions'))}{marked}"


def _runs_off(listed: Mapping[str, Any]) -> bool:
    """Whether the deployment makes no unattended run. A rule's `schedule.live` does not
    account for it; a list answer that leaves the field out makes the runs."""
    return listed.get("unattended_runs_enabled") is False


def render(answer: Mapping[str, Any]) -> str:
    """The answer as lines: the rule and its revision, the counts, the outcome a
    service account's run was recorded as, then each row, and how many rows were
    listed when the counts cover more. Where the server withheld the counts over the
    source, the lines say so and print none of them: a withheld count is never a zero."""
    wrote = answer.get("dry_run") is False
    head = (
        f"copy rule {_line(answer.get('rule_id'))} revision {_line(answer.get('revision'))}, "
        f"from {_line(answer.get('from_namespace'))}: {'run' if wrote else 'preview'}, "
    )
    pending = f"; {answer.get('pending', 0)} undecided before this call"
    withheld = answer.get("source_counts") == "withheld"
    if withheld:
        out = [
            head + "source counts withheld",
            f"applied {answer.get('applied', 0)}, failed {answer.get('failed', 0)}" + pending,
        ]
    else:
        out = [
            head
            + f"{answer.get('matched', 0)} matched"
            + (
                "; more than 1000 matched, the first 1000 were evaluated"
                * bool(answer.get("truncated"))
            ),
            ", ".join(f"{name} {answer.get(name, 0)}" for name in _COUNTS) + pending,
        ]
    outcome = answer.get("outcome")
    if outcome:
        why = f" ({_line(answer['reason'])})" if answer.get("reason") else ""
        out.append(f"outcome: {_line(outcome)}{why}")
    reasons = answer.get("reasons")
    if isinstance(reasons, Mapping) and reasons:
        out.append("reasons: " + ", ".join(f"{_line(k)} {_line(v)}" for k, v in reasons.items()))
    rows = answer.get("rows") or []
    for row in rows:
        if isinstance(row, Mapping):
            why = f" ({_line(row['reason'])})" if row.get("reason") else ""
            out.append(f"  {_line(row.get('status'))}{why}: {_line(row.get('memory_key'))}")
    counted = sum(answer[name] for name in _LISTED if _whole(answer.get(name)))
    if not withheld and len(rows) < counted:
        out.append(f"  listed {len(rows)} of {counted}; --limit lists up to 1000")
    return "\n".join(out)


def _run(args: argparse.Namespace, base_url: str | None) -> int:
    """`loom copy-rule run`. The server decides who may run without a revision. A run
    recorded `refused` or `failed` raises, so the command fails as a scheduler reads
    it: with the answer as its text, or after the answer with `--json`."""
    body: dict[str, Any] = {"rule_id": args.rule_id, "dry_run": args.dry_run}
    if not args.dry_run and args.revision is not None:
        body["revision"] = args.revision
    if args.limit is not None:
        body["limit"] = args.limit
    answer = _one(args, base_url, "memory.copy_rule.run", body)
    hint = f"{APPLY_HINT}, with --revision {_line(answer.get('revision'))}"
    stopped = not args.dry_run and answer.get("outcome") in ("refused", "failed")
    if args.json:
        print(json.dumps(answer, indent=2, default=str))
        sys.stdout.flush()
        if args.dry_run:
            # On standard error, so standard output holds the JSON alone.
            print(hint, file=sys.stderr)
        if stopped:
            why = f" ({_line(answer['reason'])})" if answer.get("reason") else ""
            raise ValueError(f"the run was recorded {_line(answer['outcome'])}{why}")
        return 0
    if stopped:
        raise ValueError(render(answer))
    _show(args, answer, f"{render(answer)}\n{hint}" if args.dry_run else render(answer), answer)
    return 0


def every_hours(text: str) -> int:
    """The hours `--every` names: `<n>h`, or `<n>d` as 24 times n; 1 to 720."""
    found = _EVERY.fullmatch(text)
    hours = int(found[1]) * (24 if found[2] == "d" else 1) if found else 0
    if not 1 <= hours <= 720:
        raise ValueError("--every takes a whole number of hours or days, 1h to 720h or 1d to 30d")
    return hours


def _consent(args: argparse.Namespace) -> dict[str, Any]:
    """The schedule fields the command sends; a command that names no interval, one out
    of range or no revision fails here, before a request."""
    if args.off:
        if args.every is not None or args.revision is not None:
            raise ValueError("--off takes neither --every nor --revision")
        return {"schedule_hours": 0}
    if args.every is None:
        raise ValueError("name the interval with --every <n>h|<n>d, or pass --off")
    hours = every_hours(args.every)
    if args.revision is None:
        raise ValueError(
            "--every needs --revision: preview the rule first and pass the revision it prints"
        )
    return {"schedule_hours": hours, "schedule_revision": args.revision}


def _stored_rule(listed: Mapping[str, Any], args: argparse.Namespace) -> dict[str, Any]:
    """The rule a read of `args.rule_id` listed; a namespace that holds none raises."""
    rules = listed.get("rules") or []
    if not rules:
        raise ValueError(f"no copy rule {args.rule_id} in {args.namespace}")
    rule: dict[str, Any] = rules[0]
    return rule


def _resend(
    args: argparse.Namespace, base_url: str | None, change: Mapping[str, Any]
) -> tuple[dict[str, Any], dict[str, Any]]:
    """The read of the rule `args` names and the answer of saving it back as stored
    with `change` over it, in one session: the save changes that and nothing else. A
    rule the namespace does not hold sends no save."""

    async def steps(call: _Call) -> tuple[dict[str, Any], dict[str, Any]]:
        listed = await call("memory.copy_rule.list", {"rule_id": args.rule_id})
        rule = _stored_rule(listed, args)
        stored = {name: rule[name] for name in ("from_namespace", "conditions", "enabled")}
        saved = await call("memory.copy_rule.set", {"rule_id": args.rule_id, **stored, **change})
        return listed, saved

    return asyncio.run(_calls(args, base_url, steps))


def _schedule(args: argparse.Namespace, base_url: str | None) -> int:
    """`loom copy-rule schedule`: prints the rule's schedule after the save."""
    listed, answer = _resend(args, base_url, _consent(args))
    if "schedule_hours" in (answer.get("ignored_args") or ()):
        raise ValueError("this server does not store copy rule schedules: nothing was scheduled")
    rule = answer.get("rule") or {}
    schedule = rule.get("schedule")
    words = "no schedule"
    if isinstance(schedule, Mapping):
        live = "live" if schedule.get("live") else "not live"
        if not rule.get("enabled"):
            live += ": the rule is paused"
        words = (
            f"every {_line(schedule.get('every_hours'))}h, "
            f"consented {_line(schedule.get('consented_at'))}, {live}"
        )
    head = f"copy rule {_line(rule.get('rule_id'))} revision {_line(rule.get('revision'))}"
    lines = [f"{head}: {words}"]
    if _runs_off(listed) and isinstance(schedule, Mapping):
        lines.append(RUNS_OFF)
    _show(args, None, "\n".join(lines), listed, answer)
    return 0


def _pause_or_resume(args: argparse.Namespace, base_url: str | None) -> int:
    """`loom copy-rule pause` and `resume`: the stored rule saved back with the state
    alone, at once. No schedule field is sent, so the save keeps the stored schedule."""
    enabled = args.action == "resume"
    listed, answer = _resend(args, base_url, {"enabled": enabled})
    rule = answer.get("rule") or {}
    lines = [f"{'resumed' if enabled else 'paused'}: {_rule_head(rule)}"]
    if enabled and _runs_off(listed) and isinstance(rule.get("schedule"), Mapping):
        lines.append(RUNS_OFF)
    _show(args, answer, "\n".join(lines), listed, answer)
    if not answer.get("revised"):
        return 0
    # The op has no compare-and-swap. A save of unchanged conditions stores no revision,
    # so one that did met a rule whose conditions were saved anew, or that was deleted.
    print(
        f"loom copy-rule {args.action}: the rule changed or was deleted between the read "
        "and the save, and this save stored the conditions it read as revision "
        f"{_line(rule.get('revision'))}, with no schedule; list the rule, and save or delete "
        "it if that is not what you meant",
        file=sys.stderr,
    )
    return 1


def _names(names: Sequence[str]) -> str:
    """`a`, `a and b` or `a, b and c`."""
    return names[0] if len(names) == 1 else f"{', '.join(names[:-1])} and {names[-1]}"


def _rule_file(args: argparse.Namespace) -> dict[str, Any]:
    """The rule the file of `--from` holds: one JSON object with the keys a save takes,
    read as UTF-8; `-` is standard input. Its values are the server's to check, beyond
    the three a dry run reads."""
    path = args.rule_file
    shown = "standard input" if path == "-" else _line(path)
    try:
        if path == "-":
            text = sys.stdin.read()
        else:
            with open(path, encoding="utf-8") as f:
                text = f.read()
        body = json.loads(text)
    except OSError as e:
        raise _Usage(f"cannot read {shown}: {e.strerror or e}") from e
    except ValueError as e:
        raise _Usage(f"{shown} does not hold JSON") from e
    if not isinstance(body, dict):
        raise _Usage(f"{shown} holds JSON that is not an object")
    if lacks := [name for name in _REQUIRED if name not in body]:
        raise _Usage(
            f"{shown} lacks {_names(lacks)}: a rule file holds {_names(_REQUIRED)}, "
            f"and may hold {_names(_OPTIONAL)}"
        )
    # Before any other key: a call sends the file's `org` and `namespace` over the ones
    # its options name, so no file that holds either is pointed to `loom call`.
    if held := [f"'{key}'" for key in ("org", "namespace") if key in body]:
        raise _Usage(
            f"{shown} holds {_names(held)}: the org and the namespace come from "
            "--org and --namespace"
        )
    for key in body:
        if key not in _FILE_KEYS:
            # A key passed through would read as a field the op applies: a listed
            # rule's `revision` is no guard of the save.
            call = ["loom", "call", "memory.copy_rule.set", "--data", "@FILE"]
            # The run's namespace: a call that names none writes to the token's first.
            call += option("--namespace", args.namespace)
            raise _Usage(
                f"{shown} holds '{_line(key)}', which a save does not take; a field this SDK "
                f"does not know is sent with {printed_command(call, session_words(args))}"
            )
    named = all(
        isinstance(body[name], str) and body[name] for name in ("rule_id", "from_namespace")
    )
    if not named or not isinstance(body["conditions"], dict):
        raise _Usage(f"{shown}: rule_id and from_namespace are text and conditions is an object")
    return body


def _stored_form(conditions: Mapping[str, Any]) -> dict[str, Any]:
    """Conditions as the server stores them: no key whose value is null, and each tag
    list sorted without repeats, or dropped when empty. Two conditions select the same
    when their stored forms are equal."""
    form = {name: value for name, value in conditions.items() if value is not None}
    for name in ("tags_all", "tags_any"):
        tags = form.get(name)
        if isinstance(tags, list) and all(isinstance(tag, str) for tag in tags):
            form[name] = sorted(set(tags))
            if not tags:
                del form[name]
    return form


def _revision_lines(form: Mapping[str, Any], stored: Mapping[str, Any]) -> list[str]:
    """Under a dry run's `selects:` line: whether a save stores a revision. The values
    are compared as JSON, so a number written as text reads as a change; the save's own
    answer says whether a revision was stored."""
    revision = stored.get("revision")
    held = stored.get("conditions")
    if isinstance(held, Mapping) and _stored_form(held) == form:
        return [f"    the same as revision {_line(revision)}: a save keeps the revision"]
    following = revision + 1 if isinstance(revision, int) else "?"
    ends = " and ends the rule's schedule" if isinstance(stored.get("schedule"), Mapping) else ""
    return [f"    stored: {_conditions(held)}", f"    a save stores revision {following}{ends}"]


def _would_save(
    args: argparse.Namespace, body: Mapping[str, Any], listed: Mapping[str, Any]
) -> str:
    """What a save of `body` would change, against the read `listed` of its rule. No
    revision is named for a new rule: one saved again after a delete continues the
    deleted rule's numbers, which the list does not serve."""
    rules = listed.get("rules") or []
    stored: Mapping[str, Any] | None = rules[0] if rules else None
    was = "a new rule"
    if stored is not None:
        revision, owner = _line(stored.get("revision")), _line(stored.get("owner"))
        was = f"stored at revision {revision}, owner {owner}"
    out = [
        f"would save copy rule {_line(body['rule_id'])} in {_line(args.namespace)}: {was}",
        f"  from: {_line(body['from_namespace'])}",
    ]
    if stored is not None and stored.get("from_namespace") != body["from_namespace"]:
        out.append(
            f"    stored: {_line(stored.get('from_namespace'))}; the server refuses a save "
            "that changes a rule's source: delete the rule and save another"
        )
    form = _stored_form(body["conditions"])
    out.append(f"  selects: {_conditions(form)}")
    if stored is not None:
        out += _revision_lines(form, stored)
    enabled = bool(body.get("enabled"))
    unset = " (the file does not set enabled: a save stores a rule paused)"
    out.append(f"  state: {_state(enabled)}{'' if 'enabled' in body else unset}")
    if stored is not None and bool(stored.get("enabled")) != enabled:
        out.append(f"    stored: {_state(stored.get('enabled'))}")
    for name in ("schedule_hours", "schedule_revision"):
        if name in body:
            # As the file gives it: the consent is the server's to check.
            out.append(f"  {name}: {_line(json.dumps(body[name]))}")
    return "\n".join([*out, APPLY_HINT])


def _save(args: argparse.Namespace, base_url: str | None) -> int:
    """`loom copy-rule save`. A dry run reads the stored rule and prints what a save
    would change. `--apply` sends the file as read and reads nothing first: the server
    stores its own form of the conditions and answers whether a revision was stored."""
    body = _rule_file(args)
    if args.dry_run and args.json:
        return _dry_json(body)
    if args.dry_run:
        listed = _one(args, base_url, "memory.copy_rule.list", {"rule_id": body["rule_id"]})
        _show(args, None, _would_save(args, body, listed), listed)
        return 0
    answer = _one(args, base_url, "memory.copy_rule.set", body)
    rule = answer.get("rule") or {}
    kept = "a new revision was stored" if answer.get("revised") else "the revision is unchanged"
    _show(args, answer, f"saved: {_rule_head(rule)}\n{_selects(rule)}\n  {kept}", answer)
    return 0


def _delete(args: argparse.Namespace, base_url: str | None) -> int:
    """`loom copy-rule delete`. A dry run prints the rule a delete would remove.
    `--apply` reads nothing first: the op answers a rule already deleted as one."""
    if args.dry_run and args.json:
        return _dry_json({"rule_id": args.rule_id})
    if args.dry_run:
        listed = _one(args, base_url, "memory.copy_rule.list", {"rule_id": args.rule_id})
        rule = _stored_rule(listed, args)
        lines = [
            f"would delete: {_rule_head(rule)}",
            _selects(rule),
            "No memory is deleted: the copies the rule proposed stay.",
            APPLY_HINT,
        ]
        _show(args, None, "\n".join(lines), listed)
        return 0
    answer = _one(args, base_url, "memory.copy_rule.delete", {"rule_id": args.rule_id})
    text = f"copy rule {_line(args.rule_id)} was already deleted"
    if answer.get("deleted"):
        text = f"deleted copy rule {_line(args.rule_id)}; no memory was deleted"
    _show(args, answer, text, answer)
    return 0


def _last_run(rule: Mapping[str, Any], *, due: bool = True) -> str:
    """What a rule's line says of its last unattended run and, with `due`, of when it
    is next due. The reason follows the outcome when the server served one."""
    last = rule.get("last_run")
    words = "; never run"
    if isinstance(last, Mapping):
        why = f" ({_line(last['reason'])})" if last.get("reason") else ""
        words = (
            f"; last run {_line(last.get('started_at'))} {_line(last.get('outcome'))}{why}: "
            f"proposed {_line(last.get('applied', 0))}, failed {_line(last.get('failed', 0))}, "
            f"{_line(last.get('pending', 0))} undecided"
        )
    next_due = rule.get("next_due")
    return words + (f"; next due {_line(next_due)}" if due and next_due is not None else "")


def render_list(answer: Mapping[str, Any]) -> str:
    """Two lines a rule, in the answer's order: the rule with its last run, then what
    it selects; "" for a namespace with no rule. While the deployment makes no
    unattended run the first line says so, and no rule's line names a due time."""
    off = _runs_off(answer)
    out: list[str] = []
    for rule in answer.get("rules") or []:
        out += [_rule_head(rule) + _last_run(rule, due=not off), _selects(rule)]
    return "\n".join([RUNS_OFF, *out] if off and out else out)


def _list(args: argparse.Namespace, base_url: str | None) -> int:
    answer = _one(args, base_url, "memory.copy_rule.list", {})
    _show(args, answer, render_list(answer), answer)
    return 0


def _now() -> datetime:
    """The time `runs` counts its days back from; a function so a test can name it."""
    return datetime.now(UTC)


def _past_subject(row: object) -> dict[str, Any] | None:
    """The subject of a run's audit row, which is JSON text, when this command can read
    it: an object with a text `rule_id` and a whole `revision`. None otherwise."""
    try:
        subject = json.loads(row["subject"]) if isinstance(row, Mapping) else None
    except (KeyError, TypeError, ValueError):
        return None
    if not isinstance(subject, dict):
        return None
    rule_id = subject.get("rule_id")
    named = isinstance(rule_id, str) and rule_id != ""
    return subject if named and _whole(subject.get("revision")) else None


def _past_line(row: object) -> str:
    """One record on one line: when, the rule and its revision, whether it was a
    preview or which kind of run, what it counted, and on whose authority. A count the
    record lacks prints `-`, and the counts over a source the caller does not read
    print as withheld, never as a zero."""
    served: Mapping[str, Any] = row if isinstance(row, Mapping) else {}
    ts, actor = _line(served.get("ts")), _line(served.get("actor"))
    subject = _past_subject(row)
    if subject is None:
        return f"{ts}  (a record this command cannot read); by {actor}"
    wrote = subject.get("dry_run") is False
    trigger = subject.get("trigger")
    kind = "preview"
    if wrote:
        kind = {"schedule": "scheduled run", "request": "requested run"}.get(str(trigger), "run")
    withheld = subject.get("source_counts") == "withheld"
    names: tuple[str, ...] = ("applied", "failed") if wrote else ()
    if not withheld:
        names += ("noop", "refused") if wrote else ("would_apply", "noop", "refused")
    counts = [f"{name} {subject[name] if _whole(subject.get(name)) else '-'}" for name in names]
    if withheld:
        counts.append("source counts withheld")
    owner = subject.get("authorized_by")
    by = actor
    if isinstance(owner, str) and owner:
        # The owner on whose authority the run was made, and beside it the account
        # that asked for the run.
        asked = trigger == "request" and served.get("actor")
        by = _line(owner) + (f", requested by {actor}" if asked else "")
    rule = f"{_line(subject['rule_id'])} revision {subject['revision']}"
    return f"{ts}  {rule}  {kind}: {', '.join(counts)}; by {by}"


def _runs_text(
    args: argparse.Namespace, since: object, answer: Mapping[str, Any], shown: Sequence[object]
) -> str:
    """The lines of `loom copy-rule runs`: one a record of `shown`, newest first as
    served, then the count and where the next page is. `audit.list` has no filter on a
    record's rule, so with `--rule` the count says how many records the page held."""
    rows = answer.get("rows") or []
    if not rows:
        return (
            f"No preview or run of a copy rule is recorded in {_line(args.namespace)} since "
            f"{_line(since)}. A namespace this token cannot read lists none."
        )
    out = [_past_line(row) for row in shown]
    count = f"{len(rows)} records since {_line(since)}"
    if args.rule is not None:
        count = f"{len(shown)} of {count} name rule {_line(args.rule)}"
    out.append(count)
    if answer.get("next_cursor"):
        cursor = _line(answer["next_cursor"])
        out.append(f"More: repeat the command with cursor={cursor} for the next, older page.")
    return "\n".join(out)


def _runs(args: argparse.Namespace, base_url: str | None) -> int:
    """`loom copy-rule runs`: one read of the namespace's audit log, for the records a
    preview or a run of a rule left. The flags name the scope, the event and the
    fields; a token names any other field of the op, and never one a flag set."""
    flags: dict[str, Any] = {
        "namespace": args.namespace,
        "event_type": _RUN_EVENT,
        "fields": list(_RUN_FIELDS),
    }
    if args.org:
        flags["org"] = args.org
    if args.limit is not None:
        flags["limit"] = args.limit
    body = with_flags(flags, args.token_fields)
    if "since" not in body:
        since = _now() - timedelta(days=PAST_DAYS)
        body["since"] = since.replace(microsecond=0).isoformat()
    try:
        answer = _one(args, base_url, "audit.list", body)
    except AuthInsufficient:
        print(
            "loom copy-rule runs: past runs are read from the namespace's audit log "
            "(audit.list), which this token may not read",
            file=sys.stderr,
        )
        raise
    shown: list[object] = list(answer.get("rows") or [])
    if args.rule is not None:
        shown = [row for row in shown if (_past_subject(row) or {}).get("rule_id") == args.rule]
    # With `--rule` the answer's rows are that rule's; every other key is as served.
    whole = answer if args.rule is None else {**answer, "rows": shown}
    _show(args, whole, _runs_text(args, body["since"], answer, shown), answer)
    return 0


_ACTIONS: Mapping[str, Callable[[argparse.Namespace, str | None], int]] = {
    "save": _save,
    "pause": _pause_or_resume,
    "resume": _pause_or_resume,
    "delete": _delete,
    "run": _run,
    "schedule": _schedule,
    "list": _list,
    "runs": _runs,
}


def run(args: argparse.Namespace, base_url: str | None) -> int:
    """Run `loom copy-rule <action>`: prints its text and returns the exit code. A rule
    file that is not a rule and a field set by a flag and by a token are exit 2, before
    any request; a request that fails raises, as every command's does."""
    try:
        return _ACTIONS[args.action](args, base_url)
    except (_Usage, FieldError) as e:
        print(f"loom copy-rule {args.action}: {e}", file=sys.stderr)
        return 2
    except NotFound as e:
        # A route the server lacks answers a 404 with no code; a handler's own 404 (no
        # such rule) names one. `runs` reads the audit log, which every server serves.
        if args.action != "runs" and "code" not in e.detail:
            print(
                f"loom copy-rule {args.action}: this server does not serve copy rules yet "
                "(a server a release behind answered); nothing was changed. "
                "Try again after the upgrade.",
                file=sys.stderr,
            )
        raise
