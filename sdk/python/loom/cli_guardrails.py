"""`loom guardrails`: show, set and clear the extraction rules of an org or a namespace,
and list, add, remove and sweep the patterns a namespace never saves.

  loom guardrails rules show
  loom guardrails rules show --namespace team
  loom guardrails rules set --scope org --from rules.txt
  loom guardrails rules set --scope org --from rules.txt --apply
  loom guardrails rules set --scope namespace --namespace team --from - < rules.txt
  loom guardrails rules set --scope namespace --namespace team --from - --apply < rules.txt
  loom guardrails rules clear --scope namespace --namespace team
  loom guardrails rules clear --scope namespace --namespace team --apply
  loom guardrails never-save list --namespace team
  loom guardrails never-save add "sk-live-" --namespace team --type substring \\
      --reason "Payment API keys"
  loom guardrails never-save add "[0-9]{13,16}" --namespace team --type regex --scope org \\
      --reason "Card numbers"
  loom guardrails never-save remove <pattern_id> --namespace team
  loom guardrails never-save remove <pattern_id> --namespace team --apply
  loom guardrails never-save sweep <pattern_id> --namespace team
  loom guardrails never-save sweep <pattern_id> --namespace team --apply

Extraction rules say in plain language what extraction never stores, in at most 4,096
characters a scope. Every model call that turns text into memories follows the org's
rules, then the ones added for its namespace. A namespace's rules cover that namespace
only, not its child collections: a rule for a subtree goes in the org's. Servers read a
change within their refresh interval.

`rules show` prints the org's rules, who set them and the namespaces that add rules of
their own; with `--namespace` it prints what that namespace runs under: the org's rules,
the ones added for it and both as extraction follows them. `rules set` replaces a
scope's rules with the text of a file (`--from FILE`, or `--from -` for standard input)
and `rules clear` removes them. Both name their scope: `--scope org`, or `--scope
namespace` with `--namespace`. Clearing a namespace's rules leaves the org's in force
and frees the namespace's place under the server's cap on namespaces that hold rules.

A never-save pattern refuses a write whose value matches it. It is matched against a
stored value with case: `--type substring` is plain text, `--type regex` an RE2
expression of at most 256 characters. It applies to a namespace (the default), to every
namespace of the org (`--scope org`) or to the whole deployment (`--scope global`).

`never-save list` prints every pattern that applies to the namespace, its own, the
org's and the deployment's, newest first: the id, the type, the scope, how many writes
it refused, who added it and the pattern, with the reason on the next line. `--scope`
lists the patterns of one scope. `never-save add` writes at once and deletes nothing: it
prints the sweep to run for what is already stored. `never-save remove` removes a
pattern, and writes that match are saved again. `never-save sweep` deletes every stored
memory the pattern matches: in the namespace for a namespace's pattern, in every
namespace of your org for an org's or a global one. The server cannot count them first,
and when more match than one call takes the command says to run it again.
`memory.restore` undoes a delete within 14 days once the pattern is removed: a restore
is a write, and the server refuses it while a live pattern matches the value.

`rules set`, `rules clear`, `never-save remove` and `never-save sweep` are dry runs
until `--apply`: a dry run reads what the command would change, prints it and changes
nothing.

Who may run what (every write is audited):

  rules show         an org admin; with --namespace also an admin of that namespace
  rules set, clear   an org admin, for the org and for a namespace alike
  never-save list    the viewer role on the namespace
  never-save add     the writer role on the namespace; an org admin for --scope org,
                     a platform admin for --scope global
  never-save remove  the admin role on the pattern's namespace; an org admin for an
                     org pattern, a platform admin for a global one
  never-save sweep   the writer role on the pattern's namespace; an org admin for an
                     org or a global pattern

`--json` prints the operation's answer; for a dry run, what it read.

Exit 0 when a read or a dry run was printed, also an empty one, when a write was made
and when a sweep finished, also one that matched nothing or left more to delete. Exit 1
when the server refused the call or the call failed, when a dry run found no pattern
with the id, when nothing was removed and when a sweep did not finish. Exit 2 for a
usage error, before any request.

Two things have no flag here and are sent with `loom call`. A pattern that must not sit
in the shell history, or that starts with `-`, is read from a file:

  loom call blacklist.add pattern=@FILE pattern_type=regex reason=... --namespace team

The org's switch for model calls is read and set with:

  loom call org.model_calls
  loom call org.set_model_calls enabled=false reason=...
"""

from __future__ import annotations

import argparse
import asyncio
import json
import sys
from collections.abc import Callable, Mapping, Sequence
from typing import Any

from loom import cli_output
from loom.cli_apply import add_apply_flags
from loom.cli_curator import _line, _session, _session_options
from loom.errors import AuthInsufficient, LoomError

RULES_GET_OP = "extraction_policy.get"
RULES_SET_OP = "extraction_policy.set"
RULES_CLEAR_OP = "extraction_policy.clear"
LIST_OP = "blacklist.list"
ADD_OP = "blacklist.add"
REMOVE_OP = "blacklist.remove"
SWEEP_OP = "blacklist.sweep"

RULE_SCOPES = ("org", "namespace")
PATTERN_TYPES = ("substring", "regex")
PATTERN_SCOPES = ("namespace", "org", "global")
# The longest rules text one scope holds, in characters: the server's bound.
MAX_RULES_CHARS = 4096
# The most patterns `blacklist.list` answers in one call.
LIST_LIMIT = 1000
# These dry runs send a read, so they say that nothing was changed, not that nothing
# was sent.
DRY_RUN_HINT = "dry run: nothing was changed; re-run with --apply"
# The role each action needs, said before the server's refusal: the role an operation
# declares is not always the role the call needs.
NEEDS = {
    ("rules", "show"): (
        "the org's rules are read by an org admin; a namespace's by an org admin or an "
        "admin of that namespace"
    ),
    ("rules", "set"): (
        "extraction rules are set and cleared by an org admin, for the org and for a "
        "namespace alike"
    ),
    ("rules", "clear"): (
        "extraction rules are set and cleared by an org admin, for the org and for a "
        "namespace alike"
    ),
    ("never-save", "list"): "listing a namespace's never-save patterns needs the viewer role on it",
    ("never-save", "add"): (
        "adding a pattern needs the writer role on the namespace; --scope org needs an org "
        "admin and --scope global a platform admin"
    ),
    ("never-save", "remove"): (
        "removing a namespace's pattern needs the admin role on that namespace, an org "
        "pattern an org admin and a global pattern a platform admin"
    ),
    ("never-save", "sweep"): (
        "a sweep needs the writer role on the pattern's namespace, and an org admin for an "
        "org or a global pattern"
    ),
}


def _parser(parsers: Any, name: str, help: str) -> argparse.ArgumentParser:
    """A parser of the family, with the family's help as its description."""
    p: argparse.ArgumentParser = parsers.add_parser(
        name, help=help, description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    return p


def _action(actions: Any, name: str, help: str) -> argparse.ArgumentParser:
    """One action with the options every one takes."""
    p = _parser(actions, name, help)
    p.add_argument(
        "--json",
        action="store_true",
        help="print the operation's answer; for a dry run, what it read",
    )
    _session_options(p)
    return p


def _rules_write(actions: Any, name: str, help: str) -> argparse.ArgumentParser:
    """An action that changes a scope's rules: the scope is named, never taken from the
    namespace alone."""
    p = _action(actions, name, help)
    p.add_argument(
        "--scope",
        required=True,
        choices=RULE_SCOPES,
        help="org: the rules every namespace follows; namespace: the ones --namespace adds",
    )
    p.add_argument(
        "--namespace", default="", metavar="NS", help="the namespace of --scope namespace"
    )
    return p


def _rules_parsers(groups: Any) -> None:
    group = _parser(groups, "rules", "show, set and clear the extraction rules")
    actions = group.add_subparsers(dest="action", required=True)
    show = _action(actions, "show", "the rules an org or a namespace runs under")
    show.add_argument(
        "--namespace",
        default="",
        metavar="NS",
        help="read what this namespace runs under (default: the org's rules)",
    )
    setting = _rules_write(actions, "set", "replace a scope's rules with the text of a file")
    setting.add_argument(
        "--from",
        dest="rules_file",
        required=True,
        metavar="FILE",
        help="the file that holds the rules, as UTF-8 text; - reads standard input",
    )
    add_apply_flags(
        setting,
        sends="replace the scope's rules",
        dry_run="read the scope's rules and print the change, change nothing",
    )
    clear = _rules_write(actions, "clear", "remove a scope's rules")
    add_apply_flags(
        clear,
        sends="remove the scope's rules",
        dry_run="read the scope's rules and print what --apply would remove, change nothing",
    )


def _pattern_action(actions: Any, name: str, help: str, *, named: bool) -> argparse.ArgumentParser:
    """One `never-save` action on a namespace; a `named` one takes a pattern's id."""
    p = _action(actions, name, help)
    if named:
        p.add_argument(
            "pattern_id", metavar="PATTERN_ID", help="the pattern's id, as list prints it"
        )
    p.add_argument(
        "--namespace", required=True, metavar="NS", help="the namespace the patterns apply to"
    )
    return p


def _never_save_parsers(groups: Any) -> None:
    group = _parser(groups, "never-save", "list, add, remove and sweep never-save patterns")
    actions = group.add_subparsers(dest="action", required=True)
    listing = _pattern_action(
        actions, "list", "the patterns that apply to a namespace, newest first", named=False
    )
    listing.add_argument(
        "--scope",
        choices=PATTERN_SCOPES,
        help="list only the patterns of this scope (default: every pattern that applies)",
    )
    add = _pattern_action(
        actions, "add", "refuse the writes whose value matches a pattern", named=False
    )
    add.add_argument("pattern", metavar="PATTERN", help="the text to refuse, sent as typed")
    add.add_argument(
        "--type",
        dest="pattern_type",
        required=True,
        choices=PATTERN_TYPES,
        help="substring: plain text; regex: an RE2 expression",
    )
    add.add_argument(
        "--reason", required=True, metavar="TEXT", help="why the pattern exists, stored and listed"
    )
    add.add_argument(
        "--scope", choices=PATTERN_SCOPES, help="where the pattern applies (default: namespace)"
    )
    remove = _pattern_action(actions, "remove", "remove a pattern", named=True)
    add_apply_flags(
        remove,
        sends="remove the pattern",
        dry_run="read the pattern and print what --apply would remove, change nothing",
    )
    sweep = _pattern_action(
        actions, "sweep", "delete the stored memories a pattern matches", named=True
    )
    add_apply_flags(
        sweep,
        sends="delete the stored memories the pattern matches",
        dry_run="read the pattern and print where --apply would delete, delete nothing",
    )


def add_parser(sub: Any) -> None:
    family = _parser(
        sub,
        "guardrails",
        "show, set and clear the extraction rules of an org or a namespace, and list, add, "
        "remove and sweep the patterns a namespace never saves",
    )
    # The family as it was run (`loom guardrails`, `python -m loom guardrails`), for the
    # sweep command `never-save add` prints.
    family.set_defaults(command=family.prog)
    groups = family.add_subparsers(dest="group", required=True)
    _rules_parsers(groups)
    _never_save_parsers(groups)


def _call(
    args: argparse.Namespace, base_url: str | None, op: str, body: Mapping[str, Any]
) -> tuple[str, dict[str, Any]]:
    """The session's org and the answer of one call of `op`. The session fills in the org
    and `--namespace`; a `rules` action given no namespace sends none."""

    async def go() -> tuple[str, dict[str, Any]]:
        async with _session(args, base_url) as agent:
            answer: dict[str, Any] = await agent.call(op, body)
            return str(agent.org), answer

    return asyncio.run(go())


def _name(args: argparse.Namespace) -> str:
    return f"loom guardrails {args.group} {args.action}"


def _refuse(args: argparse.Namespace, why: str, code: int) -> int:
    """Say on standard error why the command stops; the exit `code`."""
    print(f"{_name(args)}: {why}", file=sys.stderr)
    return code


def _print(
    args: argparse.Namespace,
    shown: object,
    lines: Sequence[str],
    answer: Mapping[str, Any],
    hint: str = "",
) -> int:
    """Print what a command answers and exit 0: with `--json` `shown` unchanged and the
    `hint` on standard error; else `lines`, the `hint`, then on standard error what the
    server did not apply and what `answer` is missing."""
    after = [hint] if hint else []
    if args.json:
        print(json.dumps(shown, indent=2, default=str))
    elif lines or after:
        print("\n".join([*lines, *after]))
    # After the output, and on standard error: a script reads the output alone.
    sys.stdout.flush()
    for line in after if args.json else cli_output.notes(answer):
        print(line, file=sys.stderr)
    return 0


def _where(scope: str, org: str, namespace: str) -> str:
    """The scope a rules text belongs to."""
    if scope == "org":
        return f"the org {_line(org)}"
    return f"namespace {_line(namespace)} in {_line(org)}"


def _rules_block(text: object, empty: str) -> list[str]:
    """The lines of a rules text, indented; the line `empty` for no text."""
    return [f"  {_line(row)}" for row in str(text or "").splitlines()] or [f"  {empty}"]


def _set_by(row: Mapping[str, Any]) -> str:
    """Who set a scope's rules and when, as served; "" when the answer names nobody."""
    if not row.get("updated_by"):
        return ""
    at = f" at {_line(row['updated_at'])}" if row.get("updated_at") else ""
    return f", set by {_line(row['updated_by'])}{at}"


def _reach(scope: object, org: str, namespace: object) -> str:
    """Where a pattern of `scope` refuses writes."""
    if scope == "global":
        return "every org of this deployment"
    if scope == "org":
        return f"every namespace of {_line(org)}"
    return f"namespace {_line(namespace)}"


def _pattern_block(row: Mapping[str, Any]) -> list[str]:
    """One served pattern as labelled lines."""
    hits = _line(row.get("hit_count", 0))
    if row.get("last_hit_at"):
        hits += f", last {_line(row['last_hit_at'])}"
    facts = (
        ("pattern", _line(row.get("pattern", ""))),
        ("type", _line(row.get("pattern_type") or "-")),
        ("scope", _line(row.get("scope") or "-")),
        ("reason", _line(row.get("reason") or "-")),
        ("author", _line(row.get("created_by") or "-")),
        ("hits", hits),
    )
    return [f"  {label:<7}  {value}" for label, value in facts]


def _namespace_rules(namespace: str, org: str, answer: Mapping[str, Any]) -> list[str]:
    """What one namespace runs under: the org's rules, the ones added for it and both as
    extraction follows them. An answer with no `org_policy` gets no block for it."""
    lines = [f"extraction rules of {_where('namespace', org, namespace)}"]
    if "org_policy" in answer:
        lines += ["for the org:", *_rules_block(answer["org_policy"], "none set")]
    return [
        *lines,
        f"added for {_line(namespace)}{_set_by(answer)}:",
        *_rules_block(answer.get("policy"), "none added"),
        "in force:",
        *_rules_block(answer.get("effective"), "none: extraction stores what it finds"),
    ]


def _org_rules(org: str, answer: Mapping[str, Any], session: Sequence[str]) -> list[str]:
    """The org's rules, then the namespaces that add rules of their own and the command
    that reads one, with the options of `session`."""
    lines = [
        f"extraction rules of {_where('org', org, '')}{_set_by(answer)}:",
        *_rules_block(answer.get("policy"), "none set"),
    ]
    adds = [row for row in answer.get("namespace_policies") or [] if isinstance(row, Mapping)]
    if not adds:
        return [*lines, "no namespace adds rules"]
    # `NAME` stands for one of the namespaces listed.
    read_one = ["loom", "guardrails", "rules", "show", "--namespace", "NAME"]
    return [
        *lines,
        f"namespaces that add rules: {len(adds)}",
        *(f"  {_line(row.get('namespace', ''))}{_set_by(row)}" for row in adds),
        f"read one: {cli_output.printed_command(read_one, session)}",
    ]


def _show(args: argparse.Namespace, base_url: str | None) -> int:
    scope = "namespace" if args.namespace else "org"
    org, answer = _call(args, base_url, RULES_GET_OP, {"scope": scope})
    org = str(answer.get("org") or org)
    if args.namespace:
        return _print(args, answer, _namespace_rules(args.namespace, org, answer), answer)
    session = cli_output.session_words(args)
    return _print(args, answer, _org_rules(org, answer, session), answer)


def _scope_error(args: argparse.Namespace) -> str:
    """Why the scope and the namespace of a rules write disagree; "" when they agree.
    The server ignores the namespace of an org-scope call, so a pair that disagrees
    would change the org's rules for a person who named a namespace."""
    if args.scope == "namespace" and not args.namespace:
        return "--scope namespace needs --namespace"
    if args.scope == "org" and args.namespace:
        verb = "sets" if args.action == "set" else "clears"
        return (
            f"--scope org {verb} the org's rules, which every namespace follows; drop "
            "--namespace, or pass --scope namespace"
        )
    return ""


def _rules_text(source: str) -> tuple[str, str]:
    """The stripped text `--from` names and "", or "" and why it is not sent. The reason
    names the file and never what it holds."""
    path = "standard input" if source == "-" else _line(source)
    try:
        if source == "-":
            raw = sys.stdin.buffer.read()
        else:
            with open(source, "rb") as f:
                raw = f.read()
        text = raw.decode("utf-8").strip()
    except OSError as e:
        return "", f"cannot read {path}: {e.strerror or type(e).__name__}"
    except UnicodeDecodeError:
        return "", f"{path} is not UTF-8 text"
    if not text:
        return "", f"{path} holds no rules; loom guardrails rules clear removes a scope's rules"
    if len(text) > MAX_RULES_CHARS:
        return "", f"the rules are {len(text)} characters; a scope holds at most {MAX_RULES_CHARS}"
    return text, ""


def _set(args: argparse.Namespace, base_url: str | None) -> int:
    why = _scope_error(args)
    text = ""
    if not why:
        text, why = _rules_text(args.rules_file)
    if why:
        return _refuse(args, why, 2)
    if not args.dry_run:
        org, answer = _call(args, base_url, RULES_SET_OP, {"scope": args.scope, "policy": text})
        where = _where(args.scope, org, args.namespace)
        wrote = f"set the extraction rules of {where}: {len(text)} characters"
        return _print(args, answer, [wrote], answer)
    org, answer = _call(args, base_url, RULES_GET_OP, {"scope": args.scope})
    lines = [
        f"would set the extraction rules of {_where(args.scope, org, args.namespace)}",
        f"now{_set_by(answer)}:",
        *_rules_block(answer.get("policy"), "none set"),
        f"new, {len(text)} characters:",
        *_rules_block(text, ""),
    ]
    return _print(args, answer, lines, answer, DRY_RUN_HINT)


def _clear(args: argparse.Namespace, base_url: str | None) -> int:
    if why := _scope_error(args):
        return _refuse(args, why, 2)
    op = RULES_GET_OP if args.dry_run else RULES_CLEAR_OP
    org, answer = _call(args, base_url, op, {"scope": args.scope})
    where = _where(args.scope, org, args.namespace)
    if not args.dry_run:
        # True whether or not the scope held rules: the op writes nothing for one with none.
        return _print(args, answer, [f"{where} holds no extraction rules now"], answer)
    if not answer.get("policy"):
        return _print(
            args, answer, [f"{where} holds no extraction rules: nothing to clear"], answer
        )
    stays = (
        f"the org's rules stay in force in {_line(args.namespace)}"
        if args.scope == "namespace"
        else "rules added for a namespace stay in force there"
    )
    lines = [
        f"would clear the extraction rules of {where}",
        f"now{_set_by(answer)}:",
        *_rules_block(answer["policy"], ""),
        stays,
    ]
    return _print(args, answer, lines, answer, DRY_RUN_HINT)


def render_list(answer: Mapping[str, Any], namespace: str, scope: str | None) -> list[str]:
    """The patterns as lines, in the answer's order: the id, the type, the scope, the
    hits and the author in columns, then the pattern whole, with the reason on a line
    of its own; a last line when the answer is as long as one call gets."""
    rows = [row for row in answer.get("rows") or [] if isinstance(row, Mapping)]
    if not rows:
        of = f"{scope} " if scope else ""
        return [f"No {of}never-save pattern applies to {_line(namespace)}."]
    cells = [
        (
            _line(row.get("pattern_id") or "-"),
            _line(row.get("pattern_type") or "-"),
            _line(row.get("scope") or "-"),
            f"hits {_line(row.get('hit_count', 0))}",
            _line(row.get("created_by") or "-"),
        )
        for row in rows
    ]
    widths = [max(len(cell[column]) for cell in cells) for column in range(5)]
    lines = []
    for row, cell in zip(rows, cells, strict=True):
        padded = "  ".join(text.ljust(width) for text, width in zip(cell, widths, strict=True))
        lines.append(f"{padded}  {_line(row.get('pattern', ''))}")
        if row.get("reason"):
            lines.append(f"  reason: {_line(row['reason'])}")
    if len(rows) >= LIST_LIMIT:
        lines.append(f"the newest {LIST_LIMIT} are listed; older ones may apply too")
    return lines


def _list(args: argparse.Namespace, base_url: str | None) -> int:
    body: dict[str, Any] = {"limit": LIST_LIMIT}
    if args.scope:
        body["scope"] = args.scope
    _, answer = _call(args, base_url, LIST_OP, body)
    return _print(args, answer, render_list(answer, args.namespace, args.scope), answer)


def _sweep_command(args: argparse.Namespace, pattern_id: str) -> str:
    """The command that sweeps with `pattern_id`, as one shell line a person runs as
    printed: the program as this one was run and the session options it was given. As
    printed it is a dry run."""
    words = [*args.command.split(), "never-save", "sweep", pattern_id]
    words += cli_output.option("--namespace", args.namespace)
    return cli_output.printed_command(words, cli_output.session_words(args))


def _add(args: argparse.Namespace, base_url: str | None) -> int:
    if not args.pattern.strip():
        return _refuse(args, "PATTERN is blank", 2)
    if not args.reason.strip():
        return _refuse(args, "--reason is blank: say why the pattern exists", 2)
    # The author is the server's to record, from the token, and a sweep is its own command.
    body = {"pattern": args.pattern, "pattern_type": args.pattern_type, "reason": args.reason}
    if args.scope:
        body["scope"] = args.scope
    org, answer = _call(args, base_url, ADD_OP, body)
    pattern_id = str(answer.get("pattern_id") or "")
    reach = _reach(args.scope, org, args.namespace)
    lines = [
        f"added {_line(pattern_id)}: writes that match are refused in {reach}",
        f"what is already stored stays until swept: {_sweep_command(args, pattern_id)}",
    ]
    return _print(args, answer, lines, answer)


def _dry_run(
    args: argparse.Namespace,
    base_url: str | None,
    render: Callable[[argparse.Namespace, str, Mapping[str, Any]], list[str]],
) -> int:
    """The dry run of `remove` and of `sweep`: the pattern `PATTERN_ID` names among
    those that apply to the namespace, as `render` words it. `blacklist.list` takes no
    id, so the row is picked from the one listing; an id it does not hold is exit 1."""
    org, answer = _call(args, base_url, LIST_OP, {"limit": LIST_LIMIT})
    for row in answer.get("rows") or []:
        if isinstance(row, Mapping) and row.get("pattern_id") == args.pattern_id:
            return _print(args, row, render(args, org, row), answer, DRY_RUN_HINT)
    why = (
        f"no pattern with this id is among those that apply to {_line(args.namespace)} "
        f"(the newest {LIST_LIMIT} are read)"
    )
    return _refuse(args, why, 1)


def _would_remove(args: argparse.Namespace, org: str, row: Mapping[str, Any]) -> list[str]:
    reach = _reach(row.get("scope"), org, row.get("namespace") or args.namespace)
    return [
        f"would remove the never-save pattern {_line(args.pattern_id)}",
        *_pattern_block(row),
        f"once removed, writes that match are saved again in {reach}; memories a sweep "
        "deleted stay deleted",
    ]


def _remove(args: argparse.Namespace, base_url: str | None) -> int:
    if args.dry_run:
        return _dry_run(args, base_url, _would_remove)
    _, answer = _call(args, base_url, REMOVE_OP, {"pattern_id": args.pattern_id})
    if answer.get("removed"):
        removed = f"removed the never-save pattern {_line(args.pattern_id)}"
        return _print(args, answer, [removed], answer)
    _print(args, answer, [], answer)
    # The op answers an id nobody holds, another org's pattern and one the caller does
    # not administer alike, so neither does this line say which.
    _refuse(args, "no live pattern with this id that you may remove; nothing was removed", 1)
    return _refuse(args, NEEDS[args.group, args.action], 1)


def _would_sweep(args: argparse.Namespace, org: str, row: Mapping[str, Any]) -> list[str]:
    # A sweep never leaves the caller's org: an org's or a global pattern sweeps that org.
    scope = "org" if row.get("scope") in ("org", "global") else "namespace"
    reach = _reach(scope, org, row.get("namespace") or args.namespace)
    return [
        "would delete the stored memories that match the never-save pattern "
        f"{_line(args.pattern_id)} in {reach}",
        *_pattern_block(row),
        "the server deletes without counting first: every stored memory the pattern matches "
        "there is deleted",
    ]


def _sweep(args: argparse.Namespace, base_url: str | None) -> int:
    if args.dry_run:
        return _dry_run(args, base_url, _would_sweep)
    _, answer = _call(args, base_url, SWEEP_OP, {"pattern_id": args.pattern_id})
    matched, error = answer.get("matched") or 0, answer.get("error")
    lines = []
    if matched:
        deleted = _line(answer.get("tombstoned", 0))
        lines.append(f"deleted {deleted} of {_line(matched)} matching memories")
        if answer.get("truncated"):
            lines.append("more match than one call takes: run the command again")
    elif not error:
        lines.append(f"no stored memory matches the never-save pattern {_line(args.pattern_id)}")
    _print(args, answer, lines, answer)
    if error:
        # The server's text says whether a second run helps.
        return _refuse(args, f"the sweep did not finish: {_line(error)}", 1)
    return 0


_RUNNERS: Mapping[tuple[str, str], Callable[[argparse.Namespace, str | None], int]] = {
    ("rules", "show"): _show,
    ("rules", "set"): _set,
    ("rules", "clear"): _clear,
    ("never-save", "list"): _list,
    ("never-save", "add"): _add,
    ("never-save", "remove"): _remove,
    ("never-save", "sweep"): _sweep,
}


def run(args: argparse.Namespace, base_url: str | None) -> int:
    """Run `loom guardrails <group> <action>`. A scope and a namespace that disagree, a
    rules file that cannot be sent and a blank pattern or reason are exit 2 before any
    request; a request that fails raises, as every command's does, a role refusal after
    the line that names the role the action needs."""
    try:
        return _RUNNERS[args.group, args.action](args, base_url)
    except LoomError as e:
        # By the code the server sent, not the class or `e.code`: the SDK raises one
        # class for every 403 and gives one that carries no code, such as a proxy's
        # page, that class's code. An access policy, a suspended org or a proxy's
        # refusal is no question of role.
        if e.detail.get("code") == AuthInsufficient.code:
            print(f"{_name(args)}: {NEEDS[args.group, args.action]}", file=sys.stderr)
        raise
