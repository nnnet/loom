"""`loom proposals`: list a namespace's pending proposals or count them, read one whole,
accept, reject or reopen proposals by the hash of the text that was read, and read or set
whether the namespace requires independent review.

  loom proposals list --namespace team
  loom proposals list --namespace team --key deploy_window --order oldest --json
  loom proposals list --namespace team --all
  loom proposals list --namespace team --mine
  loom proposals list --namespace team --prefix lesson_ --tag billing --ready
  loom proposals list --namespace team --mine --count
  loom proposals show deploy_window --namespace team
  loom proposals show deploy_window --namespace team --json
  loom proposals accept deploy_window --namespace team --sha256 <content_sha256> --apply
  loom proposals reject deploy_window --namespace team --sha256 <content_sha256> \\
      --reason "Out of date." --apply
  loom proposals reject --namespace team --from decisions.jsonl --apply
  loom proposals reopen deploy_window --namespace team --sha256 <content_sha256> --apply
  loom proposals review-policy --namespace team
  loom proposals review-policy --namespace team independent --apply

`list` prints one line per pending proposal, as `memory.proposals` lists them: its key,
who proposed it, how long ago, the graded runs that relied on it, the advice on it
(`accept`, `reject`, or `-` for neither), its citations by verdict as the server checked
them for the caller (`-` for a proposal that cites nothing, `not checked` for one the
page's check did not read), the state of the checks of the regression suite that covers
its key (`-` when the answer lists none), `unavailable` when the source its writer stated
cannot be read (`-` otherwise) and its content hash. The listing serves no hash for a row
marked `high`, so that row's line ends without one.

`--mine` lists only the session memories waiting for your review: the ones captured
from your sessions under your token, and, in a namespace that is yours alone and that
you administer, every one captured there.

`--prefix P` keeps the proposals whose key starts with P, and `--tag T` those that carry
the tag; with `--tag` repeated, those that carry any of the tags. `--ready` keeps the
proposals with enough graded passes for a person to review, or at the fail limit, and
ends the listing with how many it lists. `list` and `show` take any other field of the
operation as `name=value` after the flags (`loom call memory.proposals --help` lists
them); a field a flag set is not given again as a token.

`--count` prints how many pending proposals match `--key`, `--prefix`, `--tag` and
`--mine`, and lists none. With `--mine` it also prints how many days old an offered
session memory is when it is dropped; with `offered_before=<time>`, the time of the last
offer, how many are dropped within 3 days unless decided; and with `corrected=true` how
many were deleted in the last 7 days.

`list` reads one page, of `--limit N` proposals. When the queue goes on, the listing ends
with a line that names the cursor of the next page: `--cursor VALUE` lists that page, with
the same `--key`, `--prefix`, `--tag`, `--ready`, `--order` and `--mine`. `--all` reads
page after page until the queue ends and prints one listing; `--limit N` is then the size
of a page, 500 without it, and `--cursor` the page it starts from. `--all --json` prints
each page's answer on one line as it arrives. A server a release behind ignores a cursor
and answers its first page again: the command prints nothing of that answer, says on
standard error after how many proposals the list is cut, and exits 1.

`show` prints each pending proposal under one key whole, as `memory.get_by_id` reads it,
with the `content_sha256` the server answers for that read. An acceptance sends that hash.
The command computes no hash. Under the proposer it prints, for text a copy rule's run
wrote, the namespace the text was copied from, the rule and its revision. Under the time
it was proposed it prints the proposal's label, such as `(undecided, said=assistant)`,
when it carries one, with the server's legend for the labels once above the proposals.
Under the label it prints who said the text (`user`, `assistant` or `mixed`) when the
label does not name them, how many times it was said when that is twice or more, and that
it is dropped within 3 days unless it is decided when the server marks it so, which it
does for a session memory of yours given the time of the last offer:
`show KEY mine=true offered_before=<time>`. Then it prints the source its writer stated:
the kind, the ids the caller can read, the state (`not checked` when the server could not
read it, `not recorded` for a proposal with no source) and the class the server stamped on
the row.
Above the hash it prints the advice with one line for each reason, the citations (the
count per verdict, the count per reason, one line for each cited document the caller can
read, with its quotes that were not found when the proposal was written and its namespace
when that is not the proposal's, and the server's note on what `found` means), what
keeping it does to its writer's rows under its base key (for a session memory in a
namespace that is yours alone: each row it replaces or, pinned, locked or a definition,
leaves beside it and flags, with its id and text, `a sensitive memory` for one whose text
is not served, and how many more), the rows accepting it flags as contradicted (how many,
then the first five ids and the command that reads one when the server's answer says which
they are; a row a keep replaces is never one of them) and the checks: the suite, its
revision, the state, the cases passed, failed and unavailable, and `required` when an
acceptance needs them satisfied. `show --json` prints one JSON array with an object for
each proposal it read: `proposal`, the row as `memory.proposals` listed it, and `read`,
the answer of `memory.get_by_id`.

The advice and the citation counts are the server's and decide nothing: the command
derives neither, and `accept`, `reject` and `reopen` send only the keys and hashes given.

`accept`, `reject` and `reopen` send `memory.proposal_decide` for one key with `--sha256`,
or for each line of `--from FILE` (`-` reads standard input): JSON lines, each an object
with `key` and `sha256`. No key is sent without a hash, and no hash is filled from a read:
`accept` takes the hash `show` printed, `reject` that hash or the one `list` printed. The
file is read whole first: a line that is not such an object, or a key named twice, sends
nothing. A batch is one call, its keys in file order: the server refuses a file with more
keys than the operation takes, and decides none of them.

`reopen` puts a rejected proposal back in the queue, where it waits again from that
moment. It takes the proposal's key and the hash it held when it was rejected, which is
the hash the rejection sent: the lines of a file a rejection was sent from reopen what it
rejected. It reads nothing, since no operation lists a rejected proposal. A server a
release behind cannot reopen: the command says so, changes nothing and exits 1.

Without `--apply` nothing is sent: the command prints each key it would decide and the
hash it would send, or with `--json` the operation's arguments.

A decision prints one line per key: the status of a key it decided, `proposed` for one it
reopened, and for a key left as it is its code and the server's reason. The line of an
accepted key whose citations the server checked after the decision says how many of them
were not found in the cited revision, or that they were not checked and why. `--json`
prints the operation's answer. The server refuses a decision from a caller who is not an
administrator of the namespace, except in a namespace that is the caller's own
(namespace.get `own`), where a writer keeps, drops or reopens the session memories it
wrote; an acceptance by an administrator needs a signed-in person other than the proposer.

After its output, `list`, `show`, a decision and `review-policy` print on standard error
the fields the server did not apply and the parts of an answer that could not be read.
With `--json` the answer holds them; `show --json` prints those of its listing, which its
array leaves out, and `review-policy` with a value those of the write, which the row
leaves out.

`review-policy` reads the namespace with `namespace.get` and prints its review rule:
`off`, `independent`, or a word a newer server stored, which reads as on. With the rule
on, new shared facts from the writers it covers are stored as proposals. Shared-memory
writes by service accounts (tokens made for agents, scripts and CI) and by Loom's own
pipelines wait for a person. An agent signed in as a person writes as that person and is
not covered. With `off` or `independent` the command prints the `namespace.register` row
that sets the rule: the stored owner and tags, which a register replaces, and the rule.
Every other setting keeps its stored value. `--apply` sends that row once. The server
takes the change only from a signed-in person who administers the namespace, and turns
the rule on only where it requires sign-in and every replica enforces the rule: its
refusal is printed as it answers it. A server that did not apply the rule names it on
standard error, and the command prints no rule. `--json` prints the read's answer, or
with a value the row.

Exit 0 when every key named was decided or reopened, when a run without `--apply`
printed its keys or its row, when the rule was printed or set, and when a listing, a
count or a proposal was printed, also an empty listing. Exit 1 when a key stays as it
is, when no pending proposal holds the key `show` names, when a server ignored the cursor
`list` sent, when a server a release behind cannot reopen, when the namespace is not
registered, when the server did not apply the rule `review-policy` sent, and when the
server refuses the call. Exit 2 when a key has no hash, the batch file cannot be read as
such lines, a field is set by a flag and by a token, a count is combined with `--ready`,
`--cursor` or `--all`, or a token names no field of the operation.

Agents' drafts of documents are reviewed with `loom docs drafts`.
"""

from __future__ import annotations

import argparse
import asyncio
import json
import sys
import time
from collections.abc import Mapping, Sequence
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from loom.cli_apply import APPLY_HINT, add_apply_flags
from loom.cli_curator import _count, _line, _plural, _session, _session_options, _titled
from loom.cli_fields import FieldError, with_flags
from loom.cli_output import _entries, print_notes, printed_command, session_words
from loom.cli_skill import _text
from loom.errors import ValidationError

LIST_OP = "memory.proposals"
GET_OP = "memory.get_by_id"
DECIDE_OP = "memory.proposal_decide"
NAMESPACE_GET_OP = "namespace.get"
REGISTER_OP = "namespace.register"

# The review rules `namespace.register` takes in `review_policy`.
REVIEW_POLICIES = ("off", "independent")
# Which writers the rule covers, as the dashboard's control says it.
REVIEW_COVERS = (
    "Shared-memory writes by service accounts (tokens made for agents, scripts and CI) and by "
    "Loom's own pipelines wait for a person. An agent signed in as a person writes as that "
    "person and is not covered."
)
# Which hash `--sha256` names. An accept or a reject sends the hash of a read; no
# operation reads a rejected proposal, so a reopen sends the hash its rejection sent.
_READ_HASH = "the content_sha256 of the text you read"
_REJECTED_HASH = "the content_sha256 the proposal held when it was rejected"


def add_parser(sub: Any) -> None:
    p = sub.add_parser(
        "proposals",
        help="list a namespace's pending proposals, decide them by content hash, reopen a "
        "rejected one, and read or set its review rule",
        description=__doc__,
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    actions = p.add_subparsers(dest="action", required=True)

    def action(name: str, help: str) -> Any:
        a = actions.add_parser(
            name,
            help=help,
            description=__doc__,
            formatter_class=argparse.RawDescriptionHelpFormatter,
        )
        a.add_argument("--namespace", required=True, help="the namespace of the proposals")
        return a

    listing = action("list", "the pending proposals, one line each")
    listing.add_argument(
        "--key",
        action="append",
        metavar="KEY",
        help="list only the pending proposals under this key (repeatable)",
    )
    listing.add_argument(
        "--prefix", metavar="P", help="list only the proposals whose key starts with P"
    )
    listing.add_argument(
        "--tag",
        action="append",
        metavar="T",
        help="list only the proposals that carry this tag (repeatable: any of them)",
    )
    listing.add_argument(
        "--ready",
        action="store_true",
        help="list only the proposals with enough graded passes to review, or at the fail limit",
    )
    listing.add_argument(
        "--order",
        choices=("newest", "oldest"),
        help="which end of the queue is listed first (default: newest)",
    )
    listing.add_argument(
        "--limit",
        type=int,
        metavar="N",
        help="list at most N, with --all N a page (default: the operation's, with --all 500)",
    )
    listing.add_argument(
        "--cursor",
        metavar="VALUE",
        help="list the page after the one whose listing named this cursor",
    )
    listing.add_argument("--all", action="store_true", help="list every page, until the queue ends")
    listing.add_argument(
        "--mine",
        action="store_true",
        help="only the session memories waiting for your review",
    )
    listing.add_argument(
        "--count",
        action="store_true",
        help="print how many pending proposals match, and list none",
    )
    listing.add_argument("--json", action="store_true", help="print the operation's answer")
    _session_options(listing)
    # Every other field of the operation is a `name=value` token.
    listing.set_defaults(tokens_op=LIST_OP)
    show = action("show", "one key's pending proposals whole, with the hash to accept by")
    show.add_argument("key", metavar="KEY", help="the proposal's key")
    show.add_argument(
        "--json",
        action="store_true",
        help="print each proposal as it is listed, with its read, in one JSON array",
    )
    _session_options(show)
    show.set_defaults(tokens_op=LIST_OP)
    for name in ("accept", "reject", "reopen"):
        decide = action(name, f"{name} one key by its hash, or each line of a batch file")
        decide.add_argument("key", nargs="?", metavar="KEY", help="the proposal's key")
        held = _REJECTED_HASH if name == "reopen" else f"{_READ_HASH} for KEY"
        decide.add_argument("--sha256", metavar="HASH", help=held)
        decide.add_argument(
            "--from",
            dest="batch",
            metavar="FILE",
            help="decide each line of FILE, a JSON object with key and sha256 (- for "
            "standard input)",
        )
        if name == "reject":
            decide.add_argument("--reason", metavar="TEXT", help="why, stored with the rejection")
        add_apply_flags(decide, sends=f"{name} the proposals")
        decide.add_argument(
            "--json",
            action="store_true",
            help="print the operation's answer, or without --apply its arguments",
        )
        _session_options(decide)
    policy = action("review-policy", "print the namespace's review rule, or set it")
    policy.add_argument(
        "value",
        nargs="?",
        choices=REVIEW_POLICIES,
        help="the rule to set (default: print the stored one)",
    )
    add_apply_flags(policy, sends=f"send the row with {REGISTER_OP}")
    policy.add_argument(
        "--json", action="store_true", help="print the read's answer, or with a value the row"
    )
    _session_options(policy)


def _age(created_at: object) -> str:
    """How long ago a proposal was first written: whole days, or hours under a day. The
    server answers the time in UTC with no offset; `-` for one this build cannot read."""
    try:
        created = datetime.fromisoformat(str(created_at))
    except ValueError:
        return "-"
    if created.tzinfo is None:
        created = created.replace(tzinfo=UTC)
    hours = max(0, int(time.time() - created.timestamp()) // 3600)
    return f"{hours // 24}d" if hours >= 24 else f"{hours}h"


def _graded(row: Mapping[str, Any]) -> str:
    return f"{row.get('graded_passes', 0)} pass, {row.get('graded_fails', 0)} fail"


def _graded_lines(row: Mapping[str, Any]) -> list[str]:
    """The graded runs of one proposal, with which runs they are. An answer that carries
    `graded_set_aside` counts the runs of the proposal's current text, and names the
    earlier ones when there are any; one without it, from a server a release behind,
    counts every run that named the key."""
    set_aside = row.get("graded_set_aside")
    if not isinstance(set_aside, int):
        which = "runs that relied on this key, not on this exact text"
        return [f"  graded runs     {_graded(row)} ({which})"]
    lines = [f"  graded runs     {_graded(row)} (runs that started after this text was written)"]
    if set_aside > 0:
        runs = "graded run" if set_aside == 1 else "graded runs"
        lines.append(f"  set aside       {set_aside} {runs} that started before this text")
    return lines


def _mapping(value: object) -> Mapping[str, Any]:
    """`value` when the answer holds an object there, else an empty one."""
    return value if isinstance(value, Mapping) else {}


def _checks(row: Mapping[str, Any]) -> Mapping[str, Any]:
    """The row's `checks`, the suite that covers its key; empty when the answer lists none."""
    return _mapping(row.get("checks"))


def _source(row: Mapping[str, Any]) -> list[str]:
    """The line for the source the proposal's writer stated, as the server answers it:
    the kind, the ids when the caller can read them, the state and the row's class. No
    line for an answer with no `source`."""
    source = _mapping(row.get("source"))
    if not source:
        return []
    stamped = f"; class {_line(source['source_class'])}" if source.get("source_class") else ""
    state = source.get("state") or ""
    if state == "not_recorded":
        return [f"  source          not recorded{stamped}"]
    refs = ", ".join(_line(ref) for ref in source.get("refs") or [])
    named = f"{_line(source.get('kind'))} {refs}".rstrip()
    return [f"  source          {named} ({_line(state) if state else 'not checked'}){stamped}"]


def _same_text(row: Mapping[str, Any]) -> list[str]:
    """The line for the other keys whose pending proposal holds the same text, with
    their total when the server counted more than it listed. No line for a row with
    none, and for an answer without the field."""
    total = row.get("same_text_total") or 0
    if not isinstance(total, int) or total <= 0:
        return []
    keys = [_line(key) for key in row.get("same_text_keys") or []]
    more = f" ({total} keys)" if total > len(keys) else ""
    return [f"  same text       also proposed under {', '.join(keys)}{more}"]


def _copied(row: Mapping[str, Any]) -> list[str]:
    """The line for where a copy rule's run copied the proposal's text from: the
    namespace, then the rule and its revision, which the server answers as
    `<rule_id>@<revision>`. No line unless the answer names both."""
    rule = str(row.get("copy_rule") or "")
    at = rule.rfind("@")
    if not row.get("copied_from") or at < 1:
        return []
    source = f"{_line(row['copied_from'])} by copy rule {_line(rule[:at])}"
    return [f"  copied from     {source}, revision {_line(rule[at + 1 :])}"]


def _said(row: Mapping[str, Any]) -> list[str]:
    """The lines under the label of a session memory: who said it, unless the label
    names them (`said=assistant`), how many times it was said when more than once, and
    that the expiry rule drops it within 3 days, which the server marks on a listing of
    the caller's own that names the time of the last offer."""
    lines = []
    if row.get("said_by") and "said=" not in str(row.get("label") or ""):
        lines.append(f"  said by         {_line(row['said_by'])}")
    if _count(row.get("seen_count")) >= 2:
        lines.append(f"  times said      {_count(row['seen_count'])}")
    if row.get("expiring"):
        lines.append("  expires         dropped within 3 days unless it is decided")
    return lines


def _source_mark(row: Mapping[str, Any]) -> str:
    """`unavailable` for a proposal whose stated source cannot be read, else `-`."""
    return "unavailable" if _mapping(row.get("source")).get("state") == "unavailable" else "-"


# How many of the rows a proposal contradicted `show` names; the rest are counted.
_CONTRADICTED_SHOWN = 5
# Why a keep leaves a row it names beside it: no keep supersedes a pinned, locked or
# definition row, so the row stays and is flagged as a conflict.
_BY_EDIT = "beside it, flagged: pinned, locked or a definition"


def _rows(n: int) -> str:
    return "1 row" if n == 1 else f"{n} rows"


def _replaced(row: Mapping[str, Any]) -> list[str]:
    """The lines of `show` for what keeping the proposal does to its writer's rows under
    its base key, as `replaces` names them (a session memory in a namespace that is the
    caller's own): how many `replaces_total` counts, then one line per named row with
    what the keep does to it, its id and its text (`a sensitive memory` for a row whose
    text is not served), and how many more. No line for a row that names none."""
    named = [_mapping(replaced) for replaced in row.get("replaces") or []]
    if not named:
        return []
    total = row.get("replaces_total")
    total = total if isinstance(total, int) and total > len(named) else len(named)
    lines = [f"  keeping         {_rows(total)} under its base key"]
    for replaced in named:
        memory_id = _line(replaced.get("memory_id"))
        preview = replaced.get("value_preview")
        text = f'"{_line(preview)}"' if preview else "a sensitive memory"
        if replaced.get("by_edit"):
            lines.append(f"    leaves {memory_id} {text} {_BY_EDIT}")
        else:
            lines.append(f"    replaces {memory_id} {text}")
    if total > len(named):
        lines.append(f"    and {total - len(named)} more")
    return lines


def _contradicted(row: Mapping[str, Any], session: Sequence[str]) -> list[str]:
    """The lines of `show` for the rows accepting the proposal flags as contradicted: how
    many (the server's `flagged_total`; an answer without it, from a server a release
    behind, counts the ids), then the first five ids and the command that reads one,
    with the options of `session`. The ids are those of `conflict_with` a keep does not
    supersede and the rows a keep leaves beside it (`replaces` names both).
    `conflict_with` keeps every id recorded on trial, among them a row retired since and
    a replaced row `replaces` does not name, so ids that are not as many as the count
    are not named. No line when the count is 0."""
    named = [_mapping(replaced) for replaced in row.get("replaces") or []]
    superseded = {str(r.get("memory_id")) for r in named if not r.get("by_edit")}
    recorded = [str(i) for i in row.get("conflict_with") or [] if str(i) not in superseded]
    beside = [str(r.get("memory_id")) for r in named if r.get("by_edit")]
    stored = list(dict.fromkeys([*recorded, *beside]))
    ids = [_line(i) for i in stored]
    flagged = row.get("flagged_total")
    count = flagged if isinstance(flagged, int) else len(ids)
    if count <= 0:
        return []
    if len(ids) != count:
        # The answer counts the flagged rows and does not say which recorded ids they are.
        return [f"  contradicts     {_rows(count)}"]
    shown = ids[:_CONTRADICTED_SHOWN]
    more = count - len(shown)
    return [
        f"  contradicts     {_rows(count)}: {', '.join(shown)}"
        + (f" and {more} more" if more > 0 else ""),
        # The id as stored: the printer quotes and escapes it.
        "    read one with: "
        + printed_command(["loom", "call", GET_OP, f"memory_id={stored[0]}"], session),
    ]


# The verdicts of a citation check, in the order they are printed.
_VERDICTS = ("found", "not_in_cited_revision", "unchecked")


def _citation_counts(row: Mapping[str, Any]) -> str:
    """The row's citations by verdict, a verdict at 0 left out: `-` for a row whose
    answer carries no `citation_check`, and `not checked` for a proposal no check read,
    which holds no count, and for a check that counted nothing."""
    check = row.get("citation_check")
    if not isinstance(check, Mapping):
        return "-"
    counts = _mapping(check.get("verdict_counts")) if check.get("checked") else {}
    held = [f"{_line(counts[verdict])} {verdict}" for verdict in _VERDICTS if counts.get(verdict)]
    return ", ".join(held) or "not checked"


def _cited(document: Mapping[str, Any], namespace: object) -> str:
    """The line of one cited document: its key and revision, its namespace when that is
    not `namespace`, the verdict of the quotes checked with its reason, and how many of
    its quotes were not found when the proposal was written. The server counts those
    under `not_in_cited_revision` and leaves them out of the document's verdict."""
    held = document.get("namespace")
    where = f" in namespace {_line(held)}" if held and held != namespace else ""
    reason = f" ({_line(document['reason'])})" if document.get("reason") else ""
    missed = (
        f", {_line(document['missed'])} not_in_cited_revision" if document.get("missed") else ""
    )
    return (
        f"    {_line(document.get('key'))} @{_line(document.get('revision'))}{where}"
        f"  {_line(document.get('verdict'))}{reason}{missed}"
    )


def _citations(row: Mapping[str, Any], namespace: object) -> list[str]:
    """The lines of `show` for the row's `citation_check`: the counts with each reason
    that occurred, one line per cited document the server named, and the server's note.
    `namespace` is the one that holds the proposal. No line for a row whose answer
    carries no check."""
    check = row.get("citation_check")
    if not isinstance(check, Mapping):
        return []
    why = [f"{_line(code)} {_line(n)}" for code, n in _mapping(check.get("reason_counts")).items()]
    # A proposal no check read holds no reason counts: the check's own reason says why.
    if not check.get("checked") and check.get("reason"):
        why = [_line(check["reason"])]
    lines = [f"  citations       {_citation_counts(row)}" + (f" ({', '.join(why)})" if why else "")]
    lines += [
        _cited(document, namespace) for document in map(_mapping, check.get("documents") or [])
    ]
    if check.get("note"):
        lines.append(f"  note            {_line(check['note'])}")
    return lines


def _evidence(row: Mapping[str, Any], namespace: object, session: Sequence[str]) -> list[str]:
    """The lines of `show` for what the server answered beside the counts: its advice
    with each reason, the proposal's citations as the server checked them for this
    caller, what keeping it replaces, the rows accepting it flags as contradicted, and
    the checks. `namespace` is the one that holds the proposal, and `session` the
    options a printed command carries."""
    lines = [f"  advice          {_line(row.get('advice') or '-')}"]
    lines += [f"    {_titled(reason)}" for reason in row.get("advice_reasons") or []]
    lines += _citations(row, namespace)
    lines += _replaced(row)
    lines += _contradicted(row, session)
    checks = _checks(row)
    if not checks:
        return [*lines, "  checks          -"]
    counts = ", ".join(
        f"{_line(checks.get(outcome, 0))} {outcome}"
        for outcome in ("passed", "failed", "unavailable")
    )
    required = "; required" if checks.get("required") else ""
    return [
        *lines,
        f"  checks          {_line(checks.get('suite'))} revision {_line(checks.get('revision'))}"
        f": {_line(checks.get('state'))}; {counts}{required}",
    ]


def _listed(answer: Mapping[str, Any]) -> list[Mapping[str, Any]]:
    """The proposals of one answer."""
    return [r for r in answer.get("proposals") or [] if isinstance(r, Mapping)]


def _row_lines(rows: list[Mapping[str, Any]]) -> list[str]:
    """One line per proposal: key, proposer, age, graded runs, the server's advice, the
    citations by verdict, the state of the suite's checks, whether the stated source
    cannot be read and the listed hash."""
    cells = [
        (
            _line(r.get("memory_key")),
            _line(r.get("actor") or "-"),
            _age(r.get("created_at")),
            _graded(r),
            _line(r.get("advice") or "-"),
            _citation_counts(r),
            _line(_checks(r).get("state") or "-"),
            _source_mark(r),
            _line(r.get("content_sha256") or ""),
        )
        for r in rows
    ]
    widths = [max(len(row[column]) for row in cells) for column in range(9)]
    return [
        "  ".join(cell.ljust(width) for cell, width in zip(row, widths, strict=True)).rstrip()
        for row in cells
    ]


def render_list(answer: Mapping[str, Any], *, ready: bool = False) -> str:
    """The listing of one answer: a line per proposal, how many are pending, and when
    the answer carries a cursor the line that names it. A listing asked for the `ready`
    proposals counts the ones it lists: the answer's `total` counts every pending
    proposal, ready or not."""
    rows = _listed(answer)
    cursor = answer.get("next_cursor") or ""
    more = (
        [f"More: --cursor {_line(cursor)} lists the next page, --all lists every page."]
        if cursor
        else []
    )
    if not rows:
        return "\n".join(["No proposal is ready." if ready else "No pending proposals.", *more])
    total = answer.get("total", 0)
    count = f"{total}" if len(rows) == total else f"{len(rows)} of {total}"
    counted = f"{len(rows)} ready" if ready else f"{count} pending"
    return "\n".join([*_row_lines(rows), counted, *more])


def render_count(answer: Mapping[str, Any], body: Mapping[str, Any]) -> str:
    """The answer of a count asked with `body`: how many pending proposals match. A
    count of the caller's session memories says so, and adds the count the body asked
    for with `offered_before`, the one it asked for with `corrected`, and how old an
    offered session memory is when it is dropped. A server that names `mine` in
    `ignored_args` counted every pending proposal: its answer is printed as that."""
    pending = f"{_count(answer.get('total'))} pending"
    if not body.get("mine") or "mine" in (answer.get("ignored_args") or ()):
        return pending
    lines = [f"{pending}, waiting for your review"]
    if body.get("offered_before"):
        lines.append(f"  {_count(answer.get('expiring_3d'))} dropped within 3 days unless decided")
    if body.get("corrected"):
        lines.append(f"  {_count(answer.get('corrected_7d'))} deleted in the last 7 days")
    days = _count(answer.get("capture_ttl_days"))
    if days > 0:
        lines.append(
            "A session memory is dropped once it has been offered to you for review and is "
            f"{_plural(days, 'day')} old."
        )
    return "\n".join(lines)


def render_show(
    row: Mapping[str, Any], read: Mapping[str, Any], session: Sequence[str] = ()
) -> str:
    """One proposal: who proposed it, where a copy came from and when it was proposed,
    its label, who said it, how often and that it expires, the source its writer stated,
    the other keys that hold its text, its graded runs and which runs they are, the
    server's advice, citation check, what keeping it replaces, contradictions and
    checks, and the hash of this read, then the value whole. A value that is not text
    is printed as JSON. `session` is the `--org`, `--server` and `--profile` a printed
    command carries."""
    value = read.get("value")
    text = value if isinstance(value, str) else json.dumps(value, indent=2, ensure_ascii=False)
    label = [f"  label           {_line(row['label'])}"] if row.get("label") else []
    head = [
        _line(row.get("memory_key")),
        f"  proposer        {_line(row.get('actor') or '-')}",
        *_copied(row),
        f"  proposed        {_line(row.get('created_at'))} ({_age(row.get('created_at'))} ago)",
        *label,
        *_said(row),
        *_source(row),
        *_same_text(row),
        *_graded_lines(row),
        *_evidence(row, read.get("namespace"), session),
        f"  content_sha256  {_line(read.get('content_sha256') or '-')}",
        "",
    ]
    return "\n".join(head) + "\n" + _text(text)


def _citation_note(result: Mapping[str, Any]) -> str:
    """What the `citation_check` of an accepted key adds to its line: how many of its
    citations were not found in the cited revision, of every citation the check counted,
    or that the check did not run and why. "" for a key that carries no check and for
    one whose citations were all found or unchecked. Silence on a check that did not run
    would read as every citation found."""
    check = result.get("citation_check")
    if not isinstance(check, Mapping):
        return ""
    if not check.get("checked"):
        why = f": {_line(check['reason'])}" if check.get("reason") else ""
        return f"citations not checked{why}"
    counts = _mapping(check.get("verdict_counts"))
    missing = _count(counts.get("not_in_cited_revision"))
    if missing <= 0:
        return ""
    total = sum(_count(counts.get(verdict)) for verdict in _VERDICTS)
    return f"{missing} of {total} citations not found in the cited revision"


def render_decided(
    decision: str, named: list[tuple[str, str]], results: list[dict[str, Any]]
) -> str:
    """How many of the keys named were decided, then one line per answered key: its
    status when decided, with what its citation check found, else its code and the
    server's reason."""
    lines = [f"{decision}: {sum(bool(r.get('decided')) for r in results)} of {len(named)} decided"]
    for r in results:
        word = (r.get("status") or "decided") if r.get("decided") else r.get("code") or "undecided"
        note = _line(r["reason"]) if r.get("reason") else _citation_note(r)
        why = f" ({note})" if note else ""
        lines.append(f"  {_line(word)}{why}: {_line(r.get('memory_key'))}")
    return "\n".join(lines)


def _scope(args: argparse.Namespace) -> dict[str, Any]:
    """The scope the flags name: the namespace, and the org when `--org` was given. A
    body built over it refuses a token that names either, so no token names another
    scope than a flag does."""
    return {"namespace": args.namespace, **({"org": args.org} if args.org else {})}


# The page `--all` asks for without `--limit`: the operation's largest. Each page costs
# one read of the queue up to the server's scan cap, so fewer pages cost less.
_ALL_PAGE = 500


# A count is one exact number of the whole queue: the server refuses it with `only` or
# a cursor, and `--all` would page it.
_COUNT_ALONE = (
    "a count takes no --ready, --cursor or --all: it counts every pending proposal that "
    "matches --key, --prefix, --tag and --mine"
)


def _list_body(args: argparse.Namespace) -> dict[str, Any]:
    """The body `list` sends: the scope, each field whose flag was given and the field
    tokens, then under `--all` the page size when nothing names one. Raises `FieldError`
    for a field set by a flag and by a token, and for a count combined with a page."""
    flags = {
        "memory_keys": args.key,
        "prefix": args.prefix,
        "tags": args.tag,
        "only": "ready" if args.ready else None,
        "order": args.order,
        "limit": args.limit,
        "cursor": args.cursor,
        "count_only": args.count or None,
        "mine": args.mine or None,
    }
    given = {name: value for name, value in flags.items() if value is not None}
    body = with_flags({**_scope(args), **given}, args.token_fields)
    if body.get("count_only") and (body.get("only") or body.get("cursor") or args.all):
        raise FieldError(_COUNT_ALONE)
    if args.all:
        body.setdefault("limit", _ALL_PAGE)
    return body


async def _list(args: argparse.Namespace, base_url: str | None) -> int:
    """`list`: a count, one page, or with `--all` every page until an answer carries no
    cursor. An answer that names the cursor sent in `ignored_args` came from a server
    that read its first page again: nothing of it is printed and the list is cut there."""
    try:
        body = _list_body(args)
    except FieldError as e:
        print(f"loom proposals list: {e}", file=sys.stderr)
        return 2
    pages: list[dict[str, Any]] = []
    cut = False
    async with _session(args, base_url) as agent:
        while True:
            answer: dict[str, Any] = await agent.call(LIST_OP, body)
            cut = "cursor" in body and "cursor" in (answer.get("ignored_args") or ())
            if cut:
                break
            pages.append(answer)
            if args.all and args.json:
                print(json.dumps(answer, separators=(",", ":"), default=str))
            if not args.all or not answer.get("next_cursor"):
                break
            body["cursor"] = answer["next_cursor"]
    rows = [row for page in pages for row in _listed(page)]
    if cut:
        if rows and not args.json:
            print("\n".join(_row_lines(rows)))
        print(
            "loom proposals list: a server a release behind ignored the cursor; "
            f"the list is cut after {len(rows)} proposals",
            file=sys.stderr,
        )
        return 1
    if args.json:
        if not args.all:
            print(json.dumps(answer, indent=2, default=str))
        return 0
    ready = body.get("only") == "ready"
    if body.get("count_only"):
        print(render_count(answer, body))
    elif args.all:
        print(render_list({"proposals": rows, "total": len(rows)}, ready=ready))
    else:
        print(render_list(answer, ready=ready))
    print_notes(*pages)
    return 0


async def _show(args: argparse.Namespace, base_url: str | None) -> int:
    """Print each pending proposal under the key from a read of its whole value, under
    the server's `legend` when a printed proposal carries a label; with `--json`, each
    as its listed row and its read, in one array. The listing is asked with the field
    tokens too, which can filter the key's proposals out."""
    try:
        body = with_flags({**_scope(args), "memory_keys": [args.key]}, args.token_fields)
    except FieldError as e:
        print(f"loom proposals show: {e}", file=sys.stderr)
        return 2
    async with _session(args, base_url) as agent:
        listed = await agent.call(LIST_OP, body)
        rows = [r for r in listed.get("proposals") or [] if r.get("memory_key") == args.key]
        # Each row is read in the org the listing named.
        org = {"org": body["org"]} if "org" in body else {}
        reads = [await agent.call(GET_OP, {"memory_id": r.get("memory_id"), **org}) for r in rows]
    found = [(row, read) for row, read in zip(rows, reads, strict=True) if read.get("found")]
    if found and args.json:
        both = [{"proposal": row, "read": read} for row, read in found]
        print(json.dumps(both, indent=2, default=str))
    elif found:
        # A printed command reads in the org the listing named.
        session = session_words(args, org=body.get("org"))
        shown = [render_show(row, read, session) for row, read in found]
        legend = listed.get("legend")
        if legend and any(row.get("label") for row, _ in found):
            # Once, above the proposals: it explains every label they carry.
            shown.insert(0, _line(legend))
        print("\n\n".join(shown))
    # The array holds each read with what it is missing, and nothing of the listing.
    print_notes(listed, *([] if args.json else reads))
    if not rows:
        filtered = " and matches the fields given" if args.token_fields else ""
        print(f"loom proposals show: no pending proposal holds this key{filtered}", file=sys.stderr)
    elif len(found) < len(rows):
        print("loom proposals show: the proposal could not be read; list it again", file=sys.stderr)
    return 0 if rows and len(found) == len(rows) else 1


def _named(args: argparse.Namespace) -> list[tuple[str, str]]:
    """Each key to decide with the hash given for it, in the order given: the one of the
    command line, or the lines of the batch file, read whole. Raises ValueError for a
    key with no hash, a line that is not an object with both, and a key named twice."""
    if args.batch is None:
        if not args.key or not args.sha256:
            read = f"{_READ_HASH} (`loom proposals show` prints it)"
            held = _REJECTED_HASH if args.action == "reopen" else read
            raise ValueError(f"name a KEY with --sha256, {held}, or a batch with --from")
        return [(args.key, args.sha256)]
    if args.key or args.sha256:
        raise ValueError("--from takes its keys and hashes from the file: name no KEY or --sha256")
    text = sys.stdin.read() if args.batch == "-" else Path(args.batch).read_text(encoding="utf-8")
    named: dict[str, str] = {}
    # A line ends at a line feed only: JSON takes U+0085, U+2028 and U+2029, where
    # `str.splitlines` also breaks, unescaped inside a key.
    for number, line in enumerate(text.split("\n"), start=1):
        if not line.strip():
            continue
        try:
            entry = json.loads(line)
        except ValueError:
            entry = None
        key, sha256 = (
            (entry.get("key"), entry.get("sha256")) if isinstance(entry, dict) else ("", "")
        )
        if not (isinstance(key, str) and key and isinstance(sha256, str) and sha256):
            raise ValueError(f"line {number} is not a JSON object with key and sha256")
        if key in named:
            raise ValueError(f"line {number} names a key an earlier line names")
        named[key] = sha256
    return list(named.items())


async def _send(
    args: argparse.Namespace, base_url: str | None, body: dict[str, Any]
) -> dict[str, Any]:
    async with _session(args, base_url) as agent:
        answer: dict[str, Any] = await agent.call(DECIDE_OP, body)
        return answer


# What a reopen prints when the server's last release answers it: that release takes
# `accept` and `reject`, and refuses any other decision before it reads a row.
_CANNOT_REOPEN = (
    "loom proposals reopen: this server is a release behind and cannot reopen a proposal "
    "yet; nothing was changed. Try again after the upgrade."
)


def _refuses_the_decision(e: ValidationError) -> bool:
    """Whether the refusal names the call's `decision` among the fields it could not
    read, as a server that does not know the decision sent answers."""
    errors = e.detail.get("errors")
    return isinstance(errors, list) and any(
        isinstance(error, Mapping) and list(error.get("loc") or [])[:1] == ["decision"]
        for error in errors
    )


def _decide(args: argparse.Namespace, base_url: str | None) -> int:
    """`accept`, `reject` and `reopen`: what would be sent, or with `--apply` the
    decision."""
    try:
        named = _named(args)
    except (ValueError, OSError) as e:
        print(f"loom proposals {args.action}: {e}", file=sys.stderr)
        return 2
    # One call for every key named, in the order given.
    body: dict[str, Any] = {
        "memory_keys": [key for key, _ in named],
        "decision": args.action,
        "approved_sha256": dict(named),
    }
    if getattr(args, "reason", None):
        body["reason"] = args.reason
    if args.dry_run:
        if args.json:
            # The hint goes to stderr, so stdout holds the JSON alone.
            print(json.dumps(body, indent=2))
            print(APPLY_HINT, file=sys.stderr)
        else:
            would = [f"would {args.action} {_line(key)}  {_line(sha256)}" for key, sha256 in named]
            print("\n".join([*would, APPLY_HINT]))
        return 0
    try:
        answer = asyncio.run(_send(args, base_url, body))
    except ValidationError as e:
        if args.action != "reopen" or not _refuses_the_decision(e):
            raise
        print(_CANNOT_REOPEN, file=sys.stderr)
        return 1
    results = [r for r in answer.get("results") or [] if isinstance(r, dict)]
    if args.json:
        print(json.dumps(answer, indent=2))
    else:
        print(render_decided(args.action, named, results))
        print_notes(answer)
    decided = {r.get("memory_key") for r in results if r.get("decided")}
    return 0 if decided.issuperset(key for key, _ in named) else 1


def _rule_line(stored: Mapping[str, Any]) -> str:
    """The line for the rule a namespace's row holds: `off` for a row that serves none,
    and a word this command does not set as it is stored, which the server reads as on."""
    word = str(stored.get("review_policy") or "off")
    reads = "" if word in REVIEW_POLICIES else " (reads as on)"
    return f"review policy: {_line(word)}{reads}"


async def _review_policy(args: argparse.Namespace, base_url: str | None) -> int:
    """`review-policy`: the stored rule with who it covers, or with a value the
    `namespace.register` row that sets it: the stored owner and tags, which a register
    replaces, and the rule. The row is sent unless the run is a dry run. Exit 1 when the
    answer of the write names the rule among the fields the server did not apply."""
    answer: dict[str, Any] | None = None
    async with _session(args, base_url) as agent:
        stored: dict[str, Any] = await agent.call(NAMESPACE_GET_OP, {})
        if not stored.get("found"):
            raise ValueError(f"namespace {_line(args.namespace)} is not registered")
        if args.value is None:
            if args.json:
                # The answer holds its own notes.
                print(json.dumps(stored, indent=2, default=str))
            else:
                print(f"{_rule_line(stored)}\n{REVIEW_COVERS}")
                print_notes(stored)
            return 0
        row = {
            "org": agent.org,
            "namespace": args.namespace,
            "owner_email": stored["owner_email"],
            "tags": list(stored.get("tags") or []),
            "review_policy": args.value,
        }
        if not args.dry_run:
            # One attempt: a refusal during a rollout names a wait of its own, and is
            # printed at once.
            answer = await agent.call(REGISTER_OP, row, retry={"max_attempts": 1})
    # A rule the answer names as ignored was not applied by the server.
    applied = "review_policy" not in _entries(answer, "ignored_args")
    if args.json:
        print(json.dumps(row, indent=2))
        if args.dry_run:
            # The hint goes to stderr, so stdout holds the JSON alone.
            print(APPLY_HINT, file=sys.stderr)
    elif args.dry_run:
        width = max(map(len, row))
        sent = [
            f"  {name.ljust(width)}  "
            f"{_line(value if isinstance(value, str) else json.dumps(value))}"
            for name, value in row.items()
        ]
        print("\n".join([f"would send {REGISTER_OP}", *sent, APPLY_HINT]))
    elif applied:
        # The line states the stored rule, and a rule that was not applied is not stored.
        print(f"review policy: {args.value}")
    # Standard output is the row or the line and never the write's answer, so its notes
    # follow in both modes.
    print_notes(answer)
    return 0 if applied else 1


def run(args: argparse.Namespace, base_url: str | None) -> int:
    """Run `loom proposals <action>`; a request that fails raises, as every command's does."""
    if args.action == "list":
        return asyncio.run(_list(args, base_url))
    if args.action == "show":
        return asyncio.run(_show(args, base_url))
    if args.action == "review-policy":
        return asyncio.run(_review_policy(args, base_url))
    return _decide(args, base_url)
