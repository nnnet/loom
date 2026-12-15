"""`loom holds`: a namespace's legal holds.

  loom holds place --namespace eng --reason "Matter 2026-14" --source weekly-planning [--document ADDRESS]... [--dry-run]
  loom holds update H-7 --namespace eng [--add-source N]... [--remove-source N]... [--add-document ADDRESS]... [--remove-document ADDRESS]... [--reason "..."] [--dry-run] [--confirm H-7 --preview-sha256 H]
  loom holds release H-7 --namespace eng [--dry-run] [--confirm H-7 --preview-sha256 H]
  loom holds show H-7 --namespace eng [--documents] [--waiting] [--if-removed-source N]... [--if-removed-document ADDRESS]... [--limit N] [--cursor C]
  loom holds list --namespace eng [--all-namespaces] [--include-released] [--limit N] [--cursor C]

A legal hold keeps a source's documents, or named documents, from being deleted or moved
until a namespace admin releases it. Releasing it, or removing a target, lets deletions and
erasures that waited start within 15 minutes, and they cannot be undone. When something
waits, --dry-run prints what would run and the exact command that applies it, with the hold
id and the preview's hash; at a terminal the command previews and asks for the hold id
instead. When nothing waits, update and release apply at once. show --waiting lists the
documents whose deletion or erasure waits on a hold, and with --if-removed-source or
--if-removed-document, those that removing these targets lets go.
The sources a hold can name, and adding one, are the server CLI's `loom knowledge source`
(`loom knowledge source list --namespace eng`).
--json prints the operation's answer on stdout and every other line (a preview, the
prompt) on stderr. Exit 0 on success, 1 when the server refuses or a change needs a
confirmation, 2 on a usage error.
"""  # noqa: E501 — the usage lines are the commands as typed

from __future__ import annotations

import argparse
import asyncio
import contextlib
import json
import sys
from collections.abc import Mapping, Sequence
from datetime import datetime
from types import MappingProxyType
from typing import Any, Final, TextIO

from loom import cli_output
from loom.cli_curator import _line, _session, _session_options
from loom.errors import LoomError

OPS: Final[Mapping[str, str]] = MappingProxyType(
    {
        "place": "knowledge.legal_hold.place",
        "update": "knowledge.legal_hold.update",
        "release": "knowledge.legal_hold.release",
        "show": "knowledge.legal_hold.get",
        "list": "knowledge.legal_hold.list",
    }
)

# The words every surface prints for why a document was or will be deleted, by cause: the
# server's `hold_causes` literals, kept equal by tests/unit/test_hold_cause_words.py.
CAUSE_WORDS: Final[Mapping[str, str]] = MappingProxyType(
    {
        "retention": "retention passed",
        "store_deleted": "deleted at {store}",
        "rule": "matched an exclusion rule",
        "channel_change": "channel changed",
        "optout": "opted out",
        "erasure": "erased",
        "source_retired": "source retired",
        "store_retired": "gone from {store}",
        "copy_expired": "copy expired",
    }
)
STORE_NAMES: Final[Mapping[str, str]] = MappingProxyType(
    {
        "recording": "Zoom",
        "slack": "Slack",
        "gdrive": "Google Drive",
        "notion": "Notion",
        "linear": "Linear",
    }
)
# The causes whose released documents stay restorable for 89 days.
RESTORE_WINDOW_CAUSES: Final = ("source_retired", "store_retired")
# What follows "deleted for good", for the privacy causes.
CAUSE_BY: Final[Mapping[str, str]] = MappingProxyType(
    {
        "retention": "by the source's retention",
        "store_deleted": "after deletion at {store}",
        "rule": "by an exclusion rule",
        "channel_change": "after a Slack channel change",
        "optout": "by the opt-out reaction",
        "erasure": "by an erasure",
    }
)

_PAIRED = "--confirm and --preview-sha256 go together; take both from --dry-run"
_OFF_TERMINAL = "Nothing was changed. Preview with --dry-run, then run the command it prints."
_STALE = (
    "What this change lets run changed since the preview. Nothing was changed. "
    "Preview again with --dry-run."
)
_PARTIAL = "Restricted namespaces and collections you aren't a member of are not listed."


def cause_words(cause: str, kind: str = "") -> str:
    """The words for `cause`; an unknown cause reads as itself, and `{store}` as the
    store `kind` names, else "the source"."""
    return CAUSE_WORDS.get(cause, cause).replace("{store}", STORE_NAMES.get(kind, "the source"))


def cause_by(cause: str, kind: str = "") -> str:
    """What follows "deleted for good" for `cause`; an unknown cause reads "for privacy"."""
    return CAUSE_BY.get(cause, "for privacy").replace(
        "{store}", STORE_NAMES.get(kind, "the source")
    )


class _Given(argparse.Action):
    """Store the value as `append` or `store` would, and record the flag and its value in
    the order typed: a dry run prints the command that applies it, as given."""

    def __call__(
        self,
        parser: argparse.ArgumentParser,
        namespace: argparse.Namespace,
        values: Any,
        option_string: str | None = None,
    ) -> None:
        if self.nargs == 0:
            setattr(namespace, self.dest, True)
        elif self.default == []:
            setattr(namespace, self.dest, [*getattr(namespace, self.dest, []), values])
        else:
            setattr(namespace, self.dest, values)
        given = list(getattr(namespace, "given", None) or [])
        given.append((option_string or "", None if self.nargs == 0 else str(values)))
        namespace.given = given


def _flag(p: argparse.ArgumentParser, *names: str, **kwargs: Any) -> None:
    if kwargs.pop("switch", False):
        kwargs.update(nargs=0, default=False)
    p.add_argument(*names, action=_Given, **kwargs)


def _common(p: argparse.ArgumentParser) -> None:
    _flag(p, "--namespace", required=True, help="the namespace of the holds")
    p.add_argument("--json", action="store_true", help="print the operation's answer")
    _session_options(p)


def _confirm_flags(p: argparse.ArgumentParser, what: str) -> None:
    _flag(p, "--confirm", metavar="H-N", help=f"the hold id, when {what}")
    _flag(
        p,
        "--preview-sha256",
        metavar="H",
        help="the hash --dry-run printed, all 64 characters",
    )


def add_parser(sub: Any) -> None:
    p = sub.add_parser(
        "holds",
        help="a namespace's legal holds",
        description=__doc__,
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    cmds = p.add_subparsers(dest="holds_cmd", required=True)

    place = cmds.add_parser("place", help="place a legal hold over sources and documents")
    _common(place)
    _flag(
        place,
        "--reason",
        required=True,
        help="the matter, 1-500 characters (shown to namespace admins only)",
    )
    _flag(
        place,
        "--source",
        metavar="NAME",
        default=[],
        help="hold every document of this source (repeatable)",
    )
    _flag(
        place,
        "--document",
        metavar="ADDRESS",
        default=[],
        help="hold this document, by its address (repeatable)",
    )
    _flag(place, "--dry-run", switch=True, help="print what it would cover; change nothing")

    update = cmds.add_parser("update", help="add or remove targets, or change the matter")
    update.add_argument("hold_id", metavar="H-N", help="the hold")
    _common(update)
    for flag, what in (
        ("--add-source", "add this source (repeatable)"),
        ("--remove-source", "remove this source (repeatable)"),
        ("--add-document", "add this document, by its address (repeatable)"),
        ("--remove-document", "remove this document, by its address (repeatable)"),
    ):
        metavar = "ADDRESS" if flag.endswith("document") else "NAME"
        _flag(update, flag, metavar=metavar, default=[], help=what)
    _flag(update, "--reason", help="the new matter, 1-500 characters")
    _flag(update, "--dry-run", switch=True, help="print what the change lets run; change nothing")
    _confirm_flags(update, "a removal lets deletions or erasures run")

    release = cmds.add_parser("release", help="release a legal hold")
    release.add_argument("hold_id", metavar="H-N", help="the hold")
    _common(release)
    _flag(release, "--dry-run", switch=True, help="print what the release lets run; change nothing")
    _confirm_flags(release, "anything would run")

    show = cmds.add_parser("show", help="one hold, and its documents with --documents")
    show.add_argument("hold_id", metavar="H-N", help="the hold")
    _common(show)
    _flag(show, "--documents", switch=True, help="list the documents the hold covers")
    _flag(
        show,
        "--waiting",
        switch=True,
        help="only documents whose deletion or erasure waits on a legal hold (implies --documents)",
    )
    _flag(
        show,
        "--if-removed-source",
        metavar="NAME",
        default=[],
        help="list what removing this source from the hold lets go (repeatable)",
    )
    _flag(
        show,
        "--if-removed-document",
        metavar="ADDRESS",
        default=[],
        help="list what removing this document from the hold lets go (repeatable)",
    )
    _flag(show, "--limit", type=int, metavar="N", default=100, help="documents per page (1-500)")
    _flag(show, "--cursor", metavar="C", help="the next page, as the last one printed it")

    listing = cmds.add_parser("list", help="the namespace's legal holds")
    _common(listing)
    _flag(
        listing,
        "--all-namespaces",
        switch=True,
        help="every namespace of the org (org admins)",
    )
    _flag(listing, "--include-released", switch=True, help="list released holds too")
    _flag(listing, "--limit", type=int, metavar="N", default=50, help="holds per page (1-200)")
    _flag(listing, "--cursor", metavar="C", help="the next page, as the last one printed it")


# ---------------------------------------------------------------- rendering


def apply_command(args: argparse.Namespace, would_run: Mapping[str, Any] | None = None) -> str:
    """The command that applies a dry run: the arguments as given, in the order given,
    without --dry-run (and without a confirm or hash sent with it); with
    `--confirm H-N --preview-sha256 <hash>` when the preview lets something run. A
    typed value is printed as typed, so the command sends what the dry run previewed;
    the hash is the answer's text, which the printer quotes and escapes."""
    words = _typed(args, leave_out=("--dry-run", "--confirm", "--preview-sha256"))
    digest = str((would_run or {}).get("preview_sha256") or "")
    after: list[str] = []
    if digest:
        after += cli_output.option("--confirm", hold_label(args))
        after += cli_output.option("--preview-sha256", digest)
    return cli_output.typed_command(words, cli_output.session_words(args), after)


def _next_page(args: argparse.Namespace, cursor: object) -> str:
    """The command that prints the next page: the arguments as given, with `cursor`,
    the answer's text, quoted and escaped."""
    words = _typed(args, leave_out=("--cursor",))
    after = cli_output.option("--cursor", str(cursor))
    return cli_output.typed_command(words, cli_output.session_words(args), after)


def _typed(args: argparse.Namespace, *, leave_out: Sequence[str]) -> list[str]:
    """The words of the command as typed, in the order typed, without the flags of
    `leave_out` and the session options, which the printer adds."""
    words = ["loom", "holds", args.holds_cmd]
    if getattr(args, "hold_id", None):
        words.append(args.hold_id)
    for flag, value in getattr(args, "given", None) or []:
        if flag in leave_out:
            continue
        words += [flag] if value is None else cli_output.option(flag, value)
    return words


def hold_label(args: argparse.Namespace) -> str:
    return str(args.hold_id).strip().upper()


def _plural(count: object, noun: str) -> str:
    n = int(count) if isinstance(count, int) else 0
    return f"{n} {noun}" if n == 1 else f"{n} {noun}s"


def _when(value: object) -> str:
    """A time as `2026-11-03 14:12 UTC`; '-' when absent."""
    if not value:
        return "-"
    try:
        at = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
    except ValueError:
        return _line(value)
    return at.strftime("%Y-%m-%d %H:%M UTC")


def _person(actor: object) -> str:
    """An actor without its kind: `human:` and `process:` are dropped."""
    text = str(actor or "")
    for prefix in ("human:", "process:"):
        if text.startswith(prefix):
            return _line(text[len(prefix) :])
    return _line(text or "-")


def _key(target: Mapping[str, Any]) -> str:
    return f"{target.get('kind')}:{target.get('value')}"


def _covered(hold: Mapping[str, Any]) -> dict[str, int]:
    return {
        str(c.get("target")): int(c.get("documents") or 0)
        for c in hold.get("coverage") or []
        if isinstance(c, Mapping)
    }


def _target_text(target: Mapping[str, Any]) -> str:
    value = _line(target.get("value"))
    if target.get("kind") == "source":
        state = target.get("source_state")
        return f"source {value}" + (f" ({_line(state)})" if state else "")
    title = target.get("title")
    return f"document {_line(title)} ({value})" if title else f"document {value}"


def _cover_line(hold: Mapping[str, Any]) -> str:
    """What a hold covers, per source and the documents it names together."""
    covered = _covered(hold)
    parts = []
    named = 0
    for t in hold.get("targets") or []:
        if t.get("kind") == "source":
            parts.append(f"source {_line(t.get('value'))} {covered.get(_key(t), 0)}")
        else:
            named += covered.get(_key(t), 0)
    if named:
        parts.append(f"{_plural(named, 'document')} named")
    return f"{_plural(hold.get('documents', 0), 'document')}: " + "; ".join(parts)


def render_hold(hold: Mapping[str, Any], namespace: str) -> list[str]:
    """`show`'s lines for one hold."""
    state = _line(hold.get("state"))
    head = (
        f"{_line(hold.get('hold_id'))} · {_line(hold.get('namespace') or namespace)} · "
        f"{_line(hold.get('reason') or '-')} · {state} · placed by "
        f"{_person(hold.get('placed_by'))} on {_when(hold.get('placed_at'))}"
    )
    if hold.get("released_at"):
        head += (
            f" · released by {_person(hold.get('released_by'))} on {_when(hold.get('released_at'))}"
        )
    covered = _covered(hold)
    targets = [
        f"{_target_text(t)} · {_plural(covered.get(_key(t), 0), 'document')}"
        for t in hold.get("targets") or []
    ]
    lines = [head]
    if targets:
        lines.append("Targets: " + "; ".join(targets))
    covers = f"Covers {_plural(hold.get('documents', 0), 'document')}"
    if waiting := _waiting(hold.get("deferred_deletions")):
        covers += f" · waiting deletions: {sum(waiting.values())} ({_counts(waiting)})"
    lines.append(covers)
    if erasures := [e for e in hold.get("waiting_erasures") or [] if isinstance(e, Mapping)]:
        lines.append("Waiting erasures: " + "; ".join(_erasure_text(e) for e in erasures))
    return lines


def _erasure_text(erasure: Mapping[str, Any]) -> str:
    """An erasure waiting on the hold: its reference (else its id) and what it waits on."""
    text = f"{_line(erasure.get('reference') or erasure.get('erasure_id'))} ("
    text += _plural(int(erasure.get("documents") or 0), "document")
    if turns := int(erasure.get("turns") or 0):
        text += f", {_plural(turns, 'turn')}"
    return text + ")"


def _waiting(counts: object) -> dict[str, int]:
    """A hold's waiting deletions by cause, without the causes at 0."""
    if not isinstance(counts, Mapping):
        return {}
    return {str(c): int(n) for c, n in counts.items() if isinstance(n, int) and n > 0}


def _kept_clause(would_run: Mapping[str, Any]) -> str:
    kept = [k for k in would_run.get("let_go_kept") or [] if isinstance(k, Mapping)]
    return "".join(
        f"; {_line(k.get('hold_id'))} still preserves {int(k.get('documents') or 0)} of them"
        for k in kept
    )


def _empty(would_run: Mapping[str, Any]) -> bool:
    return not would_run.get("deferred_deletions") and not would_run.get("erasures")


def _counts(counts: Mapping[str, Any]) -> str:
    return ", ".join(f"{cause_words(str(c))} {int(n)}" for c, n in counts.items())


def run_lines(would_run: Mapping[str, Any]) -> list[str]:
    """What a change lets run, one line each; [] when nothing waits."""
    if _empty(would_run):
        return []
    lines = ["It lets this start within 15 minutes:"]
    counts = would_run.get("deferred_deletions") or {}
    total = sum(int(n) for n in counts.values())
    if total:
        lines.append(f"  {_plural(total, 'document')} deleted ({_counts(counts)})")
        restorable = sum(int(counts.get(c, 0)) for c in RESTORE_WINDOW_CAUSES)
        if restorable:
            lines.append(
                f"    {restorable} of them can be restored for 89 days; the other "
                f"{total - restorable} are deleted for good"
            )
    decided = [int(would_run.get(f"decisions_{k}") or 0) for k in ("deleted", "retired", "kept")]
    if any(decided):
        lines.append(
            f"  decisions mined only from them: {decided[0]} deleted, {decided[1]} retired "
            f"(a restore within 14 days brings them back), {decided[2]} kept"
        )
    for e in would_run.get("erasures") or []:
        name = _line(e.get("reference") or e.get("erasure_id"))
        lines.append(f"  erasure {name} finishes for {_plural(e.get('documents', 0), 'document')}")
    for s in would_run.get("still_held") or []:
        lines.append(
            f"  {_plural(s.get('documents', 0), 'document')} stay under {_line(s.get('hold_id'))}"
        )
    if would_run.get("truncated"):
        lines[-1] += " (counted over the first 1,000 documents)"
    return lines


def _removed_text(args: argparse.Namespace) -> str:
    removed = [f"source {s}" for s in args.remove_source] + [
        f"document {d}" for d in args.remove_document
    ]
    return ", ".join(_line(r) for r in removed)


def preview_lines(
    args: argparse.Namespace, hold: Mapping[str, Any], would_run: Mapping[str, Any]
) -> list[str]:
    """A release's or a removal's preview: what it stops preserving, then what it lets
    run."""
    label, namespace = hold_label(args), _line(args.namespace)
    let_go = int(would_run.get("documents_let_go") or 0)
    if args.holds_cmd == "release":
        first = (
            f"Releasing {label} ({namespace}, {_line(hold.get('reason') or '-')}) stops "
            f"preserving its {_plural(let_go, 'document')}"
        )
    else:
        first = (
            f"Removing {_removed_text(args)} from {label} stops preserving "
            f"{_plural(let_go, 'document')}"
        )
    first += _kept_clause(would_run) + "."
    if _empty(would_run):
        first += " Nothing waits on it."
    return [first, *run_lines(would_run)]


def applied_lines(
    args: argparse.Namespace, hold: Mapping[str, Any], would_run: Mapping[str, Any]
) -> list[str]:
    """What a change that was applied did."""
    label, namespace = hold_label(args), _line(args.namespace)
    said = f"{'Released' if args.holds_cmd == 'release' else 'Changed'} {label} in {namespace}."
    if not _empty(would_run):
        return [f"{said} The deletions start within 15 minutes."]
    let_go = int(would_run.get("documents_let_go") or 0)
    if args.holds_cmd == "release" or args.remove_source or args.remove_document:
        whose = "its " if args.holds_cmd == "release" else ""
        said += (
            f" It no longer preserves {whose}{_plural(let_go, 'document')}"
            f"{_kept_clause(would_run)}. Nothing waited on it."
        )
    else:
        said += f" Covers {_plural(hold.get('documents', 0), 'document')}."
    return [said]


def list_line(hold: Mapping[str, Any]) -> str:
    return "  ".join(
        [
            _line(hold.get("hold_id")),
            _line(hold.get("namespace")),
            _line(hold.get("state")),
            f"Covers {_plural(hold.get('documents', 0), 'document')}",
            _line(hold.get("reason") or "-"),
            f"placed {_when(hold.get('placed_at'))} by {_person(hold.get('placed_by'))}",
        ]
    )


def document_line(doc: Mapping[str, Any]) -> str:
    """One held document: address, title, item time, then why its deletion waits, the
    erasure waiting on it and the other holds that keep it after this one is released."""
    cells = [_line(doc.get("source_uri")), _line(doc.get("title") or "-")]
    if doc.get("item_time"):
        cells.append(_when(doc["item_time"]))
    if cause := doc.get("deferred_cause"):
        cells.append(_line(cause_words(str(cause))))
    if erasure := doc.get("waiting_erasure"):
        cells.append(f"erasure {_line(erasure)} waits")
    if also := [_line(h) for h in doc.get("also_held_by") or []]:
        cells.append(f"stays under {', '.join(also)}")
    return " · ".join(cells)


def list_command(args: argparse.Namespace) -> str:
    """The command that lists the documents a release or a removal lets go: `show
    --documents --waiting`, with an `--if-removed-*` flag per removed target."""
    words = ["loom", "holds", "show", hold_label(args)]
    words += [*cli_output.option("--namespace", args.namespace), "--documents", "--waiting"]
    if args.holds_cmd == "update":
        for source in args.remove_source:
            words += cli_output.option("--if-removed-source", source)
        for document in args.remove_document:
            words += cli_output.option("--if-removed-document", document)
    return cli_output.printed_command(words, cli_output.session_words(args))


# ---------------------------------------------------------------- requests


def _targets(sources: Sequence[str], documents: Sequence[str]) -> list[dict[str, str]]:
    return [{"kind": "source", "value": s} for s in sources] + [
        {"kind": "document", "value": d} for d in documents
    ]


def _body(args: argparse.Namespace) -> dict[str, Any]:
    cmd = args.holds_cmd
    if cmd == "place":
        return {
            "reason": args.reason,
            "targets": _targets(args.source, args.document),
            "dry_run": args.dry_run,
        }
    if cmd == "list":
        return _paged(
            args,
            {
                "namespaces": ["*"] if args.all_namespaces else [],
                "include_released": args.include_released,
            },
        )
    body: dict[str, Any] = {"hold_id": args.hold_id}
    if cmd == "show":
        removed = _targets(args.if_removed_source, args.if_removed_document)
        body["documents"] = bool(args.documents or args.waiting or removed)
        if args.waiting:
            body["waiting_only"] = True
        if removed:
            body["if_removed"] = removed
        return _paged(args, body)
    if cmd == "update":
        body.update(
            add_targets=_targets(args.add_source, args.add_document),
            remove_targets=_targets(args.remove_source, args.remove_document),
        )
        if args.reason is not None:
            body["reason"] = args.reason
    body["dry_run"] = args.dry_run
    if args.confirm:
        body.update(confirm=args.confirm, preview_sha256=args.preview_sha256)
    return body


def _paged(args: argparse.Namespace, body: dict[str, Any]) -> dict[str, Any]:
    body["limit"] = args.limit
    if args.cursor:
        body["cursor"] = args.cursor
    return body


def _refused(args: argparse.Namespace, e: LoomError) -> int:
    """A refusal, exit 1: a stale preview prints the fresh counts and how to go on, any
    other `loom holds: <code>: <message>`."""
    if e.detail.get("reason") == "preview_stale":
        _print(args, [*run_lines(e.detail.get("would_run") or {}), _STALE])
        return 1
    message = str(e.detail.get("message") or e)
    print(f"loom holds: {e.code}: {_line(message)}", file=sys.stderr)
    return 1


def _text_out(args: argparse.Namespace) -> TextIO:
    """Where the lines for a person go: stderr under --json, which keeps stdout for the
    answer a script parses."""
    return sys.stderr if args.json else sys.stdout


def _print(args: argparse.Namespace, lines: Sequence[str]) -> None:
    print("\n".join(lines), file=_text_out(args))


def _list_them(args: argparse.Namespace, would_run: Mapping[str, Any]) -> list[str]:
    """`List them with:` and the command, when a preview lets something run."""
    return [] if _empty(would_run) else [f"List them with: {list_command(args)}"]


def _dry_run_tail(args: argparse.Namespace, would_run: Mapping[str, Any] | None) -> list[str]:
    verb = {"place": "Place", "update": "Apply", "release": "Release"}[args.holds_cmd]
    return [
        f"Nothing was changed (--dry-run). {verb} it with:",
        f"  {apply_command(args, would_run)}",
    ]


def _render(args: argparse.Namespace, answer: Mapping[str, Any]) -> list[str]:
    cmd, namespace = args.holds_cmd, _line(args.namespace)
    hold: Mapping[str, Any] = answer.get("hold") or {}
    if cmd == "list":
        holds = [h for h in answer.get("holds") or [] if isinstance(h, Mapping)]
        lines = [list_line(h) for h in holds] or ["No legal holds."]
        if cursor := answer.get("next_cursor"):
            lines.append(f"More: {_next_page(args, cursor)}")
        if args.all_namespaces and answer.get("partial"):
            lines.append(_PARTIAL)
        return lines
    if cmd == "show":
        lines = render_hold(hold, namespace)
        if not (
            args.documents or args.waiting or args.if_removed_source or args.if_removed_document
        ):
            read = ["loom", "holds", "show", hold_label(args)]
            read += [*cli_output.option("--namespace", args.namespace), "--documents"]
            session = cli_output.session_words(args)
            return [*lines, f"List the documents with: {cli_output.printed_command(read, session)}"]
        docs = [d for d in answer.get("documents") or [] if isinstance(d, Mapping)]
        lines += [document_line(d) for d in docs]
        if cursor := answer.get("next_cursor"):
            lines.append(f"More: {_next_page(args, cursor)}")
        return lines
    if cmd == "place":
        if args.dry_run:
            return [f"Would cover {_cover_line(hold)}", *_dry_run_tail(args, None)]
        return [
            f"Placed legal hold {_line(hold.get('hold_id'))} in {namespace}. Covers "
            f"{_plural(hold.get('documents', 0), 'document')}."
        ]
    would_run: Mapping[str, Any] = answer.get("would_run") or {}
    if cmd == "release" and not args.dry_run and not answer.get("released"):
        return [f"{hold_label(args)} in {namespace} was released already; nothing was changed."]
    if args.dry_run:
        if cmd == "update" and not (args.remove_source or args.remove_document):
            lines = [f"Would cover {_cover_line(hold)}"]
        else:
            lines = [*preview_lines(args, hold, would_run), *_list_them(args, would_run)]
        return [*lines, *_dry_run_tail(args, would_run)]
    if cmd == "update" and not answer.get("changed"):
        return [f"{hold_label(args)} in {namespace} already reads so; nothing was changed."]
    return applied_lines(args, hold, would_run)


async def _call(args: argparse.Namespace, base_url: str | None, body: dict[str, Any]) -> Any:
    async with _session(args, base_url) as agent:
        return await agent.call(OPS[args.holds_cmd], body)


def _confirm_at_terminal(
    args: argparse.Namespace, base_url: str | None, body: dict[str, Any]
) -> int:
    """Preview the change, ask for the hold id, and apply it with the preview's hash."""
    preview = asyncio.run(_call(args, base_url, {**body, "dry_run": True}))
    would_run = preview.get("would_run") or {}
    _print(
        args,
        [*preview_lines(args, preview.get("hold") or {}, would_run), *_list_them(args, would_run)],
    )
    # The preview's notes (fields not applied, parts unread) come before the person confirms.
    cli_output.print_notes(preview)
    verb = "release" if args.holds_cmd == "release" else "apply"
    with contextlib.redirect_stdout(_text_out(args)):  # input() writes its prompt there
        typed = input(f"Type {hold_label(args)} to {verb} it: ").strip().upper()
    if typed != hold_label(args):
        _print(args, ["Nothing was changed."])
        return 1
    sent = {**body, "confirm": typed, "preview_sha256": would_run.get("preview_sha256") or ""}
    return _answered(args, asyncio.run(_call(args, base_url, sent)))


def _needs_confirm(args: argparse.Namespace, base_url: str | None, e: LoomError) -> int:
    """A change that lets something run, sent without a confirm: at a terminal, preview
    and ask; off one, print the preview and how to apply it."""
    if sys.stdin.isatty():
        return _confirm_at_terminal(args, base_url, _body(args))
    would_run = e.detail.get("would_run") or {}
    _print(args, [*preview_lines(args, {}, would_run), _OFF_TERMINAL])
    return 1


def run(args: argparse.Namespace, base_url: str | None) -> int:
    """Run `loom holds`; a refusal prints `loom holds: <code>: <message>` and exits 1."""
    if args.holds_cmd in ("update", "release") and bool(args.confirm) != bool(args.preview_sha256):
        print(f"loom holds: {_PAIRED}", file=sys.stderr)
        return 2
    try:
        answer = asyncio.run(_call(args, base_url, _body(args)))
    except LoomError as e:
        if e.code == "CONFIRM_REQUIRED" and args.holds_cmd in ("update", "release"):
            try:
                return _needs_confirm(args, base_url, e)
            except LoomError as again:
                return _refused(args, again)
        return _refused(args, e)
    return _answered(args, answer)


def _answered(args: argparse.Namespace, answer: Any) -> int:
    if args.json:
        print(json.dumps(answer, indent=2, default=str))
    else:
        _print(args, _render(args, answer))
        cli_output.print_notes(answer)
    return 0
