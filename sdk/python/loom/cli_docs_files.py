"""`loom docs ls | cat | grep`: the stored documents read as files, with the stored session.

  loom docs ls [<prefix>] [--tag T ... | --all-tags T ...] [--no-tag T ...] [--since DATE]
      [--until DATE] [--order ingested|recent] [--in NS ...] [-l] [--json]
  loom docs cat <address> [--lines A:B | --lines A: | --lines A | --turns] [-n] [--json]
  loom docs grep <pattern> [<prefix> ...] [-E] [-i] [-C N] [--in NS ...] [--limit N] [--json]

A path is a document's source_uri, or `knowledge:<namespace>/<source_uri>` when the command
reads more than one namespace (`--in`); `cat` reads either, and without --namespace a file
of the current checkout as its repository's document. `cat -n` and `grep` print a line
as `path:line:text`; `grep` prints a context line as `path-line-text` and `--` between
groups of lines that do not touch. A path may hold ':' (`https://…`): split a line at the
first `:<digits>:`. On a terminal, a character that is not printable is shown escaped;
piped output is the text as stored.

`ls` keeps the documents that carry a tag (`--tag`: any one of them, `--all-tags`: every
one) and leaves out those that carry a `--no-tag` tag. `--since` and `--until` keep the
documents dated in a range; a day (`YYYY-MM-DD`) is read in UTC. A subfolder counts the
documents that pass the filters. `--order` lists every document under the folder, at any
depth, newest first and with no subfolder: by the time Loom wrote it (`ingested`) or by
the document's date (`recent`). `loom call knowledge.list` reaches `include_superseded`
and `property_equals`.

`cat --turns` lists a meeting's or chat's turns, each as a header line (speaker, where the
turn starts in the recording, its UTC time and link) and then its text indented by two
spaces; the stored text is unchanged.

`ls` exits 1 when the folder holds nothing, `cat` when the document holds no line in the
range or, with --turns, no turn, `grep` when no line matched; `cat` exits 2 when the
document does not exist or you cannot read it (for a deleted document another one
replaces, after naming that one or, with --json, printing the answer), and every command
when the server does not support what it asked.
`loom knowledge` runs on the server host.
"""

from __future__ import annotations

import argparse
import json
import sys
from collections.abc import Mapping, Sequence
from datetime import datetime
from typing import TYPE_CHECKING, Any

from loom._not_applied import not_applied
from loom.cli_docs import (
    CLI_TEXT,
    EXIT_FAILED,
    EXIT_NEGATIVE,
    EXIT_OK,
    add_command,
    add_filter_options,
    address,
    filter_fields,
    line,
    positive,
    refuse_not_applied,
    resolve_document,
    warn,
)
from loom.cli_output import notes, print_note_lines, print_notes
from loom.errors import NotFound

if TYPE_CHECKING:
    from loom.agent import Agent

LIST_OP = "knowledge.list"
LS_MAX_ENTRIES = 10_000  # entries one `ls` prints at most
LS_PAGE = 500  # entries one listing call asks for
CAT_PAGE_LINES = 2_000  # lines one knowledge.get range returns at most (the server's bound)
GREP_MAX_LINES = 10_000  # matching lines one `grep` prints unless --limit says otherwise
GREP_PAGE = 1_000  # matching lines one knowledge.grep call returns at most


def _command(actions: Any, common: argparse.ArgumentParser, name: str, help_text: str) -> Any:
    return add_command(actions, common, name, help_text, description=__doc__)


def _namespaces_option(p: argparse.ArgumentParser, what: str) -> None:
    p.add_argument(
        "--in",
        dest="also",
        nargs="+",
        action="extend",
        default=[],
        metavar="NS",
        help=f"also {what} these namespaces (after the other arguments)",
    )


def add_ls_parser(actions: Any, common: argparse.ArgumentParser) -> None:
    p = _command(actions, common, "ls", "list a folder: its documents and subfolders")
    p.add_argument("prefix", nargs="?", default="", help="the folder (default: the top)")
    add_filter_options(p, "documents")
    p.add_argument(
        "--no-tag",
        action="append",
        metavar="T",
        help="leave out the documents that carry this tag (repeatable, up to 8)",
    )
    p.add_argument(
        "--order",
        choices=("ingested", "recent"),
        help="list every document under the folder, newest first, and no subfolder: by "
        "write time (ingested) or by the document's date (recent)",
    )
    _namespaces_option(p, "list")
    p.add_argument(
        "-l",
        dest="long",
        action="store_true",
        help="add a subfolder's document count, a document's write time, title, source "
        "date and source link",
    )


def add_cat_parser(actions: Any, common: argparse.ArgumentParser) -> None:
    p = _command(actions, common, "cat", "print a document, or a range of its lines")
    p.add_argument("address", help="a source_uri, or knowledge:<namespace>/<source_uri>")
    p.add_argument(
        "--lines",
        type=_line_range,
        metavar="A:B",
        help="lines A to B, from 1 (A: to the end, A alone: that line)",
    )
    p.add_argument("-n", dest="numbered", action="store_true", help="print path:line:text")
    p.add_argument(
        "--turns",
        action="store_true",
        help="list a meeting's or chat's turns: speaker, offset, UTC time and link, then the "
        "turn's text (the stored text is unchanged)",
    )
    _include_hidden_option(p)


def add_grep_parser(actions: Any, common: argparse.ArgumentParser) -> None:
    p = _command(actions, common, "grep", "print the lines of documents that match a pattern")
    p.add_argument("pattern", help="a literal string (an RE2 regular expression with -E)")
    p.add_argument(
        "prefixes", nargs="*", metavar="prefix", help="only documents under these (up to 8)"
    )
    p.add_argument("-E", dest="regex", action="store_true", help="read the pattern as RE2")
    p.add_argument("-i", dest="ignore_case", action="store_true", help="ignore case")
    p.add_argument(
        "-C",
        dest="context",
        type=int,
        default=0,
        choices=range(4),
        metavar="N",
        help="print N lines (0-3) before and after each match",
    )
    _namespaces_option(p, "grep")
    p.add_argument(
        "--limit",
        type=positive,
        default=GREP_MAX_LINES,
        metavar="N",
        help=f"print at most N matching lines (default {GREP_MAX_LINES})",
    )
    _include_hidden_option(p)


def _include_hidden_option(p: argparse.ArgumentParser) -> None:
    p.add_argument(
        "--include-hidden",
        action="store_true",
        help="also read the passages the original file hid (a person's token only)",
    )


def _line_range(text: str) -> tuple[int, int | None]:
    """`A:B`, `A:` (to the end) or `A` (that line alone), from 1."""
    first, colon, last = text.partition(":")
    try:
        start = int(first)
        end = int(last) if last else None if colon else start
    except ValueError:
        raise argparse.ArgumentTypeError(f"expected A:B, A: or A, got {text!r}") from None
    if start < 1 or (end is not None and end < start):
        raise argparse.ArgumentTypeError(f"lines start at 1 and end at or after A: {text!r}")
    return start, end


def _list_body(args: argparse.Namespace) -> dict[str, Any]:
    """What every page of the listing asks: the folder and the filters, then either the
    folder view (`delimiter`) or, with --order, every document under the folder in that
    order: the operation refuses an order beside a delimiter."""
    body: dict[str, Any] = {}
    if args.prefix:
        body["uri_prefix"] = [args.prefix]
    if args.also:
        body["namespaces"] = list(args.also)
    body.update(filter_fields(args))
    if args.no_tag:
        body["tags_none"] = list(args.no_tag)
    if args.order:
        body["order"] = args.order
    else:
        body["delimiter"] = "/"
    return body


async def run_ls(args: argparse.Namespace, agent: Agent) -> int:
    """The folder's entries in path order, its subfolders ending in '/', or with --order
    its documents in the server's order; a page of the listing at a time, up to
    LS_MAX_ENTRIES. A page whose answer names a field the server did not apply is not
    printed. Then, once each, what the answers say they are missing."""
    body = _list_body(args)
    listed: dict[str, list[Mapping[str, Any]]] = {"prefixes": [], "rows": []}
    said: list[str] = []
    entries = 0
    cursor: str | None = None
    while True:
        sent = {**body, "limit": LS_PAGE, **({"cursor": cursor} if cursor else {})}
        answer = await agent.call(LIST_OP, sent)
        if names := not_applied(answer, sent):
            return refuse_not_applied(names, what="listed")
        said += notes(answer)
        page = [
            *(("prefixes", p) for p in answer.get("prefixes") or []),
            *(("rows", r) for r in answer.get("rows") or []),
        ]
        if not args.order:
            page.sort(key=lambda e: (e[1]["namespace"], e[1].get("prefix") or e[1]["source_uri"]))
        room = LS_MAX_ENTRIES - entries
        for kind, entry in page[:room]:
            listed[kind].append(entry)
            if not args.json:
                print(_ls_line(entry, qualified=bool(args.also), long=args.long))
        entries += min(len(page), room)
        cursor = answer.get("next_cursor")
        if len(page) > room or (cursor and entries == LS_MAX_ENTRIES):
            print(CLI_TEXT["cli.files.ls_stopped"].format(n=LS_MAX_ENTRIES), file=sys.stderr)
            break
        if not cursor:
            break
    if args.json:
        print(json.dumps(listed, indent=2, default=str))
    print_note_lines(said)
    return EXIT_OK if entries else EXIT_NEGATIVE


def _ls_line(entry: Mapping[str, Any], *, qualified: bool, long: bool) -> str:
    """One entry: its address (a subfolder's ends in '/'), and with `long` a subfolder's
    document count or a document's write time, title, source date and source link: always
    five columns, one empty for what the document lacks or the server does not send."""
    name = entry.get("prefix") or entry["source_uri"]
    out = address(entry["namespace"], name, qualified=qualified)
    if long and "prefix" in entry:
        out += f"\t{entry['documents']} documents"
    elif long:
        columns = ("ingested_at", "title", "source_modified_at", "source_link")
        out = "\t".join([out, *(str(entry.get(column) or "") for column in columns)])
    return line(out)


async def run_cat(args: argparse.Namespace, agent: Agent) -> int:
    """The document as stored, or with --lines or -n a range of its lines."""
    if args.turns and (args.lines is not None or args.numbered):
        warn("cli.files.turns_alone")
        return EXIT_FAILED
    agent.namespace, source_uri = await resolve_document(
        agent, args.address, cmd="cat", namespace=args.namespace or ""
    )
    if args.turns:
        return await _cat_turns(args, agent, source_uri)
    if args.lines is None and not args.numbered:
        doc = await agent.knowledge.get(source_uri, include_hidden=args.include_hidden)
        if doc is None or not doc.get("found"):
            return _not_found(args, doc, namespace=agent.namespace)
        content = str(doc.get("content") or "")
        if args.json:
            print(json.dumps(doc, indent=2, default=str))
        else:
            if content:
                text = line(content, keep="\t\n")
                sys.stdout.write(text + ("" if content.endswith("\n") else "\n"))
            print_notes(doc)
        return EXIT_OK if content else EXIT_NEGATIVE
    return await _cat_lines(args, agent, source_uri)


async def _cat_lines(args: argparse.Namespace, agent: Agent, source_uri: str) -> int:
    """Lines A to B (B: the document's last line unless given), CAT_PAGE_LINES a call,
    then once each what the pages printed as text say they are missing."""
    start, end = args.lines or (1, None)
    at, printed = start, 0
    said: list[str] = []
    while True:
        last = at + CAT_PAGE_LINES - 1 if end is None else min(end, at + CAT_PAGE_LINES - 1)
        doc = await agent.knowledge.get(
            source_uri, lines=(at, last), include_hidden=args.include_hidden
        )
        if doc is None or not doc.get("found"):
            return _not_found(args, doc, namespace=agent.namespace, said=said)
        count = int(doc.get("line_count") or 0)
        lines = _range_lines(str(doc.get("content") or ""), at, min(last, count))
        if args.json:
            print(json.dumps(doc, indent=2, default=str))
            return EXIT_OK if lines else EXIT_NEGATIVE
        for k, text in enumerate(lines):
            print(f"{line(args.address)}:{at + k}:{line(text)}" if args.numbered else line(text))
        said += notes(doc)
        printed += len(lines)
        at = last + 1
        if at > (count if end is None else min(end, count)):
            print_note_lines(said)
            return EXIT_OK if printed else EXIT_NEGATIVE


async def _cat_turns(args: argparse.Namespace, agent: Agent, source_uri: str) -> int:
    """The document's turns, a page of the server's at a time, until the last."""
    cursor: str | None = None
    printed = 0
    while True:
        doc = await agent.knowledge.get(
            source_uri,
            include_hidden=args.include_hidden,
            include_turns=True,
            turns_cursor=cursor,
        )
        if doc is None or not doc.get("found"):
            return _not_found(args, doc, namespace=agent.namespace)
        found = doc.get("discussion")
        if not found:
            warn("cli.files.not_discussion", address=args.address)
            return EXIT_NEGATIVE
        turns = found.get("turns") or []
        if args.json:
            print(json.dumps(doc, indent=2, default=str))
        else:
            content = str(doc.get("content") or "")
            for k, t in enumerate(turns):
                print(_turn_header(t, found, first=printed + k == 0))
                print("  " + line(_turn_text(content, t)))
        printed += len(turns)
        cursor = found.get("next_turns_cursor")
        if not cursor:
            break
    if not printed:
        precision = found.get("time_precision") or "section"
        warn("cli.files.no_turns", address=args.address, precision=precision)
        return EXIT_NEGATIVE
    return EXIT_OK


def _clock_text(ms: int) -> str:
    """`m:ss` under an hour, `h:mm:ss` from one hour (the server's rule)."""
    hours, rest = divmod(max(0, ms) // 1000, 3600)
    minutes, seconds = divmod(rest, 60)
    return f"{hours}:{minutes:02d}:{seconds:02d}" if hours else f"{minutes}:{seconds:02d}"


def offset_text(ms: int, precision: str, *, file: int = 1, files: int = 1) -> str:
    """Where a turn starts, as the server words it: `12:34 into the recording`, `12:34
    into the meeting` at a Meet export's time markers, or `0:05 into recording 2 of 2`
    for a meeting recorded in several files, where `ms` counts from that file's start."""
    if precision == "marker":
        return f"{_clock_text(ms)} into the meeting"
    if files > 1 and file >= 1:
        return f"{_clock_text(ms)} into recording {file} of {files}"
    return f"{_clock_text(ms)} into the recording"


def said_time(said_at: object) -> str:
    """A turn's `said_at` as `2026-11-03 14:12 UTC`; '' for none."""
    return datetime.fromisoformat(str(said_at)).strftime("%Y-%m-%d %H:%M UTC") if said_at else ""


def _turn_header(turn: Mapping[str, Any], found: Mapping[str, Any], *, first: bool) -> str:
    """A turn's header: its speaker, where it starts in the recording, its UTC time and
    its link (a chat message's own, or the meeting's recording link on the first turn)."""
    parts = [str(turn.get("speaker") or "") or "(no speaker)"]
    start = turn.get("offset_start_ms")
    if start is not None and found.get("kind") == "meeting":
        parts.append(
            offset_text(
                int(start),
                str(found.get("time_precision") or ""),
                file=int(turn.get("recording_file") or 0),
                files=int(found.get("recording_files") or 0),
            )
        )
    if said := said_time(turn.get("said_at")):
        parts.append(said)
    if turn.get("permalink"):
        parts.append(str(turn["permalink"]))
    elif first and found.get("recording_link"):
        parts.append(f"{found['recording_link']} (opens at the start)")
    return " · ".join(line(p) for p in parts)


def _turn_text(content: str, turn: Mapping[str, Any]) -> str:
    """The turn's text, its newlines folded into spaces. Ranges count code points, as
    Python indexes a string."""
    text = content[int(turn.get("char_start") or 0) : int(turn.get("char_end") or 0)]
    return " ".join(text.split())


def _range_lines(content: str, start: int, end: int) -> list[str]:
    """The lines `start`..`end` of an answer whose `content` joins them with '\\n'; none
    when the range starts past the document's end."""
    return content.split("\n") if end >= start else []


def _no_such_document(target: str) -> int:
    warn("cli.no_such_document", cmd="cat", address=target)
    return EXIT_FAILED


def _not_found(
    args: argparse.Namespace,
    doc: Mapping[str, Any] | None,
    *,
    namespace: str,
    said: Sequence[str] = (),
) -> int:
    """An address that holds no document exits as no such document, after what the pages
    before it (`said`) say they are missing. One a live document replaces says so: with
    --json the answer, else that document, as an address `cat` reads, when the reader may
    know of it, after what this answer says it is missing too. An address where only the
    caller's open draft is (`your_draft`) holds no document."""
    if doc is None or not doc.get("replaced_by"):
        print_note_lines(said)
        return _no_such_document(args.address)
    if args.json:
        print(json.dumps(doc, indent=2, default=str))
        return EXIT_FAILED
    target, replacer = line(args.address), doc["replaced_by"]
    if not replacer.get("readable"):
        text = CLI_TEXT["cli.files.replaced_unreadable"].format(address=target)
    else:
        ns, uri = str(replacer["namespace"]), str(replacer["source_uri"])
        named = address(ns, uri, qualified=ns != namespace)
        text = CLI_TEXT["cli.files.replaced"].format(address=target, replacer=line(named))
    print_note_lines([*said, *notes(doc)])
    print(text, file=sys.stderr)
    return EXIT_FAILED


async def run_grep(args: argparse.Namespace, agent: Agent) -> int:
    """Every matching line of the documents in scope, a page at a time, up to --limit.
    Then, once each, what the answers say they are missing."""
    out = _GrepOutput(qualified=bool(args.also), context=args.context)
    found: list[Mapping[str, Any]] = []
    said: list[str] = []
    scanned, cursor, stopped = 0, None, False
    while True:
        try:
            answer = await agent.knowledge.grep(
                args.pattern,
                mode="regex" if args.regex else "literal",
                uri_prefix=args.prefixes or None,
                namespaces=args.also or None,
                ignore_case=args.ignore_case,
                context=args.context,
                limit=min(GREP_PAGE, args.limit - len(found)),
                cursor=cursor,
                include_hidden=args.include_hidden,
            )
        except NotFound as e:
            # The operation's route is missing: a refusal of the operation names a code.
            if "code" in e.detail:
                raise
            return refuse_not_applied(["knowledge.grep"], what="searched")
        page = answer.get("lines") or []
        found += page
        said += notes(answer)
        scanned += int(answer.get("scanned_documents") or 0)
        if not args.json:
            for match in page:
                out.print_match(match)
        cursor = answer.get("next_cursor")
        if cursor and len(found) >= args.limit:
            stopped = True
            break
        if not cursor:
            break
    if args.json:
        result = {"lines": found, "scanned_documents": scanned, "truncated": stopped}
        print(json.dumps(result, indent=2, default=str))
    elif stopped:
        print(CLI_TEXT["cli.files.grep_stopped"].format(n=len(found)), file=sys.stderr)
    # The object --json prints is built here and holds neither key of an answer.
    print_note_lines(said)
    return EXIT_OK if found else EXIT_NEGATIVE


class _GrepOutput:
    """grep's lines as grep prints them: a match `path:line:text`, a context line
    `path-line-text`, `--` between groups that do not touch (with context only). A line
    already printed is skipped: a page may repeat the context the page before printed."""

    def __init__(self, *, qualified: bool, context: int) -> None:
        self.qualified = qualified
        self.context = context
        self.last: tuple[str, int] | None = None  # the path and line printed last

    def print_match(self, match: Mapping[str, Any]) -> None:
        path = address(match["namespace"], match["source_uri"], qualified=self.qualified)
        n = int(match["line"])
        before: Sequence[str] = match.get("context_before") or []
        after: Sequence[str] = match.get("context_after") or []
        rows = [
            *((n - len(before) + i, "-", text) for i, text in enumerate(before)),
            (n, ":", match["text"]),
            *((n + 1 + i, "-", text) for i, text in enumerate(after)),
        ]
        for number, sep, text in rows:
            if self.last is not None and self.last[0] == path and number <= self.last[1]:
                continue
            if self.context and self.last is not None and self.last != (path, number - 1):
                print("--")
            print(f"{line(path)}{sep}{number}{sep}{line(text)}")
            self.last = (path, number)
