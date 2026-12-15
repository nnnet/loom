"""`loom docs search`: the passages of the stored documents that answer a query, best
first, with the stored session.

  loom docs search QUERY [--top-k N] [--tag T ... | --all-tags T ...] [--since DATE]
      [--until DATE] [--folder PREFIX ...] [--exact TEXT] [--order relevance|recent]
      [--cursor C] [--explain] [--namespace NS] [--org O] [--server URL] [--profile P]
      [--json] [name=value ...]

  loom docs search 'token validation'
  loom docs search 'token validation' --all-tags adr --all-tags security --since 2026-12-01
  loom docs search 'rollback' --folder runbooks/ --exact ERR_42
  loom docs search 'release notes' --order recent
  loom docs search 'release notes' --order recent --cursor <the cursor the page before printed>
  loom docs search 'token validation' brute_force=true --explain

A hit is a block of lines. The first is the document's address, its date (the source's
date, else the time Loom wrote it) and its title, joined by tabs. The second, when the
hit has any of them, is the section, the revision and the lines, pages, rows or key the
passage sits at, the source the copy came from and the source's link. A passage of a
meeting or chat adds a line of who speaks in it, where its first cited turn starts in the
recording and when, in UTC. Then, indented, the first lines of the passage. `--explain`
adds a line of the hit's scores. An address of another namespace is
`knowledge:<namespace>/<source_uri>`, which `loom docs cat` reads.

After the hits, `ranked by:` names what ranked them: a namespace's vector index or the
exact scan (brute force) with why an indexed namespace was scanned, what ranked the
words, and the reranker. `brute_force=true` ranks by the exact scan where a namespace has
an index. A page ordered by date ends with `more: --cursor <cursor>` when another follows.

Every other field of the operation is a `name=value` token after the query, such as
`match=all`, `search_mode=lexical`, `rerank=none`, `formats=sql formats=toml` or
`known_as_of=<time>`; `loom call knowledge.search --help` lists them. A field a flag
sets is given once, by the flag. A day (`YYYY-MM-DD`) is read in UTC: `--since` from its
first second, `--until` to its last. By default the search also reads your other
namespaces: `namespace_scope=this` keeps to `--namespace`, and `namespaces=<ns>` names
the others to read. `loom docs grep` matches a pattern line by line and ranks nothing.

Exit 0 when a passage was printed, 1 when none matched, 2 when the search could not run:
a usage error, a field given twice, a refusal of the server, a server out of reach, or a
field the server does not support, in which case nothing is printed.
"""

from __future__ import annotations

import argparse
import json
import sys
from collections.abc import Mapping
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
    refuse_not_applied,
    warn,
)
from loom.cli_docs_files import said_time
from loom.cli_fields import FieldError, with_flags
from loom.cli_history import _document_marks, _gap_lines
from loom.cli_output import notes

if TYPE_CHECKING:
    from loom.agent import Agent

SEARCH_OP = "knowledge.search"
EXCERPT_LINES = 3  # lines of a passage one hit prints
EXCERPT_CHARS = 160  # characters of one of those lines
SKIPPED_NAMED = 20  # namespaces the line of those not searched names
SPEAKERS_SHOWN = 3  # the names a hit's speaker line prints, as the agent's speaker= label
# The `source` of a hit of a search ordered by date: it carries no score.
_BY_DATE = "knowledge_recent"
_CUT = "…"


def add_search_parser(actions: Any, common: argparse.ArgumentParser) -> None:
    p = add_command(
        actions,
        common,
        "search",
        "find the passages of documents that answer a query, best first",
        description=__doc__,
    )
    p.add_argument(
        "query",
        metavar="QUERY",
        help="the words or the question ('' with --exact and --order recent)",
    )
    p.add_argument(
        "--top-k",
        type=int,
        metavar="N",
        help="return at most N passages (1-100, default 5)",
    )
    add_filter_options(p, "passages of documents")
    p.add_argument(
        "--folder",
        action="append",
        metavar="PREFIX",
        help="only documents whose address starts with PREFIX (repeatable, up to 8)",
    )
    p.add_argument(
        "--exact",
        metavar="TEXT",
        help="only passages whose text holds TEXT exactly, in any case",
    )
    p.add_argument(
        "--order",
        choices=("relevance", "recent"),
        help="recent: the documents that hold a word of the query, newest first, one "
        "passage a document",
    )
    p.add_argument(
        "--cursor",
        metavar="C",
        help="the next page of a search ordered by date: the cursor the page before printed",
    )
    p.add_argument("--explain", action="store_true", help="print each passage's scores")
    p.set_defaults(tokens_op=SEARCH_OP)


def _search_body(args: argparse.Namespace, agent: Agent) -> dict[str, Any]:
    """The search's body: the fields the flags set and the tokens, each name given once
    (`FieldError` otherwise). `--order` sets `order` for both of its values, so a token
    of that name is refused beside either; `relevance`, the default, is then sent as no
    field. An order by date is sent in lexical mode, the one mode it is served in,
    unless a token names a mode."""
    flags: dict[str, Any] = {
        "org": agent.org,
        "namespace": agent.namespace,
        "query": args.query,
        **filter_fields(args),
    }
    given = {
        "top_k": args.top_k,
        "uri_prefix": args.folder,
        "contains": args.exact,
        "cursor": args.cursor,
        "order": args.order,
    }
    flags.update({name: value for name, value in given.items() if value is not None})
    body = with_flags(flags, args.token_fields)
    if args.order == "relevance":
        del body["order"]
    if body.get("order") == "recent" and "search_mode" not in body:
        body["search_mode"] = "lexical"
    return body


async def run_search(args: argparse.Namespace, agent: Agent) -> int:
    """Print the passages that answer the query, then what ranked them and what the
    answer leaves out; nothing when the server did not apply a field it was sent."""
    try:
        body = _search_body(args, agent)
    except FieldError as e:
        warn("cli.usage", cmd="search", message=e)
        return EXIT_FAILED
    if "live_sources" in body:
        warn("cli.usage", cmd="search", message=CLI_TEXT["cli.search.live_sources"])
        return EXIT_FAILED
    answer = await agent.call(SEARCH_OP, body)
    if names := not_applied(answer, body):
        return refuse_not_applied(names, what="printed")
    hits = answer.get("results") or []
    if args.json:
        print(json.dumps(answer, indent=2, default=str))
        return EXIT_OK if hits else EXIT_NEGATIVE
    after = _after_lines(answer, ranked=bool(hits), recent=body.get("order") == "recent")
    lines = [text for hit in hits for text in hit_lines(hit, agent.namespace, args.explain)]
    for text in [*lines, *([""] if lines and after else []), *after]:
        print(line(text))
    sys.stdout.flush()
    for note in notes(answer):
        print(note, file=sys.stderr)
    return EXIT_OK if hits else EXIT_NEGATIVE


def hit_lines(hit: Mapping[str, Any], home: str, explain: bool) -> list[str]:
    """One hit's block: its address, date and title; where the passage sits, when the hit
    says; who said a meeting's or chat's passage and when; with `explain` its scores; the
    first lines of the passage. `home` is the namespace the command acts in: a hit of
    another one is named by its knowledge address. A field the hit lacks or holds as null
    reads as empty."""
    namespace = str(hit.get("namespace") or "")
    named = address(
        namespace, str(hit.get("source_uri") or ""), qualified=namespace not in ("", home)
    )
    date = hit.get("source_modified_at") or hit.get("ingested_at") or ""
    place = "  ".join(part for part in _where_parts(hit) if part)
    said = _said(hit)
    return [
        "\t".join((named, str(date), str(hit.get("title") or ""))),
        *([f"  {place}"] if place else []),
        *([f"  {said}"] if said else []),
        *([f"  {_scores(hit)}"] if explain else []),
        *(f"    {text}" for text in _excerpt(hit)),
    ]


def _where_parts(hit: Mapping[str, Any]) -> list[str]:
    """The parts of a hit's second line: the section, the revision and the place, the
    source its copy came from, what happened to it since a record time, its link."""
    revision = int(hit.get("revision") or 0)
    cited = [
        CLI_TEXT["cli.search.where_revision"].format(n=revision) if revision > 0 else "",
        _where(hit),
    ]
    source = (hit.get("synced_from") or {}).get("name") or ""
    recorded: list[str] = []
    if hit.get("since"):
        at = hit.get("recorded_at") or ""
        recorded = [
            *([CLI_TEXT["cli.search.where_recorded"].format(at=at)] if at else []),
            *_document_marks(hit),
        ]
    return [
        str(hit.get("section") or ""),
        ", ".join(part for part in cited if part),
        CLI_TEXT["cli.search.where_from"].format(name=source) if source else "",
        *recorded,
        str(hit.get("source_link") or ""),
    ]


def _said(hit: Mapping[str, Any]) -> str:
    """Who speaks in a meeting's or chat's passage, where its first cited turn starts in
    the recording and when, in UTC: `Ben, Ana · 12:34 into the recording · 2026-11-03
    14:12 UTC`; '' for any other hit."""
    said = hit.get("discussion")
    if not isinstance(said, Mapping):
        return ""
    speakers = [str(name) for name in said.get("speakers") or []]
    names = ", ".join(speakers[:SPEAKERS_SHOWN])
    if len(speakers) > SPEAKERS_SHOWN:
        names = CLI_TEXT["cli.search.speakers_more"].format(
            names=names, n=len(speakers) - SPEAKERS_SHOWN
        )
    turns = said.get("turns") or [{}]
    parts = (names, str(said.get("offset_text") or ""), said_time(turns[0].get("said_at")))
    return " · ".join(part for part in parts if part)


def _span(unit: str, start: object, end: object) -> str:
    if not start:
        return ""
    if end and end != start:
        return CLI_TEXT[f"cli.search.where_{unit}s"].format(a=start, b=end)
    return CLI_TEXT[f"cli.search.where_{unit}"].format(n=start)


def _where(hit: Mapping[str, Any]) -> str:
    """Where a passage sits in its document, from the hit's locator: `key server.port`,
    else `page 3` or `pages 2-3` (slides for a deck), else `Orders, rows 2-40`, else
    `lines 10-24`; "" for a hit with no locator (text a caller extracted)."""
    locator = hit.get("locator")
    if not isinstance(locator, Mapping):
        return ""
    if locator.get("key_path"):
        return CLI_TEXT["cli.search.where_key"].format(path=locator["key_path"])
    unit = "slide" if hit.get("format") == "pptx" else "page"
    if pages := _span(unit, locator.get("page_start"), locator.get("page_end")):
        return pages
    sheet = str(locator.get("sheet") or "")
    in_sheet = _span("row", locator.get("row_start"), locator.get("row_end"))
    if rows := ", ".join(part for part in (sheet, in_sheet) if part):
        return rows
    return _span("line", locator.get("line_start"), locator.get("line_end"))


def _scores(hit: Mapping[str, Any]) -> str:
    """What ranked one hit: its fused score and similarity, then the lexical score when
    the words matched it, the keys the exact-key leg matched, the sections folded into
    it and whether it is noise. A hit of a search ordered by date has no score."""
    if hit.get("source") == _BY_DATE:
        return CLI_TEXT["cli.search.not_scored"]
    lexical = float(hit.get("lexical_score") or 0)
    keys = hit.get("keys_matched") or []
    folded = int(hit.get("siblings_folded") or 0)
    parts = [
        CLI_TEXT["cli.search.scores"].format(
            score=f"{float(hit.get('score') or 0):.4f}",
            similarity=f"{float(hit.get('similarity') or 0):.3f}",
        ),
        CLI_TEXT["cli.search.score_lexical"].format(score=f"{lexical:.2f}") if lexical > 0 else "",
        CLI_TEXT["cli.search.score_keys"].format(keys=", ".join(map(str, keys))) if keys else "",
        CLI_TEXT["cli.search.score_folded"].format(n=folded) if folded > 0 else "",
        CLI_TEXT["cli.search.score_noise"] if hit.get("noise") else "",
    ]
    return "  ".join(part for part in parts if part)


def _excerpt(hit: Mapping[str, Any]) -> list[str]:
    """The first EXCERPT_LINES lines that hold text of the hit's narrowed span, else of
    its passage, each cut at EXCERPT_CHARS; the last one ends in an ellipsis when lines
    were left out."""
    text = str(hit.get("span") or hit.get("content") or "")
    held = [row.rstrip() for row in text.splitlines() if row.strip()]
    shown = [
        row[:EXCERPT_CHARS] + (_CUT if len(row) > EXCERPT_CHARS else "")
        for row in held[:EXCERPT_LINES]
    ]
    if len(held) > len(shown) and not shown[-1].endswith(_CUT):
        shown[-1] += f" {_CUT}"
    return shown


def _after_lines(answer: Mapping[str, Any], *, ranked: bool, recent: bool) -> list[str]:
    """The lines after the hits: with `ranked` (the answer holds a hit) what ranked
    them, then the namespaces the search did not read, what an answer for a record time
    covers, and the cursor of the next page."""
    lines = [rank_line(answer, recent=recent)] if ranked else []
    if skipped := [str(name) for name in answer.get("namespaces_skipped") or []]:
        more = len(skipped) - SKIPPED_NAMED
        names = ", ".join(skipped[:SKIPPED_NAMED])
        if more > 0:
            names += CLI_TEXT["cli.search.not_searched_more"].format(n=more)
        lines.append(CLI_TEXT["cli.search.not_searched"].format(names=names))
    if coverage := answer.get("coverage"):
        lines += [*_gap_lines(coverage), str(coverage.get("summary") or "")]
    if cursor := answer.get("next_cursor"):
        lines.append(CLI_TEXT["cli.search.more"].format(cursor=cursor))
    return [text for text in lines if text]


def rank_line(answer: Mapping[str, Any], *, recent: bool) -> str:
    """`ranked by: ...`: what ranked the vector leg and why an indexed namespace was
    scanned, what ranked the words, the reranker, and that a tie of the words was cut by
    meaning. A method or a reason this build has no words for is printed as sent. With
    none of them: that the order is by date for `recent`, else "" (a server that names
    no method)."""
    parts: list[str] = []
    if methods := answer.get("vector_methods") or []:
        reasons = ", ".join(
            f"{skip.get('namespace')}: {_words('cli.search.skip.', skip.get('reason'))}"
            for skip in answer.get("vector_index_skipped") or []
        )
        text = CLI_TEXT["cli.search.vector_scanned" if reasons else "cli.search.vector"]
        named = CLI_TEXT["cli.search.and"].join(
            _words("cli.search.method.", method) for method in methods
        )
        parts.append(text.format(methods=named, reasons=reasons))
    if lexical := answer.get("lexical_methods") or []:
        named = CLI_TEXT["cli.search.and"].join(map(str, lexical))
        parts.append(CLI_TEXT["cli.search.lexical"].format(methods=named))
    if answer.get("reranked_by"):
        parts.append(CLI_TEXT["cli.search.reranked"].format(name=answer["reranked_by"]))
    if answer.get("tie_shortlisted_legs"):
        parts.append(CLI_TEXT["cli.search.tie"])
    if parts:
        return CLI_TEXT["cli.search.ranked"].format(parts="; ".join(parts))
    return CLI_TEXT["cli.search.ranked_recent"] if recent else ""


def _words(prefix: str, word: object) -> str:
    """The words of `CLI_TEXT` for a word the server sent, or the word itself."""
    return CLI_TEXT.get(f"{prefix}{word}", str(word))
