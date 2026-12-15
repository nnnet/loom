"""`loom docs stale | confirm`: the sections whose code changed since they were written, the
pages whose sources changed since they were built and the documents whose decisions
changed since they were written, and the record that one still holds, with the stored
session.

  loom docs stale [--repo <repo> | --namespace <ns>] [--mine] [--by-commit] [--refresh]
                  [--cause code|source|decision] [--limit N] [--json]
  loom docs confirm <document> [--repo <repo>] (--section <heading> | --document)
                    --seen <commit> --note <text>
  loom docs confirm <document> --document (--seen-revision <source>@<n>[:deleted] ...
                    [--mark <mark_id>] | --mark <mark_id>) --note <text>
  loom docs confirm <document> --document --seen-decision <ns>/decision:<hex>@<n> ...
                    --note <text>
  loom docs confirm --row <n> --note <text>
  loom docs confirm --commit <commit> (--moved | --body | --returned) --note <text>
                    [--repo <repo>]

`stale` lists the marked sections of a repository's documents (default: the repository of
this checkout's origin remote, else those of --namespace): where each is, what changed and
who changed it, and the confirm line to run once you have read the change. In a checkout
of the repository, a section your branch already changes reads `fixed in your checkout`
and is not to be confirmed (the mark clears when the change reaches trunk), and one whose
marking commit your checkout predates says so. It saves the listing it prints as text for
`confirm --row`; --json removes the saved one. `confirm` records that a section still
holds after the change you read: --seen names that change's commit and is never filled in
for you. For a page built from other documents, --seen-revision names each changed source
and the revision of it you read, as knowledge:<namespace>/<source_uri>@<revision> (or a
source_uri in the page's namespace), with :deleted after a deleted source's last revision;
--mark closes the parts of sources no longer available, by the mark's id. For a document
resting on decisions, --seen-decision names each changed decision and the version of it
you read. --cause lists only the marks of one cause; a decision mark lists in the
namespace of the document that rests on the decision. --commit
confirms each section the commit only moved (--moved), changed only in function bodies
(--body), or changed in code that is now back as the text describes it (--returned: name
the reverted commit, not the revert), each with its own commit.

`stale` exits 0 when it printed the listing, empty or not, and 2 for a repository the
server does not know or you cannot read. `confirm` exits 0 when every section was
confirmed, 1 when one was not (the mark changed since, it is no longer open, you answered
no, or --commit left out a document you are known not to be able to write), 2 when it
could not run, a refusal of the server included.
"""

from __future__ import annotations

import argparse
import asyncio
import contextlib
import json
import os
import re
import tempfile
from collections import Counter
from collections.abc import Callable, Iterable, Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from string import Formatter
from typing import TYPE_CHECKING, Any, Literal, TypedDict

from loom import _checkout
from loom._section_split import SEPARATOR
from loom.cli_docs import (
    CLI_TEXT,
    EXIT_FAILED,
    EXIT_NEGATIVE,
    EXIT_OK,
    KNOWLEDGE_ADDRESS,
    REPO_HELP,
    Stop,
    add_command,
    address,
    client_channel,
    confirm_on_terminal,
    knowledge_address,
    line,
    need_terminal,
    on_terminal,
    one_repository,
    positive,
    print_text,
    refuse_not_applied,
    resolve_document,
    say,
    say_text,
    warn,
)
from loom.cli_docs_review import stale_draft_lines
from loom.cli_output import notes, print_note_lines, print_notes, session_words, shell_command
from loom.errors import LoomError, NotAppliedError, ValidationError

if TYPE_CHECKING:
    from loom.agent import Agent

STALE_LISTING_FILE = Path("~/.loom/docs-stale.json")
STALE_PAGE = 100  # documents one knowledge.list call asks for
STALE_LIMIT = 200  # documents `stale` lists unless --limit says otherwise
COMMIT_LIMIT = 1_000  # documents `confirm --commit` reads at most
READS_AT_ONCE = 8  # documents `confirm --commit` reads side by side
CONFIRM_BATCH = 50  # sections one knowledge.update_metadata confirms at most
COMMIT_CHARS = 12  # a commit as every line prints it
REFRESH_WAIT_S = 120  # how long `stale --refresh` waits for the repository's check
INDENT = "   "  # a row's lines after its first
# Claims under which the server grants admin on every namespace, whatever a grant says.
_ADMIN_CLAIMS = frozenset({"admin", "org_admin", "platform_admin"})
# What every open part of a mark is for `confirm --commit` to take it, by its flag.
_COMMIT_KINDS: Mapping[str, Callable[[Mapping[str, Any]], bool]] = {
    "moved": lambda p: p.get("state") == "moved",
    "body": lambda p: p.get("state") == "changed" and p.get("change_kind") == "body",
    "returned": lambda p: p.get("state") == "returned",
}
# What --seen-revision takes: the source, then its revision after the last `@`.
_SEEN_REVISION = re.compile(r"(.+)@([1-9][0-9]*)(:deleted)?")
# What --seen-decision takes: the decision's namespace and key, then the version read.
_SEEN_DECISION = re.compile(r"(?P<ns>[^\s/]+)/(?P<key>decision:[0-9a-f]{16})@(?P<v>[0-9]+)")


class SeenSourceRow(TypedDict):
    """One changed source of a built-from row, as listed."""

    namespace: str
    source_uri: str
    revision: int  # its revision now, as listed; its last revision when deleted
    deleted: bool


class SeenDecisionRow(TypedDict):
    """One changed decision of a decision mark's row, as listed."""

    namespace: str
    key: str
    version: int  # its version now, as listed


class StaleListingRow(TypedDict):
    """One numbered row of a `stale` listing, as `confirm --row` reads it back."""

    n: int  # the number printed
    namespace: str
    source_uri: str
    location: str  # what the row printed
    section: str  # the section's address; '' for the document level
    cause: Literal["code", "source", "decision"]
    trust: str  # how the listing counted the mark
    mark_id: str
    seen_commit: str  # a code mark's latest commit, as listed; '' for a built-from mark
    seen_sources: list[SeenSourceRow]  # a built-from mark: the changed sources a confirm names
    unavailable: bool  # a built-from mark: a source is no longer available (confirm the mark)
    seen_decisions: list[SeenDecisionRow]  # a decision mark: the decisions a confirm names
    changed_at: str  # when the mark last changed, as listed (ISO 8601)
    draft_ids: list[str]  # the document's open drafts, as listed


class StaleListing(TypedDict):
    server: str  # the base URL the listing was read from
    org: str
    saved_at: str
    rows: list[StaleListingRow]


@dataclass(frozen=True)
class Listed:
    """The stale documents of a scope, and the check states of the repositories they and
    the scope name."""

    rows: list[dict[str, Any]]
    checked: list[dict[str, Any]]
    mine_note: str = ""
    # What the pages read say the server did not apply or could not read, as lines.
    notes: tuple[str, ...] = ()

    def unknown(self, repo: str) -> list[dict[str, Any]]:
        """The check of `repo` when the server does not know it or the caller cannot read
        it; [] otherwise."""
        return [c for c in self.checked if c.get("reason") == "unknown" and c.get("repo") == repo]


@dataclass(frozen=True)
class _Document:
    """A document a confirm writes, as `knowledge.get` read it."""

    namespace: str
    source_uri: str
    read: Mapping[str, Any]
    # The namespace's document review policy: `agent_drafts` when it could not be read.
    review: str = "off"

    def where(self, section: str) -> str:
        return location(self.read.get("text_owner") or {}, self.source_uri, section)

    @property
    def name(self) -> str:
        owner = self.read.get("text_owner") or {}
        return str(owner.get("repo_path") or self.source_uri)


def add_stale_parser(actions: Any, common: argparse.ArgumentParser) -> None:
    p = add_command(
        actions,
        common,
        "stale",
        "list the sections whose code changed since they were written",
        description=__doc__,
    )
    p.add_argument(
        "--repo", help=f"{REPO_HELP} (default: the repository of this checkout's origin)"
    )
    p.add_argument("--mine", action="store_true", help="only documents you are responsible for")
    p.add_argument(
        "--by-commit", action="store_true", help="group the sections by the commit that marked them"
    )
    p.add_argument(
        "--refresh",
        action="store_true",
        help="with a repository: check its documents against its latest indexed code first",
    )
    p.add_argument(
        "--cause",
        choices=("code", "source", "decision"),
        help="only marks of this cause: code changed, a source changed, or a decision it rests "
        "on changed",
    )
    p.add_argument(
        "--limit",
        type=positive,
        default=STALE_LIMIT,
        metavar="N",
        help=f"list at most N documents (default {STALE_LIMIT})",
    )


def add_confirm_parser(actions: Any, common: argparse.ArgumentParser) -> None:
    p = add_command(
        actions,
        common,
        "confirm",
        "record that a section still holds after the change you read",
        description=__doc__,
    )
    p.add_argument(
        "target",
        nargs="?",
        metavar="document",
        help="knowledge:<namespace>/<source_uri>, a source_uri, or with --repo a path in the "
        "repository",
    )
    p.add_argument(
        "--repo", help=f"{REPO_HELP} (--commit: default the repository of this checkout's origin)"
    )
    where = p.add_mutually_exclusive_group()
    where.add_argument(
        "--section",
        metavar="HEADING",
        help='the section: its heading, or its heading path joined with " > "',
    )
    where.add_argument("--document", action="store_true", help="the document-level mark")
    p.add_argument(
        "--seen", type=_commit, metavar="COMMIT", help="the commit of the change you read"
    )
    p.add_argument(
        "--seen-revision",
        action="append",
        default=[],
        metavar="SOURCE@N",
        help="with --document, a page built from other documents: a changed source and the "
        "revision of it you read, as knowledge:<namespace>/<source_uri>@<n> (add :deleted for a "
        "deleted source's last revision); repeat it for each source",
    )
    p.add_argument(
        "--seen-decision",
        action="append",
        default=[],
        metavar="NS/decision:HEX@N",
        help="with --document, a document resting on decisions: a changed decision and the "
        "version of it you read, as <namespace>/decision:<hex>@<n>; repeat it for each decision",
    )
    p.add_argument(
        "--mark",
        action="append",
        default=[],
        metavar="MARK_ID",
        help="with --document, a page built from other documents: the mark whose sources are no "
        "longer available",
    )
    p.add_argument(
        "--row", type=positive, metavar="N", help="row N of the last stale listing printed as text"
    )
    p.add_argument(
        "--commit",
        type=_commit,
        metavar="COMMIT",
        help="each section this commit marked, with --moved, --body or --returned",
    )
    kind = p.add_mutually_exclusive_group()
    kind.add_argument(
        "--moved", dest="kind", action="store_const", const="moved", help="it only moved the code"
    )
    kind.add_argument(
        "--body",
        dest="kind",
        action="store_const",
        const="body",
        help="it changed only function bodies",
    )
    kind.add_argument(
        "--returned",
        dest="kind",
        action="store_const",
        const="returned",
        help="the code it changed is back as the text describes it (name the reverted commit)",
    )
    p.add_argument("--note", required=True, help="why the sections still hold")


def _commit(text: str) -> str:
    if not _checkout.COMMIT.fullmatch(text):
        raise argparse.ArgumentTypeError(f"expected a commit of 7 to 40 hex characters: {text!r}")
    return text.lower()


# ---- stale ----


async def run_stale(args: argparse.Namespace, agent: Agent) -> int:
    """The stale sections of the repository or the namespace, numbered, with what to run
    for each; the listing is saved for `confirm --row`."""
    if args.repo and args.namespace:
        warn("cli.scope_usage", cmd="stale")
        return EXIT_FAILED
    repo, row = args.repo or "", None
    if repo:
        row = await one_repository(agent, repo)
    elif not args.namespace and (origin := _checkout.origin_repo()):
        row = await one_repository(agent, origin)
        repo = row["namespace"] if row is not None else ""
    if args.refresh and row is not None:
        await _refresh(agent, row["namespace"])
    listing = stale_listing(
        agent, repo=repo, mine=args.mine, limit=args.limit, cause=args.cause or ""
    )
    if args.json:  # no confirm line is printed, so no role is read
        listed = await listing
        _forget_listing()  # its rows are not numbered, so `--row` must not read an older one
        whole = {"rows": listed.rows, "checked": listed.checked, "mine_note": listed.mine_note}
        print(json.dumps(whole, indent=2, default=str))
        print_note_lines(listed.notes)  # the object is built here and holds neither key
        return EXIT_FAILED if repo and listed.unknown(repo) else EXIT_OK
    roles, listed = await asyncio.gather(known_roles(agent, row), listing)
    here = _Here.read()
    _print_checked(listed.checked, row, here)
    if repo and listed.unknown(repo):
        print_note_lines(listed.notes)
        return EXIT_FAILED
    marks = [(r, m) for r in listed.rows for m in r.get("marks") or []]
    if marks:
        print(line(_counts(m for _, m in marks)))
    elif listed.mine_note:
        print(line(listed.mine_note))
    elif args.cause == "decision" and row is not None:
        print(line(CLI_TEXT["cli.stale_decision_hint"].format(repo=row["repo"])))
    copies = here.copies(listed.checked)
    groups = _grouped(marks) if args.by_commit else [("", marks)]
    rows = _print_rows(groups, roles, copies, session_words(args))
    _save_listing(
        StaleListing(
            server=agent.transport.base_url,
            org=agent.org,
            saved_at=datetime.now(UTC).isoformat(),
            rows=rows,
        )
    )
    print_note_lines(listed.notes)
    return EXIT_OK


async def _refresh(agent: Agent, code_namespace: str) -> None:
    """Check the repository against its latest indexed code; a refused check warns and
    the listing goes on."""
    try:
        await agent.call(
            "code.refresh",
            {"namespace": code_namespace, "wait": True, "wait_timeout_seconds": REFRESH_WAIT_S},
            timeout_s=REFRESH_WAIT_S + 30,
        )
    except LoomError as e:
        warn("cli.stale_refresh_refused", repo=code_namespace, message=e.detail.get("message") or e)


async def known_roles(agent: Agent, repo_row: Mapping[str, Any] | None) -> dict[str, str]:
    """The caller's role on each namespace it is known to hold one on: its active grants
    (`namespace.list_mine`), and the repository's trunk from its `code.repos` row. A
    namespace left out is unknown (a claim alone, a pending request, no grant, a failed
    read), as is every namespace under an admin claim: there the server decides."""
    claims = agent.transport.token_claims()
    if claims is not None and _ADMIN_CLAIMS & set(claims.roles):
        return {}
    roles: dict[str, str] = {}
    with contextlib.suppress(LoomError):
        for r in (await agent.call("namespace.list_mine", {})).get("rows") or []:
            if r.get("status") == "active" and r.get("role") != "jwt":
                roles.setdefault(r["namespace"], r["role"])
    if repo_row is not None and repo_row.get("my_role"):
        roles[repo_row["namespace"]] = repo_row["my_role"]
    return roles


async def stale_listing(
    agent: Agent, *, repo: str, mine: bool, limit: int, cause: str = ""
) -> Listed:
    """The stale documents of `repo` (else of the agent's namespace), oldest mark first,
    with an open mark of `cause` when set, up to `limit`; a server that does not support
    the listing ends the command."""
    rows: list[dict[str, Any]] = []
    checked: dict[str, dict[str, Any]] = {}
    said: list[str] = []
    note, cursor = "", None
    while len(rows) < limit:
        body: dict[str, Any] = {
            "stale": True,
            "order": "stale_since",
            "limit": min(STALE_PAGE, limit - len(rows)),
            **({"repo": repo} if repo else {}),
            **({"mine": True} if mine else {}),
            **({"cause": cause} if cause else {}),
            **({"cursor": cursor} if cursor else {}),
        }
        try:
            page = await agent.call("knowledge.list", body)
        except NotAppliedError as e:
            raise Stop(refuse_not_applied(e.fields, what="listed")) from e
        except ValidationError as e:
            if _names_field(e, "order"):
                raise Stop(refuse_not_applied(["order"], what="listed")) from e
            raise
        rows += page.get("rows") or []
        said += notes(page)
        for c in page.get("checked") or []:
            checked.setdefault(c["repo"], c)
        note = note or page.get("mine_note") or ""
        cursor = page.get("next_cursor")
        if not cursor:
            break
    return Listed(rows, list(checked.values()), note, tuple(dict.fromkeys(said)))


def _names_field(err: ValidationError, field: str) -> bool:
    """Whether the refused request's validation errors name `field`."""
    errors = err.detail.get("errors") or []
    return any(isinstance(e, Mapping) and field in (e.get("loc") or ()) for e in errors)


@dataclass(frozen=True)
class _Here:
    """The checkout the command runs in: its root and its origin's owner/name, '' for
    none."""

    root: str
    origin: str

    @classmethod
    def read(cls) -> _Here:
        root = _checkout.toplevel() or ""
        return cls(root, _checkout.owner_name(_checkout.origin_repo(root)) if root else "")

    def holds(self, check: Mapping[str, Any]) -> bool:
        """Whether the checked repository is this checkout's."""
        return bool(self.origin) and self.origin == str(check.get("name") or "").lower()

    def copies(self, checked: Sequence[Mapping[str, Any]]) -> _Copies:
        """The comparisons of this checkout's sections with trunk's marks, for the listed
        repositories that are the checkout's (none compares nothing)."""
        ids = frozenset(str(c.get("repo") or "") for c in checked if self.holds(c))
        return _Copies(_checkout.CheckoutCopies(self.root), ids)


def _print_checked(
    checked: Sequence[Mapping[str, Any]], row: Mapping[str, Any] | None, here: _Here
) -> None:
    """Each repository's check state as the server words it, with how far this checkout's
    trunk is past the commit checked and, for a writer of the listed repository, the
    hint that --refresh checks now."""
    writer = row is not None and row.get("my_role") in ("writer", "admin")
    for check in checked:
        text = str(check.get("note") or "")
        if here.holds(check):
            text += _ahead(here.root, str(check.get("checked_commit") or ""))
        if writer and row is not None and check.get("code_namespace") == row["namespace"]:
            text += CLI_TEXT["cli.stale_refresh_hint"]
        print(line(text))


def _ahead(root: str | None, commit: str) -> str:
    trunk = _checkout.trunk_ref(root)
    n = _checkout.commits_ahead(root, commit, trunk) if commit else None
    return CLI_TEXT["cli.stale_ahead"].format(trunk=trunk, n=n) if n else ""


def _counts(marks: Iterable[Mapping[str, Any]]) -> str:
    """The marks counted by how a list counts them, a class of no mark left out."""
    counted = Counter(m.get("trust") for m in marks)
    fields = {
        "a": counted["possibly_stale"],
        "b": counted["code_changed_body"],
        "m": counted["code_moved"],
        "r": counted["back"],
    }
    parts = CLI_TEXT["cli.stale_counts"].split(" · ")
    kept = [p for p in parts if any(fields[f] for _, f, _, _ in Formatter().parse(p) if f)]
    return " · ".join(kept).format_map(fields)


Marked = tuple[dict[str, Any], dict[str, Any]]  # a listed document and one of its marks


def _grouped(marks: Sequence[Marked]) -> list[tuple[str, list[Marked]]]:
    """The code marks by the commit that last changed them, each commit's header first,
    then the built-from marks under theirs; code marks whose commit you cannot read
    follow, under none."""
    groups: dict[str, list[Marked]] = {}
    built: list[Marked] = []
    for pair in marks:
        if pair[1].get("cause") == "source":
            built.append(pair)
        else:
            groups.setdefault(str(pair[1].get("latest_commit") or ""), []).append(pair)
    headed = [
        (
            CLI_TEXT["cli.stale_by_commit"].format(
                c=commit[:COMMIT_CHARS],
                author=pairs[0][1].get("latest_commit_author") or "",
                n=len(pairs),
            ),
            pairs,
        )
        for commit, pairs in groups.items()
        if commit
    ]
    if built:
        headed.append((CLI_TEXT["cli.stale_by_source"].format(n=len(built)), built))
    return headed + ([("", groups[""])] if "" in groups else [])


def _print_rows(
    groups: Sequence[tuple[str, Sequence[Marked]]],
    roles: Mapping[str, str],
    copies: _Copies,
    session: Sequence[str],
) -> list[StaleListingRow]:
    """Each mark as a numbered block: its location and class, the server's note, the
    commit's author, what this checkout's copy of the section means for it, and the line
    to act on it; the rows as printed. `session` holds the session options the run was
    given, which a confirm command carries."""
    listed: list[StaleListingRow] = []
    for header, pairs in groups:
        if header:
            print(line(header))
        for row, mark in pairs:
            n = len(listed) + 1
            where = _where(row, mark)
            print(line(f"{n}. {where}{_label(mark)}"))
            if note := mark.get("note"):
                print(line(INDENT + note))
            if author := mark.get("latest_commit_author"):
                print(line(INDENT + CLI_TEXT["cli.stale_by"].format(author=author)))
            verdict = copies.verdict(row, mark)
            if verdict == "changes":
                print(line(INDENT + CLI_TEXT["cli.stale_fixed"]))
            elif verdict == "predates":
                commit = str(mark["latest_commit"])[:COMMIT_CHARS]
                print(line(INDENT + CLI_TEXT["cli.stale_predates"].format(c=commit)))
            for waiting in stale_draft_lines(row, session):
                print(line(INDENT + waiting))
            act = (
                CLI_TEXT["cli.stale_fixed_confirm"]
                if verdict == "changes"
                else _act_line(row, mark, roles, session)
            )
            if act:
                print(line(INDENT + act))
            sources, unavailable = _source_seen(mark)
            listed.append(
                StaleListingRow(
                    n=n,
                    namespace=row["namespace"],
                    source_uri=row["source_uri"],
                    location=where,
                    section=mark["section"],
                    cause=mark["cause"],
                    trust=str(mark.get("trust") or ""),
                    mark_id=mark["mark_id"],
                    seen_commit=str(mark.get("latest_commit") or ""),
                    seen_sources=sources,
                    unavailable=unavailable,
                    seen_decisions=_decision_seen(mark),
                    changed_at=str(mark["changed_at"]),
                    draft_ids=[d["draft_id"] for d in row.get("open_drafts") or []],
                )
            )
    return listed


def _label(mark: Mapping[str, Any]) -> str:
    """The class a row names after its location: none for a possibly stale section, which
    is what a row is unless labelled; a page whose sources are back has a label of its
    own."""
    trust = str(mark.get("trust"))
    if trust == "back" and mark.get("cause") == "source":
        trust = "back_source"
    label = "" if trust == "possibly_stale" else CLI_TEXT.get(f"cli.label.{trust}", "")
    return f" {label}" if label else ""


@dataclass(frozen=True)
class _Copies:
    """This checkout's copies of the marked sections of its own repository (`ids`: the
    repository's ids), compared with git once per commit and file."""

    compare: _checkout.CheckoutCopies
    ids: frozenset[str]

    def verdict(
        self, row: Mapping[str, Any], mark: Mapping[str, Any]
    ) -> _checkout.Verdict | Literal[""]:
        """What this checkout's copy of the section means for a code mark of a document of
        the checkout's repository, compared with trunk's text (the mark's
        `section_sha256`) first; '' for any other mark, for a mark served without that
        hash (only a copy known to differ from trunk's can hold a change of the branch)
        and for a file not read."""
        owner = row.get("text_owner") or {}
        commit = str(mark.get("latest_commit") or "")
        path = str(owner.get("repo_path") or "")
        trunk_sha = str(mark.get("section_sha256") or "")
        if mark.get("cause") != "code" or not mark.get("section") or not commit or not path:
            return ""
        if owner.get("kind") != "repository" or owner.get("repo") not in self.ids or not trunk_sha:
            return ""
        section_path = [str(p) for p in mark.get("section_path") or []]
        verdict = self.compare.verdict(
            path,
            section_path,
            section_ordinal(mark),
            trunk_sha=trunk_sha,
            commit=commit,
            gone_names=gone_names(mark),
        )
        return verdict or ""


def section_ordinal(mark: Mapping[str, Any]) -> int:
    """The section's ordinal among siblings of its heading path, which its address names
    with ` [n]` after the joined path; 1 otherwise."""
    joined = SEPARATOR.join(str(p) for p in mark.get("section_path") or [])
    found = re.fullmatch(r"(.*) \[(\d+)\]", str(mark.get("section") or ""), re.DOTALL)
    return int(found.group(2)) if found and found.group(1) == joined else 1


def gone_names(mark: Mapping[str, Any]) -> list[str]:
    """The names the mark's open code parts say no longer resolve on trunk, as the hook's
    checkout lines name them: a missing or unresolved anchor's name as the text declares
    it, and a moved or changed definition's old name when it was renamed."""
    names: list[str] = []
    for p in mark.get("parts") or []:
        if p.get("closed") is None and (name := _gone_name(p)) and name not in names:
            names.append(name)
    return names


def _gone_name(part: Mapping[str, Any]) -> str:
    declared = str(part.get("declared") or "")
    was, place = part.get("was") or {}, part.get("place") or {}
    if part.get("state") in ("missing", "unresolved"):
        # The name the text cites: after `#` for `#Name` and `path#Name`.
        return declared.rpartition("#")[2] if part.get("kind") == "symbol" else declared
    renamed = was.get("name") and place and place.get("name") != was.get("name")
    return str(was["name"]) if part.get("state") in ("moved", "changed") and renamed else ""


def _act_line(
    row: Mapping[str, Any],
    mark: Mapping[str, Any],
    roles: Mapping[str, str],
    session: Sequence[str],
) -> str:
    """What the reader can do about the mark: who can check a change they cannot read,
    who can confirm when they cannot write the document, else the confirm line, whose
    command ends with `session`. Each word is quoted for a shell: a heading or an address
    holding a backtick, `$`, a quote or a space reaches the command as written."""
    if not mark.get("change_readable", True):
        return str(mark.get("cannot_check_note") or "")
    if roles.get(row["namespace"]) == "viewer":
        return CLI_TEXT["cli.stale_needs_writer"].format(namespace=row["namespace"])
    if mark.get("cause") == "source":
        cmd = shell_command(source_confirm_argv(row, mark), session)
        return CLI_TEXT["cli.stale_confirm_source"].format(cmd=cmd)
    if mark.get("cause") == "decision":
        cmd = shell_command(decision_confirm_argv(row, mark), session)
        return CLI_TEXT["cli.stale_confirm_decision"].format(cmd=cmd)
    return CLI_TEXT["cli.stale_confirm"].format(cmd=shell_command(confirm_argv(row, mark), session))


def confirm_argv(row: Mapping[str, Any], mark: Mapping[str, Any]) -> list[str]:
    """The confirm command of a code mark, with the document's full address so it names the
    same document from any directory and under any default namespace."""
    section = str(mark.get("section") or "")
    if not section:
        where = ["--document"]
    elif section.startswith("-"):  # argparse would read the value as an option
        where = [f"--section={section}"]
    else:
        where = ["--section", section]
    seen = str(mark["latest_commit"])[:COMMIT_CHARS]
    return ["loom", "docs", "confirm", *document_target(row), *where, "--seen", seen]


def source_confirm_argv(row: Mapping[str, Any], mark: Mapping[str, Any]) -> list[str]:
    """The confirm command of a built-from mark: the page's full address, each changed
    source as `knowledge:<namespace>/<source_uri>@<revision>` even in the page's own
    namespace, so the line names the same documents wherever it runs, then the mark when
    a source is no longer available."""
    sources, unavailable = _source_seen(mark)
    argv = ["loom", "docs", "confirm", *document_target(row), "--document"]
    for s in sources:
        deleted = ":deleted" if s["deleted"] else ""
        source = address(s["namespace"], s["source_uri"], qualified=True)
        argv += ["--seen-revision", f"{source}@{s['revision']}{deleted}"]
    return argv + (["--mark", mark["mark_id"]] if unavailable else [])


def decision_confirm_argv(row: Mapping[str, Any], mark: Mapping[str, Any]) -> list[str]:
    """The confirm command of a decision mark: the document's full address, then each
    changed decision the reader reads at its version now."""
    argv = ["loom", "docs", "confirm", *document_target(row), "--document"]
    for d in _decision_seen(mark):
        argv += ["--seen-decision", f"{d['namespace']}/{d['key']}@{d['version']}"]
    return argv


def _decision_seen(mark: Mapping[str, Any]) -> list[SeenDecisionRow]:
    """What a confirm of a decision mark names: each open part's decision the reader
    reads (`part.decision`, as the server serves it to a reader of it), at its version
    now; nothing for another mark."""
    if mark.get("cause") != "decision":
        return []
    return [
        SeenDecisionRow(namespace=d["namespace"], key=d["key"], version=int(d["version_now"]))
        for p in _open_parts(mark)
        if (d := p.get("decision") or {}).get("readable")
    ]


def _source_seen(mark: Mapping[str, Any]) -> tuple[list[SeenSourceRow], bool]:
    """What a confirm of a built-from mark names: each open part's source at the revision
    it sends (its revision now; its last one when deleted), and whether a part's source is
    no longer available; nothing for a code mark or for a reader who cannot read every
    source, who cannot check the change."""
    if mark.get("cause") != "source" or not mark.get("change_readable", True):
        return [], False
    parts = _open_parts(mark)
    sources = [
        SeenSourceRow(
            namespace=s["namespace"],
            source_uri=s["source_uri"],
            revision=int(s["revision_now"]),
            deleted=s["state"] == "deleted",
        )
        for p in parts
        if (s := p.get("source") or {}).get("readable")
    ]
    return sources, any(p.get("state") == "gone" for p in parts)


def _open_parts(mark: Mapping[str, Any]) -> list[Mapping[str, Any]]:
    return [p for p in mark.get("parts") or [] if p.get("closed") is None]


def document_target(row: Mapping[str, Any]) -> list[str]:
    """A listed document as a confirm names it: `<repo path> --repo <repo>` for a
    repository's document, else its knowledge address."""
    owner = row.get("text_owner") or {}
    path, repo = str(owner.get("repo_path") or ""), str(owner.get("repo_name") or "")
    if owner.get("kind") == "repository" and path and repo and not path.startswith("-"):
        return [path, "--repo", repo]
    return [f"{KNOWLEDGE_ADDRESS}{row['namespace']}/{row['source_uri']}"]


def _where(row: Mapping[str, Any], mark: Mapping[str, Any]) -> str:
    return location(row.get("text_owner") or {}, row["source_uri"], mark["section"])


def location(owner: Mapping[str, Any], source_uri: str, section: str) -> str:
    """Where a section is, as a person reads it: the repository path for a repository's
    document, else the document's address, then the section."""
    part = section or CLI_TEXT["cli.location_document"]
    path = owner.get("repo_path") if owner.get("kind") == "repository" else ""
    if path:
        return CLI_TEXT["cli.location_repository"].format(repo_path=path, section=part)
    return CLI_TEXT["cli.location"].format(uri=source_uri, section=part)


def _save_listing(listing: StaleListing) -> None:
    """Replace the saved listing atomically, readable by this user only."""
    path = STALE_LISTING_FILE.expanduser()
    path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    fd, tmp = tempfile.mkstemp(dir=path.parent, prefix=".docs-stale-")  # created 0600
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as f:
            json.dump(listing, f, indent=2)
        os.replace(tmp, path)
    except BaseException:
        with contextlib.suppress(OSError):
            os.unlink(tmp)
        raise


def _forget_listing() -> None:
    with contextlib.suppress(OSError):
        STALE_LISTING_FILE.expanduser().unlink(missing_ok=True)


def _saved_row(server: str, org: str, n: int) -> StaleListingRow | None:
    """Row `n` of the saved listing when it was read from `server` and `org`."""
    try:
        listing = json.loads(STALE_LISTING_FILE.expanduser().read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return None
    if not isinstance(listing, dict):
        return None
    if listing.get("server") != server or listing.get("org") != org:
        return None
    rows: list[StaleListingRow] = listing.get("rows") or []
    return next((r for r in rows if r.get("n") == n), None)


# ---- confirm ----


async def run_confirm(args: argparse.Namespace, agent: Agent) -> int:
    """Confirm the sections one form names; see the module's usage."""
    form = _form(args)
    if form is None:
        warn("cli.confirm_usage")
        return EXIT_FAILED
    if form == "row":
        return await _confirm_row(args, agent)
    if form == "commit":
        return await _confirm_commit(args, agent)
    entries = _seen_entries(args)
    if entries is None:
        return EXIT_FAILED
    namespace, source_uri = await resolve_document(
        agent, args.target, cmd="confirm", repo=args.repo or "", namespace=args.namespace or ""
    )
    read = await _read(agent, namespace, source_uri)
    if read is None:
        warn("cli.no_such_document", cmd="confirm", address=args.target)
        return EXIT_FAILED
    doc = await _document(agent, namespace, source_uri, read)
    return await _confirm_one(agent, args, doc, entries)


def _seen_entries(args: argparse.Namespace) -> list[dict[str, Any]] | None:
    """The entries of what the document form names as read: `--seen` alone for a code
    mark; with `--document`, each `--seen-revision` (a built-from mark) or each
    `--seen-decision` (a decision mark) in the order given, then at most one `--mark`.
    None after saying why the arguments name none of them."""
    built_from = bool(args.seen_revision or args.mark)
    if args.seen is not None and not (built_from or args.seen_decision):
        return [{"section": args.section or "", "seen_commit": args.seen}]
    mixed = args.seen is not None or bool(args.seen_revision and args.seen_decision)
    named = built_from or args.seen_decision
    if mixed or not named or not args.document or len(args.mark) > 1:
        warn("cli.confirm_seen_usage")
        return None
    entries: list[dict[str, Any]] = []
    for value in args.seen_revision:
        if (source := seen_source(value)) is None:
            warn("cli.confirm_bad_seen_revision")
            return None
        entries.append({"section": "", "seen_source": source})
    for value in args.seen_decision:
        if (decision := seen_decision(value)) is None:
            warn("cli.confirm_bad_seen_decision")
            return None
        entries.append({"section": "", "seen_decision": decision})
    return entries + [{"section": "", "mark_id": mark_id} for mark_id in args.mark]


def seen_decision(value: str) -> dict[str, Any] | None:
    """A `--seen-decision` value as the `seen_decision` it sends:
    `<namespace>/decision:<16 hex>@<version>`, hex in lower case; None for another form."""
    matched = _SEEN_DECISION.fullmatch(value)
    if matched is None:
        return None
    return {"namespace": matched["ns"], "key": matched["key"], "version": int(matched["v"])}


def seen_source(value: str) -> dict[str, Any] | None:
    """A `--seen-revision` value as the `seen_source` it sends: `<source>@<n>`, with
    `:deleted` for a deleted source's last revision, the source ending at the last `@`
    before the revision; `knowledge:<namespace>/<source_uri>` names its namespace, any
    other source is a source_uri in the page's namespace (null). None for another form."""
    matched = _SEEN_REVISION.fullmatch(value)
    if matched is None:
        return None
    source, revision, deleted = matched.groups()
    namespace, source_uri = knowledge_address(source) or (None, source)
    return {
        "namespace": namespace,
        "source_uri": source_uri,
        "revision": int(revision),
        "deleted": bool(deleted),
    }


def _form(args: argparse.Namespace) -> Literal["document", "row", "commit"] | None:
    """Which of the three forms the arguments name; None for a mix of them. A built-from
    mark's flags name the document form even without `--document`, so that its check
    says they need it."""
    names_part = (
        args.section is not None
        or args.document
        or bool(args.seen_revision or args.seen_decision or args.mark)
    )
    names_section = names_part or args.seen is not None
    if args.row is not None:
        alone = not (args.target or args.repo or args.commit or args.kind or names_section)
        return "row" if alone else None
    if args.commit is not None:
        return "commit" if args.kind and not (args.target or names_section) else None
    if args.target and names_part and not args.kind:
        return "document"
    return None


async def _confirm_row(args: argparse.Namespace, agent: Agent) -> int:
    """Confirm row N of the saved listing, unless its mark changed or closed since."""
    row = _saved_row(agent.transport.base_url, agent.org, args.row)
    if row is None:
        warn("cli.row_missing", n=args.row)
        return EXIT_FAILED
    read = await _read(agent, row["namespace"], row["source_uri"])
    marks = (read or {}).get("stale_sections") or []
    mark = next((m for m in marks if m.get("mark_id") == row["mark_id"]), None)
    if read is None or mark is None or _instant(mark["changed_at"]) > _instant(row["changed_at"]):
        say_text(args, "cli.row_changed", n=args.row)
        if mark is not None:
            say_text(args, "cli.row_changed_note", note=mark.get("note") or "")
        return EXIT_NEGATIVE
    entries = _row_entries(row)
    if not entries:  # the row named who can check the change, not a confirm line
        changed = CLI_TEXT["cli.row_changed"].format(n=args.row)
        print_text(args, mark.get("cannot_check_note") or changed)
        return EXIT_FAILED
    doc = await _document(agent, row["namespace"], row["source_uri"], read)
    return await _confirm_one(agent, args, doc, entries)


def _row_entries(row: StaleListingRow) -> list[dict[str, Any]]:
    """What a confirm of the listed row sends: a code mark's seen commit; a built-from
    mark's listed sources, then the mark when a source was no longer available; a decision
    mark's listed decisions. [] when the row printed who can check the change."""
    if row["cause"] == "code":
        seen = row["seen_commit"]
        return [{"section": row["section"], "seen_commit": seen}] if seen else []
    if row["cause"] == "decision":
        return [{"section": "", "seen_decision": dict(d)} for d in row["seen_decisions"]]
    entries: list[dict[str, Any]] = [
        {"section": "", "seen_source": dict(s)} for s in row["seen_sources"]
    ]
    return entries + ([{"section": "", "mark_id": row["mark_id"]}] if row["unavailable"] else [])


async def _confirm_commit(args: argparse.Namespace, agent: Agent) -> int:
    """Confirm, document by document, each section the commit marked whose every open
    part is of the kind named; a document the caller cannot write is left out."""
    repo = args.repo or _checkout.origin_repo()
    if not repo:
        warn("cli.repo_needed", cmd="confirm")
        return EXIT_FAILED
    listed, roles = await asyncio.gather(
        stale_listing(agent, repo=repo, mine=False, limit=COMMIT_LIMIT),
        _roles_of(agent, repo),
    )
    if unknown := listed.unknown(repo):
        print_text(args, unknown[0].get("note") or "")
        print_note_lines(listed.notes)
        return EXIT_FAILED
    kept: dict[tuple[str, str], list[Marked]] = {}
    for row in listed.rows:
        for mark in row.get("marks") or []:
            if _made_by(mark, args.commit, args.kind):
                kept.setdefault((row["namespace"], row["source_uri"]), []).append((row, mark))
    what = CLI_TEXT[f"cli.confirm_commit_what.{args.kind}"]
    n = sum(len(pairs) for pairs in kept.values())
    say_text(args, "cli.confirm_commit_list", n=n, c=args.commit[:COMMIT_CHARS], what=what)
    for pairs in kept.values():
        for row, mark in pairs:
            print_text(args, _where(row, mark))
    # --json prints the confirms' answers, which do not hold the listing's notes.
    print_note_lines(listed.notes)
    left = False
    writable: list[tuple[str, str]] = []
    for key in kept:
        if roles.get(key[0]) == "viewer":
            say_text(args, "cli.stale_needs_writer", namespace=key[0])
            left = True
        else:
            writable.append(key)
    reads = await _read_each(agent, writable)
    policies = {ns: await _review_policy(agent, ns) for ns in sorted({ns for ns, _ in writable})}
    docs: list[_Document] = []
    for key, read in zip(writable, reads, strict=True):
        if read is not None:
            docs.append(_Document(*key, read, policies[key[0]]))
            continue
        left = True  # deleted since the listing
        for row, mark in kept[key]:
            say_text(args, "cli.confirm_not_open", location=_where(row, mark))
    if any(_needs_terminal(d) for d in docs) and not on_terminal():
        return need_terminal("confirm")
    answers: list[dict[str, Any]] = []
    try:
        for doc in docs:
            why = _needs_terminal(doc)
            if why and not _agreed(doc, why):
                say_text(args, "cli.declined")
                left = True
                continue
            pairs = kept[(doc.namespace, doc.source_uri)]
            entries = [
                {"section": m["section"], "seen_commit": m["latest_commit"]} for _, m in pairs
            ]
            # A confirm stores no document row, so each batch is sent at the revision read.
            for start in range(0, len(entries), CONFIRM_BATCH):
                batch = entries[start : start + CONFIRM_BATCH]
                answers.append(await _send(agent, args, doc, batch))
                left |= _report(args, doc, answers[-1], batch) != EXIT_OK
    finally:  # a call refused part way leaves the earlier confirms standing: show them
        if args.json:
            print(json.dumps(answers, indent=2, default=str))
    return EXIT_NEGATIVE if left else EXIT_OK


async def _roles_of(agent: Agent, repo: str) -> dict[str, str]:
    return await known_roles(agent, await one_repository(agent, repo))


def _made_by(mark: Mapping[str, Any], commit: str, kind: str) -> bool:
    """Whether `commit` last changed the code mark and left each of its open parts as
    `kind` says."""
    parts = _open_parts(mark)
    return (
        mark.get("cause") == "code"
        and str(mark.get("latest_commit") or "").startswith(commit)
        and bool(parts)
        and all(_COMMIT_KINDS[kind](p) for p in parts)
    )


async def _read_each(agent: Agent, keys: Sequence[tuple[str, str]]) -> list[dict[str, Any] | None]:
    """`_read` of each (namespace, source_uri), in order, `READS_AT_ONCE` side by side."""
    reads: list[dict[str, Any] | None] = []
    for start in range(0, len(keys), READS_AT_ONCE):
        chunk = keys[start : start + READS_AT_ONCE]
        reads += await asyncio.gather(*(_read(agent, *key) for key in chunk))
    return reads


async def _read(agent: Agent, namespace: str, source_uri: str) -> dict[str, Any] | None:
    """What a confirm reads of the document (its revision, whether it is protected, its
    open marks) with its first line alone; None when it does not exist or the caller
    cannot read it."""
    answer = await agent.call(
        "knowledge.get",
        {"namespace": namespace, "source_uri": source_uri, "lines": {"start": 1, "end": 1}},
    )
    return answer if answer.get("found") else None


def _needs_terminal(doc: _Document) -> str:
    """The `cli.confirm_why.*` key of why a person at a terminal must confirm the
    document, which the server would refuse an agent; '' when anyone may."""
    if doc.read.get("protected"):
        return "cli.confirm_why.protected"
    return "cli.confirm_why.agent_drafts" if doc.review != "off" else ""


async def _review_policy(agent: Agent, namespace: str) -> str:
    """The namespace's Agent drafts policy as `namespace.get` answers it: `off` for a
    namespace with no registration, which it answers `found: false` with no rules;
    `agent_drafts` when it cannot be read, so a confirm a person's session would send past
    the review asks the person first."""
    try:
        space = await agent.call("namespace.get", {"namespace": namespace})
    except LoomError:
        return "agent_drafts"
    return str((space.get("document_rules") or {}).get("document_review") or "off")


async def _document(
    agent: Agent, namespace: str, source_uri: str, read: Mapping[str, Any]
) -> _Document:
    return _Document(namespace, source_uri, read, await _review_policy(agent, namespace))


def _agreed(doc: _Document, why: str) -> bool:
    prompt = CLI_TEXT["cli.confirm_prompt"].format(location=doc.name, why=CLI_TEXT[why])
    return confirm_on_terminal(prompt)


async def _confirm_one(
    agent: Agent, args: argparse.Namespace, doc: _Document, entries: list[dict[str, Any]]
) -> int:
    why = _needs_terminal(doc)
    if why and not on_terminal():
        return need_terminal("confirm")
    if why and not _agreed(doc, why):
        say_text(args, "cli.declined")
        return EXIT_NEGATIVE
    answer = await _send(agent, args, doc, entries)
    if args.json:
        print(json.dumps(answer, indent=2, default=str))
    return _report(args, doc, answer, entries)


async def _send(
    agent: Agent, args: argparse.Namespace, doc: _Document, entries: list[dict[str, Any]]
) -> dict[str, Any]:
    body: dict[str, Any] = {
        "namespace": doc.namespace,
        "source_uri": doc.source_uri,
        "confirm": entries,
        "note": args.note,
        "client_channel": client_channel(),
    }
    if doc.read.get("revision"):
        body["expected_revision"] = doc.read["revision"]
    try:
        return await agent.call("knowledge.update_metadata", body)
    except ValidationError as e:
        # a server without decision marks reads a seen_decision entry as a code one
        decided = any("seen_decision" in entry for entry in entries)
        if decided and e.detail.get("reason") == "seen_commit_required":
            raise Stop(refuse_not_applied(["seen_decision"], what="confirmed")) from e
        raise


def _report(
    args: argparse.Namespace,
    doc: _Document,
    answer: Mapping[str, Any],
    entries: Sequence[Mapping[str, Any]],
) -> int:
    """Print what the confirm did, unless --json printed the answer: each mark it cleared
    and each section it found no open mark on, or on a conflict the server's note (a
    conflict of the revision has none: each section is left, the document having changed
    since it was read), each location once (a page's sources share the document level),
    then what the answer says the server did not apply or could not read; 1 unless every
    section was confirmed."""
    conflict = bool(answer.get("conflict"))
    note = str(answer.get("note") or "") if conflict else ""
    cleared: list[str] = []
    not_open: list[str] = []
    raced = [e["section"] for e in entries] if conflict and not note else []
    if not conflict:
        cleared = [r["section"] for r in answer.get("marks_cleared") or []]
        results = answer.get("confirm_results") or []
        not_open = [r["section"] for r in results if r.get("result") == "not_open"]
    if not args.json:
        if note:
            print(line(note))
        for key, sections in (
            ("cli.confirm_done", cleared),
            ("cli.confirm_not_open", not_open),
            ("cli.confirm_revision_moved", raced),
        ):
            for section in dict.fromkeys(sections):
                say(key, location=doc.where(section))
        print_notes(answer)
    return EXIT_NEGATIVE if conflict or not_open else EXIT_OK


def _instant(text: str) -> datetime:
    at = datetime.fromisoformat(text)
    return at if at.tzinfo is not None else at.replace(tzinfo=UTC)
