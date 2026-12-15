"""`loom docs drafts`, `diff`, `publish`, `reject`, `protect`, `unprotect` and
`review-policy`: a person's review of agents' document drafts, and the rules that hold
them, from a terminal.

  loom docs drafts
  loom docs diff 3f2a9c1e --uri knowledge:team/runbooks/deploy.md
  loom docs publish --row 1 --note "checked the new wait"
  loom docs reject --row 2 --note "the limit is 5, not 50"
  loom docs protect runbooks/deploy.md
  loom docs protect --prefix rfc/
  loom docs review-policy agent_drafts --apply

`drafts` lists the open drafts of the namespace, numbered, and saves them, so `diff`,
`publish` and `reject` take `--row N`. A draft id names its document through `--uri`,
which matches its first characters against the document's drafts, else the saved drafts
or stale listing that holds it. Publishing, rejecting, protecting and changing the policy
are a person's acts: each needs a person at a terminal and asks before it sends anything;
under `--json` the answer of what was sent is printed and every other line goes to
standard error. Memory proposals are reviewed with `loom proposals`.
"""

from __future__ import annotations

import argparse
import contextlib
import difflib
import json
import os
import tempfile
from collections.abc import Mapping, Sequence
from datetime import UTC, datetime
from pathlib import Path
from typing import TYPE_CHECKING, Any, TypedDict

from loom import _invisible, _person_only, cli_docs
from loom.cli_curator import _plural
from loom.cli_docs import (
    CLI_TEXT,
    EXIT_FAILED,
    EXIT_NEGATIVE,
    EXIT_OK,
    KNOWLEDGE_ADDRESS,
    REPO_HELP,
    Stop,
    add_command,
    line,
    need_terminal,
    print_text,
    resolve_document,
    say,
    say_text,
    warn,
)
from loom.cli_output import print_notes, session_words, shell_command

if TYPE_CHECKING:
    from loom.agent import Agent

DRAFTS_LISTING_FILE = Path("~/.loom/docs-drafts.json")
DRAFTS_LIMIT = 500  # documents `drafts` asks for
ID_CHARS = 8  # a draft id as the listings print it
WHOLE_ID_CHARS = 36  # a whole draft id
COLLECTIONS_PAGE = 10_000  # collections one `collection.list` page asks for
CHILDREN_NAMED = 100  # child collections a line names, as `children_without` does
COLLECTION_PREFIX = "col-"  # a collection's name starts with it
_KINDS = ("process:", "human:", "user:", "agent:")


class DraftsListingRow(TypedDict):
    """One numbered open draft of a `drafts` listing, as `--row` reads it back."""

    row: int
    namespace: str
    source_uri: str
    draft_id: str
    content_sha256: str


class DraftsListing(TypedDict):
    server: str
    org: str
    saved_at: str
    rows: list[DraftsListingRow]


def add_parsers(actions: Any, common: argparse.ArgumentParser) -> None:
    p = add_command(
        actions,
        common,
        "drafts",
        "list the agents' document drafts waiting for review",
        description=__doc__,
    )
    p.add_argument("--mine", action="store_true", help="your own drafts, open and decided")
    for name, help_text in (
        ("diff", "show what a draft changes against the published revision"),
        ("publish", "publish a draft (a person, at a terminal)"),
        ("reject", "reject a draft with a note (a person, at a terminal)"),
    ):
        p = add_command(actions, common, name, help_text, description=__doc__)
        p.add_argument("draft_id", nargs="?", help="the draft's id, or its first 8 characters")
        p.add_argument("--row", type=cli_docs.positive, help="row N of `loom docs drafts`")
        p.add_argument(
            "--uri", help="the document: its source_uri or knowledge:<namespace>/<source_uri>"
        )
        if name != "diff":
            p.add_argument(
                "--note",
                required=name == "reject",
                default="",
                help="why, up to 500 characters" + ("" if name == "reject" else " (optional)"),
            )
    for name, help_text in (
        ("protect", "let only a person change a document or every document under a prefix"),
        ("unprotect", "remove a document's or a prefix's protection"),
    ):
        p = add_command(
            actions, common, name, f"{help_text} (a person, at a terminal)", description=__doc__
        )
        p.add_argument("target", nargs="?", help="the document: source_uri, address or path")
        p.add_argument("--prefix", help="an address prefix of the namespace or collection")
        p.add_argument("--repo", help=REPO_HELP)
    p = add_command(
        actions,
        common,
        "review-policy",
        "show or set whether agents' edits of published documents wait for a person",
        description=__doc__,
    )
    p.add_argument("policy", nargs="?", choices=("off", "agent_drafts"))
    p.add_argument("--apply", action="store_true", help="set it (a person, at a terminal)")


# ---- drafts ----


async def run_drafts(args: argparse.Namespace, agent: Agent) -> int:
    """The open drafts of the namespace by document, numbered and saved, then the drafts
    outdated or decided in the last 30 days."""
    flag = "my_drafts" if args.mine else "has_open_draft"
    answer = await agent.call(
        "knowledge.list", {"namespace": agent.namespace, flag: True, "limit": DRAFTS_LIMIT}
    )
    if args.json:
        print(json.dumps(answer, indent=2, default=str))
    drafts = answer.get("drafts") or []
    deltas = {
        d["draft_id"]: d.get("bytes_delta")
        for row in answer.get("rows") or []
        for d in row.get("open_drafts") or []
    }
    open_ = [d for d in drafts if d.get("state") == "open"]
    rows: list[DraftsListingRow] = []
    for d in sorted(open_, key=lambda d: (d["namespace"], d["source_uri"], d["created_at"])):
        n = len(rows) + 1
        rows.append(
            DraftsListingRow(
                row=n,
                namespace=d["namespace"],
                source_uri=d["source_uri"],
                draft_id=d["draft_id"],
                content_sha256=d.get("content_sha256", ""),
            )
        )
        if not args.json:
            say(
                "cli.review.draft_row_new" if creates(d) else "cli.review.draft_row",
                n=n,
                uri=d["source_uri"],
                id=d["draft_id"][:ID_CHARS],
                author=actor_label(d["author"], d.get("author_kind", "")),
                age=age(d["created_at"]),
                base=d.get("base_revision", 0),
                replaces=", ".join(d.get("replaces") or []),
                size=_size(deltas.get(d["draft_id"]), d.get("bytes", 0)),
                note=_invisible.escape(d.get("change_note") or ""),
            )
    _save(
        DraftsListing(
            server=agent.transport.base_url,
            org=agent.org,
            saved_at=datetime.now(UTC).isoformat(),
            rows=rows,
        )
    )
    ended = [d for d in drafts if d.get("state") != "open"]
    if not args.json:
        if not open_:
            say("cli.review.none")
        if ended:
            say("cli.review.decided_header")
        for d in ended:
            say(
                "cli.review.decided_row",
                id=d["draft_id"][:ID_CHARS],
                uri=d["source_uri"],
                state=d["state"],
                by=f" by {d['decided_by']}" if d.get("decided_by") else "",
                note=f": {_invisible.escape(d['note'])}" if d.get("note") else "",
            )
        print_notes(answer)
    return EXIT_OK


def creates(draft: Mapping[str, Any]) -> bool:
    """Whether the draft is a new document: base revision 0 with documents it replaces."""
    return not draft.get("base_revision") and bool(draft.get("replaces"))


def _size(delta: int | None, size: int) -> str:
    if delta is None:
        return f"{size} bytes"
    return f"{delta:+d} bytes"


# ---- diff, publish, reject ----


async def run_diff(args: argparse.Namespace, agent: Agent) -> int:
    """The draft's change note, authors, base and review lines, then its unified diff
    against the published revision, every invisible character escaped."""
    read = await _read_draft(args, agent, "diff")
    if args.json:
        print(json.dumps(read.answer, indent=2, default=str))
        return EXIT_OK
    read.header(args)
    for text in difflib.unified_diff(
        read.published.splitlines(),
        read.draft_text.splitlines(),
        fromfile=read.published_label,
        tofile=read.draft_label,
        lineterm="",
    ):
        print(line(_invisible.escape(text)))
    print_notes(read.answer)
    return EXIT_OK


async def run_publish(args: argparse.Namespace, agent: Agent) -> int:
    """Publish the draft after the person read its diff stat and review lines and said
    yes, approving the text read (its content_sha256)."""
    if not cli_docs.on_terminal():
        return need_terminal("publish")
    read = await _read_draft(args, agent, "publish")
    if read.state != "open":
        warn("cli.review.not_open", cmd="publish", id=read.short_id, state=read.state)
        return EXIT_FAILED
    plus, minus = read.stat()
    say_text(args, "cli.review.stat", plus=_plural(plus, "line"), minus=_plural(minus, "line"))
    read.header(args)
    review = read.review or {}
    live = int(review.get("live_revision") or 0)
    links_only = review.get("writes_revision") is False
    if creates(read.draft):
        prompt_key, revision = "cli.review.publish_prompt_new", 0
    elif links_only:
        prompt_key, revision = "cli.review.publish_prompt_links", live
    else:
        prompt_key, revision = "cli.review.publish_prompt", live + 1
    prompt = CLI_TEXT[prompt_key].format(id=read.short_id, uri=read.source_uri, revision=revision)
    if not cli_docs.confirm_on_terminal(prompt):
        say_text(args, "cli.declined")
        return EXIT_NEGATIVE
    answer = await _decide(agent, read, "publish", args.note, read.draft["content_sha256"])
    _done(
        args,
        answer,
        "cli.review.published"
        if _wrote_revision(answer["draft"])
        else "cli.review.published_links",
        shown=read.answer,
        id=read.short_id,
        uri=read.source_uri,
        revision=answer.get("revision", revision),
    )
    return EXIT_OK


async def run_reject(args: argparse.Namespace, agent: Agent) -> int:
    """Reject the draft with the person's note, after they said yes."""
    if not cli_docs.on_terminal():
        return need_terminal("reject")
    read = await _read_draft(args, agent, "reject")
    prompt = CLI_TEXT["cli.review.reject_prompt"].format(id=read.short_id, uri=read.source_uri)
    if not cli_docs.confirm_on_terminal(prompt):
        say_text(args, "cli.declined")
        return EXIT_NEGATIVE
    answer = await _decide(agent, read, "reject", args.note, "")
    _done(
        args,
        answer,
        "cli.review.rejected",
        shown=read.answer,
        id=read.short_id,
        uri=read.source_uri,
    )
    return EXIT_OK


def _wrote_revision(draft: Mapping[str, Any]) -> bool:
    """Whether the publish of `draft` wrote a revision: one of the live text that applied
    only its links records its base revision as the one it published."""
    return int(draft.get("published_revision") or 0) > int(draft.get("base_revision") or 0)


def _done(
    args: argparse.Namespace,
    answer: Mapping[str, Any],
    key: str,
    /,
    *,
    shown: Mapping[str, Any] | None = None,
    namespace: str = "",
    **fields: object,
) -> None:
    """The answer on standard output under --json, else the `CLI_TEXT[key]` line; then the
    collections inside `namespace` the answer names as lacking the rule; last the notes
    of `shown`, the read the person decided on, and of the answer unless it is on
    standard output."""
    if args.json:
        print(json.dumps(answer, indent=2, default=str))
    else:
        say(key, namespace=namespace, **fields)
    _children(args, namespace, answer.get("children_without") or [])
    print_notes(shown, None if args.json else answer)


async def _decide(
    agent: Agent, read: _DraftRead, decision: str, note: str, approved: str
) -> dict[str, Any]:
    answer: dict[str, Any] = await agent.call(
        "knowledge.draft_decide",
        {
            "namespace": read.namespace,
            "source_uri": read.source_uri,
            "draft_id": read.draft["draft_id"],
            "decision": decision,
            "approved_sha256": approved,
            "note": note,
            "client_channel": "cli",
        },
    )
    return answer


class _DraftRead:
    """A draft as `knowledge.get {draft_id}` answered it, with the published text."""

    def __init__(self, namespace: str, source_uri: str, answer: dict[str, Any]) -> None:
        self.namespace, self.source_uri, self.answer = namespace, source_uri, answer
        self.draft: dict[str, Any] = answer["draft"]
        self.review: dict[str, Any] | None = self.draft.get("review")
        self.short_id = self.draft["draft_id"][:ID_CHARS]
        self.state = str(self.draft.get("state") or "")
        self.published = str(answer.get("content") or "") if answer.get("found") else ""
        self.draft_text = str(self.draft.get("content") or "")
        author = actor_label(self.draft["author"], self.draft.get("author_kind", ""))
        self.draft_label = f"draft {self.short_id} ({author})"
        review = self.review or {}
        revision = review.get("live_revision") or answer.get("revision") or 0
        by = review.get("published_author") or ""
        kind = review.get("published_author_kind") or ""
        self.published_label = (
            f"revision {revision}" + (f" ({actor_label(by, kind)})" if by else "")
            if answer.get("found")
            else "no published document"
        )

    def stat(self) -> tuple[int, int]:
        """(lines added, lines removed) from the published text to the draft's, from the
        line matching `diff` prints: every changed line counts, a `---` one too."""
        matcher = difflib.SequenceMatcher(
            None, self.published.splitlines(), self.draft_text.splitlines()
        )
        plus = minus = 0
        for tag, i1, i2, j1, j2 in matcher.get_opcodes():
            if tag != "equal":
                minus += i2 - i1
                plus += j2 - j1
        return plus, minus

    def header(self, args: argparse.Namespace) -> None:
        """The change note, who wrote the draft and the published revision, the base and
        age, then what publishing does while the draft is open, else what became of it."""
        d = self.draft
        if d.get("change_note"):
            say_text(args, "cli.review.change_note", note=_invisible.escape(d["change_note"]))
        say_text(args, "cli.review.authors", draft=self.draft_label, published=self.published_label)
        base_key = "cli.review.base_new" if creates(d) else "cli.review.base"
        say_text(args, base_key, base=d.get("base_revision", 0), age=age(d["created_at"]))
        if self.state == "open":
            self._publishing(args)
        else:
            say_text(args, "cli.review.state", state=self.state, note=d.get("note") or "")
        if warning := _invisible.banner(self.published, self.draft_text):
            print_text(args, warning)

    def _publishing(self, args: argparse.Namespace) -> None:
        """The document publishing creates, those it marks replaced and the sources it
        records, those it no longer marks replaced and the sources it no longer records,
        the marks it clears and those it leaves, the drafts it outdates and the source
        whose next sync replaces it."""
        review = self.review or {}
        if creates(self.draft):
            say_text(args, "cli.review.creates", uri=self.source_uri)
        if replaced := review.get("replaces") or []:
            say_text(args, "cli.review.replaces")
            for r in replaced:
                key = "cli.review.replaced" if r.get("readable") else "cli.review.replaced_refused"
                say_text(args, key, name=self._name(r))
        self._sources(args, "cli.review.sources", review.get("derived_from"), refused=True)
        if unreplaced := review.get("ends_replaces") or []:
            say_text(args, "cli.review.unreplaces")
            for r in unreplaced:
                key = "cli.review.replaced" if r.get("readable") else "cli.review.unread"
                say_text(args, key, name=self._name(r))
        self._sources(args, "cli.review.unrecords", review.get("ends_derived_from"), refused=False)
        for key, marks in (
            ("cli.review.clears", review.get("clears_marks") or []),
            ("cli.review.after_draft", review.get("after_draft_marks") or []),
        ):
            if marks:
                say_text(args, key)
                for m in marks:
                    say_text(
                        args, "cli.review.mark", section=m.get("section") or "(whole document)"
                    )
        if outdates := review.get("outdates") or []:
            names = ", ".join(
                f"{o['draft_id'][:ID_CHARS]} ({actor_label(o['author'], o['author_kind'])})"
                for o in outdates
            )
            say_text(args, "cli.review.outdates", drafts=names)
        if source := review.get("synced_from"):
            say_text(args, "cli.review.synced", source=source)

    def _sources(
        self, args: argparse.Namespace, heading: str, sources: list[Any] | None, *, refused: bool
    ) -> None:
        """`heading` over each source of `sources` at the revision it names; one the
        reviewer cannot read is one their publish would refuse to record (`refused`), or
        one it stops recording."""
        if not sources:
            return
        say_text(args, heading)
        for s in sources:
            if not s.get("readable"):
                say_text(args, "cli.review.source_refused" if refused else "cli.review.unread")
                continue
            say_text(
                args,
                f"cli.review.source.{s['state']}",
                name=self._name(s),
                revision=s.get("revision", 0),
                now=s.get("revision_now", 0),
            )

    def _name(self, doc: Mapping[str, Any]) -> str:
        """A linked document's address, with its namespace when not the draft's."""
        ns, uri = doc.get("namespace") or self.namespace, doc.get("source_uri") or ""
        return uri if ns == self.namespace else f"{KNOWLEDGE_ADDRESS}{ns}/{uri}"


async def _read_draft(args: argparse.Namespace, agent: Agent, cmd: str) -> _DraftRead:
    """The draft the arguments name, read with its text and review; ends the command
    when it names none or the server answers none."""
    namespace, source_uri, draft_id = await _address(args, agent, cmd)
    answer = await agent.call(
        "knowledge.get",
        {"namespace": namespace, "source_uri": source_uri, "draft_id": draft_id},
    )
    if not answer.get("draft"):
        print_notes(answer)  # a failed drafts read answers no draft too, and notes it
        warn(
            "cli.review.no_draft",
            cmd=cmd,
            id=draft_id[:ID_CHARS],
            address=f"{KNOWLEDGE_ADDRESS}{namespace}/{source_uri}",
        )
        raise Stop(EXIT_FAILED)
    return _DraftRead(namespace, source_uri, answer)


async def _address(args: argparse.Namespace, agent: Agent, cmd: str) -> tuple[str, str, str]:
    """(namespace, source_uri, draft_id) of the draft: row N of the saved drafts listing,
    or the id with `--uri`, else the saved drafts or stale listing that holds it."""
    if args.row is not None:
        row = next((r for r in _saved(agent) if r["row"] == args.row), None)
        if row is None:
            warn("cli.review.row_missing", cmd=cmd, n=args.row)
            raise Stop(EXIT_FAILED)
        return row["namespace"], row["source_uri"], row["draft_id"]
    if not args.draft_id:
        warn("cli.review.usage", cmd=cmd)
        raise Stop(EXIT_FAILED)
    if args.uri:
        namespace, source_uri = await resolve_document(
            agent, args.uri, cmd=cmd, namespace=args.namespace or ""
        )
        return namespace, source_uri, await _whole_id(agent, namespace, source_uri, args, cmd)
    listed = [
        *((r["namespace"], r["source_uri"], r["draft_id"]) for r in _saved(agent)),
        *_stale_drafts(agent),
    ]
    known = sorted({hit for hit in listed if hit[2].startswith(args.draft_id)})
    if len(known) == 1:
        return known[0]
    warn("cli.diff_needs_uri", cmd=cmd)
    raise Stop(EXIT_FAILED)


async def _whole_id(
    agent: Agent, namespace: str, source_uri: str, args: argparse.Namespace, cmd: str
) -> str:
    """The whole id of the document's draft whose id starts with `args.draft_id`, matched
    against the drafts of the last 30 days `knowledge.get` serves a writer; ends the
    command when none or several match."""
    if len(args.draft_id) == WHOLE_ID_CHARS:
        return str(args.draft_id)
    answer = await agent.call("knowledge.get", {"namespace": namespace, "source_uri": source_uri})
    ids = {
        str(d["draft_id"])
        for d in answer.get("drafts") or []
        if str(d["draft_id"]).startswith(args.draft_id)
    }
    if len(ids) == 1:
        return ids.pop()
    print_notes(answer)
    key = "cli.review.id_ambiguous" if ids else "cli.review.no_draft"
    warn(key, cmd=cmd, id=args.draft_id, address=f"{KNOWLEDGE_ADDRESS}{namespace}/{source_uri}")
    raise Stop(EXIT_FAILED)


def _saved(agent: Agent) -> list[DraftsListingRow]:
    """The rows of the saved drafts listing when it was read from this server and org."""
    listing = _load(DRAFTS_LISTING_FILE)
    if listing.get("server") != agent.transport.base_url or listing.get("org") != agent.org:
        return []
    return list(listing.get("rows") or [])


def _stale_drafts(agent: Agent) -> list[tuple[str, str, str]]:
    """(namespace, source_uri, draft_id) of each open draft the saved stale listing named."""
    from loom import cli_docs_marks

    listing = _load(cli_docs_marks.STALE_LISTING_FILE)
    if listing.get("server") != agent.transport.base_url or listing.get("org") != agent.org:
        return []
    return [
        (r["namespace"], r["source_uri"], d)
        for r in listing.get("rows") or []
        for d in r.get("draft_ids") or []
    ]


def _load(path: Path) -> dict[str, Any]:
    try:
        found = json.loads(path.expanduser().read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return {}
    return found if isinstance(found, dict) else {}


def _save(listing: DraftsListing) -> None:
    """Replace the saved drafts listing atomically, readable by this user only."""
    path = DRAFTS_LISTING_FILE.expanduser()
    path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    fd, tmp = tempfile.mkstemp(dir=path.parent, prefix=".docs-drafts-")  # created 0600
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as f:
            json.dump(listing, f, indent=2)
        os.replace(tmp, path)
    except BaseException:
        with contextlib.suppress(OSError):
            os.unlink(tmp)
        raise


# ---- protect, unprotect ----


async def run_protect(args: argparse.Namespace, agent: Agent) -> int:
    return await _protection(args, agent, on=True)


async def run_unprotect(args: argparse.Namespace, agent: Agent) -> int:
    return await _protection(args, agent, on=False)


async def _protection(args: argparse.Namespace, agent: Agent, *, on: bool) -> int:
    """Protect, or remove the protection of, one document or an address prefix of the
    namespace or collection, after the person read the limit and said yes."""
    cmd = "protect" if on else "unprotect"
    if bool(args.target) == bool(args.prefix is not None):
        warn("cli.review.protect_usage", cmd=cmd)
        return EXIT_FAILED
    if not cli_docs.on_terminal():
        return need_terminal(cmd)
    _limit(args, agent)
    if not args.target:
        return await _prefix(args, agent, on=on)
    namespace, source_uri = await resolve_document(
        agent, args.target, cmd=cmd, repo=args.repo or "", namespace=args.namespace or ""
    )
    what = f"{KNOWLEDGE_ADDRESS}{namespace}/{source_uri}"
    if not _asked(args, on, what):
        return EXIT_NEGATIVE
    answer = await agent.call(
        "knowledge.update_metadata",
        {
            "namespace": namespace,
            "source_uri": source_uri,
            "protected": on,
            "client_channel": "cli",
        },
    )
    _done(args, answer, "cli.review.protected" if on else "cli.review.unprotected", what=what)
    return EXIT_OK


async def _prefix(args: argparse.Namespace, agent: Agent, *, on: bool) -> int:
    namespace = args.namespace or agent.namespace
    space = await _registered(agent, namespace, "protect" if on else "unprotect")
    rules = space.get("document_rules") or {}
    stored = [str(p["prefix"]) for p in rules.get("protected_prefixes") or []]
    what = CLI_TEXT["cli.review.prefix_what"].format(prefix=args.prefix, namespace=namespace)
    if (args.prefix in stored) == on:
        key = "cli.review.prefix_unchanged" if on else "cli.review.prefix_absent"
        say_text(args, key, what=what)
        return EXIT_OK
    if not _asked(args, on, what):
        return EXIT_NEGATIVE
    prefixes = [*stored, args.prefix] if on else [p for p in stored if p != args.prefix]
    answer = await _set_rules(agent, namespace, space, {"protected_prefixes": prefixes})
    key = "cli.review.protected" if on else "cli.review.unprotected"
    _done(args, answer, key, namespace=namespace, what=what)
    return EXIT_OK


def _asked(args: argparse.Namespace, on: bool, what: str) -> bool:
    key = "cli.review.protect_prompt" if on else "cli.review.unprotect_prompt"
    if cli_docs.confirm_on_terminal(CLI_TEXT[key].format(what=what)):
        return True
    say_text(args, "cli.declined")
    return False


def _limit(args: argparse.Namespace, agent: Agent) -> None:
    """The limit of what Loom tells apart, and on a server without sign-in what the rules
    hold against."""
    print_text(args, _person_only.LIMIT_TEXT)
    if agent.transport.token_claims() is None:
        print_text(args, _person_only.SINGLE_USER_TEXT)


async def _registered(agent: Agent, namespace: str, cmd: str) -> dict[str, Any]:
    """namespace.get's answer for `namespace`; ends the command when no namespace or
    collection by that name is registered, which a namespace.register would create."""
    space: dict[str, Any] = await agent.call("namespace.get", {"namespace": namespace})
    if not space.get("found"):
        warn("cli.review.namespace_unknown", cmd=cmd, namespace=namespace)
        raise Stop(EXIT_FAILED)
    return space


async def _set_rules(
    agent: Agent, namespace: str, space: Mapping[str, Any], fields: dict[str, Any]
) -> dict[str, Any]:
    """Store `fields` of the document rules: a collection's through
    collection.document_rules_set, a namespace's through namespace.register with its
    stored owner and tags (a register replaces the tags whole)."""
    if namespace.startswith(COLLECTION_PREFIX):
        body = {"namespace": namespace, **fields, "client_channel": "cli"}
        answer: dict[str, Any] = await agent.call("collection.document_rules_set", body)
        return answer
    stored = {"owner_email": space.get("owner_email") or "", "tags": space.get("tags") or []}
    answer = await agent.call("namespace.register", {"namespace": namespace, **stored, **fields})
    return answer


def _children(args: argparse.Namespace, namespace: str, names: list[str]) -> None:
    """The collections inside a collection that lack the rule."""
    if names:
        say_text(args, "cli.review.children_without", namespace=namespace, names=", ".join(names))


async def _without_agent_drafts(agent: Agent, namespace: str) -> list[str]:
    """The collections below the collection `namespace`, at any depth, that the caller
    reads and that hold Agent drafts off, nearest first, then by name: those
    `children_without` names once Agent drafts are set on it."""
    rows: list[dict[str, Any]] = []
    cursor = None
    while True:
        page = await agent.call(
            "collection.list",
            {"limit": COLLECTIONS_PAGE, **({"cursor": cursor} if cursor else {})},
        )
        rows += page.get("collections") or []
        if not (cursor := page.get("next_cursor")):
            break
    children: dict[str, list[dict[str, Any]]] = {}
    for r in rows:
        children.setdefault(r["parent"], []).append(r)
    out: list[str] = []
    level = [namespace]
    while level and len(out) < CHILDREN_NAMED:
        below = sorted(
            (c for ns in level for c in children.get(ns, [])), key=lambda c: c["namespace"]
        )
        out += [
            c["namespace"]
            for c in below
            if ((c.get("document_rules") or {}).get("document_review") or "off") == "off"
        ]
        level = [c["namespace"] for c in below]
    return out[:CHILDREN_NAMED]


# ---- review-policy ----


async def run_review_policy(args: argparse.Namespace, agent: Agent) -> int:
    """Print the stored policy; with a value, what setting it does and the collections
    below that it leaves without the rule; with --apply, set it after the person said yes."""
    namespace = args.namespace or agent.namespace
    space = await _registered(agent, namespace, "review-policy")
    rules = space.get("document_rules") or {}
    stored = str(rules.get("document_review") or "off")
    if args.policy is None:
        set_by = rules.get("review_set_by") or ""
        by = f" (set by {set_by}, {rules.get('review_set_at') or ''})" if set_by else ""
        _done(args, space, "cli.review.policy", namespace=namespace, policy=stored, by=by)
        return EXIT_OK
    if args.policy == stored:
        say_text(args, "cli.review.policy_unchanged", namespace=namespace, policy=stored)
        return EXIT_OK
    say_text(
        args,
        "cli.review.policy_change",
        namespace=namespace,
        policy=args.policy,
        what=CLI_TEXT[f"cli.review.policy_what.{args.policy}"],
    )
    _limit(args, agent)
    if not args.apply:
        if args.policy != "off" and namespace.startswith(COLLECTION_PREFIX):
            _children(args, namespace, await _without_agent_drafts(agent, namespace))
        say_text(
            args,
            "cli.review.policy_apply",
            cmd=shell_command(
                ["loom", "docs", "review-policy", args.policy, "--apply", "--namespace", namespace],
                session_words(args),
            ),
        )
        return EXIT_OK
    if not cli_docs.on_terminal():
        return need_terminal("review-policy")
    prompt = CLI_TEXT["cli.review.policy_prompt"].format(namespace=namespace, policy=args.policy)
    if not cli_docs.confirm_on_terminal(prompt):
        say_text(args, "cli.declined")
        return EXIT_NEGATIVE
    answer = await _set_rules(agent, namespace, space, {"document_review": args.policy})
    _done(args, answer, "cli.review.policy_done", namespace=namespace, policy=args.policy)
    return EXIT_OK


# ---- what the listings print ----


def actor_label(actor: str, kind: str) -> str:
    """An author as a person reads it: the account without its kind prefixes (an end
    user's `human:user:<id>` has two), and whether a person or an agent wrote it."""
    name = actor
    while name.startswith(_KINDS):
        name = name.split(":", 1)[1]
    return f"{name} ({kind})" if kind else name


def age(at: str) -> str:
    """How long ago `at` (ISO 8601, UTC when it names no zone) was, in its largest unit."""
    then = datetime.fromisoformat(at)
    if then.tzinfo is None:
        then = then.replace(tzinfo=UTC)
    return age_of(int((datetime.now(UTC) - then).total_seconds()))


def age_of(seconds: int) -> str:
    for unit, size in (("d", 86_400), ("h", 3_600), ("min", 60)):
        if seconds >= size:
            return f"{seconds // size} {unit}"
    return f"{max(seconds, 0)} s"


def stale_draft_lines(row: Mapping[str, Any], session: Sequence[str]) -> list[str]:
    """The line `loom docs stale` prints under a document's marks for each open draft of
    it: who wrote it, how long ago, and the diff command, with the full address and the
    session options the run was given."""
    out = []
    for d in row.get("open_drafts") or []:
        cmd = shell_command(
            [
                "loom",
                "docs",
                "diff",
                d["draft_id"],
                "--uri",
                f"{KNOWLEDGE_ADDRESS}{row['namespace']}/{row['source_uri']}",
            ],
            session,
        )
        author = actor_label(d["author"], d.get("author_kind", ""))
        out.append(
            CLI_TEXT["cli.stale_draft"].format(author=author, age=age_of(d["age_s"]), cmd=cmd)
        )
    return out
