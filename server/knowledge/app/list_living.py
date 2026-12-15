"""knowledge.list for living documents: the stale list (`stale`, `repo`, `cause`, order
`stale_since`), `mine`, `rests_on`, and what every page carries: where each row's text
is changed, its open marks and the repositories its sections track, its open drafts to a
writer of its namespace, and the check state of the repositories those name (`checked`).

A stale, `mine` or `rests_on` list covers a namespace's own documents: it never reads the
mirrored leg. A source's copy on another list reads its marks at the address it is
stored at (`stored_at`) and holds no draft. A mark or draft read that fails leaves those out and
notes it; it never fails the list.
"""

from __future__ import annotations

import asyncio
import json
from collections.abc import Callable, Iterable, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import datetime
from functools import cached_property
from typing import TYPE_CHECKING, Any

from server.auth import authz
from server.core.background import bounded_gather
from server.core.cursors import decode_bound_cursor, encode_bound_cursor
from server.core.datetimes import naive_utc_now, naive_utc_now_ms
from server.core.error_summary import error_summary
from server.core.errors import ValidationError
from server.core.tag_sql import list_tag_filter
from server.knowledge.api.models_anchors import CheckStateOut
from server.knowledge.app import document_rules, drafts, marks_read
from server.knowledge.app.code_readers import repo_display_names
from server.knowledge.app.document_rules import ReaderDoc
from server.knowledge.app.marks_read import Key, PageMarks, ServedDocumentMarks
from server.knowledge.domain import decision_links, mark_notes, source_fields
from server.knowledge.domain.date_range import date_range
from server.knowledge.domain.decision_links import DecisionRef
from server.knowledge.domain.document_review import NO_RULES, ReviewRules
from server.knowledge.domain.drafts import OpenDraft, OpenRow
from server.knowledge.domain.mark_notes import CheckView, WriteMode
from server.knowledge.domain.sections import SectionLookup
from server.knowledge.domain.text_owner import TextOwner, text_owner
from server.knowledge.store import document_links, document_marks, document_parses
from server.knowledge.store import documents as documents_repo
from server.observability import degradations

if TYPE_CHECKING:
    from server.knowledge.api.models_knowledge import KnowledgeListInput
    from server.knowledge.app.copy_freshness import Withheld
    from server.knowledge.store.documents import DocumentListRow, DocumentOwnerRow
    from server.memory.app.stewardship import Attention

STALE_SINCE = "stale_since"
# Namespaces whose stewardship is derived at once, each holding up to two statements, so a
# `mine` list over many namespaces keeps the process's ClickHouse slots for other requests.
ATTENTION_CONCURRENCY = 8  # not a setting: bounds this read's concurrent statements
# A stale list's keyset: whether every open mark sorts last, the oldest open alarm, and
# the document's address.
StaleBound = tuple[bool, datetime, str, str]
Term = Callable[[dict[str, Any]], str]


def refuse_unpaired(input: KnowledgeListInput) -> None:
    """422 for a field that lists stale sections sent without `stale: true`."""
    if input.repo and not input.stale:
        reason = "repo_needs_stale"
    elif input.cause and not input.stale:
        reason = "cause_needs_stale"
    elif input.order == STALE_SINCE and not input.stale:
        reason = "stale_since_needs_stale"
    else:
        return
    raise ValidationError(mark_notes.REFUSALS[reason], reason=reason)


def both(*terms: Term | None) -> Term:
    """One `exclude` term that holds where each of `terms` holds; '' when none adds one."""

    def term(params: dict[str, Any]) -> str:
        made = (t(params) for t in terms if t is not None)
        return " AND ".join(t for t in made if t)

    return term


def hidden_filters(input: KnowledgeListInput) -> tuple[documents_repo.HiddenFilter, ...]:
    """The hidden-text filters the list asks for (`documents.hidden_sql`)."""
    asked: tuple[tuple[documents_repo.HiddenFilter, bool], ...] = (
        ("holds", input.holds_hidden_text),
        ("not_checked", input.hidden_not_checked),
    )
    return tuple(f for f, on in asked if on)


# ---- Selection ----


@dataclass(frozen=True)
class Selection:
    """What a stale or `mine` list keeps, decided before its rows are read."""

    stale: bool = False
    repo_id: str = ""  # the `repo` filter's repository
    cause: str = ""  # the `cause` filter: the open mark's cause; '' for any
    # knowledge.list's `rests_on` filter (`document_links.resting_term`); None without it
    rests_on: Term | None = None
    # The documents the caller is responsible for; None without `mine`.
    mine: frozenset[Key] | None = None
    # With `mine`: namespace -> its items under stewardship, read before the rows; None
    # without.
    attention: Mapping[str, Attention | None] | None = None
    # The repositories the namespaces' documents are scoped to, readable or not: `checked`
    # names the readable ones.
    scope_repos: tuple[str, ...] = ()
    # Answered first in `checked` whatever the rows: the `repo` the server does not know
    # or the caller cannot read.
    unknown: tuple[CheckView, ...] = ()
    nothing: bool = False  # no row to read
    mine_note: str = ""
    # knowledge.list's draft filters (`drafts.ListSelection.term`); None without them
    drafts: Term | None = None
    # knowledge.list's `protected` filter (`ListRequest.protected_term`); None without it
    protected: Term | None = None

    @property
    def active(self) -> bool:
        return self.stale or self.mine is not None

    def exclude(self, org: str, namespaces: Sequence[str], withheld: Term) -> Term:
        """The `exclude` of the list read: the withheld copies, and the documents with an
        open mark, those the caller is responsible for and those the draft and protection
        filters keep, when asked."""
        opened = (
            document_marks.open_documents_term(org, namespaces, self.repo_id, self.cause)
            if self.stale
            else None
        )
        return both(withheld, opened, self.rests_on, self._mine_term(), self.drafts, self.protected)

    def documents_term(
        self, input: KnowledgeListInput, namespaces: Sequence[str], withheld: Withheld
    ) -> Term | None:
        """The stale list's document filter: only when a filter of the documents is set
        (a document a page drops for having no live row is read past)."""
        hidden = hidden_filters(input)
        if not (
            input.tags
            or input.tags_none
            or input.since
            or input.until
            or input.property_equals
            or hidden
            or input.exclude_replaced
            or withheld.pairs
            or withheld.unread
            or self.mine is not None
            or self.rests_on is not None
            or self.drafts is not None
            or self.protected is not None
        ):
            return None
        return documents_repo.documents_term(
            input.org,
            namespaces,
            include_superseded=input.include_superseded,
            tag_filter=list_tag_filter(input.tags, every=input.tags_every),
            tags_none=input.tags_none,
            dated=date_range(input.since, input.until),
            property_equals=input.property_equals,
            exclude_replaced=input.exclude_replaced,
            exclude=both(
                withheld.sql, self.rests_on, self._mine_term(), self.drafts, self.protected
            ),
            hidden=hidden,
        )

    def _mine_term(self) -> Term | None:
        return documents_repo.addresses_term("mine", self.mine) if self.mine is not None else None


async def select(
    input: KnowledgeListInput, namespaces: Sequence[str], *, repo_id: str, unknown: bool
) -> Selection:
    """The selection of a list: only `rests_on`'s without `stale` and `mine`. `repo_id` is
    the `repo` filter's repository; `unknown` says `repo` named none the caller reads."""
    if unknown:
        return Selection(stale=True, unknown=(marks_read.unknown_check(input.repo),), nothing=True)
    rests_on = _rests_on_term(input, namespaces) if input.rests_on else None
    if not input.stale and not input.mine:
        return Selection(rests_on=rests_on)
    attention, scope = await asyncio.gather(
        _attention(input.org, namespaces, listed=True) if input.mine else asyncio.sleep(0, None),
        document_parses.repos_of_namespaces(input.org, namespaces)
        if input.stale and not repo_id
        else asyncio.sleep(0, []),
    )
    mine = await _mine(input.org, attention) if attention is not None else None
    # Nothing yours in the namespaces read; with no namespace, `mine` is not why it is empty.
    none_mine = bool(namespaces) and mine is not None and not mine
    return Selection(
        stale=input.stale,
        repo_id=repo_id,
        cause=input.cause or "",
        rests_on=rests_on,
        mine=mine,
        attention=attention,
        scope_repos=tuple(scope),
        nothing=not namespaces or none_mine,
        mine_note=mark_notes.mine_none(namespaces) if none_mine else "",
    )


def rests_on_ref(input: KnowledgeListInput, namespaces: Sequence[str]) -> DecisionRef:
    """The `rests_on` filter's decision: a bare key in the list's one namespace; 422
    `rests_on_invalid` for another form, `rests_on_needs_namespace` for a bare key in a
    list over several namespaces."""
    home = namespaces[0] if len(namespaces) == 1 else ""
    ref = decision_links.parse_ref(input.rests_on, home)
    if ref is None:
        reason = "rests_on_invalid"
        raise ValidationError(mark_notes.REFUSALS[reason], reason=reason)
    if not ref.namespace:
        reason = "rests_on_needs_namespace"
        raise ValidationError(mark_notes.REFUSALS[reason].format(key=ref.key), reason=reason)
    return ref


def _rests_on_term(input: KnowledgeListInput, namespaces: Sequence[str]) -> Term:
    ref = rests_on_ref(input, namespaces)
    return document_links.resting_term(input.org, ref.namespace, ref.key)


async def _attention(
    org: str, namespaces: Sequence[str], *, listed: bool
) -> dict[str, Attention | None]:
    """Each namespace's items under stewardship, one derivation each. For `mine`, a
    namespace one read cannot derive fails the list (never a cut list served as whole);
    for a stale list it only leaves its stewards unread, noted."""
    from server.memory.app import stewardship

    now = naive_utc_now()

    async def one(namespace: str) -> Attention | None:
        if listed:
            return await stewardship.listed_attention(org, namespace, now)
        try:
            derived = await stewardship.attention(org, namespace, now)
        except Exception as e:  # noqa: BLE001 — the steward columns must not sink the stale list
            degradations.partial("knowledge.list", "stewards_unread", error_summary(e))
            return None
        if derived.too_large:
            degradations.partial("knowledge.list", "stewards_unread", f"{namespace}: too large")
            return None
        return derived

    found = await bounded_gather(ATTENTION_CONCURRENCY, (one(ns) for ns in namespaces))
    return dict(zip(namespaces, found, strict=True))


async def _mine(org: str, attention: Mapping[str, Attention | None]) -> frozenset[Key]:
    from server.memory.app import stewardship

    spellings = await stewardship.caller_spellings(org)
    return frozenset(
        (ns, item.target_key)
        for ns, derived in attention.items()
        if derived is not None
        for item in derived.items
        if item.target_kind == "document" and stewardship.is_mine(item, spellings)
    )


# ---- The stale_since order ----


async def stale_since_page(
    input: KnowledgeListInput,
    namespaces: Sequence[str],
    selection: Selection,
    *,
    after: StaleBound | None,
    withheld: Withheld,
    scope: list[str],
) -> tuple[list[Key], str | None]:
    """The addresses of a page of the stale list, the oldest open mark first, and the
    cursor past them, bound to `scope` (the list's cursor scope)."""
    keys = await document_marks.stale_page(
        input.org,
        namespaces,
        repo_id=selection.repo_id,
        cause=selection.cause,
        after=after or document_marks.STALE_START,
        limit=input.limit + 1,
        uri_prefixes=input.uri_prefix,
        documents_term=selection.documents_term(input, namespaces, withheld),
    )
    page = keys[: input.limit]
    last = page[-1] if page and len(keys) > input.limit else None
    cursor = None
    if last is not None:
        extra = json.dumps([int(last.sorts_last), last.namespace, last.source_uri])
        cursor = encode_bound_cursor(scope, last.since, extra)
    return [(k.namespace, k.source_uri) for k in page], cursor


def in_order(rows: Iterable[DocumentListRow], addresses: Sequence[Key]) -> list[DocumentListRow]:
    """`rows` in the order of `addresses`; an address with no live row is dropped, so a
    stale_since page may hold fewer rows than `limit` while a cursor follows it."""
    by_address = {(r["namespace"], r["source_uri"]): r for r in rows}
    return [by_address[a] for a in addresses if a in by_address]


def read_stale_cursor(cursor: str, scope: list[str]) -> StaleBound:
    """A stale_since cursor read back for the same `scope`; any other is the caller's
    error (422)."""
    at, extra = decode_bound_cursor(cursor, scope)
    sorts_last, namespace, uri = json.loads(extra)
    return bool(sorts_last), at, namespace, uri


# ---- What every page carries ----


def stored_at(row: DocumentOwnerRow) -> Key:
    """The address `row`'s document is stored at, which its marks are kept under: a
    source's copy is listed at another."""
    return row.get("stored_at") or (row["namespace"], row["source_uri"])


@dataclass(frozen=True)
class Living:
    """What a list page's rows read of their marks; `served` is empty when the read
    failed (the rows then carry no marks)."""

    org: str
    page: PageMarks | None
    served: Mapping[Key, ServedDocumentMarks] = field(default_factory=dict)
    # With `stale` or `mine`: namespace -> (address -> its document item's steward and
    # account that should act), None when its items were not read.
    stewards: Mapping[str, Mapping[str, tuple[str, str]] | None] = field(default_factory=dict)
    selection: Selection = field(default_factory=Selection)
    # The namespaces on the page the caller writes, and the open drafts of their live
    # documents by address; None when that read failed.
    writers: frozenset[str] = frozenset()
    open_drafts: Mapping[Key, Sequence[OpenDraft]] | None = field(default_factory=dict)

    @cached_property
    def repo_names(self) -> Mapping[str, str]:
        """repo id -> display name for the rows' text owners: the page's, or, when the
        marks read failed, the registry's, built once for the page."""
        return self.page.names if self.page is not None else repo_display_names(self.org)

    def fields(self, row: DocumentOwnerRow, rules: Mapping[str, ReviewRules]) -> dict[str, Any]:
        """The living fields of `row`'s answer entry, its marks' notes worded for the
        verdict the caller's write would get there under `rules` (namespace -> its review
        rules; a namespace absent from them has none)."""
        key = stored_at(row)
        owner = _owner(row, self.repo_names)
        doc = self.served.get(key) if row["superseded_at"] is None else None
        waiting = self._drafts(row)
        out: dict[str, Any] = {"text_owner": owner}
        if waiting is not None:
            out["open_drafts"] = [drafts.open_draft_out(d) for d in waiting]
        if doc is not None:
            cleared = {mark_id for d in waiting or () for mark_id, _ in d.clears}
            out["marks"] = marks_read.mark_outs(
                doc,
                owner=owner,
                mode=_mode(row, owner, rules),
                draft_clears=lambda m: m.mark_id in cleared,
            )
            out["tracks_code_in"] = marks_read.tracks_code_in(doc)
        if self.selection.active:
            out["steward"], out["responsible"] = _stewards(self.stewards, key)
        return out

    def _drafts(self, row: DocumentOwnerRow) -> Sequence[OpenDraft] | None:
        """The open drafts of `row`'s live document to a writer of its namespace; None to
        another reader, for a source's copy or a deleted document, or when unread."""
        if (
            self.open_drafts is None
            or row["namespace"] not in self.writers
            or row["superseded_at"] is not None
            or row.get("stored_at")
        ):
            return None
        return self.open_drafts.get((row["namespace"], row["source_uri"]), ())

    def checked(self, keys: Iterable[Key]) -> list[CheckStateOut]:
        """The check states of the repositories the page's rows name and the selection
        adds: a repository the caller cannot read only when a row's open marks or tracking
        sections name it."""
        views = list(self.selection.unknown)
        if self.page is not None:
            docs = [self.served[k] for k in keys if k in self.served]
            views += marks_read.page_checks(self.page, docs, _named(docs, self.selection))
        return marks_read.check_outs(views)


def _named(docs: Sequence[ServedDocumentMarks], selection: Selection) -> set[str]:
    repos = _selection_repos(selection)
    for doc in docs:
        repos.update(marks_read.tracks_code_in(doc))
        repos.update(r for m in doc.marks if m.cause == "code" for r in m.repo_ids)
    return repos


def _owner(row: DocumentOwnerRow, repo_names: Mapping[str, str]) -> TextOwner:
    link, _date = source_fields.served(row.get("source_link"), row.get("source_modified_at"))
    return text_owner(
        source_uri=row["source_uri"],
        tags=row["tags"],
        metadata={"source_name": row.get("source_name", ""), "repo_path": row.get("repo_path", "")},
        actor=row.get("actor", ""),
        fmt=row.get("format", ""),
        ingestion_id=row.get("ingestion_id", ""),
        source_link=link or "",
        repo_names=repo_names,
    )


def _mode(row: DocumentOwnerRow, owner: TextOwner, rules: Mapping[str, ReviewRules]) -> WriteMode:
    """How the caller changes `row`'s text: the verdict its write would get at the
    address `row` is listed at, judged as every read path judges it (`reader_verdict`)."""
    reader = ReaderDoc(row["namespace"], row["source_uri"], owner.kind, row["protected_by"])
    verdict = document_rules.reader_verdict(
        reader, rules.get(reader.namespace, NO_RULES), actor=document_rules.review_actor()
    )
    return mark_notes.write_mode(owner, verdict)


def _stewards(
    stewards: Mapping[str, Mapping[str, tuple[str, str]] | None], key: Key
) -> tuple[str | None, str | None]:
    """The steward and the account that should act on the document at `key`: '' for a
    document no item names; None when its namespace's items were not read."""
    by_uri = stewards.get(key[0])
    if by_uri is None:
        return None, None
    return by_uri.get(key[1], ("", ""))


def _document_stewards(
    attention: Mapping[str, Attention | None],
) -> dict[str, dict[str, tuple[str, str]] | None]:
    """Each namespace's document items as address -> (steward, responsible), indexed
    once for the page; None for a namespace whose items were not read. A document item
    is keyed by its address alone (its agent is always '-')."""
    return {
        namespace: None
        if derived is None
        else {
            item.target_key: (item.steward, item.responsible)
            for item in derived.items
            if item.target_kind == "document"
        }
        for namespace, derived in attention.items()
    }


async def read_living(org: str, rows: Sequence[DocumentListRow], selection: Selection) -> Living:
    """The marks of the live rows of `rows`, with the check states of the repositories
    `selection` adds, in one read of marks, and the items under stewardship that fill
    the rows' steward columns."""
    live = [r for r in rows if r["superseded_at"] is None]
    keys = [stored_at(r) for r in live]
    own = sorted({(r["namespace"], r["source_uri"]) for r in live if not r.get("stored_at")})
    page, attention, (writers, waiting) = await asyncio.gather(
        _page_marks(org, keys, _selection_repos(selection)),
        _page_attention(org, rows, selection),
        _page_drafts(org, own),
    )
    served = marks_read.served(page) if page is not None else {}
    open_drafts = None
    if waiting is not None:
        docs = page.docs if page else {}
        marks = {k: [r.mark for r in d.marks] for k, d in docs.items()}
        lookups = {k: SectionLookup(d.index.sections) for k, d in docs.items() if d.index}
        open_drafts = drafts.open_drafts_of(waiting, marks, lookups, now=naive_utc_now_ms())
    return Living(org, page, served, _document_stewards(attention), selection, writers, open_drafts)


async def _page_drafts(org: str, own: Sequence[Key]) -> tuple[frozenset[str], list[OpenRow] | None]:
    """The namespaces of the page's own documents `own` the caller writes, and the open
    drafts of those documents there; None, noted, when the read fails."""
    namespaces = sorted({ns for ns, _ in own})
    reach = await asyncio.gather(
        *(authz.row_reach(org, ns, authz.Role.WRITER) for ns in namespaces)
    )
    writers = frozenset(ns for ns, ok in zip(namespaces, reach, strict=True) if ok)
    try:
        return writers, await drafts.open_rows_for(org, own, writer_namespaces=writers)
    except Exception as e:  # noqa: BLE001 — a failed drafts read leaves the open drafts out, never fails the list
        degradations.partial("knowledge.list", "drafts_unread", error_summary(e))
        return writers, None


async def _page_marks(org: str, keys: Sequence[Key], repos: set[str]) -> PageMarks | None:
    """The one marks read of a page; None, noted, when it fails."""
    try:
        return await marks_read.marks_for(org, keys, repos=repos)
    except Exception as e:  # noqa: BLE001 — a failed marks read leaves the marks out, never fails the list
        degradations.partial("knowledge.list", "marks_unread", error_summary(e))
        return None


async def _page_attention(
    org: str, rows: Sequence[DocumentListRow], selection: Selection
) -> Mapping[str, Attention | None]:
    """The items under stewardship of the rows' namespaces: `mine`'s, read before the
    rows; for a stale list, derived now for the namespaces on the page alone; none on
    another list."""
    if selection.attention is not None:
        return selection.attention
    if not selection.stale:
        return {}
    return await _attention(org, sorted({r["namespace"] for r in rows}), listed=False)


def _selection_repos(selection: Selection) -> set[str]:
    """The repositories `checked` names whatever the rows: the namespaces' scopes (the
    readable ones) and the `repo` filter's."""
    return {*selection.scope_repos, *([selection.repo_id] if selection.repo_id else [])}
