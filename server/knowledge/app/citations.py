"""knowledge.citations.check: whether each quote is in the document revision it cites.

The check looks for the quote, on whole words, in the live document's text, both in one
compared form (`server.knowledge.domain.citations`). It calls no model, stores nothing
and returns no source text. Every path that cannot compare text answers `unchecked` with
a reason: no path answers `found` without comparing text, and none answers
`not_in_cited_revision` without holding the cited text. A store error fails the request.

`check_citations` is what a caller inside the server uses; the op's handler wraps it.
A row that keeps its citations calls `cite` when it is written and `recheck_pointers`
when it is read: the first answers the references to store
(`server.knowledge.domain.citation_pointer`), the second checks their tokens again for
the reader. Both run under the current principal, never the one that wrote the row.
"""

from __future__ import annotations

import asyncio
import functools
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any, Literal

from server.auth import authz
from server.auth.context import current_auth
from server.auth.gateway import personal_namespace
from server.core import request_work
from server.core.errors import ValidationError
from server.core.naming import is_reserved_name
from server.identity.app.restricted_access import note_restricted_access
from server.knowledge.api.models_citations import (
    MAX_DOCUMENT_BYTES,
    MIN_QUOTE_CHARS,
    Citation,
    CitationAnswer,
    CitationRef,
    KnowledgeCitationsCheckInput,
    KnowledgeCitationsCheckOutput,
)
from server.knowledge.api.models_query import MAX_LIST_BYTES, sent_bytes
from server.knowledge.app import copy_freshness, discussion_hits, hidden_reads
from server.knowledge.app.document_reads import document_heads
from server.knowledge.domain import citation_pointer, discussion
from server.knowledge.domain.citations import (
    compared_text,
    holds,
    locate_each,
    passage,
    text_sha256,
    token_length,
    token_start,
)
from server.knowledge.domain.discussion import CitedSpan
from server.knowledge.store import documents as documents_repo
from server.observability.budget_shape import note_budget_shape
from server.operations.base import Role

if TYPE_CHECKING:
    from server.knowledge.store.documents import DocumentRow

OP = "knowledge.citations.check"

# The stored text one request reads, in UTF-8 bytes.
MAX_TEXT_BYTES = 2 * 1024 * 1024  # not a setting: bounds one viewer call's memory and CPU
# The distinct namespaces one request's references may name, the request's included.
MAX_NAMESPACES = 4  # not a setting: bounds one viewer call's statements

# The shape of a call past the usual one (`OP_SHAPE_BUDGETS_P99_MS`): its references
# name more than one namespace, or it compares more text than one document may hold.
BULK_SHAPE = "bulk"

NOTE = (
    "The match is exact, on whole words at the quote's edges, against the live document "
    "only. Before it, each run of whitespace becomes one space and Unicode compatibility "
    "forms are folded (ligatures, full-width forms, no-break spaces), superscripts and "
    "subscripts excepted. `found` means the words are in the cited text, not that they "
    "support the claim. A retyped or paraphrased quote reads `not_in_cited_revision`. "
    "`unchecked` means no comparison was made."
)

_VERDICTS = ("found", "not_in_cited_revision", "unchecked")


@dataclass
class _Pending:
    """A citation no input-only rule answered: its place in the request, its reference
    and what to look for (the quote in its compared form, or the token to check
    again)."""

    index: int
    ref: CitationRef
    needle: str
    token: str


@dataclass
class _Document:
    """A document some citation still needs compared: where it is, the place of its
    first citation, the bytes of its stored text and the citations that name it."""

    namespace: str
    key: str
    first: int
    text_bytes: int
    citing: list[_Pending] = field(default_factory=list)


async def handle_knowledge_citations_check(
    input: KnowledgeCitationsCheckInput,
) -> KnowledgeCitationsCheckOutput:
    """The op: each found quote of a meeting or chat answers who said it and when."""
    output = await check_citations(input.org, input.namespace, input.citations, turns=True)
    found = [answer for answer in output.citations if answer.verdict == "found"]
    await discussion_hits.attach_discussion(input.org, found, include_turns=input.include_turns)
    return output


async def check_citations(
    org: str,
    namespace: str,
    citations: Sequence[Citation],
    *,
    passages: bool = False,
    turns: bool = False,
) -> KnowledgeCitationsCheckOutput:
    """One answer per citation, in order, for the current principal.

    `namespace` holds a reference that names none. Every namespace the references name,
    `namespace` included, is gated here as a viewer read, so a caller no transport gated
    is held to the same rule. Runs under the reader's auth context. With `passages`, a
    `found` answer to a token carries, off the wire, the text around the quote: it is
    cut from the text that was compared, so no document is read for it. With `turns`, a
    `found` answer of a meeting or chat carries, off the wire, the quote's place in the
    document's text, which places its `discussion` (`discussion_hits`)."""
    for n, citation in enumerate(citations):
        # Refused here and not by the wire model, which is validated before the
        # namespace gate and would describe the op to a caller that gate refuses.
        if bool(citation.quote) == bool(citation.recheck):
            raise ValidationError(f"citations[{n}]: send `quote` or `recheck`, exactly one of them")
    answers: dict[int, CitationAnswer] = {}
    by_namespace = _decided_by_input(org, namespace, citations, answers)
    needed = await _identified(org, by_namespace, answers)
    chosen = _within_budget(needed, answers)
    text_bytes = sum(d.text_bytes for documents in chosen.values() for d in documents)
    if len(by_namespace) > 1 or text_bytes > MAX_DOCUMENT_BYTES:
        note_budget_shape(BULK_SHAPE)
    await _compared(org, chosen, answers, passages, turns=turns)

    in_order = [answers[n] for n in range(len(citations))]
    verdict_counts = dict.fromkeys(_VERDICTS, 0)
    reason_counts: dict[str, int] = {}
    for answer in in_order:
        verdict_counts[answer.verdict] += 1
        if answer.reason:
            reason_counts[answer.reason] = reason_counts.get(answer.reason, 0) + 1
    return KnowledgeCitationsCheckOutput(
        citations=in_order, verdict_counts=verdict_counts, reason_counts=reason_counts, note=NOTE
    )


def cited_namespaces(org: str, namespace: str, citations: Sequence[Citation]) -> list[str]:
    """The namespace each citation names, resolved as the check resolves it: `namespace`
    for a reference that names none, the caller's personal namespace for `@me`. A
    reserved name, and `@me` from a caller with no personal namespace, is refused: a
    stored reference names a namespace a reader can be checked against."""
    auth = current_auth()
    resolved = []
    for n, citation in enumerate(citations):
        name = citation.ref.namespace or namespace
        try:
            if is_reserved_name(name):
                raise ValueError(name)
            resolved.append(personal_namespace(auth, org, name))
        except ValueError:
            raise ValidationError(
                f"citations[{n}]: `ref.namespace` names no namespace a citation is kept for",
                reason="citation_namespace",
                index=n,
            ) from None
    return resolved


async def cite(org: str, namespace: str, citations: Sequence[Citation]) -> list[dict[str, Any]]:
    """The references a row keeps for `citations`: one check, under the current
    principal, then one reference per cited document revision. A citation the caller
    cannot read, one that is absent and one whose words are not in the cited revision
    are all counted as missed, and none of them stores a token."""
    namespaces = cited_namespaces(org, namespace, citations)
    answer = await check_citations(org, namespace, citations)
    return citation_pointer.build(citations, answer.citations, namespaces)


async def recheck_pointers(
    org: str,
    namespace: str,
    references: Sequence[Mapping[str, Any]],
    *,
    passages: bool = False,
) -> list[CitationAnswer]:
    """One answer per stored token of `references`, in the order of
    `citation_pointer.rechecks`: one check, under the current principal. No token, no
    check. The caller holds the tokens to what one check takes. `passages` is
    `check_citations`'s."""
    again = [Citation.model_validate(c) for c in citation_pointer.rechecks(references)]
    if not again:
        return []
    return (await check_citations(org, namespace, again, passages=passages)).citations


async def first_unshared(org: str, namespace: str, citations: Sequence[Citation]) -> int | None:
    """The place of the first citation that names another namespace's document, or a
    document of `namespace` written for one user; None when every citation names the
    namespace's own shared documents or an address that holds none. What a row every
    reader of the namespace reads may cite."""
    named = cited_namespaces(org, namespace, citations)
    keys = list(dict.fromkeys(c.ref.key for c in citations))
    heads = await document_heads(org, namespace, keys)
    for n, (citation, cited) in enumerate(zip(citations, named, strict=True)):
        head = heads.get(citation.ref.key)
        if cited != namespace or (head is not None and head.user_id != "-"):
            return n
    return None


def _unchecked(answers: dict[int, CitationAnswer], reason: str, indexes: Iterable[int]) -> None:
    for index in indexes:
        answers[index] = CitationAnswer(verdict="unchecked", reason=reason)


def _decided_by_input(
    org: str, namespace: str, citations: Sequence[Citation], answers: dict[int, CitationAnswer]
) -> dict[str, list[_Pending]]:
    """Answers what the input alone decides, with no read and no statement, and groups
    the rest by the namespace each names, in order of first citation."""
    by_namespace: dict[str, list[_Pending]] = {}
    auth = current_auth()
    for n, citation in enumerate(citations):
        ref = citation.ref
        if ref.kind != "document":
            _unchecked(answers, "kind_not_checked", [n])
            continue
        needle = compared_text(citation.quote)
        length = token_length(citation.recheck) if citation.recheck else len(needle)
        if length < MIN_QUOTE_CHARS:
            _unchecked(answers, "quote_too_short", [n])
            continue
        if ref.version == 0 and not ref.sha256:
            _unchecked(answers, "revision_not_recorded", [n])
            continue
        # A mirror's or a code store's name opens to no token: answered from the name
        # alone, as an address that holds nothing is.
        if is_reserved_name(ref.namespace or namespace):
            _unchecked(answers, "missing", [n])
            continue
        try:
            resolved = personal_namespace(auth, org, ref.namespace or namespace)
        except ValueError:  # `@me` from a caller with no personal namespace
            _unchecked(answers, "unreadable", [n])
            continue
        if resolved not in by_namespace and len(by_namespace) >= MAX_NAMESPACES:
            _unchecked(answers, "over_budget", [n])
            continue
        by_namespace.setdefault(resolved, []).append(_Pending(n, ref, needle, citation.recheck))
    return by_namespace


async def _identified(
    org: str, by_namespace: dict[str, list[_Pending]], answers: dict[int, CitationAnswer]
) -> dict[tuple[str, str], _Document]:
    """One identifier read per readable namespace, no text. Returns the documents whose
    live row may be the cited text, with the citations that name each. The read
    sees the caller's own acknowledged write, as `knowledge.get` does: a replica that
    has not replicated it would answer for the revision the write replaced."""
    needed: dict[tuple[str, str], _Document] = {}
    for ns, pending in by_namespace.items():
        if not await _readable(org, ns):
            _unchecked(answers, "unreadable", (p.index for p in pending))
            continue
        listed = _keys_that_fit(pending)
        served = await copy_freshness.served(org, ns, listed)
        heads = await documents_repo.revision_heads(org, ns, served, own_write=True)
        for p in pending:
            head = heads.get(p.ref.key)
            if p.ref.key not in listed:
                _unchecked(answers, "over_budget", [p.index])
            elif head is None:
                _unchecked(answers, "missing", [p.index])
            elif not p.ref.sha256 and p.ref.version != head.revision:
                _unchecked(answers, "superseded", [p.index])
            else:
                needed.setdefault(
                    (ns, p.ref.key), _Document(ns, p.ref.key, p.index, head.text_bytes)
                ).citing.append(p)
    return needed


def _within_budget(
    needed: dict[tuple[str, str], _Document], answers: dict[int, CitationAnswer]
) -> dict[str, list[_Document]]:
    """The documents to read, by namespace: first fit against the request's text budget,
    in order of first citation."""
    left = MAX_TEXT_BYTES
    chosen: dict[str, list[_Document]] = {}
    for document in sorted(needed.values(), key=lambda d: d.first):
        if document.text_bytes > MAX_DOCUMENT_BYTES:
            _unchecked(answers, "too_large", (p.index for p in document.citing))
        elif document.text_bytes > left:
            _unchecked(answers, "over_budget", (p.index for p in document.citing))
        else:
            left -= document.text_bytes
            chosen.setdefault(document.namespace, []).append(document)
    return chosen


async def _compared(
    org: str,
    chosen: dict[str, list[_Document]],
    answers: dict[int, CitationAnswer],
    passages: bool = False,
    *,
    turns: bool = False,
) -> None:
    """One text read per namespace, under the consistency of the identifier read, then
    the verdicts on the row that carried the text. A write since the identifier read can
    have replaced a document with a larger one, so both text budgets are held again on
    the bytes that were read. Quotes are compared with, and passages cut from, the text
    without the passages the original hid (`hidden_text.served`): a quote inside one is
    not found. With `turns`, each found quote of a meeting or chat is placed in the
    document's text (`_cited_span`)."""
    # served: hidden_text.served
    left = MAX_TEXT_BYTES
    for ns, documents in chosen.items():
        # Asked again: a source may pass the bound between the two reads.
        served = await copy_freshness.served(org, ns, [d.key for d in documents])
        read = await documents_repo.get_many_by_uris(org, ns, served, own_write=True)
        rows = {row.source_uri: row for row in read}
        for document in documents:
            row = rows.pop(document.key, None)
            if row is None:
                _unchecked(answers, "missing", (p.index for p in document.citing))
                continue
            size = len(row.content.encode("utf-8", "surrogatepass"))
            if size > MAX_DOCUMENT_BYTES:
                _unchecked(answers, "too_large", (p.index for p in document.citing))
            elif size > left:
                _unchecked(answers, "over_budget", (p.index for p in document.citing))
            else:
                left -= size
                # One document at a time, off the loop: the compared form and a search
                # of a marked text hold the interpreter.
                text = hidden_reads.served(
                    row.content,
                    row.hidden_json,
                    row.hidden_visible,
                    op="knowledge.citations.check",
                ).text
                kind = discussion_hits.kind_of(row) if turns else ""
                # A quote is placed in the compared text, so only when it is the
                # document's own: one with a hidden passage left out counts otherwise,
                # and its answer names the meeting or chat but no turn.
                place = bool(kind) and text == row.content
                compared = await asyncio.to_thread(
                    functools.partial(_verdicts, place=place),
                    document.citing,
                    text,
                    row.revision,
                    passages,
                )
                for answer in compared.values():
                    if answer.verdict == "found":
                        answer._doc_sha256 = row.content_sha256
                        answer._cited = _cited_span(answer, row, kind)
                    if answer.verdict != "unchecked":
                        # The row holds the cited text. Its writer wrote the cited
                        # revision only when the row is that revision: a hash names
                        # the text, whichever revision holds it.
                        answer._doc_revision = row.revision
                        answer._doc_actor = row.actor
                        answer._doc_source_class = row.source_class
                        answer._doc_ingested_at = row.ingested_at
                answers.update(compared)


def _cited_span(
    answer: CitationAnswer, row: DocumentRow, kind: discussion.Kind | Literal[""]
) -> CitedSpan | None:
    """Where a found quote of a meeting or chat stands in `row`'s text (nowhere when it
    was not placed, `_quote_doc_span`) and what the row says of its document; None for
    any other document."""
    if not kind:
        return None
    span = answer._quote_doc_span
    link, item_time = discussion_hits.row_source(row)
    return CitedSpan(
        namespace=row.namespace,
        source_uri=row.source_uri,
        revision=row.revision,
        doc_start=span[0] if span is not None else -1,
        doc_end=span[1] if span is not None else -1,
        narrow=None,
        base=0,
        limit=None,
        kind=kind,
        title=row.title,
        source_link=link,
        item_time=item_time,
    )


async def _readable(org: str, namespace: str) -> bool:
    """Whether the current principal reads `namespace` as a viewer: the one gate for
    every namespace a reference names. A refusal that could not be verified marks the
    request, since it decides the citation's answer. A restricted namespace that passes
    leaves one audit row: the transport's gate wrote the row of the scope it admitted,
    and this writes the row of any other."""
    if not await authz.row_in_scope(org, namespace, Role.VIEWER):
        return False
    if (org, namespace) != request_work.admitted_scope():
        await note_restricted_access(
            current_auth(), op=OP, org=org, namespace=namespace, transport="citation"
        )
    return True


def _keys_that_fit(pending: Sequence[_Pending]) -> dict[str, None]:
    """The distinct keys of one namespace's citations, in order, that fit one list
    parameter of a statement (`MAX_LIST_BYTES`). A key past it is left out, and a
    later, shorter one may still fit."""
    listed: dict[str, None] = {}
    left_out: set[str] = set()
    sent = 0
    for p in pending:
        key = p.ref.key
        if key in listed or key in left_out:
            continue
        cost = sent_bytes(key)
        if sent + cost > MAX_LIST_BYTES:
            left_out.add(key)
        else:
            sent += cost
            listed[key] = None
    return listed


def _verdicts(
    citing: Sequence[_Pending],
    content: str,
    revision: int,
    passages: bool = False,
    *,
    place: bool = False,
) -> dict[int, CitationAnswer]:
    """The answers for the citations of one text that was read. The text hash decides
    whether it is the cited text when a reference carries one, else the revision. A
    quote that is not found carries `partial_word` when its characters stand in the
    text: the matcher's first look for them told that, so no text is searched twice.
    With `passages`, each `found` answer carries the text around its quote. With `place`
    (the text is a meeting's or chat's), each `found` answer carries where its quote
    stands in `content` (`_quote_doc_span`), from one index of the text."""
    canonical = compared_text(content)
    sha = text_sha256(canonical)
    answers = {p.index: CitationAnswer(verdict="unchecked", reason="superseded") for p in citing}
    cited = [
        p for p in citing if (sha == p.ref.sha256 if p.ref.sha256 else revision == p.ref.version)
    ]
    quoted = [p for p in cited if not p.token]
    places = {
        p.index: (p.token if holds(canonical, p.token) else "", False) for p in cited if p.token
    }
    located = locate_each(canonical, [p.needle for p in quoted])
    places.update(zip((p.index for p in quoted), located, strict=True))
    for index, (token, stands) in places.items():
        answers[index] = (
            CitationAnswer(verdict="found", recheck=token, text_sha256=sha)
            if token
            else CitationAnswer(
                verdict="not_in_cited_revision", reason="partial_word" if stands else ""
            )
        )
        if token and passages:
            answers[index]._passage, answers[index]._quote_spans = passage(canonical, token)
    found = [(i, token) for i, (token, _) in places.items() if token]
    if place and found:
        raw = discussion.raw_index(content, canonical)
        for i, token in found:
            start, length = token_start(token), token_length(token)
            answers[i]._quote_doc_span = raw.span(start, length) if raw is not None else None
    return answers
