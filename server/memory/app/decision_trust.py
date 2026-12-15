"""The fields every decision row carries on every read: where it came from (`origin`), its
outcome quote with the turn it was said in (`quote`), whether its document is gone while a
person keeps it (`source_gone`), whether a person stands behind it (`confirmation`, folded
from its review records) and the words to check against the recording (`check_flags`). A
read of one decision also serves the review actions the caller may take on it
(`review_actions`, `review_refusals` with their sentences, `caller_participant`,
`caller_review`).

One read round per page, never per row: the edges of the extractor's rows, the review
records of every decision, and for a quote's link the facts of the documents they cite,
side by side. A document in another namespace than the decision's serves its facts and
links only to a caller who may read that namespace; its recorded participant emails decide
only whether the caller took part, and are never served. Nothing here raises: a read that
fails leaves its fields at their defaults and names itself in `degraded`
(`decision_trust: …`).
"""

from __future__ import annotations

import asyncio
import json
import time
from collections.abc import Awaitable, Coroutine, Iterable, Mapping, Sequence
from dataclasses import dataclass, field
from typing import Any, Final, NamedTuple, TypeGuard

from pydantic import BaseModel

from server.auth import aliases as auth_aliases
from server.auth.authz import row_reach
from server.core.datetimes import as_aware_utc
from server.knowledge.app import discussion_reads
from server.knowledge.app.discussion_reads import ItemFacts
from server.memory.api.models_trust import (
    CheckFlagOut,
    Confirmation,
    DecisionTrustOut,
    QuoteOut,
    ReviewEntry,
)
from server.memory.app.provenance import deciding_actor
from server.memory.domain import trust
from server.memory.domain.lineage import (
    EXTRACTOR_AGENT,
    REMOVAL_CAUSES,
    LineageEdge,
    MemoryKey,
    Quote,
    parse_citation,
    pick_cited,
)
from server.memory.domain.quote_turns import (
    precision_of,
    quote_link,
    quote_offset_text,
    section_window_text,
)
from server.memory.domain.review_copy import refusal_text
from server.memory.domain.review_state import (
    DISCUSSION_ORIGINS,
    ReviewRecord,
    RowFacts,
    adopted,
    allowed_actions,
    derive_confirmation,
    own_standing,
)
from server.memory.store import MemoryRow, decision_reviews, decision_sources
from server.memory.store.reads import guidance_heads
from server.observability import degradations
from server.observability.budget_shape import current_budget_shape, note_budget_shape
from server.operations.base import Role

# The review actions a read with `with_actions` serves.
ACTION_WIRE: Final = frozenset(
    {
        "review_actions",
        "review_refusals",
        "review_refusal_text",
        "caller_participant",
        "caller_review",
    }
)
# The wire fields `trust_fields` computes; `want` names those a read serves.
TRUST_WIRE: Final = (
    frozenset({"origin", "check_flags", "quote", "source_gone", "confirmation", "reviews"})
    | ACTION_WIRE
)
# The fields read from a decision's review records.
REVIEW_WIRE: Final = frozenset({"confirmation", "reviews"}) | ACTION_WIRE
# The head columns `row_facts` reads: a row served without them is read again for them.
_FACT_COLUMNS: Final = (
    "content_sha256",
    "actor",
    "status",
    "pinned",
    "verified_by",
    "verified_sha256",
    "verified_at",
)
# Which of a row's own edges speaks for it: live, else kept, else refused, else the first.
_EDGE_RANK: Final = {"live": 0, "kept": 1, "refused": 2}

Row = MemoryRow | Mapping[str, Any]
_IDENTITY: Final = ("namespace", "agent", "user_id", "session_id", "memory_key")
DocAddress = tuple[str, str]  # (doc_namespace, source_uri)


@dataclass(slots=True)
class TrustFields:
    origin: str  # meeting | chat | document | recorded
    check_flags: list[CheckFlagOut] = field(default_factory=list)
    quote: QuoteOut | None = None  # the outcome quote (the edge's first) with its turn
    source_gone: bool = False  # an edge kept with a removal cause: its document is gone
    confirmation: Confirmation = field(default_factory=Confirmation)
    reviews: list[ReviewEntry] | None = None  # only for a read with include_reviews
    # Only for a read with `with_actions`: the caller's review actions and refusals.
    review_actions: list[str] | None = None
    review_refusals: dict[str, str] | None = None  # action -> reason
    review_refusal_text: dict[str, str] | None = None  # action -> its sentence
    caller_participant: bool | None = None
    caller_review: str | None = None  # the action of the caller's standing review, or ''

    def offer_nothing(self) -> None:
        """No review action, for a read that could not decide which the caller may take."""
        self.review_actions, self.review_refusals, self.review_refusal_text = [], {}, {}
        self.caller_participant, self.caller_review = False, ""


class ReviewOffer(NamedTuple):
    """What a caller may do to one decision."""

    participant: bool  # one of their verified emails is on its item's participant list
    actions: list[str]
    refusals: dict[str, str]  # action -> reason


def review_offer(
    *,
    caller: str,
    aliases: Iterable[str],
    can_write: bool,
    origin: str,
    facts: ItemFacts | None,
    row: RowFacts,
    records: Sequence[ReviewRecord],
) -> ReviewOffer:
    """The review actions `caller` (the folded deciding actor) may take on the decision:
    a person whose verified email (`aliases`, lower-cased) is among the recorded emails of
    the meeting or chat it was mined from (`facts`) took part, and confirms with read
    access; a name never matches. `records` are the adopted records."""
    emails = (
        facts.participant_emails
        if facts is not None and origin in DISCUSSION_ORIGINS
        else frozenset[str]()
    )
    participant = caller.startswith(trust.HUMAN_PREFIX) and not emails.isdisjoint(aliases)
    actions, refusals = allowed_actions(
        can_write=can_write,
        caller=caller,
        caller_participant=participant,
        item_has_emails=bool(emails),
        origin=origin,
        row=row,
        records=records,
    )
    return ReviewOffer(participant, actions, refusals)


def cited_facts(
    edge: LineageEdge | None,
    cite: tuple[str, list[str]] | None,
    facts: Mapping[DocAddress, ItemFacts],
) -> ItemFacts | None:
    """The facts of the document a mined decision cites: its edge's document, else the
    one its citation names among those read."""
    if edge is not None and edge.address in facts:
        return facts[edge.address]
    if cite is None:
        return None
    ns, candidates = cite
    return facts.get((ns, pick_cited(candidates, [uri for n, uri in facts if n == ns])))


def wanted_trust_fields(fields: Iterable[str] | None) -> frozenset[str] | None:
    """The trust fields a `fields` whitelist serves; None (all) without one."""
    return TRUST_WIRE & frozenset(fields) if fields else None


def declared_trust_fields(*models: type[BaseModel]) -> frozenset[str]:
    """The trust fields the model classes declare: all a read serving them computes."""
    return TRUST_WIRE.intersection(name for m in models for name in m.model_fields)


def apply_trust(model: BaseModel, t: TrustFields | DecisionTrustOut | None) -> None:
    """Set each trust field `model` declares from `t`, a row's computed fields or a decision
    row that carries them; nothing when `t` is None."""
    if t is None:
        return
    for name in declared_trust_fields(type(model)):
        if hasattr(t, name):
            setattr(model, name, getattr(t, name))


def quote_out(
    origin: str, section: str, q: Quote, f: ItemFacts | None, *, doc_readable: bool = True
) -> QuoteOut:
    """The served form of a stored quote. `f`, the cited document's facts, gives the link
    and the recording file count; a document the caller may not read (`doc_readable`
    False) serves the decision's own copy of the words alone, no link."""
    facts = f if doc_readable else None
    files = facts.recording_files if facts else 0
    precision = precision_of(origin, q)
    meeting = origin == "meeting"
    permalink = q.permalink if doc_readable else ""
    link, link_kind = quote_link(
        origin,
        permalink=permalink,
        recording_link=facts.recording_link if facts else "",
        source_link=facts.source_link if facts else "",
    )
    # A section heading over a later recording file reads on the first file's timeline,
    # so a window is served only when the facts name one file.
    one_file = facts is not None and facts.recording_files <= 1
    return QuoteOut(
        text=q.text,
        turn_id=q.turn_id,
        speaker=q.speaker,
        offset_start_ms=q.offset_start_ms,
        offset_end_ms=q.offset_end_ms,
        said_at=q.said_at,
        permalink=permalink,
        recording_file=q.recording_file,
        recording_files=files,
        offset_text=(
            quote_offset_text(q.offset_start_ms, precision, file=q.recording_file, files=files)
            if meeting
            else ""
        ),
        link=link,
        link_kind=link_kind,
        time_precision=precision,
        section_window=(
            section_window_text(section) if meeting and q.turn_id is None and one_file else ""
        ),
    )


def _field(row: Row, name: str) -> Any:
    return row.get(name) if isinstance(row, Mapping) else getattr(row, name, None)


def _key(row: Row) -> MemoryKey:
    agent, user_id, session_id = (str(_field(row, n)) for n in ("agent", "user_id", "session_id"))
    return (
        str(_field(row, "namespace")),
        agent,
        user_id,
        session_id,
        str(_field(row, "memory_key")),
    )


def _mined_key(key: MemoryKey) -> bool:
    """Whether `key` is under the extractor's identity."""
    return key[1:4] == (EXTRACTOR_AGENT, "-", "-")


def is_mined(row: Row) -> bool:
    """Whether `row` is the extractor's: a decision mined from a document."""
    return _mined_key(_key(row))


def _speaking_edge(edges: Iterable[LineageEdge]) -> LineageEdge | None:
    """The edge among `edges` that speaks for its row (`_EDGE_RANK`); None without one."""
    return min(edges, key=lambda e: _EDGE_RANK.get(e.state, len(_EDGE_RANK)), default=None)


def own_edge(memory_id: str, edges: Sequence[LineageEdge]) -> LineageEdge | None:
    """The row's own edge (`memory_id` its own) that speaks for it; None without one."""
    return _speaking_edge(e for e in edges if e.memory_id == memory_id)


async def _bounded[T](read: Awaitable[T], timeout_s: float | None) -> T:
    return await (read if timeout_s is None else asyncio.wait_for(read, timeout_s))


async def _reads(org: str, ns: str) -> bool:
    reach = await row_reach(org, ns, Role.VIEWER)
    if reach is None:
        degradations.partial("identity", "decision_source_unverified")
    return bool(reach)


class _Docs(NamedTuple):
    """The cited document namespaces the caller may read, the facts read keyed by document
    address, and the namespaces whose facts could not be read."""

    readable: set[str]
    facts: dict[DocAddress, ItemFacts]
    unread: set[str]


async def _document(
    org: str, ns: str, uris: set[str], *, own: bool, with_facts: bool, for_emails: bool
) -> tuple[bool, dict[str, ItemFacts] | None]:
    """Whether the caller may read the cited document namespace, and with `with_facts`
    the facts of its cited documents when it may, or with `for_emails` whether it may or
    not (their participant emails decide only whether the caller took part); None when
    they could not be read. The facts add to an answer the caller gets either way, so a
    grant that cannot be read answers no and is named in `degraded` (`identity:
    decision_source_unverified`), since the answer may then be short."""
    readable = own or await _reads(org, ns)
    if not (with_facts and (readable or for_emails)):
        return readable, {}
    try:
        return readable, await discussion_reads.item_facts(org, ns, sorted(uris))
    except Exception as e:  # noqa: BLE001 — trust fields degrade, never fail a read
        degradations.partial("decision_trust", "item_facts_unread", e)
        return readable, None


async def _documents(
    org: str, cited: Mapping[str, set[str]], page: set[str], *, with_facts: bool, for_emails: bool
) -> _Docs:
    """The cited namespaces' `_Docs`. A namespace of a row on the page is readable: the
    read served the caller that row."""
    found = await asyncio.gather(
        *(
            _document(org, ns, uris, own=ns in page, with_facts=with_facts, for_emails=for_emails)
            for ns, uris in cited.items()
        )
    )
    docs = _Docs(set(), {}, set())
    for ns, (readable, facts) in zip(cited, found, strict=True):
        if readable:
            docs.readable.add(ns)
        if facts is None:
            docs.unread.add(ns)
        else:
            docs.facts.update({(ns, uri): f for uri, f in facts.items()})
    return docs


async def fallback_origins(
    org: str, cites: Mapping[str, tuple[str, list[str]] | None]
) -> dict[str, str]:
    """memory_id -> origin of each extractor row with no edge, from the head of the
    document its citation names (the read the edge backfill makes); `document` when the
    citation names none."""
    by_ns: dict[str, set[str]] = {}
    for cite in cites.values():
        if cite is not None:
            by_ns.setdefault(cite[0], set()).update(cite[1])
    namespaces = sorted(by_ns)
    try:
        answers = await asyncio.gather(
            *(discussion_reads.document_origins(org, ns, sorted(by_ns[ns])) for ns in namespaces)
        )
    except Exception as e:  # noqa: BLE001 — trust fields degrade, never fail a read
        degradations.partial("decision_trust", "origins_unread", e)
        answers = [{} for _ in namespaces]
    heads = dict(zip(namespaces, answers, strict=True))
    out: dict[str, str] = {}
    for mid, cite in cites.items():
        known = heads.get(cite[0], {}) if cite else {}
        head = known.get(pick_cited(cite[1], known.keys())) if cite else None
        out[mid] = head[0] if head else "document"
    return out


def row_facts(row: Row, *, current_sha256: str | None = None) -> RowFacts:
    """A decision head as the review folds read it, from a MemoryRow or a head dict.
    `current_sha256` names the live hash when the caller computed it."""
    sha = current_sha256
    if sha is None:
        sha = (
            trust.selected_row_sha256(row)
            if isinstance(row, Mapping)
            else trust.row_content_sha256(row)
        )
    verified_at = _field(row, "verified_at")
    return RowFacts(
        memory_id=str(_field(row, "memory_id")),
        memory_type=str(_field(row, "memory_type") or ""),
        status=str(_field(row, "status") or "active"),
        pinned=bool(_field(row, "pinned")),
        head_actor=trust.fold_principal(str(_field(row, "actor") or "")),
        current_sha256=sha,
        extractor_row=is_mined(row),
        verified_by=str(_field(row, "verified_by") or ""),
        verified_sha256=str(_field(row, "verified_sha256") or ""),
        verified_at=as_aware_utc(verified_at) if verified_at is not None else None,
    )


def _lacks_facts(row: Row) -> TypeGuard[Mapping[str, Any]]:
    """A served dict without the head columns `row_facts` reads: its head is read too."""
    return isinstance(row, Mapping) and not all(c in row for c in _FACT_COLUMNS)


class _Reviews(NamedTuple):
    """What the review read found: memory_id -> the row its facts are read from, the
    records (None when unread), the namespaces the caller may write, and for a read with
    actions the caller (the folded deciding actor) and their lower-cased spellings."""

    facts: dict[str, RowFacts]
    records: decision_reviews.RecordsRead | None
    writable: frozenset[str]
    caller: str = ""
    aliases: Sequence[str] = ()
    roles_read: bool = True  # the write roles and spellings were read


async def caller_aliases(org: str, actor: str) -> list[str]:
    """A person's lower-cased spellings, their handle and each verified email the directory
    ties to their account, as a participant is matched; [] for any other actor. Raises
    when the directory cannot be read: the handle alone would refuse a participant."""
    if not actor.startswith(trust.HUMAN_PREFIX):
        return []
    return auth_aliases.lowered(await auth_aliases.aliases_of(org, trust.subject_of(actor)))


async def trust_fields(
    org: str,
    rows: Sequence[Row],
    *,
    with_links: bool = False,
    with_reviews: bool = False,
    with_actions: bool = False,
    want: frozenset[str] | None = None,
    timeout_s: float | None = None,
) -> dict[str, TrustFields]:
    """memory_id -> the trust fields of each decision among `rows` (MemoryRows, or head
    dicts with the identity tuple, `memory_id`, `memory_type` and `source_resource_id`;
    a dict without the head columns `row_facts` reads has its head read for them); other
    rows are absent. `want` names the wire fields served (None: all), and a read no
    wanted field needs is skipped; `with_links` also reads the cited documents' facts for
    a meeting quote's link and recording file count; `with_reviews` serves the review
    records themselves, with a correction's texts; `with_actions` serves the review
    actions the caller may take, reading the cited documents' facts (a namespace the
    caller cannot read only for its participant emails), the caller's spellings and
    their write role. `timeout_s` bounds the read round: past it a read counts as
    failed, and an extractor row with no edge read is left out, since the fallback read
    is not made. Never raises."""
    decisions = [r for r in rows if _field(r, "memory_type") == "decision"]
    wanted = TRUST_WIRE if want is None else TRUST_WIRE & want
    if not decisions or not wanted:
        return {}
    actions = with_actions and bool(wanted & ACTION_WIRE)
    mined = {str(_field(r, "memory_id")): r for r in decisions if is_mined(r)}
    cites = {
        mid: parse_citation(str(_field(r, "source_resource_id") or "")) for mid, r in mined.items()
    }
    page = {str(_field(r, "namespace")) for r in decisions}
    reviewed = bool(wanted & REVIEW_WIRE)
    # A page of recorded decisions reads their review records alone.
    (edges, docs), reviews = await asyncio.gather(
        _read_round(
            org,
            mined,
            cites if actions or "quote" in wanted else {},
            page,
            with_facts=with_links or actions,
            for_emails=actions,
            timeout_s=timeout_s,
        )
        if mined
        else skipped(({}, _Docs(set(), {}, set()))),
        _review_round(
            org, decisions, with_reviews=with_reviews, actions=actions, timeout_s=timeout_s
        )
        if reviewed
        else skipped(None),
    )
    own = {mid: own_edge(mid, edges.get(_key(r), [])) for mid, r in mined.items()}
    # A row whose citation was not read is left out rather than read as a document.
    edgeless = {
        mid: cites[mid]
        for mid, e in own.items()
        if e is None and _field(mined[mid], "source_resource_id") is not None
    }
    fallback = await fallback_origins(org, edgeless) if edgeless and timeout_s is None else {}
    out: dict[str, TrustFields] = {}
    for r in decisions:
        mid = str(_field(r, "memory_id"))
        edge = own.get(mid)
        if mid not in mined:
            out[mid] = TrustFields(origin="recorded")
        elif edge is not None:
            out[mid] = _edge_fields(edge, docs.facts, docs.readable | page)
        elif mid in fallback:
            out[mid] = TrustFields(origin=fallback[mid])
    # Each mined decision's cited document's facts, for whether the caller took part;
    # absent where they could not be read.
    row_docs = (
        {
            mid: cited_facts(own.get(mid), cite, docs.facts)
            for mid, cite in cites.items()
            if cite is None or cite[0] not in docs.unread
        }
        if actions
        else None
    )
    if reviews is not None:
        await _apply_reviews(
            org, out, decisions, reviews, with_reviews=with_reviews, row_docs=row_docs
        )
    return out


async def skipped[T](value: T) -> T:
    """The slot of a read a gather does not make: answers `value`."""
    return value


async def _review_round(
    org: str,
    decisions: Sequence[Row],
    *,
    with_reviews: bool,
    actions: bool,
    timeout_s: float | None,
) -> _Reviews:
    """The review records of every decision, the heads of the rows served without the
    columns the fold reads, with `with_reviews` or `actions` the namespaces the caller may
    write, and with `actions` the caller's spellings, side by side; a failed read is named
    in `degraded`. A row whose head was not read is left out of the facts."""
    lacking = [r for r in decisions if _lacks_facts(r)]
    namespaces = sorted({str(_field(r, "namespace")) for r in decisions})
    pairs = [(str(_field(r, "namespace")), str(_field(r, "memory_id"))) for r in decisions]
    actor = deciding_actor() if actions else ""
    heads, records, writable, aliases = await asyncio.gather(
        _bounded(guidance_heads([(org, *_key(r)) for r in lacking]), timeout_s),
        _bounded(decision_reviews.records_of(org, pairs), timeout_s),
        _bounded(_writable(org, namespaces), timeout_s)
        if with_reviews or actions
        else skipped((set[str](), True)),
        _bounded(caller_aliases(org, actor), timeout_s),
        return_exceptions=True,
    )
    roles_read = True
    if isinstance(aliases, BaseException):
        degradations.partial("decision_trust", "roles_unread", aliases)
        aliases, roles_read = [], False
    if isinstance(heads, BaseException):
        degradations.partial("decision_trust", "heads_unread", heads)
        heads = {}
    if isinstance(records, BaseException):
        degradations.partial("decision_trust", "review_records_unread", records)
        records = None
    if isinstance(writable, BaseException):
        degradations.partial("decision_trust", "roles_unread", writable)
        writable, roles_read = set(), False
    else:
        writable, complete = writable
        roles_read = roles_read and complete
    found: dict[str, RowFacts] = {}
    unfolded = False
    for r in decisions:
        merged: Row = r
        if _lacks_facts(r):
            head = heads.get((org, *_key(r)))
            if not head:
                unfolded = True
                continue
            merged = {**r, **head}
        found[str(_field(r, "memory_id"))] = row_facts(merged)
    if unfolded and records is not None:
        # A row whose head was not read keeps the unconfirmed default, never a confirmation
        # folded from the columns it lacks, and the read says its records went unread.
        degradations.partial("decision_trust", "review_records_unread")
    caller = trust.fold_principal(actor)
    return _Reviews(found, records, frozenset(writable), caller, aliases, roles_read)


async def _writable(org: str, namespaces: Sequence[str]) -> tuple[set[str], bool]:
    """The namespaces the caller may write (a review's reason and note are theirs alone),
    and whether every grant was read. A grant that cannot be read answers no, named in
    `degraded`."""
    reach = await asyncio.gather(*(row_reach(org, ns, Role.WRITER) for ns in namespaces))
    unread = any(r is None for r in reach)
    if unread:
        degradations.partial("decision_trust", "roles_unread")
    return {ns for ns, r in zip(namespaces, reach, strict=True) if r}, not unread


async def _apply_reviews(
    org: str,
    out: Mapping[str, TrustFields],
    decisions: Sequence[Row],
    reviews: _Reviews,
    *,
    with_reviews: bool,
    row_docs: Mapping[str, ItemFacts | None] | None,
) -> None:
    """Each served decision's confirmation, folded from its records and its attestation,
    with `with_reviews` the records themselves, and with `row_docs` (a read with actions:
    each mined decision's cited document's facts, absent where they went unread) the
    review actions the caller may take. An unread or over-cap read leaves the decision
    unconfirmed and offering nothing, and names itself in `degraded`, never read as a
    fact; a meeting or chat decision whose document's facts went unread, or a read of the
    caller's roles or spellings that failed, offers nothing too."""
    for r in decisions:
        mid = str(_field(r, "memory_id"))
        t = out.get(mid)
        facts = reviews.facts.get(mid)
        if t is None:
            continue
        if row_docs is not None:
            t.offer_nothing()
        if reviews.records is None or facts is None:
            continue
        try:
            records = adopted(reviews.records.get(mid), facts)
        except decision_reviews.RecordsTooMany:
            degradations.partial("decision_trust", "review_records_over_cap")
            continue
        t.confirmation = derive_confirmation(
            records, current_sha256=facts.current_sha256, head_actor=facts.head_actor
        )
        ns = str(_field(r, "namespace"))
        if with_reviews:
            texts = await review_versions(org, r, _correction_hashes(records))
            writer = ns in reviews.writable
            t.reviews = [ReviewEntry.of(rec, writer=writer, texts=texts) for rec in records]
        if (
            row_docs is not None
            and reviews.roles_read
            and (mid in row_docs or t.origin not in DISCUSSION_ORIGINS)
        ):
            _offer(t, reviews, records, facts, row_docs.get(mid), can_write=ns in reviews.writable)


def _offer(
    t: TrustFields,
    reviews: _Reviews,
    records: Sequence[ReviewRecord],
    row: RowFacts,
    facts: ItemFacts | None,
    *,
    can_write: bool,
) -> None:
    """Set the review actions `reviews.caller` may take on the decision `t` serves, with
    the sentence of each refusal naming only the caller's own emails."""
    offer = review_offer(
        caller=reviews.caller,
        aliases=reviews.aliases,
        can_write=can_write,
        origin=t.origin,
        facts=facts,
        row=row,
        records=records,
    )
    mine = own_standing(records, reviews.caller)
    t.review_actions, t.review_refusals = offer.actions, offer.refusals
    t.review_refusal_text = {
        action: refusal_text(action, reason, origin=t.origin, emails=reviews.aliases)
        for action, reason in offer.refusals.items()
    }
    t.caller_participant = offer.participant
    t.caller_review = mine.action if mine is not None else ""


def _correction_hashes(records: Sequence[ReviewRecord]) -> list[str]:
    return sorted(
        {h for r in records if r.action == "correct" for h in (r.sha256_before, r.sha256_after)}
    )


async def review_versions(org: str, row: Row, hashes: Sequence[str]) -> dict[str, str | None]:
    """content hash -> the decision's statement text at that hash, as memory.history
    serves that version: None for a version no longer there or that the history guards
    hide, and every text None when the row or any of the versions reads `high`. A failed
    read answers every text None, named in `degraded`."""
    if not hashes:
        return {}
    unread: dict[str, str | None] = dict.fromkeys(hashes)
    if _field(row, "sensitivity") == "high":
        return unread
    from server.memory.app.curation import history_row
    from server.memory.app.past_time import history_guard
    from server.memory.store.history import versions_by_hashes
    from server.memory.store.rows import Identity

    ns, agent, user_id, session_id, memory_key = _key(row)
    identity = Identity(org=org, namespace=ns, agent=agent, user_id=user_id, session_id=session_id)
    try:
        found = await versions_by_hashes(identity, memory_key, hashes)
        guard = await history_guard(org, ns, memory_key, list(found.values()), int(time.time()))
    except Exception as e:  # noqa: BLE001 — trust fields degrade, never fail a read
        degradations.partial("decision_trust", "review_texts_unread", e)
        return unread
    if any(v.sensitivity == "high" for v in found.values()):
        return unread
    texts = dict(unread)
    for sha, version in found.items():
        if guard.hides(version):
            continue
        value = history_row(version, guard).value
        texts[sha] = value if isinstance(value, str) or value is None else json.dumps(value)
    return texts


async def _read_round(
    org: str,
    mined: Mapping[str, Row],
    cites: Mapping[str, tuple[str, list[str]] | None],
    page: set[str],
    *,
    with_facts: bool,
    for_emails: bool,
    timeout_s: float | None,
) -> tuple[dict[MemoryKey, list[LineageEdge]], _Docs]:
    """The edges of the extractor's rows and, for their quotes and their participants, the
    cited namespaces' `_Docs`, read side by side; a failed read answers empty."""
    cited: dict[str, set[str]] = {}
    for cite in cites.values():
        if cite is not None:
            cited.setdefault(cite[0], set()).update(cite[1])
    keys = [_key(r) for r in mined.values()]
    edges, docs = await asyncio.gather(
        _bounded(decision_sources.edges_of_decisions(org, keys), timeout_s),
        _bounded(
            _documents(org, cited, page, with_facts=with_facts, for_emails=for_emails),
            timeout_s,
        ),
        return_exceptions=True,
    )
    if isinstance(edges, BaseException):
        degradations.partial("decision_trust", "edges_unread", edges)
        edges = {}
    if isinstance(docs, BaseException):
        # Unread is unreadable: a foreign document's facts and links are withheld.
        degradations.partial("decision_trust", "item_facts_unread", docs)
        docs = _Docs(set(), {}, set(cited))
    return edges, docs


def _edge_fields(
    edge: LineageEdge, facts: Mapping[DocAddress, ItemFacts], readable: set[str]
) -> TrustFields:
    """The trust fields an extractor row's own edge gives."""
    quote = (
        quote_out(
            edge.origin,
            edge.section,
            edge.quotes[0],
            facts.get(edge.address),
            doc_readable=edge.doc_namespace in readable,
        )
        if edge.quotes
        else None
    )
    gone = edge.state == "kept" and edge.cause in REMOVAL_CAUSES
    return TrustFields(origin=edge.origin, quote=quote, source_gone=gone)


async def apply_page_trust(
    org: str,
    pairs: Sequence[tuple[BaseModel, Row]],
    *,
    want: frozenset[str] | None = None,
    timeout_s: float | None = None,
) -> None:
    """Set the trust fields of each served model from its row, one `trust_fields` call
    for the page computing only the fields the models declare (and `want` names): a page
    that serves no quote reads no cited document."""
    declared = declared_trust_fields(*{type(m) for m, _r in pairs})
    want = declared if want is None else declared & want
    trust = await trust_fields(org, [r for _m, r in pairs], want=want, timeout_s=timeout_s)
    for model, row in pairs:
        apply_trust(model, trust.get(str(_field(row, "memory_id"))))


async def apply_head_trust(org: str, pairs: Sequence[tuple[BaseModel, Mapping[str, Any]]]) -> None:
    """Set the trust fields of each served decision whose row names its identity and key
    but not its head (memory.related, memory.timeline): one head read of the decision
    rows for their memory ids, citations and the columns their confirmation is folded
    from, then one `trust_fields` call. A decision whose head was not read is left
    without them."""
    decisions = [(m, r) for m, r in pairs if r.get("memory_type") == "decision"]
    if not decisions:
        return
    keys = [(org, *_key(r)) for _m, r in decisions]
    try:
        heads = await guidance_heads(keys)
    except Exception as e:  # noqa: BLE001 — trust fields degrade, never fail a read
        degradations.partial("decision_trust", "heads_unread", e)
        heads = {}
    rows: list[tuple[BaseModel, Row]] = [
        (model, {**heads[k], **{n: r[n] for n in _IDENTITY if n in r}, "memory_type": "decision"})
        for (model, r), k in zip(decisions, keys, strict=True)
        if k in heads
    ]
    await apply_page_trust(org, rows)


async def unread_row_origins(org: str, keys: Iterable[MemoryKey]) -> dict[MemoryKey, TrustFields]:
    """The trust fields of each extractor key among `keys` whose row was not read (a
    decision record whose writer's row is gone): the origin its speaking edge names, else
    `document`, so a mined decision never reads `recorded`. Other keys are absent. Never
    raises."""
    mined = [k for k in keys if _mined_key(k)]
    if not mined:
        return {}
    try:
        edges = await decision_sources.edges_of_decisions(org, mined)
    except Exception as e:  # noqa: BLE001 — trust fields degrade, never fail a read
        degradations.partial("decision_trust", "edges_unread", e)
        edges = {}
    out: dict[MemoryKey, TrustFields] = {}
    for k in mined:
        edge = _speaking_edge(edges.get(k, ()))
        out[k] = TrustFields(origin=edge.origin if edge else "document")
    return out


def _reads_trust(row: MemoryRow, want: frozenset[str] | None) -> bool:
    """Whether `row_trust` reads for `row`: a decision whose read wants a trust field."""
    return row.memory_type == "decision" and want != frozenset()


def row_trust(
    org: str, row: MemoryRow, want: frozenset[str] | None = None, *, with_reviews: bool = False
) -> Coroutine[Any, Any, TrustFields | None]:
    """The read of the trust fields of a row read alone (memory.get, memory.get_by_id),
    with the cited document's facts and the review actions the caller may take, and with
    `with_reviews` its review records: None for a row that is no decision or a read that
    wants none of them. The request is priced as
    its decision shape when the call is made, not when the read runs: a shape noted
    inside a task `asyncio.gather` makes is lost to the request, so this is no coroutine
    function."""
    if _reads_trust(row, want):
        audited = current_budget_shape() == "audited"
        shape = "decision_reviews" if with_reviews else "decision"
        note_budget_shape(f"audited_{shape}" if audited and not with_reviews else shape)
    return _row_trust(org, row, want, with_reviews)


async def _row_trust(
    org: str, row: MemoryRow, want: frozenset[str] | None, with_reviews: bool
) -> TrustFields | None:
    if row.memory_type != "decision" or want == frozenset():
        return None
    found = await trust_fields(
        org, [row], with_links=True, with_reviews=with_reviews, with_actions=True, want=want
    )
    return found.get(str(row.memory_id))


__all__ = [
    "ACTION_WIRE",
    "TRUST_WIRE",
    "ReviewOffer",
    "TrustFields",
    "apply_head_trust",
    "apply_page_trust",
    "apply_trust",
    "caller_aliases",
    "cited_facts",
    "declared_trust_fields",
    "fallback_origins",
    "is_mined",
    "own_edge",
    "quote_out",
    "review_offer",
    "review_versions",
    "row_facts",
    "row_trust",
    "skipped",
    "trust_fields",
    "unread_row_origins",
    "wanted_trust_fields",
]
