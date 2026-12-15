"""Agent drafts: storing an agent's held edit, outdating drafts a newer revision overtook,
a person's decision on one (`knowledge.draft_decide`), and the drafts readers are served.

A draft is written under its document's claim, which the route holds; a write without
`expected_draft_sha256` opens one draft per (document, author, session), and the author's
next write naming an open draft's hash, from any session, replaces it. Each version
stores the publish dry run (`anchoring.plan_revision` on the draft text, which reads and
plans only) and the `derived_from` and `replaces` the write sent. A publish is the normal
text write (`writes.prepare_text`, then `writes.commit_text` under the claim) as the
draft's author, recorded as published by the person, anchored at the draft's commits and
closing only the parts its dry run closed, with the draft's links resolved again; a draft
of the live text applies its links alone (`writes.publish_links`). The decision's audit
row is written before the store.
"""

from __future__ import annotations

import asyncio
import hashlib
import json
import logging
import uuid
from collections.abc import Collection, Mapping, Sequence
from dataclasses import dataclass, replace
from datetime import datetime, timedelta
from itertools import batched
from typing import TYPE_CHECKING, Any, Literal

from server.auth import authz, org_host
from server.auth.context import current_auth
from server.auth.fail_closed import note_answered_unverified
from server.auth.service_accounts import read_sa_creator
from server.auth.sharing import is_collection
from server.auth.single_user import single_user_person
from server.core.ch import own_write_reads, sequential_reads
from server.core.datetimes import naive_utc_now_ms
from server.core.errors import (
    DraftLimitError,
    DraftOutdatedError,
    LoomServerError,
    NotFoundError,
    PreconditionFailedError,
    ValidationError,
)
from server.core.hashing import sha256_document_text
from server.core.repo_base import _CHClient
from server.knowledge.api.models_anchors import (
    DerivedFromIn,
    DerivedFromOut,
    DraftOut,
    DraftReviewOut,
    LastDecisionOut,
    MarkRef,
    OpenDraftOut,
    ReplacedByOut,
    ReplacesOut,
)
from server.knowledge.api.models_drafts import KnowledgeDraftDecideInput, KnowledgeDraftDecideOutput
from server.knowledge.api.models_knowledge import KnowledgeUpsertInput
from server.knowledge.app import (
    client_channel,
    code_readers,
    copy_freshness,
    document_rules,
    frontmatter_reads,
    link_targets,
    links_read,
    source_claims,
)
from server.knowledge.app.link_targets import LinkPlan
from server.knowledge.app.mark_refs import ref
from server.knowledge.domain import drafts, mark_notes, write_outcome
from server.knowledge.domain.drafts import DraftRow, DraftState, Live, OpenDraft, OpenRow
from server.knowledge.domain.marks import Mark, actor_kind, open_parts
from server.knowledge.domain.sections import SectionLookup, from_record
from server.knowledge.store import document_drafts as store
from server.knowledge.store import document_marks, document_parses
from server.knowledge.store import documents as documents_repo
from server.knowledge.store.document_links import LinkRow
from server.knowledge.store.documents import DocumentRow
from server.memory.app import provenance
from server.memory.domain import review_policy
from server.observability import audit
from server.observability.budget_shape import note_budget_shape
from server.settings import settings

if TYPE_CHECKING:
    from server.knowledge.app.writes import DraftPublish, PreparedText

log = logging.getLogger("loom.knowledge.drafts")

_KEEP = timedelta(days=drafts.DRAFT_KEEP_DAYS)
OPEN_DRAFTS_MAX = 1000  # not a setting: the effective-open drafts one lister's read returns


def live_of(prior: DocumentRow | None) -> Live:
    """The document head as drafts compare it: a tombstone or no row is not live."""
    if prior is None or prior.superseded_at is not None:
        return Live(False, 0)
    return Live(True, prior.revision)


# ---- Storing a draft ----


@dataclass(frozen=True)
class Proposal:
    """What an agent's write proposes, as a draft stores it."""

    title: str
    description: str
    content: str
    tags: tuple[str, ...]
    metadata: str  # JSON, keys sorted, as loom.documents stores it
    change_note: str
    expected_draft_sha256: str | None
    replaces: tuple[str, ...] | None = None  # as sent; None when not sent
    derived_from: str = ""  # JSON as sent; '' when not sent

    def sends_links(self) -> bool:
        """Whether it sends links a stored draft carries: `derived_from`, or entries of
        `replaces`, since a stored `[]` reads as none sent."""
        return bool(self.replaces) or bool(self.derived_from)


@dataclass
class DraftCounts:
    """The waiting drafts of an author and of the namespace, as a batch counts them while
    it stores new ones."""

    mine: int
    total: int


@dataclass(frozen=True)
class DraftStored:
    """What an agent's write held as a draft did: stored (or found already stored) the
    draft, or stored nothing because it did not build on the author's open draft."""

    outcome: Literal["draft", "conflict"]
    # the stored draft; with a conflict, the author's open one or the decided one its hash
    # names (None when no draft of the author has that hash)
    draft: DraftRow | None
    head: write_outcome.Live  # the live document the draft was judged over
    last_decision: DraftRow | None
    conflict_reason: Literal["", "own_draft", "draft_decided", "draft_unknown"] = ""
    # the source whose next sync overwrites a published edit, '' for a document no source owns
    source_name: str = ""


def _proposed(p: Proposal | DraftRow) -> write_outcome.Proposed:
    return write_outcome.Proposed(
        title=p.title,
        content=p.content,
        description=p.description,
        tags=tuple(p.tags),
        metadata=json.loads(p.metadata or "{}"),
    )


async def holds_replaces(
    org: str, writes: Sequence[tuple[Sequence[str] | None, DocumentRow | None]]
) -> list[bool]:
    """Whether a draft over each write's prior can hold the `replaces` it sent
    (`drafts.holds_replaces`): whether a live document's field declares a link is read
    for the writes that send `[]` alone, in one read."""
    ends = [
        (prior.namespace, prior.source_uri)
        for sent, prior in writes
        if sent is not None and not sent and prior is not None and live_of(prior).exists
    ]
    declaring = await link_targets.declaring_replaces(org, ends)
    return [
        drafts.holds_replaces(
            sent,
            live_of(prior),
            declares=prior is not None and (prior.namespace, prior.source_uri) in declaring,
        )
        for sent, prior in writes
    ]


def holds(prior: DocumentRow | None, p: Proposal | DraftRow) -> bool:
    """Whether the live `prior` already holds what `p` proposes, as a guarded write
    compares it (`write_outcome.is_unchanged`)."""
    return write_outcome.is_unchanged(prior, _proposed(p))


class DraftBatch:
    """An agent's write held as drafts of documents of one namespace, whose claims the
    caller holds: `store` decides each document, and `flush` writes every version they
    stored in one insert. The documents' drafts are read once, in one statement with
    sequential consistency, when the first document needs them; the author's waiting
    drafts are counted at the first new draft and then as more are stored."""

    def __init__(
        self,
        org: str,
        namespace: str,
        source_uris: Sequence[str],
        *,
        stamp: Mapping[str, str],
        at: datetime,
    ) -> None:
        self.org, self.namespace, self.stamp, self.at = org, namespace, stamp, at
        self._uris = list(source_uris)
        self._rows: dict[str, list[DraftRow]] | None = None
        self._counts: DraftCounts | None = None
        self._creator: str | None = None
        self._new: list[DraftRow] = []
        self._outdated: dict[tuple[str, str], str] = {}  # (source_uri, draft_id) -> note

    async def store(
        self, source_uri: str, prior: DocumentRow | None, proposal: Proposal
    ) -> DraftStored | write_outcome.Settled:
        """Hold `proposal`, written over `prior` (the head read under the claim), as the
        author's draft of the document. A proposal the live document already holds is
        `unchanged` and stores nothing, as a guarded write would, unless it sends links a
        draft carries (`Proposal.sends_links`): a draft holds them with the live text. A
        retry of the author's open draft stores nothing; a write builds on the author's
        open draft its hash names, from any session, else on its session's own
        (`drafts.builds_on`); one that does not is a conflict (`_conflict`); a new draft
        past the limits raises DraftLimitError 409. Drafts a newer revision overtook are
        stored `outdated` on the way."""
        head = write_outcome.live_of(prior)
        if not proposal.sends_links() and holds(prior, proposal):
            return write_outcome.Settled("unchanged", head, None)
        live, actor, expected = live_of(prior), self.stamp["actor"], proposal.expected_draft_sha256
        rows = await self._rows_of(source_uri)
        mine = drafts.open_of(rows, actor=actor, live=live)
        own = drafts.builds_on(mine, session_id=self.stamp["session_id"], expected=expected)
        last = drafts.last_decision(rows, actor=actor, live=live, now=self.at)
        sha = sha256_document_text(f"{proposal.title}\n{proposal.content}")
        replaces = await _stored_replaces(proposal, live)
        if own is not None and _same(own, sha, proposal, replaces):
            source = _source_name(prior, source_uri)
            return DraftStored("draft", own, head, last, source_name=source)
        if not write_outcome.draft_guard(expected, own.content_sha256 if own is not None else None):
            return _conflict(rows, mine, head, last, actor=actor, expected=expected)
        if own is None:
            await self._count_new()
        dry = await _dry_run(
            self.org, self.namespace, source_uri, prior, self.stamp, proposal, self.at
        )
        row = _draft_row(
            self.org,
            self.namespace,
            source_uri,
            own,
            self.stamp,
            proposal,
            sha,
            replaces,
            live,
            dry,
            self.at,
        )
        row = replace(row, token_creator=await self._token_creator())
        self._new.append(row)
        note = drafts.outdated_note(live)
        self._outdated |= {(source_uri, r.draft_id): note for r in drafts.stale_open(rows, live)}
        source = _source_name(prior, source_uri)
        return DraftStored("draft", row, head, last, source_name=source)

    async def flush(self) -> None:
        """Write what `store` decided: the new draft versions and the `outdated` versions
        of the stale drafts read, whose text one statement reads."""
        keys = [(self.namespace, uri, draft_id) for uri, draft_id in self._outdated]
        with sequential_reads():  # an older version written again here would outrank the newest
            stale = await store.full_rows(self.org, keys)
        outdated = [
            transition(f, "outdated", note=self._outdated[(f.source_uri, f.draft_id)], at=self.at)
            for f in stale
        ]
        await store.insert([*outdated, *self._new])

    async def _rows_of(self, source_uri: str) -> list[DraftRow]:
        if self._rows is None:
            with sequential_reads():
                rows = await store.of_documents(
                    self.org, self.namespace, self._uris, since=self.at - _KEEP
                )
            self._rows = {}
            for r in rows:
                self._rows.setdefault(r.source_uri, []).append(r)
        return self._rows.get(source_uri, [])

    async def _count_new(self) -> None:
        """Count a new draft of the author, or refuse it past the limits."""
        if self._counts is None:
            with sequential_reads():
                waiting = await store.open_counts(
                    self.org, [self.namespace], actor=self.stamp["actor"]
                )
            counted = waiting.get(self.namespace)
            self._counts = DraftCounts(
                mine=counted.mine if counted else 0, total=counted.total if counted else 0
            )
        code = drafts.limit_refusal(self._counts.mine, self._counts.total)
        if code:
            raise DraftLimitError(
                mark_notes.refusal_text(code, n=drafts.limit_count(code), ns=self.namespace),
                reason=code,
            )
        self._counts.mine += 1
        self._counts.total += 1

    async def _token_creator(self) -> str:
        if self._creator is None:
            self._creator = await _token_creator(self.org, self.stamp["actor"])
        return self._creator


async def store_draft(
    *,
    org: str,
    namespace: str,
    source_uri: str,
    prior: DocumentRow | None,
    stamp: Mapping[str, str],
    proposal: Proposal,
    at: datetime,
) -> DraftStored | write_outcome.Settled:
    """`proposal` held as the author's draft of one document (`DraftBatch.store`), under
    the claim the caller holds, and written."""
    batch = DraftBatch(org, namespace, [source_uri], stamp=stamp, at=at)
    stored = await batch.store(source_uri, prior, proposal)
    await batch.flush()
    return stored


@dataclass(frozen=True)
class SentLinks:
    """The link fields of a draft as its write sent them; None for a field it holds none
    of."""

    replaces: list[str] | None
    derived_from: list[DerivedFromIn] | None


async def sent_links(
    org: str, namespace: str, named: Mapping[str, str], *, stamp: Mapping[str, str]
) -> dict[str, SentLinks]:
    """The link fields of the draft a write of each document `named` builds on
    (source_uri -> its `expected_draft_sha256`), picked by `drafts.builds_on` among the
    author's drafts stored `open`: the one of that hash, else the one of the write's
    session, so a retry of a write that took them takes them again. No head is read, so
    a draft a newer revision overtook still lends its links; the write stores nothing,
    since `DraftBatch.store` picks among the effective-open drafts and answers a conflict.
    Read with sequential consistency: the `replaces` its publish sends (`_sent_replaces`,
    which reads a new document's draft text) and its `derived_from`."""
    with sequential_reads():
        rows = await store.of_documents(
            org, namespace, list(named), since=naive_utc_now_ms() - _KEEP
        )
    mine: dict[str, list[DraftRow]] = {}
    for r in rows:  # the newest first, as `drafts.open_of` orders them
        if r.actor == stamp["actor"] and r.state == "open":
            mine.setdefault(r.source_uri, []).append(r)
    found = {
        uri: own
        for uri, rs in mine.items()
        if (own := drafts.builds_on(rs, session_id=stamp["session_id"], expected=named[uri]))
    }
    texts = [(namespace, r.source_uri, r.draft_id) for r in found.values() if drafts.creates(r)]
    if texts:
        with sequential_reads():
            found |= {r.source_uri: r for r in await store.full_rows(org, texts)}
    return {uri: SentLinks(await _sent_replaces(r), _sent_sources(r)) for uri, r in found.items()}


async def _sent_replaces(draft: DraftRow) -> list[str] | None:
    """The `replaces` the write of `draft` sent, as its publish sends them
    (`drafts.publish_replaces`): a new document's draft leaves out those its text's
    frontmatter declares, which the parse links."""
    if not drafts.creates(draft):
        return drafts.publish_replaces(draft, ())
    declared = (await frontmatter_reads.read(draft.content)).links
    return drafts.publish_replaces(draft, {raw for _, raw in declared})


def _sent_sources(draft: DraftRow) -> list[DerivedFromIn] | None:
    """The `derived_from` the write of `draft` sent; None when it sent none."""
    if not draft.derived_from:
        return None
    return [DerivedFromIn.model_validate(s) for s in json.loads(draft.derived_from)]


def _conflict(
    rows: Sequence[DraftRow],
    mine: Sequence[DraftRow],
    head: write_outcome.Live,
    last: DraftRow | None,
    *,
    actor: str,
    expected: str | None,
) -> DraftStored:
    """A write that does not build on the author's open draft: `own_draft` while the
    author holds one (the one `draft: "mine"` serves, whose hash the next write names),
    else `draft_decided` naming the draft its hash names, or `draft_unknown` when no
    draft of the author has that hash."""
    if mine:
        return DraftStored("conflict", mine[0], head, last, "own_draft")
    named = next((r for r in rows if r.actor == actor and r.content_sha256 == expected), None)
    reason: Literal["draft_decided", "draft_unknown"] = (
        "draft_decided" if named else "draft_unknown"
    )
    return DraftStored("conflict", named, head, last, reason)


def _source_name(prior: DocumentRow | None, source_uri: str) -> str:
    """The source a document's text is synced from, '' for any other owner."""
    owner = document_rules.text_owner_of(prior, uri=source_uri)
    return (owner.source_name or mark_notes.NO_SOURCE_NAME) if owner.kind == "source" else ""


async def _stored_replaces(p: Proposal, live: Live) -> tuple[str, ...]:
    """The `replaces` a draft of `p` over `live` stores (`drafts.stored_replaces`), with
    the frontmatter entries of its text at a new address."""
    if live.exists:
        return drafts.stored_replaces(p.replaces, (), live)
    declared = [raw for _, raw in (await frontmatter_reads.read(p.content)).links]
    return drafts.stored_replaces(p.replaces, declared, live)


def _same(own: DraftRow, sha: str, p: Proposal, replaces: Sequence[str]) -> bool:
    return drafts.same_proposal(
        own,
        content_sha256=sha,
        title=p.title,
        description=p.description,
        tags=p.tags,
        metadata=p.metadata,
        change_note=p.change_note,
        replaces=replaces,
        derived_from=p.derived_from,
    )


@dataclass(frozen=True)
class _DryRun:
    clears: tuple[tuple[str, str], ...] = ()
    keeps_open: tuple[str, ...] = ()
    anchor_commits: tuple[tuple[str, str], ...] = ()


async def _dry_run(
    org: str,
    namespace: str,
    source_uri: str,
    prior: DocumentRow | None,
    stamp: Mapping[str, str],
    p: Proposal,
    at: datetime,
) -> _DryRun:
    """The publish of the draft text planned over the live document and its open marks,
    with nothing inserted: the parts it closes, the marks it leaves open and the commit it
    anchors each code namespace at. A plan that fails stores a draft whose publish closes
    no part and anchors at the tip, as a write whose effects were deferred."""
    from server.knowledge.app import anchoring  # anchoring reads these modules' callers

    # not served: the planned row decides the marks and anchors, which answer by id
    doc = documents_repo.row_of(
        documents_repo.build_document_row(
            prior=prior,
            **{k: stamp[k] for k in ("agent", "user_id", "session_id", "actor", "source_class")},
            org=org,
            namespace=namespace,
            source_uri=source_uri,
            title=p.title,
            description=p.description,
            content=p.content,
            tags=list(p.tags),
            metadata=p.metadata,
            version=documents_repo.version_past(documents_repo.version_of(prior)),
            revision=live_of(prior).revision + 1,
            ingested_at=at,
        )
    )
    writer = stamp["actor"]
    channel = client_channel.resolve(None, actor=writer)
    try:
        plan = await anchoring.plan_revision(
            doc,
            writer=writer,
            writer_reads=code_readers.request_reads(org),
            at=at,
            close=anchoring.close_of(doc, writer, at, channel=channel),
            prior=prior,
        )
    except Exception as e:  # noqa: BLE001 — the draft is stored without its dry run; its publish closes no part
        log.warning(
            "draft dry run failed %s/%s/%s: %s", org, namespace, source_uri, type(e).__name__
        )
        return _DryRun()
    return _DryRun(
        clears=tuple(sorted(plan.cleared_parts)),
        keeps_open=tuple(sorted(m.mark_id for m in plan.outcome.marks_open)),
        anchor_commits=tuple(sorted(plan.anchor_commit.items())),
    )


def _draft_row(
    org: str,
    namespace: str,
    source_uri: str,
    own: DraftRow | None,
    stamp: Mapping[str, str],
    p: Proposal,
    sha: str,
    replaces: tuple[str, ...],
    live: Live,
    dry: _DryRun,
    at: datetime,
) -> DraftRow:
    """A new version of the author's open draft `own`, or a new draft, storing `replaces`
    (`_stored_replaces`)."""
    return DraftRow(
        org=org,
        namespace=namespace,
        source_uri=source_uri,
        draft_id=own.draft_id if own is not None else str(uuid.uuid4()),
        agent=stamp["agent"],
        user_id=stamp["user_id"],
        session_id=stamp["session_id"],
        actor=stamp["actor"],
        token_creator="",
        title=p.title,
        description=p.description,
        content=p.content,
        tags=p.tags,
        metadata=p.metadata,
        source_class=stamp["source_class"],
        content_sha256=sha,
        change_note=p.change_note,
        base_revision=live.revision if live.exists else 0,
        replaces=replaces,
        derived_from=p.derived_from,
        state="open",
        state_note="",
        decided_by="",
        decided_channel="",
        decided_at=None,
        published_revision=0,
        clears=dry.clears,
        keeps_open=dry.keeps_open,
        anchor_commits=dry.anchor_commits,
        created_at=own.created_at if own is not None else at,
        updated_at=at,
        version=documents_repo.version_past(own.version if own is not None else 0),
        bytes=len(p.content.encode()),
    )


async def _token_creator(org: str, actor: str) -> str:
    """Who created the author's token: a delegated token's creator, else the creator a
    service account's row names; '' for none or an unread registry."""
    auth = current_auth()
    if auth is not None and auth.creator:
        return str(auth.creator)
    if not actor.startswith("process:"):
        return ""
    try:
        found = await read_sa_creator(org, actor.removeprefix("process:"))
    except Exception:  # noqa: BLE001 — the audit names no creator when the registry is unread
        return ""
    return found.subject if found is not None else ""


def transition(
    row: DraftRow,
    state: DraftState,
    *,
    note: str,
    at: datetime,
    by: str = "",
    channel: str = "",
    revision: int = 0,
) -> DraftRow:
    """The next version of `row` in `state`: outdated with what overtook it, or decided by
    `by` through `channel` with its note."""
    return replace(
        row,
        state=state,
        state_note=note,
        decided_by=by,
        decided_channel=channel,
        decided_at=at if by else None,
        published_revision=revision,
        updated_at=at,
        version=documents_repo.version_past(row.version),
    )


# ---- Outdating ----


@dataclass(frozen=True)
class Written:
    """A document a route just stored or deleted, as outdating reads it."""

    org: str
    namespace: str
    source_uri: str
    live: Live
    published_draft_id: str = ""


def _overtaken(row: DraftRow, heads: Mapping[tuple[str, str], Written]) -> bool:
    """Whether the new head of `row`'s document overtook it, and it is not the draft that
    head published."""
    w = heads[(row.namespace, row.source_uri)]
    return (
        row.draft_id != w.published_draft_id and drafts.effective_state(row, w.live) == "outdated"
    )


async def outdate_after(written: Sequence[Written], *, at: datetime) -> None:
    """Store `outdated` on the stored-open drafts of the written documents that the new
    head overtook, but the draft a publish made live. A plain read finds them, not a
    sequential one: a draft it misses reads outdated everywhere already, and the next
    claimed act on its document stores it so. Their text is read sequentially and judged
    again: an older version a lagging replica served, stored past its clock, would outrank
    the author's newest text or a person's decision."""
    by_org: dict[str, list[Written]] = {}
    for w in written:
        by_org.setdefault(w.org, []).append(w)
    for org, docs in by_org.items():
        heads = {(w.namespace, w.source_uri): w for w in docs}
        listed = await store.open_of_documents(org, sorted(heads))
        keys = [(r.namespace, r.source_uri, r.draft_id) for r in listed if _overtaken(r, heads)]
        with sequential_reads():
            full = await store.full_rows(org, keys)
        notes = {key: drafts.outdated_note(w.live) for key, w in heads.items()}
        await store.insert(
            [
                transition(f, "outdated", note=notes[(f.namespace, f.source_uri)], at=at)
                for f in full
                if _overtaken(f, heads)
            ]
        )


# ---- What readers are served ----


def author_kind(actor: str) -> Literal["person", "agent"]:
    return "person" if review_policy.is_person(actor) else "agent"


def draft_out(row: DraftRow, live: Live, *, content: bool = False) -> DraftOut:
    """`row` as served, in its effective state against `live`."""
    state = drafts.effective_state(row, live)
    note = row.state_note
    if row.state == "open" and state == "outdated":
        note = drafts.outdated_note(live)
    return DraftOut(
        draft_id=row.draft_id,
        namespace=row.namespace,
        source_uri=row.source_uri,
        title=row.title,
        author=row.actor,
        author_kind=author_kind(row.actor),
        session_id=row.session_id,
        base_revision=row.base_revision,
        content_sha256=row.content_sha256,
        change_note=row.change_note,
        state=state,
        note=note,
        decided_by=row.decided_by,
        decided_channel=row.decided_channel,
        decided_at=row.decided_at,
        published_revision=row.published_revision,
        replaces=list(row.replaces),
        bytes=row.bytes,
        created_at=row.created_at,
        updated_at=row.updated_at,
        content=row.content if content else None,
    )


def last_decision_out(row: DraftRow | None, live: Live) -> LastDecisionOut | None:
    """The author's last ended draft of the document, as a write answers it."""
    if row is None:
        return None
    out = draft_out(row, live)
    if out.state == "open":
        return None
    return LastDecisionOut(
        draft_id=out.draft_id,
        state=out.state,
        note=out.note,
        decided_by=out.decided_by,
        decided_at=out.decided_at,
        published_revision=out.published_revision,
    )


def _live(head: write_outcome.Live) -> Live:
    return Live(head.exists, head.revision)


def stored_decision(d: DraftStored) -> LastDecisionOut | None:
    """The author's last ended draft of the document, as the write held as `d` answers it."""
    return last_decision_out(d.last_decision, _live(d.head))


def stored_note(source_uri: str, d: DraftStored) -> str:
    """The sentence an agent's write held as a draft, or refused as a conflict with its
    drafts, answers."""
    head, row = d.head, d.draft
    if d.outcome == "draft" and row is not None:
        note = mark_notes.refusal_text(
            "draft_stored" if head.exists else "draft_stored_new",
            revision=head.revision,
            uri=source_uri,
            hash=row.content_sha256,
            ns=row.namespace,
            link=review_link(row.namespace, source_uri, row.draft_id),
        )
        if drafts.creates(row):
            note += mark_notes.refusal_text(
                "draft_stored_replaces", uri=source_uri, old_uri=", ".join(row.replaces)
            )
        if d.source_name:
            note += mark_notes.refusal_text("draft_stored_source", source_name=d.source_name)
        return note
    if d.conflict_reason == "own_draft":
        return mark_notes.refusal_text("conflict_own_draft", uri=source_uri)
    if row is None:  # `draft_unknown`: no draft of the author has the hash the write named
        return mark_notes.refusal_text(
            "conflict_draft_unknown", uri=source_uri, revision=head.revision
        )
    why = f": {row.state_note}" if row.state_note else ""
    return mark_notes.refusal_text(
        "conflict_draft_decided",
        state=drafts.effective_state(row, _live(head)),
        note=why,
        uri=source_uri,
        revision=head.revision,
    )


def review_link(namespace: str, source_uri: str, draft_id: str) -> str:
    """Where a person reviews the draft: the Library path on the host the write came in
    on, an org host or else the public base URL (a bare path when none is set), where
    the person's dashboard session is."""
    path = drafts.review_path(namespace, source_uri, draft_id, collection=is_collection(namespace))
    org = org_host.current()
    base = org_host.origin(org) if org else settings.public_base_url.strip().rstrip("/")
    return f"{base}{path}"


def _ordered(rows: Sequence[DraftRow], lives: Mapping[tuple[str, str], Live]) -> list[DraftRow]:
    """Effective-open drafts first, then the newest."""

    def key(r: DraftRow) -> tuple[bool, float]:
        live = lives.get((r.namespace, r.source_uri), Live(False, 0))
        return (drafts.effective_state(r, live) != "open", -r.updated_at.timestamp())

    return sorted(rows, key=key)


@dataclass(frozen=True)
class GetDrafts:
    """The drafts knowledge.get serves about one document."""

    your_draft: DraftOut | None = None
    draft: DraftOut | None = None
    drafts: list[DraftOut] | None = None


@dataclass(frozen=True)
class GetReads:
    """What knowledge.get reads of a document's drafts, beside the document's own read:
    the drafts of the keep window without their text, the one asked for with its text,
    the caller's drafts stored open with their text when it asks for its own (`mine`),
    and whether the caller writes the namespace."""

    actor: str
    writer: bool
    rows: list[DraftRow]
    asked: DraftRow | None
    own_texts: list[DraftRow]
    now: datetime

    def cleared(self, live: Live, marks: Sequence[Mark]) -> frozenset[str]:
        """The ids of the open `marks` an effective-open draft of the document clears, for
        a writer of the namespace (none for another reader): leave those sections to it."""
        if not self.writer:
            return frozenset()
        waiting = [r for r in self.rows if drafts.effective_state(r, live) == "open"]
        return frozenset(m.mark_id for r in waiting for m in drafts.clears(r, marks))

    async def served(
        self, org: str, prior: DocumentRow | None, *, synced_from: str = ""
    ) -> GetDrafts:
        """The caller's own draft of the document against its head `prior` (its newest
        effective-open one from any session, which its next write may name, else the last
        one decided within the keep window), the draft it asks for with its text
        (`draft_id`: a writer of the namespace or its author; `mine`: that open one), and
        for a writer every draft of the document within the window, open first. A writer's
        `draft_id` draft carries what publishing it does (`reviewed`; `synced_from` the
        source the document syncs from). A draft the caller may not read is served as an
        unknown id is: null."""
        live = live_of(prior)
        mine = drafts.open_of(self.rows, actor=self.actor, live=live)
        own_open = mine[0] if mine else None
        yours = own_open or drafts.last_decision(
            self.rows, actor=self.actor, live=live, now=self.now
        )
        asked = self.asked
        if asked is not None and not (self.writer or asked.actor == self.actor):
            asked = None
        if asked is None and own_open is not None:
            asked = next((r for r in self.own_texts if r.draft_id == own_open.draft_id), None)
        lives = {(r.namespace, r.source_uri): live for r in self.rows}
        draft = None
        if asked is not None:
            draft = draft_out(asked, live, content=True)
            if self.writer and asked is self.asked:  # named by draft_id
                draft.review = await reviewed(org, asked, prior, synced_from=synced_from)
        return GetDrafts(
            your_draft=draft_out(yours, live) if yours is not None else None,
            draft=draft,
            drafts=[draft_out(r, live) for r in _ordered(self.rows, lives)]
            if self.writer
            else None,
        )


async def get_reads(
    org: str, namespace: str, source_uri: str, *, mine: bool, draft_id: str | None
) -> GetReads:
    """knowledge.get's reads of the document's drafts for the caller (`GetReads`), named
    as its writes stamp the drafts it authors (`document_rules.review_actor`). A copy of
    an assigned source nobody verified within the bound has none of its drafts read: its
    address answers as one that holds none. A writer check that could not be read leaves
    out what a writer alone reads of the drafts: the other authors' drafts, the marks an
    open draft clears and what publishing the named draft does. It marks the request the
    server's where it alone withholds the draft `draft_id` names."""
    now = naive_utc_now_ms()
    actor = document_rules.review_actor()
    if await copy_freshness.hidden(org, namespace, source_uri):
        writer = await authz.row_reach(org, namespace, authz.Role.WRITER)
        return GetReads(actor, bool(writer), [], None, [], now)
    with own_write_reads():  # a get right after a write held as a draft must see it
        writer, rows, asked = await asyncio.gather(
            authz.row_reach(org, namespace, authz.Role.WRITER),
            store.of_document(org, namespace, source_uri, since=now - _KEEP),
            store.get(org, namespace, source_uri, draft_id) if draft_id else _none(),
        )
        own = [r for r in rows if r.actor == actor and r.state == "open"] if mine else []
        texts = await store.full_rows(org, [(r.namespace, r.source_uri, r.draft_id) for r in own])
    if writer is None and asked is not None and asked.actor != actor:
        note_answered_unverified()  # the named draft answers as an unknown id
    return GetReads(actor, bool(writer), rows, asked, texts, now)


async def _none() -> None:
    return None


async def _lives(org: str, rows: Sequence[DraftRow]) -> dict[tuple[str, str], Live]:
    """The live head of each listed draft's document, read without its text."""
    by_ns: dict[str, set[str]] = {}
    for r in rows:
        by_ns.setdefault(r.namespace, set()).add(r.source_uri)
    lives: dict[tuple[str, str], Live] = {}
    for ns, uris in by_ns.items():
        heads = await documents_repo.revision_heads(org, ns, sorted(uris))
        for uri in uris:
            head = heads.get(uri)
            lives[(ns, uri)] = Live(head is not None, head.revision if head is not None else 0)
    return lives


async def listed(
    org: str,
    *,
    actor: str,
    mine: Collection[str],
    writer_namespaces: Collection[str],
    uri_prefixes: Sequence[str] = (),
) -> list[DraftOut]:
    """knowledge.list's `drafts`: the caller's own drafts in `mine` (`my_drafts`) and every
    author's drafts in `writer_namespaces` (`has_open_draft`), changed within the keep
    window or still open; effective-open first, then the newest, at most
    DRAFTS_LISTED_MAX. None at a copy address of an assigned source nobody verified
    within the bound, as the list leaves its document out."""
    since = naive_utc_now_ms() - _KEEP
    limit = drafts.DRAFTS_LISTED_MAX
    held = await copy_freshness.withheld(org, sorted({*mine, *writer_namespaces}))
    rows: dict[str, DraftRow] = {}
    if writer_namespaces:
        for r in await store.of_namespaces(
            org,
            sorted(writer_namespaces),
            since=since,
            uri_prefixes=uri_prefixes,
            limit=limit,
            exclude=held.sql,
        ):
            rows[r.draft_id] = r
    if mine:
        for r in await store.of_actor(
            org,
            sorted(mine),
            actor=actor,
            since=since,
            uri_prefixes=uri_prefixes,
            limit=limit,
            exclude=held.sql,
        ):
            rows[r.draft_id] = r
    lives = await _lives(org, list(rows.values()))
    ordered = _ordered(list(rows.values()), lives)[:limit]
    return [draft_out(r, lives[(r.namespace, r.source_uri)]) for r in ordered]


@dataclass(frozen=True)
class ListSelection:
    """knowledge.list's draft filters, resolved: `has_open_draft` over the listed
    namespaces the caller writes (None when not sent), `my_drafts` over every listed one
    (None when not sent), for the caller `actor`."""

    actor: str
    since: datetime
    writer_namespaces: tuple[str, ...] | None
    mine: tuple[str, ...] | None

    def term(self, org: str, params: dict[str, Any]) -> str:
        """The list term keeping the documents the filters select; sets its parameters."""
        terms = []
        if self.writer_namespaces is not None:
            terms.append(store.open_keys_term(params, org, self.writer_namespaces))
        if self.mine is not None:
            terms.append(
                store.actor_keys_term(params, org, self.mine, actor=self.actor, since=self.since)
            )
        return " AND ".join(terms)

    async def drafts(self, org: str, uri_prefixes: Sequence[str]) -> list[DraftOut]:
        return await listed(
            org,
            actor=self.actor,
            mine=self.mine or (),
            writer_namespaces=self.writer_namespaces or (),
            uri_prefixes=uri_prefixes,
        )


async def list_selection(
    org: str, namespaces: Sequence[str], *, has_open_draft: bool, my_drafts: bool
) -> ListSelection | None:
    """The draft filters of a knowledge.list over `namespaces`, for the caller named as its
    writes stamp its drafts (`document_rules.review_actor`); None when neither is sent. A
    namespace whose writer check could not be read is left out of `has_open_draft` like
    one the caller does not write, and marks the request the server's."""
    if not (has_open_draft or my_drafts):
        return None
    writers: tuple[str, ...] | None = None
    if has_open_draft:
        reach = await asyncio.gather(
            *(authz.row_in_scope(org, ns, authz.Role.WRITER) for ns in namespaces)
        )
        writers = tuple(ns for ns, ok in zip(namespaces, reach, strict=True) if ok)
    return ListSelection(
        actor=document_rules.review_actor(),
        since=naive_utc_now_ms() - _KEEP,
        writer_namespaces=writers,
        mine=tuple(namespaces) if my_drafts else None,
    )


async def review_counts(org: str, namespaces: Sequence[str]) -> dict[str, tuple[int, int]]:
    """namespace -> (its effective-open drafts, its open marks), 0 for none, for each of
    `namespaces`: what waits for a person who publishes there. One grouped read of each
    table, side by side; the caller decided who may read the counts."""
    if not namespaces:
        return {}
    drafts_by, marks_by = await asyncio.gather(
        waiting_counts(org, namespaces), document_marks.namespace_open_counts(org, namespaces)
    )
    return {ns: (drafts_by[ns][0], marks_by.get(ns, 0)) for ns in namespaces}


# ---- What a person reviews ----


async def open_rows_for(
    org: str, docs: Sequence[tuple[str, str]], *, writer_namespaces: Collection[str]
) -> list[OpenRow]:
    """The effective-open drafts of those of the (namespace, source_uri) `docs` in
    `writer_namespaces`, oldest first, without their text; none for no such document."""
    wanted = sorted({d for d in docs if d[0] in writer_namespaces})
    if not wanted:
        return []
    namespaces = sorted({ns for ns, _ in wanted})
    return await store.open_rows(org, namespaces, docs=wanted, limit=OPEN_DRAFTS_MAX)


def open_drafts_of(
    rows: Sequence[OpenRow],
    marks: Mapping[tuple[str, str], Sequence[Mark]],
    lookups: Mapping[tuple[str, str], SectionLookup],
    *,
    now: datetime,
) -> dict[tuple[str, str], list[OpenDraft]]:
    """(namespace, source_uri) -> the open drafts of `rows` there, oldest first, each
    naming the open `marks` of its document publishing it clears by their sections'
    addresses in the document's `lookups`."""
    out: dict[tuple[str, str], list[OpenDraft]] = {}
    for r in rows:
        key = (r.namespace, r.source_uri)
        drafted = drafts.open_draft(r, marks.get(key, ()), lookups.get(key), now=now)
        out.setdefault(key, []).append(drafted)
    return out


async def section_lookups(
    org: str, docs: Sequence[tuple[str, str]]
) -> dict[tuple[str, str], SectionLookup]:
    """The sections of each of `docs` with a live parse record, which name a mark's
    section as a read of the document's marks names it."""
    found = await document_parses.sections_of_many(org, docs)
    return {key: SectionLookup(from_record(cols)) for key, cols in found.items()}


async def open_drafts_for(
    org: str, docs: Sequence[tuple[str, str]], *, writer_namespaces: Collection[str]
) -> dict[tuple[str, str], list[OpenDraft]]:
    """The open drafts of those of `docs` in `writer_namespaces` (`open_drafts_of`),
    against each document's open marks and sections."""
    rows = await open_rows_for(org, docs, writer_namespaces=writer_namespaces)
    if not rows:
        return {}
    keys = sorted({(r.namespace, r.source_uri) for r in rows})
    marks, lookups = await asyncio.gather(
        document_marks.open_of_documents(org, keys), section_lookups(org, keys)
    )
    return open_drafts_of(rows, marks, lookups, now=naive_utc_now_ms())


def open_draft_out(d: OpenDraft) -> OpenDraftOut:
    return OpenDraftOut(
        draft_id=d.draft_id,
        author=d.author,
        author_kind=author_kind(d.author),
        age_s=d.age_s,
        clears_marks=[address for _mark_id, address in d.clears],
        change_note=d.change_note,
        base_revision=d.base_revision,
        bytes_delta=d.bytes_delta,
    )


async def waiting_counts(
    org: str, namespaces: Collection[str], *, held: copy_freshness.Withheld | None = None
) -> dict[str, tuple[int, datetime | None]]:
    """namespace -> (its effective-open drafts, the oldest one's `created_at`; 0 and None
    for none), for each of `namespaces`. A draft at a copy address of an assigned source
    nobody verified within the bound (`held`, read here when not given) is not counted,
    as `listed` lists none there."""
    wanted = sorted(set(namespaces))
    if held is None:
        held = await copy_freshness.withheld(org, wanted)
    got = await store.open_counts(org, wanted, exclude=held.sql)
    return {ns: (c.total, c.oldest) if (c := got.get(ns)) else (0, None) for ns in namespaces}


async def reviewed(
    org: str, row: DraftRow, prior: DocumentRow | None, *, synced_from: str = ""
) -> DraftReviewOut:
    """What publishing `row` does against the document's head `prior`: the live revision
    it replaces and who published that and, for an effective-open draft, whether it
    writes a revision (`_writes_revision`) beside one read of the page's edges, then at
    once the documents it newly marks replaced and the links it ends (`_replaced`) and
    the sources it records the text as built from (`links_read.named_sources`), then
    what `_publishing` reads; nothing more for a draft that can no longer be published."""
    live = live_of(prior)
    head = prior if live.exists and prior is not None else None
    published = DraftReviewOut(
        synced_from=synced_from,
        live_revision=live.revision,
        published_author=head.actor if head is not None else "",
        published_author_kind=actor_kind(head.actor) if head is not None and head.actor else "",
        published_at=head.ingested_at if head is not None else None,
    )
    if drafts.effective_state(row, live) != "open":
        return published
    page, sources = (row.namespace, row.source_uri), _sent_sources(row)
    links, writes = await asyncio.gather(
        links_read.page_links(org, [page], replaces=True), _writes_revision(row, prior)
    )
    edges = links.declared.get(page, ())
    (replaces, ends_replaces, ends_derived_from), derived_from = await asyncio.gather(
        _replaced(org, row, sources, edges),
        links_read.named_sources(org, page, sources or [], edges),
    )
    clears, after, outdates = await _publishing(org, row, outdating=writes)
    return published.model_copy(
        update={
            "clears_marks": clears,
            "after_draft_marks": after,
            "replaces": replaces,
            "derived_from": derived_from,
            "ends_replaces": ends_replaces,
            "ends_derived_from": ends_derived_from,
            "outdates": outdates,
            "writes_revision": writes,
        }
    )


async def _writes_revision(row: DraftRow, prior: DocumentRow | None) -> bool:
    """Whether publishing `row` over `prior` writes a revision: any draft but one of the
    live text, whose links alone its publish applies (`_relinks`, as the write path
    settles it)."""
    from server.knowledge.app import writes

    if drafts.creates(row) or not drafts.carries_links(row):
        return True
    settled = writes.settle_text(await _body(row), prior, _author_stamp(row))
    return settled is None or not _relinks(row, settled)


async def _publishing(
    org: str, row: DraftRow, *, outdating: bool
) -> tuple[list[MarkRef], list[MarkRef], list[OpenDraftOut]]:
    """The open marks publishing `row` clears, apart from those it does not address, and,
    when it writes a revision (`outdating`), the document's other open drafts it outdates,
    each mark named by its section's address in the document's sections. Read here, not
    taken from knowledge.get's own reads: its drafts carry no size of the live text
    (`OpenRow.live_bytes`), and its marks are missing when their read failed."""
    key = (row.namespace, row.source_uri)
    marks_by, others, lookups = await asyncio.gather(
        document_marks.open_of_documents(org, [key]),
        _others_open(org, row) if outdating else _no_drafts(),
        section_lookups(org, [key]),
    )
    marks, lookup = marks_by.get(key, []), lookups.get(key)
    outdated = open_drafts_of(others, marks_by, lookups, now=naive_utc_now_ms()).get(key, [])
    return (
        [ref(m, open_parts(m), lookup) for m in drafts.clears(row, marks)],
        [ref(m, open_parts(m), lookup) for m in drafts.after_draft(row, marks)],
        [open_draft_out(d) for d in outdated],
    )


async def _others_open(org: str, row: DraftRow) -> list[OpenRow]:
    """The document's effective-open drafts but `row`."""
    key = (row.namespace, row.source_uri)
    rows = await store.open_rows(org, [row.namespace], docs=[key], limit=OPEN_DRAFTS_MAX)
    return [o for o in rows if o.draft_id != row.draft_id]


async def _no_drafts() -> list[OpenRow]:
    return []


async def _replaced(
    org: str, row: DraftRow, sources: Sequence[DerivedFromIn] | None, edges: Sequence[LinkRow]
) -> tuple[list[ReplacedByOut], list[ReplacesOut], list[DerivedFromOut]]:
    """The documents publishing `row` newly marks replaced (`link_targets.newly_replaced`):
    those named by the `replaces` its publish sends and by its text's frontmatter, each
    with its title while live; then each entry of its `replaces` the reviewer cannot
    replace, which refuses their publish, unreadable and named as its author sent it, as
    `DraftOut.replaces` names it, never saying why. With them, the links its publish ends
    (`links_read.ended`, `sources` the `derived_from` it sends, `edges` the page's live
    edges): the documents the document stops replacing and the sources it stops
    recording."""
    page = (row.namespace, row.source_uri)
    declared = await link_targets.declared_of(page, row.tags, row.content)
    field = drafts.publish_replaces(row, {raw for _, raw in declared.links})
    frontmatter, sent = link_targets.named(declared, field)
    (newly, refused), (unreplaced, dropped) = await asyncio.gather(
        link_targets.newly_replaced(org, declared, field or ()),
        links_read.ended(org, page, edges, sources=sources, field=sent, frontmatter=frontmatter),
    )
    targets = [(t.namespace, t.source_uri) for t in newly]
    titles = await links_read.titles(org, targets) if targets else {}
    named = [
        ReplacedByOut(readable=True, namespace=ns, source_uri=uri, title=titles.get((ns, uri), ""))
        for ns, uri in targets
    ]
    refusals = [ReplacedByOut(readable=False, namespace=ns, source_uri=uri) for ns, uri in refused]
    return named + refusals, unreplaced, dropped


# ---- Expiry ----


async def expire(org: str, *, now: datetime, ch: _CHClient | None = None) -> int:
    """Delete every version at once of `org`'s drafts decided or outdated more than
    DRAFT_KEEP_DAYS ago, and of its stored-open ones last changed that long ago that a
    newer revision or a delete overtook; at most a thousand of each. The drafts deleted."""
    ids = sorted(set(await store.expired(org, now - _KEEP, ch=ch)))
    for part in batched(ids, 1000):
        await store.delete(org, list(part), ch=ch)
    return len(ids)


# ---- knowledge.draft_decide ----


def _refuse_fields(input: KnowledgeDraftDecideInput) -> None:
    if input.decision == "reject" and not input.note.strip():
        raise ValidationError(
            "note: say why the draft is rejected", reason="note_required", field="note"
        )
    if input.decision == "publish" and (
        len(input.approved_sha256) != 64
        or any(c not in "0123456789abcdef" for c in input.approved_sha256)
    ):
        raise ValidationError(
            "approved_sha256: send the content_sha256 of the draft text you read",
            reason="approved_sha256",
            field="approved_sha256",
        )


async def handle_knowledge_draft_decide(
    input: KnowledgeDraftDecideInput,
) -> KnowledgeDraftDecideOutput:
    """Publish or reject a document draft: a person's act over HTTP. A publish stores the
    draft text through the normal write path as its author, recorded as published by the
    person, with the decision's audit row written first; a reject stores the draft
    `rejected` with the note. A repeat of a decision that landed answers it again."""
    _refuse_fields(input)
    publisher = provenance.deciding_actor()
    document_rules.require_person("draft", actor=publisher)
    channel = client_channel.resolve(input.client_channel, actor=publisher)
    with own_write_reads():
        draft = await store.get(input.org, input.namespace, input.source_uri, input.draft_id)
    if draft is None:
        raise NotFoundError("no such draft")
    if input.decision == "reject":
        return await _reject(input, publisher, channel)
    return await _publish(input, draft, publisher, channel)


def _decided(state: str) -> PreconditionFailedError:
    return PreconditionFailedError(
        mark_notes.refusal_text("draft_decided", state=state), reason="draft_decided", state=state
    )


def _landed(draft: DraftRow, prior: DocumentRow | None, rows: Sequence[DraftRow] = ()) -> bool:
    """Whether a publish of `draft` stored its revision but not the draft's `published`
    version (a crash between the two): the live revision is the one it stores
    (`drafts.lands_at`), was published from a draft, holds the draft's fields and change
    note, and no other draft of the document in `rows` (read under the claim; none before
    it, where the check only advises) is recorded as writing it. The revision's author
    is not compared: a publish that keeps the text keeps the document's author
    (`writes._author_for`)."""
    if draft.state != "open" or prior is None:
        return False
    return (
        drafts.lands_at(draft, prior.revision)
        and bool(prior.published_by)
        and prior.change_note == draft.change_note
        and write_outcome.holds_fields(prior, _proposed(draft))
        and not any(
            r.published_revision == prior.revision and drafts.wrote_revision(r)
            for r in rows
            if r.draft_id != draft.draft_id
        )
    )


def _author_stamp(draft: DraftRow) -> dict[str, str]:
    return {
        "agent": draft.agent,
        "user_id": draft.user_id,
        "session_id": draft.session_id,
        "actor": draft.actor,
        "source_class": draft.source_class,
    }


async def _body(draft: DraftRow) -> KnowledgeUpsertInput:
    """The draft as the upsert its publish writes, guarded by its base, with the links its
    write sent."""
    return KnowledgeUpsertInput(
        org=draft.org,
        namespace=draft.namespace,
        source_uri=draft.source_uri,
        content=draft.content,
        title=draft.title,
        description=draft.description,
        tags=list(draft.tags),
        metadata=json.loads(draft.metadata or "{}"),
        expected_revision=drafts.publish_guard(draft),
        change_note=draft.change_note,
        derived_from=_sent_sources(draft),
        replaces=await _sent_replaces(draft),
    )


async def _links(body: KnowledgeUpsertInput) -> LinkPlan | None:
    """The draft's links resolved again, under the publisher's request: a document it
    replaces deleted since, or a source it names gone, answers the 422 of a write, and
    the draft stays open."""
    return await link_targets.resolve(
        body.org,
        body.namespace,
        body.source_uri,
        derived_from=body.derived_from,
        replaces=body.replaces,
        tags=body.tags,
    )


async def _record(
    input: KnowledgeDraftDecideInput, draft: DraftRow, publisher: str, channel: str
) -> None:
    """The decision's audit row, written before the store: a decision without its record
    does not happen. Names, numbers and hashes: the note as its hash and length."""
    await audit.emit_strict(
        "knowledge.draft_decide",
        org=input.org,
        namespace=input.namespace,
        actor=publisher,
        subject={
            "source_uri": input.source_uri,
            "draft_id": draft.draft_id,
            "decision": input.decision,
            "content_sha256": draft.content_sha256,
            "base_revision": draft.base_revision,
            "author": draft.actor,
            "author_session": draft.session_id,
            "token_creator": draft.token_creator,
            "channel": channel,
            "note_sha256": hashlib.sha256(input.note.encode()).hexdigest() if input.note else "",
            "note_chars": len(input.note),
            "single_user": bool(single_user_person()),
        },
    )


async def _claimed_reads(
    input: KnowledgeDraftDecideInput,
) -> tuple[DraftRow, DocumentRow | None, list[DraftRow]]:
    """Under the claim: the draft, the document's newest row and its drafts."""
    org, ns, uri = input.org, input.namespace, input.source_uri
    with sequential_reads():
        draft = await store.get(org, ns, uri, input.draft_id)
        # not served: the prior row gives the live revision and whether the draft landed
        prior = await documents_repo.get_one(org, ns, uri, include_superseded=True)
        rows = await store.of_document(org, ns, uri, since=naive_utc_now_ms() - _KEEP)
    if draft is None:  # erased since the read before the claim
        raise NotFoundError("no such draft")
    return draft, prior, rows


def _answer(
    outcome: Literal["published", "rejected"],
    row: DraftRow,
    live: Live,
    marks_cleared: Sequence[MarkRef] = (),
    outdated: Sequence[str] = (),
) -> KnowledgeDraftDecideOutput:
    return KnowledgeDraftDecideOutput(
        outcome=outcome,
        revision=live.revision,
        draft=draft_out(row, live),
        marks_cleared=list(marks_cleared),
        outdated_drafts=list(outdated),
    )


async def _reject(
    input: KnowledgeDraftDecideInput, publisher: str, channel: str
) -> KnowledgeDraftDecideOutput:
    """Store the draft `rejected` with the note, under its document's claim: a rejected
    one answers again; a published one is 409 `draft_decided`."""
    async with source_claims.holding_source(input.org, input.namespace, input.source_uri):
        draft, prior, rows = await _claimed_reads(input)
        live = live_of(prior)
        if draft.state == "rejected":
            return _answer("rejected", draft, live)
        if draft.state == "published" or _landed(draft, prior, rows):
            raise _decided("published")
        await _record(input, draft, publisher, channel)
        at = naive_utc_now_ms()
        row = transition(draft, "rejected", note=input.note, at=at, by=publisher, channel=channel)
        await store.insert([row])
    return _answer("rejected", row, live)


def _publishable(draft: DraftRow, approved: str, live: Live) -> None:
    """The refusals of a publish that hold whatever happens under the claim, checked
    before the draft text is embedded: a rejected, outdated or changed draft."""
    if draft.state == "rejected":
        raise _decided("rejected")
    if drafts.effective_state(draft, live) == "outdated":
        raise _outdated(live)
    if approved != draft.content_sha256:
        raise _changed(draft)


def _outdated(live: Live) -> DraftOutdatedError:
    return DraftOutdatedError(mark_notes.refusal_text("draft_outdated", revision=live.revision))


def _already_live(live: Live) -> PreconditionFailedError:
    return PreconditionFailedError(
        mark_notes.refusal_text("draft_live", revision=live.revision), reason="draft_live"
    )


def _settled(draft: DraftRow, settled: write_outcome.Settled) -> LoomServerError:
    """The refusal of a publish the write path stored nothing for: the live revision
    already holds the draft, or a newer one overtook it."""
    live = _live(settled.live)
    if settled.outcome == "unchanged" and live.revision == draft.base_revision:
        return _already_live(live)
    return _outdated(live)


def _changed(draft: DraftRow) -> PreconditionFailedError:
    return PreconditionFailedError(
        mark_notes.refusal_text("approved_sha256"),
        reason="approved_sha256",
        current_sha256=draft.content_sha256,
    )


async def _publish(
    input: KnowledgeDraftDecideInput, draft: DraftRow, publisher: str, channel: str
) -> KnowledgeDraftDecideOutput:
    """Publish the draft: embedded before the claim, then judged again and stored under
    it, after the audit row."""
    # not served: the prior row gives the live revision and whether the draft landed
    prior = await documents_repo.get_one(
        input.org, input.namespace, input.source_uri, include_superseded=True
    )
    prepared: PreparedText | None = None
    if draft.state == "open" and not _landed(draft, prior):
        _publishable(draft, input.approved_sha256, live_of(prior))
        p, _ = await _prepared(draft, _publish_of(draft, publisher, channel))
        # settled over a head that moved: the claimed checks answer it
        prepared = None if isinstance(p, write_outcome.Settled) else p
    async with source_claims.holding_source(input.org, input.namespace, input.source_uri):
        out = await _publish_claimed(input, prepared, publisher, channel)
    note_budget_shape("publish")
    return out


def _publish_of(draft: DraftRow, publisher: str, channel: str) -> DraftPublish:
    """The person's publish of this version of the draft, as its write carries it."""
    from server.knowledge.app import writes  # writes stores drafts through this module

    anchor_at, draft_clears = drafts.publish_inputs(draft)
    return writes.DraftPublish(
        publisher, draft.draft_id, draft.version, channel, anchor_at, draft_clears
    )


async def _prepared(
    draft: DraftRow, publish: DraftPublish
) -> tuple[PreparedText | write_outcome.Settled, LinkPlan | None]:
    """The draft text chunked and embedded as its publish writes it, no claim taken, or
    how the write path settled it, with nothing embedded; and the draft's links resolved
    again (`_links`), which the prepared write carries."""
    from server.knowledge.app import writes

    body = await _body(draft)
    links = await _links(body)
    p = await writes.prepare_text(
        body, route="knowledge.upsert", stamp=_author_stamp(draft), links=links, publish=publish
    )
    return p, links


async def _publish_claimed(
    input: KnowledgeDraftDecideInput,
    prepared: PreparedText | None,
    publisher: str,
    channel: str,
) -> KnowledgeDraftDecideOutput:
    """The publish under the document's claim: a landed publish is repaired without a
    second revision, its links applied again (`_relink_landed`); a published draft
    answers again; then the claimed refusals (a live revision that already holds a draft
    without links among them), a draft with links whose write would store nothing
    published as its links alone (`_publish_links`), and for any other the audit row, the
    write, and the draft's `published` version."""
    from server.knowledge.app import writes

    draft, prior, rows = await _claimed_reads(input)
    live = live_of(prior)
    at = naive_utc_now_ms()
    if _landed(draft, prior, rows):
        assert prior is not None
        marks = await _relink_landed(draft, prior, _publish_of(draft, publisher, channel))
        row = transition(
            draft,
            "published",
            note=input.note,
            at=at,
            by=publisher,
            channel=channel,
            revision=prior.revision,
        )
        await store.insert([row])
        return _answer("published", row, live, marks)
    if draft.state == "published":
        return _answer("published", draft, live)
    if draft.state == "rejected":
        raise _decided("rejected")
    if drafts.effective_state(draft, live) == "outdated":
        if draft.state == "open":
            outdated = transition(draft, "outdated", note=drafts.outdated_note(live), at=at)
            await store.insert([outdated])
        raise _outdated(live)
    if input.approved_sha256 != draft.content_sha256:
        raise _changed(draft)
    if holds(prior, draft) and not drafts.carries_links(draft):
        raise _already_live(live)
    publish = _publish_of(draft, publisher, channel)
    # Read as landed or settled before the claim, or prepared from a version of the draft
    # its author replaced since, with the same text and other fields or dry run.
    if prepared is None or prepared.publish != publish:
        p, links = await _prepared(draft, publish)
        if isinstance(p, write_outcome.Settled) and _relinks(draft, p):
            assert prior is not None and links is not None  # the live revision holds the draft
            return await _publish_links(input, draft, prior, publish, links)
        if isinstance(p, write_outcome.Settled):  # a writer without the claim moved the head
            raise _settled(draft, p)
        prepared = p
    await _record(input, draft, publisher, channel)
    outdates = [
        r.draft_id
        for r in rows
        if r.draft_id != draft.draft_id and drafts.effective_state(r, live) == "open"
    ]
    result = await writes.commit_text(prepared)
    if isinstance(result, write_outcome.Settled):  # a writer without the claim moved the head
        raise _settled(draft, result)
    assert isinstance(result, writes.CommitResult)  # a publish is never judged a draft
    after = Live(True, result.revision)
    row = transition(
        draft,
        "published",
        note=input.note,
        at=at,
        by=publisher,
        channel=channel,
        revision=result.revision,
    )
    await store.insert([row])
    return _answer("published", row, after, result.anchors.marks_cleared, outdates)


def _relinks(draft: DraftRow, settled: write_outcome.Settled) -> bool:
    """Whether the publish of `draft`, which its write path settled, applies its links
    alone: the revision it builds on holds its text, fields and class (`unchanged`)."""
    return (
        drafts.carries_links(draft)
        and settled.outcome == "unchanged"
        and settled.live.revision == draft.base_revision
    )


async def _publish_links(
    input: KnowledgeDraftDecideInput,
    draft: DraftRow,
    prior: DocumentRow,
    publish: DraftPublish,
    links: LinkPlan,
) -> KnowledgeDraftDecideOutput:
    """Under the claim, the publish of a draft whose write the live revision `prior`
    already holds (`_relinks`): its resolved `links` applied to that revision after the
    audit row, with no revision written; its `published` version records that revision
    (`drafts.wrote_revision`)."""
    from server.knowledge.app import writes

    live = live_of(prior)
    await _record(input, draft, publish.published_by, publish.channel)
    anchors = await writes.publish_links(prior, links, publish)
    row = transition(
        draft,
        "published",
        note=input.note,
        at=naive_utc_now_ms(),
        by=publish.published_by,
        channel=publish.channel,
        revision=live.revision,
    )
    await store.insert([row])
    return _answer("published", row, live, anchors.marks_cleared)


async def _relink_landed(
    draft: DraftRow, prior: DocumentRow, publish: DraftPublish
) -> Sequence[MarkRef]:
    """The marks cleared by applying the links of the landed publish of `draft` again,
    to its revision `prior`: effects that fail after a revision is stored fail a write
    that sent links (`document_effects`), and only the draft holds them. Links already
    applied change nothing; links that no longer resolve are dropped."""
    from server.knowledge.app import writes

    try:
        links = await _links(await _body(draft))
    except ValidationError:  # a target deleted since: a 422 would leave the draft undecidable
        return ()
    if links is None:  # sent none, or a new address's frontmatter ones, which the parse links
        return ()
    return (await writes.publish_links(prior, links, publish)).marks_cleared
