"""Legal holds: the reads every deleting path asks, the five `knowledge.legal_hold.*` ops,
and the admin-only hold fields of document and source reads.

A read of the holds goes past every cache (`sequential_reads()`): a hold placed a moment
ago on another replica counts. One that fails, or a row this build cannot parse, means
every document of the namespace is held (`HoldsUnreadable`). Every write of a namespace's
holds runs under its lease and builds the whole row from the row it read.
docs/architecture/legal-holds.md has the design."""

from __future__ import annotations

import asyncio
import hashlib
import json
import logging
import time
from collections import Counter
from collections.abc import AsyncIterator, Iterable, Mapping, Sequence
from contextlib import asynccontextmanager
from contextvars import ContextVar
from dataclasses import dataclass, replace
from datetime import datetime
from typing import Any

from server.auth import authz, machines, sharing
from server.auth import context as auth_context
from server.auth.fail_closed import note_answered_unverified
from server.auth.grant_claims import account_change
from server.core import ch, leases
from server.core.ch import sequential_reads
from server.core.cursors import decode_bound_key, encode_bound_key, not_issued
from server.core.datetimes import naive_utc_now_ms
from server.core.errors import (
    AuthInsufficientError,
    BadConfigError,
    GrantBusyError,
    HoldsUnreadableError,
    LegalHoldError,
    NotFoundError,
    OverloadedError,
    PreconditionFailedError,
    ValidationError,
)
from server.erasure.domain.scopes import HOLD_WAITS_MIGRATION
from server.knowledge.api.models_legal_holds import (
    HeldDocument,
    HoldTargetInput,
    HoldTargetOut,
    KnowledgeLegalHoldGetInput,
    KnowledgeLegalHoldGetOutput,
    KnowledgeLegalHoldListInput,
    KnowledgeLegalHoldListOutput,
    KnowledgeLegalHoldPlaceInput,
    KnowledgeLegalHoldPlaceOutput,
    KnowledgeLegalHoldReleaseInput,
    KnowledgeLegalHoldReleaseOutput,
    KnowledgeLegalHoldUpdateInput,
    KnowledgeLegalHoldUpdateOutput,
    Placement,
    StillHeld,
    TargetCoverage,
    WaitingErasure,
    WouldRun,
    WouldRunErasure,
)
from server.knowledge.api.models_legal_holds import Hold as HoldOut
from server.knowledge.app.removal_audit import address_sha256
from server.knowledge.domain.legal_holds import (
    LEASE_TTL_S,
    LEGAL_HOLDS_MIGRATION,
    MAX_ACTIVE_HOLDS,
    MAX_TARGETS,
    HeldSet,
    Hold,
    HoldsUnreadable,
    Target,
    held_set_of,
    hold_from_row,
    hold_label,
    lease_name,
    normalized_targets,
    parse_hold_label,
    placer_name,
    source_names_of,
    target_key,
    unreadable_message,
    would_run_sha256,
)
from server.knowledge.domain.sources import served, shown, source_tag, source_tags
from server.knowledge.store import legal_holds as store
from server.knowledge.store import sources as sources_store
from server.knowledge.store.documents import DocumentRow
from server.memory.app import decision_lineage
from server.memory.app.provenance import writer_actor
from server.observability import degradations
from server.operations.base import Role
from server.settings import settings

log = logging.getLogger(__name__)

PLACE_NOT_READY = (
    "Legal holds can be placed once every Loom server runs this release, which keeps held "
    "documents out of every deletion and erasure. Try again in a few minutes."
)
# The loom.documents rows one list page's coverage reads: twice the largest namespace the
# design budgets for.
LIST_COVERAGE_ROWS = 500_000  # not a setting: bounds one list page's coverage read
# Not a setting: the addresses a release preview's decision and still_held counts read;
# its deletion counts are exact.
MAX_PREVIEW_ADDRESSES = decision_lineage.REMOVAL_EFFECTS_MAX
_TITLE_CUT = 120  # not a setting: a refusal's title length
_TARGET_LIMIT = (
    "A legal hold takes up to 500 targets. Add a source instead of its documents, or "
    "place a second hold for the same matter."
)
_HOLD_LIMIT = (
    "This namespace has 200 active legal holds, the most it takes. Release one, or add "
    "targets to an existing hold."
)
_LEASE_BUSY = "another change to this namespace's legal holds is running; retry"
_DIRECTORY_BUSY = "the namespace's settings are being changed; retry"
_STALE = (
    "What this change lets run changed since the preview. Review the new counts and confirm again."
)
_CONFIRM = (
    "{what} lets deletions or erasures run. Preview with dry_run, then send confirm equal "
    "to the hold id and the dry run's preview_sha256."
)
# Whether this request's update changes the hold's matter: the transport builds the audit
# subject from the answer, which carries the new matter alone.
_reason_changed: ContextVar[bool] = ContextVar("loom_hold_reason_changed", default=False)


async def place_ready() -> bool:
    """Whether every replica of the fleet keeps held documents out of every deletion and
    erasure: each runs the migration of the erasure's hold waits."""
    return await machines.fleet_at(ch.get_client(), HOLD_WAITS_MIGRATION)


async def placement() -> Placement:
    """Whether a hold can be placed now: once every deleting path of the fleet, background
    and erasure ones included, honours holds. Never `not_in_release`, which only a server
    of an older release answers."""
    return "open" if await place_ready() else "rolling_out"


def _refuse_placement(state: Placement) -> None:
    if state == "rolling_out":
        raise OverloadedError(PLACE_NOT_READY, retry_after_s=30, reason="holds_not_ready")


# ============================================================
# Reads every deleting path asks
# ============================================================


async def _active_holds(org: str, namespace: str) -> list[Hold]:
    """The namespace's active holds, read fresh. HoldsUnreadable on a failed read, more
    active holds than this build takes, or a row it cannot parse."""
    try:
        with sequential_reads():
            rows = await store.active_rows(org, namespace)
    except Exception as e:  # an unread hold state means every document is held
        raise HoldsUnreadable(type(e).__name__) from e
    return _holds_of(rows)


def _holds_of(rows: Sequence[Mapping[str, Any]]) -> list[Hold]:
    """One namespace's active hold rows, parsed. HoldsUnreadable on more active holds
    than this build takes, or a row it cannot parse."""
    if len(rows) > MAX_ACTIVE_HOLDS:
        raise HoldsUnreadable("more active holds than this build takes")
    return [hold_from_row(r) for r in rows]


async def held_set(org: str, namespace: str) -> HeldSet:
    """What the namespace's active holds cover. HoldsUnreadable as `_active_holds`."""
    return held_set_of(await _active_holds(org, namespace))


async def _presence(org: str, namespace: str, uris: Sequence[str]) -> store.Presence:
    """The head names and titles of `uris`. HoldsUnreadable on a failed read."""
    try:
        with sequential_reads():
            return await store.source_tags_of(org, namespace, list(uris))
    except Exception as e:  # an unread head means the document is held
        raise HoldsUnreadable(type(e).__name__) from e


def _covered(
    held: HeldSet, uris: Sequence[str], presence: store.Presence
) -> dict[str, tuple[int, ...]]:
    out: dict[str, tuple[int, ...]] = {}
    for uri in uris:
        names = presence.get(uri, (frozenset(), ""))[0]
        if nos := held.covers(names, uri):
            out[uri] = nos
    return out


async def held_documents(
    org: str, namespace: str, uris: Sequence[str], *, held: HeldSet | None = None
) -> dict[str, tuple[int, ...]]:
    """The held ones of `uris`, with the numbers of the holds covering each: one held set
    (unless `held` is given), one head read when it names a source. HoldsUnreadable."""
    held = held if held is not None else await held_set(org, namespace)
    if held.empty() or not uris:
        return {}
    presence = await _presence(org, namespace, uris) if held.has_sources() else {}
    return _covered(held, uris, presence)


async def assert_not_held(
    org: str,
    namespace: str,
    uris: Sequence[str],
    *,
    verb: str,
    caller_is_admin: bool | None = None,
    named: int | None = None,
    prior_names: Mapping[str, frozenset[str]] | None = None,
) -> None:
    """Refuse a call that would delete, move (`verb` 'delete' or 'move') or strip the
    source tags of (`retag`) a held document of `uris`, or move a document over a held
    deleted one at its address in `namespace` without its source tags (`move_over`):
    LegalHoldError naming every held one, worded for a namespace admin (who reads the
    holds) or anyone else (who reads none) and for the `named` documents the call names
    (`uris` by default). HoldsUnreadableError, worded by `verb`, when the holds cannot be
    read. None for `caller_is_admin` asks the caller's role only when something is held.
    `prior_names` adds, per address, the source names of the row the caller read to its
    ClickHouse head's: under the Postgres authority a committed row may not be published
    there yet."""
    message = unreadable_message(verb)  # a verb no caller words fails before any read
    uris = list(dict.fromkeys(uris))
    if not uris:
        return
    try:
        holds = await _active_holds(org, namespace)
        held = held_set_of(holds)
        if held.empty():
            return
        presence = (
            _with_names(await _presence(org, namespace, uris), prior_names or {})
            if held.has_sources()
            else {}
        )
    except HoldsUnreadable as e:
        raise HoldsUnreadableError(message) from e
    hits = _covered(held, uris, presence)
    if not hits:
        return
    admin = (
        caller_is_admin
        if caller_is_admin is not None
        else bool(await authz.row_reach(org, namespace, Role.ADMIN))
    )
    named = len(uris) if named is None else named
    if admin and named == 1 and not presence:
        presence = await _titles(org, namespace, uris)
    raise _refusal(verb, namespace, named, uris, hits, holds, presence, admin=admin)


async def assert_tags_kept(
    org: str,
    namespace: str,
    writes: Mapping[str, tuple[DocumentRow | None, Sequence[str]]],
    *,
    verb: str = "retag",
    named: int | None = None,
    caller_is_admin: bool | None = None,
) -> None:
    """Refuse a write (address -> its prior row, live or deleted, and the tags it writes)
    that drops a `source:*` tag of a held document: a hold on a source covers the
    documents carrying its tag, so dropping the tag would let the document go
    (`assert_not_held` with `verb`: `retag`, or `move_over` for a move's copies over
    deleted documents). Adding a tag is never refused, and a write that keeps every
    source tag of its prior row reads nothing. `named`, the documents the call names, is
    those of `writes` by default."""
    dropping = {
        uri: source_names_of(prior.tags)
        for uri, (prior, tags) in writes.items()
        if prior is not None and source_tags(prior.tags) - source_tags(list(tags))
    }
    await assert_not_held(
        org,
        namespace,
        list(dropping),
        verb=verb,
        caller_is_admin=caller_is_admin,
        named=len(writes) if named is None else named,
        prior_names=dropping,
    )


def _with_names(presence: store.Presence, names: Mapping[str, frozenset[str]]) -> store.Presence:
    """`presence` with each address's `names` added to its head's."""
    out = dict(presence)
    for uri, more in names.items():
        head, title = out.get(uri, (frozenset(), ""))
        out[uri] = (head | more, title)
    return out


async def _titles(org: str, namespace: str, uris: Sequence[str]) -> store.Presence:
    """The heads of `uris` for a refusal's wording; {} on a failed read, which words the
    refusal by address."""
    try:
        return await _presence(org, namespace, uris)
    except HoldsUnreadable:
        return {}


def _title(presence: store.Presence, uri: str) -> str:
    return _cut(presence.get(uri, (frozenset(), ""))[1] or uri)


def _cut(title: str) -> str:
    return title if len(title) <= _TITLE_CUT else title[: _TITLE_CUT - 1] + "…"


def _refusal(
    verb: str,
    namespace: str,
    named: int,
    uris: Sequence[str],
    hits: Mapping[str, tuple[int, ...]],
    holds: Sequence[Hold],
    presence: store.Presence,
    *,
    admin: bool,
) -> LegalHoldError:
    held = [u for u in uris if u in hits]
    labels = [hold_label(n) for n in sorted({n for u in held for n in hits[u]})]
    # The namespace of the held documents and their holds: a hold id names a hold only
    # with it, and a move over a held deleted document is refused for its destination.
    detail: dict[str, Any] = {
        "namespace": namespace,
        "source_uri": held[0],
        "held": held,
        "held_count": len(held),
    }
    if admin:
        detail["hold_ids"] = labels
    first = next(h for h in holds if h.hold_no == hits[held[0]][0])
    said = _Said(namespace, named, len(held), labels, first, _title(presence, held[0]))
    words = _over_message(said, admin) if verb == "move_over" else _message(verb, said, admin)
    return LegalHoldError(words, **detail)


@dataclass(frozen=True, slots=True)
class _Said:
    """What a refusal names: the namespace of the held documents, how many documents the
    call names and how many of them are held, the labels of the holds covering them, and
    the first held one's first hold and title."""

    namespace: str
    named: int
    held: int
    labels: list[str]
    hold: Hold
    title: str

    def on_hold(self) -> str:
        h = self.hold
        return (
            f"is on legal hold {h.label} ({h.reason}), placed by {placer_name(h.placed_by)} "
            f"on {h.placed_at:%Y-%m-%d}"
        )


def _message(verb: str, said: _Said, admin: bool) -> str:
    """The refusal of a delete, a move or a retag of held documents."""
    done = {"delete": "deleted", "move": "moved", "retag": "written"}[verb]
    n, m = said.held, said.named
    if m > 1 and admin:
        keep = " Keep their source tags in the write." if verb == "retag" else ""
        are = "is" if n == 1 else "are"
        return (
            f"{n} of these {m} documents {are} on legal hold ({', '.join(said.labels)}), so "
            f"nothing was {done}.{keep}"
        )
    if m > 1:
        if verb == "retag":
            return (
                f"A namespace admin has preserved {n} of these {m} documents, so their "
                "source:* tags can't be changed now. Keep them in the write."
            )
        return f"A namespace admin has preserved {n} of these {m} documents, so nothing was {done}."
    if not admin:
        if verb == "retag":
            return (
                "A namespace admin has preserved this document, so its source:* tags can't be "
                "changed now. Keep them in the write."
            )
        return "A namespace admin has preserved this document, so it can't be deleted or moved now."
    if verb == "retag":
        return (
            f"'{said.title}' {said.on_hold()}, so its source tags can't be removed while the "
            "hold covers it. Keep them in the write."
        )
    return f"'{said.title}' {said.on_hold()}, so it can't be {done} while the hold covers it."


def _over_message(said: _Said, admin: bool) -> str:
    """The refusal of a move whose copies would drop the source tags of held deleted
    documents at their addresses in `said.namespace`, where the move writes. One document
    is worded alone, as its check under the claims words it: `refused_in_move` adds what
    the call moved."""
    n, m, ns = said.held, said.named, said.namespace
    if m > 1:
        what = "a deleted document" if n == 1 else "deleted documents"
        where = "its address" if n == 1 else "their addresses"
        by = f"on legal hold ({', '.join(said.labels)})" if admin else "a namespace admin preserved"
        return (
            f"{n} of these {m} documents would drop the source tags of {what} {by} at "
            f"{where} in {ns}, so nothing was moved."
        )
    if not admin:
        return (
            f"A namespace admin has preserved a deleted document at this address in {ns}, so "
            "a document moved over it must keep its source tags now."
        )
    return (
        f"The deleted document '{said.title}' at this address in {ns} {said.on_hold()}, so a "
        "document moved over it must keep its source tags while the hold covers it."
    )


def refused_in_move(
    e: LegalHoldError | HoldsUnreadableError, doc: DocumentRow, *, named: int, moved: list[str]
) -> LegalHoldError | HoldsUnreadableError:
    """A move's refusal met under the claims of one of its `named` documents (`doc`), by a
    hold placed, or the holds unread, since the call's check: it refused `doc` alone, and
    the call's other documents moved on and stay moved. Worded so, with the call's
    documents that moved in `moved`."""
    if isinstance(e, HoldsUnreadableError):
        words = (
            unreadable_message("move")
            if named == 1
            else f"Loom couldn't check legal holds, so {_not_moved(doc, named, moved)} "
            "Try again in a minute."
        )
        return HoldsUnreadableError(words, source_uri=doc.source_uri, moved=moved)
    words = e.message if named == 1 else f"{_not_moved(doc, named, moved)} {e.message}"
    return LegalHoldError(words, **{**e.extra, "moved": moved})


def _not_moved(doc: DocumentRow, named: int, moved: list[str]) -> str:
    return (
        f"'{_cut(doc.title or doc.source_uri)}' was not moved; the call moved {len(moved)} "
        f"of its {named} documents."
    )


async def active_hold_count(org: str, namespace: str) -> int:
    """The namespace's active holds. HoldsUnreadable on a failed read."""
    try:
        with sequential_reads():
            return await store.active_count(org, namespace)
    except Exception as e:  # an unread hold state means a hold may be active
        raise HoldsUnreadable(type(e).__name__) from e


async def namespaces_with_active_holds(
    org: str, namespaces: Sequence[str] | None = None
) -> set[str]:
    """The namespaces of `org` (of `namespaces`) with an active hold. HoldsUnreadable."""
    try:
        with sequential_reads():
            return await store.active_namespaces(org, namespaces)
    except Exception as e:  # an unread hold state means every namespace is held
        raise HoldsUnreadable(type(e).__name__) from e


# ============================================================
# Coverage: a fixed number of statements per answer
# ============================================================


@dataclass(frozen=True, slots=True)
class Coverage:
    per_target: dict[str, int]  # Target.key() -> addresses covered
    documents: int  # distinct addresses
    source_state: dict[str, str]  # source name -> live | retired
    document_titles: dict[str, str]  # document target -> its head's title; absent: no row


def _coverage_of(
    hold: Hold,
    combos: Mapping[frozenset[str], int],
    presence: Mapping[str, tuple[frozenset[str], str]],
    live: set[str],
) -> Coverage:
    """A hold's coverage from the head-tag combinations and the document presence of its
    namespace: grouping heads by the combination of held tags they carry keeps
    `documents` distinct although per-target counts overlap."""
    names = {t.value for t in hold.targets if t.kind == "source"}
    docs = [t.value for t in hold.targets if t.kind == "document"]
    per_target = {
        t.key(): (
            sum(n for combo, n in combos.items() if t.value in combo)
            if t.kind == "source"
            else int(t.value in presence)
        )
        for t in hold.targets
    }
    by_source = sum(n for combo, n in combos.items() if combo & names)
    by_address = sum(1 for u in docs if u in presence and not presence[u][0] & names)
    return Coverage(
        per_target=per_target,
        documents=by_source + by_address,
        source_state={n: "live" if n in live else "retired" for n in names},
        document_titles={u: presence[u][1] for u in docs if u in presence},
    )


async def coverage(org: str, namespace: str, holds: Sequence[Hold]) -> dict[int, Coverage]:
    """What holds of one namespace, stored or not, cover: one combination read over their
    source targets, one presence read over their document targets, one source list."""
    names = sorted({t.value for h in holds for t in h.targets if t.kind == "source"})
    docs = list(dict.fromkeys(t.value for h in holds for t in h.targets if t.kind == "document"))
    combos = await store.source_combos(org, namespace, names)
    presence = await store.source_tags_of(org, namespace, docs)
    live = {s.name for s in await sources_store.list_sources(org, namespace) if served(s)}
    return {h.hold_no: _coverage_of(h, combos, presence, live) for h in holds}


async def page_coverage(org: str, holds: Sequence[Hold]) -> dict[tuple[str, int], Coverage]:
    """What stored holds of any namespaces cover, their targets read inside: one
    combination read, one presence read and one source list for the whole page."""
    if not holds:
        return {}
    pairs = [(h.namespace, h.hold_no) for h in holds]
    combos = await store.page_source_combos(org, pairs)
    presence = await store.page_document_presence(org, pairs)
    namespaces = sorted({h.namespace for h in holds})
    live = {
        (s.namespace, s.name)
        for s in await sources_store.active_sources_in(org, namespaces)
        if served(s)
    }
    out: dict[tuple[str, int], Coverage] = {}
    for h in holds:
        mine = {u: p for (ns, u), p in presence.items() if ns == h.namespace}
        names = {n for ns, n in live if ns == h.namespace}
        out[(h.namespace, h.hold_no)] = _coverage_of(h, combos.get(h.namespace, {}), mine, names)
    return out


def _hold_out(
    hold: Hold,
    cov: Coverage,
    deferred: Mapping[tuple[str, int], dict[str, int]] | None = None,
    waiting: Mapping[tuple[str, int], list[WaitingErasure]] | None = None,
) -> HoldOut:
    return HoldOut(
        hold_id=hold.label if hold.hold_no else "",
        namespace=hold.namespace,
        state="released" if hold.state == "released" else "active",
        reason=hold.reason,
        targets=[
            HoldTargetOut(
                kind="source",
                value=t.value,
                source_state="live" if cov.source_state.get(t.value) == "live" else "retired",
                title="",
            )
            if t.kind == "source"
            else HoldTargetOut(
                kind="document", value=t.value, title=cov.document_titles.get(t.value)
            )
            for t in hold.targets
        ],
        placed_by=hold.placed_by,
        placed_at=hold.placed_at if hold.hold_no else None,
        updated_by=hold.updated_by,
        updated_at=hold.updated_at if hold.hold_no else None,
        released_by=hold.released_by,
        released_at=hold.released_at,
        coverage=[TargetCoverage(target=k, documents=v) for k, v in cov.per_target.items()],
        documents=cov.documents,
        deferred_deletions=None
        if deferred is None
        else deferred.get((hold.namespace, hold.hold_no)),
        waiting_erasures=None if waiting is None else waiting.get((hold.namespace, hold.hold_no)),
    )


async def deferred_by_hold(
    org: str, holds: Sequence[Hold]
) -> dict[tuple[str, int], dict[str, int]] | None:
    """Per (namespace, hold number), the documents whose deletion waits on each hold, by
    cause: the records of its source targets, and those of its document targets that
    none of its source targets names. Two statements for a page of holds. A record held
    only through another source tag of its document is enforced but counted on no hold.
    A released hold answers {}; None, noted in `degraded`, when the count is unread."""
    active = [h for h in holds if h.state == "active" and h.hold_no]
    out: dict[tuple[str, int], dict[str, int]] = {
        (h.namespace, h.hold_no): {} for h in holds if h.hold_no
    }
    if not active:
        return out
    namespaces = sorted({h.namespace for h in active})
    try:
        counts = await store.deferred_counts(org, namespaces)
        on_docs = (
            await store.deferred_on_document_targets(org, namespaces)
            if any(t.kind == "document" for h in active for t in h.targets)
            else []
        )
    except Exception as e:  # noqa: BLE001 — a read never fails on holds
        log.warning("deferred deletions unread: %s", type(e).__name__)
        degradations.partial("knowledge", "hold_counts_unread", e)
        return None
    for h in active:
        names = {t.value for t in h.targets if t.kind == "source"}
        docs = {t.value for t in h.targets if t.kind == "document"}
        by_cause: Counter[str] = Counter()
        for (ns, name, cause), n in counts.items():
            if ns == h.namespace and name in names:
                by_cause[cause] += n
        for ns, uri, name, cause in on_docs:
            if ns == h.namespace and uri in docs and name not in names:
                by_cause[cause] += 1
        out[(h.namespace, h.hold_no)] = dict(sorted(by_cause.items()))
    return out


async def waiting_by_hold(
    org: str, holds: Sequence[Hold]
) -> dict[tuple[str, int], list[WaitingErasure]] | None:
    """Per (namespace, hold number), the erasures waiting on documents each hold keeps:
    the rows naming one of its source targets, and those on one of its document targets
    that name none of them. One statement for a page of holds. A released hold answers
    []; None, noted in `degraded`, when the count is unread."""
    active = [h for h in holds if h.state == "active" and h.hold_no]
    out: dict[tuple[str, int], list[WaitingErasure]] = {
        (h.namespace, h.hold_no): [] for h in holds if h.hold_no
    }
    if not active:
        return out
    try:
        rows = await store.waiting_erasure_counts(org, sorted({h.namespace for h in active}))
    except Exception as e:  # noqa: BLE001 — a read never fails on holds
        log.warning("waiting erasures unread: %s", type(e).__name__)
        degradations.partial("knowledge", "hold_counts_unread", e)
        return None
    for h in active:
        names = {t.value for t in h.targets if t.kind == "source"}
        docs = {t.value for t in h.targets if t.kind == "document"}
        per: dict[str, list[Any]] = {}
        for ns, eid, ref, name, uri, n, turns in rows:
            if ns != h.namespace:
                continue
            if name in names or (uri and uri in docs and name not in names):
                entry = per.setdefault(eid, [ref, 0, 0])
                entry[0] = entry[0] or ref
                entry[1] += n
                entry[2] += turns
        out[(h.namespace, h.hold_no)] = [
            WaitingErasure(erasure_id=eid, reference=ref, documents=n, turns=t)
            for eid, (ref, n, t) in sorted(per.items())
        ]
    return out


async def assert_namespace_not_held(org: str, namespace: str, *, removal: str) -> None:
    """Refuse the removal of a namespace (`removal` names the op) while a legal hold is
    active on it: LegalHoldError naming the holds (every caller administers the
    namespace). HoldsUnreadableError when they cannot be read. One read; the caller holds
    the namespace's `account_change` lock, which a placement writes under."""
    try:
        holds = await _active_holds(org, namespace)
    except HoldsUnreadable as e:
        raise HoldsUnreadableError(unreadable_message("remove")) from e
    if not holds:
        return
    labels = [h.label for h in sorted(holds, key=lambda h: h.hold_no)]
    what = "deleted" if removal in ("delete", "namespace.delete") else "removed"
    raise LegalHoldError(
        f"This namespace has active legal holds ({', '.join(labels)}), so it can't be {what} "
        "while they are active.",
        hold_ids=labels,
        namespace=namespace,
        removal=removal,
    )


# ============================================================
# Table TTLs (a TTL cannot honour a hold) and the shared lock
# ============================================================


def table_ttl_reason(namespace_retention_days: int) -> tuple[str, str]:
    """`(ttl, message)` when a table TTL can delete the namespace's documents or their
    chunks, `("", "")` when none can: `ttl` is `deployment` or `namespace`."""
    from server.storage.retention_overrides import namespace_retention_applies

    if settings.retention_documents_days or settings.retention_chunks_days:
        return (
            "deployment",
            "this deployment deletes documents or their chunks by age "
            "(LOOM_RETENTION_DOCUMENTS_DAYS or LOOM_RETENTION_CHUNKS_DAYS), which cannot "
            "honour a legal hold; the operator unsets them first",
        )
    if namespace_retention_days and (
        namespace_retention_applies("loom.documents") or namespace_retention_applies("loom.chunks")
    ):
        return (
            "namespace",
            f"the namespace's retention_days ({namespace_retention_days}) deletes its "
            "documents by age, which cannot honour a legal hold; set it to 0 first, or use "
            "a source's retention",
        )
    return "", ""


async def _refuse_table_ttl(org: str, namespace: str) -> None:
    days = await store.namespace_retention_days(org, namespace)
    ttl, message = table_ttl_reason(days)
    if ttl:
        extra = {"retention_days": days} if ttl == "namespace" else {}
        raise BadConfigError(message, reason="table_ttl", ttl=ttl, **extra)


@asynccontextmanager
async def _holds_lease(org: str, namespace: str) -> AsyncIterator[None]:
    """The lease of every write of the namespace's holds."""
    try:
        async with leases.cluster_lease(lease_name(org, namespace), ttl_s=LEASE_TTL_S):
            yield
    except leases.LeaseBusy as e:
        raise OverloadedError(_LEASE_BUSY, retry_after_s=2) from e


@asynccontextmanager
async def _directory_row(org: str, namespace: str) -> AsyncIterator[None]:
    """The namespace's directory row, which `namespace.register` holds while it changes
    the namespace's retention: lock order is always the holds lease, then this."""
    try:
        async with account_change(org, namespace):
            yield
    except GrantBusyError:
        raise OverloadedError(_DIRECTORY_BUSY, retry_after_s=2) from None


# ============================================================
# Handlers
# ============================================================


def _version(hold: Hold | None) -> int:
    return max(time.time_ns(), (hold.version if hold is not None else 0) + 1)


def hold_row(hold: Hold) -> dict[str, Any]:
    """Every column of `hold`'s row: the namespace's record, not a user's."""
    return {
        "org": hold.org,
        "namespace": hold.namespace,
        "hold_no": hold.hold_no,
        "agent": "-",
        "user_id": "-",
        "session_id": "-",
        "state": hold.state,
        "reason": hold.reason,
        "targets": [(t.kind, t.value, t.source_id) for t in hold.targets],
        "placed_by": hold.placed_by,
        "placed_at": hold.placed_at,
        "updated_by": hold.updated_by,
        "updated_at": hold.updated_at,
        "released_by": hold.released_by,
        "released_at": hold.released_at,
        "erased_at": hold.erased_at,
        "version": hold.version,
    }


def _targets(raw: Sequence[HoldTargetInput]) -> tuple[Target, ...]:
    return normalized_targets([(t.kind, t.value) for t in raw])


async def _validated(org: str, namespace: str, targets: Sequence[Target]) -> tuple[Target, ...]:
    """`targets` with each source's id, once every source is one this build serves and
    every document has a row of the namespace."""
    sources = {s.name: s for s in await sources_store.list_sources(org, namespace)}
    out: list[Target] = []
    for t in targets:
        if t.kind != "source":
            out.append(t)
            continue
        src = sources.get(t.value)
        if src is None:
            raise BadConfigError(f"no source {t.value!r} in {namespace!r}", reason="unknown_source")
        if not served(src):
            raise BadConfigError(
                "retention, rules and legal holds apply to a source whose copies live in the "
                "namespace",
                reason="source_not_held",
            )
        out.append(replace(t, source_id=src.source_id))
    docs = [t.value for t in out if t.kind == "document"]
    if docs:
        present = await store.source_tags_of(org, namespace, docs)
        if missing := [u for u in docs if u not in present]:
            raise BadConfigError(
                f"no document {shown(missing[0])} in {namespace!r}",
                reason="unknown_document",
                missing=missing[:20],
            )
    return tuple(out)


def _unreadable(e: Exception) -> HoldsUnreadableError:
    log.warning("legal holds unread: %s", type(e).__name__)
    return HoldsUnreadableError(unreadable_message("holds"))


async def _active_or_503(org: str, namespace: str) -> list[Hold]:
    try:
        return await _active_holds(org, namespace)
    except HoldsUnreadable as e:
        raise _unreadable(e) from e


async def _stored_hold(org: str, namespace: str, hold_no: int) -> Hold:
    """The hold, any state; NotFoundError when the namespace has none of that number,
    HoldsUnreadableError when its row cannot be read."""
    try:
        with sequential_reads():
            got = await store.row(org, namespace, hold_no)
        hold = None if got is None else hold_from_row(got)
    except Exception as e:  # an unread hold is refused, never read as none
        raise _unreadable(e) from e
    if hold is None:
        raise NotFoundError(f"no legal hold {hold_label(hold_no)} in {namespace}")
    return hold


def _draft(
    org: str, namespace: str, hold_no: int, reason: str, targets: tuple[Target, ...]
) -> Hold:
    now, actor = naive_utc_now_ms(), writer_actor()
    return Hold(
        org=org,
        namespace=namespace,
        hold_no=hold_no,
        state="active",
        reason=reason,
        targets=targets,
        placed_by=actor,
        placed_at=now,
        updated_by=actor,
        updated_at=now,
        released_by="",
        released_at=None,
        erased_at=None,
        version=_version(None),
    )


async def handle_knowledge_legal_hold_place(
    input: KnowledgeLegalHoldPlaceInput,
) -> KnowledgeLegalHoldPlaceOutput:
    """Place a hold over sources and documents; a dry run answers what it would cover and
    takes no lease, checks no gate and writes nothing."""
    org, ns = input.org, input.namespace
    if not input.dry_run:
        _refuse_placement(await placement())
    targets = _targets(input.targets)
    if len(targets) > MAX_TARGETS:
        raise BadConfigError(_TARGET_LIMIT, reason="target_limit")
    await _refuse_table_ttl(org, ns)
    targets = await _validated(org, ns, targets)
    if input.dry_run:
        if len(await _active_or_503(org, ns)) >= MAX_ACTIVE_HOLDS:
            raise BadConfigError(_HOLD_LIMIT, reason="hold_limit")
        draft = _draft(org, ns, 0, input.reason, targets)
        return KnowledgeLegalHoldPlaceOutput(hold=await _answered(draft), placed=False)
    async with _holds_lease(org, ns):
        if len(await _active_or_503(org, ns)) >= MAX_ACTIVE_HOLDS:
            raise BadConfigError(_HOLD_LIMIT, reason="hold_limit")
        hold = _draft(org, ns, await store.last_number(org, ns) + 1, input.reason, targets)
        async with _directory_row(org, ns):
            await _refuse_table_ttl(org, ns)  # a namespace retention set since the first check
            await store.write(hold_row(hold))
    return KnowledgeLegalHoldPlaceOutput(hold=await _answered(hold), placed=True)


async def _answered(hold: Hold) -> HoldOut:
    """`hold` as this call built it (a draft, or the version it just wrote) on the wire
    with what it covers: its targets are passed to the reads, since a replica may not
    have the version yet."""
    cov = (await coverage(hold.org, hold.namespace, [hold]))[hold.hold_no]
    return _hold_out(
        hold,
        cov,
        await deferred_by_hold(hold.org, [hold]),
        await waiting_by_hold(hold.org, [hold]),
    )


async def _answered_stored(hold: Hold) -> HoldOut:
    """`hold` as read from the table on the wire with what it covers, read as a list
    page reads it: its targets read inside the statements."""
    cov = (await page_coverage(hold.org, [hold]))[(hold.namespace, hold.hold_no)]
    return _hold_out(
        hold,
        cov,
        await deferred_by_hold(hold.org, [hold]),
        await waiting_by_hold(hold.org, [hold]),
    )


@dataclass(frozen=True, slots=True)
class _Change:
    """A hold as an update leaves it, and the targets it lets go."""

    targets: tuple[Target, ...]
    reason: str
    removed: tuple[Target, ...]


async def _change(
    org: str,
    hold: Hold,
    add: tuple[Target, ...],
    remove: tuple[Target, ...],
    reason: str | None,
) -> _Change:
    if hold.state != "active":
        raise BadConfigError(f"{hold.label} was released; place a new hold", reason="hold_released")
    keys = {t.key() for t in hold.targets}
    if unknown := [t for t in remove if t.key() not in keys]:
        raise BadConfigError(
            f"{unknown[0].key()} is not a target of {hold.label}", reason="unknown_target"
        )
    gone = {t.key() for t in remove}
    kept = [t for t in hold.targets if t.key() not in gone]
    fresh = [t for t in add if t.key() not in {k.key() for k in kept}]
    if not kept and not fresh:
        raise BadConfigError(
            f"removing every target leaves {hold.label} empty. Release the hold instead",
            reason="empty_hold",
        )
    if len(kept) + len(fresh) > MAX_TARGETS:
        raise BadConfigError(_TARGET_LIMIT, reason="target_limit")
    fresh = list(await _validated(org, hold.namespace, fresh)) if fresh else []
    removed = tuple(t for t in hold.targets if t.key() in gone)
    return _Change(tuple(kept + fresh), hold.reason if reason is None else reason.strip(), removed)


async def would_run(
    org: str, namespace: str, hold: Hold, removed: Sequence[Target]
) -> tuple[WouldRun, str]:
    """What removing `removed` from `hold` lets run, and the hash a confirm sends ('' when
    nothing runs). The documents it stops preserving, and per other active hold how many
    of those it still preserves, are answered whether or not anything waits.

    What runs is the deferred records the removed targets cover and nothing left covers,
    in the (source, cause) groups the release leg has an evaluator for: counted exactly,
    with each group's XOR of record hashes, whatever their number. The decision counts
    and `still_held` read the first MAX_PREVIEW_ADDRESSES addresses (`truncated` past
    them). About ten statements however many records wait."""
    keys = [target_key(t) for t in removed]
    if not keys:
        return WouldRun(), ""
    let, kept = await store.let_go(org, namespace, hold.hold_no, keys)
    groups = await _runnable(
        org, namespace, await store.would_run_counts(org, namespace, hold.hold_no, keys)
    )
    counts: Counter[str] = Counter()
    for _, cause, _, n, _ in groups:
        counts[cause] += n
    addresses = await store.would_run_addresses(
        org,
        namespace,
        hold.hold_no,
        keys,
        sorted({(name, cause) for name, cause, _, _, _ in groups}),
        limit=MAX_PREVIEW_ADDRESSES + 1,
    )
    truncated = len(addresses) > MAX_PREVIEW_ADDRESSES
    addresses = addresses[:MAX_PREVIEW_ADDRESSES]
    effects = (
        await decision_lineage.removal_effects(org, namespace, [u for u, _ in addresses])
        if addresses
        else {}
    )
    erasures = await store.would_run_erasures(org, namespace, hold.hold_no, keys)
    still = await store.still_held_addresses(
        org, namespace, hold.hold_no, keys, limit=MAX_PREVIEW_ADDRESSES + 1
    )
    waits = await store.still_held_wait_addresses(
        org, namespace, hold.hold_no, keys, limit=MAX_PREVIEW_ADDRESSES + 1
    )
    still = sorted({*still, *waits})
    truncated = truncated or len(still) > MAX_PREVIEW_ADDRESSES
    still_held = await _still_held(org, namespace, hold, set(keys), still[:MAX_PREVIEW_ADDRESSES])
    wr = WouldRun(
        deferred_deletions=dict(sorted(counts.items())),
        decisions_deleted=sum(effects[u][0] for u, privacy in addresses if privacy),
        decisions_retired=sum(effects[u][0] for u, privacy in addresses if not privacy),
        decisions_kept=sum(effects[u][1] for u, _ in addresses),
        erasures=[
            WouldRunErasure(erasure_id=eid, reference=ref, documents=n)
            for eid, ref, n, _ in erasures
        ],
        still_held=still_held,
        truncated=truncated,
        documents_let_go=let,
        let_go_kept=[
            StillHeld(hold_id=hold_label(n), documents=c) for n, c in sorted(kept.items())
        ],
    )
    if wr.empty():
        return wr, ""
    return wr, would_run_sha256(
        hold.label,
        keys,
        groups=groups,
        counts=wr.deferred_deletions,
        erasures=[(eid, n, x) for eid, _, n, x in erasures],
        still_held=[(s.hold_id, s.documents) for s in wr.still_held],
        truncated=wr.truncated,
    )


async def _runnable(
    org: str, namespace: str, groups: Sequence[tuple[str, str, str, int, int]]
) -> list[tuple[str, str, str, int, int]]:
    """The groups whose cause the release leg can judge for their source: one with no
    evaluator on this build stays deferred, so the change does not let it run. One
    source read per name."""
    # Imported here: the leg deletes through the write path, which imports the document
    # reads, which import this module.
    from server.knowledge.app import hold_release

    sources: dict[str, Any] = {}
    out = []
    for g in groups:
        name, cause = g[0], g[1]
        if name not in sources:
            sources[name] = (
                await sources_store.latest_source(org, namespace, name) if name else None
            )
        if hold_release.evaluator_for(sources[name], cause) is not None:
            out.append(g)
    return out


async def _still_held(
    org: str, namespace: str, hold: Hold, gone: set[str], uris: Sequence[str]
) -> list[StillHeld]:
    """Per hold, the documents of `uris` it keeps once the targets `gone` leave `hold`:
    another active hold, or a target left on this one."""
    if not uris:
        return []
    holds = [h for h in await _active_or_503(org, namespace) if h.hold_no != hold.hold_no]
    left = tuple(t for t in hold.targets if target_key(t) not in gone)
    if left:
        holds.append(replace(hold, targets=left))
    try:
        covering = await held_documents(org, namespace, uris, held=held_set_of(holds))
    except HoldsUnreadable as e:
        raise _unreadable(e) from e
    per_hold = Counter(n for nos in covering.values() for n in nos)
    return [StillHeld(hold_id=hold_label(n), documents=c) for n, c in sorted(per_hold.items())]


def _stale(wr: WouldRun) -> PreconditionFailedError:
    return PreconditionFailedError(_STALE, reason="preview_stale", would_run=wr.model_dump())


def _require_confirm(
    hold: Hold, wr: WouldRun, digest: str, *, confirm: str, sent: str, what: str
) -> None:
    """A change that lets something run needs the hold id and the hash of the dry run the
    caller read; an empty one needs neither and ignores both."""
    if wr.empty():
        return
    if confirm.strip().upper() != hold.label or not sent:
        raise ValidationError(
            _CONFIRM.format(what=what), code="CONFIRM_REQUIRED", would_run=wr.model_dump()
        )
    if sent.lower() != digest:
        raise _stale(wr)


async def _fleet_enforces_holds() -> None:
    if not await machines.fleet_at(ch.get_client(), LEGAL_HOLDS_MIGRATION):
        raise OverloadedError(
            "not every replica enforces legal holds yet; retry once the rollout is done",
            retry_after_s=30,
        )


async def handle_knowledge_legal_hold_update(
    input: KnowledgeLegalHoldUpdateInput,
) -> KnowledgeLegalHoldUpdateOutput:
    """Add or remove targets, or change the matter. A removal that lets something run is
    confirmed with the hold id and its dry run's hash, checked again under the lease."""
    org, ns, no = input.org, input.namespace, parse_hold_label(input.hold_id)
    if not (input.add_targets or input.remove_targets or input.reason is not None):
        raise ValidationError("send add_targets, remove_targets or reason")
    if input.add_targets and not input.dry_run:
        _refuse_placement(await placement())
    add, remove = _targets(input.add_targets), _targets(input.remove_targets)
    hold = await _stored_hold(org, ns, no)
    change = await _change(org, hold, add, remove, input.reason)
    _reason_changed.set(change.reason != hold.reason)
    wr, digest = await would_run(org, ns, hold, change.removed)
    if input.dry_run:
        draft = replace(hold, targets=change.targets, reason=change.reason)
        return KnowledgeLegalHoldUpdateOutput(
            hold=await _answered(draft),
            would_run=wr.model_copy(update={"preview_sha256": digest}),
            changed=False,
        )
    confirm = {
        "confirm": input.confirm,
        "sent": input.preview_sha256,
        "what": "Removing these targets",
    }
    _require_confirm(hold, wr, digest, **confirm)
    if not add:
        await _fleet_enforces_holds()
    async with _holds_lease(org, ns):
        hold = await _stored_hold(org, ns, no)
        change = await _change(org, hold, add, remove, input.reason)
        _reason_changed.set(change.reason != hold.reason)
        wr, digest = await would_run(org, ns, hold, change.removed)
        _require_confirm(hold, wr, digest, **confirm)  # this check binds
        changed = (change.targets, change.reason) != (hold.targets, hold.reason)
        if changed:
            hold = replace(
                hold,
                targets=change.targets,
                reason=change.reason,
                updated_by=writer_actor(),
                updated_at=naive_utc_now_ms(),
                version=_version(hold),
            )
            await store.write(hold_row(hold))
    return KnowledgeLegalHoldUpdateOutput(hold=await _answered(hold), would_run=wr, changed=changed)


def _released(hold: Hold) -> Hold:
    """The released version of `hold`; one its namespace's erasure outlived is written
    scrubbed: its number and times only."""
    now, actor = naive_utc_now_ms(), writer_actor()
    done = replace(
        hold,
        state="released",
        released_by=actor,
        released_at=now,
        updated_by=actor,
        updated_at=now,
        version=_version(hold),
    )
    if hold.erased_at is None:
        return done
    return replace(done, reason="", targets=(), placed_by="", updated_by="", released_by="")


async def handle_knowledge_legal_hold_release(
    input: KnowledgeLegalHoldReleaseInput,
) -> KnowledgeLegalHoldReleaseOutput:
    """Release a hold: as an update removing every target, with nothing to keep. A hold
    already released answers `released: false` and writes nothing."""
    org, ns, no = input.org, input.namespace, parse_hold_label(input.hold_id)
    hold = await _stored_hold(org, ns, no)
    if hold.state != "active":
        return await _not_released(hold)
    wr, digest = await would_run(org, ns, hold, hold.targets)
    if input.dry_run:
        return KnowledgeLegalHoldReleaseOutput(
            released=False,
            would_run=wr.model_copy(update={"preview_sha256": digest}),
            hold=await _answered_stored(hold),
        )
    confirm = {
        "confirm": input.confirm,
        "sent": input.preview_sha256,
        "what": "Releasing this hold",
    }
    _require_confirm(hold, wr, digest, **confirm)
    await _fleet_enforces_holds()
    async with _holds_lease(org, ns):
        hold = await _stored_hold(org, ns, no)
        if hold.state != "active":
            return await _not_released(hold)
        wr, digest = await would_run(org, ns, hold, hold.targets)
        _require_confirm(hold, wr, digest, **confirm)  # this check binds
        done = _released(hold)
        await store.write(hold_row(done))
    return KnowledgeLegalHoldReleaseOutput(released=True, would_run=wr, hold=await _answered(done))


async def _not_released(hold: Hold) -> KnowledgeLegalHoldReleaseOutput:
    return KnowledgeLegalHoldReleaseOutput(
        released=False, would_run=WouldRun(), hold=await _answered_stored(hold)
    )


async def mark_erased(org: str, namespaces: Sequence[str], *, placed_before: datetime) -> int:
    """Mark each active hold placed in or before the second `placed_before` (the second an
    erasure of its namespace was recorded in) erased: it keeps enforcing, and its release
    writes it scrubbed. A resumed step finds them marked and writes nothing."""
    marked = 0
    for ns in namespaces:
        async with _holds_lease(org, ns):
            for got in await store.marked_candidates(org, ns, placed_before):
                hold = hold_from_row(got)
                await store.write(
                    hold_row(replace(hold, erased_at=naive_utc_now_ms(), version=_version(hold)))
                )
                marked += 1
    return marked


# ============================================================
# list and get
# ============================================================


def _list_scope(org: str, scope_key: str, include_released: bool) -> tuple[str, ...]:
    return ("knowledge.legal_hold.list", org, scope_key, "1" if include_released else "0")


def _names_key(names: Iterable[str]) -> str:
    return hashlib.blake2b("\x1f".join(sorted(set(names))).encode(), digest_size=16).hexdigest()


def _after(cursor: str | None, scope: tuple[str, ...]) -> tuple[str, int] | None:
    if cursor is None:
        return None
    namespace, sep, no = decode_bound_key(cursor, scope).partition("\x00")
    if not sep or not no.isdigit() or int(no) > 4294967295:
        raise not_issued()
    return namespace, int(no)


@dataclass(frozen=True, slots=True)
class _ListScope:
    namespaces: list[str] | None  # None: every namespace the org-wide view reads
    visible: tuple[str, Mapping[str, Any]] | None
    key: str
    partial: bool


async def _org_wide_scope(org: str) -> _ListScope:
    """Every namespace of `org` the caller's org-wide view may read: less the restricted
    namespaces it holds no grant for and the collections it may not read."""
    auth = auth_context.current_auth()
    if auth is not None and not authz.org_wide_admin(auth, org):
        raise AuthInsufficientError("Listing legal holds across namespaces needs an org admin")
    scope = await auth_context.every_namespace_scope(org)
    if not scope.accessible:
        raise AuthInsufficientError(
            "Loom couldn't check which namespaces are restricted, so it can't list legal "
            "holds across the organization. Try again, or list one namespace.",
            reason="classification_unavailable",
        )
    partial = await _view_partial(org, scope.params)
    key = (
        "*"
        + hashlib.blake2b(
            json.dumps(scope.params, sort_keys=True).encode(), digest_size=16
        ).hexdigest()
    )
    return _ListScope(None, (scope.where, scope.params), key, partial)


async def org_view_partial(org: str) -> bool:
    """Whether the caller's org-wide view leaves namespaces out: a restricted namespace it
    holds no grant and claim for, or a collection it may not read. True when the view
    cannot be classified."""
    scope = await auth_context.every_namespace_scope(org)
    return True if not scope.accessible else await _view_partial(org, scope.params)


async def _view_partial(org: str, params: Mapping[str, Any]) -> bool:
    readable = params.get("col_readable")
    return bool(params.get("ns_hidden")) or (
        readable is not None and not set(readable).issuperset((await sharing.tree(org)).parent)
    )


async def _named_scope(org: str, names: list[str]) -> _ListScope:
    verdicts = await asyncio.gather(*(authz.row_reach(org, ns, Role.ADMIN) for ns in names))
    if not all(verdicts):
        if any(v is None for v in verdicts):
            note_answered_unverified()
        raise AuthInsufficientError(
            "Listing legal holds needs namespace admin on every namespace named"
        )
    return _ListScope(names, None, _names_key(names), False)


def _page_kept(holds: list[Hold], sizes: Mapping[str, int]) -> list[Hold]:
    """The holds of the page's first namespaces whose document rows sum to at most
    LIST_COVERAGE_ROWS; the first namespace is always kept."""
    kept: list[str] = []
    total = 0
    for ns in dict.fromkeys(h.namespace for h in holds):
        if kept and total + sizes.get(ns, 0) > LIST_COVERAGE_ROWS:
            break
        kept.append(ns)
        total += sizes.get(ns, 0)
    return [h for h in holds if h.namespace in set(kept)]


async def handle_knowledge_legal_hold_list(
    input: KnowledgeLegalHoldListInput,
) -> KnowledgeLegalHoldListOutput:
    """The holds of the named namespaces (the transport checked admin on `namespace`), or
    with ["*"] of every namespace the org-wide view may read, filtered before the LIMIT."""
    org = input.org
    if "*" in input.namespaces:
        if input.namespaces != ["*"]:
            raise ValidationError('namespaces: ["*"] alone, or up to 50 names')
        scope = await _org_wide_scope(org)
    else:
        names = list(dict.fromkeys(input.namespaces or [input.namespace]))
        scope = await _named_scope(org, names)
    cursor_scope = _list_scope(org, scope.key, input.include_released)
    after = _after(input.cursor, cursor_scope)
    try:
        with sequential_reads():
            rows = await store.rows_page(
                org,
                scope.namespaces,
                include_released=input.include_released,
                after=after,
                limit=input.limit,
                visible=scope.visible,
            )
        holds = [hold_from_row(r) for r in rows[: input.limit]]
    except Exception as e:  # an unread hold is refused, never listed as none
        raise _unreadable(e) from e
    sizes = await store.document_rows(org, list(dict.fromkeys(h.namespace for h in holds)))
    kept = _page_kept(holds, sizes)
    more = len(rows) > input.limit or len(kept) < len(holds)
    covered = await page_coverage(org, kept)
    deferred = await deferred_by_hold(org, kept)
    waiting = await waiting_by_hold(org, kept)
    last = kept[-1] if kept else None
    return KnowledgeLegalHoldListOutput(
        holds=[_hold_out(h, covered[(h.namespace, h.hold_no)], deferred, waiting) for h in kept],
        next_cursor=(
            encode_bound_key(cursor_scope, f"{last.namespace}\x00{last.hold_no}")
            if more and last is not None
            else None
        ),
        partial=scope.partial,
        placement=await placement(),
    )


def _target_of(hold: Hold, tags: Sequence[str], uri: str) -> str:
    """The target of `hold` that covers a document: its first source tag the hold names,
    else its address."""
    names = {t.value for t in hold.targets if t.kind == "source"}
    for tag in tags:
        if tag.startswith("source:") and tag.removeprefix("source:") in names:
            return tag
    return f"document:{uri}"


def _if_removed(hold: Hold, raw: Sequence[HoldTargetInput]) -> list[str] | None:
    """The `target_key`s of get's `if_removed`, validated as update's `remove_targets`;
    None when none is sent."""
    if not raw:
        return None
    if hold.state != "active":
        raise BadConfigError(f"{hold.label} was released; place a new hold", reason="hold_released")
    keys = {t.key() for t in hold.targets}
    asked = _targets(raw)
    if unknown := [t for t in asked if t.key() not in keys]:
        raise BadConfigError(
            f"{unknown[0].key()} is not a target of {hold.label}", reason="unknown_target"
        )
    return sorted({target_key(t) for t in asked})


def _get_scope(
    org: str, namespace: str, hold_no: int, waiting: bool, gone: list[str] | None
) -> tuple[str, ...]:
    """What a get cursor is bound to: the hold and the filters, so a cursor never
    continues under others (422)."""
    scope: tuple[str, ...] = ("knowledge.legal_hold.get", org, namespace, str(hold_no))
    if waiting:
        scope += ("w",)
    if gone is not None:
        scope += (hashlib.blake2b("\x1f".join(gone).encode(), digest_size=16).hexdigest(),)
    return scope


async def handle_knowledge_legal_hold_get(
    input: KnowledgeLegalHoldGetInput,
) -> KnowledgeLegalHoldGetOutput:
    """One hold, any state, with what it covers; with `documents`, a page of them, each
    with the other active holds that keep it."""
    org, ns, no = input.org, input.namespace, parse_hold_label(input.hold_id)
    hold = await _stored_hold(org, ns, no)
    gone = _if_removed(hold, input.if_removed)
    out = KnowledgeLegalHoldGetOutput(hold=await _answered_stored(hold))
    if not (input.documents or input.waiting_only or gone is not None):
        return out
    scope = _get_scope(org, ns, no, input.waiting_only, gone)
    after = decode_bound_key(input.cursor, scope) if input.cursor else ""
    rows = await store.documents_page(
        org,
        ns,
        no,
        after=after,
        limit=input.limit + 1,
        waiting_only=input.waiting_only,
        gone=gone,
    )
    page = rows[: input.limit]
    uris = [str(r["source_uri"]) for r in page]
    causes = await store.deferred_causes(org, ns, [address_sha256(u) for u in uris])
    erasures = await store.waiting_erasure_of(org, ns, uris)
    others = [h for h in await _active_or_503(org, ns) if h.hold_no != no]
    try:
        also = await held_documents(org, ns, uris, held=held_set_of(others))
    except HoldsUnreadable as e:
        raise _unreadable(e) from e
    out.documents = [
        HeldDocument(
            source_uri=uri,
            title=str(r["title"] or ""),
            item_time=r["item_time"],
            target=_target_of(hold, r["tags"], uri),
            deferred_cause=causes.get(uri),
            also_held_by=[hold_label(n) for n in also.get(uri, ())],
            waiting_erasure=erasures.get(uri),
        )
        for r, uri in zip(page, uris, strict=True)
    ]
    if len(rows) > input.limit and page:
        out.next_cursor = encode_bound_key(scope, uris[-1])
    return out


# ============================================================
# Audit subjects: counts and ids, never the matter or an address
# ============================================================


def _kinds(targets: Sequence[Any]) -> dict[str, int]:
    kinds = [t["kind"] if isinstance(t, Mapping) else t.kind for t in targets]
    return {"source": kinds.count("source"), "document": kinds.count("document")}


def _would_run_counts(response: Mapping[str, Any]) -> dict[str, int]:
    wr = response.get("would_run") or {}
    return {
        "documents": sum((wr.get("deferred_deletions") or {}).values()),
        "erasures": len(wr.get("erasures") or []),
    }


def place_audit_subject(input: KnowledgeLegalHoldPlaceInput, response: Any) -> dict[str, Any]:
    hold = response["hold"]
    return {
        "hold_id": hold["hold_id"],
        "targets": _kinds(input.targets),
        "documents": hold["documents"],
        "dry_run": input.dry_run,
    }


def update_audit_subject(input: KnowledgeLegalHoldUpdateInput, response: Any) -> dict[str, Any]:
    return {
        "hold_id": response["hold"]["hold_id"],
        "added": _kinds(input.add_targets),
        "removed": _kinds(input.remove_targets),
        "reason_changed": _reason_changed.get(),
        "would_run": _would_run_counts(response),
        "dry_run": input.dry_run,
    }


def release_audit_subject(input: KnowledgeLegalHoldReleaseInput, response: Any) -> dict[str, Any]:
    return {
        "hold_id": response["hold"]["hold_id"] or input.hold_id,
        "released": response["released"],
        "would_run": _would_run_counts(response),
        "dry_run": input.dry_run,
    }


# ============================================================
# Admin-only hold fields of document and source reads
# ============================================================


async def admin_held_sets(org: str, namespaces: Iterable[str]) -> dict[str, HeldSet]:
    """The held set of each namespace of `namespaces` the caller administers, from one
    read of their active holds. A namespace whose holds could not be read (all of them
    when the read fails) is left out, logged and noted in `degraded`: a read never fails
    on holds."""
    names = list(dict.fromkeys(namespaces))
    admin = await asyncio.gather(*(authz.row_reach(org, ns, Role.ADMIN) for ns in names))
    mine = [n for n, ok in zip(names, admin, strict=True) if ok]
    if not mine:
        return {}
    try:
        with sequential_reads():
            rows = await store.active_rows_in(org, mine)
    except Exception as e:  # noqa: BLE001 — a read never fails on holds
        _hold_fields_unread(", ".join(mine), type(e).__name__)
        return {}
    by_ns: dict[str, list[dict[str, Any]]] = {ns: [] for ns in mine}
    for r in rows:
        by_ns[str(r["namespace"])].append(r)
    out: dict[str, HeldSet] = {}
    for ns, ns_rows in by_ns.items():
        try:
            out[ns] = held_set_of(_holds_of(ns_rows))
        except HoldsUnreadable as e:
            _hold_fields_unread(ns, e)
    return out


def _hold_fields_unread(namespaces: str, why: object) -> None:
    log.warning("legal holds of %s unread; the read answers no hold fields: %s", namespaces, why)
    degradations.partial("knowledge", "hold_fields_unread")


def document_hold_fields(
    held: HeldSet | None, uri: str, tags: Sequence[str]
) -> tuple[bool | None, list[str] | None]:
    """`(on_hold, hold_ids)` of a document for an admin of its namespace (`held`), None
    for anyone else."""
    if held is None:
        return None, None
    nos = held.covers(source_names_of(tags), uri)
    return bool(nos), [hold_label(n) for n in nos]


async def fill_document_rows(
    org: str, rows: Sequence[Any], *, namespace: str | None = None
) -> None:
    """Set `on_hold` and `hold_ids` on each row (its `namespace`, or `namespace`, its
    `source_uri` and `tags`) of a namespace the caller administers: one admin check and
    at most one held set per namespace of the page."""
    if not rows:
        return
    held = await admin_held_sets(org, [namespace or r.namespace for r in rows])
    for r in rows:
        r.on_hold, r.hold_ids = document_hold_fields(
            held.get(namespace or r.namespace), r.source_uri, r.tags or ()
        )


async def documents_on_hold(
    org: str, held: Mapping[str, HeldSet]
) -> dict[tuple[str, str], int] | None:
    """Per (namespace, source tag), the held documents carrying the tag, over the
    namespaces of `held` that hold anything; None on a failed read, noted in `degraded`,
    which leaves the counts out rather than answering 0."""
    namespaces = sorted(ns for ns, h in held.items() if not h.empty())
    try:
        return await store.on_hold_by_source(org, namespaces)
    except Exception as e:  # noqa: BLE001 — a read never fails on holds
        log.warning("documents on hold unread: %s", type(e).__name__)
        degradations.partial("knowledge", "hold_counts_unread", e)
        return None


async def fill_sources(org: str, namespace: str, entries: Sequence[Any]) -> HeldSet | None:
    """Set `on_hold`, `hold_ids`, `documents_on_hold` and `deferred_deletions` on each
    source entry (its `name`) of `namespace` for an admin of it, and answer its held set;
    None, with the fields left None, for anyone else or when the holds cannot be read."""
    held = (await admin_held_sets(org, [namespace])).get(namespace)
    if held is None:
        return None
    counts = await documents_on_hold(org, {namespace: held})
    waiting = await deferred_by_source(org, namespace)
    for e in entries:
        for name, value in source_hold_fields(held, namespace, e.name, counts).items():
            setattr(e, name, value)
        e.deferred_deletions = None if waiting is None else waiting.get(e.name, {})
    return held


async def held_count_of_source(org: str, namespace: str, name: str) -> int:
    """The source's live documents an active hold preserves, which a removal that
    retires its documents leaves in place: one statement. HoldsUnreadableError when it
    cannot be read, before anything is written."""
    try:
        return await store.held_count_of_source(org, namespace, name)
    except Exception as e:  # an unread hold state refuses the removal
        log.warning("legal holds unread: %s", type(e).__name__)
        raise HoldsUnreadableError(unreadable_message("remove")) from e


async def deferred_by_source(org: str, namespace: str) -> dict[str, dict[str, int]] | None:
    """Per source name, the namespace's documents whose deletion waits on a legal hold,
    by cause; None, noted in `degraded`, on a failed read. For an admin of it only."""
    try:
        counts = await store.deferred_counts(org, [namespace])
    except Exception as e:  # noqa: BLE001 — a read never fails on holds
        log.warning("deferred deletions unread: %s", type(e).__name__)
        degradations.partial("knowledge", "hold_counts_unread", e)
        return None
    out: dict[str, dict[str, int]] = {}
    for (_, name, cause), n in sorted(counts.items()):
        out.setdefault(name, {})[cause] = n
    return out


def source_hold_fields(
    held: HeldSet | None,
    namespace: str,
    name: str,
    counts: Mapping[tuple[str, str], int] | None,
) -> dict[str, Any]:
    """`on_hold`, `hold_ids`, `documents_on_hold` of a source for an admin of its
    namespace; every one None for anyone else, and the count None when unread."""
    if held is None:
        return {"on_hold": None, "hold_ids": None, "documents_on_hold": None}
    nos = held.sources.get(name, ())
    return {
        "on_hold": bool(nos),
        "hold_ids": [hold_label(n) for n in nos],
        "documents_on_hold": None
        if counts is None
        else counts.get((namespace, source_tag(name)), 0),
    }
