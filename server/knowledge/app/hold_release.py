"""The release leg: what a released legal hold let go runs (docs/architecture/legal-holds.md,
"The release leg").

A deletion a hold kept back is a `deferred` removal record (`loom.document_removals`). Once
no active hold covers its document (a release, or a target removed), the record is *free*,
and a pass of `knowledge_source_governance` runs it: per namespace, a page of free records,
each group of one source and cause asked of the evaluator registered for the source's kind
and the cause (`register`). An evaluator answers each record `remove`, `cancel` or `keep`;
a cause with no evaluator on this build keeps its records, never deletes by guesswork. A
record the retirement queue owns (`change_id` `QUEUE`) is cancelled: the queue deletes the
copy once nothing holds it.

A restorable removal deletes only the sync worker's unchanged write: the head must be live,
written by the sync worker with the source's tag, and older than the deferral; anything
else (a person's rewrite, a new sync write, a restore) cancels the record. A privacy removal
goes through `document_removals.privacy_remove`, which reuses the open record. Every delete
goes through the document funnel, so a hold placed since refuses it and the record stays
`deferred`.

**Which namespaces a pass walks.** Progress lives in the records (`free_deferred` selects
only what can run); the pass cursor, which `pass_context` cuts at 512 characters, holds no
per-namespace state: `"<since>:<round>:<cafter>:<dirty>:<after>:<hot>"`, at most 94
characters. A key (org, namespace) is *changed* when a version of its deferred records or
holds is newer than `since` (less the clock skew allowed). Changed keys are walked in
rounds, in digest order from `cafter`, 40 a pass at least; the other keys rotate through
`REST_SLOTS` slots from `after`, so a key whose records wait on an evaluator a later build
registers still comes round. `since` moves to a round's start only when the round found
every changed key finished. `hot` is one unchanged key a pass left unfinished, walked
first next pass.
"""

from __future__ import annotations

import hashlib
import importlib
import logging
import secrets
import time
import uuid
from collections import defaultdict
from collections.abc import Awaitable, Callable, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import timedelta
from itertools import groupby
from typing import Any, Literal

from server.core.ch import sequential_reads
from server.core.datetimes import UNIX_EPOCH, as_aware_utc
from server.core.errors import HoldsUnreadableError, LegalHoldError, OverloadedError
from server.core.logging_config import log_value
from server.core.pg_lease import PublicationPending
from server.knowledge.api.models_knowledge import KnowledgeBulkDeleteInput
from server.knowledge.app import document_removals, document_state, legal_holds, writes
from server.knowledge.domain.legal_holds import HeldSet, HoldsUnreadable
from server.knowledge.domain.removals import (
    PRIVACY_CAUSES,
    RESTORABLE_CAUSES,
    RETIREMENT_QUEUE,
    Removal,
)
from server.knowledge.domain.sources import SYNC_WORKER_ACTOR, KnowledgeSource, source_tag
from server.knowledge.store import document_removals as removals_store
from server.knowledge.store import documents
from server.knowledge.store import legal_holds as holds_store
from server.knowledge.store import sources as sources_store
from server.memory.domain.provenance import pipeline_actor
from server.observability import audit
from server.workers import pass_context
from server.workers.status import set_worker_identity

log = logging.getLogger(__name__)

WORKER = "knowledge_source_governance"
NAMESPACES_PER_PASS = 50  # not a setting: namespaces read in one pass
REST_SLOTS = 10  # not a setting: of those, kept for namespaces with no new version
SCRUB_HOLDS_PER_PASS = 1_000  # not a setting: scrubbed holds whose older versions one pass deletes
ROWS_PER_NAMESPACE = 1_000  # not a setting: records one namespace runs in a pass
DELETE_PAGE = 500  # not a setting: knowledge.bulk_delete's bound, one commit a page
SKEW_NS = 120 * 10**9  # not a setting: replica clock skew allowed in change detection
QUEUE = RETIREMENT_QUEUE  # change_id of the records the retirement queue owns
RELEASE_SHARE = 0.8  # not a setting: no namespace starts past this share of the pass
_TOP = "g"  # sorts above every hex address hash: a page up to the end of the keys
# The source's own retirement, which document review never refuses.
_REVIEW_ROUTE = "internal:source-retire"

Verdict = Literal["remove", "cancel", "keep"]
# (the latest source row of the group's name, inactive included, or None; one group of
# one source and cause) -> removal_id -> verdict. A restorable group's records share one
# removal id (`removals.deferral_id`), so its evaluator answers the group as a whole.
Evaluator = Callable[[KnowledgeSource | None, Sequence[Removal]], Awaitable[Mapping[str, Verdict]]]

_EVALUATORS: dict[tuple[str, str], Evaluator] = {}  # filled only by register()
# The modules whose import registers an evaluator; each PR that adds one appends its own.
EVALUATOR_MODULES: tuple[str, ...] = ()
_loaded: set[str] = set()


def register(kind: str, cause: str, fn: Evaluator) -> None:
    """Register the evaluator of the records of `cause` of a source of `kind` ("*": every
    kind without its own). ValueError for a key taken, or a cause that is not a removal
    cause."""
    if cause not in PRIVACY_CAUSES and cause not in RESTORABLE_CAUSES:
        raise ValueError(f"{cause!r} is not a removal cause")
    if (kind, cause) in _EVALUATORS:
        raise ValueError(f"an evaluator for ({kind!r}, {cause!r}) is registered already")
    _EVALUATORS[(kind, cause)] = fn


def load_evaluators() -> None:
    """Import every module of EVALUATOR_MODULES once: each registers at import."""
    for name in EVALUATOR_MODULES:
        if name not in _loaded:
            importlib.import_module(name)
            _loaded.add(name)


def evaluator_for(src: KnowledgeSource | None, cause: str) -> Evaluator | None:
    """The evaluator of `cause` for the source `src`: its kind's own, else every kind's,
    else None (the records wait)."""
    load_evaluators()
    if src is not None and (fn := _EVALUATORS.get((src.kind, cause))) is not None:
        return fn
    return _EVALUATORS.get(("*", cause))


@dataclass(slots=True)
class LegResult:
    """What one pass of the leg did."""

    released: int = 0  # records run: retired, removed for privacy
    cancelled: int = 0  # records cancelled: the document changed, or another owner deletes it
    kept: int = 0  # left deferred: no evaluator, a `keep`, a failed evaluator
    held_unreadable: int = 0  # namespaces whose holds could not be read
    holds_scrubbed: int = 0  # older versions of scrubbed holds deleted
    erasures_finished: int = 0
    namespaces: int = 0  # namespaces walked
    # The pass left work it could do at once: progress cut by a bound, or changed
    # namespaces it did not reach. Not a count.
    behind: bool = False
    # (kind, cause) found with no evaluator this pass: each logged once.
    unevaluated: set[tuple[str, str]] = field(default_factory=set)

    def counts(self) -> dict[str, int]:
        return {
            "released": self.released,
            "cancelled": self.cancelled,
            "kept": self.kept,
            "held_unreadable": self.held_unreadable,
            "holds_scrubbed": self.holds_scrubbed,
            "erasures_finished": self.erasures_finished,
            "namespaces": self.namespaces,
        }

    def outcome(self) -> dict[str, Any]:
        return {**self.counts(), **({"behind": True} if self.behind else {})}

    def any(self) -> bool:
        return any(self.counts().values())


# ---------------------------------------------------------------- the pass cursor

Key = tuple[str, str]  # (org, namespace)


def digest(key: Key) -> str:
    return hashlib.blake2b(f"{key[0]}\x1f{key[1]}".encode(), digest_size=8).hexdigest()


@dataclass(slots=True)
class Cursor:
    since: int = 0  # start of the first pass of the last round that found every key finished
    round: int = 0  # start of the open round; 0 when none
    cafter: str = ""  # digest of the last changed key this round walked
    dirty: bool = False  # a changed key this round was unfinished or unreadable
    after: str = ""  # digest of the last key of the rest rotation
    hot: str = ""  # one unfinished unchanged key, walked first next pass

    def text(self) -> str:
        return f"{self.since}:{self.round}:{self.cafter}:{int(self.dirty)}:{self.after}:{self.hot}"


def _digest_or_empty(text: str) -> str:
    if text and (len(text) != 16 or any(c not in "0123456789abcdef" for c in text)):
        raise ValueError(text)
    return text


def parse_cursor(text: str) -> Cursor:
    """The cursor `text` holds; a fresh one for any text it cannot read."""
    try:
        since, rnd, cafter, dirty, after, hot = text.split(":")
        if dirty not in ("0", "1") or not since.isdigit() or not rnd.isdigit():
            raise ValueError(text)
        return Cursor(
            int(since),
            int(rnd),
            _digest_or_empty(cafter),
            dirty == "1",
            _digest_or_empty(after),
            _digest_or_empty(hot),
        )
    except ValueError:
        return Cursor()


@dataclass(frozen=True, slots=True)
class _Walk:
    """The keys one pass walks, in order: `hot`, then changed keys, then the rest."""

    hot: Key | None
    changed: list[Key]
    rest: list[Key]
    pending_left: bool  # changed keys of the round this pass does not reach


def plan_walk(
    keys: Sequence[Key], versions: Mapping[Key, int], cursor: Cursor, started: int
) -> tuple[_Walk, set[Key]]:
    """The walk of one pass over `keys` (each with its newest version), and the keys that
    are changed; opens a round on `cursor` when none is open."""
    order = sorted(keys, key=digest)
    changed = [k for k in order if versions.get(k, 0) > cursor.since - SKEW_NS]
    if cursor.round == 0:
        cursor.round, cursor.cafter, cursor.dirty = started, "", False
    pending = [k for k in changed if digest(k) > cursor.cafter]
    changed_set = set(changed)
    hot = next((k for k in order if digest(k) == cursor.hot and k not in changed_set), None)
    others = [k for k in order if k not in changed_set and k != hot]
    rest = [k for k in others if digest(k) > cursor.after] + [
        k for k in others if digest(k) <= cursor.after
    ]
    rest_slots = min(REST_SLOTS, len(rest) + (1 if hot else 0))
    walked = pending[: NAMESPACES_PER_PASS - rest_slots]
    room = NAMESPACES_PER_PASS - len(walked) - (1 if hot else 0)
    return _Walk(hot, walked, rest[:room], len(pending) > len(walked)), changed_set


# ---------------------------------------------------------------- the pass


async def run_pass(*, stop_at: float | None = None) -> LegResult:
    """One pass of the leg: finish released holds' scrubs, then walk the namespaces with
    deferred records. `stop_at` is the monotonic time past which no namespace starts;
    None: RELEASE_SHARE of the worker's deadline from now."""
    if stop_at is None:
        from server.workers.registry import pass_deadline_seconds

        stop_at = time.monotonic() + RELEASE_SHARE * pass_deadline_seconds(WORKER)
    load_evaluators()
    result = LegResult()
    pass_id = "p_" + uuid.uuid4().hex[:12]
    started = time.time_ns()
    cursor = parse_cursor(pass_context.resume_cursor())
    await _finish_scrubs(result)
    from server.erasure.app import hold_waits

    deferred = await document_removals.deferred_namespaces()
    waiting = await hold_waits.waiting_versions()
    keys = sorted({*deferred, *waiting})
    held_versions = await holds_store.holds_versions(keys)
    versions = {
        k: max(deferred.get(k, 0), waiting.get(k, 0), held_versions.get(k, 0)) for k in keys
    }
    walk, changed = plan_walk(keys, versions, cursor, started)
    stopped = False
    hot = ""
    for key in [*([walk.hot] if walk.hot else []), *walk.changed, *walk.rest]:
        pass_context.check_stop()
        if time.monotonic() >= stop_at:
            stopped = True
            break
        unfinished = await _walk_key(
            key, pass_id=pass_id, result=result, waits=key in waiting, stop_at=stop_at
        )
        if key in changed:
            cursor.cafter = digest(key)
            cursor.dirty = cursor.dirty or unfinished is not False
            if key == walk.changed[-1] and not walk.pending_left:
                _close_round(cursor)
        else:
            cursor.after = digest(key) if key != walk.hot else cursor.after
            if unfinished and not hot:
                hot = digest(key)
        result.behind = result.behind or bool(unfinished)
        cursor.hot = hot
        pass_context.set_cursor(cursor.text())
    if not walk.changed and not walk.pending_left and cursor.round:
        _close_round(cursor)  # a round with nothing pending closes in its opening pass
    cursor.hot = hot
    pass_context.set_cursor(cursor.text())
    result.behind = result.behind or walk.pending_left or (stopped and cursor.round != 0)
    return result


def _close_round(cursor: Cursor) -> None:
    """The round walked its last changed key: `since` moves to its start when every key
    it walked was finished, and the next pass opens a new one."""
    if not cursor.dirty:
        cursor.since = cursor.round
    cursor.round, cursor.cafter, cursor.dirty = 0, "", False


async def _walk_key(
    key: Key,
    *,
    pass_id: str,
    result: LegResult,
    waits: bool = False,
    stop_at: float | None = None,
) -> bool | None:
    """Run one namespace's free records and, with `waits`, the erasures waiting there on
    released holds (`hold_waits.run_released`): True when a record left `deferred` or a
    wait finished (more may run now), False when none did, None when the namespace could
    not finish: its holds could not be read, a write stayed busy, or a statement failed.
    A None key keeps the round dirty, so the next round walks it again."""
    org, namespace = key
    set_worker_identity(WORKER, org=org, namespace=namespace)
    result.namespaces += 1
    where = f"{log_value(org)}/{log_value(namespace)}"
    try:
        held = await legal_holds.held_set(org, namespace)
        moved = await run_namespace(
            org, namespace, held, start=secrets.token_hex(32), pass_id=pass_id, result=result
        )
        if waits:
            from server.erasure.app import hold_waits

            finished = await hold_waits.run_released(org, namespace, stop_at=stop_at)
            result.erasures_finished += finished
            moved = bool(moved) or finished > 0
        return moved
    except HoldsUnreadable as e:
        result.held_unreadable += 1
        log.warning("%s: legal holds of %s unread, nothing released there: %s", WORKER, where, e)
    except Exception as e:  # noqa: BLE001 — one namespace's failure must not stop the others' release
        if _source_busy(e):
            log.info("%s: %s busy, its records wait", WORKER, where)
        else:
            pass_context.note_failure(e, "release leg namespace")
            log.warning("%s: release in %s failed: %s", WORKER, where, type(e).__name__)
    return None


def _source_busy(e: Exception) -> bool:
    """A refusal, not a failure: a sync turn or an upload held a document past the delete's
    wait, and the records stay deferred. Any other overload, a busy pool or ClickHouse
    short of memory, is a failed statement."""
    return isinstance(e, OverloadedError) and e.extra.get("reason") == "source_busy"


async def _finish_scrubs(result: LegResult) -> None:
    """Delete the older versions of holds released scrubbed: the leg is their only
    deleter, so a released hold keeps no matter, address or subject past its next pass.
    A namespace whose delete fails is retried next pass; the others still go."""
    try:
        found = await holds_store.scrubbed_with_older(SCRUB_HOLDS_PER_PASS)
    except Exception as e:  # noqa: BLE001 — finishing a released hold's scrub must not stop the release leg
        _scrub_failed(e)
        return
    for (org, namespace), rows in groupby(found, key=lambda r: (r[0], r[1])):
        newest = {no: v for _, _, no, v in rows}
        try:
            result.holds_scrubbed += await holds_store.delete_older_versions(org, namespace, newest)
        except Exception as e:  # noqa: BLE001 — one namespace's scrub must not stop the others'
            _scrub_failed(e)


def _scrub_failed(e: Exception) -> None:
    pass_context.note_failure(e, "legal hold scrub")
    log.warning("%s: scrub of released legal holds failed: %s", WORKER, type(e).__name__)


# ---------------------------------------------------------------- one namespace


async def _free_page(org: str, namespace: str, start: str) -> list[Removal]:
    """Up to ROWS_PER_NAMESPACE free records from the address hash `start`, wrapping round
    to the first key: a random start keeps records that cannot run from filling every
    page. A failed read, a hold of a kind this build does not know included, is
    unreadable holds."""
    try:
        with sequential_reads():
            page = await removals_store.free_deferred(
                org, namespace, after=(start, ""), upto=_TOP, limit=ROWS_PER_NAMESPACE
            )
            if len(page) < ROWS_PER_NAMESPACE:
                page += await removals_store.free_deferred(
                    org,
                    namespace,
                    after=("", ""),
                    upto=start,
                    limit=ROWS_PER_NAMESPACE - len(page),
                )
    except Exception as e:  # an unread hold state means every document is held
        raise HoldsUnreadable(type(e).__name__) from e
    return page


async def run_namespace(
    org: str, namespace: str, held: HeldSet, *, start: str, pass_id: str, result: LegResult
) -> bool:
    """Run a page of the namespace's free records from the random hash `start`. True when a
    record of the page left `deferred`."""
    page = await _free_page(org, namespace, start)
    free = [r for r in page if not held.covers(r.source_name or None, r.source_uri)]
    verdicts: dict[Verdict, list[Removal]] = defaultdict(list)
    groups: dict[tuple[str, str], list[Removal]] = defaultdict(list)
    for r in free:
        if r.change_id == QUEUE:
            verdicts["cancel"].append(r)
        else:
            groups[(r.source_name, r.cause)].append(r)
    sources: dict[str, KnowledgeSource | None] = {}
    for (name, cause), records in groups.items():
        if name not in sources:
            sources[name] = (
                await sources_store.latest_source(org, namespace, name) if name else None
            )
        for verdict, rs in (await _judge(sources[name], cause, records, result)).items():
            verdicts[verdict].extend(rs)
    before = result.released + result.cancelled
    await _cancel(org, namespace, verdicts["cancel"], pass_id, result)
    removing = verdicts["remove"]
    await _retire(org, namespace, [r for r in removing if r.kind == "restorable"], pass_id, result)
    await _remove_for_privacy(
        org, namespace, [r for r in removing if r.kind == "privacy"], sources, held, pass_id, result
    )
    result.kept += len(verdicts["keep"])
    return result.released + result.cancelled > before


async def _judge(
    src: KnowledgeSource | None, cause: str, records: list[Removal], result: LegResult
) -> dict[Verdict, list[Removal]]:
    """One group's records by verdict; all `keep` when no evaluator answers for them."""
    ev = evaluator_for(src, cause)
    if ev is None:
        kind = src.kind if src is not None else ""
        if (kind, cause) not in result.unevaluated:
            result.unevaluated.add((kind, cause))
            log.info("%s: no evaluator for (%r, %r) on this build; kept", WORKER, kind, cause)
        return {"keep": records}
    try:
        answered = await ev(src, records)
    except Exception as e:  # noqa: BLE001 — one cause's evaluator must not stop the others
        pass_context.note_failure(e, f"release evaluator {cause}")
        return {"keep": records}
    out: dict[Verdict, list[Removal]] = defaultdict(list)
    for r in records:
        verdict = answered.get(r.removal_id, "keep")
        out[verdict if verdict in ("remove", "cancel") else "keep"].append(r)
    return out


async def _cancel(
    org: str, namespace: str, records: Sequence[Removal], pass_id: str, result: LegResult
) -> None:
    written = await document_removals.set_state(
        org, namespace, records, "cancelled", pass_id=pass_id
    )
    result.cancelled += len(written)


def _deferred_ns(r: Removal) -> int:
    """The first nanosecond of the millisecond the record was deferred in: a head written
    in that millisecond counts as newer."""
    if r.changed_at is None:
        return 0
    return (as_aware_utc(r.changed_at) - UNIX_EPOCH) // timedelta(milliseconds=1) * 1_000_000


def _sync_owned(r: Removal, head: documents.DocumentRow | None) -> bool:
    """Whether the head is still the sync worker's unchanged write: live, written by the
    sync worker with the record's source tag, and older than the deferral."""
    return (
        head is not None
        and head.superseded_at is None
        and head.actor == SYNC_WORKER_ACTOR
        and source_tag(r.source_name) in head.tags
        and r.changed_at is not None
        and head.version < _deferred_ns(r)
    )


async def _retire(
    org: str, namespace: str, records: Sequence[Removal], pass_id: str, result: LegResult
) -> None:
    """Retire restorably the documents of `records` whose head is still the sync worker's
    unchanged write; cancel the rest. A hold placed since refuses the delete and every
    record of the page stays `deferred`."""
    for start in range(0, len(records), DELETE_PAGE):
        batch = list(records[start : start + DELETE_PAGE])
        with sequential_reads():
            rows = await documents.get_many_by_uris(
                org, namespace, [r.source_uri for r in batch], include_superseded=True
            )
        heads = {h.source_uri: h for h in rows}
        owned: list[Removal] = []
        stale: list[Removal] = []
        for r in batch:
            (owned if _sync_owned(r, heads.get(r.source_uri)) else stale).append(r)
        await _cancel(org, namespace, stale, pass_id, result)
        if not owned or not await _deleted(org, namespace, [r.source_uri for r in owned]):
            continue
        written = await document_removals.set_state(
            org, namespace, owned, "removed", pass_id=pass_id
        )
        result.released += len(written)
        await _audit_retired(org, namespace, written, pass_id)


async def _deleted(org: str, namespace: str, uris: list[str]) -> bool:
    """Tombstone `uris` through the document funnel as the sync worker; False when a hold
    placed since refused it, or the holds could not be read. OverloadedError, nothing
    written, when another write held a document past the delete's wait."""
    with pipeline_actor(SYNC_WORKER_ACTOR):
        try:
            await writes.handle_knowledge_bulk_delete(
                KnowledgeBulkDeleteInput(org=org, namespace=namespace, source_uris=uris),
                review_route=_REVIEW_ROUTE,
            )
        except PublicationPending:  # the tombstones are committed; the worker publishes them
            pass
        except (LegalHoldError, HoldsUnreadableError) as e:
            log.info(
                "%s: %d documents of %s kept: %s", WORKER, len(uris), log_value(namespace), e.code
            )
            return False
    return True


async def _audit_retired(
    org: str, namespace: str, records: Sequence[Removal], pass_id: str
) -> None:
    """One `knowledge.delete` row per source the retirement named: counts and address
    hashes, never an address."""
    for name, rs in groupby(
        sorted(records, key=lambda r: r.source_name), key=lambda r: r.source_name
    ):
        hashes = [r.address_sha256 for r in rs]
        await audit.emit(
            "knowledge.delete",
            org=org,
            namespace=namespace,
            actor=SYNC_WORKER_ACTOR,
            subject={
                "source_name": name,
                "documents": len(hashes),
                "reason": "legal_hold_released",
                "pass_id": pass_id,
                "address_sha256s": hashes,
            },
        )


async def _remove_for_privacy(
    org: str,
    namespace: str,
    records: Sequence[Removal],
    sources: Mapping[str, KnowledgeSource | None],
    held: HeldSet,
    pass_id: str,
    result: LegResult,
) -> None:
    """Remove for privacy the documents of `records`: a live head through `privacy_remove`
    (which reuses the open record and keeps a document held since), a deleted or absent
    one by its record alone (the purge purges it, checking holds again)."""
    if not records:
        return
    facts = await document_state.head_facts(org, namespace, [r.source_uri for r in records])
    gone: list[Removal] = []
    live: dict[tuple[str, str, str, str], list[str]] = defaultdict(list)
    for r in records:
        if (h := facts.get(r.source_uri)) is None or h.deleted:
            gone.append(r)
        else:
            live[(r.source_name, r.cause, r.rule_id, r.change_id)].append(r.source_uri)
    written = await document_removals.set_state(org, namespace, gone, "removed", pass_id=pass_id)
    result.released += len(written)
    for (name, cause, rule_id, change_id), uris in live.items():
        for start in range(0, len(uris), document_removals.MAX_ADDRESSES):
            removed = await document_removals.privacy_remove(
                org,
                namespace,
                uris[start : start + document_removals.MAX_ADDRESSES],
                cause=cause,
                source=sources.get(name),
                pass_id=pass_id,
                actor=SYNC_WORKER_ACTOR,
                held=held,
                rule_id=rule_id,
                change_id=change_id,
            )
            result.released += len(removed.removed)


# ---------------------------------------------------------------- PR-08's evaluators


async def _remove_while_retired(
    src: KnowledgeSource | None, records: Sequence[Removal]
) -> Mapping[str, Verdict]:
    """A removed source's documents go while it stays removed; one added again under the
    name keeps them."""
    verdict: Verdict = "cancel" if src is not None and src.active else "remove"
    return {r.removal_id: verdict for r in records}


async def _remove_all(
    src: KnowledgeSource | None, records: Sequence[Removal]
) -> Mapping[str, Verdict]:
    """The store reported the documents gone: positive evidence, so they go."""
    return {r.removal_id: "remove" for r in records}


async def _cancel_all(
    src: KnowledgeSource | None, records: Sequence[Removal]
) -> Mapping[str, Verdict]:
    """The retirement queue deletes an expired copy once nothing holds it."""
    return {r.removal_id: "cancel" for r in records}


register("*", "source_retired", _remove_while_retired)
register("*", "store_retired", _remove_all)
register("*", "copy_expired", _cancel_all)
