"""The documents an erasure skipped because a legal hold covered them: recorded by the
saga's `erasure_hold_waits.record` step, shown to the admins of their namespaces on
`erasure.status` and `erasure.list`, and finished by the release leg once no active hold
covers them (`run_released`), which runs the erasure's document steps for exactly those
documents. docs/architecture/legal-holds.md, "Erasures and legal holds".
"""

from __future__ import annotations

import asyncio
import contextvars
import importlib
import logging
import time
import uuid
from collections import defaultdict
from collections.abc import Awaitable, Callable, Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any, Final

from server.auth import authz, machines
from server.auth import context as auth_context
from server.core import ch
from server.core.errors import HoldsUnreadableError, OverloadedError
from server.core.logging_config import log_value
from server.erasure.domain.held_scope import ERASABLE_PAGE, FilterOverflow
from server.erasure.domain.scopes import HOLD_WAITS_MIGRATION, parse_namespace_list
from server.erasure.store import census, steps_held
from server.erasure.store import hold_waits as store
from server.erasure.store.mutations import (
    RELEASE_STEP_PREFIX,
    doc_filter_scope,
    recorded_scope,
    saga_scope,
    step_scope,
)
from server.knowledge.app import legal_holds
from server.knowledge.app.removal_audit import address_sha256
from server.knowledge.domain.legal_holds import (
    HeldSet,
    HoldsUnreadable,
    hold_label,
    unreadable_message,
)
from server.knowledge.domain.sources import SYNC_WORKER_ACTOR
from server.observability import audit
from server.operations.base import Role
from server.workers import pass_context

log = logging.getLogger(__name__)

WAITS_PER_PASS: Final = 30_000  # not a setting: wait rows run_released reads per call
RELEASE_PAGE: Final = ERASABLE_PAGE  # not a setting: documents per runner call
# Not a setting: a done row outlives its ledger row (a 90-day TTL), then goes.
DONE_KEPT_DAYS: Final = 90
_EXPIRED_PAGE: Final = 10_000  # not a setting: done rows one call deletes
WAITING, DONE = "waiting", "done"

# The namespaces whose released documents had vector copies in this call: one rebuild.
_INDEX_DUE: contextvars.ContextVar[set[str] | None] = contextvars.ContextVar(
    "loom_hold_waits_index_due", default=None
)


def note_index_due(namespace: str) -> None:
    """Ask for the call's one document-index rebuild of `namespace`: a runner whose
    documents have vector copies. RuntimeError outside `run_released`."""
    due = _INDEX_DUE.get()
    if due is None:
        raise RuntimeError("note_index_due outside run_released")
    due.add(namespace)


def _now() -> datetime:
    return datetime.now(UTC)


async def record_waits(
    org: str,
    namespace: str,
    erasure_id: str,
    scope_type: str,
    held: Mapping[str, tuple[int, ...]],
    *,
    reference: str,
    user_id: str = "-",
    suppression_entry: str = "",
    turns: Mapping[str, int] | None = None,
    source_names: Mapping[str, str] | None = None,
    reopen_done: bool = False,
) -> int:
    """One `waiting` row per address of `held` (address -> the holds covering it now),
    each version above the stored one. An address whose row of this erasure is `done`
    stays done unless `reopen_done`. The rows written."""
    if not held:
        return 0
    stored = await store.stored_rows(org, namespace, erasure_id, sorted(held))
    now_ns = time.time_ns()
    now = _now()
    rows: list[dict[str, Any]] = []
    for uri, hold_ids in held.items():
        old = stored.get(uri)
        if old is not None and old["state"] == DONE and not reopen_done:
            continue
        rows.append(
            {
                "org": org,
                "namespace": namespace,
                "erasure_id": uuid.UUID(str(erasure_id)),
                "source_uri": uri,
                "source_name": (source_names or {}).get(uri, ""),
                "agent": "-",
                "user_id": user_id or "-",
                "session_id": "-",
                "scope_type": scope_type,
                "reference": reference,
                "hold_ids": sorted(set(hold_ids)),
                "turns": int((turns or {}).get(uri, 0)),
                "suppression_entry": suppression_entry,
                "state": WAITING,
                "created_at": old["created_at"] if old is not None else now,
                "finished_at": None,
                "version": max(now_ns, int(old["version"]) + 1) if old is not None else now_ns,
            }
        )
    await store.write(rows)
    return len(rows)


# ---- The request gate ----

_NOT_READY = (
    "not every replica skips documents under legal hold in an erasure yet; retry once the "
    "rollout is done"
)


async def require_holds_rollout(org: str, scope_type: str, scope_value: str) -> None:
    """Refuse, with a retryable 503, an erasure that would skip a held document while a
    replica that does not skip them may run its steps (rolling-upgrade rule); with no held
    document in scope the erasure runs as it always has. HoldsUnreadableError when the
    holds cannot be read: nothing is recorded."""
    if scope_type not in ("user_id", "namespace", "namespace_list"):
        return
    from server.erasure.app import saga_steps

    user = scope_type == "user_id"
    scope: str | list[str] = (
        parse_namespace_list(scope_value) if scope_type == "namespace_list" else scope_value
    )
    try:
        spellings = await saga_steps.folded_spellings(org, scope_value) if user else []
        held = await steps_held.scope_has_held_documents(
            org,
            "user_id" if user else "namespace",
            scope,
            user_id=scope_value if user else "",
            spellings=spellings,
        )
    except HoldsUnreadable as e:
        raise HoldsUnreadableError(unreadable_message("erase")) from e
    if held and not await machines.fleet_at(ch.get_client(), HOLD_WAITS_MIGRATION):
        raise OverloadedError(_NOT_READY, retry_after_s=30)


# ---- Who reads the hold fields of an erasure ----


async def admin_namespaces(org: str, namespaces: Sequence[str]) -> set[str] | None:
    """Of `namespaces`, those whose legal holds the caller may read: an org-wide admin
    reads the ones its org-wide view admits (not a restricted namespace it holds no grant
    and claim for, nor a collection it may not read); anyone else the ones it
    administers. None when an org-wide admin's view cannot be classified."""
    names = sorted(set(namespaces))
    auth = auth_context.current_auth()
    if auth is None:
        return set(names)
    if authz.org_wide_admin(auth, org):
        scope = await auth_context.every_namespace_scope(org)
        if not scope.accessible:
            return None
        return await store.visible_namespaces(names, scope.where, scope.params)
    verdicts = await asyncio.gather(*(authz.row_reach(org, ns, Role.ADMIN) for ns in names))
    return {ns for ns, ok in zip(names, verdicts, strict=True) if ok}


async def holds_partial(
    org: str,
    scope_type: str,
    scope_value: str,
    admitted: set[str],
    *,
    org_view: bool | None = None,
) -> bool:
    """Whether the erasure's scope reaches a namespace outside `admitted`, whose holds the
    caller may not read: from the scope and the caller's access only, never from where
    wait rows sit, so the answer reveals no hold. `org_view`: whether the caller's
    org-wide view leaves namespaces out, when already read."""
    auth = auth_context.current_auth()
    if auth is None:
        return False
    if scope_type in ("namespace", "namespace_list"):
        return any(ns not in admitted for ns in _scope_namespaces(scope_type, scope_value))
    if scope_type != "user_id":
        return False
    if not authz.org_wide_admin(auth, org):
        return True  # a user's erasure reaches every namespace of the org
    return org_view if org_view is not None else await legal_holds.org_view_partial(org)


def _scope_namespaces(scope_type: str, scope_value: str) -> list[str]:
    if scope_type == "namespace":
        return [scope_value]
    if scope_type == "namespace_list":
        return parse_namespace_list(scope_value)
    return []


@dataclass(frozen=True, slots=True)
class HoldFields:
    held_skipped: int | None = None
    waiting_on_holds: list[dict[str, Any]] | None = None
    holds_partial: bool | None = None


async def _held_sets(org: str, namespaces: Sequence[str]) -> dict[str, HeldSet | None]:
    async def one(ns: str) -> HeldSet | None:
        try:
            return await legal_holds.held_set(org, ns)
        except HoldsUnreadable:
            return None  # attributed by the holds stored at record time

    sets = await asyncio.gather(*(one(ns) for ns in namespaces))
    return dict(zip(namespaces, sets, strict=True))


def _keeper(name: str, uri: str, stored: Sequence[int], held: HeldSet | None) -> int | None:
    """The hold waiting documents are shown under: the lowest active hold covering them
    now (by `name`, their recorded source, or by `uri`); the lowest they recorded when
    the namespace's holds are unread; None when no active hold covers them any more,
    whose erasure the release leg finishes on its next pass."""
    ids = tuple(stored) if held is None else held.covers(name or None, uri)
    return min(ids) if ids else None


# (erasure_id, namespace, recorded source, recorded holds): a group of waiting rows.
_Group = tuple[str, str, str, tuple[int, ...]]


def _group(row: Mapping[str, Any]) -> _Group:
    hold_ids = tuple(int(x) for x in row["hold_ids"] or ())
    return str(row["erasure_id"]), str(row["namespace"]), str(row["source_name"]), hold_ids


async def hold_fields(org: str, erasures: Sequence[tuple[str, str, str]]) -> dict[str, HoldFields]:
    """The hold fields of each erasure (erasure_id, scope_type, scope_value) for the
    caller: the documents it skipped in namespaces whose holds the caller reads, those
    still waiting by the hold that keeps them, and whether the scope reaches namespaces
    the caller may not read. Empty fields for a caller who reads no namespace's holds.
    Counted in SQL per group of rows that attribute alike; only the rows at a document
    target of an active hold are read one by one."""
    ids = [e for e, _, _ in erasures]
    counts = await store.hold_counts(org, ids)
    namespaces = {str(r["namespace"]) for r in counts}
    for _, scope_type, scope_value in erasures:
        namespaces.update(_scope_namespaces(scope_type, scope_value))
    auth = auth_context.current_auth()
    org_wide = auth is None or authz.org_wide_admin(auth, org)
    admitted = await admin_namespaces(org, sorted(namespaces))
    if admitted is None or (not org_wide and not admitted):
        return {}
    counts = [r for r in counts if str(r["namespace"]) in admitted]
    waiting_ns = sorted({str(r["namespace"]) for r in counts if r["state"] == WAITING})
    sets = await _held_sets(org, waiting_ns)
    targets = sorted({(ns, uri) for ns in waiting_ns if (h := sets[ns]) for uri in h.docs})
    targeted = await store.waiting_rows_at(org, ids, targets)
    skipped: dict[str, int] = defaultdict(int)
    # (erasure_id, keeper, namespace) -> [documents, turns]
    waits: dict[tuple[str, int | None, str], list[int]] = defaultdict(lambda: [0, 0])
    untargeted: dict[_Group, list[int]] = defaultdict(lambda: [0, 0])
    for r in counts:
        skipped[str(r["erasure_id"])] += int(r["documents"])
        if r["state"] == WAITING:
            group = untargeted[_group(r)]
            group[0] += int(r["documents"])
            group[1] += int(r["turns"] or 0)
    for r in targeted:
        eid, ns, name, stored = key = _group(r)
        untargeted[key][0] -= 1
        untargeted[key][1] -= int(r["turns"] or 0)
        w = waits[(eid, _keeper(name, str(r["source_uri"]), stored, sets.get(ns)), ns)]
        w[0] += 1
        w[1] += int(r["turns"] or 0)
    for (eid, ns, name, stored), (d, t) in untargeted.items():
        if d > 0:
            w = waits[(eid, _keeper(name, "", stored, sets.get(ns)), ns)]
            w[0] += d
            w[1] += t
    by_erasure: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for (eid, keeper, ns), (d, t) in sorted(
        waits.items(), key=lambda kv: (kv[0][2], kv[0][1] is None, kv[0][1] or 0)
    ):
        hold_id = hold_label(keeper) if keeper is not None else None
        by_erasure[eid].append({"hold_id": hold_id, "namespace": ns, "documents": d, "turns": t})
    org_view: bool | None = None
    out: dict[str, HoldFields] = {}
    for erasure_id, scope_type, scope_value in erasures:
        if scope_type == "user_id" and org_view is None and auth is not None and org_wide:
            org_view = await legal_holds.org_view_partial(org)
        partial = await holds_partial(org, scope_type, scope_value, admitted, org_view=org_view)
        n = skipped.get(erasure_id, 0)
        if not n and not partial:
            continue  # nothing skipped where the caller reads, and nothing hidden
        out[erasure_id] = HoldFields(
            held_skipped=n or None,
            waiting_on_holds=by_erasure.get(erasure_id) or None,
            holds_partial=partial,
        )
    return out


async def waiting_on_holds(
    org: str, erasure_id: str, scope_type: str, scope_value: str
) -> list[dict[str, Any]]:
    """[{hold_id, namespace, documents, turns}] of the erasure, over the namespaces whose
    holds the caller reads."""
    fields = (await hold_fields(org, [(erasure_id, scope_type, scope_value)])).get(erasure_id)
    return list(fields.waiting_on_holds or []) if fields else []


async def held_skipped(org: str, erasure_id: str, scope_type: str, scope_value: str) -> int | None:
    """The erasure's rows, any state, in namespaces whose holds the caller reads."""
    fields = (await hold_fields(org, [(erasure_id, scope_type, scope_value)])).get(erasure_id)
    return fields.held_skipped if fields else None


async def waiting_versions() -> dict[tuple[str, str], int]:
    """The release leg's discovery: every (org, namespace) with a waiting row, or a done
    row past DONE_KEPT_DAYS, and its newest version."""
    return await store.waiting_versions(days=DONE_KEPT_DAYS)


# ---- The release runners ----


class ReleaseLeft(Exception):
    """A runner finished some documents but not `left`; their rows stay waiting."""

    def __init__(self, left: Sequence[str]) -> None:
        super().__init__(f"{len(left)} documents left")
        self.left = tuple(left)


@dataclass(frozen=True, slots=True)
class ReleaseRunner:
    # (org, namespace, docs, *, erasure_id, rows) -> None: the scope's remaining steps for
    # exactly `docs`; ReleaseLeft(left) for unfinished ones; any other error leaves every
    # row of the call waiting.
    run: Callable[..., Awaitable[None]]
    # (org, erasure_ids) after this scope type's rows were marked done; safe to call again.
    finished: Callable[[str, Sequence[str]], Awaitable[None]] | None = None


async def _run_docs(
    org: str,
    namespace: str,
    docs: Sequence[str],
    *,
    erasure_id: str,
    user_id: str,
) -> None:
    """The erasure's document steps for exactly `docs`, under their include filter, then
    their residue: ReleaseLeft naming each document a row of is left of."""
    from server.erasure.app import saga_steps

    keys = await steps_held.release_keys(org, namespace, docs, user_id=user_id)
    if await steps_held.released_have_vectors(org, namespace, docs):
        note_index_due(namespace)
    steps = saga_steps.USER_STEPS if user_id else saga_steps.NAMESPACE_STEPS
    scope: str = user_id or namespace
    with saga_scope(erasure_id), recorded_scope(_now()), doc_filter_scope(keys.filter):
        for name, fn in saga_steps.authority_steps(steps):
            if name in saga_steps.DOCUMENT_STEPS and name != "chunk_vectors.drop":
                with step_scope(f"{RELEASE_STEP_PREFIX}{name}"):
                    await fn(org, scope)
    spellings = await saga_steps.folded_spellings(org, user_id) if user_id else []
    residue = await census.document_residue(
        org,
        "user_id" if user_id else "namespace",
        scope,
        keys,
        skip=("loom.chunk_vectors",),
        spellings=spellings,
    )
    released = {uri for _, uri in keys.filter.docs}
    still = {u for u in docs if u not in released}  # held again since the row was read
    left = sorted({u for u, n in residue.items() if n} | still)
    if left:
        raise ReleaseLeft(left)


async def _run_namespace_docs(
    org: str,
    namespace: str,
    docs: Sequence[str],
    *,
    erasure_id: str,
    rows: Sequence[Mapping[str, Any]],
) -> None:
    await _run_docs(org, namespace, docs, erasure_id=erasure_id, user_id="")


async def _run_user_docs(
    org: str,
    namespace: str,
    docs: Sequence[str],
    *,
    erasure_id: str,
    rows: Sequence[Mapping[str, Any]],
) -> None:
    user_id = str(rows[0]["user_id"]) if rows else ""
    if not user_id or user_id == "-":
        raise ValueError("a user erasure's wait row names no user")
    await _run_docs(org, namespace, docs, erasure_id=erasure_id, user_id=user_id)


RELEASE_RUNNERS: dict[str, ReleaseRunner] = {
    "namespace": ReleaseRunner(run=_run_namespace_docs),
    "namespace_list": ReleaseRunner(run=_run_namespace_docs),
    "user_id": ReleaseRunner(run=_run_user_docs),
}
# Modules whose import adds a runner of their own scope type to RELEASE_RUNNERS.
RUNNER_MODULES: tuple[str, ...] = ()
_loaded = False


def load_runners() -> None:
    global _loaded
    if _loaded:
        return
    for name in RUNNER_MODULES:
        importlib.import_module(name)
    _loaded = True


async def _audit_finished(org: str, namespace: str, rows: Sequence[Mapping[str, Any]]) -> None:
    for r in rows:
        await audit.emit(
            "erasure.hold_wait.finished",
            org=org,
            namespace=namespace,
            actor=SYNC_WORKER_ACTOR,
            subject={
                "erasure_id": str(r["erasure_id"]),
                "address_sha256": address_sha256(str(r["source_uri"])),
                "scope_type": str(r["scope_type"]),
            },
        )


def _done_row(row: Mapping[str, Any], at: datetime) -> dict[str, Any]:
    out = dict(row)
    out["erasure_id"] = uuid.UUID(str(row["erasure_id"]))
    out["state"] = DONE
    out["finished_at"] = at
    out["version"] = int(row["version"]) + 1  # a wait recorded since outranks it
    return out


async def run_released(org: str, namespace: str, *, stop_at: float | None = None) -> int:
    """Finish the waiting documents of `namespace` no active hold covers, a page at a time
    until `stop_at` (monotonic): run their erasure's steps, rebuild the document index
    once when any had vectors, mark the finished ones done, and delete the done rows past
    DONE_KEPT_DAYS. The rows made done. HoldsUnreadable when the holds cannot be read.
    A stopped pass marks done only the finished rows whose vectors no rebuild is owed
    for, and rebuilds or deletes nothing more before PassStopped."""
    load_runners()
    groups = await _free_groups(org, namespace)
    run = await _run_groups(org, namespace, groups, stop_at)
    finished = run.finished
    if run.stopped is not None:
        owed = run.indexed  # finished, but their vector copies wait for a rebuild
        await _mark_done(
            org,
            namespace,
            {st: [r for r in rs if _key(r) not in owed] for st, rs in finished.items()},
        )
        raise run.stopped
    if run.indexed:
        uris = [str(r["source_uri"]) for rs in finished.values() for r in rs]
        vectors_left = await _rebuild(org, namespace, uris)
        finished = {
            st: [r for r in rs if str(r["source_uri"]) not in vectors_left]
            for st, rs in finished.items()
        }
    made = await _mark_done(org, namespace, finished)
    await _delete_expired(org, namespace)
    return made


def _key(row: Mapping[str, Any]) -> tuple[str, str]:
    return str(row["erasure_id"]), str(row["source_uri"])


async def _free_groups(org: str, namespace: str) -> dict[tuple[str, str], list[dict[str, Any]]]:
    """The waiting rows of `namespace` no active hold covers, by (scope type, erasure id)."""
    held = await legal_holds.held_set(org, namespace)
    try:
        rows = await store.free_waiting_rows(org, namespace, WAITS_PER_PASS)
    except Exception as e:  # an unread hold state means every document is held
        raise HoldsUnreadable(type(e).__name__) from e
    groups: dict[tuple[str, str], list[dict[str, Any]]] = defaultdict(list)
    for r in rows:
        if not held.covers(str(r["source_name"]) or None, r["source_uri"]):
            groups[(str(r["scope_type"]), str(r["erasure_id"]))].append(r)
    return groups


@dataclass(slots=True)
class _Pass:
    """What a call's runners did: the rows they finished, by scope type; the keys of
    those whose runner asked for an index rebuild; the stop that ended the pass early."""

    finished: dict[str, list[dict[str, Any]]]
    indexed: set[tuple[str, str]]
    stopped: pass_context.PassStopped | None = None


async def _run_groups(
    org: str,
    namespace: str,
    groups: Mapping[tuple[str, str], list[dict[str, Any]]],
    stop_at: float | None,
) -> _Pass:
    """Each group's runner over its rows a page at a time."""
    run = _Pass(finished=defaultdict(list), indexed=set())
    unrun: set[str] = set()
    for (scope_type, erasure_id), group in groups.items():
        runner = RELEASE_RUNNERS.get(scope_type)
        if runner is None:
            if scope_type not in unrun:
                unrun.add(scope_type)
                log.info(
                    "hold waits: no release runner for %s erasures in %s; they wait",
                    log_value(scope_type),
                    log_value(namespace),
                )
            continue
        for i in range(0, len(group), RELEASE_PAGE):
            try:
                pass_context.check_stop()
            except pass_context.PassStopped as e:
                run.stopped = e
                return run
            if stop_at is not None and time.monotonic() >= stop_at:
                break
            page = group[i : i + RELEASE_PAGE]
            await _run_page(org, namespace, runner, erasure_id, page, run, scope_type)
    return run


async def _run_page(
    org: str,
    namespace: str,
    runner: ReleaseRunner,
    erasure_id: str,
    page: Sequence[dict[str, Any]],
    run: _Pass,
    scope_type: str,
) -> None:
    """Run `page` and add its finished rows to `run`. A page whose documents overflow one
    filter runs as two halves, down to one document."""
    try:
        attempt = await _attempt(org, namespace, runner, erasure_id, page)
    except FilterOverflow:
        if len(page) == 1:
            log.warning(
                "hold waits: a document of erasure %s in %s overflows one filter",
                erasure_id,
                log_value(namespace),
            )
            return
        half = len(page) // 2
        for part in (page[:half], page[half:]):
            await _run_page(org, namespace, runner, erasure_id, part, run, scope_type)
        return
    if attempt is None:
        return
    left, indexed = attempt
    done = [r for r in page if str(r["source_uri"]) not in left]
    run.finished[scope_type] += done
    if indexed:
        run.indexed |= {_key(r) for r in done}


async def _attempt(
    org: str,
    namespace: str,
    runner: ReleaseRunner,
    erasure_id: str,
    page: Sequence[Mapping[str, Any]],
) -> tuple[set[str], bool] | None:
    """One run of `page`: the documents its runner left and whether it asked for an
    index rebuild; None when the runner failed, which leaves every row waiting.
    FilterOverflow passes through."""
    due: set[str] = set()
    token = _INDEX_DUE.set(due)
    try:
        await runner.run(
            org, namespace, [str(r["source_uri"]) for r in page], erasure_id=erasure_id, rows=page
        )
        left: set[str] = set()
    except ReleaseLeft as e:
        left = set(e.left)
    except FilterOverflow:
        raise
    except Exception as e:  # noqa: BLE001 — one erasure's documents must not stop another's
        log.warning(
            "hold waits: erasure %s in %s not finished: %s",
            erasure_id,
            log_value(namespace),
            type(e).__name__,
        )
        return None
    finally:
        _INDEX_DUE.reset(token)
    return left, bool(due)


async def _mark_done(
    org: str, namespace: str, finished: Mapping[str, Sequence[Mapping[str, Any]]]
) -> int:
    """Write the finished rows done, audit them and call each scope type's finish hook."""
    at = _now()
    made = [r for rs in finished.values() for r in rs]
    await store.write([_done_row(r, at) for r in made])
    await _audit_finished(org, namespace, made)
    for scope_type, rs in finished.items():
        runner = RELEASE_RUNNERS.get(scope_type)
        if rs and runner is not None and runner.finished is not None:
            try:
                await runner.finished(org, sorted({str(r["erasure_id"]) for r in rs}))
            except Exception as e:  # noqa: BLE001 — the rows stay done; the hook runs again
                log.warning("hold waits: %s finish hook failed: %s", scope_type, type(e).__name__)
    return len(made)


async def _rebuild(org: str, namespace: str, uris: Sequence[str]) -> set[str]:
    """The namespace's one index rebuild of the call, then the released documents whose
    vectors are still stored: every one of them when the rebuild fails."""
    from server.erasure.app import saga_steps

    try:
        await saga_steps.rebuild_document_index(org, [namespace])
        left = await store.released_vectors_left(org, namespace, uris)
    except Exception as e:  # noqa: BLE001 — the documents stay waiting and run again
        log.warning(
            "hold waits: index rebuild of %s failed: %s", log_value(namespace), type(e).__name__
        )
        return set(uris)
    return {u for u, n in left.items() if n}


async def _delete_expired(org: str, namespace: str) -> None:
    try:
        done = await store.expired_done_keys(
            org, namespace, days=DONE_KEPT_DAYS, limit=_EXPIRED_PAGE
        )
        await store.delete_done(org, namespace, done)
    except Exception as e:  # noqa: BLE001 — the next call deletes them
        log.warning(
            "hold waits: done rows of %s not deleted: %s", log_value(namespace), type(e).__name__
        )
