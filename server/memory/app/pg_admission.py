"""Semantic admission under the Postgres authority: what a write's verdict was reached
against, and whether it still holds at its commit.

A verdict is reached in ClickHouse, outside any transaction, against what is
published there: an admission captures each scope's published watermark
(`capture`), and its commit, which every commit in the namespace advances past,
compares the generations inside the transaction. When they moved, the commits in
the gap are read from Postgres:

- `memory.set` adds them to the peer rows its verdict was reached against
  (`absorb`) and reaches it again on those rows, without reading its peers anew;
- `memory.bulk_set` commits when none of them is one of its verdicts' peers or can
  be a peer of any entry (`gap_is_clear`) and starts over otherwise.

A gap row is ruled out when it cannot count as a peer (`could_be_peer`), by its type,
its key, or a vector clearly farther than the check reaches, measured on this process's
copy of the vectors it committed or on ClickHouse's copy once the row is published; a
row near the reach is never ruled out on the local copy. A policy generation that moved
(a blacklist or access change) always sends the write back to its check.
"""

from __future__ import annotations

import asyncio
import functools
import logging
import math
import time
from collections.abc import Callable, Mapping, Sequence
from typing import Any, NamedTuple

from server.core import unconfirmed
from server.core.ch import shared_context
from server.core.error_summary import error_summary
from server.core.errors import LoomServerError
from server.core.single_flight import SingleFlight
from server.core.ttl_cache import TtlCache
from server.memory.store import embeddings, pg_memory, visibility
from server.memory.store.rows import IdentityKey, KeyInNamespace, identity_key, key_in_namespace
from server.settings import settings

log = logging.getLogger(__name__)

# A vector is read only for a commit that lands during another write's check, so one not put
# or read for this long is not missed when the bound drops it.
# not a setting: it defines what loom.cache.evictions counts for these vectors
_CHECK_S = 60.0
# The vectors this process's writes committed, by (key, version); the least recently read
# goes past the setting's bound.
_recent: TtlCache[tuple[*IdentityKey, int], list[float]] = TtlCache(
    math.inf,
    name="memory.admission_vectors",
    maxsize=lambda: settings.pg_admission_recent_vectors,
    fresh_s=_CHECK_S,
)
# Stored vectors are lower precision than these: a row this close to the reach is
# measured on ClickHouse's copy, as a fresh check would measure it.
_LOCAL_MARGIN = 0.02
# The confirm running for each (org, sorted namespaces or None) a search waits on.
_confirms: SingleFlight[tuple[str, tuple[str, ...] | None], list[unconfirmed.Stored]] = (
    SingleFlight()
)


class BatchEntry(NamedTuple):
    """A batch entry a gap is judged for."""

    memory_type: str
    memory_key: str
    vector: list[float]
    reach: float  # how far its conflict check reaches
    scope: tuple[str, ...]  # its `fact_scope.scope_key`


class ProjectionBehindError(LoomServerError):
    """503 — earlier commits in this namespace are not yet in ClickHouse, so a read of
    ClickHouse that must see every write the namespace committed would miss them. Retry
    after `retry_after_s`."""

    code = "PROJECTION_BEHIND"
    status_code = 503

    def __init__(self, message: str = "") -> None:
        super().__init__(message, retry_after_s=1)


class AdmissionBehindError(ProjectionBehindError):
    """The 503 a `memory.set` answers when the commits its check waits for (`capture`,
    `absorb`) did not reach ClickHouse before its admission deadline: a contention a write
    is held on, as `AdmissionDeadlineError` is."""

    def __init__(self, namespace: str) -> None:
        super().__init__(
            f"earlier writes to {namespace!r} did not reach search by this write's deadline"
        )


def restart_on_policy(moved: dict[tuple[str, str], int]) -> None:
    """A policy generation in `moved` (a blacklist or access change since the capture)
    restarts the write from its guards, against patterns read afresh: HeadMoved."""
    from server.memory.app.blacklist_guard import invalidate_cache

    if any(scope == "*" for _, scope in moved):
        invalidate_cache()
        raise pg_memory.HeadMoved()


def remember(key: IdentityKey, version: int, vector: list[float]) -> None:
    _recent.put((*key, int(version)), vector)


def _local_vector(row: dict[str, Any]) -> list[float] | None:
    return _recent.get((*identity_key(row), int(row["version"])))


def distances(vectors: list[list[float] | None], embedding: list[float]) -> list[float | None]:
    """Each vector's cosine distance from `embedding`; None for a missing one, 2.0 (out
    of any reach) for one of another width or with no norm."""
    import numpy as np

    out: list[float | None] = [None if v is None else 2.0 for v in vectors]
    q = np.asarray(embedding, dtype=np.float32)
    qn = float(np.linalg.norm(q))
    same = [i for i, v in enumerate(vectors) if v is not None and len(v) == len(q)]
    if not same or qn == 0.0:
        return out
    m = np.asarray([vectors[i] for i in same], dtype=np.float32)
    norms = np.linalg.norm(m, axis=1) * qn
    sims = (m @ q) / np.where(norms > 0, norms, 1.0)
    for i, sim, n in zip(same, sims.tolist(), norms.tolist(), strict=True):
        if n > 0:
            out[i] = 1.0 - float(sim)
    return out


async def wait_searchable(
    org: str,
    namespace: str,
    through: int,
    *,
    deadline: float | None = None,
    owed: int = pg_memory.SEARCHED,
    seqs: Sequence[int] | None = None,
) -> None:
    """Return once every revision at or below `through` (of `seqs` alone when given) has
    the `owed` targets (by default both search tables) in ClickHouse; ProjectionBehindError
    after LOOM_PG_PROJECTION_WAIT_MS, or at `deadline` (monotonic) when the caller shares
    one budget over several. A writer's lease is LOOM_PG_REQUEST_LEASE_SECONDS: past it,
    what a writer that stopped left unpublished is published here."""
    from server.memory.app.pg_delivery import deliver_namespace

    if deadline is None:
        deadline = time.monotonic() + settings.pg_projection_wait_ms / 1000
    pause = 0.005

    async def behind() -> bool:
        return await pg_memory.search_backlog(org, namespace, through, owed, seqs=seqs)

    while await behind():
        await deliver_namespace(org, namespace, seqs, deadline=deadline)
        if not await behind():
            return
        if time.monotonic() >= deadline:
            raise ProjectionBehindError(
                f"earlier writes to {namespace!r} have not reached search yet"
            )
        await asyncio.sleep(pause)
        pause = min(pause * 2, 0.05)


async def wait_confirmed(
    org: str,
    namespaces: Sequence[str] | None,
    marked: int,
    behind: Mapping[str, int],
    listing: unconfirmed.Listing,
    *,
    deadline: float,
) -> None:
    """Return once every replica shows the rows of the unconfirmed markers a search's
    barrier captured in these namespaces (all the org's when None; `unconfirmed.captured`):
    a self-managed replica may not show yet what another acknowledged. The wait confirms
    them itself, deleting what every replica shows (`visibility.settle`), as
    `wait_searchable` publishes what it waits for; searches of one scope share one confirm
    at a time, run outside the starter's best-effort block and scan slots
    (`shared_context`). At `deadline` (monotonic) it raises ProjectionBehindError. When the
    last confirm it saw end failed, the error names an unanswered replica and the wait logs
    one warning: a listed replica that is down holds every search of a namespace with
    markers until it answers or leaves the cluster."""
    scope = (org, None if namespaces is None else tuple(sorted(namespaces)))
    pause = 0.005
    failed: str | None = None
    while stored := await unconfirmed.captured(
        org, namespaces, marked, behind, visibility.SETTLE_ROWS
    ):
        settle = functools.partial(visibility.settle, stored, listing)
        try:
            async with asyncio.timeout(max(0.0, deadline - time.monotonic())) as budget:
                left = await _confirms.run(scope, settle, context=shared_context())
            failed = None
        except Exception as e:  # noqa: BLE001 — a failed or cut confirm keeps the markers
            left = stored
            # A deadline cut is lag: the confirm runs on for the searches that share it.
            if not budget.expired():
                failed = error_summary(e)
        if not left:
            continue
        if time.monotonic() >= deadline:
            if failed is not None:
                log.warning(
                    "pg_admission: the confirm of %d unconfirmed markers on the replicas "
                    "LOOM_CH_CLUSTER lists failed: %s",
                    len(stored),
                    failed,
                )
                raise ProjectionBehindError(
                    "earlier writes could not be confirmed: "
                    "a replica the cluster lists did not answer in time"
                )
            raise ProjectionBehindError("earlier writes are not on every replica yet")
        await asyncio.sleep(pause)
        pause = min(pause * 2, 0.05)


async def wait_key_published(
    org: str,
    namespace: str,
    key: KeyInNamespace,
    *,
    except_version: int | None = None,
    deadline: float | None = None,
) -> None:
    """Return once ClickHouse holds the memory row of every revision of `key` committed
    so far, other keys' revisions and its revisions at `except_version` aside
    (`wait_searchable`, `deadline` as there)."""
    owed = pg_memory.MEMORY_ROW
    behind = (await pg_memory.barrier(org, [namespace], owed)).behind
    if namespace not in behind:
        return
    through = behind[namespace]
    seqs = await pg_memory.owed_seqs(
        org, namespace, through, owed, key, except_version=except_version
    )
    if seqs:
        await wait_searchable(org, namespace, through, owed=owed, seqs=seqs, deadline=deadline)


async def capture(org: str, namespace: str, *, deadline: float) -> dict[tuple[str, str], int]:
    """The generations a `memory.set`'s check in (org, namespace) runs at: everything
    through them is in ClickHouse, and the commit checks what commits later. A watermark
    held far back (a writer that stopped before publishing) is first brought up to date,
    by the write's admission `deadline` (AdmissionBehindError past it)."""
    generations, current = await pg_memory.capture(org, namespace)
    try:
        return await catch_up(org, namespace, generations, current, deadline=deadline)
    except ProjectionBehindError:
        raise AdmissionBehindError(namespace) from None


async def catch_up(
    org: str,
    namespace: str,
    generations: dict[tuple[str, str], int],
    current: int,
    *,
    deadline: float | None = None,
) -> dict[tuple[str, str], int]:
    """`generations`, with the namespace's watermark brought up to date first when it is
    more than `pg_admission_gap_rows` behind `current`, too far for a commit to read its
    gap (`wait_searchable`, `deadline` as there)."""
    if current - generations[(org, namespace)] <= settings.pg_admission_gap_rows:
        return generations
    await wait_searchable(org, namespace, current, deadline=deadline)
    # Only the namespace's watermark moves: the policy stays the one the guards saw.
    fresh, _ = await pg_memory.capture(org, namespace)
    return {**generations, (org, namespace): fresh[(org, namespace)]}


async def _gap(
    captured: dict[tuple[str, str], int], moved: dict[tuple[str, str], int], org: str, ns: str
) -> tuple[int, list[dict[str, Any]]] | None:
    """(the generation the gap ends at, every row it committed), or None when a
    policy scope moved, the gap is too long to read or a payload of it was cleared. A
    seq missing from it was erased, or was an erasure's or a redaction's own advance:
    nothing of it is left to be a peer."""
    if set(moved) - {(org, ns)}:
        return None
    through, after = moved[(org, ns)], captured[(org, ns)]
    if through - after > settings.pg_admission_gap_rows:
        return None
    rows = await pg_memory.revisions_since(org, ns, after, through)
    return None if rows is None else (through, rows)


async def _measure(
    org: str,
    namespace: str,
    through: int,
    rows: list[dict[str, Any]],
    *,
    gap: list[dict[str, Any]],
    deadline: float,
) -> list[list[float] | None]:
    """The rows' vectors as ClickHouse stores them, the embedder's own model's, once it
    holds every revision of their keys in the `gap`: a revision that copies its key's
    content (an unpin, a status change) carries no search document of its own, so the
    vector is the earlier revision's. Other keys' revisions are not waited for.
    ProjectionBehindError when the write's admission `deadline` passes first."""
    from server.embedding import get_embedder

    keys = {key_in_namespace(r) for r in rows}
    seqs = [int(g["seq"]) for g in gap if key_in_namespace(g) in keys]
    await wait_searchable(org, namespace, through, seqs=seqs, deadline=deadline)
    stored = await embeddings.live_vectors(
        org, namespace, list(keys), model=get_embedder().model_name
    )
    return [stored.get(key_in_namespace(r)) for r in rows]


def set_gap_check(
    *,
    memory_type: str,
    memory_key: str,
    embedding: list[float],
    reach: float,
    peer_ids: set[str],
    user_id: str,
    write_scope: tuple[str, ...],
) -> Callable[[list[dict[str, Any]]], bool]:
    """For `memory.set`'s commit (`Admission.gap_check`): a gap clears when no row of it
    is one of the verdict's peers, and every row that could be one (it counts as a
    peer, of the write's scope key, same type, another key, not the key a move renames)
    is out of reach on this process's copy."""
    from server.memory.app.conflicts import _own_keys, could_be_peer

    own = set(_own_keys(memory_key).values())

    def check(rows: list[dict[str, Any]]) -> bool:
        if any(str(r["memory_id"]) in peer_ids for r in rows):
            return False
        near = [
            r
            for r in rows
            if r["memory_type"] == memory_type
            and r["memory_key"] not in own
            and could_be_peer(r, user_id, write_scope)
        ]
        return all(
            d is not None and d > reach + _LOCAL_MARGIN
            for d in distances([_local_vector(r) for r in near], embedding)
        )

    return check


def batch_gap_check(
    entries: list[BatchEntry], *, peer_ids: set[str], user_id: str
) -> Callable[[list[dict[str, Any]]], bool]:
    """For a batch's commit, `set_gap_check`'s rule for each entry: a gap clears when no
    row of it is one of the verdicts' peers (`peer_ids`), and every row that could be
    one of an entry's (`_peer_pairs`) is out of that entry's reach on this process's
    copy."""

    def check(rows: list[dict[str, Any]]) -> bool:
        if any(str(r["memory_id"]) in peer_ids for r in rows):
            return False
        near, pairs = _peer_pairs(rows, entries, user_id)
        return _clear([_local_vector(r) for r in near], pairs, entries)

    return check


async def absorb(
    *,
    captured: dict[tuple[str, str], int],
    moved: dict[tuple[str, str], int],
    org: str,
    namespace: str,
    memory_type: str,
    memory_key: str,
    embedding: list[float],
    max_distance: float,
    peers: list[dict[str, Any]],
    user_id: str,
    write_scope: tuple[str, ...],
    deadline: float,
) -> tuple[dict[tuple[str, str], int], list[dict[str, Any]]] | None:
    """The generations and peer rows a `memory.set` verdict is reached again at: each
    key the gap committed replaces what `peers` held for it, and joins them when it is
    a peer (same type, another key, not the key a move renames, within `max_distance`
    on ClickHouse's copy). None when the write must read its peers anew: a policy
    change, a long gap, or a peer dropped from a full list (a farther row may take its
    place). A gap revision of a key to measure still unpublished at the write's
    admission `deadline` raises AdmissionBehindError."""
    from server.memory.app.conflicts import _own_keys, could_be_peer, peer_row, trim_peers
    from server.memory.store.conflict_candidates import PEER_LIMIT

    own = set(_own_keys(memory_key).values())
    gap = await _gap(captured, moved, org, namespace)
    if gap is None:
        return None
    through, rows = gap
    newest: dict[KeyInNamespace, dict[str, Any]] = {}
    for r in rows:
        ident = key_in_namespace(r)
        if ident not in newest or int(r["version"]) >= int(newest[ident]["version"]):
            newest[ident] = r
    # Every peer the gap wrote is replaced by its newest row, a delete, a retirement or
    # an unpin included; only a row that is still a peer joins again.
    kept = [p for p in peers if key_in_namespace(p) not in newest]
    if len(peers) >= PEER_LIMIT and len(kept) < len(peers):
        return None
    candidates = [
        r
        for r in newest.values()
        if r["memory_type"] == memory_type
        and r["memory_key"] not in own
        and could_be_peer(r, user_id, write_scope)
    ]
    local = distances([_local_vector(r) for r in candidates], embedding)
    candidates = [
        r
        for r, d in zip(candidates, local, strict=True)
        if d is None or d <= max_distance + _LOCAL_MARGIN
    ]
    if candidates:
        try:
            measured = await _measure(
                org, namespace, through, candidates, gap=rows, deadline=deadline
            )
        except ProjectionBehindError:
            raise AdmissionBehindError(namespace) from None
        stored = distances(measured, embedding)
        for r, d in zip(candidates, stored, strict=True):
            if d is None:
                return None  # published, yet no vector: read the peers anew
            if d <= max_distance:
                kept.append({**peer_row(r), "dist": d})
    return {**captured, (org, namespace): through}, trim_peers(kept, user_id, write_scope)


async def gap_is_clear(
    *,
    captured: dict[tuple[str, str], int],
    moved: dict[tuple[str, str], int],
    org: str,
    namespace: str,
    entries: list[BatchEntry],
    peer_ids: set[str],
    user_id: str,
    deadline: float,
) -> dict[tuple[str, str], int] | None:
    """For a batch: the generations to commit at when no row of the gap is one of the
    verdicts' peers (`peer_ids`) and none that could be one is within an entry's reach,
    measured on ClickHouse's copy where this process's has none (ProjectionBehindError
    when a gap revision of a key to measure is still unpublished at the batch's
    `deadline`, `_measure`); else None and the batch starts over. A delete or a
    retirement of a memory no verdict read clears, as for `memory.set`."""
    gap = await _gap(captured, moved, org, namespace)
    if gap is None:
        return None
    through, rows = gap
    if any(str(r["memory_id"]) in peer_ids for r in rows):
        return None
    near, pairs = _peer_pairs(rows, entries, user_id)
    if not _clear([_local_vector(r) for r in near], pairs, entries):
        measured = await _measure(org, namespace, through, near, gap=rows, deadline=deadline)
        if not _clear(measured, pairs, entries):
            return None
    return {**captured, (org, namespace): through}


def _peer_pairs(
    rows: list[dict[str, Any]], entries: list[BatchEntry], user_id: str
) -> tuple[list[dict[str, Any]], list[tuple[int, int]]]:
    """The gap rows that could be a peer of some entry, and for each, an (index in that
    list, entry index) pair per entry it could be a peer of: a row of the entry's type and
    another key that its verdict counts as a peer for `user_id` in the entry's scope
    (`could_be_peer`)."""
    from server.memory.app.conflicts import could_be_peer

    scopes = {e.scope for e in entries}
    near: list[dict[str, Any]] = []
    pairs: list[tuple[int, int]] = []
    for r in rows:
        peer_in = {s for s in scopes if could_be_peer(r, user_id, s)}
        paired = [
            j
            for j, e in enumerate(entries)
            if r["memory_type"] == e.memory_type
            and r["memory_key"] != e.memory_key
            and e.scope in peer_in
        ]
        if paired:
            pairs.extend((len(near), j) for j in paired)
            near.append(r)
    return near, pairs


def _clear(
    vectors: list[list[float] | None], pairs: list[tuple[int, int]], entries: list[BatchEntry]
) -> bool:
    """Whether each (row, entry) pair (`_peer_pairs`) is out of the entry's reach by the
    margin, `vectors` holding the rows'; a row with no vector to measure is not. One
    matrix product for the whole gap."""
    if not pairs:
        return True
    width = len(entries[0].vector)
    if any(len(e.vector) != width for e in entries):
        return False
    if any(v is None or len(v) != width for v in vectors):
        return False
    import numpy as np

    m = _unit(np.asarray(vectors, dtype=np.float32))
    e = _unit(np.asarray([x.vector for x in entries], dtype=np.float32))
    dist = 1.0 - m @ e.T
    reach = np.asarray([x.reach for x in entries], dtype=np.float32) + _LOCAL_MARGIN
    return all(dist[i, j] > reach[j] for i, j in pairs)


def _unit(m: Any) -> Any:
    import numpy as np

    norms = np.linalg.norm(m, axis=1, keepdims=True)
    return m / np.where(norms > 0, norms, 1.0)
