"""A namespace's vector index: its state slots, the build's values and the bounds a
search and the build agree on, whatever table the index copies.

A state table holds at most one row per namespace and slot. Each slot has one kind of
writer, so no writer overwrites another's fact:

- `method`: the namespace's vector search method, `brute_force` or `hnsw`.
- `reset`: a request to build the index again from an empty partition; its `detail`
  holds the reason.
- `build`: what the index build did: `building`, `ready`, `failed` or `off`. Its
  `detail` names the reset, the model and the width the build is of, holds the walk's
  cursor, the counts of its last checks and the sampled keys a cut recall check has
  still to search, and `fill_started_at`, when its last fill statement started, by
  ClickHouse's clock. The row is written again each time the
  build is verified, so its `written_at` says when the index was last known whole.
- `purge`: a request to drop vector copies whose source rows a writer deleted, which
  the build's next audit answers by building the index again (both indexes: the
  document purge writes it too).
- `purge_due`: a windowed request to drop vector copies whose source rows an automatic
  purge deleted, answered by the first audit after its `due_at`, which its `detail`
  holds: automatic purges of a namespace share one rebuild a window.
- `size`: the source rows a namespace's exact scans read, as the selection of the
  namespaces to index last counted them (the memory index only).

`written_at` is the row's version: the newest row of a slot wins. A reset takes the
later of the clock of the ClickHouse replica that runs its insert and one millisecond
after the slot's newest row, so the resets of a namespace order as they were written
whatever the replicas' clocks, where the statement's sequentially consistent read sees
every acknowledged insert (ClickHouse Cloud and a single server). Rows of two slots
written on two replicas order by those replicas' clocks. Under the Postgres authority
the document index's state is one Postgres row per slot, whose version Postgres decides
under the row's lock (`pg_state`); the functions at the end of this module compute from
its rows what ClickHouse's statements compute in SQL.

Pure: no I/O.
"""

from __future__ import annotations

import json
import re
from collections.abc import Callable, Hashable, Iterable, Mapping
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from typing import Any, Final, NamedTuple


@dataclass(frozen=True)
class IndexSpec:
    """The names one plane's index goes by, and its cap setting, which core reads
    through the spec at call time, as a LIVE setting is read."""

    # The index table and the state table, each `loom.`-qualified.
    index_table: str
    state_table: str
    # The migration that creates the state table. A build that reports it writes an
    # index row with every source row of a namespace whose method is `hnsw` and runs
    # the erasure step that resets the index.
    migration: int
    # The worker that builds the index, as its registry row names it.
    worker: str
    # The namespaces of one org that may hold an index (0 turns the index off for the
    # deployment).
    cap: Callable[[], int]

    @property
    def index_name(self) -> str:
        """The index table without its database, as `system` tables name it."""
        return self.index_table.removeprefix("loom.")

    @property
    def actor(self) -> str:
        """The actor of the rows the build writes."""
        return "process:" + self.worker.replace("_", "-")


METHOD: Final = "method"
RESET: Final = "reset"
BUILD: Final = "build"
PURGE: Final = "purge"
PURGE_DUE: Final = "purge_due"
SIZE: Final = "size"
SLOTS: Final = (METHOD, RESET, BUILD, PURGE, PURGE_DUE, SIZE)
# How long the first windowed purge request of a namespace waits before the audit
# rebuilds: every automatic purge of the window shares that one rebuild. The window, an
# audit period and a rebuild stay inside the 24 hours a privacy removal's copies may
# outlive it.
# not a setting: bound by those 24 hours
PURGE_WINDOW_SECONDS: Final = 43_200
# The latest an automatic purge's window closes after its removal: the 24 hours less an
# audit period and a rebuild. The document purge worker and the decision cascade pass
# the removal's time plus this as `due_by`.
# not a setting: derived from that bound
PURGE_DUE_BY: Final = timedelta(hours=22)

BRUTE_FORCE: Final = "brute_force"
HNSW: Final = "hnsw"

# What a `build` row says.
BUILDING: Final = "building"
READY: Final = "ready"
FAILED: Final = "failed"
OFF: Final = "off"
# Why a build failed, in its `detail`.
CACHE_TOO_SMALL: Final = "cache_too_small"
RECALL_CHECK_FAILED: Final = "recall_check_failed"
# Where a `building` build is, in its `detail`: waiting to drop the partitions, copying
# the namespace's rows, copying what a write left out, waiting for the graphs.
PHASE_DROP: Final = "drop"
PHASE_FILL: Final = "fill"
PHASE_CATCH_UP: Final = "catch_up"
PHASE_SETTLE: Final = "settle"

# Why an index is built again.
RESET_ERASURE: Final = "erasure"
RESET_REEMBED: Final = "reembed"
# The method was set to `hnsw`, or set again on a failed build.
RESET_SET: Final = "set"
# Why a build began again without a reset, as the build counts it: its dead rows
# passed the plane's bound, a purge request came after its start, or the build row it
# found names another model or width or is older than a process below the migration.
BEGAN_WORN: Final = "worn"
BEGAN_PURGE: Final = "purge"
BEGAN_STALE: Final = "stale"
# An erasure's reset says whether its partition drop is still to come, so a saga that
# stopped between the drop and its second reset writes that reset when it resumes.
DROP_PENDING: Final = "pending"
DROP_DONE: Final = "done"

# How long a process serves the state it read. An index is whole only once this
# period and a write's time limit have passed since its method row changed.
# not a setting: the wait before an index is called whole is derived from it.
STATE_CACHE_SECONDS: Final = 30.0
# How long after its start a fill statement of the index build can still commit. A drop
# that must not be followed by what such a statement read waits this long from the fill
# start. The statement itself is stopped sooner than this, by a margin the store names.
# not a setting: the fill statement and every wait before a drop share it.
FILL_TIME_LIMIT_SECONDS: Final = 120
# The key of a `build` row's `detail` that holds the start of its last fill statement.
FILL_STARTED_AT: Final = "fill_started_at"
# The other times a `build` row's `detail` holds, each ClickHouse's clock when the row
# that set it was written: when the build began, when it dropped the partitions, when
# it was first ready and when its last audit ended.
STARTED_AT: Final = "started_at"
DROPPED_AT: Final = "dropped_at"
READY_AT: Final = "ready_at"
AUDITED_AT: Final = "audited_at"
BUILD_TIMES: Final = (STARTED_AT, DROPPED_AT, READY_AT, AUDITED_AT)

# Provisional, until a measurement on a corpus of production size pins them.
# The rows a candidate read may fetch at full precision before a search scans instead.
# not a setting: the build and the search must agree on it.
RESCORING_BOUND_ROWS: Final = 40_000
# The recall@10 a build must reach on the namespace's own vectors, against the exact scan.
RECALL_FLOOR: Final = 0.97

# What a candidate read asks for at the default page, and the candidate list the graph
# keeps while it is searched.
CANDIDATE_COUNT: Final = 160
SEARCH_CANDIDATE_LIST: Final = 256
# The rows ClickHouse reads at full precision from a part with a graph: sixteen for
# each candidate, the granule a candidate's row is in.
# not a setting: the table's granule and the candidate count give it.
RESCORED_ROWS_PER_GRAPH: Final = 16 * CANDIDATE_COUNT
# How many stored vectors the recall check searches, and how many neighbours of each.
RECALL_SAMPLE_VECTORS: Final = 30
RECALL_NEIGHBOURS: Final = 10
# A search trusts a `ready` row this long after it was written.
# not a setting: the build and the search must agree on it.
STAMP_FRESH_SECONDS: Final = 600
# How often a ready index is compared with the namespace's live source rows.
# not a setting: it is the longest a live row stays out of an index.
AUDIT_SECONDS: Final = 3600
# The share of ClickHouse's vector index cache the graphs of the ready indexes may fill.
INDEX_CACHE_SHARE: Final = 0.8
# The time limit of the candidate read that verifies a ready index. It is longer than a
# search's: the read loads the graph on the replica it reaches.
# not a setting: the build's reads of the graph share it.
VERIFY_READ_SECONDS: Final = 60

# What a search reads through an index. Its candidate read asks for this many rows for
# each row of the page, and at least the floor.
CANDIDATES_PER_ROW: Final = 8
CANDIDATE_FLOOR: Final = 60
# Above this many candidates ClickHouse scans the partition and does not say so.
CANDIDATE_CEILING: Final = 1000
# The time limit of a search's candidate read.
# not a setting: a search that passes it is answered by the scan.
SEARCH_READ_SECONDS: Final = 1
# How long after a state row stops vouching for an index a search may still read it:
# the search's state can be one cache period old, and its candidate read runs its time
# limit. A drop of partitions a search may trust waits this long after that row.
# not a setting: the two bounds it is derived from give it.
SEARCH_HOLD_SECONDS: Final = STATE_CACHE_SECONDS + SEARCH_READ_SECONDS
# How long a process ranks a namespace by brute force after a read of its index failed.
# not a setting: it bounds the searches a broken index slows.
INDEX_SKIP_SECONDS: Final = 30.0

# Why a search ranked a namespace whose method is `hnsw` by brute force. The build is
# not ready, or is of another reset, model or width.
SKIP_BUILDING: Final = "building"
# The indexes' parts hold too many rows to rescore for the request's candidates.
SKIP_MERGING: Final = "merging"
# The request narrows the rows or a source of the namespace is withheld, the request
# asks for more rows than a candidate read returns, or it asks for brute force.
SKIP_FILTERED: Final = "filtered"
SKIP_PAGE_SIZE: Final = "page_size"
SKIP_REQUESTED: Final = "requested"
# No `ready` row vouches for the index: its stamp is stale or older than the beat of a
# process below the migration, or the state or the fleet could not be read.
SKIP_UNVERIFIED: Final = "unverified"
# A read of the index failed, passed its time limit or returned a short page.
SKIP_FAILED: Final = "failed"
SKIP_REASONS: Final = (
    SKIP_BUILDING,
    SKIP_MERGING,
    SKIP_FILTERED,
    SKIP_PAGE_SIZE,
    SKIP_REQUESTED,
    SKIP_UNVERIFIED,
    SKIP_FAILED,
)
# The reasons an answer names in `degraded`: the others are how the method works.
NOTED_SKIPS: Final = frozenset({SKIP_UNVERIFIED, SKIP_FAILED})

# A pending window that closes this little after a request's `due_by` counts as no
# later: two hosts' clocks never write a row a call.
# not a setting: a bound on the clock difference between hosts
_DUE_SKEW_MS: Final = 60_000

# What a walk counts of the index rows of a range: how many, their distinct keys, and
# the dead rows among them, whose source row is no longer live.
COUNT_NAMES: Final = ("n", "keys", "dead")


class IndexState(NamedTuple):
    """What the state table holds for one namespace, as the index build reads it: the
    newest row of each slot, with every age computed by ClickHouse from its own clock.
    A slot with no row reads as its empty value."""

    org: str
    namespace: str
    method: str
    method_age_ms: int
    # The version of the newest reset, in milliseconds; 0 with none.
    reset: int
    # That reset is an erasure's whose partition drop is still to come.
    reset_pending: bool
    build: str
    build_age_ms: int
    detail: dict[str, Any]
    # Milliseconds since each of BUILD_TIMES the build row holds.
    ages_ms: dict[str, int]
    # When the build row was written, by ClickHouse's clock; None with no build row.
    build_written_at: datetime | None = None
    # The newest reset's reason, '' with none.
    reset_reason: str = ""
    # Milliseconds since the newest purge request; None with none.
    purge_age_ms: int | None = None
    # Milliseconds since the newest windowed purge request; None with none.
    purge_due_age_ms: int | None = None
    # Milliseconds since that request's `due_at`, on ClickHouse's clock: negative while
    # its window is open; None when it holds none that reads.
    purge_due_past_ms: int | None = None

    def _since_start(self, age_ms: int | None) -> bool:
        started = self.ages_ms.get(STARTED_AT)
        return age_ms is not None and (started is None or age_ms < started)

    def purged_since_start(self) -> bool:
        """Whether a purge request came after the build began: the index may hold a
        copy of a vector its source row no longer has."""
        return self._since_start(self.purge_age_ms)

    def purge_due_since_start(self) -> bool:
        """Whether a windowed purge request came after the build began and its window
        closed; a `due_at` that does not read counts as closed."""
        if not self._since_start(self.purge_due_age_ms):
            return False
        return self.purge_due_past_ms is None or self.purge_due_past_ms >= 0

    def purge_pending(self) -> bool:
        """Whether a purge or a windowed purge request came after the build began: a
        rebuild to come already answers a later windowed request."""
        return self.purged_since_start() or self._since_start(self.purge_due_age_ms)

    def purge_due_by(self, due_by_ms: int) -> bool:
        """Whether a windowed request after the build's start closes no later than
        `due_by_ms` from now (within a minute, for the hosts' clocks)."""
        if not self._since_start(self.purge_due_age_ms) or self.purge_due_past_ms is None:
            return False
        return -self.purge_due_past_ms <= due_by_ms + _DUE_SKEW_MS

    def names(self, *, model: str, width: int) -> bool:
        """Whether the build row is of the newest reset, this model and this width."""
        d = self.detail
        return (d.get("reset"), d.get("model"), d.get("width")) == (self.reset, model, width)

    def fresh(self, *, later_ms: int = 0) -> bool:
        """Whether the build row is one a search still trusts, `later_ms` after the
        state was read: it was written in the last ten minutes."""
        return self.build_age_ms + later_ms <= STAMP_FRESH_SECONDS * 1000

    def refusal(self, *, model: str, width: int, below_age_ms: int, later_ms: int = 0) -> str:
        """Why a search of `model` at `width` may not read the index, `later_ms` after
        the state was read; '' when it may. `below_age_ms` is the age, at that read, of
        the newest beat of a process below the migration. A search reads an index whose
        method is `hnsw` and whose `ready` row names the newest reset, the model and
        the width, with no erasure's drop to come, and was written in the last ten
        minutes and after that beat."""
        if (
            self.method != HNSW
            or self.build != READY
            or self.reset_pending
            or not self.names(model=model, width=width)
        ):
            return SKIP_BUILDING
        if not self.fresh(later_ms=later_ms) or self.build_age_ms >= below_age_ms:
            return SKIP_UNVERIFIED
        return ""

    def rescored_rows(self) -> int:
        """The rows a candidate read of `CANDIDATE_COUNT` candidates fetches at full
        precision, as the build last recorded them; the bound itself where the row
        holds no count, so a search of it scans."""
        estimate = self.detail.get("estimate")
        if isinstance(estimate, int) and not isinstance(estimate, bool) and estimate >= 0:
            return estimate
        return RESCORING_BOUND_ROWS

    def counted_rows(self) -> int:
        """The index rows the build counted when it last wrote the row; 0 where the
        row holds no count. The index table loses rows only by a partition drop, so an
        index that returns fewer is not the one the row vouches for."""
        rows = self.detail.get("rows")
        return rows if isinstance(rows, int) and not isinstance(rows, bool) and rows > 0 else 0


def index_state(row: Mapping[str, Any]) -> IndexState:
    """One row of the build's state read as an `IndexState`. A `detail` that is not a
    JSON object reads as empty, so its build names no reset and is built again."""
    try:
        detail = json.loads(row.get("build_detail") or "{}")
    except ValueError:
        detail = {}
    return IndexState(
        org=str(row["org"]),
        namespace=str(row["namespace"]),
        method=str(row.get("method") or ""),
        method_age_ms=int(row.get("method_age_ms") or 0),
        reset=int(row.get("reset") or 0),
        reset_pending=bool(row.get("reset_pending")),
        build=str(row.get("build") or ""),
        build_age_ms=int(row.get("build_age_ms") or 0),
        detail=detail if isinstance(detail, dict) else {},
        ages_ms={
            key: int(row[f"{key}_age_ms"])
            for key in BUILD_TIMES
            if row.get(f"{key}_age_ms") is not None
        },
        build_written_at=row.get("build_written_at") if row.get("build") else None,
        reset_reason=str(row.get("reset_reason") or ""),
        purge_age_ms=_ms(row.get("purge_age_ms")),
        purge_due_age_ms=_ms(row.get("purge_due_age_ms")),
        purge_due_past_ms=_ms(row.get("purge_due_past_ms")),
    )


def _ms(value: Any) -> int | None:
    return None if value is None else int(value)


def kept_sample[K: Hashable](
    held: object, parse_key: Callable[[Any], K]
) -> tuple[list[K], int, int]:
    """What a recall check that a pass cut kept in the `build` row's `detail`: the
    sampled keys it has still to search, each read back by `parse_key`, and how many
    exact neighbours the ones it searched found and had. No key and no count when the
    row holds none, or a value that is not one: the check then starts with a new
    sample."""
    if not isinstance(held, dict):
        return [], 0, 0
    try:
        left = [parse_key(key) for key in held["left"]]
        return left, int(held["hits"]), int(held["wanted"])
    except (KeyError, TypeError, ValueError):
        return [], 0, 0


def neighbours_found(found: Mapping[Any, float], exact: Mapping[Any, float]) -> tuple[int, int]:
    """How many of one vector's exact neighbours the index returned, and how many
    exact neighbours it has: `found` and `exact` map row keys to their distance from
    the vector. An exact neighbour nearer than the farthest of them is found by its
    key. The rows at that farthest distance tie for the places left (one text under
    many keys), and of more of them than a read has candidates the graph returns
    some and the exact scan names others: any other found key that is no farther than
    that distance takes one of those places."""
    if not exact:
        return 0, 0
    edge = max(exact.values())
    nearer = {key for key, distance in exact.items() if distance < edge}
    tied = sum(
        key in exact or distance <= edge for key, distance in found.items() if key not in nearer
    )
    return len(nearer & found.keys()) + min(len(exact) - len(nearer), tied), len(exact)


def candidate_count(limit: int) -> int:
    """The candidates a search of `limit` rows asks the index for."""
    return max(CANDIDATE_FLOOR, CANDIDATES_PER_ROW * limit)


def rescored_by(estimate: int, candidates: int) -> float:
    """The rows a read of `candidates` candidates fetches at full precision, at most,
    from indexes whose builds recorded `estimate` for `CANDIDATE_COUNT` candidates.
    ClickHouse rescores a granule for each candidate, so the figure grows with the
    count: exact for a part whose graph caps it, high for a part with no graph or with
    fewer rows, which the estimate already counts in full."""
    return estimate * max(1.0, candidates / CANDIDATE_COUNT)


def drop_to_come(rows: Iterable[Mapping[str, Any]], namespace: str) -> bool:
    """Whether the index build has still to drop the partitions of a namespace whose
    method was turned off, from an org's state rows: a `method` row that is not `hnsw`
    and no `build` row that says `off`. A search may read such an index for
    `SEARCH_HOLD_SECONDS` after the method row, and the build drops it later than
    that."""
    held = {r.get("slot"): r.get("value") for r in rows if r.get("namespace") == namespace}
    return held.get(METHOD) not in (None, HNSW) and held.get(BUILD) != OFF


def recall(hits: int, wanted: int) -> float:
    """The share of the exact neighbours the index returned, over every sampled vector.
    1.0 when the exact scans returned nothing: an index of no row, or of one, has
    nothing to miss."""
    return hits / wanted if wanted else 1.0


def indexed_namespaces(rows: Iterable[Mapping[str, Any]]) -> frozenset[str]:
    """The namespaces whose `method` row says `hnsw`, from an org's state rows (the
    newest row of each slot, as a `FINAL` read returns them)."""
    return frozenset(
        str(r["namespace"]) for r in rows if r.get("slot") == METHOD and r.get("value") == HNSW
    )


def build_targets(rows: Iterable[Mapping[str, Any]]) -> dict[str, tuple[str, int]]:
    """The model and width a write copies into each namespace's index, from an org's
    state rows: the namespaces whose `method` row says `hnsw` and whose `build` row names
    a model and a width. A namespace with no such build row yet takes no index row: the
    build's walk copies what was written before it."""
    method: dict[str, str] = {}
    built: dict[str, tuple[str, int]] = {}
    for r in rows:
        namespace, slot = str(r.get("namespace")), r.get("slot")
        if slot == METHOD:
            method[namespace] = str(r.get("value") or "")
        elif slot == BUILD:
            try:
                detail = json.loads(r.get("detail") or "{}")
            except ValueError:
                continue
            if not isinstance(detail, dict):
                continue
            model, width = detail.get("model"), detail.get("width")
            if isinstance(model, str) and model and type(width) is int and width > 0:
                built[namespace] = (model, width)
    return {ns: target for ns, target in built.items() if method.get(ns) == HNSW}


# --- The state as Postgres holds it ---
#
# A raw row is one slot of one namespace: `org`, `namespace`, `slot`, `value`, `detail` (the
# parsed JSON) and `written_ms`, its version in epoch milliseconds. `now_ms` is Postgres's
# clock when the read ran. Each function answers as ClickHouse's statement on the same rows
# does, so every decision on the state stays the code above.

EPOCH: Final = datetime(1970, 1, 1, tzinfo=UTC)
# The detail of an erasure's reset whose partition drop is still to come.
PENDING_DETAIL: Final = {"reason": RESET_ERASURE, "drop": DROP_PENDING}
# A number as ClickHouse's JSONExtractUInt reads one from a string.
_NUMBER = re.compile(r"[0-9]+(?:\.[0-9]*)?(?:[eE][+-]?[0-9]+)?")
_UINT64_END = 2**64


def json_text(detail: Any, key: str) -> str:
    """The string a detail holds under `key`; '' for anything else. Writers store only
    strings under the keys read this way; ClickHouse's JSONExtractString would read
    another value as its JSON text."""
    val = detail.get(key) if isinstance(detail, dict) else None
    return val if isinstance(val, str) else ""


def reset_pending(detail: Any) -> bool:
    """Whether a reset's detail is an erasure's whose partition drop is still to come."""
    return all(json_text(detail, key) == want for key, want in PENDING_DETAIL.items())


def stamp_ms(val: Any) -> int | None:
    """A time a writer stamped in a detail (`YYYY-MM-DD HH:MM:SS.mmm`, UTC) in epoch
    milliseconds; None for a value that is no such time, as ClickHouse's
    parseDateTime64BestEffortOrNull leaves it."""
    if not isinstance(val, str):
        return None
    try:
        at = datetime.fromisoformat(val)
    except ValueError:
        return None
    if at.tzinfo is None:
        at = at.replace(tzinfo=UTC)
    return (at - EPOCH) // timedelta(milliseconds=1)


def stamp_age_ms(detail: Any, key: str, now_ms: int) -> int | None:
    """Milliseconds since the time a detail holds under `key`; None with none that
    parses."""
    at = stamp_ms(detail.get(key) if isinstance(detail, dict) else None)
    return None if at is None else now_ms - at


def written_at(written_ms: int) -> datetime:
    """A row's version as a time, exactly."""
    return EPOCH + timedelta(milliseconds=written_ms)


def build_rows(rows: Iterable[Mapping[str, Any]], now_ms: int) -> list[dict[str, Any]]:
    """The build's state read, one dict per namespace in the order of `rows`, with the
    columns ClickHouse's statement gives (`index_state` reads either): each slot's value,
    the reset's version, whether it is a pending erasure's and its reason, the build
    row's detail and time, and every age by `now_ms`. A slot with no row reads as
    ClickHouse's empty value. No purge is read: only the memory index requests one, and
    its state stays in ClickHouse."""
    out: dict[tuple[str, str], dict[str, Any]] = {}
    for r in rows:
        key = (str(r["org"]), str(r["namespace"]))
        row = out.get(key)
        if row is None:
            row = out[key] = {
                "org": key[0],
                "namespace": key[1],
                "method": "",
                "method_age_ms": 0,
                "reset": 0,
                "reset_pending": False,
                "build": "",
                "build_detail": "",
                "build_age_ms": 0,
                "build_written_at": None,
                "reset_reason": "",
                "purge_age_ms": None,
                **{f"{t}_age_ms": None for t in BUILD_TIMES},
            }
        slot, detail, ms = r["slot"], r["detail"], int(r["written_ms"])
        if slot == METHOD:
            row.update(method=str(r["value"]), method_age_ms=now_ms - ms)
        elif slot == RESET:
            row.update(
                reset=ms,
                reset_pending=reset_pending(detail),
                reset_reason=json_text(detail, "reason"),
            )
        elif slot == BUILD:
            row.update(
                build=str(r["value"]),
                build_detail=json.dumps(detail),
                build_age_ms=now_ms - ms,
                build_written_at=written_at(ms),
            )
            row.update({f"{t}_age_ms": stamp_age_ms(detail, t, now_ms) for t in BUILD_TIMES})
    return list(out.values())


def fill_wait_ms(stamps: Iterable[Any], now_ms: int, limit_s: int) -> int:
    """What is left of `limit_s` since the newest fill start, in milliseconds: `stamps`
    are the values the rows that hold `FILL_STARTED_AT` hold under it. One that is no
    time waits the whole limit; 0 with none."""
    limit_ms = limit_s * 1000
    waits = []
    for val in stamps:
        at = stamp_ms(val)
        waits.append(limit_ms if at is None else min(limit_ms, max(0, limit_ms - (now_ms - at))))
    return max(waits, default=0)


def graph_bytes(val: Any) -> int:
    """The graph bytes a build row's detail holds, as ClickHouse's JSONExtractUInt reads
    them: a number, or a string that is one, without its fraction; 0 for anything else,
    a negative number or one past an unsigned 64-bit integer."""
    if isinstance(val, str) and _NUMBER.fullmatch(val):
        val = Decimal(val)
    if isinstance(val, bool) or not isinstance(val, (int, float, Decimal)):
        return 0
    if not isinstance(val, int) and not val < _UINT64_END:
        return 0  # past the range, or not a number
    n = int(val)
    return n if 0 <= n < _UINT64_END else 0
