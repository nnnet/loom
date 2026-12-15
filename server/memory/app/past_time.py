"""A read of memory at a past record time or about a world time.

`read_keys` answers a set of keys of one namespace from their version history
(`server.memory.store.past_time`) with the rule every read of the past applies
(`server.memory.domain.past_time.decide`), and states what the answer covers. Four checks
keep content that is gone from coming back: the head check (`head_verdict`: a key with
no head, an erasure stamped on the head in place, a retention window that has passed,
a `high` key past its expiry) with the window's test of each version (`aged_out`),
the erasure fence (an erasure still running, or just finished), the refusal probe (a
text its writer deleted) and the label check (a key that is `high` in any version is
`high` in every one). `memory.history` applies the same checks to the versions it
lists (`history_guard`). `read_scope` answers one page of a namespace's keys the same
way: one statement names the page's keys in key order, and the keys are then read as
`read_keys` reads them, under the caller-shaped row limit, so a scope too large to read
is refused before it is read. A key those checks drop takes no place on a page: the
page is the one a scope that never held the key answers with.

With ClickHouse alone, a read that serves a key under the identity asked sends three
statements: the versions, the bounds with the heads and the namespace's directory row,
and the erasure ledger with the sizes of the refusal probe; and a fourth, the probe's
digest match, when the refusal scope of a key's user holds a deletion. Keys under any
number of users send the same statements: one leg reads the sizes of every user's
refusal scope, and one digest match serves them all, while the users' ids fit one
bound parameter; ids past it are read and matched a batch at a time.
The digest match is one statement while its candidates fit one bound parameter
(`server.core.ch_params.chunks`: 64 KiB, about 780 candidates). Which lengths and
anchors of the refusal scope make candidates, and when an anchor lookup or a passage
lookup follows, is the probe's own rule (`server.memory.store.refusals`): a long served
text in a scope that holds deletions may send more statements. Under the Postgres
memory authority the heads and the refusal probe are the authority's own statements:
the heads are read apart from the bounds and the ledger alone; the probe reads the sizes
of every served key's scopes in one statement and matches them in Postgres on one
connection, one more statement per 2,000 pairs of user and fingerprint when a scope
holds a deletion.

`scope_coverage` states what such a read of a namespace would cover, at one instant or
at the two ends of a period, from the same inputs and with no key, value or row read.

A read of the past writes nothing: no touch, no recall count, no usage event.
"""

from __future__ import annotations

import time
from collections.abc import Awaitable, Callable, Iterable, Mapping, Sequence
from dataclasses import dataclass, field, replace
from datetime import datetime, timedelta
from itertools import islice
from typing import Any, Literal

from server.core import pg
from server.core.ch import caller_shaped, get_client, sequential_reads
from server.core.datetimes import as_aware_utc, utc_now
from server.core.errors import (
    BackendUnavailableError,
    PastTimeUnsupportedError,
    ValidationError,
)
from server.core.past_time import (
    KIND_LEVELS,
    Coverage,
    Gap,
    GapReason,
    Instants,
    Kind,
    KindCoverage,
    ValidBasis,
    bound_time,
    build_coverage,
    kind_coverage,
    resolve_instants,
)
from server.identity.app.request_scope import request_scope
from server.identity.domain.read_scope import row_in_read_scope
from server.memory.domain.expire_reasons import ANONYMIZED_REASON
from server.memory.domain.past_time import CHANGE_KINDS, Decision, Verdict, decide
from server.memory.domain.temporal_sql import LIVE_STATUSES
from server.memory.store import history as history_store
from server.memory.store import past_time as store
from server.memory.store import refusals as refusal_store
from server.memory.store.history import HistoryVersion
from server.memory.store.past_time import Head, KeyBounds, KeyId, Registration
from server.memory.store.refusals import ReadProbe
from server.memory.store.rows import MemoryRow, read_memory_value, version_time
from server.settings import settings

Since = Literal["current", "changed", "deleted"]
# The tag a consolidation leaves on the row it writes from several users' rows.
_CONSOLIDATED = "consolidated"
_BASES = ("stated", "anchor", "first_write")
# The user and session a shared copy lies under: none.
_SHARED_IDENTITY = ("-", "-")
# Why a read by key and a list name shared copies at level `none`.
_NO_SHARED_COPY = "this op reads no shared copy"
# Why a search names at level `none` a kind it returns only with no time field,
# whatever a read of the kind itself answers at.
_NOT_SEARCHED = "this search does not read this kind at a past time"


def instants_of(
    op: str,
    *,
    known_as_of: datetime | None,
    as_of: datetime | None,
    as_of_basis: str | None = None,
    version: int | None = None,
    stated_dates_only: bool = False,
    todays: dict[str, Any] | None = None,
) -> Instants | None:
    """The instants a read is asked at, or None for a read with no time field.
    `as_of_basis` is sent by an op that has the field: `knowledge_time` makes `as_of`
    the record time. `todays` names the arguments only today's state answers and their
    values: any that is set beside a time field is refused, and so is
    `stated_dates_only` without one."""
    instants = resolve_instants(
        known_as_of=known_as_of,
        as_of=as_of,
        as_of_basis=as_of_basis,
        version=version,
        now=utc_now(),
    )
    if instants is None:
        if stated_dates_only:
            raise ValidationError(
                "stated_dates_only applies to a read at another time; send it with "
                "known_as_of or as_of, or leave it out"
            )
        return None
    set_today = sorted(name for name, value in (todays or {}).items() if value)
    if set_today:
        raise PastTimeUnsupportedError(
            f"{op} cannot combine a time field with {', '.join(set_today)}: "
            f"{'it reads' if len(set_today) == 1 else 'they read'} today's state. "
            "Send the time field without it, or read today's state without the time field."
        )
    return instants


@dataclass(frozen=True, slots=True)
class Window:
    """The retention window in force on a namespace's memory."""

    days: int
    # The namespace was registered longer ago than the window: keys may have left.
    may_have_removed: bool


@dataclass(frozen=True, slots=True)
class Fence:
    """What the erasures unfinished at the read's start, or finished since, may reach."""

    # A namespace or list erasure that may cover the namespace: every row is dropped.
    whole: bool = False
    # The users a user erasure names: their versions are dropped, and every version a
    # consolidation wrote.
    users: frozenset[str] = frozenset()

    def drops(self, rows: Sequence[MemoryRow | HistoryVersion], key: KeyId) -> bool:
        if self.whole:
            return True
        if not self.users:
            return False
        return key[1].lower() in self.users or any(
            r.user_id.lower() in self.users or _CONSOLIDATED in r.tags for r in rows
        )


@dataclass(frozen=True, slots=True)
class KeyAnswer:
    """What one key answers at the instants asked."""

    decision: Decision[MemoryRow]
    # The item fields of the version that decided; None when none is served.
    recorded_at: datetime | None = None
    superseded_at: datetime | None = None
    since: Since | None = None
    # The key is `high` in some version.
    high: bool = False
    # The text matches a deletion and is not served.
    refused: bool = False
    # The head check or the fence hid the key: it answers as one that never existed.
    dropped: bool = False
    gaps: frozenset[str] = frozenset()

    @property
    def verdict(self) -> Verdict:
        return self.decision.verdict

    @property
    def row(self) -> MemoryRow | None:
        return self.decision.row

    @property
    def found(self) -> bool:
        return self.verdict in ("value", "redacted") and self.row is not None

    @property
    def serves_value(self) -> bool:
        return self.verdict == "value" and self.row is not None and not self.refused

    @property
    def sensitivity(self) -> str:
        """The label the answer carries: `high` for a key that is `high` in any version,
        the stricter of the label then and now; else the version's own."""
        if self.high:
            return "high"
        return "" if self.row is None else self.row.sensitivity


@dataclass(frozen=True, slots=True)
class PastRead:
    # By the `memory_key` asked.
    answers: dict[str, KeyAnswer]
    coverage: Coverage


@dataclass(slots=True)
class _Tally:
    # How many answers each gap applies to.
    gaps: dict[str, int] = field(default_factory=dict)
    basis: dict[str, int] = field(default_factory=lambda: dict.fromkeys(_BASES, 0))
    undated: int = 0


def _passed(at: datetime | None, days: int, now: datetime) -> bool:
    return at is not None and as_aware_utc(at) + timedelta(days=days) <= now


def aged_out(created_at: datetime | None, window: Window | None, now: datetime) -> bool:
    """Whether the retention window in force has removed a version first written at
    `created_at`: `created_at` plus the window has passed. Every version of one life of
    a key carries the same `created_at`, so a life leaves whole. A read by key and
    `memory.history` apply this one test to each version."""
    return window is not None and _passed(created_at, window.days, now)


def window_due(head: Head, window: Window | None, now: datetime) -> bool:
    """Whether the retention window in force removes the key: its head is due by the
    retention TTL of the head (`coalesce(expires_at, created_at + N days)`: the head's
    own expiry when it has one, else the window), or the versions of its current life
    are (`aged_out`). The earlier of the two decides, so a key that is due answers
    `not_retained` until a merge removes its head, and as a key with no head after it.
    Every read of memory at another time applies this one test."""
    if window is None:
        return False
    life_over = aged_out(head.created_at, window, now)
    if head.expires_at is not None:
        return life_over or _passed(head.expires_at, 0, now)
    return life_over


def head_verdict(
    head: Head | None, bounds: KeyBounds | None, window: Window | None, now: datetime
) -> Literal["serve", "drop", "not_retained", "pending"]:
    """Whether a key's history may be served, from its head. A read by key and
    `memory.history` both ask it. The tests run in this order, and the first that holds
    decides:

    1. No head (purged, or removed by a retention TTL): no history is served.
    2. A window that has passed: `not_retained`, so a head its writer keeps with a later
       expiry never answers `pending`.
    3. A head deleted where the history holds no delete at that version: an erasure
       stamped it in place, and the key is dropped. A history that is behind, or holds
       no row of the key, holds no such delete, so a stamped head never answers
       `pending`; a writer's own delete whose history row has not landed is dropped
       until it lands.
    4. A head above the history's newest row, or no history: the history is behind.
    5. A key that is `high` in any version, whose head is past its own expiry, with no
       window in force (under one, test 2 has answered): the expiry is the key's
       retention, and the key is dropped."""
    if head is None:
        return "drop"
    if window_due(head, window, now):
        return "not_retained"
    if head.tombstoned_at is not None and (bounds is None or bounds.last_delete != head.version):
        return "drop"
    if bounds is None or head.version > bounds.newest:
        return "pending"
    if bounds.high and _passed(head.expires_at, 0, now):
        return "drop"
    return "serve"


def _since(row: MemoryRow, bounds: KeyBounds) -> Since:
    """`deleted` when a delete of the key lies above the version; `current` when none
    does and the key's newest version has its content and status (a touch, a
    verification or an entity re-emit is not a change); `changed` otherwise."""
    if bounds.last_delete is not None and bounds.last_delete > row.version:
        return "deleted"
    same = bounds.newest_sha256 == str(row.content_sha256) and bounds.newest_status == row.status
    return "current" if same else "changed"


def _superseded_at(row: MemoryRow, rows: Sequence[MemoryRow], bounds: KeyBounds) -> datetime | None:
    above = [r.version for r in rows if r.version > row.version]
    nxt = min(above) if above else bounds.next_above
    return None if nxt is None else version_time(nxt)


@dataclass(frozen=True, slots=True)
class ReadRule:
    """How the calling op's read with no time field judges a head, which the rule
    applies at the record bound."""

    # The statuses it serves on a question about the record alone, and about a world
    # time; None for every status.
    record_served: tuple[str, ...] | None
    world_served: tuple[str, ...] | None
    # It hides a head past its `expires_at`.
    expiry_applies: bool
    # It hides a head past its `valid_to`.
    ends_apply: bool = False


# A read by key: any status of the head then, a live one about a world time.
KEY_RULE = ReadRule(None, LIVE_STATUSES, expiry_applies=True)


def judge(
    key: KeyId,
    rows: Sequence[MemoryRow],
    bounds: KeyBounds | None,
    head: Head | None,
    instants: Instants,
    *,
    window: Window | None,
    fence: Fence,
    stated_dates_only: bool,
    now: datetime,
    rule: ReadRule = KEY_RULE,
) -> KeyAnswer:
    """What one key answers: the head check, the fence and the label check, then the
    rule over the versions read. A read by key and a list both ask it, each with the
    `rule` of its own read."""

    def absent(*gaps: str, verdict: Verdict | None = None) -> KeyAnswer:
        # As a key that never existed answers: nothing held, or still pending.
        never: Decision[MemoryRow] = decide(
            [],
            instants.record_ns,
            instants.world,
            served=None,
            ends_apply=False,
            settled=instants.settled,
        )
        decision = never if verdict is None else Decision[MemoryRow](verdict)
        return KeyAnswer(decision, dropped=verdict is None, gaps=frozenset(gaps))

    if bounds is None and head is None:
        return absent()
    if fence.drops(rows, key):
        return absent()
    state = head_verdict(head, bounds, window, now)
    if state == "drop":
        return absent()
    if state == "not_retained":
        return absent("retention_window", verdict="not_retained")
    if state == "pending" or bounds is None or head is None:
        return absent("pending", verdict="pending")
    # A full page may leave versions below it unread: the answer can be cut.
    truncated = len(rows) >= store.VERSIONS_PER_KEY
    # A version of an earlier life of the key that the window has removed. Within a
    # life `created_at` does not rise as the version falls, so when the window has
    # removed the lowest version read it has removed every unread one below it, and
    # the page is not cut. A restored snapshot can carry an older `created_at` at a
    # newer version; the answer there is still `not_retained`, which serves nothing.
    if truncated and aged_out(min(rows, key=lambda r: r.version).created_at, window, now):
        truncated = False
    rows = [r for r in rows if not aged_out(r.created_at, window, now)]
    decision = decide(
        rows,
        instants.record_ns,
        instants.world,
        served=rule.record_served if instants.world is None else rule.world_served,
        ends_apply=rule.ends_apply,
        expiry_applies=rule.expiry_applies,
        stated_dates_only=stated_dates_only,
        anonymized_through=bounds.anonymized_through,
        first_write=bounds.first_write,
        settled=instants.settled,
        exact_version=instants.version,
        truncated=truncated,
    )
    gaps = {"cut"} if decision.cut else set()
    row = decision.row
    if row is None:
        return KeyAnswer(decision, high=bounds.high, gaps=frozenset(gaps))
    return KeyAnswer(
        decision,
        recorded_at=version_time(row.version),
        superseded_at=_superseded_at(row, rows, bounds),
        since=_since(row, bounds),
        high=bounds.high,
        gaps=frozenset(gaps),
    )


def _window(registration: Registration | None, now: datetime) -> Window | None:
    """The retention window in force: the namespace's `retention_days` when above zero,
    else its org's default when above zero, else `retention_memory_days` when above zero,
    else none; none under the Postgres authority, where no memory window is applied.
    `registration` is the namespace's directory row, which the statement that reads the
    bounds and the heads carries."""
    if pg.enabled():
        return None
    days = (registration.retention_days if registration else 0) or int(
        settings.retention_memory_days
    )
    if days <= 0:
        return None
    # A namespace with no directory row has no registration time: it is taken as older
    # than the window, so the answer says keys may have left.
    return Window(days, registration is None or _passed(registration.created_at, days, now))


async def window_days(org: str, namespace: str) -> int | None:
    """The days of the retention window in force on `namespace`'s memory (`_window`),
    None for no window. `namespace.rollback` refuses an `as_of` before the window's
    start, reads no version past the window, and leaves a head the window has passed
    when the history does not say the head changed."""
    with sequential_reads():
        _, _, registration = await store.bounds_and_heads(
            org, namespace, [], 0, scope=request_scope()
        )
    window = _window(registration, utc_now())
    return None if window is None else window.days


def _fence_of(erasures: Iterable[tuple[str, str]], namespace: str) -> Fence:
    """The fence of the ledger's rows that may reach `namespace`, each a
    `(scope_type, scope_value)`."""
    from server.erasure.domain.scopes import may_cover

    users: set[str] = set()
    for scope_type, value in erasures:
        if scope_type == "user_id":
            users.add(value.lower())
        elif may_cover(scope_type, value, namespace):
            return Fence(whole=True)
    return Fence(users=frozenset(users))


async def _fence(org: str, namespace: str, started_s: int) -> Fence:
    """The erasures that were unfinished when the read started, or have finished since.
    A failed read of the ledger fails the request."""
    from server.erasure.app import ledger_reads

    rows = await ledger_reads.unfinished_reaching(
        org, namespace, None, started_s, ledger_reads.LEDGER_CLOCK_MARGIN_S
    )
    return _fence_of(((str(r["scope_type"]), str(r["scope_value"])) for r in rows), namespace)


# (user_id, erasure_only): the served rows of one user that one refusal scope is probed for.
_ProbeGroup = tuple[str, bool]


def _probe_groups[K](answers: dict[K, KeyAnswer]) -> dict[_ProbeGroup, list[K]]:
    """The keys whose text would be served, by the refusal scope each is probed in. A
    version at or below its key's newest delete is probed with the erasure-only scope,
    as retained history of a deleted key is: a point deletion refuses its own value from
    being written again, which must not hide the history that deletion kept."""
    groups: dict[_ProbeGroup, list[K]] = {}
    for key, answer in answers.items():
        row = answer.row
        if answer.verdict != "value" or row is None:
            continue
        groups.setdefault((row.user_id or "-", answer.since == "deleted"), []).append(key)
    return groups


@dataclass(frozen=True, slots=True)
class _Sized:
    """A probe group whose scope's sizes were read with the erasure ledger."""

    keys: tuple[Any, ...]
    probe: ReadProbe
    sizes: tuple[int, ...]


async def _fence_and_sizes[K](
    org: str, namespace: str, started_s: int, answers: dict[K, KeyAnswer]
) -> tuple[Fence, dict[_ProbeGroup, _Sized]]:
    """The fence, and the sizes of the refusal scope of each group of `answers`, which
    are the answers under no fence: one statement reads the ledger and the sizes of
    every group, so a served read sends one statement for the two, whatever the number
    of users its keys lie under. The ledger is still read after the content
    statements, and its failure fails the request. Under the Postgres authority the
    refusal policy is the authority's, so the ledger is read alone."""
    from server.erasure.app import ledger_reads

    if pg.enabled():
        return await _fence(org, namespace, started_s), {}
    sized: dict[_ProbeGroup, _Sized] = {}
    for (user_id, erasure_only), keys in _probe_groups(answers).items():
        probe = refusal_store.read_probe(
            (org, namespace, user_id),
            [row.value for k in keys if (row := answers[k].row) is not None],
            erasure_only=erasure_only,
        )
        sized[(user_id, erasure_only)] = _Sized(tuple(keys), probe, ())
    reaching, sizes = await store.ledger_and_sizes(
        org,
        namespace,
        started_s,
        ledger_reads.LEDGER_CLOCK_MARGIN_S,
        [read.probe for read in sized.values()],
    )
    for group, held in zip(list(sized), sizes, strict=True):
        sized[group] = replace(sized[group], sizes=tuple(held))
    return _fence_of(reaching, namespace), sized


async def _refused[K](
    org: str,
    namespace: str,
    answers: dict[K, KeyAnswer],
    sized: dict[_ProbeGroup, _Sized],
) -> set[K]:
    """The keys whose served text matches a refusal. The groups whose sizes were read
    with the ledger, for the keys each still holds, are matched against them in one
    statement, and none is sent when no scope holds anything; a group the fence took
    a key from, and each key of a group that matched, is probed whole. Under the
    Postgres authority every served key is probed in one batch (`_refused_postgres`)."""
    if pg.enabled():
        return await _refused_postgres(org, namespace, answers)
    ch = get_client()
    refused: set[K] = set()

    async def matches(user_id: str, erasure_only: bool, keys: list[K]) -> bool:
        values = [row.value for k in keys if (row := answers[k].row) is not None]
        return await refusal_store.refused_values(
            ch, (org, namespace, user_id), values, erasure_only=erasure_only
        )

    groups = _probe_groups(answers)
    read = [
        group
        for group, keys in groups.items()
        if (held := sized.get(group)) is not None and held.keys == tuple(keys)
    ]
    matched: dict[_ProbeGroup, bool] = {}
    if read:
        hits = await refusal_store.refused_sized(
            ch, [(sized[group].probe, sized[group].sizes) for group in read]
        )
        matched = dict(zip(read, hits, strict=True))
    for group, keys in groups.items():
        if not (matched[group] if group in matched else await matches(*group, keys)):
            continue
        if len(keys) == 1:
            refused.add(keys[0])
            continue
        for key in keys:
            if await matches(*group, [key]):
                refused.add(key)
    return refused


async def _refused_postgres[K](org: str, namespace: str, answers: dict[K, KeyAnswer]) -> set[K]:
    """The keys whose served text matches a refusal under the Postgres authority: one
    probe per served key, in the scope of its group (`_probe_groups`), all matched by
    one `refused_values_many` on one connection."""
    keys: list[K] = []
    probes: list[ReadProbe] = []
    for (user_id, erasure_only), group in _probe_groups(answers).items():
        for key in group:
            if (row := answers[key].row) is not None:
                keys.append(key)
                probes.append(
                    refusal_store.read_probe(
                        (org, namespace, user_id), [row.value], erasure_only=erasure_only
                    )
                )
    matched = await refusal_store.refused_values_many(probes)
    return {key for key, hit in zip(keys, matched, strict=True) if hit}


def _coverage(
    instants: Instants,
    namespace: str,
    answers: Sequence[KeyAnswer],
    *,
    history: HistoryStart,
    window: Window | None,
    counted: bool = False,
    every_kind: bool = False,
    searched: Sequence[Kind] | None = None,
    cut: bool = False,
    shared: SharedSet | None = None,
    shared_cut: bool = False,
) -> Coverage:
    """The coverage of `answers`. `counted` (a list) puts on each gap the number of
    answers it applies to. `every_kind` (a statement of what the namespace can answer
    for, which reads no content) names each kind after memory at the level
    `KIND_LEVELS` gives it, and counts no basis: there is no answer to count.
    `searched` (a search) names the kinds the search with no time field returns and
    this one does not, each at level `none` and never as a gap, and says the order, the
    vectors and the grants are today's; `cut` says candidates of the memory may be
    missing. `shared` (a search, which returns shared copies) names shared copies after
    memory with where their history starts, and lists their gaps: `shared_cut` says
    candidates among them may be missing. A read by key and a list read no shared copy
    and name the kind at level `none`."""
    tally = _Tally()
    for answer in answers:
        for reason in answer.gaps:
            tally.gaps[reason] = tally.gaps.get(reason, 0) + 1
        decision = answer.decision
        basis = decision.valid_basis
        if instants.world is not None and basis is not None and not answer.dropped:
            tally.basis[basis] += 1
            if basis != "stated":
                tally.undated += 1
        elif decision.date_not_stated:
            tally.undated += 1
    kind: Kind = "memory"
    gaps: list[Gap] = []

    def gap(reason: GapReason) -> None:
        gaps.append(
            Gap(kind=kind, reason=reason, count=tally.gaps.get(reason) if counted else None)
        )

    if history.after_asked:
        gap("before_retained_history")
    if "retention_window" in tally.gaps or (window is not None and window.may_have_removed):
        gap("retention_window")
    if "pending" in tally.gaps or not instants.settled:
        gap("pending")
    if "cut" in tally.gaps or cut:
        gap("cut")
    if "below_precision" in tally.gaps:
        gap("below_precision")
    if tally.undated:
        gaps.append(Gap(kind=kind, reason="date_not_stated", count=tally.undated))
    kinds = [kind_coverage(kind, retained_from=history.retained_from)]
    if shared is not None:
        kinds.append(shared.kind())
        gaps += shared.gaps()
        if shared_cut:
            gaps.append(Gap(kind="shared", reason="cut"))
    elif every_kind:
        kinds += [kind_coverage(other) for other in KIND_LEVELS if other != kind]
    elif searched is None:
        kinds.append(KindCoverage(kind="shared", level="none", reason=_NO_SHARED_COPY))
    kinds += _not_searched(searched or ())
    return build_coverage(
        instants,
        namespace=namespace,
        kinds=kinds,
        gaps=gaps,
        todays=["access"] if searched is None else ["ranking", "vectors", "access"],
        retention_days=None if window is None else window.days,
        valid_basis=(None if instants.world is None or every_kind else ValidBasis(**tally.basis)),
        searched=searched is not None,
    )


async def audit_high_reads(
    org: str, namespace: str, agent: str, served: Sequence[tuple[str, MemoryRow]]
) -> None:
    """One `memory.sensitive_read` audit row per served value of a key that is `high`
    in any version: `served` holds each such key with the version served. Never raises."""
    if not served:
        return
    from server.memory.app.provenance import writer_actor
    from server.observability import audit
    from server.observability.budget_shape import note_budget_shape

    note_budget_shape("audited")
    await audit.emit_many(
        "memory.sensitive_read",
        org=org,
        namespace=namespace,
        actor=writer_actor(agent),
        subjects=[
            {"memory_key": key, "memory_id": str(row.memory_id), "version": row.version}
            for key, row in served
        ],
    )


def unresolved(instants: Instants) -> PastRead:
    """The answer for an id that resolves to no namespace the caller reaches: a coverage
    that names no namespace and no retained history, the same for a foreign id and one
    that never existed."""
    return PastRead({}, _coverage(instants, "", [], history=HistoryStart(), window=None))


async def _admit(org: str, namespace: str) -> None:
    """Under the Postgres authority, wait until ClickHouse's history holds every revision
    `namespace` has committed, or raise 503 PROJECTION_BEHIND; nothing otherwise."""
    from server.memory.app.search import pg_validation
    from server.memory.store import pg_memory

    await pg_validation.admit(org, [namespace], owed=pg_memory.MEMORY_ROW, stamps=False)


async def key_of_id(org: str, namespace: str, memory_id: str, *, live: bool) -> KeyId | None:
    """The key of `namespace` whose history holds `memory_id` inside the caller's scope,
    or None. It is read as `read_keys` reads the key's versions, behind the Postgres
    authority's delivery barrier and with sequential consistency: an id whose write
    answered a moment ago resolves, where a history that is behind would answer it as
    an id never written. The `read_keys` that follows in the same request passes
    `admitted=True`.

    Under the Postgres authority a narrowed scope decides before the barrier, so an id
    outside it answers None at once, as an id never written does, whatever the
    namespace has yet to deliver; on ClickHouse alone the one scoped key read decides.
    `live`: the id has a live head in `namespace`, which holds its user and session
    before the history does; an id with none is in the history already."""
    import server.memory.store as memory_repo

    scope = request_scope()
    if scope.narrowed and pg.enabled():
        if live:
            inside: object = await memory_repo.get_by_id(
                memory_id,
                org=org,
                namespace=namespace,
                scope=scope,
                fresh=True,
                # A head deleted since its namespace was found is still in the scope.
                include_tombstoned=True,
            )
        else:
            inside = await store.key_of_id(org, namespace, memory_id, scope=scope)
        if inside is None:
            return None
    await _admit(org, namespace)
    with sequential_reads():
        return await store.key_of_id(org, namespace, memory_id, scope=scope)


@dataclass(frozen=True, slots=True)
class HistoryStart:
    """Where the namespace's retained history starts, against the time asked."""

    # The time asked is before every version the history holds.
    after_asked: bool = False
    # The oldest version stamp held; 0 when it was not read (`past_time_retained_from`
    # off) or the history holds none.
    oldest: int = 0

    @property
    def retained_from(self) -> datetime | None:
        """When the oldest version held was recorded; None when `oldest` is 0."""
        return bound_time(self.oldest) if self.oldest else None

    @classmethod
    def of(cls, oldest: int, record_ns: int) -> HistoryStart:
        """The start of a history whose oldest version stamp is `oldest`, 0 for a
        history that holds none, against the time asked."""
        return cls(after_asked=bool(oldest) and record_ns < oldest, oldest=oldest)


async def _history_start(
    org: str,
    namespace: str,
    record_ns: int,
    *,
    held: bool,
    fenced_users: Sequence[str] = (),
    dated: bool = False,
) -> HistoryStart:
    """Whether the time asked is before retained history. `held` says the read found a
    version at or below the time asked inside the caller's scope: the answer is then no,
    with no statement. Otherwise one statement asks. With `past_time_retained_from` on,
    or with `dated` (a read whose answer is where the history starts), the oldest
    version too, from an aggregate over the namespace's whole version range.
    `fenced_users` are the users an erasure's fence holds, lowercased: the history
    starts where it would without what that fence drops (`store.fenced_and`)."""
    scope = request_scope()
    if dated or settings.past_time_retained_from:
        oldest = await history_store.earliest_version_in_namespace(
            org, namespace, scope=scope, fenced_users=fenced_users
        )
        return HistoryStart.of(oldest, record_ns)
    if held:
        return HistoryStart()
    before = await store.before_retained_history(
        org, namespace, record_ns, scope=scope, fenced_users=fenced_users
    )
    return HistoryStart(after_asked=before)


@dataclass(frozen=True, slots=True)
class _Content[K]:
    # The identity each asked key is read under.
    ids: dict[K, KeyId]
    versions: dict[KeyId, list[MemoryRow]]
    bounds: dict[KeyId, KeyBounds]
    heads: dict[KeyId, Head]
    # The namespace's directory row; None when it was never registered.
    registration: Registration | None


async def _content(
    org: str,
    namespace: str,
    identity: tuple[str, str, str],
    memory_keys: Sequence[str],
    instants: Instants,
    *,
    widen: bool,
) -> _Content[str]:
    """The identity each asked key is read under, with its versions, its bounds and its
    head, and the namespace's directory row. The exact identity answers when it holds a
    version of the key at or below the record bound; otherwise, with `widen`, the identity
    of the same user that holds the key's newest version then, as a read with no time
    field widens. The `*` agent takes the newest holder in the caller's scope at once.
    The bounds and the heads are read once, for the identities settled on. The statements
    run one after another: a read holds one ClickHouse connection at a time, as a read
    with no time field does."""
    scope = request_scope()
    agent, user_id, session_id = identity
    ids = {k: (agent, user_id, session_id, k) for k in memory_keys}
    record_ns = instants.record_ns

    async def versions_of(held: Iterable[KeyId]) -> dict[KeyId, list[MemoryRow]]:
        return await store.versions_at(org, namespace, list(held), record_ns, scope=scope)

    if agent == "*":
        user = None if user_id in ("-", "*") else user_id
        ids |= await store.holders_at(
            org, namespace, list(ids), record_ns, user_id=user, scope=scope
        )
        versions = await versions_of(ids.values())
    else:
        versions = await versions_of(ids.values())
        missing = [k for k, key_id in ids.items() if key_id not in versions] if widen else []
        wider = (
            await store.holders_at(org, namespace, missing, record_ns, user_id=user_id, scope=scope)
            if missing
            else {}
        )
        if wider:
            ids |= wider
            versions |= await versions_of(wider.values())
    bounds, heads, registration = await store.bounds_and_heads(
        org, namespace, list(ids.values()), record_ns, scope=scope
    )
    return _Content(ids, versions, bounds, heads, registration)


async def read_keys(
    org: str,
    namespace: str,
    identity: tuple[str, str, str],
    memory_keys: Sequence[str],
    instants: Instants,
    *,
    stated_dates_only: bool = False,
    widen: bool = True,
    admitted: bool = False,
) -> PastRead:
    """What each of `memory_keys` under `identity` (agent, user_id, session_id) answers
    at `instants`, and what the answers cover.

    Under the Postgres authority the read first waits until ClickHouse holds the
    namespace's committed revisions, or answers 503 PROJECTION_BEHIND; `admitted` says
    this request has waited there already (`key_of_id`). A store that fails fails the
    request: there is no partial answer."""
    started_s = int(time.time())
    now = utc_now()
    memory_keys = list(dict.fromkeys(memory_keys))
    if not admitted:
        await _admit(org, namespace)
    with sequential_reads():
        content = await _content(org, namespace, identity, memory_keys, instants, widen=widen)
        history = await _history_start(
            org, namespace, instants.record_ns, held=bool(content.versions)
        )
    answers, window, _ = await _guarded(
        org,
        namespace,
        content,
        instants,
        stated_dates_only=stated_dates_only,
        started_s=started_s,
        now=now,
        rule=KEY_RULE,
    )
    coverage = _coverage(
        instants, namespace, list(answers.values()), history=history, window=window
    )
    return PastRead(answers, coverage)


# How a statement of what a namespace can answer for asks for less.
_NARROW_COVERAGE = (
    "a shorter window for a period; where the history starts is read over the namespace's "
    "whole version range and cannot be narrowed"
)


@dataclass(frozen=True, slots=True)
class ScopeCoverage:
    """What a namespace's memory can answer for at one instant, or at the two ends of a
    period, read with no row of content."""

    # The block for the instant, or for the period's end.
    at: Coverage
    # The block for the period's start; None for an instant.
    start: Coverage | None = None
    # For a period, how many keys changed in it, by kind; None for an instant.
    changes: dict[str, int] | None = None


async def scope_coverage(
    org: str, namespace: str, instants: Instants, *, since: Instants | None = None
) -> ScopeCoverage:
    """What a read of `namespace` at `instants` would say it covers, with no key, value
    or row read: where the retained history starts inside the caller's scope, the
    retention window in force and whether the instant is settled, as the reads of
    content gather them (`_history_start`, `_window`, `_coverage`). With `since`, the
    same for the start of the period, and the counts `memory.changes` gives for the
    period (`store.change_counts`).

    The oldest version is read whatever `past_time_retained_from` says: where the
    history starts is this read's answer. Under the Postgres authority the read first
    waits at the barrier a read by key waits at (`_admit`). The erasure fence is read
    after the statements; when it holds a user they ran with, they run again without
    what that fence drops, and a fence over the namespace answers as a namespace that
    holds no history. Nothing in the answer says an erasure is pending. A store or a
    ledger that fails fails the request; a read whose fence changed on each reading
    is refused with a 503."""
    started_s, now = int(time.time()), utc_now()
    await _admit(org, namespace)
    scope = request_scope()
    with sequential_reads(), caller_shaped(narrow=_NARROW_COVERAGE):
        _, _, registration = await store.bounds_and_heads(
            org, namespace, [], instants.record_ns, scope=scope
        )
    window = _window(registration, now)
    fence = Fence()
    for _ in range(_PAGE_READINGS_MAX):
        users = tuple(sorted(fence.users))
        counts: dict[str, int] | None = None
        with sequential_reads(), caller_shaped(narrow=_NARROW_COVERAGE):
            history = await _history_start(
                org, namespace, instants.record_ns, held=False, fenced_users=users, dated=True
            )
            if since is not None:
                counts = await store.change_counts(
                    store.ChangeQuery(
                        org=org,
                        namespace=namespace,
                        agent=None,
                        user_id=None,
                        session_id=None,
                        since_ns=since.record_ns,
                        until_ns=instants.record_ns,
                        retention_days=None if window is None else window.days,
                        now_s=int(now.timestamp()),
                        fenced_users=users,
                    ),
                    scope=scope,
                )
        held = await _fence(org, namespace, started_s)
        if held.whole:
            history, counts = HistoryStart(), None if since is None else {}
        if held.whole or held == fence:
            break
        fence = held
    else:
        raise BackendUnavailableError(
            f"the erasure ledger changed during each of {_PAGE_READINGS_MAX} readings of "
            "the history; retry shortly",
            operation="erasure_ledger",
        )

    def block(asked: Instants) -> Coverage:
        return _coverage(
            asked,
            namespace,
            [],
            history=HistoryStart.of(history.oldest, asked.record_ns),
            window=window,
            every_kind=True,
        )

    return ScopeCoverage(
        at=block(instants),
        start=None if since is None else block(since),
        changes=(
            None if counts is None else {kind: int(counts.get(kind, 0)) for kind in CHANGE_KINDS}
        ),
    )


# Reads whole versions by key and version (`store.version_rows`).
_ReadText = Callable[[Sequence[tuple[KeyId, int]]], Awaitable[dict[tuple[KeyId, int], MemoryRow]]]


async def _with_text[K](
    content: _Content[K], answers: dict[K, KeyAnswer], read_text: _ReadText
) -> tuple[dict[K, KeyAnswer], bool]:
    """`answers` with the text of each version they serve, which `content`'s versions
    were read without, and whether any such version is gone since the walk. The text is
    put into `content` too, for a second judgement under a fence. A version that is
    gone takes its key's versions with it: judged again, the key answers as one that
    holds none, and no other version stands in."""
    served = {
        key: (content.ids[key], row.version)
        for key, answer in answers.items()
        if answer.verdict == "value" and (row := answer.row) is not None
    }
    if not served:
        return answers, False
    whole = await read_text(list(served.values()))
    out, gone = dict(answers), False
    for key, (key_id, version) in served.items():
        row = whole.get((key_id, version))
        if row is None:
            content.versions[key_id], gone = [], True
            continue
        content.versions[key_id] = [
            row if r.version == version else r for r in content.versions[key_id]
        ]
        out[key] = replace(answers[key], decision=replace(answers[key].decision, row=row))
    return out, gone


async def _guarded[K](
    org: str,
    namespace: str,
    content: _Content[K],
    instants: Instants | Callable[[K], Instants],
    *,
    stated_dates_only: bool,
    started_s: int,
    now: datetime,
    rule: ReadRule,
    read_text: _ReadText | None = None,
) -> tuple[dict[K, KeyAnswer], Window | None, Fence]:
    """What each key of `content` answers under the head check, the erasure fence, the
    rule and the refusal probe, with the retention window in force and the fence that
    was read. A read by key, a list and a read of named versions all end here, each
    with its own `rule`, so none serves what these guards withhold. `instants` is the
    read's, or gives each key its own (a read of named versions asks each at its own
    version). `read_text` is sent by a caller whose `content` holds versions with no
    text: it reads the versions the answers serve, whole, before the probe inspects
    them."""
    window = _window(content.registration, now)

    def judged(fence: Fence) -> dict[K, KeyAnswer]:
        out: dict[K, KeyAnswer] = {}
        for key, key_id in content.ids.items():
            rows = content.versions.get(key_id, [])
            asked = instants
            if not isinstance(asked, Instants):
                # A key asked at its own version is judged over its versions at or
                # below it, the rows a read by key at that version holds.
                asked = asked(key)
                rows = [r for r in rows if r.version <= asked.record_ns]
            out[key] = judge(
                key_id,
                rows,
                content.bounds.get(key_id),
                content.heads.get(key_id),
                asked,
                window=window,
                fence=fence,
                stated_dates_only=stated_dates_only,
                now=now,
                rule=rule,
            )
        return out

    # The fence only drops keys, so the answers under no fence name every text the read
    # could serve: the statement that reads the ledger reads the refusal sizes for them.
    # It runs after the content statements, so an erasure that started during them is
    # seen, and the answers are judged under the fence it read before any is returned.
    answers = judged(Fence())
    if read_text is not None:
        answers, gone = await _with_text(content, answers, read_text)
        if gone:
            answers = judged(Fence())
    fence, sized = await _fence_and_sizes(org, namespace, started_s, answers)
    if fence.whole or fence.users:
        answers = judged(fence)
    for key in await _refused(org, namespace, answers, sized):
        answers[key] = replace(answers[key], refused=True)
    return answers, window, fence


# One version of a key: the key, and the version stamp.
VersionId = tuple[KeyId, int]


@dataclass(frozen=True, slots=True)
class VersionsRead:
    """What named versions of a namespace's keys answer now."""

    # By the version asked. One asked for the guards of its key alone holds no text:
    # its answer says whether the guards hide the key.
    answers: dict[VersionId, KeyAnswer]
    # The head of each key that has one, as the head check read it, and what the
    # history holds of each key over its whole range.
    heads: dict[KeyId, Head]
    bounds: dict[KeyId, KeyBounds]
    window: Window | None


async def rows_today(org: str, namespace: str, ids: Sequence[KeyId]) -> dict[KeyId, MemoryRow]:
    """Today's live row of each of `ids` inside the caller's read scope, whole
    (`store.rows_today`): one statement, a primary-key range a key."""
    return await store.rows_today(org, namespace, ids, scope=request_scope())


async def version_ladder(
    org: str, namespace: str, memory_keys: Sequence[str]
) -> tuple[dict[str, list[tuple[KeyId, int, str]]], dict[str, int]]:
    """The versions the history holds of each key inside the caller's scope, newest
    first, as identity, version stamp and content hash, with no text
    (`store.ladder`), and the lowest version listed of each key whose list is cut.
    Under the Postgres authority the read first waits at the barrier a read by key
    waits at, or answers 503 PROJECTION_BEHIND; `read_versions` in the same request
    then passes `admitted=True`."""
    await _admit(org, namespace)
    with sequential_reads():
        return await store.ladder(org, namespace, memory_keys, scope=request_scope())


async def read_versions(
    org: str,
    namespace: str,
    asked: Sequence[VersionId],
    *,
    started_s: int,
    admitted: bool = False,
    guards: Sequence[VersionId] = (),
) -> VersionsRead:
    """What each named version answers, as a read by key of that exact version answers
    it: under the head check, the erasure fence, the label check and the refusal probe
    of `read_keys`, unchanged. The fence judges a key by its versions at or below the
    one asked: a version a consolidation wrote below it hides the key under a user's
    erasure, as it does from a read by key. One statement reads them, the versions
    asked whole and every other with no text (`store.versions_naming`). A version asked
    below the newest of a key's full list of `VERSIONS_PER_KEY` versions is read a
    second time, at that version. A version the history no longer holds, and a key
    those guards hide, answer as a version that never existed. A version of `guards`
    is read for the guards of its key alone: it is judged as the others are, over the
    key's versions at or below it, and its text is not read. `started_s` is when the
    request began reading: an erasure unfinished then, or finished since, fences.
    Nothing is written. A store, a ledger or a probe that fails fails the request."""
    now = utc_now()
    bare = set(guards) - set(asked)
    asked = list(dict.fromkeys([*asked, *guards]))
    if not admitted:
        await _admit(org, namespace)
    scope = request_scope()
    ids = list(dict.fromkeys(key for key, _ in asked))
    highest = max((version for _, version in asked), default=0)

    def named(targets: Sequence[VersionId]) -> list[VersionId]:
        # A key read for its guards alone names no version to read whole.
        return [(key, 0 if (key, version) in bare else version) for key, version in targets]

    with sequential_reads():
        versions = (
            await store.versions_naming(org, namespace, named(asked), highest, scope=scope)
            if asked
            else {}
        )
        # A key's list holds its newest `VERSIONS_PER_KEY` versions at or below
        # `highest`. A version asked below the newest of a full list may have versions
        # below it that the list left out, so the key is read again at that version:
        # the fence then judges it over the versions a read by key at it holds.
        short: dict[int, set[KeyId]] = {}
        for key, version in asked:
            held = versions.get(key, [])
            if len(held) >= store.VERSIONS_PER_KEY and version < held[0].version:
                short.setdefault(version, set()).add(key)
        for version, keys in short.items():
            # Every version asked of these keys is named again: one this read holds
            # below its bound keeps its text whichever read reaches it first.
            again = named([target for target in asked if target[0] in keys])
            lower = await store.versions_naming(org, namespace, again, version, scope=scope)
            for key, held in lower.items():
                seen = {r.version for r in versions[key]}
                versions[key] = sorted(
                    [*versions[key], *(r for r in held if r.version not in seen)],
                    key=lambda r: r.version,
                    reverse=True,
                )
        bounds, heads, registration = await store.bounds_and_heads(
            org, namespace, ids, highest, scope=scope
        )
    content = _Content(
        {target: target[0] for target in asked}, versions, bounds, heads, registration
    )
    answers, window, _ = await _guarded(
        org,
        namespace,
        content,
        lambda target: Instants("record", target[1], version=target[1]),
        stated_dates_only=False,
        started_s=started_s,
        now=now,
        rule=KEY_RULE,
    )
    return VersionsRead(answers, heads, bounds, window)


# How a list that passes a ceiling of one request asks for less.
_NARROW_LIST = "a prefix, an agent, a user or a session"


# When a page is left short, the next keys are judged this many times as many at once
# as the last, and this many times the keys the last walk left unlisted are walked. A
# run of keys a page does not list costs a number of statements that grows with the
# logarithm of the run up to `_READ_KEYS_MAX` keys, and by one naming and one read for
# each `_READ_KEYS_MAX` keys after.
_FURTHER_READ_GROWTH = 4
# The most keys a page names in one statement, judges at once and walks at once: above
# the first read of the largest page memory.list takes.
# not a setting: bounds the versions one walk holds in this process (`VERSIONS_PER_KEY` a key)
_READ_KEYS_MAX = 4096
# The most keys one page judges and does not list: as many as the largest page lists.
# A key the guards drop is not counted, so a dropped key moves no page's end.
# not a setting: bounds what one request reads of a scope whose keys it does not list
_UNLISTED_KEYS_MAX = 1000
# The most times one request reads a page whose runs read different erasure fences, or
# lost a version between its two statements. Two erasures may land during one page;
# while more keep landing, each reading would send the naming statement again, whose
# cost is the scope's.
# not a setting: bounds the scope-wide statements one request sends while erasures land
_PAGE_READINGS_MAX = 3


@dataclass(frozen=True, slots=True)
class PastPage:
    """One page of a list at another time."""

    # In key order: what each key the page lists answers, and each key the page covers
    # that a gap or a date that is not stated left out, without its row: the coverage
    # counts those. A page covers the keys after its position through the last one it
    # lists, and through the end of the scope when no key the list would list follows.
    # A key the guards dropped is not among them: it answers as a key that never existed.
    answers: dict[KeyId, KeyAnswer]
    # The keys the page lists, in key order: `limit` of them while more follow, or
    # fewer when the page ended at the keys it may judge without listing.
    listed: tuple[KeyId, ...]
    history: HistoryStart
    window: Window | None
    # The last key the page covers, which the next page continues after, when a key the
    # list would list follows the last one listed, or a key the page did not judge
    # follows the last one it may judge without listing. None when the list ended.
    position: KeyId | None
    # What the keys the page covers whose head the history holds no row of answer
    # (`heads_behind`): the coverage counts them.
    behind: tuple[KeyAnswer, ...] = ()

    @property
    def more(self) -> bool:
        """Another page follows this one."""
        return self.position is not None

    def coverage(self, instants: Instants, namespace: str) -> Coverage:
        """What the page covers: its counts are of the entries listed and of the keys
        a gap left out."""
        listed = set(self.listed)
        counted = [
            answer
            for key, answer in self.answers.items()
            if key in listed or answer.gaps or answer.decision.date_not_stated
        ]
        counted += self.behind
        return _coverage(
            instants, namespace, counted, history=self.history, window=self.window, counted=True
        )


@dataclass(frozen=True, slots=True)
class _PageRead:
    """What the reads of one page share."""

    query: store.ScopeQuery
    instants: Instants
    stated_dates_only: bool
    rule: ReadRule
    started_s: int
    now: datetime


@dataclass(frozen=True, slots=True)
class _Judged:
    """Keys a page named, judged."""

    # In key order: what each key answers. They are the keys given, through the last
    # one walked when more of them passed the head check than were to be walked.
    answers: dict[KeyId, KeyAnswer]
    # The keys whose versions were read: those the head check did not drop.
    walked: int
    # The fence the erasure ledger held after these keys' content was read; None when
    # the head check dropped every key, so no ledger was read.
    fence: Fence | None
    window: Window | None
    # Where the namespace's retained history starts; None when it was not asked.
    history: HistoryStart | None


async def _named_after(page: _PageRead, after: KeyId | None, reach: int) -> list[store.ReducedKey]:
    """The first `reach` keys the page's scope held after `after`, in key order."""
    from server.core.ch import caller_shaped
    from server.erasure.app.ledger_reads import LEDGER_CLOCK_MARGIN_S

    with sequential_reads(), caller_shaped(narrow=_NARROW_LIST):
        return await store.keys_at(
            page.query,
            page.instants.record_ns,
            scope=request_scope(),
            after=after,
            limit=reach,
            since_s=page.started_s,
            margin_s=LEDGER_CLOCK_MARGIN_S,
        )


async def _judged(
    page: _PageRead, named: Sequence[store.ReducedKey], walk: int, *, history: bool
) -> _Judged:
    """What each of `named` answers under the guards of a read of that key (`_guarded`)
    and the page's rule. The heads are read first: a key the head check drops answers
    as one that never existed whatever its versions hold, so its versions are not read.
    Of the other keys the first `walk` are walked, without their text, and the text is
    read only for the version each serves; the keys after the last one walked are left
    to a later call. With `history` the read also asks where the namespace's retained
    history starts."""
    from server.core.ch import caller_shaped

    scope = request_scope()
    org, namespace, record_ns = page.query.org, page.query.namespace, page.instants.record_ns

    async def read_text(
        served: Sequence[tuple[KeyId, int]],
    ) -> dict[tuple[KeyId, int], MemoryRow]:
        with sequential_reads(), caller_shaped(narrow=_NARROW_LIST):
            return await store.version_rows(org, namespace, served, scope=scope)

    ids = [r.key for r in named]
    with sequential_reads(), caller_shaped(narrow=_NARROW_LIST):
        bounds, heads, registration = await store.bounds_and_heads(
            org, namespace, ids, record_ns, scope=scope
        )
        window = _window(registration, page.now)
        kept = [
            key
            for key in ids
            if head_verdict(heads.get(key), bounds.get(key), window, page.now) != "drop"
        ]
        if len(kept) > walk:
            kept = kept[:walk]
            ids = ids[: ids.index(kept[-1]) + 1]
        # The walk reads no text: a page of keys with long histories would hold every
        # version's whole value in this process.
        versions = await store.versions_at(org, namespace, kept, record_ns, scope=scope, text=False)
        start = (
            await _history_start(org, namespace, record_ns, held=bool(versions))
            if history
            else None
        )
    content = _Content({key: key for key in ids}, versions, bounds, heads, registration)
    fence: Fence | None = None
    if kept:
        answers, _, fence = await _guarded(
            org,
            namespace,
            content,
            page.instants,
            stated_dates_only=page.stated_dates_only,
            started_s=page.started_s,
            now=page.now,
            rule=page.rule,
            read_text=read_text,
        )
    else:
        # Every key is dropped by its head: no ledger and no refusal is read.
        answers = {
            key: judge(
                key,
                [],
                bounds.get(key),
                heads.get(key),
                page.instants,
                window=window,
                fence=Fence(),
                stated_dates_only=page.stated_dates_only,
                now=page.now,
                rule=page.rule,
            )
            for key in ids
        }
    for r in named[: len(ids)]:
        answer = answers[r.key]
        if r.head_differs and not answer.dropped:
            # Judged over the versions read, not by the reduction: the page says so. A
            # key the guards dropped says nothing, as a key that never existed.
            answers[r.key] = replace(answer, gaps=answer.gaps | {"below_precision"})
    return _Judged(answers, len(kept), fence, window, start)


async def heads_behind(
    query: store.ScopeQuery,
    instants: Instants,
    *,
    window: Window | None,
    started_s: int,
    narrow: str,
    after: KeyId | None = None,
    up_to: KeyId | None = None,
) -> tuple[KeyAnswer, ...]:
    """What the keys of `query`'s scope whose head the history holds no row of answer,
    each without a row: `pending`, as a read of that key answers (`head_verdict`), or
    `not_retained` under a window that has passed. `after` and `up_to` bound the keys
    to those one page covers.

    A list and a search name their keys from the history, so neither names such a key.
    Each counts these answers in its coverage, which then says that it may miss a key.
    The erasure fence is read after the heads, and a key it drops is left out, as a key
    that never existed. `narrow` says how the caller asks for less when the statement
    passes a ceiling of one request."""
    from server.erasure.app.ledger_reads import LEDGER_CLOCK_MARGIN_S

    with sequential_reads(), caller_shaped(narrow=narrow):
        heads = await store.heads_behind(
            query,
            instants.record_ns,
            scope=request_scope(),
            after=after,
            up_to=up_to,
            since_s=started_s,
            margin_s=LEDGER_CLOCK_MARGIN_S,
        )
    if not heads:
        return ()
    fence = await _fence(query.org, query.namespace, started_s)
    now = utc_now()
    answers = (
        judge(
            key,
            [],
            None,
            head,
            instants,
            window=window,
            fence=fence,
            stated_dates_only=False,
            now=now,
        )
        for key, head in heads.items()
    )
    return tuple(answer for answer in answers if not answer.dropped)


async def read_scope(
    query: store.ScopeQuery,
    instants: Instants,
    *,
    after: KeyId | None,
    limit: int,
    stated_dates_only: bool,
    rule: ReadRule,
    lists: Callable[[KeyAnswer], bool],
) -> PastPage:
    """One page of the keys `query` held at `instants`, in key order after `after`: the
    first `limit` keys that `lists` accepts, each judged by the guards of a read of
    that key, and whether another such key follows.

    A key the guards drop takes no place on the page: the page is the one a scope that
    never held it answers with. The statement that names the keys leaves out the users
    an erasure's fence holds; what the head check and the rest of the fence drop is
    known only once a key is read. So when the `limit` keys named first, and the one
    after them, leave the page short, the keys after them are named `_READ_KEYS_MAX`
    at a time and judged in runs that grow, until the page and the key after it are
    found or the scope ends.

    A key `lists` turns down is not listed, and the page judges at most
    `_UNLISTED_KEYS_MAX` of them: when a further key follows those, the page ends with
    the entries it found and the next page continues after the last key it judged. One
    request then reads a bounded part of a scope whose keys the world time or a filter
    leaves out. A page is never cut short for the time it took: a request past its
    deadline fails.

    A page answers under one erasure fence. Each run of keys reads the ledger after its
    own content, so a page of several runs may read a fence that holds an erasure the
    fence of an earlier run lacked. The page is then read again from `after`: no entry
    judged before an erasure the page has read is served, and a page that reads an
    erasure of the namespace answers as the first page of an erased namespace does. A
    page of one run reads the ledger once. A page is read at most `_PAGE_READINGS_MAX`
    times: when every reading met an erasure the reading before it lacked, the request
    is refused with a 503 the caller retries, since nothing else ends a request while
    erasures keep landing in the org.

    The keys are named from the history, so a key whose head the history holds no row
    of is on no page. One more statement reads those heads over the keys the page
    covers (`heads_behind`), and the page counts each as `pending`.

    Under the Postgres authority the page first waits at the barrier a read by key waits
    at (`_admit`), so a key whose write answered a moment ago is named. The statements
    run under the ceilings of a caller-shaped read: a scope that passes one is refused,
    never read in part. A store that fails fails the request."""
    page = _PageRead(query, instants, stated_dates_only, rule, int(time.time()), utc_now())
    await _admit(query.org, query.namespace)
    for _ in range(_PAGE_READINGS_MAX):
        answer = await _under_one_fence(page, after, limit, lists)
        if answer is not None:
            behind = await heads_behind(
                query,
                instants,
                window=answer.window,
                started_s=page.started_s,
                narrow=_NARROW_LIST,
                after=after,
                up_to=answer.position,
            )
            return replace(answer, behind=behind)
    raise BackendUnavailableError(
        f"the erasure ledger changed during each of {_PAGE_READINGS_MAX} readings of the "
        "page; retry shortly",
        operation="erasure_ledger",
    )


async def _under_one_fence(
    page: _PageRead, after: KeyId | None, limit: int, lists: Callable[[KeyAnswer], bool]
) -> PastPage | None:
    """The page of `read_scope`, or None when a run of its keys read another erasure
    fence than the runs before it: the entries gathered were judged under a fence the
    ledger has since widened, and none of them is returned."""
    fence: Fence | None = None
    covered: dict[KeyId, KeyAnswer] = {}
    listed: list[KeyId] = []
    # The keys read after the last one listed: the page covers them when the scope ends
    # with them, and the next page does when it does not.
    beyond: dict[KeyId, KeyAnswer] = {}
    first: _Judged | None = None
    named: list[store.ReducedKey] = []
    ended = False
    position, reach, run, walk = after, limit + 1, limit + 1, limit + 1
    # The keys judged and not listed, and the last key judged that is not dropped.
    passed, last = 0, after
    while True:
        if not named and not ended:
            # The statement's cost is the scope's, whatever it returns: past the first
            # read it names as many keys as one read may.
            named = await _named_after(page, position, reach)
            ended, reach = len(named) < reach, _READ_KEYS_MAX
        if not named and first is not None:
            break
        read = await _judged(page, named[:run], walk, history=first is None)
        if read.fence is not None:
            if fence is not None and read.fence != fence:
                return None
            fence = read.fence
        first = first or read
        history = first.history or HistoryStart()
        named = named[len(read.answers) :]
        listed_before, held = len(listed), 0
        for key, answer in read.answers.items():
            position = key
            if answer.dropped:
                continue
            held += 1
            if passed >= _UNLISTED_KEYS_MAX:
                # A key the scope holds follows the last one the page may leave out.
                return PastPage(covered | beyond, tuple(listed), history, first.window, last)
            if not lists(answer):
                passed, last = passed + 1, key
                if answer.gaps or answer.decision.date_not_stated:
                    # Kept for the page's counts alone, so without its row: a filter
                    # may turn down every key the page judges, each with its text.
                    beyond[key] = replace(answer, decision=replace(answer.decision, row=None))
                continue
            if len(listed) == limit:
                return PastPage(covered, tuple(listed), history, first.window, listed[-1])
            covered |= beyond
            beyond = {}
            covered[key] = answer
            listed.append(key)
            last = key
        # A fence over the whole namespace drops every key that follows.
        if (ended and not named) or (fence is not None and fence.whole):
            break
        run = min(run * _FURTHER_READ_GROWTH, _READ_KEYS_MAX)
        # Every key walked and not listed widens the next walk, whatever left it out:
        # the fence drops a key only after its versions are read. A walk reads no more
        # keys than the page may still judge, but past the keys the fence dropped.
        unlisted = read.walked - (len(listed) - listed_before)
        room = _UNLISTED_KEYS_MAX - passed + limit - len(listed) + 1
        fenced = read.walked - held
        walk = min(
            max(limit + 1 - len(listed), unlisted * _FURTHER_READ_GROWTH),
            max(room, fenced * _FURTHER_READ_GROWTH),
            _READ_KEYS_MAX,
        )
    return PastPage(covered | beyond, tuple(listed), history, first.window, None)


# How a search that passes a ceiling of one request asks for less.
NARROW_SEARCH = "an agent, a user, a session, a type or a tag"


@dataclass(frozen=True, slots=True)
class RankedRead:
    """The candidates of a search at another time that the guards serve."""

    # In rank order: what each served candidate answers, with its whole version row. A
    # refused text is among them, to be served as a hit with no text.
    served: dict[KeyId, KeyAnswer]
    # What the candidates a gap or an unstated date left out answer, without their rows:
    # the coverage counts them.
    left_out: tuple[KeyAnswer, ...]
    history: HistoryStart
    window: Window | None
    # The candidates the rule kept, served or not, less each one the guards then read
    # and dropped: a search's pool at the time asked.
    pool: int

    def coverage(
        self,
        instants: Instants,
        namespace: str,
        *,
        searched: Sequence[Kind],
        cut: bool,
        shared: SharedSet,
        shared_cut: bool,
    ) -> Coverage:
        """What the search covers: its counts are of the hits and of the candidates a
        gap left out, and `shared` is what it holds of the namespace's shared copies.
        `cut` says private candidates may be missing, `shared_cut` shared copies."""
        return _coverage(
            instants,
            namespace,
            [*self.served.values(), *self.left_out],
            history=self.history,
            window=self.window,
            counted=True,
            searched=searched,
            cut=cut,
            shared=shared,
            shared_cut=shared_cut,
        )


def _by_meaning(answer: KeyAnswer, rows: Sequence[MemoryRow]) -> bool:
    """Whether a search may return the key by vector or by words: never one deleted
    since the version it matched, one that is `high` in any version, or one a
    consolidation wrote into, whose text may quote rows removed since."""
    return (
        not answer.high
        and answer.since != "deleted"
        and not any(_CONSOLIDATED in r.tags for r in rows)
    )


# Names the keys a search serves, in the order it serves them, from the candidates the
# rule kept: each key with the version judged, read without its text, in rank order.
Choose = Callable[[Sequence[tuple[KeyId, MemoryRow]]], Sequence[KeyId]]


async def read_ranked(
    org: str,
    namespace: str,
    instants: Instants,
    ranked: Sequence[tuple[KeyId, str]],
    *,
    limit: int,
    stated_dates_only: bool,
    rule: ReadRule,
    matches: Callable[[MemoryRow], bool],
    choose: Choose | None = None,
) -> RankedRead:
    """The first `limit` of `ranked`, a search's candidates in rank order, each a key
    with the content hash of the version a leg matched, that the guards of a read of
    that key serve (`_guarded`: the head check, the retention window, the erasure fence,
    the rule and the refusal probe).

    The candidates' versions are read without text and judged by `rule`. A candidate is
    kept when the rule answers `value` with a version of the matched hash, a search may
    return it by meaning (`_by_meaning`) and `matches`, the search's content filters,
    accepts that version. `choose` names, of the kept candidates, the keys to serve and
    their order, of which the first `limit` are chosen; without it they are the kept
    candidates in rank order. The text is read for the chosen candidates alone, before
    the fence and the probe judge them: a kept candidate that is not chosen costs no
    statement. A candidate a gap or an unstated date left out is counted, without its
    row.

    A chosen candidate the guards then drop (the fence hides it, or its version has
    left the history since the walk) gives its place to the next kept candidate in the
    same order: the guards read, once, the next `limit` of them that the fence already
    read does not hide, and the first that pass fill the places left. A refused text
    is not dropped: it is served with no text. A search whose chosen candidates all
    pass sends no further statement.

    The caller has waited at the Postgres authority's barrier. The statements run under
    the ceilings of a caller-shaped read. A store or a ledger that fails fails the
    request."""
    started_s, now = int(time.time()), utc_now()
    scope = request_scope()
    record_ns = instants.record_ns
    matched = dict(ranked)

    async def read_text(served: Sequence[tuple[KeyId, int]]) -> dict[tuple[KeyId, int], MemoryRow]:
        with sequential_reads(), caller_shaped(narrow=NARROW_SEARCH):
            return await store.version_rows(org, namespace, served, scope=scope)

    with sequential_reads(), caller_shaped(narrow=NARROW_SEARCH):
        bounds, heads, registration = await store.bounds_and_heads(
            org, namespace, list(matched), record_ns, scope=scope
        )
        window = _window(registration, now)
        walked = [
            key
            for key in matched
            if head_verdict(heads.get(key), bounds.get(key), window, now) != "drop"
        ]
        versions = await store.versions_at(
            org, namespace, walked, record_ns, scope=scope, text=False
        )
        history = await _history_start(org, namespace, record_ns, held=bool(versions))

    def kept(key: KeyId, answer: KeyAnswer) -> bool:
        row = answer.row
        return (
            answer.verdict == "value"
            and row is not None
            and str(row.content_sha256) == matched[key]
            and _by_meaning(answer, versions.get(key, []))
            and matches(row)
        )

    candidates: list[tuple[KeyId, MemoryRow]] = []
    counted: list[KeyId] = []
    for key in matched:
        answer = judge(
            key,
            versions.get(key, []),
            bounds.get(key),
            heads.get(key),
            instants,
            window=window,
            fence=Fence(),
            stated_dates_only=stated_dates_only,
            now=now,
            rule=rule,
        )
        row = answer.row
        if row is not None and kept(key, answer):
            candidates.append((key, row))
        elif not answer.dropped and (answer.gaps or answer.decision.date_not_stated):
            counted.append(key)
    order = list(choose(candidates) if choose else [key for key, _ in candidates])
    chosen = order[:limit]

    async def guarded(keys: Iterable[KeyId]) -> tuple[dict[KeyId, KeyAnswer], Fence]:
        content = _Content({key: key for key in keys}, versions, bounds, heads, registration)
        answers, _, fence = await _guarded(
            org,
            namespace,
            content,
            instants,
            stated_dates_only=stated_dates_only,
            started_s=started_s,
            now=now,
            rule=rule,
            read_text=read_text,
        )
        return answers, fence

    answers, fence = await guarded((*chosen, *counted))
    served = {key: answers[key] for key in chosen if kept(key, answers[key])}
    dropped = len(chosen) - len(served)
    # One further read, of at most `limit` candidates, bounds the statements of a
    # request whatever an erasure reaches; its ledger is read after its own text. It
    # names no candidate the fence of the first read hides: under a fence over the
    # whole namespace that is every one, and nothing is read.
    rest = (key for key in order[limit:] if not fence.drops(versions.get(key, []), key))
    if dropped and (further := list(islice(rest, limit))):
        refill, _ = await guarded(further)
        passed = [key for key in further if kept(key, refill[key])]
        dropped += len(further) - len(passed)
        served |= {key: refill[key] for key in passed[: limit - len(served)]}
    left_out = tuple(
        replace(answer, decision=replace(answer.decision, row=None))
        for key in counted
        if not (answer := answers[key]).dropped
    )
    return RankedRead(served, left_out, history, window, len(candidates) - dropped)


@dataclass(frozen=True, slots=True)
class HistoryGuard:
    """What `memory.history` withholds, so that it lists a revision, a delete aside,
    only where a read of that exact version would serve it or answer with its marker,
    and returns its text only where that read would."""

    memory_key: str
    # Keys no version of which is listed: the erasure fence drops the key, or `head_verdict` answers
    # anything but `serve` (`pending` too: the version the history lacks may withhold those below).
    hidden: frozenset[KeyId]
    # Per key, the newest version an expiry anonymized, with its redaction time and reason.
    anonymized: dict[KeyId, tuple[int, datetime | None, str]]
    # The (memory_id, version) of each revision whose text matches a deletion.
    refused_rows: frozenset[tuple[str, int]]
    # The (memory_id, version) of each revision the retention window has removed
    # (`aged_out`): an earlier life of a key whose current life the window keeps.
    aged: frozenset[tuple[str, int]] = frozenset()

    def _key(self, r: HistoryVersion) -> KeyId:
        return (r.agent, r.user_id, r.session_id, self.memory_key)

    def _marker(self, r: HistoryVersion) -> tuple[int, datetime | None, str] | None:
        mark = self.anonymized.get(self._key(r))
        return mark if mark is not None and r.version <= mark[0] else None

    def hides(self, r: HistoryVersion) -> bool:
        """The revision is not listed: nothing of it is returned, probed or audited."""
        return self._key(r) in self.hidden or (r.memory_id, r.version) in self.aged

    def refused(self, r: HistoryVersion) -> bool:
        return (r.memory_id, r.version) in self.refused_rows

    def withholds(self, r: HistoryVersion) -> bool:
        return self._marker(r) is not None or self.refused(r)

    def redacted_at(self, r: HistoryVersion) -> Any:
        mark = self._marker(r)
        return r.redacted_at or (mark[1] if mark else None)

    def redaction_reason(self, r: HistoryVersion) -> str:
        mark = self._marker(r)
        return str(r.redaction_reason or (mark[2] if mark else ""))


async def history_guard(
    org: str, namespace: str, memory_key: str, rows: Sequence[HistoryVersion], started_s: int
) -> HistoryGuard:
    """The guards of a read by exact version, for the versions `memory.history` lists:
    the erasure fence and the head check per key (`head_verdict`, the test a read by
    key applies), the retention window per version (`aged_out`, likewise), the newest
    anonymized version, and the refusal probe on each text that would be returned."""
    if not rows:
        return HistoryGuard(memory_key, frozenset(), {}, frozenset())
    now = utc_now()
    scope = request_scope()
    by_key: dict[KeyId, list[HistoryVersion]] = {}
    for r in rows:
        by_key.setdefault((r.agent, r.user_id, r.session_id, memory_key), []).append(r)
    ids = list(by_key)
    with sequential_reads():
        bounds, heads, registration = await store.bounds_and_heads(
            org, namespace, ids, max(r.version for r in rows), scope=scope
        )
    window = _window(registration, now)
    fence = await _fence(org, namespace, started_s)
    hidden = frozenset(
        key
        for key, versions in by_key.items()
        if fence.drops(versions, key)
        or head_verdict(heads.get(key), bounds.get(key), window, now) != "serve"
    )
    aged = frozenset((r.memory_id, r.version) for r in rows if aged_out(r.created_at, window, now))
    anonymized: dict[KeyId, tuple[int, datetime | None, str]] = {}
    for key, bound in bounds.items():
        through = bound.anonymized_through
        if through is None:
            continue
        # The marker's time is read with the bounds: a page of a period, or one a
        # cursor continues, may start below the anonymized version.
        at = next((r for r in by_key[key] if r.version == through), None)
        anonymized[key] = (
            through,
            bound.anonymized_at,
            str(at.redaction_reason) if at is not None else ANONYMIZED_REASON,
        )
    guard = HistoryGuard(memory_key, hidden, anonymized, frozenset(), aged)
    # A version at or below its key's newest delete is retained history of a deleted
    # key: only an erasure's refusal withholds it.
    groups: dict[tuple[str, bool], list[HistoryVersion]] = {}
    for key, versions in by_key.items():
        held = bounds.get(key)
        last_delete = None if held is None else held.last_delete
        for r in versions:
            if guard.hides(r) or not r.value or r.redacted_at is not None or guard.withholds(r):
                continue
            retained = last_delete is not None and r.version <= last_delete
            groups.setdefault((r.user_id, retained), []).append(r)
    ch = get_client()
    refused: set[tuple[str, int]] = set()

    async def matches(user_id: str, erasure_only: bool, members: list[HistoryVersion]) -> bool:
        return await refusal_store.refused_values(
            ch,
            (org, namespace, user_id),
            [read_memory_value(r.value) for r in members],
            erasure_only=erasure_only,
        )

    for (user_id, erasure_only), members in groups.items():
        if not await matches(user_id, erasure_only, members):
            continue
        for r in members:
            if len(members) == 1 or await matches(user_id, erasure_only, [r]):
                refused.add((r.memory_id, r.version))
    return replace(guard, refused_rows=frozenset(refused))


# -- shared copies ------------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class SharedCopy:
    """A shared copy a read at a record bound may serve, before its text is read."""

    memory_key: str
    # The version that was current at the bound.
    version: int
    # `deleted`: the copy was demoted since. A demote records no request to remove
    # content, so the copy is served and marked.
    since: Since
    superseded_at: datetime | None


@dataclass(frozen=True, slots=True)
class SharedSet:
    """The shared copies of a namespace at a record bound, with no text read, and what
    the history of shared copies cannot answer for there."""

    # By key.
    copies: dict[str, SharedCopy] = field(default_factory=dict)
    # The oldest version stamp the history holds in the namespace; 0 when it holds none.
    oldest: int = 0
    # The time asked is before that version, or the history holds none while the
    # namespace shares a copy: no copy is served.
    before_history: bool = False
    # The live copies written at or before the time asked that the history does not
    # hold: written before the history began and unchanged since.
    predate: int = 0
    # The copies whose current row the history does not hold yet.
    pending: int = 0

    @property
    def retained_from(self) -> datetime | None:
        """When the oldest version the history holds was recorded; None for none."""
        return bound_time(self.oldest) if self.oldest else None

    def kind(self) -> KindCoverage:
        return kind_coverage("shared", retained_from=self.retained_from)

    def gaps(self) -> list[Gap]:
        """`before_retained_history`, for the whole kind or with the number of copies
        that predate the history, and `pending` with its number."""
        gaps: list[Gap] = []
        if self.before_history:
            gaps.append(Gap(kind="shared", reason="before_retained_history"))
        elif self.predate:
            gaps.append(Gap(kind="shared", reason="before_retained_history", count=self.predate))
        if self.pending:
            gaps.append(Gap(kind="shared", reason="pending", count=self.pending))
        return gaps


def judge_shared(
    keys: Sequence[store.SharedKey], heads: Mapping[str, tuple[int, bool]], record_ns: int
) -> SharedSet:
    """The shared copies at `record_ns`, from the history's row of each key (`keys`)
    and the current row of each key (`heads`: its version, and whether it is retired).

    A key is served when the history holds a row of it at or below the bound, that row
    is not a demote's, and the head check passes. The head check serves nothing for a
    key with no current row (the copy was deleted), for a current row that is retired
    where the history's row at that version is not (an erasure stamped it in place), and
    for a current row the history's newest row is not; each is absent and uncounted. A
    current row above the history's newest is counted as `pending`. That count stays
    after an erasure removed a later version of the key: the erased version's current
    row, retired in place, is above the history's newest row as a demote the history has
    not received is, and `heads` cannot tell the two apart. The copy of the bound stays
    unserved and counted, which errs toward an answer that says it may be incomplete;
    telling them apart would need a mark the erasure writes.

    A key the history's rows do not share at the bound is counted as `pending` too when
    its current row is live and above the history's newest, and that newest is at or
    below the bound: the rows the history lacks may hold a promote at or below the
    bound. A history that holds a row of the key above the bound holds every row below
    it. A retired current row of such a key is not counted: an erasure stamps the
    current row in place and deletes its row from the history, which leaves this state
    for good.

    A time before the history's first row in the namespace serves nothing, and so does
    an empty history beside a live copy. After it, a live copy at or below the bound
    that the history holds no row of was written before the history began: it is
    counted and not served, since text is read from the history alone."""
    live = {key: version for key, (version, retired) in heads.items() if not retired}
    if not keys:
        return SharedSet(before_history=bool(live))
    oldest = min(k.first for k in keys)
    if record_ns < oldest:
        return SharedSet(oldest=oldest, before_history=True)
    held = {k.memory_key for k in keys}
    unheld = [version for key, version in live.items() if key not in held]
    predate = sum(version <= record_ns for version in unheld)
    pending = len(unheld) - predate
    copies: dict[str, SharedCopy] = {}
    for k in keys:
        head = heads.get(k.memory_key)
        if head is None:
            continue
        version, retired = head
        if not k.at_k:
            continue
        if k.retired_at_k:
            if not retired and version > k.newest and k.newest == k.at_k:
                pending += 1
        elif version > k.newest:
            pending += 1
        elif version == k.newest and retired == k.retired_now:
            since: Since = (
                "current" if k.at_k == k.newest else "deleted" if k.retired_now else "changed"
            )
            copies[k.memory_key] = SharedCopy(
                k.memory_key,
                k.at_k,
                since,
                version_time(k.next_after) if k.next_after else None,
            )
    return SharedSet(copies, oldest, False, predate, pending)


async def shared_at_each(
    org: str, namespace: str, record_bounds: Sequence[int], prefix: str = ""
) -> list[SharedSet]:
    """The namespace's shared copies at each of `record_bounds` (`judge_shared`), read
    with no text: the history's row of each key at each bound, then the current row of
    each key, which no bound narrows and one statement reads for them all. With
    `prefix`, only the keys that start with it are read and judged, so the gaps count
    no other copy. A shared copy lies under no user, so a caller whose read scope is
    narrowed to a user or a session reads none, as with no time field. A store that
    fails fails the request."""
    if not row_in_read_scope(request_scope(), *_SHARED_IDENTITY):
        return [SharedSet() for _ in record_bounds]
    with sequential_reads(), caller_shaped(narrow=NARROW_SEARCH):
        keys = [await store.shared_keys(org, namespace, bound, prefix) for bound in record_bounds]
        heads = await store.shared_heads(org, namespace, prefix)
    return [
        judge_shared(found, heads, bound) for found, bound in zip(keys, record_bounds, strict=True)
    ]


async def shared_at(org: str, namespace: str, record_ns: int, prefix: str = "") -> SharedSet:
    """The namespace's shared copies under `prefix` at `record_ns` (`shared_at_each`)."""
    return (await shared_at_each(org, namespace, [record_ns], prefix))[0]


async def shared_fenced(org: str, namespace: str, started_s: int) -> bool:
    """Whether an erasure that was unfinished when the read started, or has finished
    since, may reach the namespace's shared copies. Any that may reach the namespace
    does: a copy is tied to its users through `promoted_from`, and through summaries
    that only the saga resolves, so a user's erasure may remove any copy. A ledger that
    cannot be read fails the request."""
    fence = await _fence(org, namespace, started_s)
    return fence.whole or bool(fence.users)


@dataclass(frozen=True, slots=True)
class SharedServed:
    """A shared copy as a read at a record bound serves it."""

    copy: SharedCopy
    # The row of the history of shared copies, every column.
    row: dict[str, Any]
    # The text matches a deletion and is not served.
    refused: bool = False


async def _shared_refused(
    org: str, namespace: str, rows: Mapping[str, tuple[SharedCopy, dict[str, Any]]]
) -> set[str]:
    """The keys of `rows` whose text is not served: it matches a refusal, by the
    read-only digest probe, or the copy's `promoted_from` proves no source user. A copy
    is probed in the scope of each user its `promoted_from` may name, as a promotion
    is; with no user proved there is no scope to probe, and a refusal recorded under a
    user could match the text, so the copy is withheld, as a write treats a source it
    cannot prove. A copy demoted since is retained history, which only an erasure's
    refusal withholds, as a retirement is judged. A group that matches is probed a copy
    at a time."""
    from server.core.hashing import served_row_value
    from server.memory.domain.promotion_source import promotion_users

    groups: dict[tuple[str, bool], list[str]] = {}
    refused: set[str] = set()
    for key, (copy, row) in rows.items():
        users = promotion_users(list(row.get("promoted_from") or []), org, namespace)
        if users is None:
            refused.add(key)
            continue
        for user in sorted(users):
            groups.setdefault((user or "-", copy.since == "deleted"), []).append(key)
    ch = get_client()

    async def matches(user: str, erasure_only: bool, keys: Sequence[str]) -> bool:
        return await refusal_store.refused_values(
            ch,
            (org, namespace, user),
            [served_row_value(rows[key][1]) for key in keys],
            erasure_only=erasure_only,
        )

    for (user, erasure_only), keys in groups.items():
        left = [key for key in keys if key not in refused]
        if not left or not await matches(user, erasure_only, left):
            continue
        for key in left:
            if len(left) == 1 or await matches(user, erasure_only, [key]):
                refused.add(key)
    return refused


async def serve_shared(
    org: str, namespace: str, copies: Sequence[SharedCopy], started_s: int, *, limit: int
) -> dict[str, SharedServed] | None:
    """The first `limit` of `copies` the history serves, with their text, as the guards
    of a read of the past serve them, by key and in the order given; None when the
    erasure fence hides every shared copy of the namespace.

    The text is read from the history of shared copies alone. A copy the history no
    longer holds, and one whose value a redaction scrubbed, is absent and takes none of
    the `limit` places: the statement that reads the text passes it. The ledger is
    read after the content statement, so an erasure that started during it is seen. A
    text that matches a refusal is served as a marker with no text. Nothing is
    written: no touch, no credit, no stored answer. A store, a ledger or a probe that
    fails fails the request."""
    with sequential_reads(), caller_shaped(narrow=NARROW_SEARCH):
        rows = await store.shared_rows(
            org, namespace, [(c.memory_key, c.version) for c in copies], limit
        )
    if await shared_fenced(org, namespace, started_s):
        return None
    held = {
        c.memory_key: (c, row)
        for c in copies
        if (row := rows.get((c.memory_key, c.version))) is not None
    }
    refused = await _shared_refused(org, namespace, held) if held else set()
    return {key: SharedServed(copy, row, key in refused) for key, (copy, row) in held.items()}


@dataclass(frozen=True, slots=True)
class SharedVersions:
    """What named versions of a namespace's shared copies answer now."""

    # By (key, version): the copies served. A version the guards hide is absent.
    served: dict[tuple[str, int], SharedServed] = field(default_factory=dict)
    # The (key, version) pairs asked that the history of shared copies holds.
    held: frozenset[tuple[str, int]] = frozenset()
    # The current row of each key asked: its version, and whether it is retired.
    heads: dict[str, tuple[int, bool]] = field(default_factory=dict)
    # By key: the lowest version the read names of a key that holds more versions than
    # it names. A version below it may be held and not named.
    cut: dict[str, int] = field(default_factory=dict)


async def shared_versions_served(
    org: str, namespace: str, asked: Sequence[tuple[str, int]], started_s: int
) -> SharedVersions:
    """The shared copies of the namespace at exactly the versions named, each a key and
    a version of its copy, as a read at that record bound serves them: under the head
    check of `judge_shared`, and the fence and the probe of `serve_shared`. A version
    the history of shared copies does not hold, a demote's row, and a copy those
    guards hide are not served, as a version that never existed. A caller whose read
    scope is narrowed to a user or a session reads none. A fence over the shared copies
    serves none and hides the current rows, and still names the versions the history
    holds (`held`): a caller that took a fenced version for one the history never held
    would answer it with another text. Nothing is written. A store, a ledger or a probe
    that fails fails the request."""
    asked = list(dict.fromkeys(asked))
    if not asked or not row_in_read_scope(request_scope(), *_SHARED_IDENTITY):
        return SharedVersions()
    keys = list(dict.fromkeys(key for key, _ in asked))
    with sequential_reads():
        ladder, cut = await store.shared_ladder(org, namespace, keys)
        heads = await store.shared_heads(org, namespace, keys=list(ladder)) if ladder else {}
    held = frozenset(
        (key, version)
        for key, version in asked
        if any(v == version for v, _ in ladder.get(key, []))
    )
    if not held:
        return SharedVersions(cut=cut)
    # One round serves at most one version of a key: the served set is by key.
    rounds: list[dict[str, SharedCopy]] = [{}]
    for key, version in asked:
        if (key, version) not in held:
            continue
        judged = judge_shared(
            [store.shared_key_at(key, ladder[key], version)],
            {key: heads[key]} if key in heads else {},
            version,
        )
        copy = judged.copies.get(key)
        if copy is None:
            continue
        free = next((r for r in rounds if key not in r), None)
        if free is None:
            free = {}
            rounds.append(free)
        free[key] = copy
    out: dict[tuple[str, int], SharedServed] = {}
    for copies in rounds:
        # The first round reads the ledger whatever it serves: a fence hides every
        # copy and the current rows too.
        served = await serve_shared(
            org, namespace, list(copies.values()), started_s, limit=max(len(copies), 1)
        )
        if served is None:
            return SharedVersions(held=held, cut=cut)
        out |= {(key, found.copy.version): found for key, found in served.items()}
    return SharedVersions(out, held, heads, cut)


def _not_searched(kinds: Sequence[Kind]) -> list[KindCoverage]:
    return [KindCoverage(kind=kind, level="none", reason=_NOT_SEARCHED) for kind in kinds]


def shared_coverage(
    instants: Instants,
    namespace: str,
    shared: SharedSet,
    *,
    searched: Sequence[Kind],
    cut: bool,
) -> Coverage:
    """What a search of the namespace's shared copies alone covers: the kind with where
    its history starts and its gaps, `pending` while the time asked is not settled and
    `cut` when candidates may be missing. A shared copy has no validity columns: it is
    judged by the record time alone and counted under no basis."""
    gaps = shared.gaps()
    if not instants.settled and not shared.pending:
        gaps.append(Gap(kind="shared", reason="pending"))
    if cut:
        gaps.append(Gap(kind="shared", reason="cut"))
    return build_coverage(
        instants,
        namespace=namespace,
        kinds=[shared.kind(), *_not_searched(searched)],
        gaps=gaps,
        todays=["ranking", "vectors", "access"],
        retention_days=None,
        searched=True,
    )
