"""Durable refusal policy and admission fences shared by writers and erasers."""

from __future__ import annotations

import hashlib
import json
import re
from collections.abc import (
    AsyncIterator,
    Awaitable,
    Callable,
    Iterable,
    Iterator,
    Mapping,
    Sequence,
)
from contextlib import (
    AbstractAsyncContextManager,
    AsyncExitStack,
    asynccontextmanager,
    nullcontext,
)
from contextvars import ContextVar
from dataclasses import dataclass
from datetime import UTC
from functools import partial
from typing import Any

from server.core import lease_writes, leases, pg, rmt_carry
from server.core.ch import sequential_reads, set_query_tag, write_limit_s
from server.core.ch_params import chunks
from server.core.ch_writes import batched_insert_settings, committed_insert_settings
from server.core.datetimes import naive_utc_now
from server.core.errors import BackendUnavailableError, ChecksRequiredError, ValidationError
from server.core.hashing import hash_text, served_row_value, sha256_value
from server.core.repo_base import _CHClient
from server.core.vectors.index import state as index_state
from server.erasure.domain.ledger_sql import LIVE_SESSION_ROWS
from server.erasure.domain.scopes import may_cover_intake
from server.memory.domain import refusals
from server.memory.domain.vector_index import MEMORY_INDEX

# Protocol constant: a deletion takes every stripe of its scopes, a publication one stripe
# of each of its scopes; every build must use the same number.
_STRIPES = 32
_GATE = "memory_gate/"
# The most unfinished erasures one policy read lists, erasures of other single namespaces
# and other namespaces' sessions left out; a full page holds back intake
# (`_wait_for_erasures`).
# not a setting: it bounds one read, past which the check fails closed.
_ERASURE_ROWS = 100
_writer: Callable[[], str] | None = None
_shared_permit: ContextVar[tuple[str, str, str, str] | None] = ContextVar(
    "shared_refusal_permit", default=None
)


class RefusalLocked(pg.PostgresUnavailableError):
    """An erasure holds, or waits for, a namespace's or a user's `user_erasure` refusal
    lock (`lock_postgres`). Raised before any statement that writes, so nothing was sent;
    the answer stays the retryable 503 of a Postgres outage."""


class ErasureUnfinished(BackendUnavailableError):
    """An unfinished erasure may reach the rows a write checks (`_wait_for_erasures`).
    Raised before anything is sent: the write was not tried, so a sender counts no attempt
    for it and holds back only that scope. `whole_namespace` is false only when session
    erasures refuse it, which reach their own sessions' rows: a send of the namespace's
    other sessions may land."""

    def __init__(self, message: str = "", *, whole_namespace: bool = False) -> None:
        super().__init__(message)
        self.whole_namespace = whole_namespace


_CH_SCOPE = (
    "((scope_kind IN ('identity','erased_identity') AND scope_value={ns:String} "
    "AND user_id={uid:String}) "
    "OR (scope_kind='namespace' AND scope_value={ns:String}) "
    "OR (scope_kind='user_id' AND scope_value={uid:String}))"
)

_CH_ERASURE_SCOPE = _CH_SCOPE.replace("('identity','erased_identity')", "('erased_identity')")


def _lease_client(ch: _CHClient) -> _CHClient:
    return ch


def _admission_wait_s() -> float:
    return write_limit_s()


def use_writer(writer: Callable[[], str]) -> None:
    global _writer
    _writer = writer


def _scope(kind: str, org: str, value: str) -> str:
    return json.dumps([kind, org, value], separators=(",", ":"))


def _name(scope: str, stripe: int) -> str:
    return "memory_refusal/" + hashlib.sha256(scope.encode()).hexdigest() + f"/{stripe}"


def _gate(scope: str) -> str:
    return _GATE + hashlib.sha256(scope.encode()).hexdigest()


def _stripes(scope: str) -> tuple[str, ...]:
    return tuple(_name(scope, n) for n in range(_STRIPES))


def _group(scope: str) -> leases.SlotGroup:
    return leases.SlotGroup(gate=_gate(scope), slots=_stripes(scope))


def _row_scopes(row: Mapping[str, Any]) -> tuple[str, str, str]:
    """The organization, namespace and user scopes of a row."""
    org, ns, uid = str(row["org"]), str(row["namespace"]), str(row.get("user_id") or "-")
    return _scope("org", org, ""), _scope("namespace", org, ns), _scope("user_id", org, uid)


def fence_slots(rows: Sequence[Mapping[str, Any]]) -> list[leases.SlotGroup]:
    """A publication's refusal fence: one stripe of each scope its rows are in, any free
    one, while no deletion holds the scope's gate. Its row count does not matter: a
    deletion takes every stripe of its scope, so any one excludes it."""
    scopes = {scope for row in rows for scope in _row_scopes(row)}
    return [_group(scope) for scope in sorted(scopes)]


def forget_fence(rows: Sequence[Mapping[str, Any]]) -> lease_writes.Exclusive:
    """A forget takes the gate and every stripe of its user's scope, or of its
    namespace's at user id '-', and one free stripe of each other scope its rows are in,
    chosen when the take reaches that scope.

    A forget's refusal binds the writes of its namespace and user id, and each of them
    holds a stripe of both scopes. User id '-' is the default agents share across
    namespaces, so a '-' forget takes its namespace: narrower when an org's '-' writes
    span namespaces, wider in one that also has named-user writes, which then wait for the
    forget though its refusal binds none."""
    whole: set[str] = set()
    other: set[str] = set()
    for row in rows:
        org, ns, user = _row_scopes(row)
        whole.add(ns if str(row.get("user_id") or "-") == "-" else user)
        other.update((org, ns, user))
    other -= whole
    return lease_writes.Exclusive(
        gates=tuple(sorted(_gate(scope) for scope in whole)),
        names=tuple(sorted(name for scope in whole for name in _stripes(scope))),
        slots=tuple(_group(scope) for scope in sorted(other)),
    )


def erasure_fence(org: str, kind: str, value: str) -> lease_writes.Exclusive:
    """The gate and every stripe of the erased scope. A user erasure takes the
    organization's too: its `erased_identity` refusals bind writers its capture finds only
    as it runs."""
    scopes = [_scope(kind, org, value)]
    if kind == "user_id":
        scopes.append(_scope("org", org, ""))
    return lease_writes.Exclusive(
        gates=tuple(sorted(_gate(scope) for scope in scopes)),
        names=tuple(sorted(name for scope in scopes for name in _stripes(scope))),
    )


def assert_shared_publication(row: Mapping[str, Any], *, vector: bool = False) -> None:
    if row.get("tombstoned_at") is not None:
        return
    digest = row.get("content_sha256") if vector else sha256_value(served_row_value(row))
    if _shared_permit.get() != (row["org"], row["namespace"], row["memory_key"], digest):
        raise ValidationError("A promotion requires its live source's admission")


async def _refuse_unchecked_publication(
    ch: _CHClient, source: Any, target_key: str, identity: tuple[str, ...]
) -> None:
    """Refuse to publish `source`'s content under `target_key` of the shared layer while
    a required regression suite of the namespace that will serve it holds that content:
    409 `CHECKS_REQUIRED`, or 503 when the suites did not answer. Content the live shared
    row already holds is no new content and passes under any answer, so a repair of a
    shared row's vector is never refused; that row is read only when the check would
    otherwise refuse."""
    from server.memory.domain import suite_gate
    from server.memory.store import suite_gate as suite_reads
    from server.memory.store.shared import fetch_shared

    # The hash the publication permit binds and a runner records results under.
    sha = sha256_value(source.value)
    pair = (str(source.org), str(source.namespace), target_key, sha)
    answer = await suite_reads.read_pairs(pair[0], pair[1], [(target_key, sha)], ch)
    try:
        check = suite_gate.verdict(pair, answer)
    except suite_gate.Unanswered:
        check = None  # not read: 503 below, unless the content is already shared
    else:
        if check is None:
            return
    shared = await fetch_shared(pair[0], pair[1], target_key, strong=True, ch=ch)
    if (
        shared is not None
        and shared["tombstoned_at"] is None
        and sha256_value(served_row_value(shared)) == sha
    ):
        return
    if check is None:
        raise BackendUnavailableError(suite_gate.SUITES_UNREAD)
    # A source graded `high` is refused before this check, so the hash is served.
    raise ChecksRequiredError(
        [suite_gate.hold(pair, check, high=False, identity=identity)],
        narrowed=answer.narrowed,
    )


@asynccontextmanager
async def source_publication(
    ch: _CHClient, source: Any, target_key: str, *, refusal_users: set[str] | None = None
) -> AsyncIterator[Callable[[bool], None]]:
    from server.memory.domain.temporal_sql import SERVED_STATUSES
    from server.memory.store import pg_memory
    from server.memory.store.reads import memory_rows_by_identity_keys
    from server.memory.store.rows import build_memory_version_row, identity_key
    from server.memory.store.write_fence import lease_name

    if (
        source.status not in SERVED_STATUSES
        or source.requires_review
        or source.tombstoned_at
        or source.sensitivity == "high"
    ):
        raise ValidationError("Only an approved live source can be promoted")
    row = build_memory_version_row(source)
    key = identity_key(row)
    # Before the fence: a refused promotion takes no admission fence of its source key.
    await _refuse_unchecked_publication(ch, source, target_key, key)
    # On ClickHouse every value writer of the source key holds its `memory_insert/` fence,
    # so holding it too keeps a relabel out between the head check below and the shared
    # send. Under Postgres the locked head read orders the two, and writers take no such
    # fence there.
    key_fence = [] if pg.enabled() else [lease_name(key)]
    async with lease_writes.fenced_many(
        key_fence, slots=fence_slots([row]), ch=_lease_client(ch), wait_s=_admission_wait_s()
    ) as mark:
        async with AsyncExitStack() as stack:
            conn = None
            if pg.enabled():
                durable = await pg_memory.heads_by_keys(
                    [key], include_tombstoned=True, durable=True
                )
                if not pg_memory.unchanged(source, durable.get(key)):
                    raise pg_memory.AdmissionContendedError("The promotion's source changed")
                conn = await stack.enter_async_context(pg.transaction())
                await lock_postgres(conn, [row])
                heads = await pg_memory.heads_on_connection(conn, [key], lock=True)
                await check_postgres(conn, [row])
            else:
                heads = {
                    k: build_memory_version_row(h)
                    for k, h in (
                        await memory_rows_by_identity_keys(
                            [key], ch=ch, sequential=True, include_tombstoned=True
                        )
                    ).items()
                }
                await check_clickhouse(ch, [row])
            if refusal_users is not None and (
                not refusal_users
                or await _shared_values_refused(
                    ch,
                    conn,
                    [{**row, "user_id": user or "-"} for user in refusal_users],
                    erasure_only=False,
                )
            ):
                raise _refused()
            if not pg_memory.unchanged(source, heads.get(key)):
                raise pg_memory.AdmissionContendedError("The promotion's source changed")
            token = _shared_permit.set(
                (source.org, source.namespace, target_key, sha256_value(source.value))
            )
            try:
                yield mark
            finally:
                _shared_permit.reset(token)


@asynccontextmanager
async def shared_retirement(ch: _CHClient, row: Mapping[str, Any]) -> AsyncIterator[bool]:
    """A delayed shared tombstone cannot restore bytes removed by erasure."""
    from server.memory.domain.promotion_source import promotion_users

    users = promotion_users(list(row.get("promoted_from") or []), row["org"], row["namespace"])
    base = content_policy_row(row, served_row_value(row))
    sources = [{**base, "user_id": user or "-"} for user in sorted(users)] if users else [base]
    async with (
        lease_writes.fenced_many(
            [], slots=fence_slots([base]), ch=_lease_client(ch), wait_s=_admission_wait_s()
        ) as mark,
        AsyncExitStack() as stack,
    ):
        conn = await stack.enter_async_context(pg.transaction()) if pg.enabled() else None
        if conn is not None:
            await lock_postgres(conn, [base])
        erased = await _shared_values_refused(ch, conn, sources)
        from server.memory.store.shared import fetch_shared

        head = await fetch_shared(
            row["org"], row["namespace"], row["memory_key"], strong=True, ch=ch
        )
        publish = bool(users) and head is not None and not erased
        mark(True)
        if not publish:
            await _delete_old_shared(ch, row)
            mark(False)
        yield publish
        mark(False)


async def _delete_old_shared(ch: _CHClient, row: Mapping[str, Any]) -> None:
    """The key's rows below the retirement, in the table and in the history of shared
    copies: a read at a past record time serves no copy whose source cannot be proved."""
    set_query_tag("memory.retire_orphan_shared")
    params = {c: row[c] for c in ("org", "namespace", "memory_key", "version")}
    await ch.execute(
        "DELETE FROM loom.shared WHERE org={org:String} "
        "AND namespace={namespace:String} AND memory_key={memory_key:String} "
        "AND version < {version:UInt64}",
        params=params,
        settings={"lightweight_deletes_sync": 2},
    )
    await ch.execute(
        "DELETE FROM loom.shared_versions WHERE org = {org:String} "
        "AND namespace = {namespace:String} AND memory_key = {memory_key:String} "
        "AND version < {version:UInt64}",
        params=params,
        settings={"lightweight_deletes_sync": 2},
    )


async def _shared_values_refused(
    ch: _CHClient, conn: Any, sources: Sequence[Mapping[str, Any]], *, erasure_only: bool = True
) -> bool:
    refused = False
    inspected = [refusals.inspect(value) for value in _readings(sources[0])]
    keys = {(str(row["org"]), str(row["namespace"]), str(row["user_id"])) for row in sources}
    with sequential_reads():
        for key in sorted(keys):
            set_query_tag("memory.shared_consent")
            refused |= (
                await _matches_postgres(conn, key, inspected, erasure_only=erasure_only)
                if conn is not None
                else await _matches_clickhouse(ch, key, inspected, erasure_only=erasure_only)
            )
    return refused


def _readings(row: Mapping[str, Any]) -> list[Any]:
    """The value `row` serves and, where its JSON column alone parses to another value,
    that one too. A build that reads the column alone records a deleted row under the
    digest of the column's object and checks a row by it, so a record holds the digests
    of both readings and a check inspects both."""
    served = served_row_value(row)
    encoded = row.get("value_json")
    if not isinstance(row.get("value"), str) or encoded == row["value"]:
        return [served]
    column = served_row_value({"value_json": encoded})
    return [served] if column is None or column == served else [served, column]


def _policy(
    rows: Sequence[Mapping[str, Any]],
    *,
    scope_kind: str = "identity",
    scope_value: str | None = None,
) -> list[dict[str, Any]]:
    if _writer is None:
        raise RuntimeError("Refusal policy writer is not wired")
    result = []
    for row in rows:
        if row.get("value_truncated"):
            raise ValidationError("A complete value is required to record refusal policy")
        values = _readings(row)
        if row.get("capture_kind") == "metadata" and values[0] in (None, "", {}, []):
            continue
        fingerprints: set[refusals.Fingerprint] = set()
        for value in values:
            fingerprints.update(
                refusals.payload_fingerprints(value)
                if row.get("capture_kind") == "payload"
                else refusals.fingerprint(value)
            )
        for kind, units, digest in sorted(fingerprints):
            result.append(
                {
                    **{
                        c: str(row.get(c) or "-")
                        for c in ("org", "namespace", "agent", "user_id", "session_id")
                    },
                    "scope_kind": scope_kind,
                    "scope_value": scope_value
                    if scope_value is not None
                    else str(row["namespace"]),
                    "actor": _writer() or "process:memory_refusal",
                    "source_class": "derived",
                    "kind": kind,
                    "units": units,
                    "digest": digest,
                    "created_at": naive_utc_now(),
                }
            )
    return result


def _recording_policy(rows: Sequence[Mapping[str, Any]], **scope: Any) -> list[dict[str, Any]]:
    policy = _policy(rows, **scope)
    if scope.get("scope_kind") == "user_id":
        others = [r for r in rows if str(r.get("user_id") or "-") != scope.get("scope_value")]
        policy += _policy(others, scope_kind="erased_identity")
    return policy


_Key = tuple[str, str, str]


def _group_key(row: Mapping[str, Any]) -> _Key:
    return (str(row["org"]), str(row["namespace"]), str(row.get("user_id") or "-"))


def _live_groups(rows: Sequence[Mapping[str, Any]]) -> dict[_Key, list[Any]]:
    groups: dict[_Key, list[Any]] = {}
    for row in rows:
        if row.get("tombstoned_at") is None:
            groups.setdefault(_group_key(row), []).extend(
                refusals.inspect(v) for v in _readings(row)
            )
    return groups


def _live_sessions(rows: Sequence[Mapping[str, Any]]) -> dict[_Key, frozenset[str]]:
    """The session ids of each group's live rows: a session erasure holds back intake of
    its own session's rows only (`scopes.may_cover_intake`)."""
    found: dict[_Key, set[str]] = {}
    for row in rows:
        if row.get("tombstoned_at") is None:
            found.setdefault(_group_key(row), set()).add(str(row.get("session_id") or "-"))
    return {key: frozenset(ids) for key, ids in found.items()}


def _wait_for_erasures(
    rows: Sequence[Mapping[str, Any]], namespace: str, sessions: frozenset[str]
) -> None:
    """Refuse intake while the policy read lists (units -1) an unfinished erasure that may
    reach rows of `namespace` whose session ids are `sessions` (`scopes.may_cover_intake`),
    or a full page of them. The refusal holds the whole namespace unless only readable
    session scopes reach the rows."""
    erasures = [
        (str(r["erasure_type"]), str(r["erasure_value"])) for r in rows if int(r["units"]) < 0
    ]
    full = len(erasures) >= _ERASURE_ROWS
    if full or any(may_cover_intake(*e, namespace, sessions) for e in erasures):
        # Asked about no session, an erasure answers yes only if it reaches every row of
        # the namespace; a readable session scope reaches only its own session's rows.
        whole = full or any(may_cover_intake(*e, namespace, ()) for e in erasures)
        raise ErasureUnfinished(
            "Memory intake waits for an unfinished erasure that may reach it",
            whole_namespace=whole,
        )


def _sizes(rows: Sequence[Mapping[str, Any]]) -> list[int]:
    return [int(r["units"]) for r in rows if int(r["units"]) >= 0]


def _scans(inspected: list[Any], sizes: list[int]) -> list[refusals.Scan]:
    """One scan per inspected value: each literal length to look for at every position,
    and the anchors when the scope holds one (size 0)."""
    lengths = [n for n in sizes if n > 0]
    return [refusals.Scan(value, lengths, anchored=0 in sizes) for value in inspected]


def _candidates(scans: list[refusals.Scan]) -> list[refusals.Fingerprint]:
    return sorted(set().union(*(scan.candidates for scan in scans)))


def _anchors(scans: list[refusals.Scan]) -> list[str]:
    return sorted({digest for scan in scans for digest in scan.anchors})


def _passages(scans: list[refusals.Scan], hits: set[tuple[int, str]]) -> list[Any]:
    return sorted(set().union(*(scan.passages(hits) for scan in scans)))


def _max_units(inspected: list[Any]) -> int:
    return max((len(words) for _, texts in inspected for words in texts), default=0)


def _refused() -> ValidationError:
    return ValidationError("The value is refused by a previous deletion", reason="forgotten")


def _check_groups(
    rows: Sequence[Mapping[str, Any]],
) -> Iterator[tuple[_Key, list[Any], bool, frozenset[str]]]:
    """Each (org, namespace, user_id) group's inspected values, whether the group is of
    retired rows, and its session ids: the live rows' groups, then the retired rows'."""
    dead = [{**r, "tombstoned_at": None} for r in rows if r.get("tombstoned_at") is not None]
    for retired, part in ((False, rows), (True, dead)):
        sessions = _live_sessions(part)
        for key, values in _live_groups(part).items():
            yield key, values, retired, sessions[key]


def _in_scope(scope: str) -> str:
    return "FROM loom.memory_refusals WHERE org={org:String} AND " + scope


def _probe_params(key: tuple[str, str, str], inspected: list[Any]) -> dict[str, Any]:
    return {
        "org": key[0],
        "ns": key[1],
        "uid": key[2],
        "max": _max_units(inspected),
        "anchor": refusals.ANCHOR,
    }


def _size_legs(in_scope: str) -> str:
    """The two legs that read a scope's sizes: each literal length it holds, and 0 when it
    holds an anchor."""
    # A literal too long to look for everywhere is found through its anchor once it
    # carries the `anchored` mark (`refusals.literal`). The filter names the table's
    # `units`: the bare name is the Int64 output alias.
    return (
        # Named apart from the table's columns: an alias would shadow `scope_value` in WHERE.
        "SELECT DISTINCT toInt64(units) AS units, '' AS erasure_type, "
        f"'' AS erasure_value {in_scope} AND kind='literal' "
        "AND memory_refusals.units <= {max:UInt32} AND (memory_refusals.units <= "
        "{anchor:UInt32} OR (scope_kind, scope_value, user_id, memory_refusals.units, "
        "digest) NOT IN (SELECT scope_kind, "
        f"scope_value, user_id, units, digest {in_scope} AND kind='anchored' "
        "AND units <= {max:UInt32})) "
        "UNION ALL SELECT toInt64(0) AS units, '' AS erasure_type, '' AS erasure_value "
        f"FROM (SELECT 1 {in_scope} AND kind='anchor' AND units <= {{max:UInt32}} LIMIT 1) "
    )


# The unfinished erasures a policy read lists: every one but those of other single
# namespaces and other namespaces' sessions, and a session's for 6 days only (a checkpoint
# its ledger TTL leaves behind never fences again). Every write runs it, and the ledger is
# sorted by id: the org and scope filters go in PREWHERE, so FINAL collapses the org's rows
# only and the other orgs' rows cost their `org` column. Every version of an id carries
# the same org and scope, so filtering them before FINAL keeps each id's newest version.
_CH_OPEN_ERASURES = (
    "SELECT toInt64(-1) AS units, scope_type, scope_value FROM loom.erasure_requests FINAL "
    "PREWHERE org={org:String} AND (scope_type NOT IN ('namespace', 'session') "
    "OR (scope_type = 'namespace' AND scope_value = {ns:String}) "
    "OR (scope_type = 'session' AND JSONExtractString(scope_value, 'namespace') = {ns:String})) "
    "WHERE status IN ('queued', 'in_progress', 'failed') "
    "AND NOT startsWith(failure_reason, 'max_attempts (') "
    f"AND {LIVE_SESSION_ROWS} LIMIT {{erasures:UInt32}}"
)


async def _matches_clickhouse(
    ch: _CHClient,
    key: _Key,
    inspected: list[Any],
    *,
    erasure_only: bool = False,
    wait: bool = True,
    sessions: frozenset[str] = frozenset(),
) -> bool:
    """Whether the policy of `key` refuses any of `inspected`. With `wait`, refuses first
    while an unfinished erasure may reach the group's rows, whose session ids are
    `sessions` (none: a session erasure holds back none of them)."""
    params = _probe_params(key, inspected)
    in_scope = _in_scope(_CH_ERASURE_SCOPE if erasure_only else _CH_SCOPE)
    lengths = await ch.query_all(
        _size_legs(in_scope) + "UNION ALL " + _CH_OPEN_ERASURES,
        params={**params, "erasures": _ERASURE_ROWS},
    )
    if wait:
        _wait_for_erasures(lengths, key[1], sessions)
    return await _matches_sizes(ch, in_scope, params, inspected, _sizes(lengths))


async def _matches_sizes(
    ch: _CHClient, in_scope: str, params: dict[str, Any], inspected: list[Any], sizes: list[int]
) -> bool:
    """The digest match over a scope whose `sizes` are read: the candidates of each
    literal length, then the passages its anchors point at."""
    scans = _scans(inspected, sizes)
    if await _found_clickhouse(ch, in_scope, params, _candidates(scans)):
        return True
    hits: set[tuple[int, str]] = set()
    for batch in chunks(_anchors(scans)):
        rows = await ch.query_all(
            f"SELECT DISTINCT units, toString(digest) AS anchor {in_scope} "
            "AND kind='anchor' AND units <= {max:UInt32} "
            "AND digest IN {anchors:Array(FixedString(64))}",
            params={**params, "anchors": batch},
        )
        hits.update((int(r["units"]), str(r["anchor"])) for r in rows)
    return await _found_clickhouse(ch, in_scope, params, _passages(scans, hits))


async def _found_clickhouse(
    ch: _CHClient, in_scope: str, params: dict[str, Any], candidates: list[Any]
) -> bool:
    for batch in chunks(candidates):
        match = await ch.query_all(
            f"SELECT 1 {in_scope} AND (kind, units, digest) IN "
            "{candidates:Array(Tuple(String,UInt32,FixedString(64)))} LIMIT 1",
            params={**params, "candidates": batch},
        )
        if match:
            return True
    return False


async def check_clickhouse(ch: _CHClient, rows: Sequence[Mapping[str, Any]]) -> None:
    with sequential_reads():
        for key, inspected, erasure_only, sessions in _check_groups(rows):
            if await _matches_clickhouse(
                ch, key, inspected, erasure_only=erasure_only, sessions=sessions
            ):
                raise _refused()


_Member = tuple[int, Any]


async def refused_rows(ch: _CHClient, rows: Sequence[Mapping[str, Any]]) -> list[int]:
    """The positions in `rows` of the rows the policy refuses, for a caller that writes
    the rest: the write fence refuses an insert whole and names no row, so this asks the
    ledger as the fence does: one probe per `(org, namespace, user_id)` group, then by
    halves inside a refusing group, which costs about `2 * k * log2(n)` probes for `k`
    refused rows of `n`. The answer only says which rows to leave out: the insert's own
    fence still decides what is written."""
    groups: dict[tuple[_Key, bool], list[_Member]] = {}
    sessions: dict[tuple[_Key, bool], set[str]] = {}
    for at, row in enumerate(rows):
        group = (_group_key(row), row.get("tombstoned_at") is not None)
        groups.setdefault(group, []).extend(
            (at, refusals.inspect(value)) for value in _readings(row)
        )
        sessions.setdefault(group, set()).add(str(row.get("session_id") or "-"))
    refused: list[int] = []
    async with AsyncExitStack() as stack:
        conn = None
        if pg.enabled():
            conn = await stack.enter_async_context(pg.transaction())
            await lock_postgres(conn, rows)
        else:
            stack.enter_context(sequential_reads())

        async def refuses(key: _Key, retired: bool, part: Sequence[_Member]) -> bool:
            inspected = [value for _, value in part]
            ids = frozenset(sessions[(key, retired)])
            if conn is not None:
                return await _matches_postgres(
                    conn, key, inspected, erasure_only=retired, sessions=ids
                )
            return await _matches_clickhouse(ch, key, inspected, erasure_only=retired, sessions=ids)

        for group, members in groups.items():
            if await refuses(*group, members):
                refused += await _refused_members(partial(refuses, *group), members)
    # A row with two readings is a member twice.
    return sorted(set(refused))


async def _refused_members(
    probe: Callable[[Sequence[_Member]], Awaitable[bool]], members: Sequence[_Member]
) -> list[int]:
    """The positions of the refused members of a set a probe refused. Each half is probed
    in turn; a set whose first half is clean refuses in its second, which takes no probe:
    the ledger only gains rows."""
    if len(members) == 1:
        return [members[0][0]]
    half = len(members) // 2
    first = await probe(members[:half])
    found = await _refused_members(probe, members[:half]) if first else []
    if not first or await probe(members[half:]):
        found += await _refused_members(probe, members[half:])
    return found


async def record_clickhouse(
    ch: _CHClient,
    rows: Sequence[Mapping[str, Any]],
    *,
    scope_kind: str = "identity",
    scope_value: str | None = None,
) -> None:
    policy = _recording_policy(rows, scope_kind=scope_kind, scope_value=scope_value)
    await insert_clickhouse(ch, policy)


async def insert_clickhouse(ch: _CHClient, policy: list[dict[str, Any]]) -> None:
    """Refusal rows as they are, each with every column."""
    if policy:
        await ch.insert(
            "loom.memory_refusals", policy, settings={"async_insert": 0, "wait_for_async_insert": 1}
        )


# Every name tried, in one round trip: false when an erasure holds or waits for any of
# them. The refused writer's transaction ends, releasing the ones it took.
_TRY_SHARED = (
    "SELECT bool_and(pg_try_advisory_xact_lock_shared(hashtextextended(n, 0))) "
    "FROM unnest($1::text[]) AS n"
)


def _writer_locks(org: str, namespace: str, user_id: str) -> list[str]:
    """The refusal locks a writer of `user_id` in `namespace` tries shared: its
    namespace's and the user's `user_erasure` lock, which an erasure page holds alone."""
    return sorted(
        [_scope("namespace", org, namespace), _scope("user_erasure", org, user_id or "-")]
    )


async def lock_postgres(
    conn: Any, rows: Sequence[Mapping[str, Any]], *, forgetting: bool = False
) -> None:
    """A writer's refusal locks, before its generation rows, including empty or new
    namespaces.

    It tries each row's namespace lock and `user_erasure` lock shared, in one statement,
    and does not queue for them: only an erasure page takes them exclusively
    (`lock_erasure`, `lock_namespaces`), and a try-lock fails while one holds or waits for
    them, so the writer answers `RefusalLocked` rather than holding a pooled connection
    for the page. Its user locks, which a forget takes exclusively, and every later lock
    of the transaction wait up to `pg_commit_lock_timeout_ms`."""
    tried: set[str] = set()
    users: dict[str, bool] = {}
    for row in rows:
        org, user = str(row["org"]), str(row.get("user_id") or "-")
        tried.update(_writer_locks(org, str(row["namespace"]), user))
        users[_scope("user_id", org, user)] = forgetting
    if tried and not await conn.fetchval(_TRY_SHARED, sorted(tried)):
        raise RefusalLocked("an erasure holds this scope's writes; retry")
    await pg.bound_lock_waits(conn)
    for name, exclusive in sorted(users.items()):
        await _advisory_lock(conn, name, exclusive=exclusive)


async def lock_erasure(conn: Any, org: str, user_id: str | None = None) -> None:
    """The locks an erasure page takes before it reads its cut, waited for on its own
    connection with no bound. Erasure pages order among themselves on the organization's
    lock, which no writer takes: a namespace erasure's page shares it, and a user
    erasure's page holds it exclusively, so no other erasure removes rows of its cut
    before it holds the cut's namespaces (`lock_namespaces`). A user erasure's page also
    holds the user's `user_erasure` lock, which refuses every write of the user's rows."""
    await _advisory_lock(conn, _scope("org", org, ""), exclusive=user_id is not None)
    if user_id is not None:
        await _advisory_lock(conn, _scope("user_erasure", org, user_id), exclusive=True)


async def lock_namespaces(conn: Any, org: str, namespaces: Iterable[str]) -> None:
    """Each namespace's refusal lock exclusively, in sorted order, after `lock_erasure`:
    a namespace erasure's own namespaces, or the namespaces of a user erasure page's cut,
    where the rows its user's rows fed are."""
    for namespace in sorted(set(namespaces)):
        await _advisory_lock(conn, _scope("namespace", org, namespace), exclusive=True)


async def _advisory_lock(conn: Any, name: str, *, exclusive: bool) -> None:
    fn = "pg_advisory_xact_lock" if exclusive else "pg_advisory_xact_lock_shared"
    await conn.execute(f"SELECT {fn}(hashtextextended($1, 0))", name)


async def try_lock_unerased(conn: Any, org: str, namespace: str, user_id: str) -> bool:
    """Try, shared and without waiting, the refusal locks `lock_postgres` tries for a
    writer of `user_id` in `namespace`, held until the transaction ends: False while an
    erasure holds or waits for either (`lock_erasure`, `lock_namespaces`), holding neither.
    The try runs in a savepoint that a miss rolls back, which gives back the lock it got,
    so an erasure page waiting for that lock does not wait out the caller's transaction."""
    savepoint = conn.transaction()
    await savepoint.start()
    got = bool(await conn.fetchval(_TRY_SHARED, _writer_locks(org, namespace, user_id)))
    if got:
        await savepoint.commit()
    else:
        await savepoint.rollback()
    return got


async def _matches_postgres(
    conn: Any,
    key: _Key,
    inspected: list[Any],
    *,
    erasure_only: bool = False,
    wait: bool = True,
    sessions: frozenset[str] = frozenset(),
) -> bool:
    """`_matches_clickhouse` on Postgres's policy and ledger, through the lookups of the
    batched reads (`_matched_many_postgres`) for one key: the fingerprints and anchors
    are looked up only in the scopes the policy read found holding a row."""
    org, ns, user = key
    longest = _max_units(inspected)
    rows = await conn.fetch(_PG_POLICY, org, ns, [user], longest, refusals.ANCHOR, _ERASURE_ROWS)
    if wait:
        _wait_for_erasures(rows, ns, sessions)
    scopes = [(r["held_kind"], r["holder"], r["kind"], r["units"]) for r in rows if r["units"] >= 0]
    probe = ReadProbe(key, erasure_only=erasure_only, inspected=tuple(inspected))
    (sizes,) = sizes_of([probe], scopes)
    if not sizes:
        return False
    held = {(held_kind, holder) for held_kind, holder, _, _ in scopes}
    scans = _scans(inspected, sizes)
    found, hits = await _probe_postgres(
        conn,
        key,
        held,
        _candidates(scans),
        erasure_only=erasure_only,
        anchors=_anchors(scans),
        longest=longest,
    )
    if found:
        return True
    passages = _passages(scans, hits)
    found, _ = await _probe_postgres(conn, key, held, passages, erasure_only=erasure_only)
    return found


async def _probe_postgres(
    conn: Any,
    key: _Key,
    held: set[tuple[str, str]],
    candidates: Sequence[tuple[Any, ...]],
    *,
    erasure_only: bool,
    anchors: Sequence[str] = (),
    longest: int = 0,
) -> tuple[bool, set[tuple[int, str]]]:
    """Whether a scope of `key` that `held` names holds one of `candidates`, and the
    `anchors` those scopes hold no longer than `longest`, each with its literal's
    length: `_PG_PROBE` per `_PG_PAIRS` of each, so the anchors take no round trip of
    their own."""
    org, ns, user = key
    fingerprints = [(user, item) for item in candidates]
    digests = [(user, (digest,)) for digest in anchors]
    # All of them are the user's own: a point deletion's row refuses them unless the
    # check is erasure-only.
    pairs = dict.fromkeys([*fingerprints, *digests], not erasure_only)
    hits: set[tuple[int, str]] = set()
    for start in range(0, max(len(fingerprints), len(digests)), _PG_PAIRS):
        end = start + _PG_PAIRS
        rows = await conn.fetch(
            _PG_PROBE,
            org,
            ns,
            *_legs(pairs, fingerprints[start:end], held, width=3),
            longest,
            *_legs(pairs, digests[start:end], held, width=1),
        )
        if any(r["found"] for r in rows):
            return True, hits
        hits.update((int(units), str(r["digest"])) for r in rows for units in r["units"])
    return False, hits


async def check_postgres(
    conn: Any, rows: Sequence[Mapping[str, Any]], *, erasure_only: bool = False
) -> None:
    for key, inspected, retired, sessions in _check_groups(rows):
        if await _matches_postgres(
            conn, key, inspected, erasure_only=erasure_only or retired, sessions=sessions
        ):
            raise _refused()


def held_text_rows(rows: Sequence[Mapping[str, Any]]) -> list[dict[str, Any]]:
    """Held writes (their key columns and `v`, the held value) as the rows a refusal
    records, in the shape a commit's check reads, so their text is refused as a committed
    row's."""
    return [content_policy_row(h, h["v"]) for h in rows]


async def record_postgres(
    conn: Any,
    rows: Sequence[Mapping[str, Any]],
    *,
    scope_kind: str = "identity",
    scope_value: str | None = None,
) -> list[dict[str, Any]]:
    """The refusal rows of `rows`, inserted on `conn` and returned."""
    policy = _recording_policy(rows, scope_kind=scope_kind, scope_value=scope_value)
    for row in policy:
        row["created_at"] = row["created_at"].replace(tzinfo=UTC)
    await insert_postgres(conn, policy)
    return policy


async def insert_postgres(conn: Any, policy: Sequence[Mapping[str, Any]]) -> None:
    """Refusal rows as they are, each with every column; one the table holds is kept.
    A second statement adds the 'unmarked' hint of each long literal without its mark."""
    if policy:
        columns = tuple(policy[0])
        placeholders = ",".join(f"${n}" for n in range(1, len(columns) + 1))
        await conn.executemany(
            f"INSERT INTO loom.memory_refusals ({','.join(columns)}) VALUES ({placeholders}) "
            "ON CONFLICT DO NOTHING",
            [tuple(row[c] for c in columns) for row in policy],
        )
        await hint_unmarked(conn, policy)


_HINT_COLUMNS = (
    "org",
    "namespace",
    "agent",
    "user_id",
    "session_id",
    "scope_kind",
    "scope_value",
    "actor",
    "source_class",
    "units",
    "digest",
    "created_at",
)
# The literal's own row under kind 'unmarked', unless the table holds its mark.
_UNMARKED = (
    "INSERT INTO loom.memory_refusals (org, namespace, agent, user_id, session_id, "
    "scope_kind, scope_value, actor, source_class, kind, units, digest, created_at) "
    "SELECT org, namespace, agent, user_id, session_id, scope_kind, scope_value, actor, "
    "source_class, 'unmarked', units, digest, created_at FROM unnest($1::text[], "
    "$2::text[], $3::text[], $4::text[], $5::text[], $6::text[], $7::text[], $8::text[], "
    "$9::text[], $10::integer[], $11::text[], $12::timestamptz[]) AS h(org, namespace, "
    "agent, user_id, session_id, scope_kind, scope_value, actor, source_class, units, "
    "digest, created_at) WHERE NOT EXISTS (SELECT 1 FROM loom.memory_refusals m WHERE "
    "(m.org, m.scope_kind, m.scope_value, m.user_id, m.kind, m.units, m.digest) = "
    "(h.org, h.scope_kind, h.scope_value, h.user_id, 'anchored', h.units, h.digest)) "
    "ON CONFLICT DO NOTHING"
)


async def hint_unmarked(conn: Any, rows: Sequence[Mapping[str, Any]]) -> None:
    """An 'unmarked' hint beside each literal of `rows` longer than ANCHOR whose mark is
    neither in `rows` nor in the table (docs/architecture/memory-consent.md)."""
    marks = {_mark_key(r) for r in rows if r["kind"] == "anchored"}
    unmarked = [
        r
        for r in rows
        if r["kind"] == "literal"
        and int(r["units"]) > refusals.ANCHOR
        and _mark_key(r) not in marks
    ]
    if unmarked:
        await conn.execute(_UNMARKED, *([r[c] for r in unmarked] for c in _HINT_COLUMNS))


def _mark_key(row: Mapping[str, Any]) -> tuple[Any, ...]:
    return tuple(row[c] for c in ("org", "scope_kind", "scope_value", "user_id", "units", "digest"))


def content_policy_row(row: Mapping[str, Any], value: Any) -> dict[str, Any]:
    return {
        **{
            c: str(row.get(c) or "-")
            for c in ("org", "namespace", "agent", "user_id", "session_id")
        },
        "memory_key": str(row.get("memory_key") or row.get("parent_memory_key") or "-"),
        "value_json": json.dumps(value, default=str),
        "value": json.dumps(value, default=str),
        "tombstoned_at": row.get("tombstoned_at"),
    }


async def check_intake(ch: _CHClient, row: Mapping[str, Any], *values: Any) -> None:
    """Refuse content its writer deleted before any of it is stored. Each value is checked
    as the write fence checks one row, in one policy read."""
    policy = [content_policy_row(row, value) for value in values]
    if pg.enabled():
        async with pg.transaction() as conn:
            await lock_postgres(conn, policy)
            await check_postgres(conn, policy)
    else:
        await check_clickhouse(ch, policy)


async def refused_values(
    ch: _CHClient, key: tuple[str, str, str], values: Sequence[Any], *, erasure_only: bool
) -> bool:
    """Whether the refusal policy of `key` (org, namespace, user_id) matches any of
    `values`: the digest match the write fence runs, for a read. It takes no lease, lock
    or transaction and does not wait on an unfinished erasure: the caller has read the
    erasure ledger itself. `erasure_only` matches refusals an erasure recorded and leaves
    out those of a point deletion."""
    inspected = [refusals.inspect(v) for v in values]
    if not inspected:
        return False
    if pg.enabled():
        async with pg.connection() as conn:
            return await _matches_postgres(
                conn, key, inspected, erasure_only=erasure_only, wait=False
            )
    with sequential_reads():
        return await _matches_clickhouse(ch, key, inspected, erasure_only=erasure_only, wait=False)


@dataclass(frozen=True, slots=True)
class ReadProbe:
    """The values a read would serve for one user of a namespace, as the policy inspects
    them, and the scope they are looked for in."""

    # (org, namespace, user_id)
    key: tuple[str, str, str]
    # Refusals an erasure recorded only, leaving out those of a point deletion.
    erasure_only: bool
    inspected: tuple[Any, ...]


def read_probe(
    key: tuple[str, str, str], values: Sequence[Any], *, erasure_only: bool
) -> ReadProbe:
    return ReadProbe(key, erasure_only, tuple(refusals.inspect(v) for v in values))


# The refusal scopes of the users `{uids}` of one namespace: each user's own rows, the
# rows of a deletion of the user everywhere, and the namespace's own scope, which reaches
# every user. One range of the table for any number of users.
_IN_SCOPES = (
    "FROM loom.memory_refusals WHERE org={org:String} AND ("
    "(scope_kind IN ('identity','erased_identity') AND scope_value={ns:String} "
    "AND user_id IN {uids:Array(String)}) "
    "OR (scope_kind='namespace' AND scope_value={ns:String}) "
    "OR (scope_kind='user_id' AND scope_value IN {uids:Array(String)}))"
)
# Whose scope a row lies in: '' for the namespace's own, else the user. Named apart from
# the table's columns: an alias would shadow `scope_value` in WHERE.
_HOLDER = (
    "toString(scope_kind) AS held_kind, multiIf(scope_kind = 'namespace', '', "
    "scope_kind = 'user_id', scope_value, user_id) AS holder"
)

# The `units` of the row that says a probe's scope holds the hash of a whole value. It
# is no length, so the digest match reads it as neither a size nor an anchor.
WHOLE_VALUE = -2


def _reached(probes: Sequence[ReadProbe], held_kind: str, holder: str) -> Iterator[int]:
    """The positions of the probes whose scope holds a row of `held_kind` under `holder`
    (`_HOLDER`): the twin of `_CH_SCOPE` and `_CH_ERASURE_SCOPE` for a row `_IN_SCOPES`
    read. A point deletion's row (`identity`) lies outside an erasure-only probe."""
    for at, probe in enumerate(probes):
        if held_kind == "namespace" or (
            holder == probe.key[2] and (held_kind != "identity" or not probe.erasure_only)
        ):
            yield at


def _scopes_params(probes: Sequence[ReadProbe], uids: Sequence[str]) -> dict[str, Any]:
    """What `_IN_SCOPES` binds for `probes`, all of one namespace, under the users `uids`."""
    scopes = {probe.key[:2] for probe in probes}
    if len(scopes) != 1:
        raise ValueError("a read's refusal probes are of the namespace it reads")
    org, ns = next(iter(scopes))
    longest = max(_max_units(list(probe.inspected)) for probe in probes)
    return {"org": org, "ns": ns, "uids": list(uids), "max": longest, "anchor": refusals.ANCHOR}


def read_sizes_leg(probes: Sequence[ReadProbe], uids: Sequence[str]) -> tuple[str, dict[str, Any]]:
    """One ` UNION ALL` leg for a statement of four columns (`units` and three strings)
    and what it binds: each literal length, anchor and whole-value hash the refusal
    scopes of the users `uids` hold, with the scope that holds it. `sizes_of` gives
    each of `probes` the rows of its own scope. The leg reads one range of the table
    for any number of users: a leg for each probe costs a page of many users more
    than its other statements together."""
    # A literal too long to look for everywhere is found through its anchor once it
    # carries the `anchored` mark (`refusals.literal`). The filter names the table's
    # `units`: the bare name is the Int64 output alias.
    leg = (
        f" UNION ALL SELECT DISTINCT toInt64(units) AS units, {_HOLDER}, "
        f"toString(kind) AS held {_IN_SCOPES} AND (kind = 'value' OR (kind IN ('literal', "
        "'anchor') AND memory_refusals.units <= {max:UInt32})) AND (kind != 'literal' OR "
        "memory_refusals.units <= {anchor:UInt32} OR (scope_kind, scope_value, user_id, "
        "memory_refusals.units, digest) NOT IN (SELECT scope_kind, scope_value, user_id, "
        f"units, digest {_IN_SCOPES} AND kind='anchored' AND units <= {{max:UInt32}}))"
    )
    return leg, _scopes_params(probes, uids)


def sizes_of(
    probes: Sequence[ReadProbe], rows: Sequence[tuple[str, str, str, int]]
) -> list[list[int]]:
    """The sizes each of `probes` finds in its own scope, from the rows `read_sizes_leg`
    read, each `(held_kind, holder, kind, units)`: every literal length no longer than
    the probe's longest text, 0 when the scope holds an anchor that short, and
    `WHOLE_VALUE` when it holds the hash of a whole value, which no size names. A probe
    with no size has nothing in its scope that any text could match, and its digest
    match need not run."""
    longest = [_max_units(list(probe.inspected)) for probe in probes]
    sizes: list[set[int]] = [set() for _ in probes]
    for held_kind, holder, kind, units in rows:
        for at in _reached(probes, held_kind, holder):
            if kind == "value":
                sizes[at].add(WHOLE_VALUE)
            elif units <= longest[at]:
                sizes[at].add(0 if kind == "anchor" else units)
    return [sorted(own) for own in sizes]


async def _found_in_scopes(
    ch: _CHClient,
    probes: Sequence[ReadProbe],
    params: dict[str, Any],
    candidates: Sequence[Sequence[refusals.Fingerprint]],
) -> set[int]:
    """The positions of the probes whose scope holds one of the probe's own
    `candidates`: one statement for all the probes, and one more for each further
    64 KB of fingerprints. A fingerprint only another probe's scope holds is no match."""
    own = [set(mine) for mine in candidates]
    found: set[int] = set()
    for batch in chunks(sorted(set().union(*own))):
        rows = await ch.query_all(
            f"SELECT DISTINCT {_HOLDER}, toString(kind) AS held, toInt64(units) AS size, "
            f"toString(digest) AS hash {_IN_SCOPES} AND (kind, memory_refusals.units, digest) "
            "IN {candidates:Array(Tuple(String,UInt32,FixedString(64)))}",
            params={**params, "candidates": batch},
        )
        for r in rows:
            fingerprint = (str(r["held"]), int(r["size"]), str(r["hash"]))
            found.update(
                at
                for at in _reached(probes, str(r["held_kind"]), str(r["holder"]))
                if fingerprint in own[at]
            )
    return found


async def _matched_in_scopes(
    ch: _CHClient,
    probes: Sequence[ReadProbe],
    params: dict[str, Any],
    scans: Sequence[list[refusals.Scan]],
) -> set[int]:
    """The positions of the probes one of whose `scans` matches in the scopes `params`
    binds: the candidates of every probe in one statement, then the anchors of those
    still unmatched and the passages the anchors found."""
    found = await _found_in_scopes(ch, probes, params, [_candidates(own) for own in scans])
    unmatched = [[] if at in found else own for at, own in enumerate(scans)]
    hits: list[set[tuple[int, str]]] = [set() for _ in probes]
    for batch in chunks(sorted({digest for own in unmatched for digest in _anchors(own)})):
        rows = await ch.query_all(
            f"SELECT DISTINCT {_HOLDER}, toInt64(units) AS size, toString(digest) AS anchor "
            f"{_IN_SCOPES} AND kind='anchor' AND memory_refusals.units <= {{max:UInt32}} "
            "AND digest IN {anchors:Array(FixedString(64))}",
            params={**params, "anchors": batch},
        )
        for r in rows:
            for at in _reached(probes, str(r["held_kind"]), str(r["holder"])):
                hits[at].add((int(r["size"]), str(r["anchor"])))
    return found | await _found_in_scopes(
        ch,
        probes,
        params,
        [_passages(own, hits[at]) if own else [] for at, own in enumerate(unmatched)],
    )


async def refused_sized(
    ch: _CHClient, reads: Sequence[tuple[ReadProbe, Sequence[int]]]
) -> list[bool]:
    """For each `(probe, sizes)`, whether the policy matches any value of the probe, for
    a caller that has read the sizes of the probes' scopes with `read_sizes_leg`: the
    rest of the digest match `refused_values` runs, in one statement for every probe,
    and two more when a scope holds an anchor. No statement is sent when no scope
    returned a row. User ids past one parameter's size are matched a batch at a time,
    each batch for the probes of its own users: a probe's scope is its user's rows and
    the namespace's, which every batch reads."""
    scans = {
        at: _scans(list(probe.inspected), list(sizes))
        for at, (probe, sizes) in enumerate(reads)
        if probe.inspected and sizes
    }
    if not scans:
        return [False] * len(reads)
    probes = [reads[at][0] for at in scans]
    found: set[int] = set()
    with sequential_reads():
        for uids in chunks(sorted({probe.key[2] for probe in probes})):
            batch = set(uids)
            own = [
                scan if probe.key[2] in batch else []
                for probe, scan in zip(probes, scans.values(), strict=True)
            ]
            found |= await _matched_in_scopes(ch, probes, _scopes_params(probes, uids), own)
    matched = [False] * len(reads)
    for at, position in enumerate(scans):
        matched[position] = at in found
    return matched


# Under the Postgres authority a read of the past probes every served key at once
# (`refused_values_many`), and the check of one key (`_matches_postgres`), a write's
# among them, uses the same lookups. A user's own scopes (`identity`, `erased_identity`)
# are read through the primary key. The `user_id` and namespace scopes hold each
# recorded row's own user, so they are read without it, through
# memory_refusals_by_fingerprint and memory_refusals_by_anchor; their text keys are in
# the C collation, so a comparison names it. Each lookup is a subquery that descends one
# index once per scope or tuple: a min() or an aggregate over a key prefix, or a LIMIT 1
# under the whole key. An EXISTS or a LIMIT 1 under a prefix lets the planner read a
# scope's whole range instead.

# Each refusal scope of the users $3 that holds a row, its literal lengths and its
# shortest anchor no longer than the longest text $4, as `sizes_of` reads them. A length
# costs one index descent: any up to ANCHOR ($5), and a longer one only where an
# 'unmarked' hint says the scope holds such a literal without its mark
# (docs/architecture/memory-consent.md).
_PG_SIZES = """
WITH RECURSIVE
own AS MATERIALIZED (
    SELECT k AS scope_kind, u AS holder
    FROM unnest($3::text[]) AS u CROSS JOIN unnest(ARRAY['identity', 'erased_identity']) AS k
    WHERE (SELECT min(r.kind) FROM loom.memory_refusals r
        WHERE r.org = $1 AND r.scope_kind = k AND r.scope_value = $2
        AND r.user_id = u) IS NOT NULL
),
wide AS MATERIALIZED (
    SELECT s.scope_kind, s.scope_value, s.holder
    FROM (SELECT 'user_id'::text, u, u FROM unnest($3::text[]) AS u
        UNION ALL SELECT 'namespace', $2::text, '') AS s(scope_kind, scope_value, holder)
    WHERE (SELECT min(r.kind COLLATE "C") FROM loom.memory_refusals r
        WHERE r.org = $1 AND r.scope_kind COLLATE "C" = s.scope_kind
        AND r.scope_value COLLATE "C" = s.scope_value) IS NOT NULL
),
bands(kind, after, upto) AS (
    VALUES ('literal'::text, 0, least($4::integer, $5::integer)),
        ('unmarked', $5::integer, $4::integer)
),
own_lengths(scope_kind, holder, kind, upto, units) AS (
    SELECT o.scope_kind, o.holder, b.kind, b.upto, (SELECT min(r.units)
        FROM loom.memory_refusals r WHERE r.org = $1 AND r.scope_kind = o.scope_kind
        AND r.scope_value = $2 AND r.user_id = o.holder AND r.kind = b.kind
        AND r.units > b.after AND r.units <= b.upto)
    FROM own o CROSS JOIN bands b
    UNION ALL
    SELECT l.scope_kind, l.holder, l.kind, l.upto, (SELECT min(r.units)
        FROM loom.memory_refusals r WHERE r.org = $1 AND r.scope_kind = l.scope_kind
        AND r.scope_value = $2 AND r.user_id = l.holder AND r.kind = l.kind
        AND r.units > l.units AND r.units <= l.upto)
    FROM own_lengths l WHERE l.units IS NOT NULL
),
wide_lengths(scope_kind, scope_value, holder, kind, upto, units) AS (
    SELECT w.scope_kind, w.scope_value, w.holder, b.kind, b.upto, (SELECT min(r.units)
        FROM loom.memory_refusals r WHERE r.org = $1
        AND r.scope_kind COLLATE "C" = w.scope_kind
        AND r.scope_value COLLATE "C" = w.scope_value AND r.kind COLLATE "C" = b.kind
        AND r.units > b.after AND r.units <= b.upto)
    FROM wide w CROSS JOIN bands b
    UNION ALL
    SELECT l.scope_kind, l.scope_value, l.holder, l.kind, l.upto, (SELECT min(r.units)
        FROM loom.memory_refusals r WHERE r.org = $1
        AND r.scope_kind COLLATE "C" = l.scope_kind
        AND r.scope_value COLLATE "C" = l.scope_value AND r.kind COLLATE "C" = l.kind
        AND r.units > l.units AND r.units <= l.upto)
    FROM wide_lengths l WHERE l.units IS NOT NULL
)
SELECT scope_kind AS held_kind, holder, 'value' AS kind, 0 AS units FROM own
UNION ALL SELECT scope_kind, holder, 'value', 0 FROM wide
UNION ALL SELECT scope_kind, holder, 'literal', units FROM own_lengths WHERE units IS NOT NULL
UNION ALL SELECT scope_kind, holder, 'literal', units FROM wide_lengths WHERE units IS NOT NULL
UNION ALL SELECT o.scope_kind, o.holder, 'anchor', a.units FROM own o
    CROSS JOIN LATERAL (SELECT min(r.units) AS units FROM loom.memory_refusals r
        WHERE r.org = $1 AND r.scope_kind = o.scope_kind AND r.scope_value = $2
        AND r.user_id = o.holder AND r.kind = 'anchor' AND r.units <= $4) AS a
    WHERE a.units IS NOT NULL
UNION ALL SELECT w.scope_kind, w.holder, 'anchor', a.units FROM wide w
    CROSS JOIN LATERAL (SELECT min(r.units) AS units FROM loom.memory_refusals r
        WHERE r.org = $1 AND r.scope_kind COLLATE "C" = w.scope_kind
        AND r.scope_value COLLATE "C" = w.scope_value AND r.kind COLLATE "C" = 'anchor'
        AND r.units <= $4) AS a
    WHERE a.units IS NOT NULL
"""

# The fingerprints a scope holds, each lookup stopping at its first entry: per (scope,
# user, fingerprint) in a user's own scopes, by the whole primary key; per (user,
# fingerprint) in the scope of a deletion of that user everywhere; per fingerprint in
# the namespace's own scope.
_PG_CANDIDATES = """
SELECT t.scope_kind AS held_kind, t.user_id AS holder, t.kind, t.units, t.digest
FROM unnest($3::text[], $4::text[], $5::text[], $6::integer[], $7::text[])
    AS t(scope_kind, user_id, kind, units, digest)
CROSS JOIN LATERAL (SELECT 1 FROM loom.memory_refusals r
    WHERE r.org = $1 AND r.scope_kind = t.scope_kind AND r.scope_value = $2
    AND r.user_id = t.user_id AND r.kind = t.kind AND r.units = t.units
    AND r.digest = t.digest
    LIMIT 1) AS hit
UNION ALL
SELECT 'user_id', t.scope_value, t.kind, t.units, t.digest
FROM unnest($8::text[], $9::text[], $10::integer[], $11::text[])
    AS t(scope_value, kind, units, digest)
CROSS JOIN LATERAL (SELECT 1 FROM loom.memory_refusals r
    WHERE r.org = $1 AND r.scope_kind COLLATE "C" = 'user_id'
    AND r.scope_value COLLATE "C" = t.scope_value AND r.kind COLLATE "C" = t.kind
    AND r.units = t.units AND r.digest COLLATE "C" = t.digest
    LIMIT 1) AS hit
UNION ALL
SELECT 'namespace', '', t.kind, t.units, t.digest
FROM unnest($12::text[], $13::integer[], $14::text[]) AS t(kind, units, digest)
CROSS JOIN LATERAL (SELECT 1 FROM loom.memory_refusals r
    WHERE r.org = $1 AND r.scope_kind COLLATE "C" = 'namespace'
    AND r.scope_value COLLATE "C" = $2 AND r.kind COLLATE "C" = t.kind
    AND r.units = t.units AND r.digest COLLATE "C" = t.digest
    LIMIT 1) AS hit
"""

# The lengths of the anchors no longer than the longest text ($3) a scope holds under
# each digest, the same three lookups through memory_refusals_by_anchor: its digest
# leads the units, which the lookup bounds only from above. `kind = 'anchor'` is in the
# column's own collation, so the planner proves the index's predicate from it. The two
# legs without a user bound the units inside the aggregate: the index holds user_id
# before units, so the bound could not narrow the scan there, and in WHERE Postgres 18
# prices it as a skip scan over user_id and reads memory_refusals_by_fingerprint instead.
_PG_ANCHORS = """
SELECT t.scope_kind AS held_kind, t.user_id AS holder, t.digest, a.units
FROM unnest($4::text[], $5::text[], $6::text[]) AS t(scope_kind, user_id, digest)
CROSS JOIN LATERAL (SELECT array_agg(r.units) AS units FROM loom.memory_refusals r
    WHERE r.org = $1 AND r.scope_kind COLLATE "C" = t.scope_kind
    AND r.scope_value COLLATE "C" = $2 AND r.digest COLLATE "C" = t.digest
    AND r.user_id = t.user_id AND r.kind = 'anchor' AND r.units <= $3) AS a
WHERE a.units IS NOT NULL
UNION ALL
SELECT 'user_id', t.scope_value, t.digest, a.units
FROM unnest($7::text[], $8::text[]) AS t(scope_value, digest)
CROSS JOIN LATERAL (SELECT array_agg(r.units) FILTER (WHERE r.units <= $3) AS units
    FROM loom.memory_refusals r WHERE r.org = $1 AND r.scope_kind COLLATE "C" = 'user_id'
    AND r.scope_value COLLATE "C" = t.scope_value AND r.digest COLLATE "C" = t.digest
    AND r.kind = 'anchor') AS a
WHERE a.units IS NOT NULL
UNION ALL
SELECT 'namespace', '', t.digest, a.units
FROM unnest($9::text[]) AS t(digest)
CROSS JOIN LATERAL (SELECT array_agg(r.units) FILTER (WHERE r.units <= $3) AS units
    FROM loom.memory_refusals r WHERE r.org = $1 AND r.scope_kind COLLATE "C" = 'namespace'
    AND r.scope_value COLLATE "C" = $2 AND r.digest COLLATE "C" = t.digest
    AND r.kind = 'anchor') AS a
WHERE a.units IS NOT NULL
"""


# The policy read of one key (`_matches_postgres`, which a write runs inside the
# commit's locks): `_PG_SIZES` for its one user, and the unfinished erasures that may
# reach its namespace, at most $6 of them, each with units -1 (`_wait_for_erasures`).
_PG_POLICY = (
    "SELECT held_kind, holder, kind, units, NULL::text AS erasure_type, "
    "NULL::text AS erasure_value FROM ("
    + _PG_SIZES
    + ") AS sizes UNION ALL (SELECT NULL, NULL, NULL, -1, scope_type, scope_value "
    "FROM loom.erasure_ledger WHERE org=$1 AND completed_at IS NULL "
    "AND abandoned_at IS NULL "
    # A CASE: Postgres orders no AND/OR operands, and only a session's value is JSON.
    "AND CASE scope_type WHEN 'namespace' THEN scope_value = $2 "
    "WHEN 'session' THEN scope_value::jsonb->>'namespace' = $2 ELSE true END LIMIT $6)"
)


def _shifted(sql: str, *, by: int) -> str:
    """`sql` with each parameter after the org and namespace ($1, $2) numbered `by` later."""
    return re.sub(r"\$(\d+)", lambda m: m[0] if int(m[1]) <= 2 else f"${int(m[1]) + by}", sql)


# A write's probe of one key (`_probe_postgres`), in one statement so that its anchors
# take no round trip of their own inside the commit's locks: whether a scope holds one
# of its fingerprints, by `_PG_CANDIDATES`' lookups, and the anchors the scopes hold, by
# `_PG_ANCHORS`'. The anchors' parameters after the org and namespace follow the
# candidates' twelve arrays ($3-$14): their $3, the longest text, becomes $15.
_PG_PROBE = (
    "SELECT true AS found, NULL::integer[] AS units, NULL::text AS digest WHERE EXISTS ("
    + _PG_CANDIDATES
    + ") UNION ALL SELECT false, held.units, held.digest FROM ("
    + _shifted(_PG_ANCHORS, by=12)
    + ") AS held"
)

# Pairs of user and fingerprint (or anchor) one statement binds, and the fingerprints
# and the anchors of one write's probe; a pair binds up to four tuples.
# not a setting: it bounds one statement's parameters.
_PG_PAIRS = 2000

_Pair = tuple[str, tuple[Any, ...]]


def _pairs(
    probes: Sequence[ReadProbe], items: Sequence[Iterable[tuple[Any, ...]]]
) -> dict[_Pair, bool]:
    """Each (user, item) of the probes' own `items`, and whether a probe of that user
    that holds it is not erasure-only, so a point deletion's row can refuse it."""
    pairs: dict[_Pair, bool] = {}
    for probe, own in zip(probes, items, strict=True):
        for item in own:
            pair = (probe.key[2], item)
            pairs[pair] = pairs.get(pair, False) or not probe.erasure_only
    return pairs


def _chunked(pairs: dict[_Pair, bool]) -> Iterator[list[_Pair]]:
    ordered = sorted(pairs)
    for start in range(0, len(ordered), _PG_PAIRS):
        yield ordered[start : start + _PG_PAIRS]


def _columns(rows: Sequence[tuple[Any, ...]], width: int) -> list[list[Any]]:
    """The `width` columns of `rows`, empty ones when there is no row."""
    return [[row[at] for row in rows] for at in range(width)]


def _legs(
    pairs: dict[_Pair, bool], chunk: Sequence[_Pair], held: set[tuple[str, str]], *, width: int
) -> list[list[Any]]:
    """The arrays `_PG_CANDIDATES` and `_PG_ANCHORS` bind for `chunk`, whose items are
    `width` columns each, only in the scopes `held` names as holding a row, each
    (held_kind, holder) as `_PG_SIZES` read them. A scope that holds nothing, or an
    empty `chunk`, binds empty arrays."""
    own = [
        ("erased_identity", user, *item)
        for user, item in chunk
        if ("erased_identity", user) in held
    ]
    # A point deletion's row refuses only a probe that is not erasure-only.
    own += [
        ("identity", user, *item)
        for user, item in chunk
        if ("identity", user) in held and pairs[(user, item)]
    ]
    wide = [(user, *item) for user, item in chunk if ("user_id", user) in held]
    shared = sorted({item for _, item in chunk}) if ("namespace", "") in held else []
    # Bound in this order: the own scopes' (scope_kind, user_id, *item), $3-$7 of
    # _PG_CANDIDATES and $4-$6 of _PG_ANCHORS; the scopes everywhere's (user, *item),
    # $8-$11 and $7-$8; the namespace's (*item), $12-$14 and $9.
    return _columns(own, 2 + width) + _columns(wide, 1 + width) + _columns(shared, width)


async def _found_many_postgres(
    conn: Any,
    probes: Sequence[ReadProbe],
    org_ns: tuple[str, str],
    held: set[tuple[str, str]],
    candidates: Sequence[Sequence[refusals.Fingerprint]],
) -> set[int]:
    """The positions of the probes whose scope holds one of the probe's own `candidates`:
    `_found_in_scopes` on Postgres, a statement per `_PG_PAIRS` (user, fingerprint)
    pairs, looked up only in the scopes `held` names."""
    own = [set(mine) for mine in candidates]
    pairs = _pairs(probes, own)
    found: set[int] = set()
    for chunk in _chunked(pairs):
        legs = _legs(pairs, chunk, held, width=3)
        for r in await conn.fetch(_PG_CANDIDATES, *org_ns, *legs):
            fingerprint = (str(r["kind"]), int(r["units"]), str(r["digest"]))
            found.update(
                at
                for at in _reached(probes, str(r["held_kind"]), str(r["holder"]))
                if fingerprint in own[at]
            )
    return found


async def _matched_many_postgres(conn: Any, probes: Sequence[ReadProbe]) -> list[bool]:
    """For each of `probes`, what `_matches_postgres` answers for its key without waiting:
    one statement reads the sizes of every probe's scopes, then, for the probes whose
    scopes hold a row, their candidates, the anchors of those still unmatched and the
    passages the anchors found, `_matched_in_scopes` on Postgres. Each lookup goes only
    to the scopes the sizes statement found holding a row."""
    params = _scopes_params(probes, sorted({probe.key[2] for probe in probes}))
    org_ns = (params["org"], params["ns"])
    rows = await conn.fetch(_PG_SIZES, *org_ns, params["uids"], params["max"], refusals.ANCHOR)
    held = {(str(r["held_kind"]), str(r["holder"])) for r in rows}
    sizes = sizes_of(probes, [(r["held_kind"], r["holder"], r["kind"], r["units"]) for r in rows])
    scans = [
        _scans(list(probe.inspected), own) if own else []
        for probe, own in zip(probes, sizes, strict=True)
    ]
    candidates = [_candidates(own) for own in scans]
    found = await _found_many_postgres(conn, probes, org_ns, held, candidates)
    unmatched = [[] if at in found else own for at, own in enumerate(scans)]
    anchors = _pairs(probes, [[(digest,) for digest in _anchors(own)] for own in unmatched])
    hits: list[set[tuple[int, str]]] = [set() for _ in probes]
    for chunk in _chunked(anchors):
        legs = _legs(anchors, chunk, held, width=1)
        for r in await conn.fetch(_PG_ANCHORS, *org_ns, params["max"], *legs):
            for at in _reached(probes, str(r["held_kind"]), str(r["holder"])):
                hits[at].update((int(units), str(r["digest"])) for units in r["units"])
    passages = [_passages(own, hits[at]) for at, own in enumerate(unmatched)]
    found |= await _found_many_postgres(conn, probes, org_ns, held, passages)
    return [at in found for at in range(len(probes))]


async def refused_values_many(probes: Sequence[ReadProbe]) -> list[bool]:
    """For each of `probes`, all of one namespace, whether the Postgres refusal policy of
    its key matches any of its values: `refused_values` for many keys on one connection,
    in a number of statements bounded by the pairs of user and fingerprint, not by the
    users. No connection is taken when no probe has a value."""
    if not any(probe.inspected for probe in probes):
        return [False] * len(probes)
    async with pg.connection() as conn:
        return await _matched_many_postgres(conn, probes)


async def without_forgotten[T](
    ch: _CHClient, items: Sequence[T], rows: Sequence[Mapping[str, Any]]
) -> tuple[list[T], list[T]]:
    """`items` split into those the fence admits and those whose row in `rows` holds a
    value its writer deleted (`refused_rows`). The fence refuses a whole write for one
    such value; a deletion is a decision, so a caller skips those and writes the rest.
    The fence still checks what is written: a deletion after this read raises there."""
    refused = set(await refused_rows(ch, rows)) if items else set()
    return (
        [item for at, item in enumerate(items) if at not in refused],
        [item for at, item in enumerate(items) if at in refused],
    )


def _raw_content_values(row: Mapping[str, Any]) -> list[Any]:
    values = [
        row[c]
        for c in (
            "content",
            "caption",
            "source_url",
            "source_local_path",
            # loom.memory_user_corrections: a turn row holds none, and takes the lease all the same
            "claim",
            "instruction",
            "excerpt",
        )
        if row.get(c) not in (None, "")
    ]
    metadata = row.get("metadata")
    if isinstance(metadata, str):
        try:
            metadata = json.loads(metadata)
        except (ValueError, TypeError):
            pass
    if metadata not in (None, "", {}, []):
        values.append(metadata)
    return values


async def insert_content_rows(ch: _CHClient, table: str, rows: Sequence[Mapping[str, Any]]) -> None:
    """Refuse raw content under the same policy fences as canonical memory."""
    if table not in {"loom.memory_evidence", "loom.memory_chunks", "loom.memory_user_corrections"}:
        raise ValueError("unsupported refusal-protected content table")
    policy = [content_policy_row(row, _raw_content_values(row)) for row in rows]
    if policy:
        async with publication(ch, policy):
            if table == "loom.memory_evidence":
                await ch.insert(
                    "loom.memory_evidence",
                    [dict(r) for r in rows],
                    settings=batched_insert_settings(),
                )
            elif table == "loom.memory_chunks":
                await ch.insert(
                    "loom.memory_chunks",
                    [dict(r) for r in rows],
                    settings=committed_insert_settings(),
                )
            else:
                await ch.insert(
                    "loom.memory_user_corrections",
                    [dict(r) for r in rows],
                    settings=committed_insert_settings(),
                )


def _holds(head: Mapping[str, Any], digest: str) -> bool:
    """Whether `digest` is the hash of the value `head` holds: as a read serves it (a
    verification, a restore) or as its text holds it (every write), which differ where
    the JSON column does not render the object as written. Never the head's stored hash:
    a redaction keeps it. A text nested past what the parser reads has one form."""
    if digest == sha256_value(served_row_value(head)):
        return True
    try:
        return digest == sha256_value(served_row_value({"value": head.get("value")}))
    except RecursionError:
        return False


async def _embedding_sources(
    ch: _CHClient, rows: Sequence[Mapping[str, Any]]
) -> tuple[list[Mapping[str, Any]], list[Mapping[str, Any]]]:
    from server.memory.store import pg_memory
    from server.memory.store.reads import memory_rows_by_identity_keys
    from server.memory.store.rows import build_memory_version_row, identity_key

    keys = [identity_key(r) for r in rows]
    if pg.enabled():
        heads = await pg_memory.heads_by_keys(keys, include_tombstoned=True, durable=True)
    else:
        found = (
            await memory_rows_by_identity_keys(
                keys, ch=ch, sequential=True, include_tombstoned=True
            )
            if keys
            else {}
        )
        heads = {k: build_memory_version_row(h) for k, h in found.items()}
    accepted: list[Mapping[str, Any]] = []
    sources: list[Mapping[str, Any]] = []
    for row in rows:
        head = heads.get(identity_key(row))
        if row.get("tombstoned_at") is not None:
            accepted.append(row)
            if head is not None:
                sources.append(head)
            continue
        digest = hash_text(row.get("content_sha256"))
        if (
            head is not None
            and head.get("tombstoned_at") is None
            and _holds(head, digest)
            and row.get("status", "active") == head.get("status", "active")
        ):
            accepted.append(row)
            sources.append(head)
    return accepted, sources


def _publication_values(
    sources: Sequence[Mapping[str, Any]], admitted: Sequence[Mapping[str, Any]], *, embeddings: bool
) -> list[Mapping[str, Any]]:
    from server.memory.store.rows import identity_key

    admitted_keys = {identity_key(r) for r in admitted}
    values = [s for s in sources if not embeddings or identity_key(s) in admitted_keys]
    if embeddings:
        values.extend(
            content_policy_row(row, row["content_excerpt"])
            for row in admitted
            if row.get("tombstoned_at") is None and row.get("content_excerpt")
        )
    return values


def _unfenced(uncertain: bool) -> None:
    """A send with no fence leaves nothing to expire, whatever its outcome."""


@asynccontextmanager
async def publication(
    ch: _CHClient,
    rows: Sequence[Mapping[str, Any]],
    *,
    embeddings: bool = False,
    committed: bool = False,
    retired: list[dict[str, Any]] | None = None,
    delivered: bool = False,
) -> AsyncIterator[Sequence[Mapping[str, Any]]]:
    """Hold the policy admission through the complete memory/vector send.

    Under Postgres a delivery's send (`delivered`) takes no fence, only the refusal locks
    and checks: its delivery lease bounds it (`pg_lease.leased`), and an erasure waits
    that lease out before `memory.refusals.delivered` captures what it landed. One sent
    outside a lease raises before any refusal lock or insert. Every other sender, and every
    sender under ClickHouse alone, holds the fence through its send."""
    unfenced = delivered and pg.enabled()
    if unfenced and not rmt_carry.sent_under_lease():
        # Nothing would bound when its insert starts, so the capture could miss it.
        raise RuntimeError("a delivery's send runs under its delivery lease (pg_lease.leased)")
    fence: AbstractAsyncContextManager[Callable[[bool], None]] = (
        nullcontext(_unfenced)
        if unfenced
        else lease_writes.fenced_many(
            [], slots=fence_slots(rows), ch=_lease_client(ch), wait_s=_admission_wait_s()
        )
    )
    async with fence as mark:
        if pg.enabled():
            from server.memory.store import pg_memory
            from server.memory.store.rows import identity_key

            # A durable read must finish before any bytes it returned can be published.
            admitted, sources = await _embedding_sources(ch, rows) if embeddings else (rows, rows)
            async with pg.transaction() as conn:
                await lock_postgres(conn, rows)
                if embeddings:
                    current = await pg_memory.heads_on_connection(
                        conn, [identity_key(r) for r in rows], lock=True
                    )
                    # A usage fold between the two reads changes only the counters, which
                    # `pg_memory.unchanged` ignores.
                    unchanged = {
                        identity_key(r)
                        for r in sources
                        if pg_memory.unchanged(r, current.get(identity_key(r)))
                    }
                    admitted = [
                        r
                        for r in admitted
                        if identity_key(r) in unchanged
                        or (
                            r.get("tombstoned_at") is not None
                            and identity_key(r) not in current
                            and identity_key(r) not in {identity_key(s) for s in sources}
                        )
                    ]
                    sources = [r for r in sources if identity_key(r) in unchanged]
                if embeddings:
                    admitted = await _embedding_retirements(
                        ch, admitted, sources, mark, retired, conn=conn
                    )
                await check_postgres(
                    conn,
                    _publication_values(sources, admitted, embeddings=embeddings),
                    # Authority commits enforce point refusal before becoming history.
                    erasure_only=committed and not embeddings,
                )
                mark(True)
                yield admitted
                mark(False)
        else:
            admitted, sources = await _embedding_sources(ch, rows) if embeddings else (rows, rows)
            if embeddings:
                admitted = await _embedding_retirements(ch, admitted, sources, mark, retired)
            await check_clickhouse(
                ch, _publication_values(sources, admitted, embeddings=embeddings)
            )
            mark(True)
            yield admitted
            mark(False)


async def _embedding_retirements(
    ch: _CHClient,
    rows: Sequence[Mapping[str, Any]],
    sources: Sequence[Mapping[str, Any]],
    mark: Callable[[bool], None],
    retired: list[dict[str, Any]] | None,
    *,
    conn: Any = None,
) -> list[Mapping[str, Any]]:
    from server.memory.domain.redaction_lineage import is_content_hash
    from server.memory.store.embeddings import _bare_tombstone
    from server.memory.store.rows import identity_key

    heads = {identity_key(r): r for r in sources}
    accepted: list[Mapping[str, Any]] = []
    for row in rows:
        if row.get("tombstoned_at") is None:
            accepted.append(row)
            continue
        head = heads.get(identity_key(row))
        values = _readings(head) if head is not None else []
        if row.get("content_excerpt"):
            values.append(row["content_excerpt"])
        inspected = refusals.inspect(values)
        digest = hash_text(row.get("content_sha256"))
        if is_content_hash(digest):
            inspected[0].add(("value", 0, digest))
        key = (str(row["org"]), str(row["namespace"]), str(row.get("user_id") or "-"))
        with sequential_reads():
            erased = (
                await _matches_postgres(conn, key, [inspected], erasure_only=True)
                if conn is not None
                else await _matches_clickhouse(ch, key, [inspected], erasure_only=True)
            )
            if head is None or erased:
                mark(True)
                await _delete_old_vector(ch, row)
                mark(False)
                if retired is not None:
                    retired.append(dict(row))
                continue
            refused = (
                await _matches_postgres(conn, key, [inspected])
                if conn is not None
                else await _matches_clickhouse(ch, key, [inspected])
            )
        accepted.append(
            _bare_tombstone(dict(row), int(row["version"]), naive_utc_now()) if refused else row
        )
    return accepted


async def _delete_old_vector(ch: _CHClient, row: Mapping[str, Any]) -> None:
    """Clean an orphan without introducing a row after a physical erasure, and ask the
    memory vector index to drop the copies of what it deleted (`request_purge`): the
    publication holds its locks here, so the drop is left to the index build."""
    set_query_tag("memory.retire_orphan_vector")
    await ch.execute(
        "DELETE FROM loom.memory_embeddings WHERE org={org:String} "
        "AND namespace={namespace:String} AND agent={agent:String} AND user_id={user_id:String} "
        "AND session_id={session_id:String} AND scope={scope:String} "
        "AND embedding_model={embedding_model:String} AND memory_key={memory_key:String} "
        "AND version < {version:UInt64}",
        params={
            c: row[c]
            for c in (
                "org",
                "namespace",
                "agent",
                "user_id",
                "session_id",
                "scope",
                "embedding_model",
                "memory_key",
                "version",
            )
        },
        settings={"lightweight_deletes_sync": 2},
    )
    await index_state.request_purge(
        MEMORY_INDEX, str(row["org"]), str(row["namespace"]), actor="process:memory-refusals", ch=ch
    )
