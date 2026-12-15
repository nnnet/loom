"""Statements over loom.memory_code_links (a memory's links to the code it is about)
and loom.memory_code_link_queue (the memory writes the link worker reads)."""

from __future__ import annotations

import asyncio
import time
from collections import defaultdict
from collections.abc import Mapping, Sequence
from dataclasses import replace
from datetime import datetime
from typing import Any, cast, get_origin, get_type_hints

from server.code.domain.anchor_rows import FollowRow
from server.core import pg
from server.core.ch_params import chunks, fitting
from server.core.datetimes import naive_utc_now
from server.core.final_reads import keyed_by_index
from server.core.key_range import after_key_params, after_key_sql
from server.core.repo_base import _CHClient, _default_client, query_all_sliced
from server.core.schema import link_queue_view
from server.core.tombstone_purge import purge_tombstones
from server.memory.domain.code_link_keys import IDENTITY, LINK_KEY, REF_KEY, QueuePosition
from server.memory.domain.temporal_sql import served_status_sql
from server.memory.store import pg_memory
from server.memory.store.rows import IdentityKey
from server.memory.store.sql import FILE_LISTING_VISIBLE
from server.settings import settings

TABLE = "loom.memory_code_links"
# The PR and issue refs (`server.memory.store.event_refs`), which the sweep, the drop of
# erased memories' rows and the queue's heads read too; named here so the two stores stay
# apart.
REFS_TABLE = "loom.memory_event_refs"


class LinkRow(FollowRow):
    """A row of loom.memory_code_links, read or to write; `memory_id` as text. The follow
    columns are `FollowRow`'s."""

    namespace: str
    memory_id: str
    memory_key: str
    agent: str
    user_id: str
    session_id: str
    inputs_hash: str
    complete: int
    policy_due: int
    suggestion: str
    judged_hash: str
    checked_at: datetime
    tombstoned_at: datetime | None


# the columns whose default is not their type's empty value
_DEFAULTS: dict[str, Any] = {"user_id": "-", "session_id": "-", "complete": 1, "state": "fresh"}


def _empty(hint: Any) -> Any:
    return [] if get_origin(hint) is list else {str: "", int: 0}.get(hint)


LINK_COLS: dict[str, Any] = {
    name: _DEFAULTS.get(name, _empty(hint)) for name, hint in get_type_hints(LinkRow).items()
}


class PendingLink(LinkRow):
    expired: int  # older than the days `pending` was asked for


def _links(rows: list[dict[str, Any]]) -> list[LinkRow]:
    """Link rows read back, `memory_id` (a UUID) as text."""
    for r in rows:
        r["memory_id"] = str(r["memory_id"])
    return cast(list[LinkRow], rows)


_LIVE = f"FROM {TABLE} FINAL WHERE tombstoned_at IS NULL"


def link_row(base: LinkRow | None = None, *, follows: int | None = None, **fields: Any) -> LinkRow:
    """A full link row: `base` (a row read back) with `fields` over it, a fresh version;
    with `follows`, the version right after that one, so any write made since it wins."""
    if unknown := fields.keys() - LINK_COLS.keys():
        raise TypeError(f"no such link column: {', '.join(sorted(unknown))}")
    read: Mapping[str, object] = base or {}
    row = {k: read.get(k, d) for k, d in LINK_COLS.items()} | fields
    row["checked_at"] = row["checked_at"] or naive_utc_now()
    row["version"] = time.time_ns() if follows is None else follows + 1
    return cast(LinkRow, row)


async def insert(rows: list[LinkRow], *, ch: _CHClient | None = None) -> None:
    """Write `rows`; where an org had a recent erasure, delete those of gone memories again."""
    if not rows:
        return
    ch = ch or _default_client()
    await ch.insert(TABLE, cast(list[dict[str, Any]], rows))
    await drop_rows_of_erased(ch, TABLE, cast(list[Mapping[str, Any]], rows))


async def drop_rows_of_erased(ch: _CHClient, table: str, rows: Sequence[Mapping[str, Any]]) -> None:
    """Delete the rows of `table` (keyed by org and memory_id) just written for memories
    that are gone, in the orgs with a recent erasure: a writer that read before it would
    bring back what it removed. `sweep_page` retries what this misses."""
    by_org: dict[str, set[str]] = defaultdict(set)
    for r in rows:
        by_org[r["org"]].add(r["memory_id"])
    erasing = await erasing_orgs(ch, sorted(by_org))
    await _drop_unlinkable(
        ch, {org: ids for org, ids in by_org.items() if org in erasing}, table=table
    )


async def erasing_orgs(ch: _CHClient, orgs: list[str]) -> set[str]:
    """The orgs among `orgs` with an erasure not finished, or finished in the last day; a
    failed one that is never retried stops counting a day after it ended. A session saga
    does not count: it removes no memory a link or an instruction ref points at."""
    rows = await ch.query_all(
        "SELECT DISTINCT org FROM loom.erasure_requests FINAL WHERE org IN {orgs:Array(String)} "
        "AND (completed_at IS NULL OR completed_at > now() - INTERVAL 1 DAY) "
        "AND scope_type != 'session'",
        params={"orgs": orgs},
    )
    return {str(r["org"]) for r in rows}


_KEY_COLUMNS = LINK_KEY
_KEY = ", ".join(LINK_KEY)


def _key_types(key: Sequence[str]) -> tuple[str, ...]:
    """The ClickHouse types of a sort key's columns: `memory_id` a UUID, the rest text."""
    return tuple("UUID" if c == "memory_id" else "String" for c in key)


_KEY_TYPES = _key_types(LINK_KEY)


# rows a sweep page reads per memory write a pass links: a key-only read
SWEEP_ROWS_PER_WRITE = 10
# the sort key of each table the sweep pages through
_SORT_KEY = {TABLE: LINK_KEY, REFS_TABLE: REF_KEY}


async def sweep_page(
    after: tuple[str, ...] | None,
    limit: int,
    *,
    table: str = TABLE,
    ch: _CHClient | None = None,
) -> tuple[tuple[str, ...] | None, int]:
    """Drop unlinkable memories' rows and old tombstones among the next `limit` ×
    `SWEEP_ROWS_PER_WRITE` rows of `table` (the links, or the PR and issue refs) after
    `after`, in the order of its sort key; returns the next page's start (None at the
    table's end) and the memories."""
    ch = ch or _default_client()
    rows_per_page = int(limit) * SWEEP_ROWS_PER_WRITE
    key = _SORT_KEY[table]
    columns = ", ".join(key)
    since = f"WHERE {after_key_sql(key, _key_types(key))}" if after else ""
    rows = await ch.query_all(
        # memory_id as stored: an alias of that name would be what WHERE and ORDER BY
        # read, a String against the cursor's UUID
        f"SELECT {columns} FROM {table} {since} ORDER BY {columns} LIMIT {{lim:UInt32}}",
        params={"lim": rows_per_page, **after_key_params(after or ())},
    )
    by_org: dict[str, set[str]] = defaultdict(set)
    for r in rows:
        by_org[str(r["org"])].add(str(r["memory_id"]))
    dropped = await _drop_unlinkable(ch, by_org, table=table)
    keys = [tuple(r[c] for c in key) for r in rows]
    await purge_tombstones(ch, table, tuple(zip(key, _key_types(key), strict=True)), keys)
    full = len(rows) == rows_per_page
    last = tuple(str(rows[-1][c]) for c in key) if full else None
    return last, dropped


async def _drop_unlinkable(
    ch: _CHClient, by_org: dict[str, set[str]], *, table: str = TABLE
) -> int:
    """Delete the rows of `table` (the links unless given) older than this read of the
    memories in `by_org` that are unlinkable: gone, tombstoned, or a raw tool observation
    (a key that starts `obs:`); returns how many memories that was. Under Postgres the
    heads are read there, for every org at once (`_drop_unlinkable_pg`)."""
    if pg.enabled():
        return await _drop_unlinkable_pg(ch, by_org, table=table)
    dropped = 0
    for org, ids in by_org.items():
        before = time.time_ns()
        linkable = await query_all_sliced(
            ch,
            "SELECT DISTINCT toString(memory_id) AS mid FROM loom.memory FINAL "
            "WHERE org = {org:String} AND memory_id IN {ids:Array(UUID)} "
            "AND tombstoned_at IS NULL AND NOT startsWith(memory_key, 'obs:')",
            {"org": org, "ids": sorted(ids)},
            "ids",
        )
        unlinkable = sorted(ids - {str(r["mid"]) for r in linkable})
        for part in chunks(unlinkable):
            await ch.execute(
                f"DELETE FROM {table} WHERE org = {{org:String}} "
                "AND memory_id IN {ids:Array(UUID)} AND version < {before:UInt64} "
                "SETTINGS lightweight_deletes_sync = 2",
                params={"org": org, "ids": part, "before": before},
            )
        dropped += len(unlinkable)
    return dropped


async def _drop_unlinkable_pg(ch: _CHClient, by_org: dict[str, set[str]], *, table: str) -> int:
    """`_drop_unlinkable` from the Postgres heads: one durable read of every org's
    memories and one DELETE of the unlinkable ones, under one version bound taken before
    the read. A link made from a committed head stays while its row is still to be
    published to ClickHouse."""
    before = time.time_ns()
    ids = [(org, mid) for org, mids in by_org.items() for mid in mids]
    unlinkable = sorted(set(ids) - await pg_memory.linkable_ids(ids))
    for part in chunks(unlinkable):
        await ch.execute(
            f"DELETE FROM {table} WHERE (org, memory_id) IN {{ids:Array(Tuple(String, UUID))}} "
            "AND version < {before:UInt64} SETTINGS lightweight_deletes_sync = 2",
            params={"ids": part, "before": before},
        )
    return len(unlinkable)


def tombstones(rows: Sequence[LinkRow]) -> list[LinkRow]:
    """`rows` deleted, each one version above the row read (`link_row`): a write made
    since it was read is newer and stays. A tombstone keeps no suggestion, a rewrite of
    the memory's text."""
    now = naive_utc_now()
    return [
        link_row(
            r,
            follows=r["version"],
            tombstoned_at=now,
            checked_at=now,
            suggestion="",
            judged_hash="",
        )
        for r in rows
    ]


def _by_index(filters: str) -> str:
    """The filter clause of a read of the live links by columns the sort key's prefix
    does not reach (`final_reads.keyed_by_index`)."""
    return keyed_by_index(TABLE, _KEY, filters)


async def for_memories(
    org: str, memory_ids: Sequence[str], *, ch: _CHClient | None = None
) -> list[LinkRow]:
    """Live links of these memories."""
    if not memory_ids:
        return []
    rows = await query_all_sliced(
        ch or _default_client(),
        f"SELECT * {_LIVE}" + _by_index("org = {org:String} AND memory_id IN {ids:Array(UUID)}"),
        {"org": org, "ids": sorted({str(i) for i in memory_ids})},
        "ids",
    )
    return _links(rows)


async def for_memories_in(
    memories: Sequence[tuple[str, str]], *, ch: _CHClient | None = None
) -> list[LinkRow]:
    """`for_memories` for (org, memory_id) pairs of any number of orgs, in one read."""
    if not memories:
        return []
    rows = await query_all_sliced(
        ch or _default_client(),
        f"SELECT * {_LIVE}" + _by_index("(org, memory_id) IN {ids:Array(Tuple(String, UUID))}"),
        {"ids": sorted(set(memories))},
        "ids",
    )
    return _links(rows)


async def for_paths(
    org: str,
    code_namespaces: Sequence[str] | None,
    paths: Sequence[str],
    *,
    include_former: bool = False,
    namespaces: Sequence[str] | None = None,
    states: Sequence[str] | None = None,
    ch: _CHClient | None = None,
) -> list[LinkRow]:
    """Live links of `code_namespaces` (None: every one) on `paths`; with
    `include_former`, also those that were there before a move or were made there. Only
    those of the memory `namespaces` and in `states`, when given."""
    ch = ch or _default_client()
    columns = ("path", "former_paths", "anchored_path") if include_former else ("path",)
    narrow = {"namespace": namespaces, "state": states}
    # one read per column, each narrowed by its own index: an OR of them by none
    reads = await asyncio.gather(
        *(_for_code(ch, org, code_namespaces, {column: paths, **narrow}) for column in columns)
    )
    return list({key_of(r): r for rows in reads for r in rows}.values())


async def in_code_namespace(
    org: str, code_namespace: str, *, ch: _CHClient | None = None
) -> list[LinkRow]:
    """Every live link of `code_namespace`."""
    return await _for_code(ch or _default_client(), org, [code_namespace], {})


async def _path_hint_rows(sql: str, params: dict[str, Any], until: float) -> list[dict[str, Any]]:
    remaining = until - time.monotonic()
    if remaining <= 0:
        return []
    limit = settings.code_result_path_hint_rows
    rows = await _default_client().query_all(
        sql,
        params | {"lim": limit + 1},
        settings={
            "max_execution_time": remaining,
            "timeout_before_checking_execution_speed": 0,
            "timeout_overflow_mode": "throw",
        },
    )
    return rows if len(rows) <= limit else []


async def path_hint_links(
    org: str,
    namespaces: Sequence[str],
    trunk: str,
    revisions: list[tuple[str, str]],
    *,
    until: float,
) -> list[dict[str, Any]]:
    """Current-revision link metadata for the files in one source response."""
    if not revisions or fitting(revisions) != revisions:
        return []
    return await _path_hint_rows(
        f"""
        SELECT path, qualified_name, namespace, toString(memory_id) AS mid, inputs_hash,
               checked_commit, start_line, end_line
        {_LIVE} AND org = {{org:String}} AND code_namespace = {{trunk:String}}
          AND path IN {{paths:Array(String)}}
          AND (path, checked_commit) IN {{revisions:Array(Tuple(String, String))}}
          AND namespace IN {{nss:Array(String)}}
          AND complete AND qualified_name != '' AND state IN ('fresh', 'moved')
        LIMIT {{lim:UInt32}}
        """,
        {
            "org": org,
            "trunk": trunk,
            "paths": [path for path, _ in revisions],
            "revisions": revisions,
            "nss": list(namespaces),
        },
        until,
    )


async def path_hint_heads(
    org: str, candidates: list[tuple[str, str]], *, until: float
) -> list[dict[str, Any]]:
    """Eligible memory heads for the hint, without reading their values."""
    if not candidates or fitting(candidates) != candidates:
        return []
    return await _path_hint_rows(
        f"""
        SELECT namespace, user_id, toString(memory_id) AS mid,
               toString(content_sha256) AS sha, tags, files
        FROM loom.memory FINAL
        WHERE org = {{org:String}} AND namespace IN {{nss:Array(String)}}
          AND (namespace, memory_id) IN {{candidates:Array(Tuple(String, UUID))}}
          AND ({FILE_LISTING_VISIBLE}) AND {served_status_sql()}
        LIMIT {{lim:UInt32}}
        """,
        {"org": org, "nss": sorted({ns for ns, _ in candidates}), "candidates": candidates},
        until,
    )


async def for_commits(
    org: str, code_namespaces: Sequence[str], commits: Sequence[str], *, ch: _CHClient | None = None
) -> list[LinkRow]:
    """Live links of `code_namespaces` last checked at one of `commits`."""
    narrow: dict[str, Sequence[str] | None] = {"checked_commit": commits}
    return await _for_code(ch or _default_client(), org, code_namespaces, narrow)


def key_of(r: LinkRow) -> tuple[str, ...]:
    """The table's sort key of link `r`."""
    row = cast(Mapping[str, str], r)
    return tuple(row[c] for c in _KEY_COLUMNS)


# Columns a read narrows by a bloom filter alone: none is in the sort key.
_OFF_KEY = frozenset({"former_paths", "anchored_path"})


async def _for_code(
    ch: _CHClient,
    org: str,
    code_namespaces: Sequence[str] | None,
    narrow: dict[str, Sequence[str] | None],
) -> list[LinkRow]:
    """Live links of `code_namespaces` with each column of `narrow` in its values (None:
    any); the one long list, a pass's changed paths or its commits, bound in slices."""
    where = ["org = {org:String}"]
    params: dict[str, Any] = {"org": org}
    long = ""
    for column, values in {"code_namespace": code_namespaces, **narrow}.items():
        if values is not None:
            bound = f"{{{column}:Array(String)}}"
            # an array column holds any of them
            where.append(
                f"hasAny(former.path, {bound})"
                if column == "former_paths"
                else f"{column} IN {bound}"
            )
            params[column] = list(values)
            if column in ("path", "former_paths", "anchored_path", "checked_commit"):
                long = column
    filters = " AND ".join(where)
    off_key = _OFF_KEY.intersection(narrow)
    sql = f"SELECT * {_LIVE}" + (_by_index(filters) if off_key else f" AND {filters}")
    return _links(
        await query_all_sliced(ch, sql, params, long) if long else await ch.query_all(sql, params)
    )


_UNCOVERED = (
    "{_LIVE} AND org = {{org:String}} AND code_namespace = {{cns:String}} "
    "AND state != 'pending' AND NOT covered AND checked_commit != {{head:String}}"
)


async def uncovered(
    org: str,
    code_namespace: str,
    head: str,
    *,
    after: tuple[str, ...] | None,
    limit: int,
    ch: _CHClient | None = None,
) -> tuple[list[LinkRow], tuple[str, ...] | None]:
    """Up to `limit` live links no pass has covered and not checked at `head`, in key
    order after `after`, and the next page's start (None at the end)."""
    past = f"AND {after_key_sql(_KEY_COLUMNS, _KEY_TYPES)} " if after else ""
    rows = _links(
        await (ch or _default_client()).query_all(
            "SELECT * "
            + _UNCOVERED.format(_LIVE=_LIVE)
            + f" {past}ORDER BY {_KEY} LIMIT {{lim:UInt32}}",
            params={
                "org": org,
                "cns": code_namespace,
                "head": head,
                "lim": int(limit),
                **after_key_params(after or ()),
            },
        )
    )
    return rows, key_of(rows[-1]) if len(rows) == int(limit) else None


async def stale_fingerprints(
    org: str,
    code_namespace: str,
    version: str,
    *,
    after: tuple[str, ...] | None,
    limit: int,
    ch: _CHClient | None = None,
) -> tuple[list[LinkRow], tuple[str, ...] | None]:
    """Up to `limit` live links of the namespace fingerprinted under another `version`,
    in key order after `after`, and the next page's start (None at the end)."""
    since = f"AND {after_key_sql(_KEY_COLUMNS, _KEY_TYPES)} " if after else ""
    rows = _links(
        await (ch or _default_client()).query_all(
            f"SELECT * {_LIVE} AND org = {{org:String}} AND code_namespace = {{cns:String}} "
            f"AND state != 'pending' AND fingerprint_version != {{v:String}} {since}"
            f"ORDER BY {_KEY} LIMIT {{lim:UInt32}}",
            params={
                "org": org,
                "cns": code_namespace,
                "v": version,
                "lim": int(limit),
                **after_key_params(after or ()),
            },
        )
    )
    return rows, key_of(rows[-1]) if len(rows) == int(limit) else None


async def pending(
    org: str,
    code_namespace: str,
    *,
    days: int,
    after: tuple[int, str] | None,
    before: int,
    limit: int,
    ch: _CHClient | None = None,
) -> tuple[list[PendingLink], tuple[int, str] | None]:
    """Read pending names and pre-index markers from the current scan cycle."""
    since = ""
    params: dict[str, Any] = {
        "org": org,
        "cns": code_namespace,
        "days": int(days),
        "before": before,
        "lim": int(limit),
    }
    if after:
        since = "AND (version, scan_digest) > ({after_version:UInt64}, {after_digest:String}) "
        params.update(after_version=after[0], after_digest=after[1])
    # Relinking can give several rows one version. Break ties without persisting
    # the original link key in a cursor that can outlive the memory.
    rows = await (ch or _default_client()).query_all(
        "SELECT *, checked_at < toDateTime(fromUnixTimestamp64Nano(toInt64({before:UInt64}))) "
        "- INTERVAL {days:UInt32} DAY AS expired, "
        "hex(sipHash128(path, qualified_name, namespace, memory_id)) AS scan_digest "
        f"{_LIVE} AND org = {{org:String}} AND code_namespace = {{cns:String}} "
        "AND state = 'pending' AND version < {before:UInt64} "
        f"{since}ORDER BY version, scan_digest LIMIT {{lim:UInt32}} "
        "SETTINGS optimize_move_to_prewhere_if_final = 0",
        params=params,
    )
    nxt = (
        (int(rows[-1]["version"]), str(rows[-1]["scan_digest"]))
        if len(rows) == int(limit)
        else None
    )
    for row in rows:
        row.pop("scan_digest")
    return cast(list[PendingLink], _links(rows)), nxt


async def lost(
    org: str, code_namespace: str, *, days: int, ch: _CHClient | None = None
) -> list[LinkRow]:
    """The namespace's unresolved and missing links that entered that state at most
    `days` ago."""
    rows = await (ch or _default_client()).query_all(
        f"SELECT * {_LIVE} AND org = {{org:String}} AND code_namespace = {{cns:String}} "
        "AND state IN ('unresolved', 'missing') "
        "AND checked_at > now() - INTERVAL {days:UInt32} DAY",
        params={"org": org, "cns": code_namespace, "days": int(days)},
    )
    return _links(rows)


async def policy_due(
    org: str, code_namespace: str, version: str, *, limit: int, ch: _CHClient | None = None
) -> list[str]:
    """Up to `limit` memories with a link of `code_namespace` hashed under rules `version`
    whose policy has yet to run, the longest unchecked first."""
    rows = await (ch or _default_client()).query_all(
        f"SELECT toString(memory_id) AS mid, max(checked_at) AS last_checked {_LIVE} "
        "AND org = {org:String} AND code_namespace = {cns:String} AND policy_due = 1 "
        "AND fingerprint_version = {version:String} "
        "GROUP BY memory_id ORDER BY last_checked, mid LIMIT {lim:UInt32}",
        params={"org": org, "cns": code_namespace, "version": version, "lim": int(limit)},
    )
    return [str(r["mid"]) for r in rows]


async def code_namespaces(
    among: Sequence[tuple[str, str]] | None = None, *, ch: _CHClient | None = None
) -> list[tuple[str, str]]:
    """Every (org, code namespace) holding a live link, and maybe one whose links were
    all tombstoned since: read without FINAL. With `among`, only those of them, read by
    the sort key's prefix."""
    within = (
        "AND (org, code_namespace) IN {among:Array(Tuple(String, String))} "
        if among is not None
        else ""
    )
    rows = await (ch or _default_client()).query_all(
        f"SELECT DISTINCT org, code_namespace FROM {TABLE} WHERE tombstoned_at IS NULL "
        f"{within}ORDER BY org, code_namespace",
        params={"among": sorted(among)} if among is not None else None,
    )
    return [(str(r["org"]), str(r["code_namespace"])) for r in rows]


_HEADS = """
SELECT org, namespace, agent, user_id, session_id, memory_key, actor,
       toString(memory_id) AS mid, value, tags, files,
       toString(content_sha256) AS sha,
       CAST(status AS String) AS status, tombstoned_at,
       pinned, lock_mode, lock_until, verified_by, verified_sha256, verified_at,
       sensitivity, updated_at, memory_type, valid_to, invalid_at, temporal_anchor
FROM loom.memory FINAL
"""
# The `_HEADS` columns a stored row holds under the same name.
_HEAD_FIELDS = (
    "org", "namespace", "agent", "user_id", "session_id", "memory_key", "actor", "value",
    "tags", "files", "tombstoned_at", "pinned", "lock_mode", "lock_until", "verified_by",
    "verified_sha256", "verified_at", "sensitivity", "updated_at", "memory_type", "valid_to",
    "invalid_at", "temporal_anchor",
)  # fmt: skip


def _pg_head(row: Mapping[str, Any]) -> dict[str, Any]:
    """A Postgres head (`pg_memory.decode_head`) in `_HEADS`' columns."""
    head = {c: row.get(c) for c in _HEAD_FIELDS}
    head["mid"] = str(row["memory_id"])
    head["sha"] = str(row["content_sha256"])
    head["status"] = str(row["status"])
    return head


async def served_heads(
    org: str, keys: Sequence[tuple[str, str]], *, ch: _CHClient | None = None
) -> list[dict[str, Any]]:
    """The served memories stored under these (namespace, memory_key) pairs, every
    identity holding one."""
    if not keys:
        return []
    return await (ch or _default_client()).query_all(
        _HEADS + "WHERE org = {org:String} AND (namespace, memory_key) "
        "IN {keys:Array(Tuple(String, String))} "
        "AND tombstoned_at IS NULL AND status IN ('active', 'conflicted')",
        params={"org": org, "keys": sorted(set(keys))},
    )


_QUEUE_KEY = f"(toUnixTimestamp64Micro(queued_at), version, {', '.join(IDENTITY)})"
_POSITION = "Tuple(Int64, UInt64, String, String, String, String, String, String)"


# loom.memory_code_link_queue's TTL: a cursor older than this may have missed writes.
QUEUE_TTL_DAYS = 7


async def queued_memories(
    after: QueuePosition | None,
    limit: int,
    code_namespaces: Sequence[str],
    *,
    lag_s: int,
    ch: _CHClient | None = None,
) -> tuple[list[dict[str, Any]], list[QueuePosition], QueuePosition]:
    """(heads, positions, cutoff) of the writes queued after `after` and `lag_s` before
    now, in queue order, each head with its `pos`. Only heads of memories that may name
    code, except under Postgres, where every head comes back (`_heads`)."""
    ch = ch or _default_client()
    now = await ch.query_one(
        "SELECT toUnixTimestamp64Micro(now64(6) - toIntervalSecond({lag:UInt32})) AS t",
        params={"lag": int(lag_s)},
    )
    cutoff: QueuePosition = (int((now or {})["t"]), 0, "", "", "", "", "", "")
    since = (
        f"AND queued_at >= fromUnixTimestamp64Micro(toInt64({int(after[0])})) "
        f"AND {_QUEUE_KEY} > {{after:{_POSITION}}}"
        if after
        else ""
    )
    entries = await ch.query_all(
        f"""
        SELECT {_QUEUE_KEY} AS pos
        FROM loom.memory_code_link_queue
        WHERE queued_at < fromUnixTimestamp64Micro(toInt64({{cut:Int64}})) {since}
        ORDER BY {_QUEUE_KEY}
        LIMIT {{lim:UInt32}}
        """,
        params={"after": tuple(after) if after else (), "cut": cutoff[0], "lim": int(limit)},
    )
    positions: list[QueuePosition] = [tuple(e["pos"]) for e in entries]
    newest: dict[tuple[str, ...], QueuePosition] = {}
    for p in positions:
        newest[tuple(str(v) for v in p[2:])] = p
    heads = await _heads(ch, list(newest), code_namespaces)
    for h in heads:
        h["pos"] = newest[tuple(str(h[c]) for c in IDENTITY)]
    return heads, positions, cutoff


async def queue_horizon(*, ch: _CHClient | None = None) -> int:
    """The queue time (µs) before which the queue's TTL may have dropped writes."""
    row = await (ch or _default_client()).query_one(
        f"SELECT toUnixTimestamp64Micro(now64(6) - INTERVAL {QUEUE_TTL_DAYS} DAY) AS t"
    )
    return int((row or {})["t"])


async def queue_tail(*, ch: _CHClient | None = None) -> QueuePosition | None:
    """The position of the newest queued write; None when the queue is empty."""
    row = await (ch or _default_client()).query_one(
        f"SELECT {_QUEUE_KEY} AS pos FROM loom.memory_code_link_queue "
        f"ORDER BY {_QUEUE_KEY} DESC LIMIT 1"
    )
    return tuple(row["pos"]) if row else None


async def backfill_page(
    after: tuple[str, ...] | None,
    limit: int,
    code_namespaces: Sequence[str],
    *,
    ch: _CHClient | None = None,
) -> tuple[list[tuple[str, ...]], list[dict[str, Any]]]:
    """A page, in identity order after `after`, of the memories that may name code
    (tagged `repo:`, or written in one of `code_namespaces`) or hold links: the backfill
    of what the queue did not deliver. Returns the page's identities and the head rows
    of those still stored."""
    ch = ch or _default_client()
    params = {"cns": list(code_namespaces), "lim": int(limit), **after_key_params(after or ())}
    # the bound is loom.memory's sort key, so a page starts at the cursor; each leg's own
    # order and limit stop it one page on
    since = f" AND {after_key_sql(IDENTITY, ('String',) * 6)}" if after else ""
    keys = await ch.query_all(
        f"""
        SELECT org, namespace, agent, user_id, session_id, memory_key
        FROM (
            SELECT DISTINCT org, namespace, agent, user_id, session_id, memory_key
            FROM loom.memory
            WHERE tombstoned_at IS NULL
              AND (arrayExists(t -> startsWith(t, 'repo:'), tags)
                   OR namespace IN {{cns:Array(String)}}){since}
            ORDER BY org, namespace, agent, user_id, session_id, memory_key
            LIMIT {{lim:UInt32}}
            UNION DISTINCT
            SELECT DISTINCT org, namespace, agent, user_id, session_id, memory_key
            {_LIVE}{since}
            ORDER BY org, namespace, agent, user_id, session_id, memory_key
            LIMIT {{lim:UInt32}}
        )
        ORDER BY org, namespace, agent, user_id, session_id, memory_key
        LIMIT {{lim:UInt32}}
        """,
        params=params,
    )
    idents = [tuple(str(k[c]) for c in IDENTITY) for k in keys]
    return idents, await _heads(ch, idents)


async def rescan_page(
    ranges: Sequence[tuple[str, str]],
    after: tuple[str, ...] | None,
    limit: int,
    code_namespaces: Sequence[str],
    *,
    ch: _CHClient | None = None,
) -> tuple[list[tuple[str, ...]], list[dict[str, Any]]]:
    """`backfill_page` within `ranges` of loom.memory's sort key, each (org, namespace), or
    (org, '') for a whole org, after `after`; Postgres mode's rescan of repositioned ranges,
    one statement for any number of them. Beside `backfill_page`'s legs it reads the
    identities that hold live PR and issue refs, which lose them once they name no
    repository. Run under `ch.sequential_reads()`: it must see every row published before
    the caller's watermark read."""
    ch = ch or _default_client()
    start = after or (*min(ranges), "", "", "", "")
    params: dict[str, Any] = {
        "orgs": sorted({o for o, ns in ranges if not ns}),
        "pairs": sorted((o, ns) for o, ns in ranges if ns),
        "cns": list(code_namespaces),
        "lim": int(limit),
    }
    params |= after_key_params(start)
    within = (
        "(org IN {orgs:Array(String)} OR (org, namespace) IN {pairs:Array(Tuple(String, String))})"
        f" AND {after_key_sql(IDENTITY, ('String',) * 6)}"
    )
    order = "ORDER BY org, namespace, agent, user_id, session_id, memory_key"
    keys = await ch.query_all(
        f"""
        SELECT org, namespace, agent, user_id, session_id, memory_key
        FROM (
            SELECT DISTINCT org, namespace, agent, user_id, session_id, memory_key
            FROM loom.memory
            WHERE {within} AND tombstoned_at IS NULL
              AND (arrayExists(t -> startsWith(t, 'repo:'), tags)
                   OR namespace IN {{cns:Array(String)}})
            {order} LIMIT {{lim:UInt32}}
            UNION DISTINCT
            SELECT DISTINCT org, namespace, agent, user_id, session_id, memory_key
            {_LIVE} AND {within}
            {order} LIMIT {{lim:UInt32}}
            UNION DISTINCT
            SELECT DISTINCT org, namespace, agent, user_id, session_id, memory_key
            FROM {REFS_TABLE} WHERE {within} AND tombstoned_at IS NULL
            {order} LIMIT {{lim:UInt32}}
        )
        {order} LIMIT {{lim:UInt32}}
        """,
        params=params,
    )
    idents = [tuple(str(k[c]) for c in IDENTITY) for k in keys]
    return idents, await _heads(ch, idents)


async def queue_namespaces(since_us: int, *, ch: _CHClient | None = None) -> list[tuple[str, str]]:
    """The (org, namespace) of every write queued at or after `since_us` (µs), by the
    queue's sort key: the namespaces Postgres mode's first pass rescans for the writes the
    queue's reader had not linked. Run under `ch.sequential_reads()`."""
    rows = await (ch or _default_client()).query_all(
        "SELECT DISTINCT org, namespace FROM loom.memory_code_link_queue "
        "WHERE queued_at >= fromUnixTimestamp64Micro(toInt64({since:Int64}))",
        params={"since": int(since_us)},
    )
    return sorted((str(r["org"]), str(r["namespace"])) for r in rows)


async def queue_view_listed(*, ch: _CHClient | None = None) -> bool:
    """Whether `system.tables` lists the view that queues every loom.memory insert; under
    Postgres it is dropped once the link worker's first pass has run (`link_queue_view`)."""
    row = await (ch or _default_client()).query_one(
        link_queue_view.LISTED_SQL, params={"view": link_queue_view.VIEW}
    )
    return bool(row and int(row["n"]))


_IDENTS = "Array(Tuple(String, String, String, String, String, String))"


async def for_identities(
    idents: Sequence[tuple[str, ...]], *, ch: _CHClient | None = None
) -> list[LinkRow]:
    """Live links of these memory identities (`IDENTITY`)."""
    if not idents:
        return []
    rows = await query_all_sliced(
        ch or _default_client(),
        f"SELECT * {_LIVE} AND ({', '.join(IDENTITY)}) IN {{ids:{_IDENTS}}}",
        {"ids": sorted(set(idents))},
        "ids",
    )
    return _links(rows)


async def _heads(
    ch: _CHClient, idents: list[tuple[str, ...]], code_namespaces: Sequence[str] | None = None
) -> list[dict[str, Any]]:
    """The head rows of `idents`; with `code_namespaces`, only of those that may name code:
    tagged `repo:`, written in one of them, linked (an untagged one loses its links) or
    holding PR and issue refs (one of no repository any more loses them). The refs are
    read without FINAL: an extra head costs one extract. Under Postgres the heads are read
    there by key, every one of them: `code_links.may_name_code` filters them with the
    links and refs it reads for linking, and the refs leg drops the refs of a head of no
    repository itself (`event_refs._plan_org`)."""
    if not idents:
        return []
    if pg.enabled():
        keys = cast(list[IdentityKey], idents)
        heads = await pg_memory.heads_by_keys(keys, include_tombstoned=True, durable=True)
        return [_pg_head(h) for h in heads.values()]
    may_name_code = ""
    params: dict[str, Any] = {"ident": idents}
    if code_namespaces is not None:
        identity = ", ".join(IDENTITY)
        may_name_code = (
            " AND (arrayExists(t -> startsWith(t, 'repo:'), tags) "
            "OR namespace IN {cns:Array(String)} "
            f"OR memory_id IN (SELECT memory_id FROM {TABLE} WHERE org IN {{orgs:Array(String)}} "
            f"AND ({identity}) IN {{ident:{_IDENTS}}}) "
            f"OR memory_id IN (SELECT memory_id FROM {REFS_TABLE} "
            "WHERE org IN {orgs:Array(String)} AND tombstoned_at IS NULL "
            f"AND ({identity}) IN {{ident:{_IDENTS}}}))"
        )
        params |= {"cns": list(code_namespaces), "orgs": sorted({i[0] for i in idents})}
    return await query_all_sliced(
        ch,
        _HEADS + f"WHERE ({', '.join(IDENTITY)}) IN {{ident:{_IDENTS}}}" + may_name_code,
        params,
        "ident",
    )


async def memory_heads(
    org: str, memory_ids: Sequence[str], *, ch: _CHClient | None = None
) -> list[dict[str, Any]]:
    """The head rows of these memories, in the shape `queued_memories` returns: every
    head that holds one, a deleted one included. Under Postgres, its heads, read durably:
    the link worker writes ClickHouse links from them."""
    if not memory_ids:
        return []
    if pg.enabled():
        return [_pg_head(h) for h in await pg_memory.heads_holding_ids(org, memory_ids)]
    return await query_all_sliced(
        ch or _default_client(),
        _HEADS + "WHERE org = {org:String} AND memory_id IN {ids:Array(UUID)}",
        {"org": org, "ids": sorted(set(memory_ids))},
        "ids",
    )


async def memory_heads_in(ids: Sequence[tuple[str, str, str]]) -> list[dict[str, Any]]:
    """Under Postgres, `memory_heads` for (org, namespace, memory_id) triples of any number
    of orgs, in one durable read: every head of each triple's namespace that holds its
    id."""
    return [_pg_head(h) for h in await pg_memory.heads_holding_ids_in(ids)]


async def revision_page(shares: Sequence[pg_memory.LinkShare]) -> pg_memory.LinkPage:
    """Under Postgres, a page of committed revisions and their heads
    (`pg_memory.link_page`), the heads in `_HEADS`' columns."""
    page = await pg_memory.link_page(shares)
    return replace(page, heads=[_pg_head(h) for h in page.heads])


# A memory as a link names it: its identity without the org, then its memory_id.
LinkedMemory = tuple[str, str, str, str, str, str]


def linked_memory(a: LinkRow) -> LinkedMemory:
    """The memory link `a` was made from, as `heads_by_identity` reads it."""
    return (
        a["namespace"],
        a["agent"],
        a["user_id"],
        a["session_id"],
        a["memory_key"],
        a["memory_id"],
    )


async def heads_by_identity(
    org: str, memories: Sequence[LinkedMemory], *, ch: _CHClient | None = None
) -> list[dict[str, Any]]:
    """The head rows of these memories, each named by its identity without the org and
    then its memory_id, as `memory_heads` returns them: read by the identity, the
    table's sort key, and kept only while it still holds that memory_id."""
    if not memories:
        return []
    return await query_all_sliced(
        ch or _default_client(),
        _HEADS + "WHERE org = {org:String} "
        "AND (namespace, agent, user_id, session_id, memory_key, memory_id) "
        "IN {memories:Array(Tuple(String, String, String, String, String, UUID))}",
        {"org": org, "memories": sorted(set(memories))},
        "memories",
    )


async def code_change_policies(
    org: str, namespaces: Sequence[str], *, ch: _CHClient | None = None
) -> dict[str, str]:
    """namespace -> its `code_change_policy` as stored ('' = the default)."""
    if not namespaces:
        return {}
    rows = await (ch or _default_client()).query_all(
        """
        SELECT namespace, code_change_policy FROM loom.namespaces FINAL
        WHERE org = {org:String} AND namespace IN {nss:Array(String)}
        """,
        params={"org": org, "nss": sorted(set(namespaces))},
    )
    return {str(r["namespace"]): str(r["code_change_policy"] or "") for r in rows}


def inputs_hash_sql(sha: str, files: str, cns: str, user_id: str) -> str:
    """`code_link_reads.inputs_hash` in SQL, over these expressions."""
    joined = f"arrayConcat([{sha}], arraySort({files}), [{cns}, {user_id}])"
    return f"lower(hex(SHA256(arrayStringConcat({joined}, char(0)))))"


async def stale_of_served(
    org: str,
    namespace: str,
    states: Sequence[str],
    memory_keys: Sequence[str] | None = None,
    *,
    trunk: str,
    tag_namespaces: Sequence[tuple[str, str]],
    readable: Sequence[str],
    limit: int,
    ch: _CHClient | None = None,
) -> list[dict[str, Any]]:
    """Up to `limit` (at least one) of the namespace's live links in `states` made from
    their served memory as it is now (under `memory_keys` when given), into `readable`
    code, the newest checked of each memory, newest first; `total` counts their memories.
    A memory's code namespace is `trunk`, else that of the first (repo tag, namespace) of
    `tag_namespaces` it is tagged."""
    keys = "AND memory_key IN {mks:Array(String)}" if memory_keys is not None else ""
    narrow = (
        f"org = {{org:String}} AND namespace = {{ns:String}} "
        f"AND state IN {{states:Array(String)}} {keys}"
    )
    cns_now = (
        "if({trunk:String} != '', {trunk:String}, arrayElement({tag_cns:Array(String)}, "
        "arrayFirstIndex(t -> has(tags, t), {repo_tags:Array(String)})))"
    )
    return await (ch or _default_client()).query_all(
        f"""
        SELECT l.memory_key AS memory_key, toString(l.memory_id) AS memory_id,
               l.code_namespace AS code_namespace,
               l.path AS path, l.qualified_name AS qualified_name, l.state AS state,
               l.changed_since AS changed_since, l.checked_at AS checked_at,
               uniqExact(l.memory_id) OVER () AS total
        FROM (
            SELECT memory_id, memory_key, code_namespace, path, qualified_name, state,
                   changed_since, checked_at, inputs_hash
            {_LIVE} AND {narrow} AND code_namespace IN {{readable:Array(String)}}
        ) AS l
        INNER JOIN (
            SELECT memory_id,
                   {inputs_hash_sql("toString(content_sha256)", "files", cns_now, "user_id")}
                   AS inputs_now
            FROM loom.memory FINAL
            WHERE org = {{org:String}} AND namespace = {{ns:String}}
              AND memory_id IN (SELECT memory_id FROM {TABLE} WHERE {narrow})
              AND tombstoned_at IS NULL AND status IN ('active', 'conflicted')
        ) AS m ON m.memory_id = l.memory_id
        WHERE l.inputs_hash = m.inputs_now
        ORDER BY l.checked_at DESC, l.memory_key, l.path, l.qualified_name
        LIMIT 1 BY l.memory_id
        LIMIT {{lim:UInt32}}
        """,
        params={
            "org": org,
            "ns": namespace,
            "states": list(states),
            "mks": list(memory_keys or []),
            "trunk": trunk,
            "repo_tags": [t for t, _ in tag_namespaces],
            "tag_cns": [c for _, c in tag_namespaces],
            "readable": sorted(readable),
            "lim": max(int(limit), 1),
        },
    )


async def linkable_of_namespace(
    org: str,
    namespace: str,
    memory_keys: Sequence[str] | None = None,
    *,
    limit: int,
    ch: _CHClient | None = None,
) -> list[dict[str, Any]]:
    """Up to `limit` of the namespace's served memories the link pass may link (no raw
    tool observation: a key that starts `obs:`), those under `memory_keys` when given,
    the last written first: each one's identity, `mid`, value, tags, files, `sha` and
    version."""
    keys = "AND memory_key IN {mks:Array(String)} " if memory_keys is not None else ""
    return await (ch or _default_client()).query_all(
        "SELECT namespace, agent, user_id, session_id, memory_key, "
        "toString(memory_id) AS mid, value, tags, files, "
        "toString(content_sha256) AS sha, version "
        "FROM loom.memory FINAL WHERE org = {org:String} AND namespace = {ns:String} "
        f"{keys}AND tombstoned_at IS NULL AND status IN ('active', 'conflicted') "
        "AND NOT startsWith(memory_key, 'obs:') ORDER BY version DESC LIMIT {lim:UInt32}",
        params={"org": org, "ns": namespace, "mks": list(memory_keys or []), "lim": int(limit)},
    )


async def link_states(
    org: str, namespace: str, memory_ids: Sequence[str], *, ch: _CHClient | None = None
) -> list[dict[str, Any]]:
    """The live links of these memories of `namespace`, each as its `mid`, code_namespace,
    qualified_name, state and inputs_hash."""
    if not memory_ids:
        return []
    return await query_all_sliced(
        ch or _default_client(),
        # `mid`, not `memory_id`: an alias of that name would shadow the column below
        "SELECT toString(memory_id) AS mid, code_namespace, qualified_name, "
        f"CAST(state AS String) AS state, inputs_hash {_LIVE}"
        + _by_index(
            "org = {org:String} AND namespace = {ns:String} AND memory_id IN {ids:Array(UUID)}"
        ),
        {"org": org, "ns": namespace, "ids": sorted(set(memory_ids))},
        "ids",
    )


async def live_links(
    org: str, idents: Sequence[tuple[str, str, str, str, str]], *, ch: _CHClient | None = None
) -> list[LinkRow]:
    """Live links of the memories at these (namespace, agent, user_id, session_id,
    memory_key), read through the memory_key index."""
    if not idents:
        return []
    rows = await (ch or _default_client()).query_all(
        f"SELECT * {_LIVE}"
        + _by_index("org = {org:String} AND memory_key IN {mks:Array(String)}")
        + " AND (namespace, agent, user_id, session_id, memory_key) "
        "IN {ids:Array(Tuple(String, String, String, String, String))}",
        params={"org": org, "ids": sorted(set(idents)), "mks": sorted({i[4] for i in idents})},
    )
    return _links(rows)
