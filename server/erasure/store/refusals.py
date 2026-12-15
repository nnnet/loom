"""Record refusal fingerprints before an erasure removes its source history."""

from __future__ import annotations

import json
from collections.abc import AsyncIterator, Awaitable, Callable, Mapping, Sequence
from typing import Any

from server.core import lease_writes, pg
from server.core.ch import sequential_reads, set_query_tag, write_limit_s
from server.core.ch_params import chunks
from server.core.datetimes import as_aware_utc
from server.core.repo_base import _CHClient, _default_client
from server.erasure.store.consent import current_policy
from server.erasure.store.predicates import (
    SUMMARY_VECTORS_IN,
    UID,
    USER_CHUNKS,
    USER_SUMMARIES,
    USER_SUMMARY_CHUNKS,
)
from server.erasure.store.scope_reads import user_summary_rows

_IDENTITY = (
    ("namespace", "String"),
    ("agent", "String"),
    ("user_id", "String"),
    ("session_id", "String"),
)
# Each source's sort key after `org`, with the parameter type its cursor binds. A page
# starts after the last row's key, a range the primary index finds, so no page reads the
# rows before its cursor. The Enum8 `scope` binds as a String, which ClickHouse converts
# to the enum, so it compares in the enum's order, as `ORDER BY scope` sorts.
_SORT_KEYS = {
    "loom.memory_versions": (*_IDENTITY, ("memory_key", "String"), ("version", "UInt64")),
    "loom.session_summaries": (*_IDENTITY, ("embedding_model", "String")),
    "loom.memory_evidence": (*_IDENTITY, ("observed_at", "DateTime"), ("evidence_id", "UUID")),
    "loom.memory_chunks": (
        ("namespace", "String"),
        ("session_id", "String"),
        ("chunk_index", "UInt32"),
        ("content_sha256", "FixedString(64)"),
    ),
    "loom.memory_embeddings": (
        *_IDENTITY,
        ("scope", "String"),
        ("embedding_model", "String"),
        ("memory_key", "String"),
    ),
    "loom.memory_extraction_queue": (*_IDENTITY, ("queue_id", "String")),
    "loom.entity_summaries": (*_IDENTITY[:3], ("entity", "String"), ("embedding_model", "String")),
    "loom.memory_refusals": (
        ("scope_kind", "String"),
        ("scope_value", "String"),
        ("user_id", "String"),
        ("kind", "String"),
        ("units", "UInt32"),
        ("digest", "FixedString(64)"),
    ),
}
_PAGE = 1000


def _sources() -> list[tuple[str, str]]:
    identity = "org, namespace, agent, user_id, session_id, 'process:erasure' AS actor, "
    version = "toUInt64(toUnixTimestamp64Nano(toDateTime64(created_at, 9))) AS version, "
    sources = [
        (
            "loom.session_summaries",
            identity + "concat('summary:', session_id) AS memory_key, version, "
            "'{}' AS value_json, "
            "toJSONString(arrayJoin(arrayConcat([summary_text], key_facts))) AS value",
        ),
        (
            "loom.memory_evidence",
            identity
            + "concat('evidence:', toString(evidence_id)) AS memory_key, "
            + version
            + "'{}' AS value_json, toJSONString(content) AS value",
        ),
        (
            "loom.memory_evidence",
            identity
            + "concat('evidence-metadata:', toString(evidence_id)) AS memory_key, "
            + version
            + "'{}' AS value_json, metadata AS value, 'metadata' AS capture_kind",
        ),
        (
            "loom.memory_chunks",
            identity + "concat('chunk:', toString(chunk_index), ':', "
            "content_sha256) AS memory_key, " + version + "'{}' AS value_json, "
            "toJSONString(arrayJoin([content, caption, source_url, source_local_path])) AS value",
        ),
    ]
    sources.append(
        (
            "loom.memory_embeddings",
            identity + "memory_key, version, '{}' AS value_json, "
            "toJSONString(content_excerpt) AS value",
        )
    )
    sources.extend(
        [
            (
                "loom.memory_extraction_queue",
                identity + "concat('queue:', queue_id) AS memory_key, version, "
                "'{}' AS value_json, payload AS value, 'payload' AS capture_kind",
            ),
            (
                "loom.memory_extraction_queue",
                identity + "concat('queue-error:', queue_id) AS memory_key, version, "
                "'{}' AS value_json, toJSONString(last_error) AS value",
            ),
            (
                "loom.entity_summaries",
                "org, namespace, agent, user_id, '-' AS session_id, 'process:erasure' AS actor, "
                "concat('entity:', entity) AS memory_key, version, '{}' AS value_json, "
                "toJSONString(arrayJoin(arrayConcat([summary_text], key_facts))) AS value",
            ),
        ]
    )
    # Cleared native revision payloads survive in ClickHouse history.
    sources.insert(
        0,
        (
            "loom.memory_versions",
            identity + "memory_key, version, toString(value_json) AS value_json, value",
        ),
    )
    return sources


# Another user's summary of the user's memories: its versions by their whole sort key, its
# search documents by the summary's identity (`SUMMARY_VECTORS_IN`).
_SUMMARY_VERSIONS = (
    "SELECT DISTINCT toString(namespace) AS ns, agent, user_id, session_id, memory_key, "
    "version FROM loom.memory_versions WHERE org = {org:String} AND user_id != {uid:String} "
    f"AND {USER_SUMMARIES}"
)
_SUMMARY_VERSIONS_IN = (
    "(namespace, agent, user_id, session_id, memory_key, version) "
    "IN {rows:Array(Tuple(String, String, String, String, String, UInt64))}"
)


async def _predicates(
    ch: _CHClient, table: str, org: str, kind: str, value: str
) -> list[tuple[str, dict[str, Any]]]:
    """The predicates that select the scope's rows of `table`, with their bound values.
    A user's own rows match by `user_id`; for memory rows and search documents, the
    summaries another user holds of them are read here once and bound, not read by a
    subquery on every page."""
    if kind != "user_id":
        return [(f"{kind}={{scope:String}}", {})]
    if table == "loom.memory_chunks":
        return [(f"({USER_CHUNKS} OR {USER_SUMMARY_CHUNKS})", {})]
    if table == "loom.memory_versions":
        found = await ch.query_all(_SUMMARY_VERSIONS, params={"org": org, "uid": value})
        rows = sorted(
            (r["ns"], r["agent"], r["user_id"], r["session_id"], r["memory_key"], int(r["version"]))
            for r in found
        )
        return [(UID, {}), *[(_SUMMARY_VERSIONS_IN, {"rows": part}) for part in chunks(rows)]]
    if table == "loom.memory_embeddings":
        identities = (await user_summary_rows(org, value, ch=ch)).identities
        theirs = f"{SUMMARY_VECTORS_IN} AND user_id != {{uid:String}}"
        return [(UID, {}), *[(theirs, {"rows": part}) for part in chunks(identities)]]
    return [(UID, {})]


# The tables a delivery's send writes: memory rows (through `memory_versions_mv`) and
# search documents.
_DELIVERED = ("loom.memory_versions", "loom.memory_embeddings")


async def _drain(org: str, kind: str, value: str) -> None:
    """Wait out the sends admitted under the scope's Keeper fences; the ledger already
    blocks new intake, and a capture can outlast a send lease."""
    policy = current_policy()
    fence = policy.fence(org, kind, value)
    async with lease_writes.fenced_many(
        list(fence.names),
        gates=fence.gates,
        ch=policy.lease_client(_default_client()),
        wait_s=write_limit_s(),
    ):
        pass


async def _record_sources(
    org: str, kind: str, value: str, sources: list[tuple[str, str]], tag: str
) -> int:
    """Record refusals from the scope's rows in each of `sources`."""
    ch = _default_client()
    count = 0
    with sequential_reads():
        for table, projection in sources:
            count += await _capture_source(ch, table, projection, org, kind, value, tag=tag)
    return count


async def _capture(org: str, kind: str, value: str) -> int:
    await _drain(org, kind, value)
    count = await _record_sources(org, kind, value, _sources(), "erasure.memory_refusals")
    if pg.enabled():
        count += await _record_jobs(org, kind, value)
    return count


# Under the Postgres authority a deferred extraction request is a job of `loom.jobs`: its
# request until a run that completes it clears it, and its last error, read as the queue
# table's rows are read above, a page at a time in (created_at, id) order. A namespace's
# by `jobs_by_namespace_kind`, a user's through `job_users`.
_JOBS_BY = {
    "namespace": ("", "j.namespace = $2"),
    "user_id": (
        " JOIN loom.job_users u ON u.org = j.org AND u.job_id = j.id",
        "u.user_id = $2",
    ),
}
_JOB_PAGE = """
SELECT j.org, j.namespace, j.agent, j.user_id, j.session_id, j.id, j.created_at,
    j.payload #> ARRAY['users', j.user_id] AS request, j.last_error
FROM loom.jobs j{join}
WHERE j.org = $1 AND {scope} AND j.kind = 'extraction'
  AND ($3::timestamptz IS NULL OR (j.created_at, j.id) > ($3, $4::uuid))
ORDER BY j.created_at, j.id LIMIT $5
"""


def _job_rows(found: Sequence[Any]) -> list[dict[str, Any]]:
    """Each job's request and last error as the queue table's capture reads a row's
    payload and error."""
    rows = []
    for job in found:
        base = {
            **{c: job[c] for c in ("org", "namespace", "agent", "user_id", "session_id")},
            "actor": "process:erasure",
            "version": 0,
            "value_json": "{}",
        }
        if job["request"]:
            rows.append(
                {
                    **base,
                    "memory_key": f"queue:{job['id'].hex}",
                    "value": json.dumps(job["request"], ensure_ascii=False),
                    "capture_kind": "payload",
                }
            )
        if job["last_error"]:
            rows.append(
                {
                    **base,
                    "memory_key": f"queue-error:{job['id'].hex}",
                    "value": json.dumps(job["last_error"], ensure_ascii=False),
                }
            )
    return rows


async def _record_jobs(org: str, kind: str, value: str) -> int:
    """Record refusals from the scope's extraction jobs, a page a transaction, each page's
    twin inserted after its commit as `_capture_source` inserts it."""
    if pg.unstorable((org, value)):
        return 0  # no job holds what Postgres cannot store
    refusals = current_policy()
    join, scope = _JOBS_BY[kind]
    sql = _JOB_PAGE.format(join=join, scope=scope)
    ch = _default_client()
    count = 0
    after: tuple[Any, Any] = (None, None)
    while True:
        found = await pg.fetch(sql, org, value, *after, _PAGE)
        rows = _job_rows(found)
        if rows:
            async with pg.transaction() as conn:
                recorded = await refusals.record_postgres(
                    conn, rows, scope_kind=kind, scope_value=value
                )
            await refusals.insert_clickhouse(ch, recorded)
            count += len(rows)
        if len(found) < _PAGE:
            return count
        after = (found[-1]["created_at"], found[-1]["id"])


async def _capture_delivered(org: str, kind: str, value: str) -> int:
    """Run once nothing the removed deliveries sent can still land: no drain, and only
    the tables a delivery writes."""
    sources = [s for s in _sources() if s[0] in _DELIVERED]
    return await _record_sources(org, kind, value, sources, "erasure.memory_refusals_delivered")


async def _capture_source(
    ch: _CHClient,
    table: str,
    projection: str,
    org: str,
    kind: str,
    value: str,
    *,
    tag: str,
) -> int:
    refusals = current_policy()
    params = {"org": org, "scope": value, "uid": value, "empty_text": '""'}
    count = 0
    set_query_tag(tag)
    for predicate, bound in await _predicates(ch, table, org, kind, value):
        where = f"org={{org:String}} AND {predicate}"
        if table != "loom.memory_versions":
            where += " AND value != {empty_text:String}"
        async for rows in _pages(ch, table, projection, where, {**params, **bound}, tag):
            if pg.enabled():
                async with pg.transaction() as conn:
                    recorded = await refusals.record_postgres(
                        conn, rows, scope_kind=kind, scope_value=value
                    )
                # The twin, after the page's commit and before the step's checkpoint: a
                # Postgres restore copies it back (`copy_twin`). The page's sources stay
                # until a later step, so a rerun records a failed insert's rows again.
                await refusals.insert_clickhouse(ch, recorded)
            else:
                await refusals.record_clickhouse(ch, rows, scope_kind=kind, scope_value=value)
            count += len(rows)
    return count


async def _pages(
    ch: _CHClient,
    table: str,
    projection: str,
    where: str,
    params: dict[str, Any],
    tag: str,
) -> AsyncIterator[list[dict[str, Any]]]:
    """The rows `where` selects from `table` in sort-key order, about `_PAGE` at a time.
    A page keeps every row of its last key, and the next reads on from that key."""
    keys = _SORT_KEYS[table]
    columns = ", ".join(column for column, _ in keys)
    after = f" AND {_after(keys)}"
    cursor = ""
    while True:
        set_query_tag(tag)
        rows = await ch.query_all(
            f"SELECT {projection}, ({columns}) AS page_key FROM {table} WHERE {where}{cursor} "
            f"ORDER BY {columns} LIMIT {_PAGE} WITH TIES",
            params=params,
            settings={"max_block_size": _PAGE},  # a read in order stops near the limit
        )
        if not rows:
            return
        last = rows[-1]["page_key"]
        for row in rows:
            del row["page_key"]
        yield rows
        if len(rows) < _PAGE:  # a short page is the last: `WITH TIES` only adds rows
            return
        params = {**params, **{f"after{n}": v for n, v in enumerate(last)}}
        cursor = after


def _after(keys: Sequence[tuple[str, str]]) -> str:
    """`(keys) > (after0, after1, ...)` spelled out a column at a time: ClickHouse finds
    these comparisons in the primary index, but not a tuple comparison."""
    n = len(keys) - 1
    clause = f"{keys[n][0]} > {{after{n}:{keys[n][1]}}}"
    for n in range(len(keys) - 2, -1, -1):
        column, value = keys[n][0], f"{{after{n}:{keys[n][1]}}}"
        clause = f"({column} > {value} OR ({column} = {value} AND {clause}))"
    return clause


_TWIN = "loom.memory_refusals"
_TWIN_COLUMNS = (
    "org, namespace, agent, user_id, session_id, scope_kind, scope_value, actor, "
    "source_class, kind, units, digest, created_at"
)
# A user erasure records a row of another identity under the user's scope and again under
# that identity's namespace (`erased_identity`), with the same fingerprint.
_THEIRS_IN = (
    "scope_kind = 'erased_identity' AND (scope_value, user_id, kind, units, digest) "
    "IN {rows:Array(Tuple(String, String, String, UInt32, FixedString(64)))}"
)


async def copy_twin(org: str, scope_kind: str, value: str) -> int:
    """Copy into Postgres the refusal rows ClickHouse's twin holds for the erasure scope
    `scope_kind` = `value` (a user or one namespace), whatever their time: a Postgres
    restore undid those committed after its point, and a page built before the point may
    have committed after it. A row Postgres holds is kept. Returns the rows read."""
    ch = _default_client()
    tag = "erasure.refusal_twin"
    params: dict[str, Any] = {"org": org, "scope_kind": scope_kind, "scope": value}
    scope = "org={org:String} AND scope_kind={scope_kind:String} AND scope_value={scope:String}"
    theirs = f"org={{org:String}} AND {_THEIRS_IN}"
    keys: set[tuple[Any, ...]] = set()
    count = 0
    with sequential_reads():
        async for page in _pages(ch, _TWIN, _TWIN_COLUMNS, scope, params, tag):
            rows = await _copy(page)
            count += len(rows)
            if scope_kind == "user_id":
                keys.update(
                    (r["namespace"], r["user_id"], r["kind"], r["units"], r["digest"])
                    for r in rows
                    if r["user_id"] != value
                )
        for part in chunks(sorted(keys)):
            async for page in _pages(
                ch, _TWIN, _TWIN_COLUMNS, theirs, {**params, "rows": part}, tag
            ):
                count += len(await _copy(page))
    return count


async def _copy(page: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Twin rows into Postgres, in one transaction; returns them as Postgres holds them."""
    rows = [_as_postgres(row) for row in page]
    async with pg.transaction() as conn:
        await current_policy().insert_postgres(conn, rows)
    return rows


def _as_postgres(row: dict[str, Any]) -> dict[str, Any]:
    """A twin row as Postgres stores it: the digest as text, the time as aware UTC."""
    digest = row["digest"]
    return {
        **row,
        "digest": digest.decode() if isinstance(digest, bytes) else digest,
        "created_at": as_aware_utc(row["created_at"]),
    }


async def _by_namespace(
    capture: Callable[[str, str, str], Awaitable[int]], org: str, namespace: str | Sequence[str]
) -> int:
    count = 0
    for ns in [namespace] if isinstance(namespace, str) else sorted(set(namespace)):
        count += await capture(org, "namespace", ns)
    return count


async def capture_user(org: str, user_id: str) -> int:
    return await _capture(org, "user_id", user_id)


async def capture_namespace(org: str, namespace: str | Sequence[str]) -> int:
    return await _by_namespace(_capture, org, namespace)


async def capture_delivered_by_user(org: str, user_id: str) -> int:
    """Refusals from the user's memory rows and search documents, read again once
    `pg_memory.delete` has waited out the publishers of the deliveries it removed."""
    return await _capture_delivered(org, "user_id", user_id)


async def capture_delivered_by_namespace(org: str, namespace: str | Sequence[str]) -> int:
    """As `capture_delivered_by_user`, for each namespace."""
    return await _by_namespace(_capture_delivered, org, namespace)


async def capture_native_chunks(conn: Any, sources: list[dict[str, Any]], user_id: str) -> None:
    keys = sorted(
        {
            tuple(
                str(r.get(c) or "-") for c in ("org", "namespace", "agent", "user_id", "memory_key")
            )
            for r in sources
        }
    )
    # A statement before each part: the page's transaction then sends Postgres nothing
    # across at most a part's two reads and the twin insert of a page they found.
    idle_ms = pg.idle_across_ch_ms(reads=2, writes=1)
    for part in chunks(keys, limit=16 * 1024):
        await conn.execute(f"SET LOCAL idle_in_transaction_session_timeout = {idle_ms}")
        await _capture_native_chunk_keys(conn, part, user_id)


async def _capture_native_chunk_keys(
    conn: Any, sources: list[tuple[str, ...]], user_id: str
) -> None:
    """Capture raw dependents by authoritative keys before native history disappears."""
    if not sources:
        return
    org = sources[0][0]
    identities = sorted(
        {
            (ns, agent, uid, key)
            for _, ns, agent, source_uid, key in sources
            for uid in (source_uid, "-")
        }
    )
    legacy = sorted({(ns, key) for _, ns, _, source_uid, key in sources if source_uid == user_id})
    ch = _default_client()
    for table, parent in (
        ("loom.memory_chunks", "parent_memory_key"),
        ("loom.memory_embeddings", "memory_key"),
    ):
        await _capture_native_dependents(conn, org, user_id, identities, legacy, table, parent, ch)


async def _capture_native_dependents(
    conn: Any,
    org: str,
    user_id: str,
    identities: Sequence[tuple[str, ...]],
    legacy: Sequence[tuple[str, ...]],
    table: str,
    parent: str,
    ch: _CHClient,
) -> None:
    projection = dict(_sources())[table]
    where = (
        f"org={{org:String}} AND ((namespace, agent, user_id, {parent}) "
        "IN {identities:Array(Tuple(String,String,String,String))} OR "
        f"(user_id='-' AND (namespace, {parent}) IN {{legacy:Array(Tuple(String,String))}})) "
        "AND value != {empty_text:String}"
    )
    params = {"org": org, "identities": identities, "legacy": legacy, "empty_text": '""'}
    with sequential_reads():
        async for rows in _pages(ch, table, projection, where, params, "erasure.memory_refusals"):
            await record_with_twin(conn, rows, scope_kind="user_id", scope_value=user_id)


async def record_with_twin(
    conn: Any,
    rows: Sequence[Mapping[str, Any]],
    *,
    scope_kind: str,
    scope_value: str | None,
) -> None:
    """Record `rows`' refusals on `conn`, a page of `pg_memory.delete`, and in the twin
    before that page commits: the commit removes the history they come from, so a twin
    insert that failed after it could not be made again. One that fails here rolls the
    page back, and the step's rerun records it again."""
    refusals = current_policy()
    recorded = await refusals.record_postgres(
        conn, rows, scope_kind=scope_kind, scope_value=scope_value
    )
    await refusals.insert_clickhouse(_default_client(), recorded)
