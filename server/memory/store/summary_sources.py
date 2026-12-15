"""Verify every digest byte against its authoritative, currently served sources."""

from __future__ import annotations

import time
from collections import defaultdict
from collections.abc import Mapping
from typing import Any
from uuid import uuid4

from server.core import lease_writes, pg, pg_lease, rmt_carry
from server.core.ch import sequential_reads
from server.core.datetimes import naive_utc_now
from server.core.errors import BackendUnavailableError
from server.core.repo_base import _CHClient
from server.memory.domain.sensitivity import value_reads_high
from server.memory.domain.summary_provenance import render_summary, source_text
from server.memory.store import blacklist_policy, pg_memory
from server.memory.store.reads import memory_rows_by_identity_keys
from server.memory.store.rows import IdentityKey, MemoryRow, _hydrate
from server.settings import settings

_INSERT_SETTINGS = {"async_insert": 0, "wait_for_async_insert": 1}

# Under Postgres a digest's insert goes through rows of `loom.summary_deliveries`, one per
# user of the send ($6), committed before the insert is sent and deleted once it has landed.
# The statement that adds them also deletes the namespace's rows past their lease and the
# insert bound ($5): a send that failed leaves its rows, which bound nothing by then. A row
# another send holds is skipped.
_OPEN_DELIVERY = (
    "WITH stale AS (DELETE FROM loom.summary_deliveries WHERE ctid IN ("
    "SELECT ctid FROM loom.summary_deliveries WHERE org = $1 AND namespace = $2 "
    "AND lease_until < now() - make_interval(secs => $5) FOR UPDATE SKIP LOCKED)) "
    "INSERT INTO loom.summary_deliveries (org, namespace, user_id, token, lease_until) "
    "SELECT $1, $2, u, $3, now() + make_interval(secs => $4) FROM unnest($6::text[]) AS u"
)
_CLOSE_DELIVERY = (
    "DELETE FROM loom.summary_deliveries WHERE org = $1 AND namespace = $2 AND token = $3"
)


def _identity(row: Mapping[str, Any]) -> tuple[str, str, str]:
    return tuple(str(row.get(c) or "-") for c in ("agent", "user_id", "session_id"))  # type: ignore[return-value]


def _complete(row: dict[str, Any]) -> bool:
    keys, facts = row.get("derived_from"), row.get("key_facts")
    return bool(
        isinstance(keys, list)
        and isinstance(facts, list)
        and keys
        and len(keys) == len(facts)
        and all(isinstance(k, str) and k for k in keys)
        and len(set(keys)) == len(keys)
        and all(isinstance(f, str) and f for f in facts)
        and row.get("summary_text") == render_summary(facts)
        and not value_reads_high(row["summary_text"])
    )


async def _source_heads(
    ch: _CHClient,
    rows: list[dict[str, Any]],
    *,
    org: str,
    namespace: str,
    durable: bool = False,
    conn: Any = None,
) -> dict[IdentityKey, MemoryRow]:
    candidates = [r for r in rows if _complete(r)]
    keys = sorted(
        {(org, namespace, *_identity(r), key) for r in candidates for key in r["derived_from"]}
    )
    if not keys:
        return {}
    # A JSON string may use two UTF-16 escapes per code point, plus its quotes.
    cap = 12 * max(len(f) for r in candidates for f in r["key_facts"]) + 2
    if pg.enabled():
        if conn is not None:
            found = await pg_memory.heads_on_connection(conn, keys, lock=True, max_value_chars=cap)
        else:
            found = await pg_memory.heads_by_keys(keys, durable=durable, max_value_chars=cap)
        return {key: _hydrate(row) for key, row in found.items()}
    with sequential_reads():
        return await memory_rows_by_identity_keys(keys, ch=ch, sequential=True, max_value_chars=cap)


def _verified(
    rows: list[dict[str, Any]],
    heads: Mapping[IdentityKey, MemoryRow],
    *,
    org: str,
    namespace: str,
) -> list[dict[str, Any]]:
    now = naive_utc_now()
    result = []
    for row in rows:
        if not _complete(row):
            continue
        texts = []
        for key in row["derived_from"]:
            source = heads.get((org, namespace, *_identity(row), key))
            text = source_text(source, now=now) if source else None
            if text is None:
                break
            texts.append(text)
        if texts == row["key_facts"]:
            result.append(row)
    return result


async def current_summary_sources(
    ch: _CHClient,
    rows: list[dict[str, Any]],
    *,
    org: str,
    namespace: str,
) -> list[dict[str, Any]]:
    """Withhold missing, unverifiable and rewritten lineage, including legacy digests."""
    if not rows:
        return []
    heads = await _source_heads(ch, rows, org=org, namespace=namespace)
    verified = _verified(rows, heads, org=org, namespace=namespace)
    if not verified:
        return []
    policy = await blacklist_policy.current_policy().capture(org)
    allowed = []
    for row in verified:
        for value in _text_values(row):
            if await blacklist_policy.current_policy().matches(
                org=org, namespace=namespace, value=value, policy=policy if pg.enabled() else None
            ):
                break
        else:
            allowed.append(row)
    return allowed


def _text_values(row: Mapping[str, Any]) -> list[str]:
    return list(dict.fromkeys([row["summary_text"], *row["key_facts"]]))


async def refuse_blacklisted_summary(
    org: str, namespace: str, summary_text: str, key_facts: list[str]
) -> None:
    """Raise, as the write of this digest would, when a blacklist pattern matches its
    text: a digest that is stored already is not written again, and a pattern added
    since still refuses it."""
    row = {"summary_text": summary_text, "key_facts": key_facts}
    await blacklist_policy.current_policy().enforce(
        [{"org": org, "namespace": namespace, "value": value} for value in _text_values(row)]
    )


async def stored_session_digest(
    ch: _CHClient,
    *,
    org: str,
    namespace: str,
    agent: str,
    user_id: str,
    session_id: str,
    embedding_model: str,
    max_value_chars: int,
) -> tuple[list[str], list[str], dict[str, MemoryRow]]:
    """A session's stored digest for one embedding model: its source keys, its fact
    texts, and the current head of each key under the session's identity. A key whose
    row is gone, tombstoned or longer than `max_value_chars` has no head. Three empty
    values for a session with no digest. Read with sequential consistency: the next
    digest of the session is built on the answer."""
    with sequential_reads():
        stored = await ch.query_all(
            """
            SELECT derived_from, key_facts
            FROM loom.session_summaries FINAL
            WHERE org = {org:String} AND namespace = {ns:String}
              AND agent = {agent:String} AND user_id = {user_id:String}
              AND session_id = {session_id:String}
              AND embedding_model = {model:String}
              AND tombstoned_at IS NULL
            LIMIT 1
            """,
            params={
                "org": org,
                "ns": namespace,
                "agent": agent,
                "user_id": user_id,
                "session_id": session_id,
                "model": embedding_model,
            },
        )
        keys = [str(k) for k in (stored[0].get("derived_from") or [])] if stored else []
        if not keys:
            return [], [], {}
        facts = [str(f) for f in (stored[0].get("key_facts") or [])]
        heads = await memory_rows_by_identity_keys(
            [(org, namespace, agent, user_id, session_id, key) for key in keys],
            ch=ch,
            sequential=True,
            max_value_chars=max_value_chars,
        )
    return keys, facts, {key[5]: row for key, row in heads.items()}


async def verified_summary_batch(ch: _CHClient, rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Verify a worker batch without mixing source identities across tenants."""
    groups: dict[tuple[str, str], list[dict[str, Any]]] = defaultdict(list)
    for row in rows:
        if row.get("org") and row.get("namespace"):
            groups[(str(row["org"]), str(row["namespace"]))].append(row)
    verified: set[int] = set()
    for (org, namespace), batch in groups.items():
        verified.update(
            id(r) for r in await current_summary_sources(ch, batch, org=org, namespace=namespace)
        )
    return [row for row in rows if id(row) in verified]


async def insert_verified_summaries(ch: _CHClient, rows: list[dict[str, Any]]) -> int:
    """Publish only current proven text, checked against deletion and erasure: under the
    fence of each scope with ClickHouse alone, through a delivery row under Postgres."""
    if not rows:
        return 0
    generations = await blacklist_policy.current_policy().enforce(
        [
            {"org": row["org"], "namespace": row["namespace"], "value": value}
            for row in rows
            for value in _text_values(row)
        ]
    )
    groups: dict[tuple[str, str], list[dict[str, Any]]] = defaultdict(list)
    for row in rows:
        groups[(str(row["org"]), str(row["namespace"]))].append(row)
    written = 0
    for (org, namespace), batch in groups.items():
        if pg.enabled():
            written += await _send_delivered(
                ch, batch, org=org, namespace=namespace, generations=generations
            )
        else:
            written += await _send_fenced(ch, batch, org=org, namespace=namespace)
    return written


def _policy_row(row: Mapping[str, Any]) -> dict[str, Any]:
    from server.memory.store import refusals

    return refusals.content_policy_row(row, [row["summary_text"], *row["key_facts"]])


async def _send_fenced(
    ch: _CHClient, batch: list[dict[str, Any]], *, org: str, namespace: str
) -> int:
    """With ClickHouse alone: the checks and the insert under one stripe of each scope's
    refusal fence, which an erasure's drain waits for."""
    from server.memory.store import refusals

    async with lease_writes.fenced_many(
        [],
        slots=refusals.fence_slots([_policy_row(r) for r in batch]),
        ch=refusals._lease_client(ch),
        wait_s=refusals._admission_wait_s(),
    ) as mark:
        heads = await _source_heads(ch, batch, org=org, namespace=namespace)
        admitted = _verified(batch, heads, org=org, namespace=namespace)
        await refusals.check_clickhouse(ch, [_policy_row(r) for r in admitted])
        if not admitted:
            return 0
        mark(True)
        await ch.insert("loom.session_summaries", admitted, settings=_INSERT_SETTINGS)
        mark(False)
    return len(admitted)


async def _send_delivered(
    ch: _CHClient,
    batch: list[dict[str, Any]],
    *,
    org: str,
    namespace: str,
    generations: Mapping[tuple[str, str], int],
) -> int:
    """Under Postgres: the transaction that takes the scope's refusal locks and checks the
    sources, the refusals and the open erasures commits a delivery row per user of the send,
    and the insert follows under their lease. An erasure's `pg_memory.delete` either finds
    its scope's rows, and waits out their lease before `memory.refusals.delivered` reads the
    digests, or runs first, and this check then meets its open ledger row. No fence."""
    from server.memory.store import refusals

    durable = await _source_heads(ch, batch, org=org, namespace=namespace, durable=True)
    token = uuid4()
    # Before the transaction, so the deadline comes before the rows' `lease_until`.
    started = time.monotonic()
    async with pg.transaction() as conn:
        await refusals.lock_postgres(conn, [_policy_row(r) for r in batch])
        try:
            await pg_memory.check_policy(conn, pg_memory.policy_part(generations, org))
        except pg_memory.AdmissionMoved:
            raise pg_memory.AdmissionContendedError(
                "the blacklist changed while the digest was checked"
            ) from None
        current = await _source_heads(ch, batch, org=org, namespace=namespace, conn=conn)
        heads = {
            key: row
            for key, row in current.items()
            if key in durable and pg_memory.unchanged(durable[key], row)
        }
        admitted = _verified(batch, heads, org=org, namespace=namespace)
        await refusals.check_postgres(conn, [_policy_row(r) for r in admitted])
        if not admitted:
            return 0
        await conn.execute(
            _OPEN_DELIVERY,
            org,
            namespace,
            token,
            settings.pg_request_lease_seconds,
            pg.insert_bound_s(),
            sorted({str(r.get("user_id") or "-") for r in admitted}),
        )
    deadline = pg_lease.lease_deadline(settings.pg_request_lease_seconds, started)
    # One block, so the digest's unconfirmed markers, on a replicated ClickHouse, and the
    # rows' delete commit together. It sits idle while the insert runs, which may outlast
    # the pool's idle limit.
    async with pg.transaction() as conn:
        idle_ms = pg.idle_across_ch_ms(writes=1)
        await conn.execute(f"SET LOCAL idle_in_transaction_session_timeout = {idle_ms}")
        if time.monotonic() >= deadline:
            raise BackendUnavailableError(
                "the digest's checks outlasted its delivery lease; nothing was sent"
            )
        with rmt_carry.under_lease(deadline):
            await ch.insert("loom.session_summaries", admitted, settings=_INSERT_SETTINGS)
        await conn.execute(_CLOSE_DELIVERY, org, namespace, token)
    return len(admitted)
