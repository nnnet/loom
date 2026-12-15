"""Erasure of the Postgres memory authority: heads, revisions, their deliveries, journal
rows, staged vectors, redaction rows and content keys, and the replay answers, the first
step of a saga so nothing is published again from what it removes.

The step deletes in pages: transactions of at most `pg_erasure_page_rows` heads and
revisions, each cut from what the scope still holds, so a page's hold grows with the
page, not the scope, but for one read: a user page tests the tags of every consolidated
head in its namespaces for its dependents (`_DEPENDENTS`). Each page first takes the
scope's refusal locks exclusively, which orders it against commits and their erasure and
refusal checks: a namespace page its namespaces; a user page the user's `user_erasure`
lock, then, once it has read its cut, the cut's namespaces, so a commit of another user
in another namespace is not refused by the page's locks (`refusals.lock_erasure`,
`refusals.lock_namespaces`). A commit that has not taken its refusal locks yet answers
503 at once (`refusals.RefusalLocked`); its retry after the erasure refuses a write of a
memory the erasure removed (`pg_memory.MemoryErased`) or reads its peers anew when its
verdict links one (`pg_memory.PeerErased`); a commit that holds them makes the erasure
wait, and the erasure removes what that commit wrote in the erased scope. On a page and
between pages, the open ledger row of the erasure refuses every commit it may reach
(`refusals.ErasureUnfinished`): a user erasure's, every commit of the organization. A
page then advances the generations of the namespaces it removes rows from, so an
admission that captured the old one checks the gap again. A user's scope also takes the
consolidated rows the user's memories fed in their own namespace, in the same page as
the rows that fed them, so a crash leaves both or neither. Only the last page marks the
saga's step. Then the step waits out every publisher that may still be sending what any
page deleted: a publisher stops sending when its lease is about to end, an insert it
sent before then starts within the transit allowance of the lease's end
(`pg_lease.leased`), and it runs for at most the write limit (`ch.write_limit_s`,
`pg.wait_out`). The ClickHouse steps that follow then find every copy that arrives
within that bound.

`pg_knowledge.delete` does the same for knowledge documents: it removes the scope's
heads, deliveries, ingestion jobs and dataset catalog rows, and a namespace's source
worker metadata (`_PG_WORKER_METADATA`), under the namespaces' document lock, keeps the
document ids of every version of the scope's documents as evidence that refuses a
write built from them (`loom.erased_documents`), and waits out the removed deliveries'
publishers.
"""

from __future__ import annotations

import asyncio
import json
import logging
import time
from collections.abc import AsyncIterator, Sequence
from datetime import datetime
from typing import Any
from uuid import UUID

from server.core import jobs, org_quota, pg, usage_counts
from server.core.datetimes import to_naive_utc
from server.erasure.domain.scopes import ERASED
from server.erasure.store.predicates import PERSON_COLUMNS, PRINCIPAL_KINDS
from server.knowledge.domain.suites import PG_TABLES
from server.memory.domain.content_keys import key_sql, open_row
from server.memory.domain.head_row import TYPED_HEAD_FIELDS, head_row
from server.settings import settings
from server.tasks.domain.reminders import REMINDER_KIND, REMINDER_SUBJECT

log = logging.getLogger(__name__)

# The consolidated heads a page's user rows fed, under any identity, with their revision
# counts: tagged `consolidated` and `src:<key>` with a key the user ($4) holds in the
# page's cut ($2, $3), in the head's own namespace (`predicates.CONSOLIDATED_IN`), the
# cut's own ids aside. A row of another namespace built from a key of the same name is
# not the user's, so each tag is matched with its namespace. `tagged` is materialized so
# each consolidated head's tags are expanded once per page. It reads every consolidated
# head of the cut's namespaces, so its cost grows with those namespaces until the tags
# have an index.
_DEPENDENTS = """
WITH cut AS (SELECT * FROM unnest($2::text[], $3::uuid[]) AS p(namespace, memory_id)),
mine AS (
    SELECT DISTINCT namespace, 'src:' || k AS tag FROM (
        SELECT c.namespace, c.memory_key AS k FROM loom.memory_current c JOIN cut
        USING (namespace, memory_id)
        WHERE c.org = $1 AND c.memory_id = ANY($3::uuid[]) AND c.user_id = $4
        UNION SELECT r.namespace, coalesce(r.memory_key, r.row->>'memory_key')
        FROM loom.memory_revisions r JOIN cut USING (namespace, memory_id)
        WHERE r.org = $1 AND r.memory_id = ANY($3::uuid[]) AND r.user_id = $4) AS keys),
tagged AS MATERIALIZED (
    SELECT c.namespace, c.memory_id, t.tag FROM loom.memory_current c
    CROSS JOIN LATERAL jsonb_array_elements_text(c.row->'tags') AS t(tag)
    WHERE c.org = $1 AND c.consolidated AND c.namespace IN (SELECT namespace FROM mine)),
hits AS (
    SELECT DISTINCT h.namespace, h.memory_id FROM tagged h
    JOIN mine ON (mine.namespace, mine.tag) = (h.namespace, h.tag)
    WHERE (h.namespace, h.memory_id) NOT IN (SELECT namespace, memory_id FROM cut))
SELECT h.namespace, h.memory_id, (SELECT count(*) FROM loom.memory_revisions r
    WHERE r.org = $1 AND r.memory_id = h.memory_id AND r.namespace = h.namespace) AS n
FROM hits h
"""


def _evidence(quiet_at: str = "now()") -> str:
    """The CTE keeping each id `gone` removed as deletion evidence, with `quiet_at`: when
    no publisher of what it removed can still land a row. Each column keeps the later of
    what is stored and what this statement stamps, so the heads' statement never moves
    the revisions' back, and an id erased again later restarts its evidence."""
    return (
        "evidence AS (INSERT INTO loom.erased_memories AS e (org, namespace, memory_id, "
        f"quiet_at) SELECT DISTINCT org, namespace, memory_id, {quiet_at} FROM gone "
        "ON CONFLICT (org, namespace, memory_id) DO UPDATE SET "
        "erased_at = GREATEST(e.erased_at, EXCLUDED.erased_at), "
        "quiet_at = GREATEST(e.quiet_at, EXCLUDED.quiet_at) "
        "WHERE e.erased_at < EXCLUDED.erased_at OR e.quiet_at < EXCLUDED.quiet_at)"
    )


# `memory_deliveries.targets`' audit-row bit: a copy of `pg_memory.AUDIT_ROW`, which this
# layer cannot import (pinned equal in test_pg_authority).
_AUDIT_ROW = 4
# The order every locker of heads takes them in: a copy of `pg_memory._KEY_ORDER`,
# unaliased (pinned equal in test_pg_authority).
_KEY_ORDER = "ORDER BY org, namespace, agent, user_id, session_id, memory_key"

# The order every locker of knowledge heads takes them in: a copy of
# `pg_documents._KEY_ORDER`, which this layer cannot import (pinned equal in
# test_pg_authority).
_KNOWLEDGE_KEY_ORDER = "ORDER BY org, namespace, source_uri"

# The tables whose rows leave a page with its memories' revisions: each has the columns a
# page's predicate on the revisions reads.
_FOLLOWERS = ("memory_journal", "memory_vector_stage", "memory_redactions")


def _delete_followers(where_r: str) -> str:
    """The statement deleting a page's rows of `_FOLLOWERS` (`where_r`, aliased `r.`): how
    many it removed."""
    deletes = ", ".join(
        f"gone_{t} AS (DELETE FROM loom.{t} r WHERE {where_r} RETURNING 1)" for t in _FOLLOWERS
    )
    counts = " + ".join(f"(SELECT count(*) FROM gone_{t})" for t in _FOLLOWERS)
    return f"WITH {deletes} SELECT {counts}"


_BUMP_SCOPES = (
    "INSERT INTO loom.scope_generations AS g (org, scope, generation) "
    'SELECT $1, ns, 1 FROM unnest($2::text[]) AS ns ORDER BY ns COLLATE "C" '
    "ON CONFLICT (org, scope) DO UPDATE SET generation = g.generation + 1"
)


async def _erase(org: str, namespaces: list[str] | None, user_id: str | None) -> int:
    """The scope's rows out of Postgres, then the wait for their publishers."""
    removed, leases = await _erase_once(org, namespaces, user_id)
    # A delivery another holder finished is kept settled until the insert bound has
    # passed after its lease and any fence (`pg_memory.sweep_settled`): its lease is
    # among these.
    await pg.wait_out(leases)
    return removed


async def _earlier_run(
    conn: Any, org: str, namespaces: list[str] | None, table: str = "loom.erased_memories"
) -> list[float]:
    """An earlier run of this erasure that removed rows and stopped before its wait, as a
    lease: its evidence (`table`) says until when a publisher of them may still land one
    (`quiet_at`), and this run, which finds them gone, waits as long. Read before this run
    deletes anything. A user's scope has no column to read the evidence by: the org's
    stands for it, another erasure's wait in the org included."""
    where = "org = $1 AND quiet_at > now()"
    params: list[Any] = [org]
    if namespaces is not None:
        where += " AND namespace = ANY($2::text[])"
        params.append(namespaces)
    left_s = await conn.fetchval(
        f"SELECT extract(epoch FROM max(quiet_at) - now()) FROM {table} WHERE {where}",
        *params,
    )
    # `pg.wait_out` adds the insert bound to a lease; `quiet_at` holds it already.
    return [] if left_s is None else [float(left_s) - pg.insert_bound_s()]


async def _erase_once(
    org: str, namespaces: list[str] | None, user_id: str | None
) -> tuple[int, list[float]]:
    """One run of the step without its wait: the rows it removed and the leases of their
    publishers, over every page."""
    limit = settings.pg_erasure_page_rows
    names = sorted(set(namespaces or []))
    removed = 0
    leases: list[float] = []
    took_ms: list[int] = []
    # A large scope takes longer than a request's statement budget, on the client's
    # timeout as on the server's: its own connection, with neither. Each page commits
    # before the next begins, so nothing is held between them.
    async with pg.dedicated(session_class="long") as conn:
        last = False
        while not last:
            started = time.monotonic()
            n, page_leases, last = await _erase_page(conn, org, names, user_id, limit)
            took_ms.append(int((time.monotonic() - started) * 1000))
            if not n and not last:
                # Every page but the last removes a row; anything else would spin.
                raise RuntimeError("an erasure page removed nothing before its last page")
            removed += n
            leases += page_leases
    log.info(
        "erasure pg step: %d pages, first %d ms, longest %d ms",
        len(took_ms),
        took_ms[0],
        max(took_ms),
    )
    return removed, leases


def _within[T](rows: Sequence[tuple[T, int]], limit: int) -> list[T]:
    """The longest prefix of `rows`, each an id and its revision count, whose heads and
    revisions stay within `limit`, and never less than one id: a memory with more
    revisions is a page of its own."""
    taken: list[T] = []
    size = 0
    for item, revisions in rows:
        size += 1 + revisions
        if taken and size > limit:
            break
        taken.append(item)
    return taken


def _page[T](
    dependents: Sequence[tuple[T, int]], cut: Sequence[tuple[T, int]], limit: int
) -> tuple[list[T], list[T]]:
    """A user page within `limit`: the dependents first, then the cut. Removing a
    dependent before the rows that fed it is always safe, as it is in the scope either
    way; a user row removed without its dependents would leave them unfound, since a
    later page finds a dependent only through the keys the user still holds."""
    taken = _within([*dependents, *cut], limit)
    return taken[: len(dependents)], taken[len(dependents) :]


async def _erase_page(
    conn: Any, org: str, names: list[str], user_id: str | None, limit: int
) -> tuple[int, list[float], bool]:
    """One page of the step in its own transaction, committed on return: the rows it
    removed, the leases of their publishers, and whether it was the last page, which
    marks the step."""
    from server.erasure.store.consent import current_policy

    refusals = current_policy()
    async with conn.transaction():
        # Idle in this transaction while a twin insert of its refusals runs; a user's
        # capture of chunks and embeddings raises the limit for its reads.
        idle_ms = pg.idle_across_ch_ms(writes=1)
        await conn.execute(f"SET LOCAL idle_in_transaction_session_timeout = {idle_ms}")
        await refusals.lock_erasure(conn, org, user_id)
        if user_id is None:
            await refusals.lock_namespaces(conn, org, names)
        # Read before this page deletes anything; a user's scope reads the org's evidence.
        earlier = await _earlier_run(conn, org, names if user_id is None else None)
        candidates, read_all = await _candidates(conn, org, names, user_id, limit)
        cut = _within(candidates, limit)
        dependents: list[tuple[str, UUID]] = []
        if user_id is not None and cut:
            # A dependent is in the namespace of the row that fed it: with the cut's
            # namespaces held, no commit adds one there before the page's commit.
            await refusals.lock_namespaces(conn, org, [ns for ns, _ in cut])
            found = await conn.fetch(
                _DEPENDENTS, org, [ns for ns, _ in cut], [i for _, i in cut], user_id
            )
            counted = [((d["namespace"], d["memory_id"]), int(d["n"])) for d in found]
            counts = dict(candidates)
            dependents, cut = _page(counted, [(p, counts[p]) for p in cut], limit)
        last = read_all and len(cut) == len(candidates)
        pairs = [*dependents, *cut]
        args: list[Any] = [org, [ns for ns, _ in pairs], [i for _, i in pairs]]
        where_c, where_r = _page_where(""), _page_where("r.")
        if user_id is not None:
            # A user's own rows, or a dependent: never another identity's row of a pair.
            args += [user_id, [ns for ns, _ in dependents], [i for _, i in dependents]]
            listed = "(SELECT * FROM unnest($5::text[], $6::uuid[]))"
            where_c += f" AND (user_id = $4 OR (namespace, memory_id) IN {listed})"
            where_r += f" AND (r.user_id = $4 OR (r.namespace, r.memory_id) IN {listed})"
        # Locks in a commit's order: heads by key (`_KEY_ORDER`), then generations, then
        # the page's deliveries by seq, locked before their leases are read so a claim
        # cannot take one between the read and the delete (`claim_due` skips locked rows).
        await conn.execute(
            f"SELECT 1 FROM loom.memory_current WHERE {where_c} {_KEY_ORDER} FOR UPDATE",
            *args,
        )
        # Advancing each generation makes an admission that captured the old one check its
        # gap again, and a commit that judged it before judge again. A dependent is in the
        # namespace of the row that fed it.
        bumped = names if user_id is None else sorted({ns for ns, _ in pairs})
        await conn.execute(_BUMP_SCOPES, org, bumped)
        await conn.execute(
            "SELECT 1 FROM loom.memory_deliveries d JOIN loom.memory_revisions r "
            f"USING (org, namespace, seq) WHERE {where_r} "
            "ORDER BY d.org, d.namespace, d.seq FOR UPDATE OF d",
            *args,
        )
        await _capture_history(conn, where_r, where_c, args, user_id)
        # The page's journal rows, staged vectors and redaction rows go with its memories.
        follow = await conn.fetchval(_delete_followers(where_r), *args)
        # The deliveries go with their revisions (ON DELETE CASCADE). This statement locks
        # them and reads their leases, any committed since the locks above included, and
        # moves the audit rows ClickHouse lacks to the outbox: the audit trail outlives the
        # memory. Each removed id is kept as deletion evidence, refused at a commit.
        bound = f"${len(args) + 1}"
        # With no delivery removed, no publisher is left to wait for.
        quiet_at = (
            "coalesce((SELECT now() + make_interval(secs => max(left_s) + "
            f"{bound}) FROM held HAVING count(*) > 0), now())"
        )
        # The page's counter rows go with its memory ids, locked in key order as the usage
        # fold locks them (`pg_memory.fold_usage`); a racing fold's row goes with the id's
        # evidence (`pg_memory.sweep_erasure_evidence`).
        await conn.execute(
            "DELETE FROM loom.memory_usage_counters WHERE (org, namespace, memory_id) IN ("
            "SELECT u.org, u.namespace, u.memory_id FROM loom.memory_usage_counters u "
            f"WHERE {_page_where('u.')} ORDER BY u.org, u.namespace, u.memory_id "
            "FOR UPDATE OF u)",
            *args[:3],
        )
        removed = await conn.fetchrow(
            f"WITH gone AS (DELETE FROM loom.memory_revisions r WHERE {where_r} "
            "RETURNING org, namespace, seq, memory_id, audit), "
            f"held AS (SELECT {pg.LEASE_LEFT_S} AS left_s, d.targets, gone.org, "
            "  gone.namespace, gone.audit FROM loom.memory_deliveries d "
            f"  JOIN gone USING (org, namespace, seq) FOR UPDATE OF d), {_evidence(quiet_at)}, "
            "outbox AS (INSERT INTO loom.audit_outbox (org, namespace, row_hash, audit, due_at) "
            "  SELECT org, namespace, audit->>'row_hash', audit, "
            f"    now() + make_interval(secs => greatest(left_s, 0) + {bound}) "
            f"  FROM held WHERE targets & {_AUDIT_ROW} <> 0 ON CONFLICT DO NOTHING) "
            "SELECT (SELECT count(*) FROM gone) AS n, "
            "  coalesce((SELECT array_agg(left_s) FROM held), '{}') AS left_s",
            *args,
            pg.insert_bound_s(),
        )
        heads = await conn.fetchrow(
            f"WITH gone AS (DELETE FROM loom.memory_current WHERE {where_c} "
            "RETURNING org, namespace, memory_id, row->>'tombstoned_at' AS tombstoned_at), "
            f"{_evidence()} SELECT count(*) AS n, "
            "count(*) FILTER (WHERE tombstoned_at IS NULL) AS live FROM gone",
            *args,
        )
        # In the rows' transaction, so the key goes with them. The ciphertext they leave in
        # freed pages and backups stays readable until the key's partition is rewritten and
        # the backups and WAL archived before then expire (storage-authority.md).
        await conn.execute(_DELETE_KEYS, *args[:3])
        if last:
            await _mark_step(conn, org)
        # Last, so the counter row is the last lock taken and held only to the commit.
        await usage_counts.apply(conn, org, org_quota.MEMORIES, -int(heads["live"]), key=org)
    leases = [float(x) for x in [*removed["left_s"], *earlier]]
    return int(removed["n"] or 0) + int(heads["n"]) + int(follow), leases, last


# The content keys of the page's memories ($2, $3) that no head or revision holds any more:
# a pair's rows of another identity, which a user's page leaves, keep theirs. The page's
# refusal locks keep every commit out of its namespaces, so none adds a row of a pair
# meanwhile. A journal row goes with its revision.
_DELETE_KEYS = (
    "DELETE FROM loom.content_keys k USING unnest($2::text[], $3::uuid[]) AS p(namespace, id) "
    "WHERE k.org = $1 AND k.namespace = p.namespace AND k.key_id = p.id "
    "AND NOT EXISTS (SELECT 1 FROM loom.memory_current c WHERE c.org = $1 "
    "AND c.memory_id = p.id AND c.namespace = p.namespace) "
    "AND NOT EXISTS (SELECT 1 FROM loom.memory_revisions r WHERE r.org = $1 "
    "AND r.memory_id = p.id AND r.namespace = p.namespace)"
)


def _page_where(alias: str) -> str:
    """A statement's rows of the page's (namespace, memory_id) pairs ($2, $3). The id arm
    comes first so it reads the (org, memory_id) index; a restored namespace keeps the
    ids, so the pair decides."""
    return (
        f"{alias}org = $1 AND {alias}memory_id = ANY($3::uuid[]) AND "
        f"({alias}namespace, {alias}memory_id) IN (SELECT * FROM unnest($2::text[], $3::uuid[]))"
    )


async def _candidates(
    conn: Any, org: str, names: list[str], user_id: str | None, limit: int
) -> tuple[list[tuple[tuple[str, UUID], int]], bool]:
    """Up to `limit` of the scope's own memories, each a (namespace, memory_id) pair with
    its revision count: heads, then, if fewer, memories whose head is gone. Read from
    what the scope still holds, never from a cursor, so a rerun or another build resumes
    where any run stopped. True with them when the reads found every memory left."""
    if user_id is None:
        scope_args: list[Any] = [names]
        scope_c = "namespace = ANY($2::text[])"
        scope_r = "r.namespace = ANY($2::text[])"
        no_head = ""
    else:
        scope_args = [user_id]
        scope_c, scope_r = "user_id = $2", "r.user_id = $2"
        no_head = " AND c.user_id = r.user_id"
    found = await conn.fetch(
        f"SELECT namespace, memory_id FROM loom.memory_current WHERE org = $1 AND {scope_c} "
        "LIMIT $3",
        org,
        *scope_args,
        limit,
    )
    pairs = [(f["namespace"], f["memory_id"]) for f in found]
    read_all = len(found) < limit
    if read_all:
        # Rows, not distinct pairs, so the read stops at `limit` however the memories'
        # revisions spread.
        found = await conn.fetch(
            f"SELECT r.namespace, r.memory_id FROM loom.memory_revisions r "
            f"WHERE r.org = $1 AND {scope_r} AND NOT EXISTS (SELECT 1 FROM "
            "loom.memory_current c WHERE c.org = r.org AND c.memory_id = r.memory_id "
            f"AND c.namespace = r.namespace{no_head}) LIMIT $3",
            org,
            *scope_args,
            limit,
        )
        read_all = len(found) < limit
        # Each memory once, in the order read.
        pairs += list(dict.fromkeys((f["namespace"], f["memory_id"]) for f in found))
    counts = await conn.fetch(
        "SELECT (SELECT count(*) FROM loom.memory_revisions r WHERE r.org = $1 "
        "AND r.memory_id = p.memory_id AND r.namespace = p.namespace) AS n "
        "FROM unnest($2::text[], $3::uuid[]) WITH ORDINALITY AS p(namespace, memory_id, i) "
        "ORDER BY p.i",
        org,
        [ns for ns, _ in pairs],
        [i for _, i in pairs],
    )
    return [(p, int(c["n"])) for p, c in zip(pairs, counts, strict=True)], read_all


async def _capture_history(
    conn: Any, where_r: str, where_c: str, args: list[Any], user_id: str | None
) -> None:
    """Keep payload fingerprints and dependent keys before native history is removed.

    Delivered revisions may retain only typed metadata. Their plaintext is captured
    from ClickHouse history by the refusal step; their keys still find raw dependents.
    Each batch's refusals also go to the refusal twin before the page commits.
    """
    from server.erasure.store.refusals import capture_native_chunks, record_with_twin

    async def capture(batch: list[dict[str, Any]]) -> None:
        payloads = [
            open_row(source["row"], source["content_key"])
            for source in batch
            if source["row"] is not None
        ]
        await record_with_twin(
            conn,
            payloads,
            scope_kind="namespace" if user_id is None else "user_id",
            scope_value=user_id,
        )
        if user_id is not None:
            await capture_native_chunks(
                conn,
                [
                    {key: value for key, value in row.items() if key not in ("row", "content_key")}
                    for row in batch
                ],
                user_id,
            )

    revisions = (
        f"SELECT r.row, {key_sql('r')} AS content_key, r.org, r.namespace, "
        "coalesce(r.agent, r.row->>'agent', '') AS agent, "
        "r.user_id, coalesce(r.memory_key, r.row->>'memory_key', '') AS memory_key "
        f"FROM loom.memory_revisions r WHERE {where_r}"
    )
    heads = (
        f"SELECT {', '.join(TYPED_HEAD_FIELDS)}, row, {key_sql('c')} AS content_key "
        f"FROM loom.memory_current c WHERE {where_c}"
    )
    batch: list[dict[str, Any]] = []

    async def add(source: dict[str, Any]) -> None:
        batch.append(source)
        if len(batch) >= 1000:
            await capture(batch)
            batch.clear()

    async for source in conn.cursor(revisions, *args):
        await add(dict(source))
    async for source in conn.cursor(heads, *args):
        # A head's payload is its row, opened, with its typed columns laid over it.
        await add({**dict(source), "row": head_row(source)})
    await capture(batch)


async def _mark_step(conn: Any, org: str) -> None:
    """The running saga's step recorded in its ledger row, in this step's transaction
    (`pg_ledger.mark_step`); outside a saga, nothing."""
    from server.erasure.store import mutations, pg_ledger

    saga, step = mutations.current_saga()
    if saga and step:
        await pg_ledger.mark_step(conn, org, saga, step)


def _storable_names(org: str, namespace: str | Sequence[str]) -> list[str]:
    """The namespaces of `namespace` Postgres can store, sorted; none for an org it cannot.
    A name Postgres cannot store holds no row there."""
    if pg.unstorable(org):
        return []
    names = [namespace] if isinstance(namespace, str) else namespace
    return sorted({n for n in names if not pg.unstorable(n)})


async def delete_pg_memory_by_namespace(org: str, namespace: str | Sequence[str]) -> int:
    names = _storable_names(org, namespace)
    if not names:
        return 0
    return await _erase(org, names, None)


async def delete_pg_memory_by_user(org: str, user_id: str) -> int:
    if pg.unstorable((org, user_id)):
        return 0  # no row holds what Postgres cannot store
    return await _erase(org, None, user_id)


async def _erase_knowledge(org: str, namespaces: list[str] | None, user_id: str | None) -> int:
    """The scope's knowledge heads, deliveries, ingestion jobs and dataset catalog rows
    (`loom.knowledge_heads`, `loom.knowledge_deliveries`, `loom.knowledge_jobs`,
    `loom.knowledge_datasets`) and a namespace's source worker enrollment, account,
    approval and reader rows (`_PG_WORKER_METADATA`) out of Postgres, their documents'
    ids kept as deletion evidence, then the wait for the publishers of those deliveries,
    so the documents step below finds every copy they could land."""
    import asyncpg

    # A user's scope can grow by a namespace that sorts before one it holds, against a
    # concurrent erasure's order, and Postgres then aborts one side: run again. The
    # third attempt's deadlock is raised.
    for attempt in range(3):
        try:
            removed, leases = await _erase_knowledge_once(org, namespaces, user_id)
            break
        except asyncpg.exceptions.DeadlockDetectedError:
            if attempt == 2:
                raise
    await pg.wait_out(leases)
    return removed


async def _erase_knowledge_once(
    org: str, namespaces: list[str] | None, user_id: str | None
) -> tuple[int, list[float]]:
    # A large scope outlasts a request's statement budget: its own connection, with none.
    async with pg.dedicated(session_class="long") as conn, conn.transaction():
        # Idle in this transaction while each ClickHouse evidence read runs.
        await conn.execute(
            f"SET LOCAL idle_in_transaction_session_timeout = {pg.idle_across_ch_read_ms()}"
        )
        arg: list[str] | str  # the namespaces, or the user
        scoped: list[str] | None  # None: a user's scope reads the org's evidence
        if user_id is None:
            names = sorted(set(namespaces or []))
            where, arg, scoped = "org = $1 AND namespace = ANY($2::text[])", names, names
            await _lock_knowledge(conn, org, names)
        else:
            where, arg, scoped = "org = $1 AND user_id = $2", user_id, None
            await _lock_user_knowledge(conn, org, user_id)
        earlier = await _earlier_run(conn, org, scoped, "loom.erased_documents")
        # Locks in a commit's order: heads by key, then the deliveries.
        await conn.execute(
            f"SELECT 1 FROM loom.knowledge_heads WHERE {where} {_KNOWLEDGE_KEY_ORDER} FOR UPDATE",
            org,
            arg,
        )
        # A parked delivery's last send is covered by its `fenced_until`, and a settled
        # one's (taken over and finished) replaced request by its lease.
        leases = await conn.fetch(
            f"DELETE FROM loom.knowledge_deliveries d WHERE {where} RETURNING d.namespace, "
            f"d.row->>'doc_id' AS doc_id, {pg.LEASE_LEFT_S} AS left_s",
            org,
            arg,
        )
        heads = await conn.fetch(
            f"DELETE FROM loom.knowledge_heads WHERE {where} "
            "RETURNING namespace, row->>'doc_id' AS doc_id, NOT deleted AS live",
            org,
            arg,
        )
        left = [float(r["left_s"]) for r in leases]
        # Every version's doc_id, ClickHouse's too, read under the namespaces' locks: a
        # write built from a read of any of them, one a later write replaced included,
        # keeps its id and is refused. A write that reads after the erasure carries none
        # (a new version takes a fresh id, and a deleted document lends none).
        quiet_s = max(left) + pg.insert_bound_s() if left else 0.0
        removed = sorted({(r["namespace"], r["doc_id"]) for r in [*leases, *heads] if r["doc_id"]})
        await _keep_evidence(conn, org, removed, quiet_s)
        async for page in documents_in_clickhouse(org, scoped, user_id):
            await _keep_evidence(conn, org, page, quiet_s)
        worker_metadata = 0 if scoped is None else await _delete_worker_metadata(conn, org, scoped)
        # Last, so their row locks are held only to the commit (a take skips a locked job,
        # `pg_jobs.take`); a run's next read or save of a deleted job finds no row and
        # stops (`JobGone`).
        jobs = await conn.fetchval(
            f"WITH gone AS (DELETE FROM loom.knowledge_jobs WHERE {where} RETURNING 1)"
            " SELECT count(*) FROM gone",
            org,
            arg,
        )
        catalog = await conn.fetchval(
            f"WITH gone AS (DELETE FROM loom.knowledge_datasets WHERE {where} RETURNING 1)"
            " SELECT count(*) FROM gone",
            org,
            arg,
        )
        await _mark_step(conn, org)
        # Last: the counter row is held only to the commit, never across the reads above.
        live = sum(1 for r in heads if r["live"])
        await usage_counts.apply(conn, org, org_quota.DOCUMENTS, -live, key=org)
    count = len(heads) + len(leases) + int(jobs) + int(catalog) + worker_metadata
    return count, [*left, *earlier]


# Source worker metadata: a collection's approvals, and the enrollment challenges,
# accounts and reader links of canonical sign-in owners (`subject`), never an end user's
# (`user_id` is '-'). Namespace erasure deletes every row; an owner's deprovisioning
# deletes the owner's (`pg_mcp_worker_enrollment.SUBJECT_TABLES`); a user erasure holds none.
_PG_WORKER_METADATA = (
    "loom.mcp_worker_enrollment_challenges",
    "loom.mcp_worker_accounts",
    "loom.mcp_worker_approvals",
    "loom.mcp_worker_source_readers",
)


async def _delete_worker_metadata(conn: Any, org: str, namespaces: list[str]) -> int:
    removed = 0
    for table in _PG_WORKER_METADATA:
        count = await conn.fetchval(
            f"WITH gone AS (DELETE FROM {table} WHERE org = $1 AND namespace = ANY($2::text[])"
            " RETURNING 1) SELECT count(*) FROM gone",
            org,
            namespaces,
        )
        removed += int(count)
    return removed


async def documents_in_clickhouse(
    org: str, namespaces: list[str] | None, user_id: str | None, *, ch: Any = None
) -> AsyncIterator[list[tuple[str, str]]]:
    """The (namespace, doc_id) of every loom.documents version of the scope ClickHouse
    holds, merged-away ones aside, page by page along the table's key (each namespace
    by source URI), each read sequentially consistent: a version another replica
    acknowledged is among them. A user's scope first reads the namespaces holding the
    user's rows."""
    from server.core.ch import get_client, sequential_reads

    ch = ch or get_client()
    size = settings.pg_erasure_evidence_page_rows
    mine = "" if user_id is None else " AND user_id = {uid:String}"
    if user_id is None:
        names = sorted(namespaces or [])
    else:
        with sequential_reads():
            rows = await ch.query_all(
                "SELECT DISTINCT namespace FROM loom.documents "
                "WHERE org = {org:String} AND user_id = {uid:String} ORDER BY namespace",
                params={"org": org, "uid": user_id},
            )
        names = [str(r["namespace"]) for r in rows]
    for ns in names:
        params: dict[str, Any] = {
            "org": org,
            "ns": ns,
            "uid": user_id,
            "n": size,
            "uri": "",
            "id": "",
        }
        while True:
            with sequential_reads():
                rows = await ch.query_all(
                    "SELECT DISTINCT source_uri, toString(doc_id) AS id FROM loom.documents "
                    f"WHERE org = {{org:String}} AND namespace = {{ns:String}}{mine} "
                    # The plain bound is what the key analysis uses (it skips the
                    # granules before it); the tuple orders ids within a source.
                    "AND source_uri >= {uri:String} "
                    "AND (source_uri, id) > ({uri:String}, {id:String}) "
                    "ORDER BY source_uri, id LIMIT {n:UInt32}",
                    params=params,
                )
            page = [(str(r["source_uri"]), str(r["id"])) for r in rows]
            if page:
                yield [(ns, doc_id) for _, doc_id in page]
            if len(page) < size:
                break
            params["uri"], params["id"] = page[-1]


async def _keep_evidence(conn: Any, org: str, gone: list[tuple[str, str]], quiet_s: float) -> None:
    if not gone:
        return
    await conn.execute(
        "INSERT INTO loom.erased_documents AS e (org, namespace, doc_id, quiet_at) "
        "SELECT $1, ns, id, now() + make_interval(secs => $4) "
        "FROM unnest($2::text[], $3::text[]) AS g(ns, id) "
        "ON CONFLICT (org, namespace, doc_id) DO UPDATE SET erased_at = now(), "
        "quiet_at = GREATEST(e.quiet_at, EXCLUDED.quiet_at)",
        org,
        [ns for ns, _ in gone],
        [doc_id for _, doc_id in gone],
        quiet_s,
    )


async def _lock_knowledge(conn: Any, org: str, namespaces: list[str]) -> None:
    """These namespaces' document lock alone (`pg.KNOWLEDGE_LOCK_KEY`), in the sorted
    order the caller passes: their commits wait for this transaction."""
    for ns in namespaces:
        await conn.execute(f"SELECT pg_advisory_xact_lock({pg.KNOWLEDGE_LOCK_KEY})", org, ns)


async def _lock_user_knowledge(conn: Any, org: str, user_id: str) -> None:
    """Lock every namespace holding the user's documents or the dataset catalog rows
    Postgres holds of theirs (a headless source's, which an approval writes under this
    lock), reading again once they are locked until no namespace more holds one: a commit
    landed meanwhile is in scope. An approval adding a first Postgres row elsewhere (of a
    dataset only ClickHouse held) is found by the residue census, and the saga runs
    again."""
    locked: set[str] = set()
    while True:
        held = {
            r["namespace"]
            for r in await conn.fetch(
                "SELECT namespace FROM loom.knowledge_heads WHERE org = $1 AND user_id = $2 "
                "UNION SELECT namespace FROM loom.knowledge_deliveries "
                "WHERE org = $1 AND user_id = $2 "
                "UNION SELECT namespace FROM loom.knowledge_datasets "
                "WHERE org = $1 AND user_id = $2",
                org,
                user_id,
            )
        }
        if held <= locked:
            return
        await _lock_knowledge(conn, org, sorted(held - locked))
        locked |= held


async def delete_pg_knowledge_by_namespace(org: str, namespace: str | Sequence[str]) -> int:
    names = _storable_names(org, namespace)
    if not names:
        return 0
    return await _erase_knowledge(org, names, None)


async def delete_pg_knowledge_by_user(org: str, user_id: str) -> int:
    """The knowledge the user wrote, in any namespace of the org."""
    if pg.unstorable((org, user_id)):
        return 0
    return await _erase_knowledge(org, None, user_id)


async def _erase_cell_jobs(org: str, namespaces: list[str] | None, user_id: str | None) -> int:
    """The scope's jobs out of `loom.jobs` (`server/core/jobs.py`) in two transactions. The
    first cancels the jobs the step deletes and scrubs the scope's part from the others,
    raising each token, so no run starts on what the step erases and a run in flight writes
    nothing more. Once those runs' leases have passed, the second deletes the cancelled jobs
    and the scrubbed jobs' index rows of what their payloads no longer hold. A run of the
    step after a crash between the two finds the same jobs and waits again."""
    async with pg.dedicated(session_class="long") as conn, conn.transaction():
        if user_id is None:
            fenced = await jobs.fence_namespaces(conn, org, namespaces or [])
        else:
            fenced = await jobs.fence_user(conn, org, user_id)
    await pg.wait_out(fenced.leases)
    async with pg.dedicated(session_class="long") as conn, conn.transaction():
        removed = await jobs.erase_fenced(conn, org, fenced, namespaces=namespaces, user_id=user_id)
        await _mark_step(conn, org)
    return removed


async def delete_pg_cell_jobs_by_namespace(org: str, namespace: str | Sequence[str]) -> int:
    names = _storable_names(org, namespace)
    if not names:
        return 0
    return await _erase_cell_jobs(org, names, None)


async def delete_pg_cell_jobs_by_user(org: str, user_id: str) -> int:
    """The jobs carrying the user's content or memories, in any namespace of the org."""
    if pg.unstorable((org, user_id)):
        return 0
    return await _erase_cell_jobs(org, None, user_id)


def _pg_names_user(key: str, param: str) -> str:
    """A document row (`row`) whose `key` (`kind:subject`) names the user under one of
    their spellings (`param`, lower-cased)."""
    return f"lower(regexp_replace(row->>'{key}', '{PRINCIPAL_KINDS}', '')) = ANY({param}::text[])"


# The tables whose document rows those keys are on.
_PG_DOCUMENT_TABLES = frozenset({"loom.knowledge_heads", "loom.knowledge_deliveries"})


def _pg_document_person(param: str) -> str:
    """A document row naming the user in one of `PERSON_COLUMNS` (`DOCUMENT_PERSON`)."""
    return "(" + " OR ".join(_pg_names_user(k, param) for k in PERSON_COLUMNS) + ")"


async def scrub_pg_document_people(
    org: str, spellings: Sequence[str], *, before: datetime | None = None
) -> int:
    """Stand ERASED in for the user in the document heads and owed rows of any writer that
    name them (`spellings`, lower-cased) in one of `PERSON_COLUMNS`, with `before` only
    for a name set before that time (as `steps_living_documents.scrub_document_people`),
    then wait out the publishers that may still send an owed row as it was, so the
    ClickHouse rewrite after this finds every copy. The values rewritten; 0 without the
    Postgres authority."""
    names = [s for s in spellings if not pg.unstorable(s)]
    if not pg.enabled() or pg.unstorable(org) or not names:
        return 0
    bound = [] if before is None else [to_naive_utc(before)]
    rewritten, leases = 0, []
    # A user's documents span the org: its own connection, with no statement timeout.
    async with pg.dedicated(session_class="long") as conn, conn.transaction():
        # Locked in a commit's order: heads by key, then the deliveries.
        await conn.execute(
            "SELECT 1 FROM loom.knowledge_heads "
            f"WHERE org = $1 AND {_pg_document_person('$2')} {_KNOWLEDGE_KEY_ORDER} FOR UPDATE",
            org,
            names,
        )
        for key, set_at in PERSON_COLUMNS.items():
            erased = f"row = jsonb_set(row, '{{{key}}}', to_jsonb($3::text))"
            named = f"org = $1 AND {_pg_names_user(key, '$2')}"
            if bound:  # the row keeps its times as ClickHouse's ISO text
                named += f" AND (row->>'{set_at}')::timestamp < $4"
            rewritten += int(
                await conn.fetchval(
                    f"WITH s AS (UPDATE loom.knowledge_heads SET {erased} WHERE {named}"
                    " RETURNING 1) SELECT count(*) FROM s",
                    org,
                    names,
                    ERASED,
                    *bound,
                )
            )
            owed = await conn.fetch(
                f"UPDATE loom.knowledge_deliveries d SET {erased} WHERE {named}"
                f" RETURNING {pg.LEASE_LEFT_S} AS left_s",
                org,
                names,
                ERASED,
                *bound,
            )
            rewritten += len(owed)
            leases += [float(r["left_s"]) for r in owed if r["left_s"] is not None]
    await pg.wait_out(leases)
    return rewritten


async def _erase_run_claims(org: str, namespaces: list[str] | None, user_id: str | None) -> int:
    """The scope's run-id claims out of `loom.run_claims` (`server/tasks/store/pg_run_claims.py`),
    in one transaction that marks the step. A claim lives only while its begin writes the
    run row, so a scope holds few."""
    async with pg.transaction() as conn:
        if user_id is None:
            status = await conn.execute(
                "DELETE FROM loom.run_claims WHERE org = $1 AND namespace = ANY($2::text[])",
                org,
                namespaces,
            )
        else:
            status = await conn.execute(
                "DELETE FROM loom.run_claims WHERE org = $1 AND user_id = $2", org, user_id
            )
        await _mark_step(conn, org)
    return int(str(status).split()[-1])


async def delete_pg_run_claims_by_namespace(org: str, namespace: str | Sequence[str]) -> int:
    names = _storable_names(org, namespace)
    if not names:
        return 0
    return await _erase_run_claims(org, names, None)


async def delete_pg_run_claims_by_user(org: str, user_id: str) -> int:
    if pg.unstorable((org, user_id)):
        return 0
    return await _erase_run_claims(org, None, user_id)


# The task inbox's tasks under the Postgres authority (server/tasks/store/pg_tasks.py): a
# namespace's go page by page, by task_id keyset through tasks_namespace, each page read
# with no transaction open and deleted by key in a transaction of its own. A page read from
# the start of the range would walk the index entries of every task deleted so far, which a
# held xmin horizon keeps from being marked dead. A task created meanwhile below the cursor
# is counted by the census, which fails the saga for a retry.
_TASK_PAGE = (
    "SELECT task_id FROM loom.tasks WHERE org = $1 AND namespace = $2 ORDER BY task_id LIMIT $3"
)
_TASK_NEXT_PAGE = (
    "SELECT task_id FROM loom.tasks WHERE org = $1 AND namespace = $2 AND task_id > $4 "
    "ORDER BY task_id LIMIT $3"
)
_DELETE_TASKS = (
    "DELETE FROM loom.tasks WHERE org = $1 AND task_id = ANY($2::uuid[]) "
    "RETURNING status = 'in_progress' AS leased"
)
# A reminder task names the accounts that should act in its brief, which the store keeps
# as JSON text: read through tasks_poster's prefix for the reminder's poster, a page at a
# time, and matched here as `predicates.REMINDER_ACCOUNTS` matches them.
_REMINDER_PAGE = (
    "SELECT task_id, brief FROM loom.tasks WHERE org = $1 AND lower(from_subject) = $2 "
    "AND from_subject = $2 AND kind = $3 AND ($4::uuid IS NULL OR task_id > $4) "
    "ORDER BY task_id LIMIT $5"
)


def _names_an_account(brief: str, spellings: frozenset[str]) -> bool:
    try:
        accounts = json.loads(brief).get("accounts")
    except (ValueError, AttributeError):
        return False
    return isinstance(accounts, list) and any(
        a in spellings for a in accounts if isinstance(a, str)
    )


async def _reminders_naming(conn: Any, org: str, spellings: Sequence[str]) -> list[UUID]:
    """The reminder tasks of the org whose brief names one of the user's `spellings`."""
    wanted = frozenset(spellings)
    found: list[UUID] = []
    after = None
    limit = settings.pg_erasure_page_rows
    while True:
        page = await conn.fetch(_REMINDER_PAGE, org, REMINDER_SUBJECT, REMINDER_KIND, after, limit)
        found += [r["task_id"] for r in page if _names_an_account(r["brief"], wanted)]
        if len(page) < limit:
            return found
        after = page[-1]["task_id"]


async def _delete_tasks(conn: Any, org: str, ids: Sequence[UUID]) -> tuple[int, bool]:
    """Delete tasks by id in one transaction; how many, and whether one was in progress."""
    async with conn.transaction():
        await pg.bound_lock_waits(conn)
        gone = await conn.fetch(_DELETE_TASKS, org, list(ids))
    return len(gone), any(r["leased"] for r in gone)


async def delete_pg_tasks_by_namespace(org: str, namespace: str | Sequence[str]) -> int:
    """The namespaces' tasks, page by page, then their counter rows, which the trigger left
    at 0, in the transaction that marks the step. A task deleted in progress may still
    have its last heartbeat's event on the way to ClickHouse, which sends it unawaited:
    the step waits the insert bound before its mark then, so the ClickHouse step after it
    finds the event."""
    names = _storable_names(org, namespace)
    if not names:
        return 0
    limit = settings.pg_erasure_page_rows
    removed, leased = 0, False
    async with pg.dedicated(session_class="long") as conn:
        for name in names:
            page = await conn.fetch(_TASK_PAGE, org, name, limit)
            while page:
                n, was_leased = await _delete_tasks(conn, org, [r["task_id"] for r in page])
                removed, leased = removed + n, leased or was_leased
                if len(page) < limit:
                    break
                page = await conn.fetch(_TASK_NEXT_PAGE, org, name, limit, page[-1]["task_id"])
    if leased:
        log.info("erasure pg step: waiting the insert bound for deleted tasks' heartbeats")
        await asyncio.sleep(pg.insert_bound_s())
    async with pg.transaction() as conn:
        await conn.execute(
            "DELETE FROM loom.task_counts WHERE org = $1 AND namespace = ANY($2::text[])",
            org,
            names,
        )
        await _mark_step(conn, org)
    return removed


async def delete_pg_tasks_by_user(org: str, spellings: Sequence[str]) -> int:
    """The reminder tasks whose brief names the user under any of their `spellings`, in
    every namespace of the org, page by page; a reminder's events name no account."""
    if pg.unstorable(org):
        return 0
    removed = 0
    limit = settings.pg_erasure_page_rows
    async with pg.dedicated(session_class="long") as conn:
        found = await _reminders_naming(conn, org, [s for s in spellings if not pg.unstorable(s)])
        for start in range(0, len(found), limit):
            removed += (await _delete_tasks(conn, org, found[start : start + limit]))[0]
        async with conn.transaction():
            await _mark_step(conn, org)
    return removed


# The task events the send pass has not sent (server/tasks/store/pg_task_outbox.py), a
# namespace's found through outbox_inbox's org prefix. A send of a row starts before its
# lease's end, or before the fence parking kept (`_SENDS_UNTIL`, NULL for a row never
# claimed), and lands within the insert bound. A row goes once that is past; the step
# waits out the latest time left and deletes again, so it keeps nothing between its
# statements, and one cut off runs again and still waits for each send.
_SENDS_UNTIL = "GREATEST(NULLIF(lease_until, 'infinity'), fenced_until)"
_DELETE_UNSENT = (
    "WITH gone AS (DELETE FROM loom.task_outbox WHERE org = $1 AND namespace = ANY($2::text[]) "
    f"AND COALESCE({_SENDS_UNTIL}, '-infinity') <= now() - make_interval(secs => $3) "
    "RETURNING 1) SELECT count(*) FROM gone"
)
_LEFT = (
    f"SELECT count(*) AS n, extract(epoch FROM max({_SENDS_UNTIL}) - now()) AS left_s "
    "FROM loom.task_outbox WHERE org = $1 AND namespace = ANY($2::text[])"
)
# Waits for rows a pass holds before the step fails and the saga runs it again: a pass that
# takes them again after each wait is one whose sends ClickHouse does not answer.
_OUTBOX_WAITS = 3


async def delete_pg_task_outbox_by_namespace(org: str, namespace: str | Sequence[str]) -> int:
    """The namespaces' task events not yet sent, each once no send of it can land, before
    the ClickHouse step deletes the events that landed. `pg_tasks.delete` ran first, so no
    transition of their tasks commits another."""
    names = _storable_names(org, namespace)
    if not names:
        return 0
    removed = 0
    for waits in range(_OUTBOX_WAITS + 1):
        async with pg.transaction() as conn:
            await pg.bound_lock_waits(conn)
            removed += int(await conn.fetchval(_DELETE_UNSENT, org, names, pg.insert_bound_s()))
            left = await conn.fetchrow(_LEFT, org, names)
            if not left["n"]:
                await _mark_step(conn, org)
        if not left["n"]:
            return removed
        if waits == _OUTBOX_WAITS:
            break
        # A send of a row left starts before that time and lands within the bound. A row
        # left with no send committed after the delete's snapshot; the next delete takes it.
        await pg.wait_out([] if left["left_s"] is None else [float(left["left_s"])])
    raise RuntimeError("the task event send pass still holds this namespace's events; retry")


async def delete_pg_idempotency(org: str) -> int:
    """The org's replay answers: as loom.idempotency's step, the scope is the org (no
    column names the namespace or the end user). A claim a request in flight holds is
    fenced instead, its token advanced and its lease ended: that request's commit no
    longer matches it and is refused (`pg_memory.IdempotencyFenced`), so no answer
    it built from erased rows is stored, and a retry takes the claim over above it."""
    if not pg.enabled() or pg.unstorable(org):
        return 0
    # Alone under the org's claim lock for the fence only: every claim is fenced here or
    # stamped after `fenced_at` (`idempotency.check_owned`).
    async with pg.transaction() as conn:
        await pg.fence_lock(conn, org)
        await conn.execute(
            "UPDATE loom.idempotency SET lease_token = lease_token + 1, lease_until = now() "
            "WHERE org = $1 AND state = 'running'",
            org,
        )
        fenced_at = await conn.fetchval(
            "INSERT INTO loom.idempotency_fences AS f (org, fenced_at) "
            "VALUES ($1, clock_timestamp()) "
            "ON CONFLICT (org) DO UPDATE SET fenced_at = GREATEST(f.fenced_at, EXCLUDED.fenced_at) "
            "RETURNING fenced_at",
            org,
        )
    # Its own connection, with no statement timeout: an org keeps a day of keys.
    async with pg.dedicated(session_class="long") as conn:
        n = await conn.fetchval(
            "WITH gone AS (DELETE FROM loom.idempotency WHERE org = $1 AND state <> 'running' "
            "AND created_at <= $2 RETURNING 1) SELECT count(*) FROM gone",
            org,
            fenced_at,
        )
    return int(n or 0)


# A namespace's regression suites: no user axis, as their ClickHouse tables have none.
_PG_SUITES = tuple(PG_TABLES.values())
# The census of the Postgres tables that can hold memory content: what a saga
# must leave at zero in its scope, and the step that owns each.
PG_CENSUS: dict[str, str] = {
    "pg:loom.memory_current": "pg_memory.delete",
    "pg:loom.memory_revisions": "pg_memory.delete",
    "pg:loom.memory_journal": "pg_memory.delete",
    "pg:loom.memory_vector_stage": "pg_memory.delete",
    "pg:loom.memory_redactions": "pg_memory.delete",
    "pg:loom.idempotency": "idempotency.delete",
    "pg:loom.knowledge_heads": "pg_knowledge.delete",
    "pg:loom.knowledge_deliveries": "pg_knowledge.delete",
    "pg:loom.knowledge_jobs": "pg_knowledge.delete",
    "pg:loom.mcp_worker_enrollment_challenges": "pg_knowledge.delete",
    "pg:loom.mcp_worker_accounts": "pg_knowledge.delete",
    "pg:loom.mcp_worker_approvals": "pg_knowledge.delete",
    "pg:loom.mcp_worker_source_readers": "pg_knowledge.delete",
    "pg:loom.knowledge_datasets": "pg_knowledge.delete",
    # A job's payload may hold memory content: counted through the namespace it acts in,
    # job_memories and job_users (`jobs.NAMESPACE_RESIDUE`, `jobs.USER_RESIDUE`). An
    # instance transfer's job is under no org and acts in no namespace: the step
    # `instance_transfers.drop` deletes it, found and counted through
    # `loom.instance_transfer_orgs` as a ledger transfer is.
    "pg:loom.jobs": "pg_cell_jobs.delete",
    # Briefs, notes and outcomes quote code and issue text: a namespace's tasks, and a
    # user's reminder tasks, whose brief names the accounts that should act. Counted
    # below, since a task has no user column.
    "pg:loom.tasks": "pg_tasks.delete",
    # A task event's note and reason quote what its caller wrote. An event names user '-'
    # (an ordinary task write sets no user), so a user scope holds none.
    "pg:loom.task_outbox": "pg_task_outbox.delete",
    **{f"pg:{table}": "knowledge_suites.delete" for table in _PG_SUITES},
}
# Substrates of PG_CENSUS a user scope holds no row of, so counts only in a namespace's.
PG_NAMESPACE_ONLY = frozenset(
    "pg:" + t for t in (*_PG_WORKER_METADATA, *_PG_SUITES, "loom.task_outbox")
)


def pg_census(scope_type: str) -> dict[str, str]:
    """PG_CENSUS's substrates a scope counts: a user scope leaves out PG_NAMESPACE_ONLY."""
    if scope_type == "namespace":
        return PG_CENSUS
    return {t: step for t, step in PG_CENSUS.items() if t not in PG_NAMESPACE_ONLY}


# The Postgres tables that hold none, with the reason.
PG_NO_MEMORY_CONTENT: dict[str, str] = {
    "loom.memory_refusals": "durable consent fingerprints, no removed plaintext; survives erasure",
    "loom.authority": "the deployment's recorded authority and epoch; no tenant data.",
    "loom.authority_mover_scopes": (
        "each scope's fingerprint at its last pre-copy (counts and hashes, no content); "
        "truncated at the authority switch."
    ),
    "loom.authority_mover_copy": "the id of the pre-copy this Postgres holds; no tenant data.",
    "loom.cell_first": "whether this cell is the deployment's first, and its name; no tenant data.",
    "loom.tenancy_mode": "the cell's tenancy mode (recording or enforced); no tenant data.",
    "loom.cell_probe": "a nonce `loom cell prepare` writes and deletes; no tenant data.",
    "loom.tenancy": (
        "the orgs this cell holds, by name and since when; no memory content, and kept "
        "after an erasure so an org's name never comes free for another cell."
    ),
    "loom.cell_self": (
        "the configuration fingerprints the directory accepted for this cell (hosts, "
        "issuers, org patterns, store ids); no tenant data."
    ),
    "loom.orgs": (
        "the cell's replica of each org's row in the router's org directory (state, display "
        "name, origin, version, the owner claim's hash and times); no memory content; only "
        "the cell's org directory sync worker writes it. Move class: fenced."
    ),
    "loom.org_admins": (
        "auth plane: the account subjects a redeemed owner claim made org admins of an org, "
        "and when each was granted or revoked; no memory content. A revoked row is kept, as "
        "a revoked grant is, and no erasure deletes a row: org.update remove_org_admin "
        "revokes one. Move class: fenced."
    ),
    "loom.org_oidc_connections": (
        "auth plane: an org's own OIDC sign-in connections (issuer, client id, the sealed "
        "client secret, email domains, roles, admin group), which the org's admin writes "
        "with org.sso.set; no memory content; deleted with the org. Move class: fenced."
    ),
    "loom.org_token_issuers": (
        "auth plane: an org's own end-user token issuers (issuer, the URL of its keys, "
        "audiences), which the org's admin writes with org.issuers.set; no memory content; "
        "deleted with the org. Move class: fenced."
    ),
    "loom.org_usage_counts": (
        "each org's counts of live memory heads and live sources, sharded, and when the org "
        "was last recounted; no memory content. An erasure's own deletes lower the counts."
    ),
    "loom.org_deletions": (
        "the org_delete job's record of each org it erases: its step, its place in each "
        "step, the time its stop wait started and the org's final usage sums; no memory "
        "content, kept after the org is deleted. Move class: fenced."
    ),
    "loom.org_sync_state": (
        "the org directory sync worker's place in the router's feed; no tenant data. Move "
        "class: the cell's."
    ),
    "loom.org_registry_state": (
        "when this cell's org registry became required and was backfilled; no tenant data. "
        "Move class: the cell's."
    ),
    "loom.cell_readers": (
        "each process's last read of the cell state and the org change it had applied; "
        "no tenant data; swept a day after the process stops reading."
    ),
    "loom.scope_generations": "a counter per (org, scope); no content.",
    "loom.namespace_write_stamps": (
        "the last ClickHouse write time per (org, namespace) on the Postgres clock; no "
        "content; erasure raises and deletes none."
    ),
    "loom.graph_inflight": (
        "a random token and a start time per graph projection in flight; no content; "
        "deleted at the projection's end, or by the namespace's next begin once stale."
    ),
    "loom.graph_writes": "a graph-write counter and its last time per namespace; no content.",
    "loom.leases": "a lease's name, holder, nonce, fencing token and times; no content.",
    "loom.budget_warning_claims": (
        "the event id and UTC day of each budget warning sent; no content; a claim deletes "
        "its org's rows from before the previous day, and the org's go with it."
    ),
    "loom.org_scan_slots": (
        "an org's search scan slots and the cell's pool: a holder token, the org holding a "
        "pool row and a time per slot; no content. The org's own rows are deleted with it; "
        "a pool row names its last holder until another claim takes it."
    ),
    "loom.suites_backfill": (
        "when the boot's copy of the ClickHouse suite rows ended, or the copy in progress "
        "with the last (org, namespace) it copied; no content."
    ),
    "loom.mode_step_passes": (
        "a one-time step's name and when it passed; while it runs, the last key its copy "
        "committed, which may name a user, cleared when it passes, and no saga runs until "
        "then; no content."
    ),
    "loom.suite_sends": (
        "a random token and a deadline per row; no content, and no build writes it."
    ),
    "loom.memory_usage_counters": (
        "the usage fold's counts and last recall time per (org, namespace, memory_id); no "
        "content; deleted by erasure (`_erase_once`) and, when a racing fold adds one "
        "back, by the sweep of the id's deletion evidence."
    ),
    "loom.memory_deliveries": (
        "which targets a revision still owes, by (org, namespace, seq); deleted with "
        "the revision it references (ON DELETE CASCADE)."
    ),
    "loom.memory_journal_floor": (
        "per namespace, the highest seq of a dropped journal partition; no content; erasure "
        "deletes none."
    ),
    "loom.content_keys": (
        "the key a memory's sealed rows are encrypted under, per (org, namespace, memory_id); "
        "no content; deleted with the last row of its memory (`_erase_page`) and with the org."
    ),
    "loom.pg_migrations": "the migration ledger; no tenant data.",
    "loom.idempotency_fences": (
        "when an erasure last removed an org's replay answers, the census's bound; no content."
    ),
    "loom.erased_memories": (
        "deletion evidence: the namespace and id of each erased memory, when, and when "
        "its publishers are quiet; no content; swept after LOOM_PG_ERASURE_EVIDENCE_HOURS."
    ),
    "loom.erasure_ledger": (
        "the erasures requested of the deployment (the scope each matched, no content), "
        "which a restore runs again; swept after LOOM_ERASURE_LEDGER_DAYS once completed, "
        "an unfinished one after 90 days."
    ),
    "loom.erased_documents": (
        "deletion evidence: the namespace and doc_id of each version of an erased knowledge "
        "document, when, and when its publishers are quiet; no content; swept after "
        "LOOM_PG_ERASURE_EVIDENCE_HOURS."
    ),
    "loom.audit_outbox": (
        "audit rows on their way to loom.audit_log, which outlives an erasure: keys and "
        "ids, never values; deleted once published, or parked with their last_error."
    ),
    "loom.job_users": (
        "the users whose content a job's payload carries, by id; no content; deleted with "
        "its job (ON DELETE CASCADE) or by the erasure that scrubs the user's part "
        "(`pg_cell_jobs.delete`)."
    ),
    "loom.run_claims": (
        "the run ids a `run.begin` claimed and the user and session of each, until its run "
        "row is written; no run text. Deleted by the namespace's or the user's erasure "
        "(`pg_run_claims.delete`) and with the org."
    ),
    "loom.job_memories": (
        "the memories whose content a job's payload carries, by namespace, id and user; no "
        "content; deleted with its job (ON DELETE CASCADE) or by the namespace's or the "
        "user's erasure that scrubs them (`pg_cell_jobs.delete`)."
    ),
    "loom.task_counts": (
        "the count of tasks per (inbox, namespace, status, blocked_on) and shard; no "
        "content. The namespace's erasure deletes its rows (`pg_tasks.delete`), and the org's "
        "go with it, after its tasks."
    ),
}


# The Postgres tables a namespace's memory, knowledge documents, ingestion jobs, datasets,
# source worker metadata or jobs live in, which the in-use check reads. A redaction's row is
# not among them: it would hold the namespace in use for the journal's horizon after its
# last memory went. Nor is the journal: each of its rows has its revision, and a statement
# on it plans and locks every hourly partition.
PG_IN_USE_TABLES = (
    "loom.memory_current",
    "loom.memory_revisions",
    "loom.memory_vector_stage",
    "loom.knowledge_heads",
    "loom.knowledge_deliveries",
    "loom.knowledge_jobs",
    *_PG_WORKER_METADATA,
    "loom.knowledge_datasets",
    *_PG_SUITES,
    "loom.jobs",
    "loom.tasks",
)


async def pg_holds_namespace(org: str, namespace: str) -> bool:
    """Whether the Postgres authority holds a memory head, revision or staged vectors, a
    knowledge document head or delivery, an ingestion job, a dataset catalog row, a
    source worker enrollment challenge, approval, account or reader row, or a job of (org,
    namespace): one committed but not yet delivered to ClickHouse is in no census table
    there."""
    if not pg.enabled() or pg.unstorable(org) or pg.unstorable(namespace):
        return False
    branches = [f"SELECT 1 FROM {t} WHERE org = $1 AND namespace = $2" for t in PG_IN_USE_TABLES]
    row = await pg.fetchrow(" UNION ALL ".join(branches) + " LIMIT 1", org, namespace)
    return row is not None


async def pg_residue(
    org: str, scope_type: str, scope_value: str | Sequence[str], *, spellings: Sequence[str] = ()
) -> dict[str, int]:
    """Rows still in scope per Postgres substrate; no substrate without the Postgres
    authority. A user's document heads and owed rows include those of any writer that
    name the user (`spellings`, lower-cased) as their publisher, protector or
    hidden-passage reviewer (`PERSON_COLUMNS`), and its reminder tasks are those whose
    brief names one of them (the user id alone when there are none), as
    `pg_tasks.delete` matches them."""
    if not pg.enabled():
        return {}
    arg: Any
    if scope_type == "namespace":
        names = [scope_value] if isinstance(scope_value, str) else scope_value
        arg = [n for n in names if not pg.unstorable(n)]
        pred = "namespace = ANY($2::text[])"
        held = bool(arg)
    else:
        pred, arg = "user_id = $2", scope_value
        held = not pg.unstorable(scope_value)
    if pg.unstorable(org) or not held:
        return dict.fromkeys(pg_census(scope_type), 0)  # no row holds what Postgres cannot store
    out: dict[str, int] = {}
    # Its own connection, with no statement timeout: the evidence of a large erasure
    # takes as long to count back as the erasure took to write.
    # A memory the erasure removed under another identity (a user's consolidated
    # dependents) cannot come back while its evidence is kept: a commit of the id into its
    # namespace is refused (`pg_memory.MemoryErased`), so the scope's own rows are the
    # residue.
    census = pg_census(scope_type)
    names = [s for s in spellings if not pg.unstorable(s)]
    async with pg.dedicated(session_class="long") as conn:
        # The journal's and the redactions' rows count though neither holds a namespace in
        # use. A job and a task have no user column: they are counted below.
        for table in (*PG_IN_USE_TABLES, "loom.memory_journal", "loom.memory_redactions"):
            if "pg:" + table not in census or table in ("loom.jobs", "loom.tasks"):
                continue
            if scope_type != "namespace" and table in _PG_DOCUMENT_TABLES:
                in_scope = await conn.fetchval(
                    f"SELECT count(*) FROM {table} WHERE org = $1"
                    f" AND ({pred} OR {_pg_document_person('$3')})",
                    org,
                    arg,
                    names,
                )
            else:
                in_scope = await conn.fetchval(
                    f"SELECT count(*) FROM {table} WHERE org = $1 AND {pred}", org, arg
                )
            out["pg:" + table] = int(in_scope or 0)
        jobs_residue = jobs.NAMESPACE_RESIDUE if scope_type == "namespace" else jobs.USER_RESIDUE
        out["pg:loom.jobs"] = int(await conn.fetchval(jobs_residue, org, arg) or 0)
        if scope_type == "namespace":
            tasks = await conn.fetchval(
                "SELECT count(*) FROM loom.tasks WHERE org = $1 AND namespace = ANY($2::text[])",
                org,
                arg,
            )
            out["pg:loom.task_outbox"] = int(
                await conn.fetchval(
                    "SELECT count(*) FROM loom.task_outbox "
                    "WHERE org = $1 AND namespace = ANY($2::text[])",
                    org,
                    arg,
                )
                or 0
            )
        else:
            tasks = len(await _reminders_naming(conn, org, names or [str(scope_value).lower()]))
        out["pg:loom.tasks"] = int(tasks or 0)
        out["pg:loom.idempotency"] = int(
            await conn.fetchval(
                # Answers claimed before the step last ran (a takeover restarts
                # `created_at`); every answer when it never ran.
                "SELECT count(*) FROM loom.idempotency WHERE org = $1 AND state <> 'running' "
                "AND created_at <= COALESCE("
                "(SELECT fenced_at FROM loom.idempotency_fences WHERE org = $1), 'infinity')",
                org,
            )
            or 0
        )
    return out
