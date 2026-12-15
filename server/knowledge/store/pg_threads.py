"""The head of each conversation thread's metadata under the Postgres authority:
`loom.conversation_threads` in Postgres, one row per (org, namespace, thread_id), changed
in place (schemas/pg_migrations/051_conversation_threads.sql). A write reads nothing
first and sets only its own fields, so two writes of different fields keep both, and a
write after the thread's erasure finds no row and changes nothing. `updated_at` is whole
seconds and rises with every write of a head, so ClickHouse's ReplacingMergeTree(updated_at)
orders the versions a head publishes as Postgres committed them.

`projected` says whether ClickHouse's `loom.conversation_threads`, the head's projection,
may hold a row of it with more than its key, agent, user and times. A write sets it once
the head shows the titler's work (`shows_titler_work`), and nothing clears it, so every
head that shows that work is projected. A commit that leaves its head projected enqueues
the head's publication in its own transaction (`publish`), and the delete of an expired
projected head enqueues the removal of its row (`expire`). Each job names the thread's
namespace and the head's user, so the namespace's and the user's erasure fence it.

Postgres cannot store a NUL character or a lone surrogate. A write refuses such text in
any column it stores with a ValidationError naming the column, never the value; an update
or a read by such a key finds no head and sends no statement.
"""

from __future__ import annotations

import json
from collections.abc import Collection, Sequence
from datetime import datetime, timedelta
from typing import Any, NamedTuple

from server.core import jobs, pg
from server.core.errors import ValidationError
from server.knowledge.domain.conversations import (
    THREAD_PUBLISH_KIND,
    shows_titler_work,
    without_title_refused,
)

# Now on the Postgres clock, in whole seconds as the projection's DateTime keeps them:
# computed from the epoch, so the session's time zone does not enter it.
_NOW_S = "to_timestamp(floor(extract(epoch FROM now())))"
# A changed head's `updated_at`: now, or a second past its last write, so two writes of
# one head within a second never tie.
_NEXT_S = f"GREATEST({_NOW_S}, t.updated_at + interval '1 second')"
_COLUMNS = (
    "t.org, t.namespace, t.thread_id, t.agent, t.title, t.metadata, t.run_id, t.user_id, "
    "t.created_at, t.updated_at, t.projected"
)

# conversation.create replaces every field of a stored head, as a new version replaces a
# row on ClickHouse; `projected` stays once set ($9: the new fields show the titler's work).
_CREATE = f"""
INSERT INTO loom.conversation_threads AS t (org, namespace, thread_id, agent, title,
    metadata, run_id, user_id, created_at, updated_at, projected)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, {_NOW_S}, {_NOW_S}, $9)
ON CONFLICT (org, namespace, thread_id) DO UPDATE SET agent = EXCLUDED.agent,
    title = EXCLUDED.title, metadata = EXCLUDED.metadata, run_id = EXCLUDED.run_id,
    user_id = EXCLUDED.user_id, created_at = EXCLUDED.created_at, updated_at = {_NEXT_S},
    projected = t.projected OR EXCLUDED.projected
RETURNING {_COLUMNS}
"""
# conversation.update of the agent's thread: a field sent as NULL keeps its value.
_UPDATE = f"""
UPDATE loom.conversation_threads t SET title = coalesce($5, t.title),
    metadata = coalesce($6, t.metadata), run_id = coalesce($7, t.run_id),
    updated_at = {_NEXT_S}, projected = t.projected OR $8
WHERE t.org = $1 AND t.namespace = $2 AND t.thread_id = $3 AND t.agent = $4
RETURNING {_COLUMNS}
"""
# The titler's write of a head it read: only while the head is as read ($4, its
# `updated_at`, which every write raises).
_SET_TITLE = f"""
UPDATE loom.conversation_threads t SET title = $5, metadata = $6, updated_at = {_NEXT_S},
    projected = true
WHERE t.org = $1 AND t.namespace = $2 AND t.thread_id = $3 AND t.updated_at = $4
RETURNING {_COLUMNS}
"""
# The titler's head of a thread that had none.
_ADD_TITLED = f"""
INSERT INTO loom.conversation_threads AS t (org, namespace, thread_id, agent, title,
    metadata, run_id, user_id, created_at, updated_at, projected)
VALUES ($1, $2, $3, $4, $5, $6, '-', $7, $8, {_NOW_S}, true)
ON CONFLICT (org, namespace, thread_id) DO NOTHING
RETURNING {_COLUMNS}
"""


class Head(NamedTuple):
    """A thread's head as stored; times are aware UTC, in whole seconds."""

    org: str
    namespace: str
    thread_id: str
    agent: str
    title: str
    metadata: str
    run_id: str
    user_id: str
    created_at: datetime
    updated_at: datetime
    projected: bool


def _head(row: Any) -> Head:
    return Head(**{field: row[field] for field in Head._fields})


def refuse_unstorable(**columns: object) -> None:
    """ValidationError (422) naming the first of `columns` that holds text Postgres cannot
    store."""
    for name, value in columns.items():
        if pg.unstorable(value):
            raise ValidationError(
                f"{name} holds a NUL character or a lone surrogate, which Postgres cannot store",
                field=name,
            )


def _users(user_id: str) -> dict[str, dict[str, Any]]:
    """A job's `users`, which a user's erasure finds it by: none for '-'."""
    return {} if user_id == "-" else {user_id: {}}


async def publish(conn: Any, head: Head) -> None:
    """Enqueue the head's publication in `conn`'s transaction: a job of
    `THREAD_PUBLISH_KIND` naming the thread's namespace and the head's user, folded into
    the job of the same head and user no run has started."""
    await jobs.enqueue(
        head.org,
        THREAD_PUBLISH_KIND,
        {"thread_id": head.thread_id, "users": _users(head.user_id)},
        namespace=head.namespace,
        dedup_key=json.dumps([head.namespace, head.thread_id, head.user_id]),
        conn=conn,
    )


async def create(
    org: str,
    namespace: str,
    thread_id: str,
    *,
    agent: str,
    title: str,
    metadata: str,
    run_id: str,
    user_id: str,
) -> Head:
    """conversation.create: the thread's head, every field of a stored one replaced, in one
    transaction with its publication when the head is projected."""
    refuse_unstorable(
        org=org,
        namespace=namespace,
        thread_id=thread_id,
        agent=agent,
        title=title,
        metadata=metadata,
        run_id=run_id,
        user_id=user_id,
    )
    shown = shows_titler_work(title, metadata)
    async with pg.transaction() as conn:
        head = _head(
            await conn.fetchrow(
                _CREATE, org, namespace, thread_id, agent, title, metadata, run_id, user_id, shown
            )
        )
        if head.projected:
            await publish(conn, head)
    return head


async def update(
    org: str,
    namespace: str,
    thread_id: str,
    agent: str,
    *,
    title: str | None = None,
    metadata: str | None = None,
    run_id: str | None = None,
) -> Head | None:
    """conversation.update of the agent's thread: the fields sent (not None), the others
    kept, in one transaction with its publication when the head is projected. None when
    the agent's thread has no head. A field left out keeps what the head shows, and a
    head showing the titler's work is projected already, so the fields sent decide."""
    if pg.unstorable((org, namespace, thread_id, agent)):
        return None  # no head holds what Postgres cannot store
    sent = {"title": title, "metadata": metadata, "run_id": run_id}
    refuse_unstorable(**{name: value for name, value in sent.items() if value is not None})
    shown = shows_titler_work(title or "", metadata)
    async with pg.transaction() as conn:
        row = await conn.fetchrow(
            _UPDATE, org, namespace, thread_id, agent, title, metadata, run_id, shown
        )
        if row is None:
            return None
        head = _head(row)
        if head.projected:
            await publish(conn, head)
    return head


async def set_title(
    conn: Any,
    org: str,
    namespace: str,
    thread_id: str,
    *,
    seen: datetime,
    title: str,
    metadata: str,
) -> Head | None:
    """The titler's write of a head it read when its `updated_at` was `seen`: the title, and
    the metadata it read with the refusal mark set or kept, in `conn`'s transaction. None
    when the head changed or went since: the next pass considers it again. The caller
    enqueues the head's publication (`publish`) once the write is kept."""
    refuse_unstorable(
        org=org, namespace=namespace, thread_id=thread_id, title=title, metadata=metadata
    )
    row = await conn.fetchrow(_SET_TITLE, org, namespace, thread_id, seen, title, metadata)
    return None if row is None else _head(row)


async def add_titled(
    conn: Any,
    org: str,
    namespace: str,
    thread_id: str,
    *,
    agent: str,
    user_id: str,
    created_at: datetime,
    title: str,
    metadata: str,
) -> Head | None:
    """The titler's head of a thread that had none, in `conn`'s transaction; None when a
    head was written since the titler read none, which the next pass considers. The
    caller enqueues the head's publication (`publish`) once the write is kept."""
    refuse_unstorable(
        org=org,
        namespace=namespace,
        thread_id=thread_id,
        agent=agent,
        user_id=user_id,
        title=title,
        metadata=metadata,
    )
    row = await conn.fetchrow(
        _ADD_TITLED, org, namespace, thread_id, agent, title, metadata, user_id, created_at
    )
    return None if row is None else _head(row)


async def untitle(org: str, namespace: str, thread_ids: Collection[str]) -> list[Head]:
    """Blank the title, and drop the titler's refusal mark, of each of `thread_ids` whose
    head shows the titler's work: ClickHouse found none of these threads holding a live
    turn, so the titler wrote them from turns just removed. One transaction, which locks
    the heads in key order and enqueues each blanked head's publication. A head stays, so
    the titler titles the thread again once turns reach it. Returns the heads blanked."""
    ids = sorted({t for t in thread_ids if not pg.unstorable(t)})
    if not ids or pg.unstorable((org, namespace)):
        return []
    async with pg.transaction() as conn:
        rows = await conn.fetch(
            "SELECT thread_id, title, metadata FROM loom.conversation_threads "
            "WHERE org = $1 AND namespace = $2 AND thread_id = ANY($3::text[]) "
            "ORDER BY thread_id FOR UPDATE",
            org,
            namespace,
            ids,
        )
        shown = [r for r in rows if shows_titler_work(r["title"], r["metadata"])]
        if not shown:
            return []
        blanked = await conn.fetch(
            f"UPDATE loom.conversation_threads t SET title = '', metadata = u.metadata, "
            f"updated_at = {_NEXT_S} "
            "FROM unnest($3::text[], $4::text[]) AS u(thread_id, metadata) "
            "WHERE t.org = $1 AND t.namespace = $2 AND t.thread_id = u.thread_id "
            f"RETURNING {_COLUMNS}",
            org,
            namespace,
            [r["thread_id"] for r in shown],
            [without_title_refused(r["metadata"]) for r in shown],
        )
        untitled = sorted(map(_head, blanked), key=lambda h: h.thread_id)
        for blank in untitled:
            await publish(conn, blank)
    return untitled


async def expire(org: str, namespace: str, seen: Sequence[tuple[str, datetime]]) -> list[Head]:
    """Delete the heads of `seen`, each a thread of the namespace and the `updated_at` the
    retention walk read, that have not changed since; a head written after the read is
    kept. One transaction, which locks the heads in key order and enqueues, for each
    deleted head that was projected, the removal of its projection row: a job with no
    dedup key, so it never folds into a publication of the key, carrying under `gone`
    the head's agent and `created_at` and a version time a second past its last. Returns
    the heads deleted."""
    kept = [(t, at) for t, at in seen if not pg.unstorable(t)]
    if not kept or pg.unstorable((org, namespace)):
        return []
    async with pg.transaction() as conn:
        locked = await conn.fetch(
            "SELECT t.thread_id FROM loom.conversation_threads t "
            "JOIN unnest($3::text[], $4::timestamptz[]) AS s(thread_id, seen) "
            "ON t.thread_id = s.thread_id "
            "WHERE t.org = $1 AND t.namespace = $2 AND t.updated_at = s.seen "
            "ORDER BY t.thread_id FOR UPDATE OF t",
            org,
            namespace,
            [t for t, _ in kept],
            [at for _, at in kept],
        )
        if not locked:
            return []
        gone = await conn.fetch(
            "DELETE FROM loom.conversation_threads t WHERE t.org = $1 AND t.namespace = $2 "
            f"AND t.thread_id = ANY($3::text[]) RETURNING {_COLUMNS}",
            org,
            namespace,
            [r["thread_id"] for r in locked],
        )
        deleted = sorted(map(_head, gone), key=lambda h: h.thread_id)
        for head in deleted:
            if head.projected:
                await jobs.enqueue(
                    org,
                    THREAD_PUBLISH_KIND,
                    {
                        "thread_id": head.thread_id,
                        "users": _users(head.user_id),
                        "gone": {
                            "agent": head.agent,
                            "created_at": head.created_at.isoformat(),
                            "at": (head.updated_at + timedelta(seconds=1)).isoformat(),
                        },
                    },
                    namespace=namespace,
                    conn=conn,
                )
    return deleted


# --- reads ------------------------------------------------------------------------------


async def fetch_head(
    org: str, namespace: str, thread_id: str, *, agent: str | None = None
) -> Head | None:
    """The thread's head, or with `agent` the head only when that agent owns it."""
    if pg.unstorable((org, namespace, thread_id, agent)):
        return None
    row = await pg.fetchrow(
        f"SELECT {_COLUMNS} FROM loom.conversation_threads t "
        "WHERE t.org = $1 AND t.namespace = $2 AND t.thread_id = $3 "
        "AND ($4::text IS NULL OR t.agent = $4)",
        org,
        namespace,
        thread_id,
        agent,
    )
    return None if row is None else _head(row)


async def fetch_heads(
    keys: Sequence[tuple[str, str, str]],
) -> dict[tuple[str, str, str], Head]:
    """The heads of `keys`, each (org, namespace, thread_id), in one statement."""
    stored = sorted({k for k in keys if not pg.unstorable(k)})
    if not stored:
        return {}
    rows = await pg.fetch(
        f"SELECT {_COLUMNS} FROM loom.conversation_threads t "
        "JOIN unnest($1::text[], $2::text[], $3::text[]) AS k(org, namespace, thread_id) "
        "ON t.org = k.org AND t.namespace = k.namespace AND t.thread_id = k.thread_id",
        [k[0] for k in stored],
        [k[1] for k in stored],
        [k[2] for k in stored],
    )
    return {(h.org, h.namespace, h.thread_id): h for h in map(_head, rows)}


async def titles(org: str, pairs: Collection[tuple[str, str]]) -> dict[tuple[str, str], str]:
    """(namespace, thread_id) -> the title of each of `pairs` that has a head."""
    stored = sorted({p for p in pairs if not pg.unstorable(p)})
    if not stored or pg.unstorable(org):
        return {}
    rows = await pg.fetch(
        "SELECT t.namespace, t.thread_id, t.title FROM loom.conversation_threads t "
        "JOIN unnest($2::text[], $3::text[]) AS p(namespace, thread_id) "
        "ON t.namespace = p.namespace AND t.thread_id = p.thread_id WHERE t.org = $1",
        org,
        [p[0] for p in stored],
        [p[1] for p in stored],
    )
    return {(r["namespace"], r["thread_id"]): r["title"] for r in rows}


async def aged(
    org: str,
    namespace: str,
    *,
    changed_before: datetime,
    after: tuple[datetime, str] | None,
    limit: int,
) -> list[Head]:
    """Up to `limit` of the namespace's heads unchanged since `changed_before`, in
    (created_at, thread_id) order past `after`: a page of the retention walk."""
    if pg.unstorable((org, namespace)):
        return []
    args: list[Any] = [org, namespace, changed_before, limit]
    past = ""
    if after is not None:
        past = "AND (t.created_at, t.thread_id) > ($5, $6) "
        args += list(after)
    rows = await pg.fetch(
        f"SELECT {_COLUMNS} FROM loom.conversation_threads t "
        f"WHERE t.org = $1 AND t.namespace = $2 AND t.updated_at < $3 {past}"
        "ORDER BY t.created_at, t.thread_id LIMIT $4",
        *args,
    )
    return [_head(r) for r in rows]
