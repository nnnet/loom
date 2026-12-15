"""Statements over loom.memory_user_corrections: the user turns session captures examined
and the user corrections found in them (`server.memory.app.user_corrections`). Every row
is inserted through `refusals.insert_content_rows`, so no row lands after an erasure of its
scope: under Postgres the send commits a content delivery row that the erasure waits for,
under ClickHouse alone it holds the refusal fence that the erasure drains."""

from __future__ import annotations

from collections.abc import Sequence
from datetime import datetime
from typing import Any, Literal

from server.core.repo_base import _CHClient, _default_client
from server.memory.domain.user_corrections import REEXAMINED_BY
from server.memory.store import refusals

TABLE = "loom.memory_user_corrections"

# Every column, with the value a row that does not set it holds.
COLS: dict[str, Any] = {
    "org": "",
    "namespace": "",
    "agent": "-",
    "user_id": "-",
    "session_id": "-",
    "run_id": "",
    "kind": "turn",
    "author": "",
    "group_key": "",
    "event_id": "",
    "observed_at": None,
    "subject": "",
    "claim": "",
    "instruction": "",
    "excerpt": "",
    "msg_id": "",
    "evidence_id": "",
    "memory_key": "",
    "memory_sha256": "",
    "served": 0,
    "stated_key": "",
    "repo_tag": "",
    "actor": "",
    "source_class": "derived",
    "dismissed": 0,
    "dismissed_by": "",
    "version": 0,
}


def event_row(**fields: Any) -> dict[str, Any]:
    """A full row: every column, `fields` over the defaults."""
    if unknown := fields.keys() - COLS.keys():
        raise TypeError(f"no such user-correction column: {', '.join(sorted(unknown))}")
    return COLS | fields


async def insert(rows: list[dict[str, Any]], *, ch: _CHClient | None = None) -> None:
    """The table's one write path."""
    if rows:
        await refusals.insert_content_rows(ch or _default_client(), TABLE, rows)


async def corrections(
    org: str,
    namespace: str,
    *,
    author: str | None,
    since: datetime,
    include_dismissed: bool,
    limit: int,
    ch: _CHClient | None = None,
) -> list[dict[str, Any]]:
    """The namespace's corrections observed since `since`, newest first, at most `limit`:
    `author`'s, or every author's for None. A row a later examination of its turn did not
    report (`REEXAMINED_BY`) is no correction, dismissed or not."""
    by_author = "AND author = {author:String}" if author is not None else ""
    return await (ch or _default_client()).query_all(
        f"""
        SELECT event_id, observed_at, session_id, author, subject, claim, instruction,
               excerpt, memory_key, served, stated_key, msg_id, dismissed, group_key
        FROM {TABLE} FINAL
        WHERE org = {{org:String}} AND namespace = {{ns:String}} AND kind = 'correction'
          {by_author}
          AND observed_at >= {{since:DateTime64(3)}}
          AND (dismissed = 0 OR {{with_dismissed:UInt8}} = 1)
          AND dismissed_by != {{reexamined:String}}
        ORDER BY observed_at DESC
        LIMIT {{n:UInt32}}
        """,
        params={
            "org": org,
            "ns": namespace,
            "author": author or "",
            "since": since,
            "with_dismissed": int(include_dismissed),
            "reexamined": REEXAMINED_BY,
            "n": limit,
        },
    )


async def weekly_counts(
    org: str, namespace: str, since: datetime, *, ch: _CHClient | None = None
) -> list[dict[str, Any]]:
    """Per ISO week since `since` (a Monday, 00:00 UTC), oldest first: the user turns
    examined, the sessions they came from and the corrections not dismissed. A week with
    no turn has no row."""
    return await (ch or _default_client()).query_all(
        f"""
        SELECT toMonday(toDate(observed_at, 'UTC')) AS week,
               countIf(kind = 'turn') AS turns,
               uniqExactIf(session_id, kind = 'turn') AS sessions,
               countIf(kind = 'correction' AND dismissed = 0) AS corrections
        FROM {TABLE} FINAL
        WHERE org = {{org:String}} AND namespace = {{ns:String}} AND kind IN ('turn', 'correction')
          AND observed_at >= {{since:DateTime64(3)}}
        GROUP BY week
        ORDER BY week
        LIMIT 12
        """,
        params={"org": org, "ns": namespace, "since": since},
    )


# The groups `open_offers` keeps, by the columns its SELECT names.
_OPEN_OFFERS_HAVING = "n >= 2 AND accepted = 0 AND last_correction > last_decline"


async def open_offers(
    org: str, namespace: str, author: str, *, ch: _CHClient | None = None
) -> list[dict[str, Any]]:
    """`author`'s open offers, newest correction first, at most 20: the groups corrected
    in two or more sessions (dismissed corrections left out), never accepted, and
    corrected again since their last decline. Each with its count of sessions, the
    subject, text, stated key and repository of its newest correction, and the version
    of its newest decline an undecline rewrote (`reopened`, 0 for none). The stated key
    is the newest correction's, '' included: the group of memory K also holds the
    corrections that say K is wrong."""
    live = "kind = 'correction' AND dismissed = 0"
    return await (ch or _default_client()).query_all(
        f"""
        SELECT group_key,
               uniqExactIf(session_id, {live}) AS n,
               maxIf(observed_at, {live}) AS last_correction,
               maxIf(observed_at, kind = 'decline' AND dismissed = 0) AS last_decline,
               maxIf(version, kind = 'decline' AND dismissed = 1) AS reopened,
               countIf(kind = 'accept') AS accepted,
               argMaxIf(subject, observed_at, {live}) AS subject,
               argMaxIf(claim, observed_at, {live}) AS claim,
               argMaxIf(instruction, observed_at, {live}) AS instruction,
               argMaxIf(stated_key, observed_at, {live}) AS stated_key,
               argMaxIf(repo_tag, observed_at, {live}) AS repo_tag
        FROM {TABLE} FINAL
        WHERE org = {{org:String}} AND namespace = {{ns:String}}
          AND kind IN ('correction', 'decline', 'accept') AND author = {{author:String}}
        GROUP BY group_key
        HAVING {_OPEN_OFFERS_HAVING}
        ORDER BY last_correction DESC
        LIMIT 20
        """,
        params={"org": org, "ns": namespace, "author": author},
    )


async def offer_sessions(
    org: str,
    namespace: str,
    author: str,
    groups: list[str],
    *,
    ch: _CHClient | None = None,
) -> list[dict[str, Any]]:
    """The sessions `author` corrected each of `groups` in, newest first, at most 5 a
    group: the session, its run and when its first correction of the group was said."""
    if not groups:
        return []
    return await (ch or _default_client()).query_all(
        f"""
        SELECT group_key, session_id, any(run_id) AS run_id, min(observed_at) AS at
        FROM {TABLE} FINAL
        WHERE org = {{org:String}} AND namespace = {{ns:String}} AND kind = 'correction'
          AND author = {{author:String}} AND group_key IN {{groups:Array(String)}}
          AND dismissed = 0
        GROUP BY group_key, session_id
        ORDER BY at DESC
        LIMIT 5 BY group_key
        """,
        params={"org": org, "ns": namespace, "author": author, "groups": groups},
    )


async def contradicted(
    org: str, namespace: str, *, ch: _CHClient | None = None
) -> list[dict[str, Any]]:
    """The served memories the namespace's corrections contradict and nobody dismissed,
    by key, stored hash and author: the newest and the first correction of each, newest
    first, at most 2,000."""
    return await (ch or _default_client()).query_all(
        f"""
        SELECT memory_key, memory_sha256, author,
               max(observed_at) AS last_at, min(observed_at) AS first_at
        FROM {TABLE} FINAL
        WHERE org = {{org:String}} AND namespace = {{ns:String}} AND kind = 'correction'
          AND served = 1 AND dismissed = 0 AND memory_key != ''
        GROUP BY memory_key, memory_sha256, author
        ORDER BY last_at DESC
        LIMIT 2000
        """,
        params={"org": org, "ns": namespace},
    )


# The rows a dismiss, an undecline or a re-examined window rewrites, by what names them.
_REWRITE_TAILS = {
    "event": "kind = 'correction' AND event_id IN {ids:Array(String)}",
    "key": "kind = 'correction' AND memory_key = {key:String} AND served = 1",
    "decline": "kind = 'decline' AND (subject = {subject:String} OR group_key = {group:String})",
}


async def rows_to_rewrite(
    org: str,
    namespace: str,
    by: Literal["event", "key", "decline"],
    *,
    author: str | None,
    events: Sequence[str] = (),
    key: str = "",
    subject: str = "",
    group: str = "",
    ch: _CHClient | None = None,
) -> list[dict[str, Any]]:
    """Whole rows not yet dismissed, at most 200: the corrections `events`, the served
    corrections of the memory `key`, or the declines of `subject` or `group`; only
    `author`'s unless None. The columns of `COLS` only, so a column a later migration
    adds never reaches `event_row`."""
    by_author = " AND author = {author:String}" if author is not None else ""
    return await (ch or _default_client()).query_all(
        f"""
        SELECT {", ".join(COLS)} FROM {TABLE} FINAL
        WHERE org = {{org:String}} AND namespace = {{ns:String}}
          AND {_REWRITE_TAILS[by]} AND dismissed = 0{by_author}
        LIMIT 200
        """,
        params={
            "org": org,
            "ns": namespace,
            "author": author or "",
            "ids": list(events),
            "key": key,
            "subject": subject,
            "group": group,
        },
    )


async def accepted_key(
    org: str, namespace: str, author: str, group: str, *, ch: _CHClient | None = None
) -> str | None:
    """The memory key `author`'s accept of `group` wrote or pinned; None when they never
    accepted it."""
    row = await (ch or _default_client()).query_one(
        f"""
        SELECT memory_key FROM {TABLE} FINAL
        WHERE org = {{org:String}} AND namespace = {{ns:String}} AND kind = 'accept'
          AND author = {{author:String}} AND group_key = {{group:String}}
        LIMIT 1
        """,
        params={"org": org, "ns": namespace, "author": author, "group": group},
    )
    return None if row is None else str(row["memory_key"])
