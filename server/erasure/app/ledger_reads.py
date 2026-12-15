"""What other planes read of the erasure registry and ledger: the tables a namespace's
rows live in, which the in-use check of a new name reads; the erasures still open in an
org, which the knowledge plane's move of originals to the bucket is fenced by; those
that may reach one namespace's rows, which a document restore checks; the namespace
erasures that will still run, which a document source's add waits for; the
unfinished namespace erasures that source worker setup writes (an approval, an account
enrollment) are fenced by; and the session sagas that will still run, which a session
delete reuses and caps by.

Under the Postgres authority the fences (`unfinished_since`, `unfinished_reaching`,
`open_namespace_erasures`) read Postgres's ledger, which records every saga before its
first step and its end after the last; under the ClickHouse authority they read
`loom.erasure_requests` with sequential consistency."""

from __future__ import annotations

from typing import Any

from server.core import pg
from server.erasure.domain.scopes import may_cover
from server.erasure.store import census, ledger, pg_ledger, steps_pg

LEDGER_CLOCK_MARGIN_S = 60  # not a setting: a bound on clock skew, answered conservatively
_OPEN_SCOPE_ROWS = 100  # not a setting: bounds one read; a full page counts as erasing


def namespace_tables() -> list[str]:
    """The census tables a namespace lookup reads (`census.namespace_tables`)."""
    return census.namespace_tables()


async def pg_holds_namespace(org: str, namespace: str) -> bool:
    """Whether Postgres holds a memory of (org, namespace) (`steps_pg.pg_holds_namespace`)."""
    return await steps_pg.pg_holds_namespace(org, namespace)


async def unfinished_since(
    org: str, since_s: int, margin_s: int, *, limit: int | None = None
) -> list[dict[str, Any]]:
    """The org's erasures that had not finished by `since_s` (`ledger.unfinished_since`,
    `pg_ledger.unfinished_since`)."""
    if pg.enabled():
        return await pg_ledger.unfinished_since(org, since_s, margin_s, limit=limit)
    return await ledger.unfinished_since(org, since_s, margin_s, limit=limit)


async def open_namespace_erasures(org: str, *, ch: Any = None) -> list[dict[str, Any]]:
    """The org's namespace erasures that will still run (`ledger.open_namespace_erasures`,
    `pg_ledger.open_namespace_erasures`): a source add waits for them."""
    if pg.enabled():
        return await pg_ledger.open_namespace_erasures(org)
    return await ledger.open_namespace_erasures(org, ch=ch)


async def open_session_sagas(
    org: str, namespace: str, session_id: str, *, requester: str
) -> list[dict[str, Any]]:
    """The session sagas that will still run of this session or of `requester`
    (`ledger.open_session_sagas`)."""
    return await ledger.open_session_sagas(org, namespace, session_id, requester=requester)


async def namespace_erasure_open_on(conn: Any, org: str, namespace: str) -> bool:
    """Whether Postgres's ledger, read on the caller's transaction, holds an unfinished
    erasure that may delete the namespace's rows; an unreadable list may, and so may a
    full page. User and session erasures are left out: they delete no collection-owned
    row."""
    rows = await pg_ledger.open_namespace_scopes_on(conn, org, namespace, _OPEN_SCOPE_ROWS)
    return len(rows) >= _OPEN_SCOPE_ROWS or any(
        may_cover(str(r["scope_type"]), str(r["scope_value"]), namespace) for r in rows
    )


async def evidence_erased_on(conn: Any, org: str, namespace: str, since_s: int) -> bool:
    """Whether Postgres's ledger, read on the caller's transaction, holds an erasure of the
    org unfinished at `since_s` (seconds, less the clock margin) that may reach the
    namespace's rows: a private candidate proposed then may rest on what it deleted. A
    full page counts as one. Every user scope counts: no candidate records the users its
    evidence rests on."""
    rows = await pg_ledger.unfinished_reaching_on(
        conn, org, namespace, None, since_s, LEDGER_CLOCK_MARGIN_S, _OPEN_SCOPE_ROWS
    )
    return len(rows) >= _OPEN_SCOPE_ROWS or any(
        may_cover(str(r["scope_type"]), str(r["scope_value"]), namespace) for r in rows
    )


async def evidence_erased(org: str, namespace: str, since_s: int) -> bool:
    """`evidence_erased_on`, on a pooled connection of its own."""
    async with pg.connection() as conn:
        return await evidence_erased_on(conn, org, namespace, since_s)


async def unfinished_reaching(
    org: str,
    namespace: str,
    user_id: str | None,
    since_s: int,
    margin_s: int,
    *,
    skip_abandoned: bool = False,
) -> list[dict[str, Any]]:
    """The org's unfinished erasures that may reach `namespace` (`ledger.unfinished_reaching`,
    `pg_ledger.unfinished_reaching`)."""
    if pg.enabled():
        return await pg_ledger.unfinished_reaching(
            org, namespace, user_id, since_s, margin_s, skip_abandoned=skip_abandoned
        )
    return await ledger.unfinished_reaching(
        org, namespace, user_id, since_s, margin_s, skip_abandoned=skip_abandoned
    )
