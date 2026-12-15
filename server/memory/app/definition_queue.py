"""Serialize private candidate versions with namespace erasure.

Under ClickHouse-only a private candidate's write holds the org's writer fence from its
erasure ledger check through its insert, and the erasure takes the same fence. Under the
Postgres authority the write, the ledger check and the erasure's deletes each commit in
one Postgres transaction, ordered by the org's definition lock (`pg_learnings.locked`),
and no fence is taken. A private review's publication commits outside that transaction,
so it keeps a writer fence, the namespace's (`writing`), which the erasure waits out."""

from __future__ import annotations

from collections.abc import AsyncIterator, Awaitable, Callable
from contextlib import asynccontextmanager
from typing import Any

from server.core import lease_writes, pg
from server.core.datetimes import as_aware_utc
from server.core.errors import ValidationError
from server.erasure.app import ledger_reads
from server.erasure.domain.scopes import may_cover
from server.memory.domain.definitions import PRIVATE_CANDIDATE_KINDS, writer_fence
from server.memory.store import learnings, pg_learnings


class EvidenceErased(ValidationError):
    """An erasure that reaches the namespace may have deleted what the candidate rests on."""


def _proposed_s(row: dict[str, Any]) -> int:
    """The candidate's original proposal time, in epoch seconds: the erasure check reads
    from it."""
    proposed_at = as_aware_utc(row.get("proposed_at"))
    if proposed_at is None:
        raise ValidationError("a private candidate must retain its original proposal time")
    return int(proposed_at.timestamp())


async def persist(row: dict[str, Any], *, wait_s: float = 0.0) -> None:
    """Insert a queue row; a private candidate's under the writer fence, waited for up
    to `wait_s` (`lease_writes.FenceUnavailableError` past it), or under the Postgres
    authority in one transaction with its ledger check (`_checked`). Mode-safe, as the
    store's functions are: the drafts' writers call it under ClickHouse-only, and
    `insert_first` or `rewrite_null_draft` under the Postgres authority."""
    if row.get("source_kind") not in PRIVATE_CANDIDATE_KINDS:
        await learnings.insert_row(row)
        return
    if pg.enabled():
        await _checked(row, pg_learnings.upsert)
        return
    async with writing(row, wait_s=wait_s) as uncertain:
        uncertain(True)
        await learnings.insert_row(row)
        uncertain(False)


async def insert_first(row: dict[str, Any]) -> bool:
    """Under the Postgres authority, the private candidate `row` where its id has no row,
    in one transaction with its ledger check: False, writing nothing, when one is there."""
    return await _checked(row, pg_learnings.insert_first)


async def rewrite_null_draft(row: dict[str, Any], read_version: int) -> bool:
    """Under the Postgres authority, a definition draft's text over its `'null'`
    placeholder read at `read_version`, in one transaction with its ledger check: False,
    writing nothing, once the draft was decided or changed."""
    return await _checked(
        row, lambda conn, r: pg_learnings.rewrite_null_draft(conn, r, read_version)
    )


async def _checked[T](
    row: dict[str, Any], write: Callable[[Any, dict[str, Any]], Awaitable[T]]
) -> T:
    """`write` of a private candidate in one transaction that holds the org's definition
    lock shared from before its ledger check: an erasure registered before the lock was
    taken refuses it, and one registered after deletes it."""
    since_s = _proposed_s(row)
    org, namespace = str(row["org"]), str(row["namespace"])
    pg_learnings.require_storable(pg_learnings.candidate_row(row))
    async with pg_learnings.locked(org) as conn:
        if await ledger_reads.evidence_erased_on(conn, org, namespace, since_s):
            raise EvidenceErased("the candidate evidence may have been erased")
        return await write(conn, row)


@asynccontextmanager
async def writing(
    row: dict[str, Any], *, wait_s: float = 0.0
) -> AsyncIterator[Callable[[bool], None]]:
    """Check the original evidence before any publication or queue side effect, under the
    writer fence: the org's, or under the Postgres authority the namespace's, which only a
    private review and a namespace erasure take."""
    since_s = _proposed_s(row)
    org, namespace = str(row["org"]), str(row["namespace"])
    if pg.enabled():
        async with lease_writes.fenced_many(
            [writer_fence(org, namespace)], wait_s=wait_s
        ) as uncertain:
            # A candidate read before deletion can reach this lease after erasure completes.
            if await ledger_reads.evidence_erased(org, namespace, since_s):
                raise EvidenceErased("the candidate evidence may have been erased")
            yield uncertain
        return
    async with lease_writes.fenced_many([writer_fence(org)], wait_s=wait_s) as uncertain:
        # A candidate read before deletion can reach this lease after erasure completes.
        erasures = await ledger_reads.unfinished_reaching(
            org, namespace, None, since_s, ledger_reads.LEDGER_CLOCK_MARGIN_S
        )
        if any(may_cover(str(r["scope_type"]), str(r["scope_value"]), namespace) for r in erasures):
            raise EvidenceErased("the candidate evidence may have been erased")
        yield uncertain
