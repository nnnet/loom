"""The workers election's term, which fences the leader-only Postgres writes.

Under the Postgres authority the workers election is the `workers_supervisor` row of
`loom.leases` (`server.workers.leader.RowElection`), and each take draws a larger token. A
worker pass or a leader duty captures the term it starts in (`bound`, `bind`), and each
Postgres write that only leader-run code sends, as `LEADER_WRITES` in
`server/workers/registry.py` names them, carries that term in one of two forms:

- (a) one pooled statement (`pg.execute`, `pg.fetch`, `pg.fetchrow` or `pg.fetchval`) with
  `fence(k, n)` in its WHERE and `fence_args()` as its `$k` and `$n`;
- (b) a transaction opened with `transaction()`, whose first statement is the fence: when
  the term has ended it raises `TermEnded` and writes nothing, and every later statement
  of the transaction is fenced by the lock the first one took.

The fence locks the election's row FOR KEY SHARE, and a take (`leases.ROW_TAKE`) locks it
FOR UPDATE, so a take waits until every fenced transaction that locked the row has ended,
and a fenced statement that reaches the row while a take is under way waits for it, then
finds a token that is no longer its own and matches nothing. A token only read, with no
lock, would not do: under READ COMMITTED a statement whose snapshot predates a take still
sees the old token and could commit after the take.

`on` mode has no election, so its term is unfenced (`$k` true). A fenced term with no
token (no lease set, a term that ended, a workers child before its first token line)
sends NULL, which matches nothing: the fence never reads a missing token as "no election".
"""

from __future__ import annotations

import contextvars
from collections.abc import AsyncIterator, Iterator
from contextlib import asynccontextmanager, contextmanager
from dataclasses import dataclass
from typing import Any

from server.core import pg

# The workers election's lease name (`server.workers.leader.LEASE_NAME`).
ELECTION = "workers_supervisor"


@dataclass(frozen=True)
class Term:
    """A term of the workers election: `token` the take drew (None for none), and whether
    writes are fenced by it (`fenced`; False only in `on` mode, which has no election)."""

    token: int | None
    fenced: bool = True


# The term of a process with no lease: fenced, with no token, so it matches nothing.
NO_TERM = Term(None)
# `on` mode's term, and a test's that calls a listed write directly.
UNFENCED = Term(None, fenced=False)

_term: contextvars.ContextVar[Term] = contextvars.ContextVar("loom_election_term", default=NO_TERM)


class TermEnded(Exception):
    """A form (b) transaction's fence matched nothing: the term it was opened in has ended,
    and the transaction rolled back with nothing written."""


def current() -> Term:
    """The term the current task runs in."""
    return _term.get()


def bind(term: Term) -> None:
    """Run the rest of the current task in `term` (a pass, from its start)."""
    _term.set(term)


@contextmanager
def bound(term: Term) -> Iterator[None]:
    """Run the block in `term` (a duty, for its statements)."""
    reset = _term.set(term)
    try:
        yield
    finally:
        _term.reset(reset)


def fence(k: int, n: int) -> str:
    """The predicate of a fenced statement whose `$k` and `$n` are `fence_args()`: true for
    an unfenced term, else only while the term's token holds the election's row, which it
    locks FOR KEY SHARE until the statement's transaction ends."""
    return (
        f"(${k}::boolean OR EXISTS (SELECT 1 FROM loom.leases WHERE name = '{ELECTION}' "
        f"AND token = ${n}::bigint FOR KEY SHARE))"
    )


def fence_args() -> tuple[bool, int | None]:
    """`fence(k, n)`'s arguments for the current term: (unfenced, token)."""
    term = _term.get()
    return not term.fenced, term.token


_CHECK = f"SELECT {fence(1, 2)}"


@asynccontextmanager
async def transaction() -> AsyncIterator[Any]:
    """`pg.transaction()` whose first statement is the fence: `TermEnded` when the current
    term no longer holds the election's row, before anything is written."""
    async with pg.transaction() as conn:
        if not await conn.fetchval(_CHECK, *fence_args()):
            raise TermEnded("the workers election's term this work started in has ended")
        yield conn


__all__ = [
    "ELECTION",
    "NO_TERM",
    "UNFENCED",
    "Term",
    "TermEnded",
    "bind",
    "bound",
    "current",
    "fence",
    "fence_args",
    "transaction",
]
