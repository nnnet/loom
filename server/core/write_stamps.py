"""loom.namespace_write_stamps — when a searched delivery of a namespace was last
cleared, on the Postgres clock every replica shares.

Under the Postgres authority each namespace has one stamp row, only ever raised: the
transaction that clears a searched delivery raises it before its commit. A raise is
skipped while the stamp is within `SLACK_S` of the statement's time, so a stamp may trail
the namespace's last clear by that much. The publication lanes read the newest stamp
(`newest_age`) to tell whether ClickHouse took rows from any process since a send with no
outcome started (the evidence rule, `pg_delivery`). No search reads a stamp: the barrier
decides from the deliveries still owed and the unconfirmed markers.

On a replicated ClickHouse a direct write (a ClickHouse insert no memory delivery
publishes) leaves its unconfirmed markers (`server.core.unconfirmed`) in the
`pg.transaction()` block it runs in, before that block commits, or else in a transaction
of its own before it returns (`mark_direct`). It raises no stamp.
"""

from __future__ import annotations

from collections.abc import Iterable, Iterator, Mapping, Sequence
from contextlib import contextmanager
from contextvars import ContextVar
from typing import Any

from server.core import unconfirmed

TABLE = "loom.namespace_write_stamps"

# Every row of these is a direct write. A loom.memory row is a delivery's publication,
# and a loom.memory_embeddings row is one too, but for the shared mirror (`direct_rows`).
DIRECT_TABLES = frozenset(
    {
        "loom.shared",
        "loom.memory_chunks",
        "loom.memory_evidence",
        "loom.memory_records",
        "loom.session_summaries",
    }
)
EMBEDDINGS = "loom.memory_embeddings"

# A stamp this close to the statement's time is left as it is. The row lock of a raise
# is held through the commit and its standby wait, so raising on every clear would commit
# a namespace's clears one at a time.
SLACK_S = 1  # not a setting: the evidence rule may see a clear up to this much late

# One statement, its rows locked in byte order, so two writers cannot deadlock over
# stamps. The freshness check reads without a lock. statement_timestamp(), not now():
# the transaction's start may come before ClickHouse acknowledged the rows.
RAISE_SQL = (
    f"INSERT INTO {TABLE} AS s (org, namespace, stamp) "
    "SELECT k.org, k.namespace, statement_timestamp() "
    "FROM unnest($1::text[], $2::text[]) AS k(org, namespace) "
    f"WHERE NOT EXISTS (SELECT 1 FROM {TABLE} f "
    "WHERE f.org = k.org AND f.namespace = k.namespace "
    f"AND f.stamp >= statement_timestamp() - make_interval(secs => {SLACK_S})) "
    'ORDER BY k.org COLLATE "C", k.namespace COLLATE "C" '
    "ON CONFLICT (org, namespace) DO UPDATE SET stamp = GREATEST(s.stamp, EXCLUDED.stamp)"
)

Pair = tuple[str, str]


class Noted:
    """The stamps of one open `pg.transaction()` block's clears, raised once before its
    commit, and its direct writes' unconfirmed markers, inserted with them."""

    def __init__(self) -> None:
        self.pairs: set[Pair] = set()
        self.markers: list[unconfirmed.Marker] = []
        self.open = True


_noted: ContextVar[Noted | None] = ContextVar("write_stamps_noted", default=None)


async def raise_stamps(conn: Any, pairs: Iterable[Pair]) -> None:
    """Raise the stamp of each (org, namespace) to the statement's time, on `conn`, unless
    it is within `SLACK_S` of it."""
    keys = list(set(pairs))
    if keys:
        await conn.execute(RAISE_SQL, [k[0] for k in keys], [k[1] for k in keys])


def direct_rows(table: str, rows: Sequence[Mapping[str, Any]]) -> list[Mapping[str, Any]]:
    """The rows of a write into `table` that are a direct write, each with an org and a
    namespace: a row without both has no namespace to mark."""
    if table == EMBEDDINGS:
        rows = [r for r in rows if r.get("scope") == "shared"]
    elif table not in DIRECT_TABLES:
        return []
    return [r for r in rows if r.get("org") and r.get("namespace")]


@contextmanager
def collecting() -> Iterator[Noted]:
    """Open the stamp set of a `pg.transaction()` block for its body."""
    noted = Noted()
    token = _noted.set(noted)
    try:
        yield noted
    finally:
        noted.open = False
        _noted.reset(token)


def note(pairs: Iterable[Pair] = (), markers: Iterable[unconfirmed.Marker] = ()) -> bool:
    """Add a clear's pairs, or a direct write's markers, to the innermost open block's
    set. False when there is none, or its set was already raised (a task that outlived
    its block)."""
    noted = _noted.get()
    if noted is None or not noted.open:
        return False
    noted.pairs.update(pairs)
    noted.markers.extend(markers)
    return True


async def raise_noted(conn: Any, noted: Noted) -> None:
    """Close the block's set, raise it and insert its markers on the block's connection."""
    noted.open = False
    await raise_stamps(conn, noted.pairs)
    await unconfirmed.insert(conn, noted.markers)


async def mark_direct(table: str, rows: Sequence[Mapping[str, Any]]) -> None:
    """After a direct write returned, on a replicated ClickHouse: note its markers
    (`unconfirmed.direct_markers`) into the open block, which inserts them before its
    commit, else insert them now in a transaction of their own. A write with none sends no
    statement, and neither does one on one server, where an insert is visible at its
    acknowledgement."""
    from server.core import pg

    if not pg.enabled():
        return
    direct = direct_rows(table, rows)
    if not direct:
        return
    listing = await unconfirmed.listing()
    if listing is None:
        return
    markers = unconfirmed.direct_markers(table, direct, listing)
    if not markers or note(markers=markers):
        return
    async with pg.transaction() as conn:
        await unconfirmed.insert(conn, markers)


async def newest_age() -> float | None:
    """Seconds since any namespace's stamp was last raised, on Postgres's clock, give or
    take `SLACK_S`. Any clear of a searched target raises one, from any process: mostly
    after ClickHouse took rows, but also for a document it already held or a claim settled
    unsent. None before the first stamp. It reads every row, one a namespace."""
    from server.core import pg

    age = await pg.fetchval(
        f"SELECT extract(epoch FROM statement_timestamp() - max(stamp)) FROM {TABLE}"
    )
    return None if age is None else float(age)
