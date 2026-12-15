"""The Postgres copy `loom authority migrate --precopy` keeps of a ClickHouse-authority
deployment's memory (docs/architecture/authority-migration.md), as the rest of Loom sees it:
which Postgres tables the copy holds, the ClickHouse marker that says a copy exists, and the
removal an erasure, a redaction or an org's deletion makes from it.

While the marker is set, an erasure and a redaction under the ClickHouse authority also
delete what they erase from the copy, whole namespaces at a time, and mark those namespaces
for the next pass to copy again; an org's deletion deletes all the org's rows from it, its
refusals too. A process that cannot reach the copy's Postgres fails that step, to be
retried. Under the Postgres authority the copy is the authority, and the marker means
nothing."""

from __future__ import annotations

from collections.abc import AsyncIterator, Callable, Mapping, Sequence
from contextlib import asynccontextmanager
from dataclasses import dataclass
from typing import Any

from clickhouse_connect.driver.exceptions import DatabaseError

from server.core import ch_names, pg
from server.core.cell_ch import WHOLE_SETTINGS
from server.core.ch_errors import error_code
from server.settings import settings

# Every table the Postgres migrations create, by what the mover does with it
# (docs/architecture/authority-migration.md, "Table classification").
# `tests/unit/test_authority_mover.py` fails on a table this omits.
TABLE_CLASSES: Mapping[str, str] = {
    "authority": "mover record",
    "scope_generations": "derived at the switch",
    "memory_current": "copied, scope unit",
    "memory_revisions": "copied, scope unit",
    "memory_deliveries": "empty by design",
    "memory_unconfirmed": "empty by design",
    "memory_journal": "empty by design",
    "memory_journal_floor": "empty by design",
    "memory_vector_stage": "empty by design",
    "memory_redactions": "empty by design",
    "content_keys": "empty by design",
    "memory_usage_counters": "empty by design",
    "namespace_write_stamps": "empty by design",
    "graph_inflight": "empty by design",
    "graph_writes": "empty by design",
    "org_scan_slots": "empty by design",
    "leases": "empty by design",
    "budget_warning_claims": "empty by design",
    "suite_revisions": "empty by design",
    "suite_result_sets": "empty by design",
    "suite_drafts": "empty by design",
    "suites_backfill": "empty by design",
    "suite_sends": "empty by design",
    "idempotency": "copied in the window",
    "idempotency_fences": "empty by design",
    "erased_memories": "empty by design",
    "erasure_ledger": "copied in the window, org unit",
    "audit_outbox": "empty by design",
    "knowledge_heads": "copied, scope unit",
    "knowledge_deliveries": "empty by design",
    "erased_documents": "empty by design",
    "knowledge_jobs": "drained first",
    "jobs": "empty by design",
    "job_users": "empty by design",
    "job_memories": "empty by design",
    "knowledge_datasets": "copied, scope unit",
    "memory_refusals": "copied, org unit",
    "cell_first": "empty by design",
    "tenancy_mode": "empty by design",
    "tenancy": "empty by design",
    "cell_self": "empty by design",
    "cell_probe": "empty by design",
    "orgs": "empty by design",
    "org_admins": "empty by design",
    "org_deletions": "empty by design",
    "org_registry_state": "empty by design",
    "org_sync_state": "empty by design",
    "org_usage_counts": "empty by design",
    "org_oidc_connections": "empty by design",
    "org_token_issuers": "empty by design",
    "cell_readers": "empty by design",
    "mcp_worker_enrollment_challenges": "empty by design",
    "mcp_worker_accounts": "empty by design",
    "mcp_worker_approvals": "empty by design",
    "mcp_worker_source_readers": "empty by design",
    "authority_mover_scopes": "mover state",
    "authority_mover_copy": "mover state",
}

# The tables a scope's copy replaces and an erasure or a redaction removes from the copy,
# each keyed by (org, namespace) with a user_id. Refusals are an org unit and survive an
# erasure, as under the Postgres authority (`PG_NO_MEMORY_CONTENT`); only the org's deletion
# removes them (`forget_org`). The window's copies run with every writer fenced, so no
# erasure meets them.
SCOPE_TABLES = tuple(t for t, c in TABLE_CLASSES.items() if c == "copied, scope unit")
ORG_TABLES = tuple(t for t, c in TABLE_CLASSES.items() if c == "copied, org unit")

# A mover row an erasure, a redaction or an org's deletion marked: its namespace, or its
# org's refusals, are copied again by the next pass. Not a verified fingerprint, so its
# partitions are read again.
FORGOTTEN = "forgotten"

# The advisory lock class (`pg_advisory_xact_lock(int, int)`, with the org's hash) a copy (a
# scope's or an org's refusals), the promotion of its mover rows and a removal from the copy
# take: a copy that read ClickHouse before an erasure or an org's deletion commits before
# that removal runs, never after it.
ORG_LOCK = 0x6C6D6F76  # "lmov"

MARKER = "loom.authority_copy"


async def lock_org(conn: Any, org: str) -> None:
    await conn.execute("SELECT pg_advisory_xact_lock($1, hashtext($2))", ORG_LOCK, org)


@dataclass(frozen=True, order=True)
class Marker:
    """The pre-copy the marker names: the deployment it copies and the id of the
    Postgres that holds it (`loom.authority_mover_copy`)."""

    deployment_id: str
    copy_id: str


async def mark(ch: Any, copy: Marker) -> None:
    """Set the marker, before the copy holds any memory. A quorum insert: a
    sequentially consistent read on any replica of a replicated table then sees it."""
    await ch.insert(
        MARKER,
        [{"deployment_id": copy.deployment_id, "copy_id": copy.copy_id}],
        settings={"async_insert": 0, "insert_quorum": "auto", "insert_quorum_parallel": 0},
    )


class TwoMarkers(RuntimeError):
    """The marker names two pre-copies: two first passes raced, each with its own Postgres,
    and an erasure, a redaction or an org's deletion cannot tell which one the move will
    switch to."""

    def __init__(self, marked: list[Marker]) -> None:
        super().__init__(
            f"{ch_names.qualify(MARKER)} names more than one pre-copy "
            f"({', '.join(m.copy_id for m in marked)}): "
            "keep the one to move to, and undo each other one with `loom authority migrate "
            "--abort` and LOOM_PG_DSN naming its Postgres; delete a row by its copy_id only "
            "when its Postgres is gone"
        )
        self.marked = marked


async def marker(ch: Any | None = None) -> Marker | None:
    """The pre-copy an erasure, a redaction or an org's deletion must also reach, when the
    marker is set and this process is not on the Postgres authority. Raises `TwoMarkers`
    when it names two, so their step fails closed and a pass refuses."""
    if pg.enabled():
        return None
    if ch is None:
        from server.core.ch import get_client

        ch = get_client()
    try:
        row = await ch.query_one(
            "SELECT groupUniqArray((deployment_id, copy_id)) AS m "
            f"FROM {MARKER} SETTINGS select_sequential_consistency = 1, {WHOLE_SETTINGS}"
        )
    except DatabaseError as e:
        if error_code(e) != 60:  # UNKNOWN_TABLE: a schema before the marker's migration
            raise
        return None
    assert row is not None  # an aggregate answers one row
    marked = sorted(Marker(str(d), str(c)) for d, c in row["m"])
    if len(marked) > 1:
        raise TwoMarkers(marked)
    return marked[0] if marked else None


async def unmark(ch: Any, copy_id: str) -> None:
    """Delete the marker of `copy_id`, once `--abort` emptied that copy: no erasure,
    redaction or org deletion skips one that holds memory. A row short of its quorum goes
    too; another copy's marker, a first pass on another Postgres meanwhile, stays. Every
    replica has applied it when it returns. Whatever the user's profile sets, a lightweight
    delete is enabled."""
    await ch.execute(
        f"DELETE FROM {MARKER} WHERE copy_id = {{copy:String}} "
        "SETTINGS lightweight_deletes_sync = 2, enable_lightweight_delete = 1",
        params={"copy": copy_id},
    )


async def copy_id(conn: Any) -> str | None:
    """The id of the pre-copy this Postgres holds, if any."""
    if not await conn.fetchval("SELECT to_regclass('loom.authority_mover_copy') IS NOT NULL"):
        return None
    held = await conn.fetchval("SELECT copy_id FROM loom.authority_mover_copy")
    return None if held is None else str(held)


# What `loom.authority` records from `--abort`'s emptying of the copy until it drops the
# copy's id: the record keeps the deployment, which a run again checks ClickHouse against.
ABORTING = "aborting"


async def _bound(conn: Any, copy: Marker) -> None:
    """Refuse a Postgres that is not the marked pre-copy: a LOOM_PG_DSN naming another
    database, or another copy of the deployment, must delete nothing there. A copy an
    `--abort` emptied and has not finished with refuses too, naming the abort."""
    record = None
    if await conn.fetchval("SELECT to_regclass('loom.authority') IS NOT NULL"):
        record = await conn.fetchrow(
            "SELECT authority, deployment_id FROM loom.authority FOR SHARE"
        )
    held = (record["authority"], record["deployment_id"]) if record else None
    bound = await copy_id(conn) == copy.copy_id
    if held == (ABORTING, copy.deployment_id) and bound:
        raise RuntimeError(
            f"a `loom authority migrate --abort` of the pre-copy {copy.copy_id} has emptied "
            "it and not finished: run it again, and this erasure, redaction or org deletion "
            "then leaves the copy alone"
        )
    if held != ("migrating", copy.deployment_id) or not bound:
        raise RuntimeError(
            f"LOOM_PG_DSN does not name the `loom authority migrate` pre-copy "
            f"{copy.copy_id} of deployment {copy.deployment_id}: set it to the mover's "
            "Postgres so this erasure, redaction or org deletion reaches the copy too"
        )


@asynccontextmanager
async def _session(wait_s: float | None = None) -> AsyncIterator[Any]:
    """A connection to the copy's Postgres, its place waited for at most `wait_s` seconds
    when given."""
    if not settings.pg_dsn:
        raise RuntimeError(
            "a `loom authority migrate` pre-copy exists: set LOOM_PG_DSN to its Postgres "
            "so this erasure, redaction or org deletion reaches the copy too"
        )
    # A long place: no statement timeout but the one an org's deletion sets from the time it
    # has left. Its callers have committed their own writes, so a request waits for it as
    # background work does.
    with pg.background_waits():
        async with pg.dedicated(session_class="long", wait_s=wait_s) as conn:
            yield conn


class OutOfTime(Exception):
    """A removal or a count of an org ran out of the time its caller had left, before a
    transaction or in one of its statements: most often waiting for a copy of the org in
    flight."""


def _ms_left(org: str, left_s: Callable[[], float]) -> int:
    """The milliseconds `left_s()` says are left. `OutOfTime` under one, which as a timeout
    would mean none."""
    ms = int(left_s() * 1000)
    if ms <= 0:
        raise OutOfTime(org)
    return ms


@asynccontextmanager
async def _locked(
    conn: Any, copy: Marker, org: str, left_s: Callable[[], float] | None = None
) -> AsyncIterator[None]:
    """A transaction on `conn`, bound to `copy`, holding the org's lock: any copy of the org
    in flight has committed. With `left_s`, it runs only while `left_s()` says time is left:
    the binding's read of the record, the wait for the org's lock and the one statement of
    its body each run at most the time left when they start, and `OutOfTime` is raised past
    that. A cancel the COMMIT raises rolls the transaction back and is `OutOfTime` too;
    Postgres does not bound the COMMIT itself by the time left."""
    import asyncpg

    async def limit() -> None:
        if left_s is not None:
            await conn.execute(f"SET LOCAL statement_timeout = {_ms_left(org, left_s)}")

    # Around the transaction, so a cancel its COMMIT raises is caught too.
    try:
        async with conn.transaction():
            await limit()
            await _bound(conn, copy)
            await limit()  # less the time its wait took
            await lock_org(conn, org)
            await limit()
            yield
    except asyncpg.exceptions.QueryCanceledError as e:
        if left_s is None:
            raise
        raise OutOfTime(org) from e


@asynccontextmanager
async def _copy(copy: Marker, org: str) -> AsyncIterator[Any]:
    async with _session() as conn, _locked(conn, copy, org):
        yield conn


async def _forget(conn: Any, org: str, names: list[str]) -> int:
    removed = 0
    for table in SCOPE_TABLES:
        status = await conn.execute(
            f"DELETE FROM loom.{table} WHERE org = $1 AND namespace = ANY($2::text[])",
            org,
            names,
        )
        removed += int(status.split()[-1])
    await conn.execute(
        "UPDATE loom.authority_mover_scopes SET fingerprint = $3, parts = '' "
        "WHERE org = $1 AND namespace = ANY($2::text[])",
        org,
        names,
        FORGOTTEN,
    )
    return removed


async def forget(copy: Marker, org: str, namespaces: Sequence[str]) -> int:
    """Delete the copy's rows of `namespaces` and mark them to be copied again. Returns
    the rows deleted."""
    names = sorted({n for n in namespaces if not pg.unstorable(n)})
    if not names or pg.unstorable(org):
        return 0
    async with _copy(copy, org) as conn:
        return await _forget(conn, org, names)


async def forget_user(copy: Marker, org: str, user_id: str) -> int:
    """`forget` every namespace in which the copy holds a row of `user_id`, found under
    the org's lock, so a copy in flight that read the user's rows is among them.
    Returns the user's own rows deleted: the other rows of those namespaces go only to
    be copied again. A namespace where the copy holds none of the user's rows is not
    forgotten; the next pass that copies it brings its rows up to date."""
    if pg.unstorable((org, user_id)):
        return 0
    async with _copy(copy, org) as conn:
        rows = await conn.fetch(
            " UNION ALL ".join(
                f"SELECT namespace, count(*) AS n FROM loom.{t} WHERE org = $1 "
                "AND user_id = $2 GROUP BY namespace"
                for t in SCOPE_TABLES
            ),
            org,
            user_id,
        )
        names = sorted({r["namespace"] for r in rows})
        if names:
            await _forget(conn, org, names)
        return sum(int(r["n"]) for r in rows)


# The primary key after `org` of each table an org's removal walks, with its types. A batch
# reads the org's rows in key order past the last key the batch before it removed, as the
# org's deletion does in Postgres (`org_scope.PG_ORG_BATCHES`): while a pass's long
# transaction is open, the index keeps every row removed, and a batch that read from the
# org's first key would read all of them again.
_KEYS: Mapping[str, tuple[tuple[str, str], ...]] = {
    "memory_current": tuple(
        (c, "text") for c in ("namespace", "agent", "user_id", "session_id", "memory_key")
    ),
    "memory_revisions": (("namespace", "text"), ("seq", "bigint")),
    "knowledge_heads": (("namespace", "text"), ("source_uri", "text")),
    "knowledge_datasets": (
        ("namespace", "text"),
        ("source_uri", "text"),
        ("doc_version", "bigint"),
        ("dataset_id", "text"),
    ),
    "memory_refusals": (
        ("scope_kind", "text"),
        ("scope_value", "text"),
        ("user_id", "text"),
        ("kind", "text"),
        ("units", "integer"),
        ("digest", "text"),
    ),
    "authority_mover_scopes": (
        ("namespace", "text"),
        ("source_table", "text"),
        ("partition_id", "text"),
    ),
}

_MOVER_SCOPES = "authority_mover_scopes"


def _batch_sql(table: str, after: bool) -> str:
    """The statement that removes the next rows of an org ($1, at most $2) from `table`,
    with `after`, past a key bound as text from $3, and answers how many and the last key,
    as text. A mover row is marked forgotten ($3, its key then from $4) rather than deleted,
    and one marked already is passed over."""
    keys = _KEYS[table]
    cols = ", ".join(k for k, _ in keys)
    marks = table == _MOVER_SCOPES
    first = 4 if marks else 3
    pick = f"SELECT {cols} FROM loom.{table} WHERE org = $1"
    if marks:
        pick += " AND fingerprint <> $3"
    if after:
        casts = ", ".join(f"${first + i}::text::{t}" for i, (_, t) in enumerate(keys))
        pick += f" AND ({cols}) > ({casts})"
    joined = " AND ".join(f"d.{k} = b.{k}" for k, _ in keys)
    change = (
        f"UPDATE loom.{table} d SET fingerprint = $3, parts = '' FROM batch b"
        if marks
        else f"DELETE FROM loom.{table} d USING batch b"
    )
    last = ", ".join(f"{k}::text" for k, _ in keys)
    descending = ", ".join(f"{k} DESC" for k, _ in keys)
    return (
        f"WITH batch AS ({pick} ORDER BY org, {cols} LIMIT $2), "
        f"done AS ({change} WHERE d.org = $1 AND {joined} RETURNING 1) "
        "SELECT (SELECT count(*) FROM done) AS n, "
        f"(SELECT ARRAY[{last}] FROM batch ORDER BY {descending} LIMIT 1) AS last"
    )


async def forget_org(copy: Marker, org: str, left_s: Callable[[], float]) -> None:
    """Delete every row the copy holds of `org`, its refusals first, so a pass meanwhile
    finds no refusal ClickHouse no longer holds for long: the org's deletion removed its
    ClickHouse rows, and a pass only ever adds refusals. Then mark all its mover rows to be
    copied again, last, so a mover row a copy recorded meanwhile is marked too. In
    transactions of at most `org_delete_batch_rows` rows each, each table walked in key
    order. Raises `OutOfTime` once `left_s()` runs out, before a transaction or in one of
    its statements: a call again goes on from the rows not removed yet."""
    if pg.unstorable(org):
        return
    limit = settings.org_delete_batch_rows
    for table in (*ORG_TABLES, *SCOPE_TABLES, _MOVER_SCOPES):
        marked = [FORGOTTEN] if table == _MOVER_SCOPES else []
        n, after = limit, None
        while n == limit:  # fewer rows than a batch: none of them left
            # No session once the time ran out, nor a wait for one past it.
            wait_s = _ms_left(org, left_s) / 1000
            # A session a transaction: the long place is free between them for an erasure's
            # or a redaction's removal from the copy.
            async with _session(wait_s) as conn, _locked(conn, copy, org, left_s):
                row = await conn.fetchrow(
                    _batch_sql(table, after is not None), org, limit, *marked, *(after or [])
                )
            n, after = int(row["n"]), row["last"]


async def org_residue(copy: Marker, org: str, left_s: Callable[[], float]) -> dict[str, int]:
    """The rows the copy still holds of `org`, per table that holds some
    (`copy:loom.<table>`). Counted under the org's lock, so a copy in flight counts once it
    commits; `OutOfTime` as for `forget_org`."""
    if pg.unstorable(org):
        return {}
    wait_s = _ms_left(org, left_s) / 1000
    tables = (*ORG_TABLES, *SCOPE_TABLES)
    async with _session(wait_s) as conn, _locked(conn, copy, org, left_s):
        counts = await conn.fetchrow(
            "SELECT "
            + ", ".join(f"(SELECT count(*) FROM loom.{t} WHERE org = $1) AS {t}" for t in tables),
            org,
        )
    return {f"copy:loom.{t}": int(counts[t]) for t in tables if counts[t]}


async def residue(
    org: str, scope_type: str, scope_value: str | Sequence[str], *, ch: Any | None = None
) -> dict[str, int]:
    """Rows of the scope the copy still holds, per table (`copy:loom.<table>`), while a
    copy exists; nothing otherwise. Counted under the org's lock, so a copy in flight
    counts once it commits. The marker is read through `ch`, the census's client."""
    copy = await marker(ch)
    if copy is None:
        return {}
    arg: Any
    if scope_type == "namespace":
        names = [scope_value] if isinstance(scope_value, str) else list(scope_value)
        pred, arg = "namespace = ANY($2::text[])", [n for n in names if not pg.unstorable(n)]
    else:
        pred, arg = "user_id = $2", scope_value
    # Never copied, so held by no row: a statement binding it would fail the census.
    if pg.unstorable(org) or pg.unstorable(arg) or arg == []:
        return dict.fromkeys(residue_tables(), 0)
    out: dict[str, int] = {}
    async with _copy(copy, org) as conn:
        for table in SCOPE_TABLES:
            out[f"copy:loom.{table}"] = int(
                await conn.fetchval(
                    f"SELECT count(*) FROM loom.{table} WHERE org = $1 AND {pred}", org, arg
                )
            )
    return out


def residue_tables() -> list[str]:
    return [f"copy:loom.{t}" for t in SCOPE_TABLES]
