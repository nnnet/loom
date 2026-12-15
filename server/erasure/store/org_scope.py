"""What an org's deletion does to each table (docs/architecture/cells.md, "Deleting an
org"), and the statements of the org_delete job that reach them.

ClickHouse. Every table with an `org` column is class `org` unless it is listed below: its
rows go in the job's coalesced delete, one statement a table naming every org due
(`delete_orgs`), and its count reads it (`count_orgs`). A table of `ORG_KEPT` keeps the
org's rows, and one of `ORG_STEP` is reached by an erasure step the job calls once per
org, and one of `ORG_DERIVED` is rebuilt from tables the delete takes. Each table with no
`org` column is in `ORG_LESS` with its class (`expiry`, `deployment` or `dropped`) and its
reason, or in `ORG_STEP`.
tests/unit/test_org_deletion.py holds the lists to schemas/schema.sql.

Postgres. Each table with an `org` column is in `PG_ORG_BATCHES`, deleted in transactions
of at most `org_delete_batch_rows` rows walked in primary-key order (`delete_pg_batch`),
in `PG_ORG_KEPT` with its reason, or is the audit outbox, which the job publishes. The
source worker accounts are revoked at their workers before the first batch.
"""

from __future__ import annotations

import dataclasses
from collections.abc import Sequence
from typing import Any, Literal
from urllib.parse import quote

from server.core import ch_names, object_store, pg
from server.core.cell_ch import databases
from server.core.ch import sequential_reads
from server.core.repo_base import _CHClient, _default_client
from server.erasure.store.mutations import (
    LIGHTWEIGHT_PURGE_TABLES,
    run_keeper_delete,
    run_lightweight_delete,
    run_mutation,
)
from server.settings import settings

# The org-keyed ClickHouse tables whose rows the deletion keeps, and why.
ORG_KEPT: dict[str, str] = {
    "loom.audit_log": "the audit trail outlives every erasure, an org's deletion included.",
    "loom.org_directory": (
        "with no router, the org's tombstone: its state and times, no display name, so its "
        "name is never used again."
    ),
    "loom.org_deletions": "with no router, the deletion's own record, kept with the tombstone.",
    "loom.erasure_requests": (
        "the record of the erasures asked of the deployment, which a restore runs again and "
        "the build before this one reads; aged out by its TTL."
    ),
    "loom.erasure_reversals": (
        "the record of erasures a restore ran again or took back; aged out with the requests."
    ),
}

# The tables an erasure step reaches, called once per org before the coalesced delete. The
# ledger is found through the rows naming the org, which go last.
ORG_STEP: dict[str, str] = {
    "loom.instance_transfer_orgs": "instance_transfers.drop",
    "loom.instance_transfers": "instance_transfers.drop",
    "loom.instance_transfer_parts": "instance_transfers.drop",
}

# The targets of a refreshable view that rebuilds them whole from tables the delete takes,
# so the org leaves them at the next refresh; a delete on one never finishes, as each refresh
# exchanges the table.
ORG_DERIVED: dict[str, str] = {
    "loom.code_term_df": "rebuilt every hour from loom.code_term_freq.",
}

OrgLessClass = Literal["expiry", "deployment", "dropped"]

# Every ClickHouse table with no `org` column (but `ORG_STEP`'s), with its class and why no
# deletion reaches it.
ORG_LESS: dict[str, tuple[OrgLessClass, str]] = {
    "loom.auth_attempts": ("expiry", "keyed hashes of sign-in attempts; 1-day TTL."),
    "loom.revoked_tokens": (
        "expiry",
        "token ids and subjects revoked, kept to their tokens' expiry; useless once the gate "
        "refuses the org.",
    ),
    "loom.oauth_signin_state": (
        "expiry",
        "sign-in state keyed by a digest, dropped past its credential's expiry.",
    ),
    "loom.memory_webhook_attempts": (
        "expiry",
        "per-event delivery attempts keyed by an event id; 3-day TTL.",
    ),
    "loom.usage_acted_credits": ("expiry", "hashes of credited write/read pairs; 3-day TTL."),
    "loom.analysis_secrets": ("deployment", "insights.query's sealed key and password."),
    "loom.assistant_service": ("deployment", "the assistant service's own configuration."),
    "loom.audit_checkpoints": ("deployment", "hash-chain checkpoints over the audit log."),
    "loom.authority_copy": ("deployment", "whether a pre-copy of the authority exists."),
    "loom.blacklist_version": ("deployment", "the blacklist cache's version counter."),
    "loom.carry_acks": ("deployment", "each process's column-list fingerprints; 1-day TTL."),
    "loom.cell_heartbeats": ("deployment", "each process's heartbeat on a cell."),
    "loom.deployment_config": ("deployment", "the deployment's own configuration rows."),
    "loom.embedder_calibration": ("deployment", "the embedder's measured distribution."),
    "loom.frontend_assets": ("deployment", "the dashboard's built files."),
    "loom.instances": ("deployment", "one heartbeat row per process: build and host."),
    "loom.keyring_readers": ("deployment", "each process's keyring refresh; 1-day TTL."),
    "loom.knowledge_mirror_latch": ("deployment", "one deployment-wide enablement time."),
    "loom.provider_configuration": ("deployment", "the deployment's model providers."),
    "loom.retention_backfills": (
        "deployment",
        "how far the retention backfill got per table; an org name only as its resume point.",
    ),
    "loom.retention_tables": ("deployment", "each managed table's default retention and times."),
    "loom.runtime_overrides": ("deployment", "settings changed at run time."),
    "loom.scim_users": (
        "deployment",
        "SCIM users keyed by a uuid of the email, so no row says which org it belongs to.",
    ),
    "loom.signing_keys": ("deployment", "the deployment's token signing keys."),
    "loom.storage_authority": ("deployment", "the deployment's memory authority and epoch."),
    "loom.worker_status": ("deployment", "each worker pass's outcome and counts."),
    "loom.namespace_write_keys": (
        "dropped",
        "namespace write keys, identifiers only; no longer used, and dropped later.",
    ),
}


@dataclasses.dataclass(frozen=True)
class Batch:
    """A Postgres table the deletion walks: its primary key's columns after `org`, each
    with its type, and whether its rows hold a publisher's lease (deliveries), with the
    seconds a deleted row's lease has left (`lease_left`, over the deleted row `d`)."""

    table: str
    keys: tuple[tuple[str, str], ...]
    leased: bool = False
    lease_left: str = pg.LEASE_LEFT_S


# In the order the job walks them: the revisions first, whose deliveries go with them by
# ON DELETE CASCADE, leaving their leases and audit rows behind (`delete_pg_batch`).
PG_ORG_BATCHES: tuple[Batch, ...] = (
    Batch("loom.memory_revisions", (("namespace", "text"), ("seq", "bigint")), leased=True),
    Batch("loom.memory_deliveries", (("namespace", "text"), ("seq", "bigint")), leased=True),
    Batch(
        "loom.memory_current",
        tuple((c, "text") for c in ("namespace", "agent", "user_id", "session_id", "memory_key")),
    ),
    Batch("loom.memory_usage_counters", (("namespace", "text"), ("memory_id", "uuid"))),
    Batch(
        "loom.memory_journal",
        (("namespace", "text"), ("seq", "bigint"), ("committed_at", "timestamptz")),
    ),
    Batch("loom.memory_journal_floor", (("namespace", "text"),)),
    Batch(
        "loom.memory_vector_stage",
        (("namespace", "text"), ("memory_id", "uuid"), ("version", "bigint")),
    ),
    Batch("loom.memory_redactions", (("memory_id", "uuid"), ("version", "bigint"))),
    Batch(
        "loom.knowledge_deliveries",
        (("namespace", "text"), ("source_uri", "text"), ("version", "bigint")),
        leased=True,
    ),
    Batch("loom.knowledge_heads", (("namespace", "text"), ("source_uri", "text"))),
    Batch("loom.knowledge_jobs", (("namespace", "text"), ("ingestion_id", "text"))),
    Batch(
        "loom.knowledge_datasets",
        (
            ("namespace", "text"),
            ("source_uri", "text"),
            ("doc_version", "bigint"),
            ("dataset_id", "text"),
        ),
    ),
    Batch("loom.mcp_worker_enrollment_challenges", (("nonce", "uuid"),)),
    # Only the accounts no worker can be asked about are left: the job deleted each other
    # one once its worker confirmed the token gone (`org_delete._revoked`).
    Batch("loom.mcp_worker_accounts", (("connection_id", "uuid"),)),
    Batch(
        "loom.mcp_worker_approvals",
        (("namespace", "text"), ("worker_id", "uuid"), ("profile_digest", "text")),
    ),
    Batch(
        "loom.mcp_worker_source_readers",
        (("namespace", "text"), ("source_id", "uuid"), ("subject", "text")),
    ),
    # No write of the org comes again: the gate refuses it and its name is retired.
    Batch(
        "loom.memory_refusals",
        (
            ("scope_kind", "text"),
            ("scope_value", "text"),
            ("user_id", "text"),
            ("kind", "text"),
            ("units", "integer"),
            ("digest", "text"),
        ),
    ),
    Batch("loom.idempotency", (("key_hash", "text"),)),
    Batch("loom.idempotency_fences", ()),
    # A job's index rows go with it (ON DELETE CASCADE). A run in flight ends within the
    # stop wait: no claim takes a refused org's jobs.
    Batch("loom.jobs", (("id", "uuid"),)),
    Batch("loom.job_users", (("user_id", "text"), ("job_id", "uuid"))),
    Batch("loom.job_memories", (("namespace", "text"), ("memory_id", "uuid"), ("job_id", "uuid"))),
    # After every table a sealed row lives in.
    Batch("loom.content_keys", (("namespace", "text"), ("key_id", "uuid"))),
    Batch("loom.org_admins", (("subject", "text"),)),
    Batch("loom.org_oidc_connections", (("connection_id", "uuid"),)),
    Batch("loom.org_token_issuers", (("issuer", "text"),)),
    Batch("loom.namespace_write_stamps", (("namespace", "text"),)),
    Batch("loom.graph_inflight", (("namespace", "text"), ("token", "uuid"))),
    Batch("loom.graph_writes", (("namespace", "text"),)),
    Batch("loom.org_scan_slots", (("slot", "integer"),)),
    Batch("loom.budget_warning_claims", (("day", "date"), ("event_id", "uuid"))),
    Batch("loom.run_claims", (("namespace", "text"), ("run_id", "text"))),
    # The tasks before their counts: each delete of a task subtracts from its counter row.
    Batch("loom.tasks", (("task_id", "uuid"),)),
    # A task event a send pass holds may still land: its lease is waited out as a
    # delivery's. A row never claimed (NULL) or parked has no send to wait for.
    Batch(
        "loom.task_outbox",
        (("seq", "bigint"),),
        leased=True,
        lease_left="extract(epoch FROM NULLIF(d.lease_until, 'infinity') - now())",
    ),
    Batch(
        "loom.task_counts",
        (
            ("inbox", "text"),
            ("namespace", "text"),
            ("status", "text"),
            ("blocked_on", "text"),
            ("shard", "smallint"),
        ),
    ),
    Batch(
        "loom.suite_revisions", (("namespace", "text"), ("suite", "text"), ("revision", "integer"))
    ),
    Batch(
        "loom.suite_result_sets",
        (
            ("namespace", "text"),
            ("memory_key", "text"),
            ("suite", "text"),
            ("recorded_at", "timestamptz"),
            ("id", "uuid"),
        ),
    ),
    Batch(
        "loom.suite_drafts",
        (
            ("namespace", "text"),
            ("suite", "text"),
            ("case_id", "text"),
            ("drafted_at", "timestamptz"),
            ("id", "uuid"),
        ),
    ),
    Batch("loom.suite_sends", (("namespace", "text"), ("token", "uuid"))),
    # Left behind, the recount would count the deleted org again each interval.
    Batch("loom.org_usage_counts", (("unit", "text"), ("shard", "smallint"))),
)

# The org-keyed Postgres tables whose rows stay, and why.
PG_ORG_KEPT: dict[str, str] = {
    "loom.scope_generations": "a counter per (org, scope); no content.",
    "loom.tenancy": "the cell holds the org's name, so it never comes free for another cell.",
    "loom.orgs": "the org's tombstone, which the gate refuses.",
    "loom.erasure_ledger": "the erasures a restore runs again; swept after its days.",
    "loom.erased_memories": "deletion evidence, no content; swept to its window.",
    "loom.erased_documents": "deletion evidence, no content; swept to its window.",
    "loom.authority_mover_scopes": "counts and hashes, truncated at the authority switch.",
    "loom.org_deletions": "the deletion's own record, kept with the tombstone.",
}

# Published to loom.audit_log by the job itself, then counted with the batches.
PG_ORG_PUBLISHED = "loom.audit_outbox"

# The org-keyed ClickHouse tables of the live schema, as `org_in_use` lists them, with their
# engines. A provider transition's copies are left out: they hold only rows copied from a
# listed table, and a cleanup may drop one between the listing and the delete.
_ORG_TABLES_SQL = """
SELECT database, name, engine FROM system.tables
WHERE database IN {dbs:Array(String)}
  AND (endsWith(engine, 'MergeTree') OR engine = 'KeeperMap')
  AND NOT startsWith(name, '.')
  AND NOT startsWith(name, {copy:String})
  AND (database, name) IN (
      SELECT database, table FROM system.columns
      WHERE database IN {dbs:Array(String)} AND name = 'org')
ORDER BY database, name
"""
# A literal in every delete's WHERE: ClickHouse keeps the command's text, so a delete still
# running is found by it (`delete_running`).
_MARK = "'loom.org_delete' = 'loom.org_delete'"


async def org_tables(*, ch: _CHClient | None = None) -> dict[str, str]:
    """Every class `org` table of the live schema, with its engine."""
    ch = ch or _default_client()
    rows = await ch.query_all(
        _ORG_TABLES_SQL, {"dbs": databases(), "copy": ch_names.PROVIDER_COPY_PREFIX}
    )
    found = {f"{ch_names.logical(r['database'])}.{r['name']}": str(r["engine"]) for r in rows}
    skipped = ORG_KEPT.keys() | ORG_STEP.keys() | ORG_DERIVED.keys()
    return {t: e for t, e in found.items() if t not in skipped}


async def count_orgs(
    table: str, orgs: Sequence[str], *, ch: _CHClient | None = None
) -> dict[str, int]:
    """The rows each of `orgs` holds in `table`, live or not; orgs with none left out.
    Sequential: a row another replica acknowledged counts."""
    ch = ch or _default_client()
    with sequential_reads():
        rows = await ch.query_all(
            f"SELECT org, count() AS n FROM {table} WHERE org IN {{orgs:Array(String)}} "
            "GROUP BY org",
            params={"orgs": list(orgs)},
        )
    return {str(r["org"]): int(r["n"]) for r in rows if int(r["n"])}


async def delete_running(table: str, *, ch: _CHClient | None = None) -> str | None:
    """Why a delete the job issued on `table`, still running, last failed ('' while it has
    not); None when none is running."""
    ch = ch or _default_client()
    database, name = ch_names.split_table(table)
    row = await ch.query_one(
        "SELECT count() AS n, max(latest_fail_reason) AS reason FROM system.mutations "
        "WHERE database = {db:String} AND table = {name:String} AND NOT is_done "
        "AND position(command, 'loom.org_delete') > 0",
        params={"db": database, "name": name},
    )
    if not row or not int(row["n"]):
        return None
    return str(row["reason"] or "")


async def delete_orgs(
    table: str, engine: str, orgs: Sequence[str], *, wait_s: float, ch: _CHClient | None = None
) -> None:
    """One delete of every row of `orgs` in `table`: a lightweight delete for a wide table
    (`LIGHTWEIGHT_PURGE_TABLES`), a key drop for a KeeperMap table, else a mutation, waited
    for up to `wait_s` (`MutationStillRunning` past it, while it keeps running)."""
    ch = ch or _default_client()
    where = f"org IN {{orgs:Array(String)}} AND {_MARK}"
    params = {"orgs": list(orgs)}
    if engine == "KeeperMap":
        await run_keeper_delete(table, where=where, params=params, ch=ch)
    elif table in LIGHTWEIGHT_PURGE_TABLES:
        await run_lightweight_delete(table, where=where, params=params, ch=ch, wait_s=wait_s)
    else:
        await run_mutation(
            table, mutation="DELETE", where=where, params=params, ch=ch, wait_s=wait_s
        )


def bucket_prefix(org: str) -> str:
    """The key prefix every original of `org` in the document bucket sits under."""
    return f"{object_store.root_prefix()}{quote(org, safe='')}/"


def _owned(org: str) -> Any:
    def owned(key: str) -> bool:
        scope = object_store.scope_of(key)
        return scope is not None and scope[0] == org

    return owned


async def delete_objects(org: str) -> None:
    """Every original of `org` in the document bucket; none with no bucket."""
    if settings.document_s3_bucket:
        await object_store.delete_under(
            settings.document_s3_bucket, [bucket_prefix(org)], _owned(org)
        )


async def object_residue(org: str) -> int:
    """The originals of `org` on the first listing page under its prefix."""
    bucket = settings.document_s3_bucket
    if not bucket:
        return 0
    page = await object_store.list_page(bucket, bucket_prefix(org))
    return sum(1 for o in page.objects if _owned(org)(o.key))


def _batch_sql(batch: Batch, after: Sequence[str] | None) -> str:
    """The statement that deletes the next rows of one org ($1, at most $2) in `batch`'s
    table, past the key `after` ($3...), and answers how many, the largest lease left of a
    delivery among them, and the last key, as text. A memory revision's delivery owing its
    audit row moves the row to the outbox ($B, the insert bound), as an erasure does."""
    keys = [k for k, _ in batch.keys]
    if not keys:
        return (
            f"WITH gone AS (DELETE FROM {batch.table} WHERE org = $1 AND $2 > 0 RETURNING 1) "
            "SELECT count(*) AS n, NULL::float8 AS left_s, NULL::text[] AS last FROM gone"
        )
    cols = ", ".join(keys)
    past = ""
    if after is not None:
        casts = ", ".join(f"${n + 3}::text::{t}" for n, (_, t) in enumerate(batch.keys))
        past = f" AND ({cols}) > ({casts})"
    last = (
        f"(SELECT ARRAY[{', '.join(f'{k}::text' for k in keys)}] FROM batch "
        f"ORDER BY {', '.join(f'{k} DESC' for k in keys)} LIMIT 1)"
    )
    pick = (
        f"batch AS (SELECT {cols} FROM {batch.table} WHERE org = $1{past} "
        f"ORDER BY org, {cols} LIMIT $2)"
    )
    joined = " AND ".join(f"d.{k} = b.{k}" for k in keys)
    if batch.table == "loom.memory_revisions":
        bound = f"${len(keys) + 3 if after is not None else 3}"
        return (
            f"WITH {pick}, "
            f"gone AS (DELETE FROM loom.memory_revisions d USING batch b WHERE d.org = $1 "
            f"AND {joined} RETURNING d.org, d.namespace, d.seq, d.audit), "
            f"held AS (SELECT {pg.LEASE_LEFT_S} AS left_s, d.targets, gone.org, "
            "gone.namespace, gone.audit FROM loom.memory_deliveries d "
            "JOIN gone USING (org, namespace, seq) FOR UPDATE OF d), "
            "outbox AS (INSERT INTO loom.audit_outbox (org, namespace, row_hash, audit, due_at) "
            "SELECT org, namespace, audit->>'row_hash', audit, "
            f"now() + make_interval(secs => greatest(left_s, 0) + {bound}) "
            f"FROM held WHERE targets & {AUDIT_ROW} <> 0 ON CONFLICT DO NOTHING) "
            "SELECT (SELECT count(*) FROM gone) AS n, (SELECT max(left_s) FROM held) AS left_s, "
            f"{last} AS last"
        )
    lease = batch.lease_left if batch.leased else "NULL::float8"
    return (
        f"WITH {pick}, "
        f"gone AS (DELETE FROM {batch.table} d USING batch b WHERE d.org = $1 AND {joined} "
        f"RETURNING {lease} AS left_s) "
        "SELECT (SELECT count(*) FROM gone) AS n, (SELECT max(left_s) FROM gone) AS left_s, "
        f"{last} AS last"
    )


# `memory_deliveries.targets`' audit-row bit (`pg_memory.AUDIT_ROW`).
AUDIT_ROW = 4


async def delete_pg_batch(
    conn: Any, org: str, batch: Batch, after: Sequence[str] | None, limit: int
) -> tuple[int, float | None, list[str] | None]:
    """One batch of `org`'s rows in `batch`'s table on `conn`, inside the caller's
    transaction: the rows deleted, the largest lease a removed delivery had left (None for
    none), and the last key deleted, the next batch's `after` (None once none was)."""
    args: list[Any] = [org, limit, *(after or [])]
    if batch.table == "loom.memory_revisions":
        args.append(pg.insert_bound_s())
    row = await conn.fetchrow(_batch_sql(batch, after), *args)
    left = None if row["left_s"] is None else float(row["left_s"])
    last = None if row["last"] is None else [str(v) for v in row["last"]]
    return int(row["n"]), left, last


async def outbox_pending(org: str) -> int:
    """The audit rows of `org` its outbox may still publish: a parked row never does, and
    the count names it."""
    n: int = await pg.fetchval(
        f"SELECT count(*) FROM {PG_ORG_PUBLISHED} WHERE org = $1 AND due_at < 'infinity'", org
    )
    return n


async def pg_counts(org: str) -> dict[str, int]:
    """The rows `org` still holds in each batch table and the outbox; those with none left
    out."""
    tables = [b.table for b in PG_ORG_BATCHES] + [PG_ORG_PUBLISHED]
    sql = " UNION ALL ".join(
        f"SELECT '{t}' AS t, count(*) AS n FROM {t} WHERE org = $1" for t in tables
    )
    rows = await pg.fetch(sql, org)
    return {f"pg:{r['t']}": int(r["n"]) for r in rows if int(r["n"])}
