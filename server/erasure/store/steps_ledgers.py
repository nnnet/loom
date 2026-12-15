"""Erasure steps for the ledger, trace and queue tables: conversations, parked
context, session briefs, the idempotency cache, traces, events, tasks, agent
runs, the curation, consolidation and projection-failure ledgers, and the
learnings queue and its supporters."""

from __future__ import annotations

import asyncio
import logging
import time
from collections.abc import AsyncIterator, Sequence
from contextlib import asynccontextmanager
from datetime import datetime
from typing import Any
from uuid import UUID

from server.core import jobs, lease_writes, leases, pg, rmt_carry
from server.core.ch import class_timeout_s, sequential_reads, statement_timeout, write_limit_s
from server.core.ch_params import chunks
from server.core.datetimes import naive_utc_now_ms
from server.core.errors import BackendUnavailableError
from server.core.lease_writes import fenced
from server.core.repo_base import _CHClient, _default_client, query_all_sliced
from server.erasure.domain.scopes import ERASED
from server.erasure.store import mutations as erasure_mutations
from server.erasure.store.census import _count_deadline
from server.erasure.store.mutations import (
    count_then_mutate,
    delete_scoped,
    namespaces_of,
    ns_list_predicate,
)
from server.erasure.store.predicates import (
    CODE_CALLER,
    COPY_RULE_NS_EQ,
    CORRECTION_DECIDED,
    CORRECTION_IDS,
    CORRECTION_PEOPLE,
    DECISION_REVOKER,
    LABEL_ACTOR,
    MISS_ASKER,
    NS_EQ,
    NS_IN,
    ORPHAN_LEARNINGS,
    PAYLOAD_UID,
    RECEIPT_NS_BEFORE,
    RECEIPT_READER,
    RECEIPT_READER_UP_TO,
    REMINDER_ACCOUNTS,
    REPORT_FILED,
    REPORT_MAINTAINED,
    REPORT_REASON_BY,
    REPORT_TAKEN,
    REPORT_WRITER,
    STEWARD_OR_ACTOR,
    SUPPORTED_LEARNINGS,
    UID,
    label_actors,
    session_pred,
)
from server.erasure.store.steps_pg import delete_pg_idempotency
from server.identity.domain import transfer_jobs
from server.identity.domain.instance_map import DELETED_VERSION
from server.knowledge.domain.corrections import (
    writer_lease_name as correction_writer_lease_name,
)
from server.knowledge.domain.reports import writer_lease_name as report_writer_lease_name
from server.knowledge.domain.schema_checks import (
    writer_lease_name as schema_check_writer_lease_name,
)
from server.knowledge.domain.source_push import writer_lease_name as push_writer_lease_name
from server.knowledge.domain.suites import PG_TABLES
from server.observability import events_stream
from server.observability.budget_notifications import writer_lease_name
from server.settings import settings

log = logging.getLogger(__name__)


async def delete_source_push_by_namespace(
    org: str, namespace: str | Sequence[str], *, ch: _CHClient | None = None
) -> int:
    """Retirement fenced new setup; settle deletion of every sealed version."""
    total = 0
    for ns in namespaces_of(namespace):
        async with fenced(push_writer_lease_name(org, ns), ch=ch) as uncertain:
            uncertain(True)
            total += await delete_scoped(
                "loom.knowledge_source_push", org=org, scope_where=NS_EQ, params={"ns": ns}, ch=ch
            )
            uncertain(False)
    return total


# ---------------------------------------------------------------------------
# Steps for the ledger, trace and queue tables. Every `loom.*` table is a census row,
# a documented step-only table or a NO_MEMORY_CONTENT entry (the registry
# test holds schema.sql to the three lists). These steps reach the readable
# tables that fall outside both lists: raw conversation
# turns, parked context, search/exposure/code traces and the events stream
# they come from, the ingest drop ledger, code anchors, chunk-derived entity
# rows, agent runs, curation tables, the consolidation and
# projection-failure ledgers. The learnings queue and its supporters are
# census rows whose steps live here too. All are keyed on
# (org, namespace) and reach the user axis where the table carries one.
# ---------------------------------------------------------------------------

# Raw turns, their threads and their embeddings.
_CONVERSATION_TABLES = (
    "loom.conversations",
    "loom.conversation_threads",
    "loom.conversation_embeddings",
)


async def delete_conversations_by_namespace(
    org: str, namespace: str | Sequence[str], *, ch: _CHClient | None = None
) -> int:
    return await _delete_many(_CONVERSATION_TABLES, org, NS_EQ, {"ns": namespace}, ch)


async def delete_conversations_by_user(
    org: str, user_id: str, *, tombstoned_by: datetime | None = None, ch: _CHClient | None = None
) -> int:
    return await _delete_many(
        _CONVERSATION_TABLES, org, UID, {"uid": user_id}, ch, tombstoned_by=tombstoned_by
    )


async def delete_conversations_by_session(
    org: str, namespace: str, session_id: str, *, ch: _CHClient | None = None
) -> int:
    """One session's turns, thread and embeddings."""
    return await _delete_many(
        _CONVERSATION_TABLES,
        org,
        session_pred("thread_id"),
        {"ns": namespace, "sid": session_id},
        ch,
    )


async def delete_context_blobs_by_namespace(
    org: str, namespace: str | Sequence[str], *, ch: _CHClient | None = None
) -> int:
    """Parked context (context.offload): the caller's own text under its
    identity; expires on its own TTL otherwise."""
    return await delete_scoped(
        "loom.context_blobs", org=org, scope_where=NS_EQ, params={"ns": namespace}, ch=ch
    )


async def delete_context_blobs_by_user(
    org: str, user_id: str, *, tombstoned_by: datetime | None = None, ch: _CHClient | None = None
) -> int:
    return await delete_scoped(
        "loom.context_blobs",
        org=org,
        scope_where=UID,
        params={"uid": user_id},
        tombstoned_by=tombstoned_by,
        ch=ch,
    )


# A session brief condenses a session's work — its goal, decisions, errors
# and file paths — so it is memory content. The current
# revision (RMT) and the append-only history (MergeTree, filled by a view)
# both carry the user axis; erasure deletes both outright rather than
# tombstoning, because the history table has no tombstone to hide behind.
_SESSION_BRIEF_TABLES = ("loom.session_briefs", "loom.session_brief_revisions")


async def _session_briefs_scoped(
    org: str, scope_where: str, params: dict[str, Any], ch: _CHClient | None
) -> int:
    total = 0
    for table in _SESSION_BRIEF_TABLES:
        total += await delete_scoped(table, org=org, scope_where=scope_where, params=params, ch=ch)
    return total


async def delete_session_briefs_by_namespace(
    org: str, namespace: str | Sequence[str], *, ch: _CHClient | None = None
) -> int:
    return await _session_briefs_scoped(org, NS_EQ, {"ns": namespace}, ch)


async def delete_session_briefs_by_user(
    org: str, user_id: str, *, ch: _CHClient | None = None
) -> int:
    return await _session_briefs_scoped(org, UID, {"uid": user_id}, ch)


async def _delete_many(
    tables: Sequence[str],
    org: str,
    scope_where: str,
    params: dict[str, Any],
    ch: _CHClient | None,
    *,
    tombstoned_by: datetime | None = None,
) -> int:
    total = 0
    for table in tables:
        total += await delete_scoped(
            table,
            org=org,
            scope_where=scope_where,
            params=params,
            tombstoned_by=tombstoned_by,
            ch=ch,
        )
    return total


async def delete_idempotency_by_namespace(
    org: str, namespace: str | Sequence[str], *, ch: _CHClient | None = None
) -> int:
    """The org's cached replay bodies (loom.idempotency has no namespace
    column, see its census row), and its cached query vectors (`_drop_vectors`).
    Returns the replay bodies deleted; the vectors' count is logged. A row with
    org '' leaves by the table's TTL."""
    del namespace  # the rows carry no namespace; the scope is the org
    n = await delete_scoped("loom.idempotency", org=org, scope_where="1", params={}, ch=ch)
    n += await delete_pg_idempotency(org)
    await _drop_vectors(org, ch=ch)
    return n


async def drop_instance_transfers(
    org: str, scope: str | Sequence[str], *, ch: _CHClient | None = None
) -> int:
    """Every instance transfer that names the org, whatever the scope: a bundle is one tar
    of many namespaces' and users' rows, none of which can be taken out of it, and an
    import's map and plan name its subjects, so any erasure in the org ends the transfer
    whole. Its parts are deleted, and its ledger row is left as `instance.transfer.delete`
    leaves it: `deleted`, at the version no later write replaces (a run still under way
    ends without an outcome), with no map, result or error, and no older version. The rows
    naming the transfers' orgs, which the census counts, go last: a step cut off part way
    finds the transfers again. A transfer's ledger row is written before its org rows, and
    the statements name the transfers read here as parameters (a mutation with a subquery
    is refused on a replicated table), so a transfer named after the read keeps its org
    row and fails the census. Every read is sequential: the rows were written on any
    replica. Under the Postgres authority a transfer kept as a job is cancelled first, its
    token raised so its run writes nothing more, and the step waits out that run's lease
    before it deletes the parts, then deletes the job before the org rows. Returns the org
    rows deleted."""
    del scope  # a bundle is dropped whole
    ch = ch or _default_client()
    total = 0
    with sequential_reads():
        found = await ch.query_all(
            "SELECT DISTINCT transfer_id FROM loom.instance_transfer_orgs WHERE org = {org:String}",
            params={"org": org},
        )
        for ids in chunks(sorted(str(r["transfer_id"]) for r in found)):
            params = {"ids": ids, "deleted": DELETED_VERSION}
            named = "transfer_id IN {ids:Array(String)}"
            job_ids = [UUID(t) for t in ids] if pg.enabled() else []
            if job_ids:
                await pg.wait_out(
                    await jobs.fence_ids(transfer_jobs.ORG, transfer_jobs.KIND, job_ids)
                )
            await count_then_mutate(
                "loom.instance_transfer_parts",
                count_where=named,
                mutation="DELETE",
                mutation_where=named,
                params=params,
                final=False,
                ch=ch,
            )
            await ch.execute(
                "INSERT INTO loom.instance_transfers SELECT * REPLACE ("
                "{deleted:UInt64} AS version, 'deleted' AS status, '' AS map_yaml, "
                "'' AS result, '' AS error) FROM (SELECT * FROM loom.instance_transfers FINAL "
                "WHERE id IN {ids:Array(String)})",
                params=params,
            )
            # The org rows are the only way back to a transfer: keep them until every
            # transfer reads as deleted.
            live = await ch.query_one(
                "SELECT count() AS n FROM loom.instance_transfers FINAL "
                "WHERE id IN {ids:Array(String)} AND status != 'deleted'",
                params=params,
            )
            if live and live["n"]:
                raise BackendUnavailableError(
                    f"{live['n']} instance transfers are not deleted yet; retry erasure"
                )
            older = "id IN {ids:Array(String)} AND version < {deleted:UInt64}"
            await count_then_mutate(
                "loom.instance_transfers",
                count_where=older,
                mutation="DELETE",
                mutation_where=older,
                params=params,
                final=False,
                ch=ch,
            )
            if job_ids:
                await jobs.delete_ids(transfer_jobs.ORG, transfer_jobs.KIND, job_ids)
            total += await delete_scoped(
                "loom.instance_transfer_orgs",
                org=org,
                scope_where=named,
                params=params,
                ch=ch,
            )
    return total


async def delete_idempotency_by_user(org: str, user_id: str, *, ch: _CHClient | None = None) -> int:
    """Every cached replay body in the user's org, not only the rows whose
    stamped subject is `user_id`: a replay a service account stored while
    acting for the user quotes the user's text under the account's subject,
    and nothing on the row names the user; and the org's cached query vectors,
    which name no user either (`_drop_vectors`). Returns the replay bodies
    deleted; the vectors' count is logged. Fail closed; the cost is cache misses."""
    del user_id  # no row column names the end user; the scope is the org
    n = await delete_scoped("loom.idempotency", org=org, scope_where="1", params={}, ch=ch)
    n += await delete_pg_idempotency(org)
    await _drop_vectors(org, ch=ch)
    return n


async def _drop_vectors(org: str, *, ch: _CHClient | None) -> None:
    """The org's cached query vectors, beside its replay bodies: an uncounted
    table, so its count goes to the log rather than the step's."""
    n = await delete_embedding_cache_for_org(org, ch=ch)
    log.info("erasure: %d cached query vectors of org %s deleted", n, org)


# Telemetry that quotes the subject: the search trace keeps the query text and
# the served keys, the exposure ledger the served keys per actor, the code
# trace the query and the served paths, and `loom.events` is the stream every
# one of them is projected from — its `payload` carries the same text for its
# 30-day TTL. MergeTree, no soft-delete → ALTER DELETE.
async def delete_search_trace_log_by_namespace(
    org: str, namespace: str | Sequence[str], *, ch: _CHClient | None = None
) -> int:
    return await delete_scoped(
        "loom.search_trace_log", org=org, scope_where=NS_EQ, params={"ns": namespace}, ch=ch
    )


async def delete_memory_exposures_by_namespace(
    org: str, namespace: str | Sequence[str], *, ch: _CHClient | None = None
) -> int:
    return await delete_scoped(
        "loom.memory_exposures", org=org, scope_where=NS_EQ, params={"ns": namespace}, ch=ch
    )


async def delete_memory_exposures_by_user(
    org: str, user_id: str, *, ch: _CHClient | None = None
) -> int:
    return await delete_scoped(
        "loom.memory_exposures", org=org, scope_where=UID, params={"uid": user_id}, ch=ch
    )


# Read receipts: which revision of which item a read's answer carried, and who read it.
# A namespace's go with the namespace that holds the items; a user's are the reads the
# user made. Both deletes are lightweight in every mode: a namespace's or a reader's rows
# sit in every monthly part, so a mutation would rewrite the whole table. The saga runs
# both steps unbounded; a re-verify of a completed erasure runs them bounded, so a receipt
# written after the erasure stays, and its count reads the same predicate.
def _namespace_receipts(
    namespace: str | Sequence[str], before: datetime | None
) -> tuple[str, dict[str, Any]]:
    """A namespace's receipts: all of them, or those stamped before `before`."""
    if before is None:
        return NS_EQ, {"ns": namespace}
    return RECEIPT_NS_BEFORE, {"ns": namespace, "verified_at": before}


def _reader_receipts(spellings: Sequence[str], up_to_recorded: bool) -> tuple[str, dict[str, Any]]:
    """A reader's receipts: all of them, or those stamped up to the second the erasure was
    recorded in (`recorded_at`, as the census binds it)."""
    params: dict[str, Any] = {"spellings": list(spellings)}
    if not up_to_recorded:
        return RECEIPT_READER, params
    return RECEIPT_READER_UP_TO, {**params, "recorded_at": erasure_mutations.recorded_at()}


async def delete_read_receipts_by_namespace(
    org: str,
    namespace: str | Sequence[str],
    *,
    before: datetime | None = None,
    ch: _CHClient | None = None,
) -> int:
    where, params = _namespace_receipts(namespace, before)
    return await delete_scoped(
        "loom.read_receipts", org=org, scope_where=where, params=params, ch=ch
    )


async def delete_read_receipts_by_user(
    org: str,
    spellings: Sequence[str],
    *,
    up_to_recorded: bool = False,
    ch: _CHClient | None = None,
) -> int:
    """The receipts of reads made under any of `spellings`, the user's id and its other
    spellings; with `up_to_recorded`, only those a census counts: up to `recorded_at()`,
    which the caller binds (`recorded_scope`). Outside one that is the present second, and
    the step deletes every receipt of the reader."""
    where, params = _reader_receipts(spellings, up_to_recorded)
    # The sort key does not order a reader's rows, so the step's count reads every receipt
    # of the org: it takes the DDL class's deadline, as the delete after it does, where
    # the read deadline would fail the step on a large org. With `ch_timeout_ddl_s` 0 the
    # scope sets nothing and the read deadline stands.
    with statement_timeout(class_timeout_s("ddl")):
        return await delete_scoped(
            "loom.read_receipts", org=org, scope_where=where, params=params, ch=ch
        )


async def count_late_read_receipts(
    org: str,
    scope_type: str,
    scope_value: str | Sequence[str],
    *,
    spellings: Sequence[str],
    verified_at: datetime,
    ch: _CHClient | None = None,
) -> int:
    """The receipts of a completed erasure's scope that its bounded step deletes. A
    namespace's count stops before `verified_at`. A user's reads `spellings` and stops at
    `recorded_at()`, which the caller binds (`recorded_scope`)."""
    if scope_type == "namespace":
        where, params = _namespace_receipts(scope_value, verified_at)
        if not isinstance(scope_value, str):  # as the step's own count rewrites it
            where = ns_list_predicate(where)
            params["ns"] = [str(x) for x in scope_value]
    else:
        where, params = _reader_receipts(spellings, up_to_recorded=True)
    with _count_deadline(scope_type):
        row = await (ch or _default_client()).query_one(
            f"SELECT count() AS n FROM loom.read_receipts WHERE org = {{org:String}} AND {where}",
            params={"org": org, **params},
        )
    return int((row or {}).get("n") or 0)


# The usage ledger: counts by memory id and, on an agent's label, the run id and the
# principal that posted it. A namespace's events go with it; a user's labels keep their
# counts, which the totals already summed, and lose the principal, and the run id when
# they have one.
async def delete_usage_events_by_namespace(
    org: str, namespace: str | Sequence[str], *, ch: _CHClient | None = None
) -> int:
    return await delete_scoped(
        "loom.memory_usage_events", org=org, scope_where=NS_EQ, params={"ns": namespace}, ch=ch
    )


USAGE_LABEL_SCRUB = f"UPDATE actor = '{ERASED}', run_id = if(run_id = '', '', '{ERASED}')"


async def usage_label_namespaces(
    org: str, spellings: Sequence[str], *, ch: _CHClient | None = None
) -> list[str]:
    """The namespaces holding a label the user posted under any of their spellings, read
    in sequence: a replica behind the latest label would leave its namespace unclaimed."""
    with sequential_reads():
        rows = await (ch or _default_client()).query_all(
            "SELECT DISTINCT namespace FROM loom.memory_usage_events "
            f"WHERE org = {{org:String}} AND {LABEL_ACTOR}",
            params={"org": org, "label_actors": label_actors(spellings)},
        )
    return [str(r["namespace"]) for r in rows]


async def scrub_usage_labels_by_user(
    org: str,
    spellings: Sequence[str],
    namespaces: Sequence[str],
    *,
    ch: _CHClient | None = None,
) -> int:
    """The labels the user posted under any of their spellings (`LABEL_ACTOR`) in the
    namespaces given, the ones whose credit-retraction claims the step holds."""
    where = f"org = {{org:String}} AND {NS_EQ} AND {LABEL_ACTOR}"
    return await erasure_mutations.count_then_mutate(
        "loom.memory_usage_events",
        count_where=where,
        mutation=USAGE_LABEL_SCRUB,
        mutation_where=where,
        # Sorted: the mutation's tag hashes the values bound, so a rerun over the same
        # namespaces in another order finds its own pending mutation.
        params={"org": org, "ns": sorted(set(namespaces)), "label_actors": label_actors(spellings)},
        final=False,
        ch=ch,
    )


# A code call's trace and outcome rows, and a code hook's events. The two MergeTree tables
# take `ALTER TABLE … DELETE`; the events, a wide ReplacingMergeTree with no projection,
# a lightweight `DELETE FROM` (`LIGHTWEIGHT_PURGE_TABLES`).
_CODE_TRACE_TABLES = (
    "loom.code_search_trace",
    "loom.code_search_outcome",
    "loom.code_hook_events",
)


async def delete_code_search_trace_by_namespace(
    org: str, namespace: str | Sequence[str], *, ch: _CHClient | None = None
) -> int:
    return await _delete_many(_CODE_TRACE_TABLES, org, NS_EQ, {"ns": namespace}, ch)


async def delete_code_search_trace_by_user(
    org: str, user_id: str, spellings: Sequence[str], *, ch: _CHClient | None = None
) -> int:
    """The user's code traces, outcome rows and hook events: those filed under the user id
    and those made with a token of any of the user's spellings (`CODE_CALLER`)."""
    params = {"uid": user_id, "label_actors": label_actors(spellings)}
    return await _delete_many(_CODE_TRACE_TABLES, org, CODE_CALLER, params, ch)


# Knowledge gaps: a miss keeps the asker and the normalised query; a gap keeps counts.
# Plain MergeTrees, no soft-delete → ALTER DELETE.


async def delete_search_misses_by_user(
    org: str, spellings: Sequence[str], *, ch: _CHClient | None = None
) -> int:
    """The misses asked under any of `spellings`, the user's id and its other spellings."""
    return await delete_scoped(
        "loom.search_misses",
        org=org,
        scope_where=MISS_ASKER,
        params={"spellings": list(spellings)},
        ch=ch,
    )


async def delete_search_misses_by_namespace(
    org: str, namespace: str | Sequence[str], *, ch: _CHClient | None = None
) -> int:
    return await delete_scoped(
        "loom.search_misses", org=org, scope_where=NS_EQ, params={"ns": namespace}, ch=ch
    )


async def delete_knowledge_gaps_by_user(
    org: str, spellings: Sequence[str], *, ch: _CHClient | None = None
) -> int:
    """The gap builds of every namespace the user has misses in: a gap keeps counts,
    never who asked, so the user's are not told apart from the others there. Runs inside
    `search_misses.delete`, before it removes the misses this reads; the next pass
    rebuilds the namespaces without them."""
    client = ch or _default_client()
    rows = await client.query_all(
        f"SELECT DISTINCT namespace FROM loom.search_misses "
        f"WHERE org = {{org:String}} AND {MISS_ASKER}",
        params={"org": org, "spellings": list(spellings)},
    )
    # Sorted, as the label scrub's: a rerun's tag then matches its own pending mutation.
    namespaces = sorted({str(r["namespace"]) for r in rows})
    if not namespaces:
        return 0
    return await delete_scoped(
        "loom.knowledge_gaps", org=org, scope_where=NS_IN, params={"ns": namespaces}, ch=ch
    )


# Knowledge reports: the reporter's words, and what a maintainer wrote on them. Each
# column is cleared only where it names the user; every assignment reads the old row. A
# resolution the server checked stays: a target's revision number, and a reference with
# the revision read at it. A reference is an address, as `target_key` is: it holds none of
# the item's text and stays when the item it names is deleted or erased. Only a resolution
# with no target and no kind is a maintainer's words.
_REPORT_SCRUB = (
    f"UPDATE assignee = if({REPORT_TAKEN}, '', assignee),"
    f" reason = if({REPORT_REASON_BY}, '', reason),"
    " resolution_revision = if("
    f"target_kind = '' AND resolution_kind = '' AND {REPORT_REASON_BY}, '', resolution_revision),"
    f" reason_by = if({REPORT_REASON_BY}, '', reason_by),"
    f" actor = if({REPORT_WRITER}, '', actor),"
    f" written_by = if({REPORT_WRITER}, '', written_by)"
)


async def delete_knowledge_reports_by_user(
    org: str, spellings: Sequence[str], *, ch: _CHClient | None = None
) -> int:
    """Every version of the reports the user filed. On a report the user maintained, every
    version loses the user's name as assignee or writer and the reason they gave; the
    reporter's words stay. Runs inside the reports' write fence, after any write in flight,
    and counts in sequence: a replica behind an acknowledged report counts none."""
    params = {"spellings": list(spellings)}
    where = f"org = {{org:String}} AND {REPORT_MAINTAINED}"
    async with lease_writes.fenced(report_writer_lease_name(org), ch=ch) as uncertain:
        uncertain(True)
        with sequential_reads():
            n = await delete_scoped(
                "loom.knowledge_reports", org=org, scope_where=REPORT_FILED, params=params, ch=ch
            )
            n += await count_then_mutate(
                "loom.knowledge_reports",
                count_where=where,
                mutation=_REPORT_SCRUB,
                mutation_where=where,
                params={"org": org, **params},
                final=False,
                ch=ch,
            )
        uncertain(False)
        return n


async def delete_knowledge_reports_by_namespace(
    org: str, namespace: str | Sequence[str], *, ch: _CHClient | None = None
) -> int:
    """Runs inside the reports' write fence, after any write in flight, and counts in
    sequence, as the user step does."""
    async with lease_writes.fenced(report_writer_lease_name(org), ch=ch) as uncertain:
        uncertain(True)
        with sequential_reads():
            n = await delete_scoped(
                "loom.knowledge_reports",
                org=org,
                scope_where=NS_EQ,
                params={"ns": namespace},
                ch=ch,
            )
        uncertain(False)
        return n


# Corrections: on a row the user decided, the decision loses the user's name and words.
# Every assignment reads the old row. A cancelled correction's `reason` is its canceller's
# words; a closed one's is its opener's, who is in `people`, and stays.
_CORRECTION_SCRUB = (
    f"UPDATE decision_reason = if({CORRECTION_DECIDED}, '', decision_reason),"
    f" reason = if({CORRECTION_DECIDED} AND state = 'cancelled', '', reason),"
    f" actor = if({CORRECTION_DECIDED}, '', actor),"
    f" decided_by = if({CORRECTION_DECIDED}, '', decided_by)"
)


async def delete_corrections_by_user(
    org: str, spellings: Sequence[str], *, ch: _CHClient | None = None
) -> int:
    """Every version of the corrections that rest on the user in any version: opened by
    them, on a report they filed or a row stored for them, or under their user id. A
    stage adds the people of the records it read, so a version stored before it names
    none of them: the corrections are read first and deleted by id, never by the names
    on each version. On a correction the user only decided, every version loses their
    name and their words; the rest stays. Runs inside the corrections' write fence,
    after any write in flight, and reads in sequence: a replica behind an acknowledged
    correction finds none."""
    client = ch or _default_client()
    params = {"spellings": list(spellings)}
    where = f"org = {{org:String}} AND {CORRECTION_DECIDED}"
    async with lease_writes.fenced(correction_writer_lease_name(org), ch=ch) as uncertain:
        uncertain(True)
        with sequential_reads():
            resting = await client.query_all(
                "SELECT DISTINCT namespace, correction_id FROM loom.corrections"
                f" WHERE org = {{org:String}} AND {CORRECTION_PEOPLE}",
                params={"org": org, **params},
            )
            # Sorted: the mutation's tag hashes the values bound, so a rerun over the
            # same corrections matches its own pending mutation.
            ids = sorted((str(r["namespace"]), str(r["correction_id"])) for r in resting)
            n = 0
            for pairs in chunks(ids):
                # The ids are bound: a mutation takes no subquery.
                n += await delete_scoped(
                    "loom.corrections",
                    org=org,
                    scope_where=CORRECTION_IDS,
                    params={"pairs": pairs},
                    ch=ch,
                )
            n += await count_then_mutate(
                "loom.corrections",
                count_where=where,
                mutation=_CORRECTION_SCRUB,
                mutation_where=where,
                params={"org": org, **params},
                final=False,
                ch=ch,
            )
        uncertain(False)
        return n


async def delete_corrections_by_namespace(
    org: str, namespace: str | Sequence[str], *, ch: _CHClient | None = None
) -> int:
    """Runs inside the corrections' write fence, after any write in flight, and counts in
    sequence, as the user step does."""
    async with lease_writes.fenced(correction_writer_lease_name(org), ch=ch) as uncertain:
        uncertain(True)
        with sequential_reads():
            n = await delete_scoped(
                "loom.corrections", org=org, scope_where=NS_EQ, params={"ns": namespace}, ch=ch
            )
        uncertain(False)
        return n


async def delete_knowledge_gaps_by_namespace(
    org: str, namespace: str | Sequence[str], *, ch: _CHClient | None = None
) -> int:
    return await delete_scoped(
        "loom.knowledge_gaps", org=org, scope_where=NS_EQ, params={"ns": namespace}, ch=ch
    )


async def _delete_events(
    org: str, scope_where: str, params: dict[str, Any], ch: _CHClient | None
) -> int:
    # A timer may have popped a batch already: wait for its insert before counting.
    await asyncio.wait_for(
        events_stream.flush_now(), timeout=settings.erasure_event_drain_timeout_s
    )
    return await delete_scoped(
        "loom.events", org=org, scope_where=scope_where, params=params, ch=ch
    )


async def delete_events_by_namespace(
    org: str, namespace: str | Sequence[str], *, ch: _CHClient | None = None
) -> int:
    return await _delete_events(org, NS_EQ, {"ns": namespace}, ch)


async def delete_events_by_user(org: str, user_id: str, *, ch: _CHClient | None = None) -> int:
    return await _delete_events(org, UID, {"uid": user_id}, ch)


async def delete_source_listings_by_namespace(
    org: str, namespace: str | Sequence[str], *, ch: _CHClient | None = None
) -> int:
    """When each mirrored source last listed (names and times); `namespace` is the
    mirror, which a scope holding it erases."""
    return await delete_scoped(
        "loom.knowledge_source_listings",
        org=org,
        scope_where=NS_EQ,
        params={"ns": namespace},
        ch=ch,
    )


async def delete_query_history_by_namespace(
    org: str, namespace: str | Sequence[str], *, ch: _CHClient | None = None
) -> int:
    """Remove credentials that would keep drafting into an erased namespace."""
    async with lease_writes.fenced(f"query_history.writer/{org}", ch=ch) as uncertain:
        uncertain(True)
        count = await delete_scoped(
            "loom.query_history_sources",
            org=org,
            scope_where=NS_EQ,
            params={"ns": namespace},
            ch=ch,
        )
        uncertain(False)
        return count


_COPY_RULE_TABLES = ("loom.memory_copy_rule_runs", "loom.memory_copy_rules")


async def delete_copy_rules_by_namespace(
    org: str, namespace: str | Sequence[str], *, ch: _CHClient | None = None
) -> int:
    """Every copy rule stored in the namespace or reading from it, tombstones included:
    names, typed conditions and the owner's subject. Before them, the last unattended
    run of each such rule, a deleted rule's included: times, counts and codes. The run
    rows go first: a step that stops between the two leaves rules to delete, never a
    run row whose rule is gone."""
    return await _delete_many(_COPY_RULE_TABLES, org, COPY_RULE_NS_EQ, {"ns": namespace}, ch)


async def delete_group_members_by_namespace(
    org: str, namespace: str | Sequence[str], *, ch: _CHClient | None = None
) -> int:
    """A mirror's source-scoped membership snapshots leave with the namespace."""
    return await delete_scoped(
        "loom.knowledge_group_members",
        org=org,
        scope_where=NS_EQ,
        params={"ns": namespace},
        ch=ch,
    )


async def delete_index_state_by_namespace(
    org: str,
    namespace: str | Sequence[str],
    *,
    table: str = "loom.chunk_vector_state",
    ch: _CHClient | None = None,
) -> int:
    """The state of the namespace's vector index in `table` (the document index's, or
    `loom.memory_vector_state`): its method, its reset and purge requests, its size and
    its build row (names, a method word, counters and a cursor that is a copy of a
    source key). A lightweight delete: the rows leave every read at once, so no process
    reads the method of an erased namespace after the step."""
    ch = ch or _default_client()
    one = isinstance(namespace, str)
    where = "org = {org:String} AND " + (NS_EQ if one else NS_IN)
    params = {"org": org, "ns": namespace if one else namespaces_of(namespace)}
    row = await ch.query_one(f"SELECT count() AS n FROM {table} WHERE {where}", params=params)
    n = int(row["n"]) if row else 0
    if n:
        await erasure_mutations.run_lightweight_delete(table, where=where, params=params, ch=ch)
    return n


async def delete_index_build_row(
    org: str,
    namespace: str,
    *,
    table: str = "loom.chunk_vector_state",
    ch: _CHClient | None = None,
) -> None:
    """The namespace's `build` row alone in `table` (a status word, counters and a
    cursor that is a copy of a source key). The slot is in the predicate, so a `method`
    or a `reset` row written while the delete runs stays."""
    await erasure_mutations.run_lightweight_delete(
        table,
        where="org = {org:String} AND namespace = {ns:String} AND slot = 'build'",
        params={"org": org, "ns": namespace},
        ch=ch,
    )


async def delete_memory_drops_by_namespace(
    org: str, namespace: str | Sequence[str], *, ch: _CHClient | None = None
) -> int:
    """The ingest drop ledger names the dropped item (a key or a field);
    30-day TTL, no soft-delete."""
    return await delete_scoped(
        "loom.memory_drops", org=org, scope_where=NS_EQ, params={"ns": namespace}, ch=ch
    )


async def delete_namespace_guides_by_namespace(
    org: str, namespace: str | Sequence[str], *, ch: _CHClient | None = None
) -> int:
    """Every revision of the namespace's guide: text its writers wrote about it."""
    return await delete_scoped(
        "loom.namespace_guides", org=org, scope_where=NS_EQ, params={"ns": namespace}, ch=ch
    )


async def delete_stewardship_by_namespace(
    org: str, namespace: str | Sequence[str], *, ch: _CHClient | None = None
) -> int:
    """Every assignment and review of the namespace's items, and its fallback steward."""
    return await delete_scoped(
        "loom.stewardship_events", org=org, scope_where=NS_EQ, params={"ns": namespace}, ch=ch
    )


# The user leaves the rows that name them; the rows stay. A blank steward reads
# `unassigned` and the item falls to the namespace's fallback steward; `actor` takes the
# sentinel, so a row whose principal was erased is told from one that had none.
STEWARDSHIP_SCRUB = (
    "UPDATE steward = if(has({spellings:Array(String)}, steward), '', steward), "
    f"actor = if({LABEL_ACTOR}, '{ERASED}', actor)"
)


async def scrub_stewardship_by_user(
    org: str, spellings: Sequence[str], *, ch: _CHClient | None = None
) -> int:
    """The stewardship rows that name the user under any of their spellings, as the
    steward or as the principal that assigned or reviewed (`STEWARD_OR_ACTOR`), in every
    namespace of the org."""
    where = f"org = {{org:String}} AND {STEWARD_OR_ACTOR}"
    return await erasure_mutations.count_then_mutate(
        "loom.stewardship_events",
        count_where=where,
        mutation=STEWARDSHIP_SCRUB,
        mutation_where=where,
        # Sorted, as the label scrub's: a rerun's tag then matches its own pending mutation.
        params={
            "org": org,
            "spellings": sorted(set(spellings)),
            "label_actors": label_actors(spellings),
        },
        final=False,
        ch=ch,
    )


async def delete_schema_checks_by_namespace(
    org: str, namespace: str | Sequence[str], *, ch: _CHClient | None = None
) -> int:
    """Every definition, detach and result of the namespace's schema checks, under the
    lease their writes take, and counts in sequence: a replica behind an acknowledged
    row counts none."""
    async with lease_writes.fenced(schema_check_writer_lease_name(org), ch=ch) as uncertain:
        uncertain(True)
        with sequential_reads():
            count = await delete_scoped(
                "loom.knowledge_schema_checks",
                org=org,
                scope_where=NS_EQ,
                params={"ns": namespace},
                ch=ch,
            )
        uncertain(False)
        return count


# The user leaves the rows they wrote; the rows stay. `actor` takes the sentinel, so a
# definition whose author was erased is told from one that had none.
SCHEMA_CHECKS_SCRUB = f"UPDATE actor = if({LABEL_ACTOR}, '{ERASED}', actor)"


async def scrub_schema_checks_by_user(
    org: str, spellings: Sequence[str], *, ch: _CHClient | None = None
) -> int:
    """The schema-check rows the user wrote under any of their spellings
    (`LABEL_ACTOR`), in every namespace of the org, under the lease their writes take,
    and counts in sequence: a replica behind an acknowledged row counts none."""
    where = f"org = {{org:String}} AND {LABEL_ACTOR}"
    async with lease_writes.fenced(schema_check_writer_lease_name(org), ch=ch) as uncertain:
        uncertain(True)
        with sequential_reads():
            count = await erasure_mutations.count_then_mutate(
                "loom.knowledge_schema_checks",
                count_where=where,
                mutation=SCHEMA_CHECKS_SCRUB,
                mutation_where=where,
                params={"org": org, "label_actors": label_actors(spellings)},
                final=False,
                ch=ch,
            )
        uncertain(False)
        return count


# The user leaves the identity decisions they made or revoked; every decision stays as it
# is in force. Each principal takes the sentinel and its words are emptied. A mutation
# reads every assignment from the row before it, so `reason` is tested on the actor it
# had; no assignment touches `version` or `revoked_at`, which decide what is in force.
ENTITY_DECISIONS_SCRUB = (
    f"UPDATE reason = if({LABEL_ACTOR}, '', reason), "
    f"actor = if({LABEL_ACTOR}, '{ERASED}', actor), "
    f"revoke_reason = if({DECISION_REVOKER}, '', revoke_reason), "
    f"revoked_by = if({DECISION_REVOKER}, '{ERASED}', revoked_by)"
)


async def scrub_entity_decisions_by_user(
    org: str, spellings: Sequence[str], *, ch: _CHClient | None = None
) -> int:
    """Every version of the identity decisions the user made or revoked under any of
    their spellings, in every namespace of the org: rewritten in place, so a revoke the
    user made stays the newest version and an erased admin's `different` still binds."""
    where = f"org = {{org:String}} AND ({LABEL_ACTOR} OR {DECISION_REVOKER})"
    return await erasure_mutations.count_then_mutate(
        "loom.entity_decisions",
        count_where=where,
        mutation=ENTITY_DECISIONS_SCRUB,
        mutation_where=where,
        params={"org": org, "label_actors": label_actors(spellings)},
        final=False,
        ch=ch,
    )


async def delete_skills_by_namespace(
    org: str, namespace: str | Sequence[str], *, ch: _CHClient | None = None
) -> int:
    """Every act on every skill of the namespace: the text of each revision, and the
    notes and names its writers and reviewers left."""
    return await delete_scoped(
        "loom.skills", org=org, scope_where=NS_EQ, params={"ns": namespace}, ch=ch
    )


# Each ClickHouse suite table and the Postgres table that holds its rows under the
# Postgres authority.
_SUITE_TABLES = tuple(PG_TABLES.items())


async def delete_knowledge_suites_by_namespace(
    org: str, namespace: str | Sequence[str], *, ch: _CHClient | None = None
) -> int:
    """Erase the namespace's regression suites: every revision, with the cases and
    answers its administrators wrote, every result set recorded for them and every draft
    case filed for them, dismissed ones included. Mutations, whose rewrite costs each
    table's size: a suite is a few rows, a result set is one row a run, and a draft is
    one row and one more when dismissed. Under the Postgres authority, Postgres's rows
    too, under the namespaces' suite locks (`_erase_suites_locked`)."""
    names = sorted({namespace} if isinstance(namespace, str) else set(namespace))
    # A name Postgres cannot store has no Postgres row.
    storable = (
        [] if not pg.enabled() or pg.unstorable(org) else [n for n in names if not pg.unstorable(n)]
    )
    total = 0
    if rest := [n for n in names if n not in storable]:
        # With none storable, `namespace` as given: the ClickHouse authority's statements.
        ns = rest if storable else namespace
        for table, _ in _SUITE_TABLES:
            total += await delete_scoped(
                table, org=org, scope_where=NS_EQ, params={"ns": ns}, ch=ch
            )
    if not storable:
        return total
    return total + await _erase_suites_locked(org, storable, ch)


async def _erase_suites_locked(org: str, names: list[str], ch: _CHClient | None) -> int:
    """Under the namespaces' suite locks, the three tables' ClickHouse rows (those a
    ClickHouse-only deployment wrote before the copy into Postgres), then their Postgres
    rows, committed. The boot's copy reads and inserts a page under the same lock, so it
    never brings back a row this deleted."""
    # The saga's reserved long session: no statement timeout. The transaction sends
    # nothing to Postgres while the three ClickHouse deletes wait for their mutations,
    # one after another, so its idle timeout covers all three waits.
    idle_ms = int((len(_SUITE_TABLES) * erasure_mutations.scoped_delete_bound_s() + 10) * 1000)
    async with pg.dedicated(session_class="long") as conn, conn.transaction():
        await conn.execute(f"SET LOCAL idle_in_transaction_session_timeout = {idle_ms}")
        await pg.lock_suites(conn, org, names, exclusive=True)
        total = 0
        with statement_timeout(write_limit_s()):
            for ch_table, _ in _SUITE_TABLES:
                total += await delete_scoped(
                    ch_table, org=org, scope_where=NS_EQ, params={"ns": names}, ch=ch
                )
        for _, pg_table in _SUITE_TABLES:
            status = await conn.execute(
                f"DELETE FROM {pg_table} WHERE org = $1 AND namespace = ANY($2::text[])",
                org,
                names,
            )
            total += int(status.split()[-1])
    return total


async def delete_delete_version_checks_by_namespace(
    org: str, namespace: str | Sequence[str], *, ch: _CHClient | None = None
) -> int:
    """memory.delete_version's owed checks name a row's identity and key; 30-day TTL."""
    return await delete_scoped(
        "loom.delete_version_checks",
        org=org,
        scope_where=NS_EQ,
        params={"ns": namespace},
        ch=ch,
    )


async def delete_delete_version_checks_by_user(
    org: str, user_id: str, *, ch: _CHClient | None = None
) -> int:
    return await delete_scoped(
        "loom.delete_version_checks", org=org, scope_where=UID, params={"uid": user_id}, ch=ch
    )


async def delete_memory_webhook_outbox_by_namespace(
    org: str, namespace: str | Sequence[str], *, ch: _CHClient | None = None
) -> int:
    """Memory webhook events name a row's identity, key and id; 3-day TTL. Their
    attempt rows hold only event ids and counters and are left to expire."""
    return await delete_scoped(
        "loom.memory_webhook_outbox", org=org, scope_where=NS_EQ, params={"ns": namespace}, ch=ch
    )


async def delete_memory_webhook_outbox_by_user(
    org: str, user_id: str, *, ch: _CHClient | None = None
) -> int:
    return await delete_scoped(
        "loom.memory_webhook_outbox", org=org, scope_where=UID, params={"uid": user_id}, ch=ch
    )


_TASK_TABLES = ("loom.tasks", "loom.task_events")


@asynccontextmanager
async def _tasks_writer_lease(org: str, ch: _CHClient | None) -> AsyncIterator[None]:
    """The lease Loom's own task writers fence their rows with, held for one erasure
    step: the org's budget-warning writer (`loom.task_events`) and the reminder's post
    and cancel (`loom.tasks` and its events). A write of theirs in flight would land
    behind the step's mutation. A caller's task write does not take it. Not held: the
    step is retried."""
    async with leases.holding(
        writer_lease_name(org),
        ttl_s=lease_writes.lease_ttl_s(rmt_carry.send_bound_s()),
        wait_s=30,
        ch=ch,
    ) as held:
        if not held:
            raise BackendUnavailableError("Loom's task writes have not settled; retry erasure")
        yield


async def delete_task_events_by_user(org: str, user_id: str, *, ch: _CHClient | None = None) -> int:
    async with _tasks_writer_lease(org, ch):
        return await delete_scoped(
            "loom.task_events", org=org, scope_where=UID, params={"uid": user_id}, ch=ch
        )


async def delete_tasks_by_namespace(
    org: str, namespace: str | Sequence[str], *, ch: _CHClient | None = None
) -> int:
    """Task briefs, notes and outcomes quote code and issue text.
    Both tables key on the inbox's owner namespace."""
    async with _tasks_writer_lease(org, ch):
        return await _delete_many(_TASK_TABLES, org, NS_EQ, {"ns": namespace}, ch)


async def delete_reminder_tasks_by_user(
    org: str, spellings: Sequence[str], *, ch: _CHClient | None = None
) -> int:
    """Every row version of every reminder task whose brief names the user under any of
    their spellings (`REMINDER_ACCOUNTS`), in every namespace of the org: one mutation by
    predicate, under the lease `delete_tasks_by_namespace` holds. A reminder's events
    stay: they hold no brief."""
    async with _tasks_writer_lease(org, ch):
        return await delete_scoped(
            "loom.tasks",
            org=org,
            scope_where=REMINDER_ACCOUNTS,
            # Sorted, as the label scrub's: a rerun's tag then matches its own pending
            # mutation.
            params={"spellings": sorted(set(spellings))},
            ch=ch,
        )


_LEARNINGS_TABLES = ("loom.learnings_supporters", "loom.learnings_queue")


async def delete_learnings_queue_by_namespace(
    org: str, namespace: str | Sequence[str], *, ch: _CHClient | None = None
) -> int:
    """Promotion candidates quote the proposed value; their supporters name users."""
    async with lease_writes.fenced(f"definition.writer/{org}", ch=ch) as uncertain:
        uncertain(True)
        count = await _delete_many(_LEARNINGS_TABLES, org, NS_EQ, {"ns": namespace}, ch)
        uncertain(False)
        return count


async def delete_learnings_queue_by_user(
    org: str, user_id: str, *, ch: _CHClient | None = None
) -> int:
    """The user's supporter rows, which hold every word of theirs the learnings queue
    keeps; then the candidates left without what they rest on
    (`predicates.ORPHAN_LEARNINGS`): a bot rule with no supporter, and a curator's
    draft that answers a missing-knowledge report the org no longer holds, which the
    reports' step deleted before this one runs. A pending one is deleted. A decided
    one keeps its decision on a status row with the text blanked, so a rejected rule
    or draft never comes back as pending; its rows that still hold the text are
    deleted after the blank row is written, so a retry finds whatever a failed step
    left.

    Each delete is bounded to what was read, so a review landing after the read
    survives (holding the rule) and the census's residue reopens this step to blank
    it: a pending candidate loses only its `pending` rows, a decided one only its
    rows that hold the rule at a version no newer than the one it read for that
    candidate. A pending candidate a supporter backed after the read is kept: each
    slice re-reads the supporter rows right before its delete, and a filing writes its
    supporter row before its candidate row. Only a supporter landing between that read
    and its delete can still lose its candidate."""
    ch = ch or _default_client()
    n = await delete_scoped(
        "loom.learnings_supporters", org=org, scope_where=UID, params={"uid": user_id}, ch=ch
    )
    # In sequence: on a replica behind an acknowledged report, the draft that answers it
    # would read as an orphan and be deleted with its report still there.
    with sequential_reads():
        rows = await ch.query_all(
            "SELECT DISTINCT candidate_id FROM loom.learnings_queue "
            f"WHERE org = {{org:String}} AND {ORPHAN_LEARNINGS}",
            params={"org": org},
        )
    cids = [str(r["candidate_id"]) for r in rows]
    if not cids:
        return n
    latest = await query_all_sliced(
        ch,
        "SELECT * FROM loom.learnings_queue FINAL "
        "WHERE org = {org:String} AND candidate_id IN {cids:Array(UUID)}",
        {"org": org, "cids": cids},
        "cids",
    )
    # the delete slices are cut sorted, so a re-run cuts the same ones and finds its own
    # pending mutations
    pending = sorted(str(r["candidate_id"]) for r in latest if r["status"] == "pending")
    decided = [r for r in latest if r["status"] != "pending"]
    blank = [
        {**r, "proposed_value": "", "version": int(r["version"]) + 1}
        for r in decided
        if r["proposed_value"]
    ]
    if blank:
        await ch.insert(
            "loom.learnings_queue", blank, settings={"async_insert": 0, "wait_for_async_insert": 1}
        )
    for part in chunks(pending):
        # read right before the delete, which names its ids: a mutation takes no subquery
        backed = await ch.query_all(
            f"SELECT DISTINCT toString(candidate_id) AS id FROM {SUPPORTED_LEARNINGS} "
            "WHERE candidate_id IN {cids:Array(UUID)}",
            params={"org": org, "cids": part},
        )
        unbacked = sorted(set(part) - {str(r["id"]) for r in backed})
        if unbacked:
            n += await delete_scoped(
                "loom.learnings_queue",
                org=org,
                scope_where="candidate_id IN {cids:Array(UUID)} AND status = 'pending'",
                params={"cids": unbacked},
                ch=ch,
            )
    decided_versions = sorted((str(r["candidate_id"]), int(r["version"])) for r in decided)
    for versions in chunks(decided_versions):
        n += await delete_scoped(
            "loom.learnings_queue",
            org=org,
            # Each candidate is bounded by its own version read, never another's.
            scope_where=(
                "proposed_value != '' AND arrayExists(r -> r.1 = candidate_id "
                "AND version <= r.2, {decided:Array(Tuple(UUID, UInt64))})"
            ),
            params={"decided": versions},
            ch=ch,
        )
    return n


async def _delete_run_claims(
    org: str, scope_where: str, params: dict[str, Any], ch: _CHClient | None
) -> None:
    """agent_run_claims: the run ids and user ids of runs not yet closed. KeeperMap,
    so a key drop rather than a part mutation (never in system.mutations). Under the
    Postgres authority, nothing: the first boot emptied the KeeperMap before its step
    `run_claims_copied` passed, and the claims are Postgres rows
    (`pg_run_claims.delete`)."""
    if pg.enabled():
        return
    ch = ch or _default_client()
    await erasure_mutations.run_keeper_delete(
        "loom.agent_run_claims",
        where=f"org = {{org:String}} AND {scope_where}",
        params={"org": org, **params},
        ch=ch,
    )


# What Loom keeps about runs beside their run row. Each row carries the run's identity
# tuple, and in `actor` the run's person (live state, a commit link whoever reported it) or
# the principal that reported the row (a check: the run's person, or a CI job's token; an
# intent: the run's person, or any writer on a service run, each in a row of their own). A
# plugin run's `user_id` is '-', so the `actor` arm of `CODE_CALLER` is what finds a
# person's rows.
_RUN_LEDGER_TABLES = (
    "loom.run_state",
    "loom.run_checks",
    "loom.run_intents",
    "loom.code_run_links",
)


async def delete_run_ledger_by_namespace(
    org: str, namespace: str | Sequence[str], *, ch: _CHClient | None = None
) -> int:
    return await _delete_many(_RUN_LEDGER_TABLES, org, NS_EQ, {"ns": namespace}, ch)


async def delete_run_ledger_by_user(
    org: str, user_id: str, spellings: Sequence[str], *, ch: _CHClient | None = None
) -> int:
    """The rows of the user's runs: those filed under the user id and those whose person
    is one of the user's spellings (`CODE_CALLER`)."""
    params = {"uid": user_id, "label_actors": label_actors(spellings)}
    return await _delete_many(_RUN_LEDGER_TABLES, org, CODE_CALLER, params, ch)


async def delete_run_ledger_by_session(
    org: str, namespace: str, session_id: str, *, ch: _CHClient | None = None
) -> int:
    """The rows of one session's runs."""
    return await _delete_many(
        _RUN_LEDGER_TABLES,
        org,
        session_pred("session_id"),
        {"ns": namespace, "sid": session_id},
        ch,
    )


async def delete_agent_runs_by_namespace(
    org: str, namespace: str | Sequence[str], *, ch: _CHClient | None = None
) -> int:
    """agent_runs: goal, user_request and final_response per run; RMT
    without a soft-delete column. The runs' claims go with them."""
    await _delete_run_claims(org, NS_IN, {"ns": namespaces_of(namespace)}, ch)
    return await delete_scoped(
        "loom.agent_runs", org=org, scope_where=NS_EQ, params={"ns": namespace}, ch=ch
    )


async def delete_agent_runs_by_user(org: str, user_id: str, *, ch: _CHClient | None = None) -> int:
    await _delete_run_claims(org, UID, {"uid": user_id}, ch)
    return await delete_scoped(
        "loom.agent_runs", org=org, scope_where=UID, params={"uid": user_id}, ch=ch
    )


# Curation tables name the namespace's memory keys (and, for operator edges,
# an explanation and evidence text); admin-authored, no user axis.
_CURATION_TABLES = (
    "loom.operator_edges",
    "loom.conflict_allowlist",
    "loom.memory_categories",
)


async def delete_curation_by_namespace(
    org: str, namespace: str | Sequence[str], *, ch: _CHClient | None = None
) -> int:
    return await _delete_many(_CURATION_TABLES, org, NS_EQ, {"ns": namespace}, ch)


async def delete_consolidation_runs_by_namespace(
    org: str, namespace: str | Sequence[str], *, ch: _CHClient | None = None
) -> int:
    """The merge ledger: source and output keys per run, 180-day TTL."""
    return await delete_scoped(
        "loom.consolidation_runs", org=org, scope_where=NS_EQ, params={"ns": namespace}, ch=ch
    )


async def delete_consolidation_runs_by_user(
    org: str, user_id: str, *, ch: _CHClient | None = None
) -> int:
    return await delete_scoped(
        "loom.consolidation_runs", org=org, scope_where=UID, params={"uid": user_id}, ch=ch
    )


async def delete_projection_failures_by_namespace(
    org: str, namespace: str | Sequence[str], *, ch: _CHClient | None = None
) -> int:
    """A failed projection keeps its payload (the row it could not write) and the keys.
    Resolved rows leave by the table's TTL; active and abandoned ones stay until erased."""
    return await delete_scoped(
        "loom.memory_projection_failures",
        org=org,
        scope_where=NS_EQ,
        params={"ns": namespace},
        ch=ch,
    )


async def delete_projection_failures_by_user(
    org: str, user_id: str, *, ch: _CHClient | None = None
) -> int:
    """By the identity its payload names: the entries a bulk write could not project."""
    return await delete_scoped(
        "loom.memory_projection_failures",
        org=org,
        scope_where=PAYLOAD_UID,
        params={"uid": user_id},
        ch=ch,
    )


async def delete_embedding_cache_for_org(org: str, *, ch: _CHClient | None = None) -> int:
    """Every cached query vector the org's requests left. The rows hold
    vectors of query text, never the text, and have no namespace or user axis,
    so any erasure in the org clears them all, as it clears the search trace's
    query text (a cache: the cost is misses). Rows a build before `org` wrote
    carry '', which this build's reads never find; the 30-day TTL takes them."""
    return await delete_scoped("loom.embedding_cache", org=org, scope_where="1", params={}, ch=ch)


async def scrub_released_holds_by_namespace(
    org: str,
    namespace: str | Sequence[str],
    *,
    placed_before: datetime,
    ch: _CHClient | None = None,
) -> int:
    """Each released legal hold placed in or before the second `placed_before`, scrubbed
    to its number and times: a newer version with no matter name, targets or subjects,
    then its older versions deleted. Per hold, never per row: deleting only the released
    versions would let FINAL bring back an active one, and deleting every version would
    let the number be taken again. An active hold is never in the list (it outlives the
    erasure, marked `erased_at`), and a released one never changes again. A resumed run
    writes the holds again with a newer version and deletes the older: the same end."""
    client = ch or _default_client()
    names = namespaces_of(namespace)
    with sequential_reads():
        rows = await client.query_all(
            "SELECT namespace, hold_no, placed_at, released_at, erased_at, version "
            "FROM loom.legal_holds FINAL WHERE org = {org:String} AND namespace IN "
            "{ns:Array(String)} AND state = 'released' "
            "AND toStartOfSecond(placed_at) <= {cut:DateTime64(3)}",
            params={"org": org, "ns": names, "cut": placed_before},
        )
    if not rows:
        return 0
    version = max(time.time_ns(), max(int(r["version"]) for r in rows) + 1)
    now = naive_utc_now_ms()
    await client.insert(
        "loom.legal_holds",
        [
            {
                "org": org,
                "namespace": str(r["namespace"]),
                "hold_no": int(r["hold_no"]),
                "agent": "-",
                "user_id": "-",
                "session_id": "-",
                "state": "released",
                "reason": "",
                "targets": [],
                "placed_by": "",
                "placed_at": r["placed_at"],
                "updated_by": "",
                "updated_at": now,
                "released_by": "",
                "released_at": r["released_at"],
                "erased_at": r["erased_at"],
                "version": version,
            }
            for r in rows
        ],
    )
    held = [(str(r["namespace"]), int(r["hold_no"])) for r in rows]
    for chunk in chunks(held):
        await delete_scoped(
            "loom.legal_holds",
            org=org,
            scope_where=(
                f"{NS_IN} AND (namespace, hold_no) IN {{nos:Array(Tuple(String, UInt32))}} "
                "AND version < {v:UInt64}"
            ),
            params={"ns": names, "nos": chunk, "v": version},
            ch=ch,
        )
    return len(rows)
