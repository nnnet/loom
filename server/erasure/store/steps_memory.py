"""Erasure steps for memory itself and the tables written beside it: the
memory, embedding, working-memory and shared rows, chunks, versions, derived
facts, reinforcement, procedure runs, session outcomes, term aggregates and
spelling counts, raw evidence, the events scrub and the code index of a code
namespace."""

from __future__ import annotations

import asyncio
import json
import logging
import time
from collections.abc import Awaitable, Callable, Collection, Sequence
from datetime import datetime
from functools import partial
from itertools import groupby
from typing import Any, NamedTuple

from clickhouse_connect.driver.exceptions import DatabaseError

from server.core import leases, object_store, pg
from server.core.background import gather_or_cancel
from server.core.ch import class_timeout_s, own_write_reads, sequential_reads, statement_timeout
from server.core.ch_errors import error_code
from server.core.ch_params import chunks, chunks_multi, fits, rendered_width
from server.core.datetimes import naive_utc_now
from server.core.repo_base import _CHClient, _default_client
from server.core.schema.preflight import ACCESS_DENIED, lacks
from server.core.vectors.index.state import fill_wait_sql
from server.erasure.domain.scopes import ERASED
from server.erasure.domain.step_claims import StepClaimBusy, step_holder
from server.erasure.store.ledger import open_user_erasures
from server.erasure.store.mutations import (
    count_then_mutate,
    current_saga,
    delete_scoped,
    namespaces_of,
    ns_list_predicate,
    run_lightweight_delete,
    tombstone_scoped,
)
from server.erasure.store.predicates import (
    CHUNK_KEYS_IN,
    CONSOLIDATED_IN,
    NS_EQ,
    NS_IN,
    ORG_NS,
    ORG_UID,
    PARENT_KEYS_IN,
    PROMOTED_FROM_USER,
    SHARED_VERSION_BEFORE,
    SUMMARY_CHUNKS_IN,
    UID,
    USER_SUMMARY_IDS,
    session_pred,
)
from server.erasure.store.scope_reads import (
    consolidated_slices,
    hashes,
    slices_or_one_empty,
    user_key_pairs,
    user_summary_rows,
)
from server.knowledge.domain.chunk_terms import CHUNK_ROWS, FENCE_SECONDS, TERM_ROWS, TERMS
from server.knowledge.domain.ingest_states import OPEN_STATES
from server.knowledge.domain.owed_originals import NEEDS_ORIGINAL, OPEN_JOB, OWED_SHAS
from server.memory.domain import spelling_rollup_sql
from server.memory.domain.code_link_keys import IDENTITY, LINK_KEY, REF_KEY, rescan_key, seq_key
from server.memory.domain.entity_identity import PERSON_KINDS
from server.settings import settings

log = logging.getLogger(__name__)


async def purge_code_index_by_namespace(
    org: str,
    namespace: str | Sequence[str],
    *,
    code_tables: Callable[[_CHClient], Awaitable[list[str]]],
    refresh_views: Callable[[_CHClient], Awaitable[list[str]]],
    ch: _CHClient | None = None,
) -> int:
    """The repository index of a code namespace leaves with the namespace.
    Every `loom.code_*` table keyed by (org, namespace) — `code_tables` reads
    them from the live schema, so a newly added table is purged without a code
    change — through the saga's count-then-mutate: a lightweight delete on the two
    wide content tables, a plain mutation on the rest, each awaited by its tag. A
    memory namespace pays one keyed count() per table and issues nothing. When rows
    went, `refresh_views` rebuilds the tables a refreshable view derives from them.
    Returns rows removed."""
    ch = ch or _default_client()
    total = 0
    for table in await code_tables(ch):
        total += await count_then_mutate(
            table,
            count_where=ORG_NS,
            mutation="DELETE",
            mutation_where=ORG_NS,
            params={"org": org, "ns": namespace},
            final=False,
            ch=ch,
        )
    # the tables a refreshable view rebuilds from the ones purged above
    if total:
        await refresh_views(ch)
    return total


async def tombstone_memory_by_user(
    org: str,
    user_id: str,
    *,
    ch: _CHClient | None = None,
) -> int:
    """A tombstone, not a delete: the steps after this one find what the user's memories
    fed by their keys, read from these rows. `memory.retire` deletes them after those
    steps, and counts them then."""
    await tombstone_scoped("loom.memory", org=org, scope_where=UID, params={"uid": user_id}, ch=ch)
    return 0


async def delete_embeddings_by_user(
    org: str,
    user_id: str,
    *,
    tombstoned_by: datetime | None = None,
    ch: _CHClient | None = None,
) -> int:
    return await delete_scoped(
        "loom.memory_embeddings",
        org=org,
        scope_where=UID,
        params={"uid": user_id},
        tombstoned_by=tombstoned_by,
        ch=ch,
    )


async def delete_working_memory_by_user(
    org: str,
    user_id: str,
    *,
    tombstoned_by: datetime | None = None,
    ch: _CHClient | None = None,
) -> int:
    return await delete_scoped(
        "loom.working_memory",
        org=org,
        scope_where=UID,
        params={"uid": user_id},
        tombstoned_by=tombstoned_by,
        ch=ch,
    )


# The `args` entries a request row keeps that name the subject's own rows:
# the identifier-class keys of event_args.IDENTIFIER_KEYS that address a
# memory, a thread, a block or a handoff. The other identifier
# keys (`pattern`, `path`, `name`, `status`, …) are operator- or
# schema-authored names, not the subject's; the free-text keys are digests
# already. `user_id` / `session_id` never reach `args` (IDENTITY_KEYS).
ARGS_SCRUB_KEYS: tuple[str, ...] = (
    "memory_key",
    "memory_keys",
    "memory_id",
    "memory_ids",
    "target_key",
    "from_memory_key",
    "to_memory_key",
    "thread_id",
    "block_key",
    "handoff_id",
    "message_id",
    "record_id",
    "entity",
    "subject",
)
_ARGS_SCRUB_IN = ", ".join(f"'{k}'" for k in ARGS_SCRUB_KEYS)
# One UPDATE: the identity column, the memory_key column (kept '' when it was
# '' so "no key" stays distinguishable from "a scrubbed key"), and the
# identifier entries of the args map rewritten in place — the map keeps its
# keys so `args['_sha256']` and the op-mix classifier (`kind`, `scope`, …)
# still read; only the values that named the subject's rows are gone.
EVENTS_SCRUB_MUTATION = (
    f"UPDATE user_id = '{ERASED}', "
    f"memory_key = if(memory_key = '', '', '{ERASED}'), "
    f"args = mapApply((k, v) -> (k, if(k IN ({_ARGS_SCRUB_IN}), '{ERASED}', v)), args)"
)


async def scrub_events_by_user(
    org: str,
    user_id: str,
    *,
    ch: _CHClient | None = None,
) -> int:
    """Replace user_id with '<erased>' on both physical event streams, and the
    `memory_key` column and the identifier entries of `args` that named the
    subject's rows; on an end user's own calls, the `subject` that
    names them (`user:<user_id>`) too. Preserves aggregate cost rollups;
    removes the identity and what it pointed at. Then the user's rows of the hourly
    spend rollup (`_delete_user_spend`), which hold the user_id in their sort key."""
    ch = ch or _default_client()
    where = "org = {org:String} AND (user_id = {uid:String} OR subject = {p:String})"
    total = 0
    for table in ("loom.agent_events", "loom.agent_events_private"):
        total += await count_then_mutate(
            table,
            count_where=where,
            mutation=EVENTS_SCRUB_MUTATION
            + f", subject = if(subject = {{p:String}}, '{ERASED}', subject)",
            mutation_where=where,
            params={"org": org, "uid": user_id, "p": "user:" + user_id},
            final=False,
            ch=ch,
        )
    return total + await _delete_user_spend(org, user_id, ch)


# A named user's rows of the hourly spend rollup.
_USER_SPEND = "org = {org:String} AND scope = 'u' AND user_id = {uid:String}"
# SYSTEM WAIT VIEW's answer when the latest refresh failed: none is running then either.
_REFRESH_FAILED = 730


class RefreshGrantMissing(Exception):
    """The ClickHouse user lost SYSTEM REFRESH VIEW after boot."""


async def _wait_refresh(ch: _CHClient, view: str) -> None:
    """Wait until `view`'s running refresh, if any, has finished: a pass that read rows
    before the step's scope left them has committed by then."""
    try:
        await ch.execute(f"SYSTEM WAIT VIEW {view}")
    except DatabaseError as e:
        if error_code(e) == ACCESS_DENIED:
            # Boot checks the grant, so it was revoked since. The message names the
            # GRANT, not the erased user or org; the ledger keeps only the class name.
            reason = lacks(settings.ch_user, "SYSTEM REFRESH VIEW").reason
            raise RefreshGrantMissing(reason) from e
        if error_code(e) != _REFRESH_FAILED:
            raise


async def _delete_user_spend(org: str, user_id: str, ch: _CHClient) -> int:
    """Delete the user's spend rollup rows once every refresh that read the user's events
    before the scrub has finished (docs/architecture/cost-budgets.md, "Erasure")."""
    await _wait_refresh(ch, "loom.agent_spend_hourly_refresh")
    # The refresh may have committed on another replica: count with sequential
    # consistency, or a stale count of 0 skips the delete.
    with sequential_reads():
        return await count_then_mutate(
            "loom.agent_spend_hourly",
            count_where=_USER_SPEND,
            mutation="DELETE",
            mutation_where=_USER_SPEND,
            params={"org": org, "uid": user_id},
            final=False,
            ch=ch,
        )


async def delete_last_seen_by_user(
    org: str,
    user_id: str,
    *,
    ch: _CHClient | None = None,
) -> int:
    """The newest-call row of an end user (`user:<user_id>`). Its
    refresh reads only ledger rows newer than its mark, which the scrub has
    already taken the subject off, so the row is not written back."""
    where = "org = {org:String} AND subject = {p:String}"
    return await count_then_mutate(
        "loom.subject_last_seen",
        count_where=where,
        mutation="DELETE",
        mutation_where=where,
        params={"org": org, "p": "user:" + user_id},
        final=False,
        ch=ch,
    )


# A shared row promoted from one of the user's memories (`PROMOTED_FROM_USER`), or from
# a summary of them, by the whole entry: a key or a session may hold slashes.
_PROMOTED_FROM_SUMMARY = "hasAny(promoted_from, {sources:Array(String)})"
_PROMOTED_FROM = f"({PROMOTED_FROM_USER} OR {_PROMOTED_FROM_SUMMARY})"


async def _promoted_slices(org: str, user_id: str, *, ch: _CHClient) -> list[dict[str, Any]]:
    """The bound values of `_PROMOTED_FROM`, a slice of the summaries at a time."""
    summaries = (await user_summary_rows(org, user_id, ch=ch)).sources
    return [{"uid": user_id, "sources": part} for part in slices_or_one_empty(summaries)]


async def delete_shared_by_user(
    org: str,
    user_id: str,
    *,
    tombstoned_by: datetime | None = None,
    ch: _CHClient | None = None,
) -> int:
    """Delete loom.shared rows whose `promoted_from` includes a
    source-tuple repr matching this user_id.

    The repr format is `org/namespace/agent/user_id/session_id/memory_key`,
    so position 4 of the slash-split is the user_id. If ANY entry names the
    erased user, the shared row is deleted — partial-source erasure still
    requires full removal because the value may carry that user's contribution. So is
    one promoted from a summary of the user's memories.

    The copies' search rows go first, as they are found through the copies: a resumed
    saga whose checkpoint names a step that missed them still deletes them here.
    """
    ch = ch or _default_client()
    total = await delete_shared_embeddings_by_user(org, user_id, tombstoned_by=tombstoned_by, ch=ch)
    for params in await _promoted_slices(org, user_id, ch=ch):
        total += await delete_scoped(
            "loom.shared",
            org=org,
            scope_where=_PROMOTED_FROM,
            params=params,
            tombstoned_by=tombstoned_by,
            ch=ch,
        )
    return total


def _versions_before(
    where: str, params: dict[str, Any], before: datetime | None
) -> tuple[str, dict[str, Any]]:
    """`where` over the history of shared copies: every version, or those stamped
    before the second `before` falls in."""
    if before is None:
        return where, params
    return f"({where} AND {SHARED_VERSION_BEFORE})", {**params, "verified_at": before}


async def delete_shared_versions_by_user(
    org: str,
    user_id: str,
    *,
    before: datetime | None = None,
    ch: _CHClient | None = None,
) -> int:
    """Hard-delete every version of a shared copy promoted from the user's memories, or
    from a summary of them, in the history of shared copies (loom.shared_versions),
    across namespaces: the rows `shared.tombstone` matches, by the same predicate. A
    read at a past record time serves a shared copy from this history, so the rows go,
    not a tombstone. With `before`, only the versions stamped before that second: the
    step a re-verify of a completed erasure runs."""
    ch = ch or _default_client()
    total = 0
    for slice_params in await _promoted_slices(org, user_id, ch=ch):
        where, params = _versions_before(_PROMOTED_FROM, slice_params, before)
        total += await delete_scoped(
            "loom.shared_versions", org=org, scope_where=where, params=params, ch=ch
        )
    return total


async def delete_shared_embeddings_by_user(
    org: str,
    user_id: str,
    *,
    tombstoned_by: datetime | None = None,
    ch: _CHClient | None = None,
) -> int:
    """Delete the scope='shared' embedding rows that back any shared
    memory whose source includes this user_id, or a summary of the user's memories.

    Shared embeddings don't directly carry user_id (sentinel
    agent='_shared'), so the (namespace, key) pairs of the loom.shared rows
    the same promoted_from predicate matches are read first, then named. The
    key alone would reach another namespace's shared row of the same spelling.
    """
    ch = ch or _default_client()
    found: set[tuple[str, str]] = set()
    for params in await _promoted_slices(org, user_id, ch=ch):
        rows = await ch.query_all(
            "SELECT DISTINCT namespace, memory_key FROM loom.shared FINAL "
            f"WHERE org = {{org:String}} AND {_PROMOTED_FROM}",
            params={"org": org, **params},
        )
        found.update((str(r["namespace"]), str(r["memory_key"])) for r in rows)
    pairs = sorted(found)
    total = 0
    for part in chunks(pairs):
        total += await delete_scoped(
            "loom.memory_embeddings",
            org=org,
            scope_where=f"scope = 'shared' AND {PARENT_KEYS_IN}",
            params={"keys": part},
            tombstoned_by=tombstoned_by,
            ch=ch,
        )
    return total


async def delete_memory_by_namespace(
    org: str,
    namespace: str | Sequence[str],
    *,
    ch: _CHClient | None = None,
) -> int:
    return await delete_scoped(
        "loom.memory", org=org, scope_where=NS_EQ, params={"ns": namespace}, ch=ch
    )


async def delete_embeddings_by_namespace(
    org: str,
    namespace: str | Sequence[str],
    *,
    ch: _CHClient | None = None,
) -> int:
    return await delete_scoped(
        "loom.memory_embeddings", org=org, scope_where=NS_EQ, params={"ns": namespace}, ch=ch
    )


async def delete_shared_by_namespace(
    org: str,
    namespace: str | Sequence[str],
    *,
    ch: _CHClient | None = None,
) -> int:
    """Every promoted row of the namespace; its `scope = 'shared'` search rows go in
    `memory_embeddings.tombstone`."""
    return await delete_scoped(
        "loom.shared", org=org, scope_where=NS_EQ, params={"ns": namespace}, ch=ch
    )


async def delete_shared_versions_by_namespace(
    org: str,
    namespace: str | Sequence[str],
    *,
    before: datetime | None = None,
    ch: _CHClient | None = None,
) -> int:
    """Hard-delete the namespace's history of shared copies (loom.shared_versions); with
    `before`, only the versions stamped before that second."""
    where, params = _versions_before(NS_EQ, {"ns": namespace}, before)
    return await delete_scoped(
        "loom.shared_versions", org=org, scope_where=where, params=params, ch=ch
    )


async def count_shared_versions_before(
    org: str,
    scope_type: str,
    scope_value: str | Sequence[str],
    *,
    verified_at: datetime,
    ch: _CHClient | None = None,
) -> int:
    """The rows of the history of shared copies in a completed erasure's scope that its
    bounded `shared_versions.delete` deletes: the versions stamped before `verified_at`,
    of a namespace's copies or of the copies promoted from a user's memories or from a
    summary of them. An erasure run by a build with no such step leaves them."""
    ch = ch or _default_client()
    if scope_type == "namespace":
        where, params = _versions_before(NS_EQ, {"ns": scope_value}, verified_at)
        if not isinstance(scope_value, str):  # as the step's own count rewrites it
            where = ns_list_predicate(where)
            params["ns"] = [str(x) for x in scope_value]
        counted = [(where, params)]
    else:
        # A copy promoted from the user's own memory matches every slice: it is counted
        # once, and a slice counts the copies of its summaries alone.
        slices = await _promoted_slices(org, str(scope_value), ch=ch)
        counted = [_versions_before(PROMOTED_FROM_USER, {"uid": str(scope_value)}, verified_at)]
        counted += [
            _versions_before(
                f"({_PROMOTED_FROM_SUMMARY} AND NOT {PROMOTED_FROM_USER})", part, verified_at
            )
            for part in slices
            if part["sources"]
        ]
    total = 0
    for where, params in counted:
        row = await ch.query_one(
            f"SELECT count() AS n FROM loom.shared_versions WHERE org = {{org:String}} AND {where}",
            params={"org": org, **params},
        )
        total += int((row or {}).get("n") or 0)
    return total


async def delete_working_memory_by_namespace(
    org: str,
    namespace: str | Sequence[str],
    *,
    ch: _CHClient | None = None,
) -> int:
    return await delete_scoped(
        "loom.working_memory", org=org, scope_where=NS_EQ, params={"ns": namespace}, ch=ch
    )


_MAP = "loom.entity_canonical_map"
_DECISIONS = "loom.entity_decisions"
_KEYS = "loom.entity_name_keys"


async def delete_entity_canonical_map_by_namespace(
    org: str,
    namespace: str | Sequence[str],
    *,
    ch: _CHClient | None = None,
) -> int:
    return await delete_scoped(_MAP, org=org, scope_where=NS_EQ, params={"ns": namespace}, ch=ch)


async def delete_entity_decisions_by_namespace(
    org: str,
    namespace: str | Sequence[str],
    *,
    ch: _CHClient | None = None,
) -> int:
    """Every identity decision of the namespace, every version, the one-time pass's rows
    too."""
    return await delete_scoped(
        _DECISIONS, org=org, scope_where=NS_EQ, params={"ns": namespace}, ch=ch
    )


async def delete_entity_name_keys_by_namespace(
    org: str,
    namespace: str | Sequence[str],
    *,
    ch: _CHClient | None = None,
) -> int:
    """Every blocking key row of the namespace."""
    return await delete_scoped(_KEYS, org=org, scope_where=NS_EQ, params={"ns": namespace}, ch=ch)


# ---------------------------------------------------------------------------
# entity_names.prune: the alias map rows, their blocking keys and the one-time pass's
# entries, of the names only the user's rows held. The alias map holds names taken from
# memory text, so a user erasure removes the names whose only source was the user's
# memories, read from the user's rows while they still exist: the step runs before
# `graph_links.delete` and `memory.retire`. Every other name, and so another writer's
# join, stays.
# ---------------------------------------------------------------------------
# A row the user wrote, or a summary of the user's memories wrote, in a table that
# carries the writer and `(namespace, memory_id)`: the graph link tables and loom.memory.
_USER_ROWS = f"({UID} OR {USER_SUMMARY_IDS})"
# A row that holds a name for someone else: not the user's, and not written by a user
# whose erasure will still run (`erasing`, the user among them). Two users erased at once
# would otherwise each count the other's rows, and keep a name only they held for good.
_OTHERS_ROWS = f"NOT (user_id IN {{erasing:Array(String)}} OR {USER_SUMMARY_IDS})"
# Every name the user's rows hold, per namespace: every version, no FINAL.
_USER_NAMES = f"""
    SELECT toString(namespace) AS ns, toString(held) AS name FROM (
        SELECT namespace, entity_a AS held FROM loom.entity_edge_rows
        WHERE org = {{org:String}} AND {_USER_ROWS}
        UNION ALL SELECT namespace, entity_b FROM loom.entity_edge_rows
        WHERE org = {{org:String}} AND {_USER_ROWS}
        UNION ALL SELECT namespace, subject FROM loom.entity_triple_rows
        WHERE org = {{org:String}} AND {_USER_ROWS}
        UNION ALL SELECT namespace, object FROM loom.entity_triple_rows
        WHERE org = {{org:String}} AND {_USER_ROWS}
        UNION ALL SELECT namespace, entity FROM loom.entity_type_rows
        WHERE org = {{org:String}} AND {_USER_ROWS}
        UNION ALL SELECT namespace, arrayJoin(entities) FROM loom.memory
        WHERE org = {{org:String}} AND {_USER_ROWS})
    WHERE held != ''
    GROUP BY ns, name
    """
_CANDIDATES = "{cands:Array(Tuple(String, String))}"
# Of the candidates, those another holder names: a person decision (in force or revoked),
# or another's link or type row (`_OTHERS_ROWS`). Each read is bounded by the candidates,
# through the sort key or a projection or skip index on the name column.
_HELD_BY_LINKS = f"""
    SELECT toString(namespace) AS ns, toString(name) AS name FROM (
        SELECT namespace, name FROM {_DECISIONS}
        WHERE org = {{org:String}} AND (namespace, name) IN {_CANDIDATES}
          AND kind IN {{kinds:Array(String)}}
        UNION ALL SELECT namespace, entity FROM loom.entity_type_rows
        WHERE org = {{org:String}} AND (namespace, entity) IN {_CANDIDATES} AND {_OTHERS_ROWS}
        UNION ALL SELECT namespace, entity_a FROM loom.entity_edge_rows
        WHERE org = {{org:String}} AND (namespace, entity_a) IN {_CANDIDATES} AND {_OTHERS_ROWS}
        UNION ALL SELECT namespace, entity_b FROM loom.entity_edge_rows
        WHERE org = {{org:String}} AND (namespace, entity_b) IN {_CANDIDATES} AND {_OTHERS_ROWS}
        UNION ALL SELECT namespace, subject FROM loom.entity_triple_rows
        WHERE org = {{org:String}} AND (namespace, subject) IN {_CANDIDATES} AND {_OTHERS_ROWS}
        UNION ALL SELECT namespace, object FROM loom.entity_triple_rows
        WHERE org = {{org:String}} AND (namespace, object) IN {_CANDIDATES} AND {_OTHERS_ROWS})
    GROUP BY ns, name
    """
# Last, of the candidates no cheaper holder names, those another's memory row holds, any
# version, read in the candidates' namespaces. `arrayExists` tests a set, where `hasAny`
# costs time linear in the list for every row and the `entities` bloom index prunes
# nothing at this size.
_HELD_BY_MEMORY = f"""
    SELECT ns, name FROM (
        SELECT toString(namespace) AS ns, arrayJoin(entities) AS name FROM loom.memory
        WHERE org = {{org:String}} AND namespace IN {{nss:Array(String)}}
          AND arrayExists(e -> (namespace, e) IN {_CANDIDATES}, entities) AND {_OTHERS_ROWS})
    WHERE (ns, name) IN {_CANDIDATES}
    GROUP BY ns, name
    """
_GONE = "{gone:Array(Tuple(String, String))}"
# A mention whose newest row points at a gone name, and that is not gone itself, keeps a
# map row of its own: the delete below takes every row naming a gone name, and the
# mention, which another row holds, is mapped as itself. Its members are found through
# `by_canonical` and confirmed by their own newest row. A rerun finds them mapped already.
_KEEP_MEMBERS = f"""
    INSERT INTO {_MAP} (org, namespace, mention_text, canonical_text, confidence, strategy,
                        evidence_count, created_at, updated_at)
    SELECT org, namespace, mention_text, mention_text AS own, 1, 'self', 1, created_at, now()
    FROM {_MAP} FINAL
    WHERE org = {{org:String}} AND namespace = {{ns:String}}
      AND mention_text IN (
          SELECT mention_text FROM {_MAP}
          WHERE org = {{org:String}} AND namespace = {{ns:String}}
            AND canonical_text IN {{names:Array(String)}} AND mention_text != canonical_text)
      AND canonical_text IN {{names:Array(String)}} AND mention_text NOT IN {{names:Array(String)}}
      AND tombstoned_at IS NULL
    """
# The rows naming a gone name, every version: map rows by either side, a gone name's
# blocking keys, and the one-time pass's entries by either name (both rows of an entry
# hold both names).
_GONE_MAP_ROWS = f"((namespace, mention_text) IN {_GONE} OR (namespace, canonical_text) IN {_GONE})"
_GONE_KEYS = f"(namespace, name) IN {_GONE}"
_GONE_ENTRIES = (
    "kind = 'upgrade_separated'"
    f" AND ((namespace, entity) IN {_GONE} OR (namespace, other) IN {_GONE})"
)
_GONE_ROWS = ((_MAP, _GONE_MAP_ROWS), (_KEYS, _GONE_KEYS), (_DECISIONS, _GONE_ENTRIES))


class EntityNamesLeft(RuntimeError):
    """Rows still name a gone name after `entity_names.prune` deleted them: the step
    fails before the user's rows go, so a resumed saga can attribute the names again."""


async def prune_entity_names_by_user(org: str, user_id: str, *, ch: _CHClient | None = None) -> int:
    """The names the user's rows hold that no other row holds and no person decision
    names (`G`), removed from the alias map, its blocking keys and the one-time pass's
    entries: a mention pointing at one of them is mapped as itself first, then every row
    naming one is deleted, every version, and counted again raw. Bounded by the user's
    names, so a name another writer's row holds, and that writer's joins, stay; a row of
    a user whose erasure will still run holds no name. Returns the rows deleted."""
    ch = ch or _default_client()
    user: dict[str, Any] = {"org": org, "uid": user_id}
    holders = {
        **user,
        "erasing": sorted({user_id, *await open_user_erasures(org, ch=ch)}),
        "kinds": list(PERSON_KINDS),
    }
    # Names are compared to every row of the org: the DDL class's deadline, as a delete's.
    with statement_timeout(class_timeout_s("ddl")):
        rows = await ch.query_all(_USER_NAMES, params=user)
        gone = sorted(await _not_held(ch, holders, {(r["ns"], r["name"]) for r in rows}))
    for ns, group in groupby(gone, key=lambda g: g[0]):
        for names in chunks([n for _, n in group]):
            await ch.execute(_KEEP_MEMBERS, params={"org": org, "ns": ns, "names": names})
    deleted = 0
    for part in chunks(gone):
        for table, where in _GONE_ROWS:
            deleted += await delete_scoped(
                table, org=org, scope_where=where, params={"gone": part}, ch=ch
            )
    if left := await _gone_rows_left(ch, org, gone):
        raise EntityNamesLeft(
            f"{left} alias map, blocking key or upgrade entry rows still name an erased name"
        )
    return deleted


async def _not_held(
    ch: _CHClient, params: dict[str, Any], candidates: set[tuple[str, str]]
) -> set[tuple[str, str]]:
    """The candidates no other holder names: the cheap holders first, then `loom.memory`
    for the rest, each one statement per chunk of candidates."""
    left = set(candidates)
    for part in chunks(sorted(left)):
        rows = await ch.query_all(_HELD_BY_LINKS, params={**params, "cands": part})
        left -= {(str(r["ns"]), str(r["name"])) for r in rows}
    for part in chunks(sorted(left)):
        nss = sorted({ns for ns, _ in part})
        rows = await ch.query_all(_HELD_BY_MEMORY, params={**params, "cands": part, "nss": nss})
        left -= {(str(r["ns"]), str(r["name"])) for r in rows}
    return left


async def _gone_rows_left(ch: _CHClient, org: str, pairs: list[tuple[str, str]]) -> int:
    """The map rows, key rows and entries still naming a gone name, counted raw after the
    deletes."""
    left = 0
    with statement_timeout(class_timeout_s("ddl")):
        for part in chunks(pairs):
            for table, where in _GONE_ROWS:
                row = await ch.query_one(
                    f"SELECT count() AS n FROM {table} WHERE org = {{org:String}} AND {where}",
                    params={"org": org, "gone": part},
                )
                left += int((row or {}).get("n") or 0)
    return left


async def delete_chunks_by_namespace(
    org: str,
    namespace: str | Sequence[str],
    *,
    ch: _CHClient | None = None,
) -> int:
    """Every chunk of the scope, a retired one too."""
    return await delete_scoped(
        "loom.chunks", org=org, scope_where=NS_EQ, params={"ns": namespace}, ch=ch
    )


async def delete_chunks_by_user(
    org: str,
    user_id: str,
    *,
    ch: _CHClient | None = None,
) -> int:
    """Every version of the chunks of every document the user wrote, in any namespace of
    the org."""
    return await delete_scoped(
        "loom.chunks", org=org, scope_where=UID, params={"uid": user_id}, ch=ch
    )


# What is left of the fence since the newest fill start the `terms` rows of an org
# hold, or of some of its namespaces: the postings worker records the start of each
# fill statement there before it sends it.
_TERMS_FILL_WAIT = fill_wait_sql("loom.chunk_vector_state", slot=TERMS, limit_s=FENCE_SECONDS)
TERMS_FILL_WAIT = _TERMS_FILL_WAIT.replace("<of>", " AND namespace IN {ns:Array(String)}")
TERMS_FILL_WAIT_ORG = _TERMS_FILL_WAIT.replace("<of>", "")


async def chunk_terms_fill_wait_seconds(
    org: str, namespaces: Sequence[str] | None, *, ch: _CHClient | None = None
) -> float:
    """How long until no fill statement of the postings worker in these namespaces can
    still write a posting, or in any namespace of the org for None: what is left of
    `FENCE_SECONDS` since the newest fill start their `terms` rows hold, by
    ClickHouse's clock. 0.0 with no such row or none that filled inside the fence."""
    client = ch or _default_client()
    if namespaces is not None and not namespaces:
        return 0.0
    with own_write_reads():
        if namespaces is None:
            row = await client.query_one(TERMS_FILL_WAIT_ORG, params={"org": org})
        else:
            row = await client.query_one(
                TERMS_FILL_WAIT, params={"org": org, "ns": list(namespaces)}
            )
    return int((row or {}).get("wait_ms") or 0) / 1000


async def _term_rows_left(where: str, params: dict[str, Any], *, ch: _CHClient) -> int:
    """The term rows `where` names that are still stored, counted after their delete. A
    wait that never saw its mutation, or saw it removed, returns as it does for one that
    ran. A term row carries no writer: with its chunk row gone, no run of the step and no
    census of the writer reaches it. So the chunk rows are deleted only once this is 0,
    and until then the census counts them. The delete that follows names both kinds of
    row: a chunk written after this count has its term rows in no earlier delete, and a
    delete of chunk rows alone would leave them."""
    # The sort key orders a namespace's rows by term, so the count reads every term range
    # of the namespace: it takes the DDL class's deadline, as the delete it reads back
    # does, where the read deadline would fail the step on a large namespace. With
    # `ch_timeout_ddl_s` 0 the scope sets nothing and the read deadline stands.
    with statement_timeout(class_timeout_s("ddl")):
        row = await ch.query_one(
            f"SELECT count() AS term_rows FROM loom.chunk_terms WHERE {where}", params=params
        )
    left = int((row or {}).get("term_rows") or 0)
    if left:
        log.warning(
            "erasure: %d term rows of loom.chunk_terms are stored after their delete; "
            "their chunk rows stay for the census and the next run",
            left,
        )
    return left


async def delete_chunk_terms_by_namespace(
    org: str,
    namespace: str | Sequence[str],
    *,
    ch: _CHClient | None = None,
) -> int:
    """Delete the namespace's postings: the term rows, then every row left once no term
    row of the namespace is stored (`_term_rows_left`). It reads no row of loom.chunks,
    so it runs after their delete and any number of times. Returns the rows deleted."""
    rows, _every = await delete_namespace_chunk_terms(org, namespace, ch=ch)
    return rows


async def delete_namespace_chunk_terms(
    org: str,
    namespace: str | Sequence[str],
    *,
    ch: _CHClient | None = None,
) -> tuple[int, bool]:
    """`delete_chunk_terms_by_namespace`, answering the rows deleted and whether the
    second delete ran: False when term rows were stored after the first, so the chunk
    rows stay."""
    ch = ch or _default_client()
    term_rows = await delete_scoped(
        "loom.chunk_terms",
        org=org,
        scope_where=f"{NS_EQ} AND {TERM_ROWS}",
        params={"ns": namespace},
        ch=ch,
    )
    left = await _term_rows_left(
        f"org = {{org:String}} AND {NS_IN} AND {TERM_ROWS}",
        {"org": org, "ns": namespaces_of(namespace)},
        ch=ch,
    )
    if left:
        return max(0, term_rows - left), False
    every = await delete_scoped(
        "loom.chunk_terms",
        org=org,
        scope_where=NS_EQ,
        params={"ns": namespace},
        ch=ch,
    )
    return term_rows + every, True


# A user's chunk rows after the key bound as `after_*`, in key order: a chunk row alone
# carries the writer, and names the chunk whose term rows leave with it.
_USER_CHUNK_ROWS = (
    "SELECT namespace, version_id, chunk_idx FROM loom.chunk_terms"
    f" WHERE {ORG_UID} AND {CHUNK_ROWS} AND (namespace, version_id, chunk_idx)"
    " > ({after_ns:String}, {after_id:UInt64}, {after_idx:UInt32})"
    " ORDER BY namespace, version_id, chunk_idx LIMIT {page:UInt32}"
)
_CHUNKS_IN = "(version_id, chunk_idx) IN {pairs:Array(Tuple(UInt64, UInt32))}"
# The most chunks one delete names; `ch_params.chunks` cuts a list to what one bound
# parameter carries, which is fewer.
_CHUNK_TERMS_PAGE = 10_000  # not a setting: bounds one read and one statement


async def delete_chunk_terms_by_user(
    org: str,
    user_id: str,
    *,
    ch: _CHClient | None = None,
) -> int:
    """Delete the postings of every chunk the user wrote, in any namespace of the org.
    The chunk rows name them: read a page at a time in key order, then deleted per
    namespace by the chunks' ids, the term rows first and every row left of those chunks
    once no term row of them is stored (`_term_rows_left`). It reads no row of
    loom.chunks, so it runs after their delete and any number of times; a run that stopped
    between the two deletes, or whose term rows stayed, finds the chunk rows again.
    Returns the chunks whose postings were deleted."""
    ch = ch or _default_client()
    after: tuple[Any, Any, Any] = ("", 0, 0)
    total = 0
    while True:
        page = await ch.query_all(
            _USER_CHUNK_ROWS,
            params={
                "org": org,
                "uid": user_id,
                "after_ns": after[0],
                "after_id": after[1],
                "after_idx": after[2],
                "page": _CHUNK_TERMS_PAGE,
            },
        )
        for namespace, held in groupby(page, key=lambda r: r["namespace"]):
            for pairs in chunks([(r["version_id"], r["chunk_idx"]) for r in held]):
                params = {"org": org, "ns": namespace, "pairs": pairs}
                term_rows = f"{ORG_NS} AND {TERM_ROWS} AND {_CHUNKS_IN}"
                await run_lightweight_delete(
                    "loom.chunk_terms", where=term_rows, params=params, ch=ch
                )
                if await _term_rows_left(term_rows, params, ch=ch):
                    continue
                await run_lightweight_delete(
                    "loom.chunk_terms", where=f"{ORG_NS} AND {_CHUNKS_IN}", params=params, ch=ch
                )
                total += len(pairs)
        if len(page) < _CHUNK_TERMS_PAGE:
            return total
        last = page[-1]
        after = (last["namespace"], last["version_id"], last["chunk_idx"])


async def delete_derived_facts_by_namespace(
    org: str,
    namespace: str | Sequence[str],
    *,
    ch: _CHClient | None = None,
) -> int:
    """Hard-delete per-occurrence derived facts for a namespace. derived_facts
    is plain MergeTree with no soft-delete column, so erasure is an ALTER
    DELETE, not a tombstone."""
    return await count_then_mutate(
        "loom.derived_facts",
        count_where="org = {org:String} AND namespace = {ns:String}",
        mutation="DELETE",
        mutation_where="org = {org:String} AND namespace = {ns:String}",
        params={"org": org, "ns": namespace},
        final=False,
        ch=ch,
    )


async def delete_memory_reinforcement_by_namespace(
    org: str,
    namespace: str | Sequence[str],
    *,
    ch: _CHClient | None = None,
) -> int:
    """Hard-delete the namespace's folded reinforcement rows.
    ReplacingMergeTree keyed on identity + memory_key with no soft-delete
    column, so erasure is an ALTER DELETE."""
    return await count_then_mutate(
        "loom.memory_reinforcement",
        count_where="org = {org:String} AND namespace = {ns:String}",
        mutation="DELETE",
        mutation_where="org = {org:String} AND namespace = {ns:String}",
        params={"org": org, "ns": namespace},
        final=False,
        ch=ch,
    )


async def delete_procedure_runs_by_namespace(
    org: str,
    namespace: str | Sequence[str],
    *,
    ch: _CHClient | None = None,
) -> int:
    """Hard-delete a namespace's procedure run ledger (loom.procedure_runs:
    agent, session_id, visited node ids and the agent's free-text note per
    run). Plain MergeTree, no soft-delete column → ALTER DELETE."""
    return await count_then_mutate(
        "loom.procedure_runs",
        count_where="org = {org:String} AND namespace = {ns:String}",
        mutation="DELETE",
        mutation_where="org = {org:String} AND namespace = {ns:String}",
        params={"org": org, "ns": namespace},
        final=False,
        ch=ch,
    )


async def delete_query_nodes_by_namespace(
    org: str,
    namespace: str | Sequence[str],
    *,
    ch: _CHClient | None = None,
) -> int:
    """Hard-delete a namespace's query nodes (loom.query_nodes: the text of
    every question asked, its embedding and what it returned).
    AggregatingMergeTree, no soft-delete column → ALTER DELETE."""
    return await count_then_mutate(
        "loom.query_nodes",
        count_where="org = {org:String} AND namespace = {ns:String}",
        mutation="DELETE",
        mutation_where="org = {org:String} AND namespace = {ns:String}",
        params={"org": org, "ns": namespace},
        final=False,
        ch=ch,
    )


SESSION_OUTCOME_TABLES = ("loom.session_outcomes_by_user",)


async def delete_session_outcomes_by_namespace(
    org: str,
    namespace: str | Sequence[str],
    *,
    ch: _CHClient | None = None,
) -> int:
    """Hard-delete a namespace's session outcome labels (a judge's one-line
    reading of each session). RMT with no soft-delete column → ALTER DELETE."""
    (table,) = SESSION_OUTCOME_TABLES
    return await count_then_mutate(
        table,
        count_where="org = {org:String} AND namespace = {ns:String}",
        mutation="DELETE",
        mutation_where="org = {org:String} AND namespace = {ns:String}",
        params={"org": org, "ns": namespace},
        final=False,
        ch=ch,
    )


async def delete_session_outcomes_by_user(
    org: str, user_id: str, *, ch: _CHClient | None = None
) -> int:
    """Hard-delete one user's session outcome labels (the judge's reason
    reads their session). A row carrying user '-' leaves with its namespace."""
    return await delete_scoped(
        SESSION_OUTCOME_TABLES[0], org=org, scope_where=UID, params={"uid": user_id}, ch=ch
    )


# Derived-text aggregates: every distinct term of every memory excerpt and
# knowledge chunk in a namespace, plus per-row lengths, and the spelling counts of
# memory excerpts. The words ARE the content, so they sit inside the erasure
# boundary. session_term_freq holds only term hashes and counts of session turns,
# and leaves with its namespace too. Plain AggregatingMergeTree /
# ReplacingMergeTree with no soft-delete column → ALTER DELETE. No user_id on any
# of them: a namespace erasure deletes them, and a user erasure rebuilds the
# spelling counts (`rebuild_spellings_by_user`), which a search trace shows.
TERM_AGGREGATE_TABLES: tuple[str, ...] = (
    "loom.memory_term_freq",
    "loom.memory_doc_stats",
    "loom.chunk_term_freq",
    "loom.session_term_freq",
    spelling_rollup_sql.TABLE,
)


class SpellingClaimBusy(StepClaimBusy):
    """A namespace's spelling rebuild claim stayed taken past the step's wait."""

    def __init__(self, namespace: str, *, holder: str | None, saga: str) -> None:
        super().__init__(
            f"namespace {namespace}: another rebuild of its spelling counts holds its claim; "
            "recovery retries",
            holder=holder,
            saga=saga,
        )


async def _wait_out_rebuilds(ch: _CHClient, org: str, namespaces: list[str]) -> None:
    """Return once no rebuild holds the spelling claim of any of the namespaces
    (`spelling_rollup_sql.rebuild_claim`): one that read their rows before the erasure
    deleted them has landed its fold, and one that starts after finds none of them.
    SpellingClaimBusy when one still holds it after the wait."""
    claims = {spelling_rollup_sql.rebuild_claim(org, ns): ns for ns in namespaces}
    deadline = time.monotonic() + spelling_rollup_sql.CLAIM_WAIT_S
    while True:
        name = await leases.any_live(list(claims), ch=ch)
        if name is None:
            return
        if time.monotonic() > deadline:
            # the holder, which the saga judges the failure by; one let go meanwhile is
            # read again
            held = await leases.holder_row(name, ch=ch)
            if held is not None and not held.stale:
                namespace, saga = claims[name], current_saga()[0]
                raise SpellingClaimBusy(namespace, holder=held.holder, saga=saga)
        await asyncio.sleep(1.0)


async def delete_term_aggregates_by_namespace(
    org: str,
    namespace: str | Sequence[str],
    *,
    ch: _CHClient | None = None,
) -> int:
    """Hard-delete a namespace's rows from every term-frequency / doc-stats aggregate and
    the spelling counts, once no refresh pass or rebuild of the spelling counts that may
    have read the namespace's search rows before their delete is still running. Returns the
    total rows deleted across the tables."""
    ch = ch or _default_client()
    namespaces = [namespace] if isinstance(namespace, str) else list(namespace)
    # a pass started since the search rows' delete reads none of them
    await _wait_refresh(ch, spelling_rollup_sql.VIEW)
    await _wait_out_rebuilds(ch, org, namespaces)
    total = 0
    for table in TERM_AGGREGATE_TABLES:
        total += await count_then_mutate(
            table,
            count_where="org = {org:String} AND namespace = {ns:String}",
            mutation="DELETE",
            mutation_where="org = {org:String} AND namespace = {ns:String}",
            params={"org": org, "ns": namespace},
            final=False,
            ch=ch,
        )
    return total


# Every namespace that holds a row of the user, deleted ones included, or a shared copy
# promoted from one. A summary or a copy built from the user's memories is a search row
# of another identity in the namespace of those memories; once the user's rows are
# deleted, a copy promoted since may be all that names that namespace. A copy of a
# summary needs no read of its own: the census finds one through the user's rows, which
# name its namespace.
_USER_NAMESPACES = (
    f"SELECT DISTINCT namespace FROM loom.memory WHERE {ORG_UID} "
    f"UNION DISTINCT SELECT DISTINCT namespace FROM loom.memory_embeddings WHERE {ORG_UID} "
    "UNION DISTINCT SELECT DISTINCT namespace FROM loom.shared "
    f"WHERE org = {{org:String}} AND {PROMOTED_FROM_USER}"
)


async def user_namespaces(org: str, user_id: str, *, ch: _CHClient) -> set[str]:
    """Each namespace that holds a row of the user or a copy of one (`_USER_NAMESPACES`)."""
    # A row the census counted may have been written on another replica.
    with sequential_reads():
        rows = await ch.query_all(_USER_NAMESPACES, params={"org": org, "uid": user_id})
    return {str(r["namespace"]) for r in rows}


async def rebuild_spellings_by_user(
    org: str,
    user_id: str,
    *,
    deleted_from: Collection[str],
    ch: _CHClient | None = None,
) -> int:
    """Rebuild the spelling counts from the live rows of every namespace that holds a row of
    the user or a copy of one, and of `deleted_from`, those that held one before the caller
    deleted them, so no spelling only the user wrote stays counted. Runs after the steps
    that delete the user's search rows and those built from them, once a refresh pass
    that was running when they were deleted has committed: a pass that starts later reads
    none of them. The delete and the fold, one range of a namespace's keys a statement, run
    under each namespace's claim, which every rebuild holds, so no other rebuild's fold that
    read the user's rows lands after the delete. Returns the roll-up rows deleted;
    SpellingClaimBusy when a claim stays taken past the wait."""
    ch = ch or _default_client()
    namespaces = sorted(await user_namespaces(org, user_id, ch=ch) | set(deleted_from))
    if not namespaces:
        return 0
    await _wait_refresh(ch, spelling_rollup_sql.VIEW)
    params = {"org": org, "ns": namespaces}
    saga, _ = current_saga()
    claims = {spelling_rollup_sql.rebuild_claim(org, ns): ns for ns in namespaces}
    try:
        async with leases.cluster_leases(
            list(claims),
            ttl_s=spelling_rollup_sql.CLAIM_TTL_S,
            wait_s=spelling_rollup_sql.CLAIM_WAIT_S,
            holder=step_holder(saga, leases.default_holder()),
            ch=ch,
        ):
            deleted = await count_then_mutate(
                spelling_rollup_sql.TABLE,
                count_where=ORG_NS,
                mutation="DELETE",
                mutation_where=ORG_NS,
                params=params,
                final=False,
                ch=ch,
            )
            sample = await ch.query_all(
                spelling_rollup_sql.SAMPLE_SQL,
                params={**params, "every": spelling_rollup_sql.SAMPLE_EVERY},
            )
            for sql, fold in spelling_rollup_sql.fold_slices(org, namespaces, sample):
                with statement_timeout(spelling_rollup_sql.FOLD_TIMEOUT_S):
                    await ch.execute(sql, params=fold)
    except leases.LeaseBusy as e:
        raise SpellingClaimBusy(claims[e.name], holder=e.holder, saga=saga) from e
    return deleted


# Raw transcripts outlive their memories unless erased explicitly: every
# memory.set_from_messages call persists the caller's messages verbatim in
# loom.memory_evidence (one row per message, with user_id), and a deferred
# call parks the whole request JSON in loom.memory_extraction_queue until the
# extraction_queue worker replays it. Neither table carries tombstoned_at;
# both are ReplacingMergeTree → ALTER DELETE.
_RAW_EVIDENCE_TABLES = (
    "loom.memory_evidence",
    "loom.memory_extraction_queue",
    "loom.memory_user_corrections",
)


async def delete_raw_evidence_by_user(
    org: str,
    user_id: str,
    *,
    ch: _CHClient | None = None,
) -> int:
    """Hard-delete a user's raw transcripts (evidence rows, queued extraction requests and
    the user corrections read from them) across namespaces. Returns rows deleted."""
    total = 0
    for table in _RAW_EVIDENCE_TABLES:
        total += await count_then_mutate(
            table,
            count_where="org = {org:String} AND user_id = {uid:String}",
            mutation="DELETE",
            mutation_where="org = {org:String} AND user_id = {uid:String}",
            params={"org": org, "uid": user_id},
            ch=ch,
        )
    return total


async def delete_raw_evidence_by_namespace(
    org: str,
    namespace: str | Sequence[str],
    *,
    ch: _CHClient | None = None,
) -> int:
    """Hard-delete a namespace's raw transcripts (evidence rows, queued extraction requests
    and the user corrections read from them). Returns rows deleted."""
    total = 0
    for table in _RAW_EVIDENCE_TABLES:
        total += await count_then_mutate(
            table,
            count_where="org = {org:String} AND namespace = {ns:String}",
            mutation="DELETE",
            mutation_where="org = {org:String} AND namespace = {ns:String}",
            params={"org": org, "ns": namespace},
            ch=ch,
        )
    return total


async def delete_raw_evidence_by_session(
    org: str,
    namespace: str,
    session_id: str,
    *,
    ch: _CHClient | None = None,
) -> int:
    """Hard-delete one session's raw transcript (evidence rows, queued extraction requests
    and the user corrections read from them). Returns rows deleted."""
    where = f"org = {{org:String}} AND {session_pred('session_id')}"
    total = 0
    for table in _RAW_EVIDENCE_TABLES:
        total += await count_then_mutate(
            table,
            count_where=where,
            mutation="DELETE",
            mutation_where=where,
            params={"org": org, "ns": namespace, "sid": session_id},
            ch=ch,
        )
    return total


async def delete_memory_chunks_by_user(
    org: str,
    user_id: str,
    *,
    tombstoned_by: datetime | None = None,
    ch: _CHClient | None = None,
) -> int:
    """Delete the verbatim chunks of a user: the chunks stamped with the
    user, and the no-user ('-') chunks whose parent (namespace, key) pairs are
    the user's, read from loom.memory (tombstoned rows included — the memory
    step runs first and the chunks must follow it, not escape it). Another
    user's chunks of a shared key stay (`CHUNK_KEYS_IN`). The chunks of a summary of
    the user's memories go too, by the summary's agent, user and key."""
    ch = ch or _default_client()
    total = 0
    for part in slices_or_one_empty(await user_key_pairs(org, user_id, ch=ch)):
        total += await delete_scoped(
            "loom.memory_chunks",
            org=org,
            scope_where=CHUNK_KEYS_IN,
            params={"uid": user_id, "keys": part},
            tombstoned_by=tombstoned_by,
            ch=ch,
        )
    identities = (await user_summary_rows(org, user_id, ch=ch)).identities
    # a legacy '-' chunk of the summary too, as the write path retires it as its own
    legacy = {(ns, agent, "-", key) for ns, agent, _, key in identities}
    for rows in chunks(sorted(set(identities) | legacy)):
        total += await delete_scoped(
            "loom.memory_chunks",
            org=org,
            scope_where=SUMMARY_CHUNKS_IN,
            params={"rows": rows},
            tombstoned_by=tombstoned_by,
            ch=ch,
        )
    return total


async def delete_memory_chunks_by_namespace(
    org: str,
    namespace: str | Sequence[str],
    *,
    ch: _CHClient | None = None,
) -> int:
    """Delete every verbatim memory chunk in a namespace."""
    return await delete_scoped(
        "loom.memory_chunks", org=org, scope_where=NS_EQ, params={"ns": namespace}, ch=ch
    )


async def delete_memory_versions_by_namespace(
    org: str,
    namespace: str | Sequence[str],
    *,
    ch: _CHClient | None = None,
) -> int:
    """Hard-delete a namespace's version history (loom.memory_versions).
    The history exists so a rollback can re-insert an old
    head; after erasure that would resurrect erased content, so the rows go,
    not a tombstone."""
    return await delete_scoped(
        "loom.memory_versions", org=org, scope_where=NS_EQ, params={"ns": namespace}, ch=ch
    )


async def delete_memory_versions_by_user(
    org: str,
    user_id: str,
    *,
    ch: _CHClient | None = None,
) -> int:
    """Hard-delete a user's version history across namespaces (see the
    namespace variant), and the versions of a summary that name one of the user's keys,
    which `memory.history` reads and a rollback re-inserts. After the cache steps:
    they find an answer that quoted a summary by its history."""
    ch = ch or _default_client()
    total = await delete_scoped(
        "loom.memory_versions", org=org, scope_where=UID, params={"uid": user_id}, ch=ch
    )
    for params in await consolidated_slices(org, user_id, ch=ch):
        total += await delete_scoped(
            "loom.memory_versions", org=org, scope_where=CONSOLIDATED_IN, params=params, ch=ch
        )
    return total


# A memory's links to code, the PRs and issues it names, its refs from instruction files,
# and the queue of memory writes the link worker reads.
_CODE_LINK_TABLES = (
    "loom.memory_code_links",
    "loom.memory_event_refs",
    "loom.memory_code_link_queue",
    "loom.memory_instruction_refs",
)


_CURSORS = "loom.code_index_state"
_LINK_CURSOR_NS = "memory_code_links"  # the link worker's cursors (`memory_links.MEMORY_CURSOR_NS`)
_LINK_CURSOR_KEYS = ("queue", "backfill", "sweep", "event_backfill", "event_sweep")
_SEEN_PREFIX = "seen/"  # one checkpoint per repository, its name the org and namespace
_NO_MEMORY = "00000000-0000-0000-0000-000000000000"
# A queue position is (queued_at, version, *IDENTITY); backfill's `after` is an IDENTITY,
# sweep's and each `seen/<org>/<namespace>` checkpoint's a link key. event_backfill holds
# an IDENTITY (`after`) and a queue position (`catch_up`); event_sweep's `after` is a ref
# key.
_QUEUED = 2
_ORG, _NS, _UID = (IDENTITY.index(c) for c in ("org", "namespace", "user_id"))
_LINK_ORG, _LINK_NS = (LINK_KEY.index(c) for c in ("org", "namespace"))
_REF_ORG, _REF_NS = (REF_KEY.index(c) for c in ("org", "namespace"))


def _names_erased(who: Sequence[str], org: str, namespaces: set[str], user_id: str) -> bool:
    """Whether the identity `who` (`IDENTITY`) is of an erased memory: of `org`, and of an
    erased namespace or of the erased user."""
    return who[_ORG] == org and (who[_NS] in namespaces or bool(user_id) and who[_UID] == user_id)


def _scrubbed(key: str, value: str, org: str, namespaces: set[str], user_id: str) -> str | None:
    """The link worker's cursor `key` without the erased memories' identity, None when it
    names none. The cursor stays where it was: the identity it drops only re-reads a
    few rows."""
    data = json.loads(value) if value else None
    names = partial(_names_erased, org=org, namespaces=namespaces, user_id=user_id)

    if key == "queue" and isinstance(data, list) and data and names(data[_QUEUED:]):
        return json.dumps(_position_scrubbed(data))
    if key == "event_backfill" and isinstance(data, dict):
        # before the test for `after` below: its catch-up runs once the scan is done and
        # `after` is gone
        scrubbed = dict(data)
        if (after := data.get("after")) and names(after):
            scrubbed["after"] = _identity_scrubbed(after)
        if (catch_up := data.get("catch_up")) and names(catch_up[_QUEUED:]):
            scrubbed["catch_up"] = _position_scrubbed(catch_up)
        return json.dumps(scrubbed) if scrubbed != data else None
    if not isinstance(data, dict) or not (after := data.get("after")):
        return None
    if key == "backfill" and names(after):
        return json.dumps({**data, "after": _identity_scrubbed(after)})
    is_link_key = key == "sweep" or key.startswith(_SEEN_PREFIX)
    if is_link_key and after[_LINK_ORG] == org and (after[_LINK_NS] in namespaces or user_id):
        kept = [_NO_MEMORY if c == "memory_id" else v for c, v in zip(LINK_KEY, after, strict=True)]
        return json.dumps({**data, "after": kept})
    if (
        key == "event_sweep"
        and after[_REF_ORG] == org
        and (after[_REF_NS] in namespaces or user_id)
    ):
        kept = [_NO_MEMORY if c == "memory_id" else v for c, v in zip(REF_KEY, after, strict=True)]
        return json.dumps({**data, "after": kept})
    return None


def _position_scrubbed(position: Sequence[Any]) -> list[Any]:
    """A queue position with its identity blanked: its time and version are kept."""
    return [*position[:_QUEUED], *[""] * len(IDENTITY)]


def _identity_scrubbed(identity: Sequence[str]) -> list[str]:
    """An identity with only its org and namespace kept."""
    return [v if c in ("org", "namespace") else "" for c, v in zip(IDENTITY, identity, strict=True)]


async def _scrub_link_cursors(
    org: str, namespaces: set[str], user_id: str, ch: _CHClient | None
) -> None:
    """Rewrite the link worker's cursors that name an erased memory, and delete every
    older version of them: one not yet merged away may name it while the current one
    does not. Of the per-repository checkpoints it reads `org`'s alone: another org's
    names no memory of this one, and every cursor read costs a synchronous delete."""
    ch = ch or _default_client()
    # The worker writes its cursors under the lease this step holds, and only a sequential
    # read is sure to see its last write: an older version read here would leave the newest
    # one naming the erased memory.
    with sequential_reads():
        rows = await ch.query_all(
            f"SELECT state_key, state_value, version FROM {_CURSORS} FINAL "
            "WHERE org = '' AND namespace = {ns:String} "
            "AND (state_key IN {keys:Array(String)} OR startsWith(state_key, {seen:String}))",
            params={
                "ns": _LINK_CURSOR_NS,
                "keys": list(_LINK_CURSOR_KEYS),
                "seen": f"{_SEEN_PREFIX}{org}/",
            },
        )
    for r in rows:
        version = int(r["version"])
        value = _scrubbed(str(r["state_key"]), str(r["state_value"]), org, namespaces, user_id)
        if value is not None:
            version += 1
            await ch.insert(_CURSORS, [_cursor_row(str(r["state_key"]), value, version)])
        await ch.execute(
            f"DELETE FROM {_CURSORS} WHERE org = '' AND namespace = {{ns:String}} "
            "AND state_key = {key:String} AND version < {v:UInt64} "
            "SETTINGS lightweight_deletes_sync = 2",
            params={"ns": _LINK_CURSOR_NS, "key": r["state_key"], "v": version},
        )
    if pg.enabled():
        await _scrub_rescan_entries(org, namespaces, user_id, ch)


async def _scrub_rescan_entries(
    org: str, namespaces: set[str], user_id: str, ch: _CHClient
) -> None:
    """Under Postgres, the org's rescan entries (`code_link_keys.rescan_key`) whose `after`
    names an erased memory read their range again from its start, and every older version of
    the org's entries is deleted: one insert, and one delete for each group of entries a
    parameter carries, however many entries the org has. An entry's key names a range, never
    a memory."""
    # The worker writes the entries under the lease this step holds, and a sequential read
    # sees its last write, so each version read is the newest: the delete keeps it alone.
    with sequential_reads():
        rows = await ch.query_all(
            f"SELECT state_key, state_value, version FROM {_CURSORS} FINAL "
            "WHERE org = '' AND namespace = {ns:String} "
            "AND startsWith(state_key, {entries:String})",
            params={"ns": _LINK_CURSOR_NS, "entries": rescan_key(org)},
        )
    current: list[tuple[str, int]] = []
    rewritten: list[dict[str, Any]] = []
    for r in rows:
        key, version = str(r["state_key"]), int(r["version"])
        after = json.loads(str(r["state_value"]) or "{}").get("after")
        if after and _names_erased(after, org, namespaces, user_id):
            version += 1
            rewritten.append(_cursor_row(key, "{}", version))
        current.append((key, version))
    if rewritten:
        await ch.insert(_CURSORS, rewritten)
    for part in chunks_multi(sorted(current), widths=_entry_widths):
        await ch.execute(
            f"DELETE FROM {_CURSORS} WHERE org = '' AND namespace = {{ns:String}} "
            "AND state_key IN {keys:Array(String)} "
            "AND (state_key, version) NOT IN {current:Array(Tuple(String, UInt64))} "
            "SETTINGS lightweight_deletes_sync = 2",
            params={"ns": _LINK_CURSOR_NS, "keys": [k for k, _ in part], "current": part},
        )


def _cursor_row(key: str, value: str, version: int) -> dict[str, Any]:
    """A row of the link worker's state (`_CURSORS`)."""
    return {
        "org": "",
        "namespace": _LINK_CURSOR_NS,
        "state_key": key,
        "state_value": value,
        "updated_at": naive_utc_now(),
        "version": version,
    }


def _entry_widths(entry: tuple[str, int]) -> tuple[int, int]:
    """What a rescan entry (key, version) adds to the `keys` and `current` parameters."""
    return rendered_width(entry[0]), rendered_width(entry)


async def _delete_namespace_cursors(org: str, namespaces: set[str], ch: _CHClient) -> None:
    """Under Postgres, the erased namespaces' cursors over their revisions and their rescan
    entries: the next pass reads each namespace from seq 0, past the erased seqs, which
    read empty."""
    keys = sorted(k for ns in namespaces for k in (seq_key(org, ns), rescan_key(org, ns)))
    for part in chunks(keys):
        await ch.execute(
            f"DELETE FROM {_CURSORS} WHERE org = '' AND namespace = {{ns:String}} "
            "AND state_key IN {keys:Array(String)} SETTINGS lightweight_deletes_sync = 2",
            params={"ns": _LINK_CURSOR_NS, "keys": part},
        )


async def delete_code_links_by_namespace(
    org: str,
    namespace: str | Sequence[str],
    *,
    ch: _CHClient | None = None,
) -> int:
    """Hard-delete a namespace's memory-to-code links, PR and issue refs, instruction-file
    refs and queued writes: they carry the memories' keys."""
    n = 0
    for table in _CODE_LINK_TABLES:
        n += await count_then_mutate(
            table,
            count_where="org = {org:String} AND namespace = {ns:String}",
            mutation="DELETE",
            mutation_where="org = {org:String} AND namespace = {ns:String}",
            params={"org": org, "ns": namespace},
            final=False,
            ch=ch,
        )
    names = {namespace} if isinstance(namespace, str) else set(namespace)
    if pg.enabled():
        await _delete_namespace_cursors(org, names, ch or _default_client())
    await _scrub_link_cursors(org, names, "", ch)
    return n


async def delete_code_links_by_user(
    org: str,
    user_id: str,
    *,
    ch: _CHClient | None = None,
) -> int:
    """Hard-delete a user's memory-to-code links, PR and issue refs, instruction-file refs
    and queued writes across namespaces."""
    n = 0
    for table in _CODE_LINK_TABLES:
        n += await count_then_mutate(
            table,
            count_where="org = {org:String} AND user_id = {uid:String}",
            mutation="DELETE",
            mutation_where="org = {org:String} AND user_id = {uid:String}",
            params={"org": org, "uid": user_id},
            final=False,
            ch=ch,
        )
    await _scrub_link_cursors(org, set(), user_id, ch)
    return n


async def delete_derived_facts_by_user(
    org: str,
    user_id: str,
    *,
    ch: _CHClient | None = None,
) -> int:
    """Hard-delete a user's per-occurrence derived facts across namespaces."""
    return await count_then_mutate(
        "loom.derived_facts",
        count_where="org = {org:String} AND user_id = {uid:String}",
        mutation="DELETE",
        mutation_where="org = {org:String} AND user_id = {uid:String}",
        params={"org": org, "uid": user_id},
        final=False,
        ch=ch,
    )


async def delete_memory_reinforcement_by_user(
    org: str,
    user_id: str,
    *,
    ch: _CHClient | None = None,
) -> int:
    """Hard-delete a user's folded reinforcement rows across namespaces."""
    return await count_then_mutate(
        "loom.memory_reinforcement",
        count_where="org = {org:String} AND user_id = {uid:String}",
        mutation="DELETE",
        mutation_where="org = {org:String} AND user_id = {uid:String}",
        params={"org": org, "uid": user_id},
        final=False,
        ch=ch,
    )


async def delete_documents_by_namespace(
    org: str,
    namespace: str | Sequence[str],
    *,
    ch: _CHClient | None = None,
) -> int:
    """Delete the namespace's whole-document rows, every version."""
    return await count_then_mutate(
        "loom.documents",
        count_where=ORG_NS,
        mutation="DELETE",
        mutation_where=ORG_NS,
        params={"org": org, "ns": namespace},
        ch=ch,
    )


# Another writer's live versions of a document whose newest version is the user's:
# what deleting the user's rows would otherwise bring back. `docs` holds the
# documents read before the user's rows are deleted, each as
# `cityHash64(namespace, source_uri)`: nothing bounds a stored URI.
_USERS_DOCUMENTS = (
    "SELECT DISTINCT cityHash64(namespace, source_uri) AS h FROM loom.documents FINAL"
    " WHERE org = {org:String} AND user_id = {uid:String}"
)
_REPLACED_BY_USER = (
    "org = {org:String} AND user_id != {uid:String} AND superseded_at IS NULL"
    " AND cityHash64(namespace, source_uri) IN {docs:Array(UInt64)}"
)


async def supersede_replaced_by_user(
    org: str, user_id: str, *, stamped_before: datetime | None = None, ch: _CHClient
) -> None:
    """Supersede another writer's versions that one of the user's replaced, so none reads
    as live again once the user's rows are deleted. With `stamped_before`, only where the
    user's version was superseded by then (`stamped.delete_stamped`)."""
    newest = _USERS_DOCUMENTS
    params: dict[str, Any] = {"org": org, "uid": user_id}
    if stamped_before is not None:
        newest += " AND superseded_at <= {cut:DateTime}"
        params["cut"] = stamped_before
    for part in chunks(hashes(await ch.query_all(newest, params=params))):
        await count_then_mutate(
            "loom.documents",
            count_where=_REPLACED_BY_USER,
            mutation="UPDATE superseded_at = {now:DateTime}",
            mutation_where=_REPLACED_BY_USER,
            params={"org": org, "uid": user_id, "docs": part},
            final=False,  # those versions are hidden under FINAL until the delete
            ch=ch,
        )


async def delete_documents_by_user(
    org: str,
    user_id: str,
    *,
    ch: _CHClient | None = None,
) -> int:
    """Delete every version of the documents the user wrote, in any namespace of the org,
    after superseding another writer's versions that one of theirs replaced."""
    ch = ch or _default_client()
    await supersede_replaced_by_user(org, user_id, ch=ch)
    return await count_then_mutate(
        "loom.documents",
        count_where=ORG_UID,
        mutation="DELETE",
        mutation_where=ORG_UID,
        params={"org": org, "uid": user_id},
        final=False,  # every version the user wrote, the replaced ones too
        ch=ch,
    )


# The (namespace, sha256) of every original the user wrote that no other writer's
# live document shares (two documents with the same bytes share one row), read
# from the record of their uploads (`loom.blob_uploads`: a document version that
# named one may since have been replaced and merged away) and from their
# documents, originals and extraction artifacts alike, so bytes whose catalog
# row never landed are found too.
_USERS_OWN_ORIGINALS = (
    "SELECT DISTINCT namespace, sha FROM ("
    " SELECT namespace, toString(sha256) AS sha FROM loom.blob_uploads"
    " WHERE org = {org:String} AND user_id = {uid:String}"
    " UNION ALL SELECT namespace, blob_path AS sha FROM loom.documents"
    " WHERE org = {org:String} AND user_id = {uid:String} AND blob_path != ''"
    " UNION ALL SELECT namespace, artifact_sha256 AS sha FROM loom.documents"
    " WHERE org = {org:String} AND user_id = {uid:String} AND artifact_sha256 != '')"
    # Not one another writer still needs: the original or artifact of their live
    # document, an original their unexpired upload or open ingest job holds.
    " WHERE (namespace, sha) NOT IN ("
    " SELECT namespace, blob_path FROM loom.documents FINAL"
    " WHERE org = {org:String} AND user_id != {uid:String} AND blob_path != ''"
    " AND superseded_at IS NULL"
    " UNION ALL SELECT namespace, artifact_sha256 FROM loom.documents FINAL"
    " WHERE org = {org:String} AND user_id != {uid:String} AND artifact_sha256 != ''"
    " AND superseded_at IS NULL"
    " UNION ALL SELECT namespace, toString(sha256) FROM loom.knowledge_uploads"
    " WHERE org = {org:String} AND user_id != {uid:String} AND expires_at > now64(3)"
    " UNION ALL SELECT namespace, toString(sha256) FROM loom.knowledge_ingestions FINAL"
    " WHERE org = {org:String} AND user_id != {uid:String}"
    " AND state IN ('pending', 'processing'))"
)
# The catalog rows of those originals, by the pairs bound: reading the subquery
# again could name rows whose objects the step did not delete.
_USERS_OWN_BLOBS = (
    "org = {org:String} AND (namespace, toString(sha256)) IN {pairs:Array(Tuple(String, String))}"
)
_USERS_UNERASED = ORG_UID + " AND blob_path != '' AND blob_erased_at IS NULL"
_Original = tuple[str, str]  # (namespace, sha)


async def _erasure_bucket(scope_where: str, params: dict[str, object], ch: _CHClient) -> str:
    """The bucket the scope's objects are deleted from ('' for none configured).
    The step fails closed when a row of the scope names an object it cannot
    reach: no bucket is configured, or the row's object lies outside the
    configured bucket and prefix (written under a former setting)."""
    bucket = settings.document_s3_bucket
    root = object_store.Location(bucket, object_store.root_prefix()).uri()
    row = await ch.query_one(
        "SELECT countIf(location != '') AS stored,"
        # Four segments below the root, as Loom lays a key out; not matched to the scope.
        " countIf(location != '' AND NOT (startsWith(location, {root:String}) AND"
        " length(splitByChar('/', substring(location, length({root:String}) + 1))) = 4))"
        " AS elsewhere"
        f" FROM loom.document_blobs WHERE {scope_where}",
        params={**params, "root": root},
    )
    stored = int((row or {}).get("stored") or 0)
    elsewhere = int((row or {}).get("elsewhere") or 0)
    if stored and not bucket:
        raise RuntimeError(
            "originals of this scope are in an object store and LOOM_DOCUMENT_S3_BUCKET is unset"
        )
    if elsewhere:
        raise RuntimeError(
            f"{elsewhere} original(s) of this scope are outside LOOM_DOCUMENT_S3_BUCKET and"
            " LOOM_DOCUMENT_S3_PREFIX"
        )
    return bucket


async def _listed(
    org: str, pairs: list[_Original], bucket: str
) -> tuple[list[str], list[list[str]]]:
    """Each original's prefix of `pairs` and the keys listed under it; a prefix holds
    a write or two, and the listings share the store's listing threads."""
    prefixes = [object_store.original_prefix(org, ns, sha) for ns, sha in pairs]
    found = await gather_or_cancel(*(object_store.keys_under(bucket, p) for p in prefixes))
    return prefixes, found


# The objects other users' uploads of the same bytes stored or are about to store.
# A record is in before its object, so a read that starts after a listing holds the
# record of every object listed. A record with no location (an older build's) keeps
# nothing. A record younger than the sweep's minimum age may belong to a write whose
# catalog row is still to land: that age outlasts a write.
_OTHERS_UPLOADS = (
    "SELECT namespace, toString(sha256) AS sha, location,"
    " max(created_at) > now64(3) - toIntervalSecond({age:UInt32}) AS young"
    " FROM loom.blob_uploads"
    " WHERE org = {org:String} AND user_id != {uid:String}"
    " AND (namespace, toString(sha256)) IN {pairs:Array(Tuple(String, String))}"
    " AND location != ''"
    " GROUP BY namespace, sha, location"
)


class _Upload(NamedTuple):
    original: _Original
    location: str
    young: bool


async def _others_uploads(
    org: str, user_id: str, pairs: list[_Original], ch: _CHClient
) -> list[_Upload]:
    """The objects other users' upload records of `pairs` locate."""
    rows = await ch.query_all(
        _OTHERS_UPLOADS,
        params={
            "org": org,
            "uid": user_id,
            "pairs": pairs,
            "age": settings.document_blob_min_age_seconds,
        },
    )
    return [
        _Upload((str(r["namespace"]), str(r["sha"])), str(r["location"]), bool(r["young"]))
        for r in rows
    ]


async def _others_locations(
    org: str, user_id: str, pairs: list[_Original], ch: _CHClient
) -> set[str]:
    return {u.location for u in await _others_uploads(org, user_id, pairs, ch)}


async def _named(org: str, pairs: list[_Original], ch: _CHClient) -> set[tuple[_Original, str]]:
    """The objects the catalog rows of `pairs` name, with their original."""
    rows = await ch.query_all(
        "SELECT DISTINCT namespace, toString(sha256) AS sha, location FROM loom.document_blobs"
        f" WHERE {_USERS_OWN_BLOBS} AND location != ''",
        params={"org": org, "pairs": pairs},
    )
    return {((str(r["namespace"]), str(r["sha"])), str(r["location"])) for r in rows}


async def _erase_user_objects(
    org: str, user_id: str, pairs: list[_Original], bucket: str, ch: _CHClient
) -> list[str]:
    """Delete every object holding bytes of the originals `pairs` names (each write
    of them, named by a row or not) but those another user's upload record locates,
    and check the store kept none it deleted. Returns the locations deleted."""
    prefixes, found = await _listed(org, pairs, bucket)
    others = await _others_locations(org, user_id, pairs, ch)  # after the listing it decides
    doomed = [
        k for keys in found for k in keys if object_store.Location(bucket, k).uri() not in others
    ]
    await object_store.delete(bucket, doomed)
    # Only the deleted keys are recounted: another user's write may land under a prefix.
    gone = set(doomed)
    touched = [p for p, keys in zip(prefixes, found, strict=True) if gone.intersection(keys)]
    again = await gather_or_cancel(*(object_store.keys_under(bucket, p) for p in touched))
    left = len(gone.intersection(k for keys in again for k in keys))
    if left:
        raise object_store.ObjectStoreError(
            f"the object store still holds {left} erased object(s)", operation="erase"
        )
    return [object_store.Location(bucket, k).uri() for k in doomed]


async def _kept(
    org: str, user_id: str, pairs: list[_Original], ch: _CHClient
) -> dict[_Original, set[str]]:
    """The writes the delete of `pairs`' catalog rows keeps, by original: each one
    another user's upload record locates, where a row read here names it or the record
    is young enough that its row may still land. The rows are read first: a row's
    record is in before it. A write is its id, the last segment of its location: a
    uuid, so one id is one write."""
    named = await _named(org, pairs, ch)
    kept: dict[_Original, set[str]] = {}
    for up in await _others_uploads(org, user_id, pairs, ch):
        if up.young or (up.original, up.location) in named:
            kept.setdefault(up.original, set()).add(up.location.rsplit("/", 1)[-1])
    return kept


async def _delete_user_rows(
    org: str, user_id: str, pairs: list[_Original], bucket: str, ch: _CHClient
) -> int:
    """Delete the catalog rows of `pairs` but those naming a write another user's
    upload record locates, so that user's row stays while their document is still to
    land. The kept writes are read right before the mutation and bound by value, as a
    replicated table refuses a subquery in a mutation. An old record binds a write only
    when a row names it; a young one binds its write either way, so an original binds
    one write per upload other users made of it within the sweep's minimum age. The
    batch splits where those outgrow one parameter, each later part read again right
    before its delete. One original's writes alone (about 1,800 of them) fail the step
    until they age."""
    kept = await _kept(org, user_id, pairs, ch) if bucket else {}

    def widths(pair: _Original) -> tuple[int, int]:
        return rendered_width(pair), sum(rendered_width(w) for w in kept.get(pair, ()))

    where = _USERS_OWN_BLOBS + " AND splitByChar('/', location)[-1] NOT IN {kept:Array(String)}"
    n = 0
    for i, part in enumerate(chunks_multi(pairs, widths=widths)):
        part_kept = await _kept(org, user_id, part, ch) if bucket and i else kept
        keep = sorted({w for pair in part for w in part_kept.get(pair, ())})
        if not fits(keep):
            raise RuntimeError(
                f"other users' uploads keep {len(keep)} writes of {len(part)} original(s),"
                " more than one ClickHouse parameter carries: each upload of the same bytes"
                f" in the last {settings.document_blob_min_age_seconds} s keeps one; retry"
                " once they are older"
            )
        # A mutation: a row from before a store switch holds its bytes in `data`.
        n += await count_then_mutate(
            "loom.document_blobs",
            count_where=where,
            mutation="DELETE",
            mutation_where=where,
            params={"org": org, "pairs": part, "kept": keep},
            final=False,
            ch=ch,
        )
    return n


async def _clear_unnamed_user_objects(
    org: str, user_id: str, pairs: list[_Original], bucket: str, ch: _CHClient
) -> list[str]:
    """After the batch's rows are gone: delete the objects under `pairs`' prefixes
    that no catalog row names and no other user's upload record locates. A write
    whose row the mutation took is one; a write whose row is in by the read below
    keeps its object, and so does another user's write still in flight. Returns the
    locations deleted."""
    _, found = await _listed(org, pairs, bucket)
    keys = [k for listed in found for k in listed]
    if not keys:
        return []
    # Both reads after the listing they decide.
    keep = {loc for _, loc in await _named(org, pairs, ch)}
    keep |= await _others_locations(org, user_id, pairs, ch)
    unnamed = [k for k in keys if object_store.Location(bucket, k).uri() not in keep]
    await object_store.delete(bucket, unnamed)
    return [object_store.Location(bucket, k).uri() for k in unnamed]


async def _delete_rows_naming(
    org: str, pairs: list[_Original], gone: list[str], ch: _CHClient
) -> int:
    """Delete the catalog rows of `pairs` naming an object the step deleted: a write
    of the user's bytes, or one with no record, whose row landed after the mutation.
    Left, it would be the original's latest row, and every document of those bytes,
    another user's too, would answer 410. Usually none: no mutation is sent."""
    where = _USERS_OWN_BLOBS + " AND location IN {gone:Array(String)}"
    n = 0
    for part in chunks(gone):
        n += await count_then_mutate(
            "loom.document_blobs",
            count_where=where,
            mutation="DELETE",
            mutation_where=where,
            params={"org": org, "pairs": pairs, "gone": part},
            final=False,
            ch=ch,
        )
    return n


async def erase_blobs_by_user(org: str, user_id: str, *, ch: _CHClient | None = None) -> int:
    """Delete the user's uploaded originals no other writer shares (their
    objects first, then the rows naming them), stamp `blob_erased_at` on every
    document of the user's that had one, then delete the record of their
    uploads. Returns the catalog rows deleted.

    The originals are the user's while no other writer's live document names
    the same bytes; each batch is read again right before its delete. Another
    user's upload of the same bytes whose document has not landed yet keeps its
    object and its catalog row, which that user's upload record locates. A write
    whose record carries no location loses them (a service's write records nothing;
    an older build's record has no location), as does any write with the ClickHouse
    store, where the bytes are the row the step deletes.

    Every read runs with sequential consistency: the pairs decide what is
    deleted and the counts decide whether a delete is sent, while the upload
    records go by user id at the end, so a replica behind a fresh upload would
    leave its bytes with nothing left to find them by."""
    ch = ch or _default_client()
    with sequential_reads():
        n = await _erase_user_originals_by_batch(org, user_id, ch)
        await count_then_mutate(
            "loom.documents",
            count_where=_USERS_UNERASED,
            mutation="UPDATE blob_erased_at = {now:DateTime}",
            mutation_where=_USERS_UNERASED,
            params={"org": org, "uid": user_id},
            ch=ch,
        )
        await count_then_mutate(
            "loom.blob_uploads",
            count_where=ORG_UID,
            mutation="DELETE",
            mutation_where=ORG_UID,
            params={"org": org, "uid": user_id},
            final=False,
            ch=ch,
        )
    return n


async def _still_own(
    org: str, user_id: str, pairs: list[_Original], ch: _CHClient
) -> list[_Original]:
    """The originals of `pairs` that are still the user's alone. Under the Postgres
    authority another writer's commit whose document row has not landed (owed, or
    parked) may name one; it is read before ClickHouse, so a row it publishes in
    between is read there."""
    owed = await _others_owed_originals(org, user_id, pairs)
    rows = await ch.query_all(
        f"SELECT namespace, sha FROM ({_USERS_OWN_ORIGINALS})"
        " WHERE (namespace, sha) IN {pairs:Array(Tuple(String, String))}",
        params={"org": org, "uid": user_id, "pairs": pairs},
    )
    return sorted(pair for r in rows if (pair := (str(r["namespace"]), str(r["sha"]))) not in owed)


async def _others_owed_originals(org: str, user_id: str, pairs: list[_Original]) -> set[_Original]:
    """Under the Postgres authority, which of `pairs` (namespace, sha) the originals and
    extraction artifacts of other writers' unpublished commits in the org are, or the
    originals their open ingestion jobs read: one batch's worth at most, however many
    deliveries or jobs are open."""
    # No delivery or job holds an org, or a namespace, Postgres cannot store.
    pairs = [p for p in pairs if not pg.unstorable(list(p))]
    if not pg.enabled() or pg.unstorable([org]) or not pairs:
        return set()
    in_pairs = "(namespace, sha) IN (SELECT * FROM unnest($2::text[], $3::text[]))"
    args: list[Any] = [org, [p[0] for p in pairs], [p[1] for p in pairs]]
    others = ""
    if not pg.unstorable([user_id]):  # else no row is this user's: every one is another's
        others = " AND user_id <> $4"
        args.append(user_id)
    rows = await pg.fetch(
        f"SELECT namespace, sha FROM loom.knowledge_deliveries, {OWED_SHAS} AS sha "
        f"WHERE org = $1 AND {NEEDS_ORIGINAL} AND {in_pairs}{others} "
        "UNION SELECT namespace, sha FROM (SELECT namespace, row->>'sha256' AS sha "
        f"FROM loom.knowledge_jobs WHERE org = $1 AND {OPEN_JOB}{others}) AS j "
        f"WHERE {in_pairs}",
        *args,
    )
    return {(str(r["namespace"]), str(r["sha"])) for r in rows}


async def _erase_user_originals_by_batch(org: str, user_id: str, ch: _CHClient) -> int:
    """The user's originals, read, then a batch at a time, each batch read again right
    before it is deleted, so an original another writer's document named since stays.
    With a bucket, its objects go before and after its rows, but for the writes other
    users' upload records locate, which keep their objects and rows; a row left naming
    a deleted object goes last."""
    rows = await ch.query_all(_USERS_OWN_ORIGINALS, params={"org": org, "uid": user_id})
    pairs = sorted((str(r["namespace"]), str(r["sha"])) for r in rows)
    n = 0
    # As many originals per statement as one bound parameter carries.
    for part in chunks(pairs):
        batch = await _still_own(org, user_id, part, ch)
        if not batch:
            continue
        bucket = await _erasure_bucket(_USERS_OWN_BLOBS, {"org": org, "pairs": batch}, ch)
        gone: list[str] = []
        if bucket:
            gone = await _erase_user_objects(org, user_id, batch, bucket, ch)
        n += await _delete_user_rows(org, user_id, batch, bucket, ch)
        if bucket:
            gone += await _clear_unnamed_user_objects(org, user_id, batch, bucket, ch)
            n += await _delete_rows_naming(org, batch, gone, ch)
    return n


# The documents of the scope whose original has not been erased yet. One
# predicate for the stamp; a list scope binds as an Array, as
# `count_then_mutate` rewrites it — a list bound to `{ns:String}` is the
# literal "['a', 'b']" and matches nothing.
_UNERASED_BLOBS = (
    "org = {org:String} AND namespace IN {ns:Array(String)}"
    " AND blob_path != '' AND blob_erased_at IS NULL"
)


async def delete_document_blobs_by_namespace(
    org: str, namespace: str | Sequence[str], *, ch: _CHClient | None = None
) -> int:
    """Every uploaded original stored for the scope: every object of the scope
    under its prefixes, then the loom.document_blobs rows."""
    ch = ch or _default_client()
    names = namespaces_of(namespace)
    scope = "org = {org:String} AND " + NS_IN
    # Sequential: a replica behind a row naming an object outside the bucket
    # would let the step pass instead of failing closed.
    with sequential_reads():
        bucket = await _erasure_bucket(scope, {"org": org, "ns": names}, ch)
    if bucket:
        own = set(names)
        await object_store.delete_under(
            bucket,
            [object_store.namespace_prefix(org, n) for n in names],
            owned=lambda key: object_store.in_namespaces(key, org, own),
        )
    return await delete_scoped(
        "loom.document_blobs", org=org, scope_where=NS_EQ, params={"ns": namespace}, ch=ch
    )


async def delete_blob_uploads_by_namespace(
    org: str, namespace: str | Sequence[str], *, ch: _CHClient | None = None
) -> int:
    """The record of who uploaded the scope's originals (loom.blob_uploads)."""
    return await delete_scoped(
        "loom.blob_uploads", org=org, scope_where=NS_EQ, params={"ns": namespace}, ch=ch
    )


async def stamp_blobs_erased(
    org: str, namespace: str | Sequence[str], *, ch: _CHClient | None = None
) -> int:
    """Stamp `blob_erased_at` on the scope's documents whose originals were
    deleted, when any is unstamped: counted, then a mutation tagged and awaited
    like every other saga statement, so a resumed step waits for its own
    pending stamp."""
    return await count_then_mutate(
        "loom.documents",
        count_where=_UNERASED_BLOBS,
        mutation="UPDATE blob_erased_at = {now:DateTime}",
        mutation_where=_UNERASED_BLOBS,
        params={"org": org, "ns": namespaces_of(namespace)},
        ch=ch,
    )


# The ingestion tables (`loom.knowledge_uploads`, `loom.knowledge_ingestions`,
# `loom.knowledge_ingest_cancels`): a file name, a title, a description and
# metadata, and who asked, so they go with the documents of the scope; and the
# datasets an ingest typed from the file's tables (`loom.datasets`,
# `loom.dataset_rows`), the file's cell values.
_INGESTION_TABLES = (
    "loom.knowledge_uploads",
    "loom.knowledge_ingestions",
    "loom.knowledge_ingest_cancels",
    "loom.datasets",
    "loom.dataset_rows",
)


async def delete_ingestions_by_namespace(
    org: str, namespace: str | Sequence[str], *, ch: _CHClient | None = None
) -> int:
    n = 0
    for table in _INGESTION_TABLES:
        n += await delete_scoped(table, org=org, scope_where=NS_EQ, params={"ns": namespace}, ch=ch)
    return n


# A cancel the user asked for on another writer's open job still cancels it: the
# row is copied without the user's identity before the user's rows go.
_KEEP_OTHERS_CANCELS = (
    "INSERT INTO loom.knowledge_ingest_cancels (org, namespace, ingestion_id, requested_at)"
    " SELECT org, namespace, ingestion_id, requested_at FROM loom.knowledge_ingest_cancels"
    " WHERE org = {org:String} AND user_id = {uid:String}"
    " AND (namespace, ingestion_id) IN ("
    "SELECT namespace, ingestion_id FROM loom.knowledge_ingestions FINAL"
    " WHERE org = {org:String} AND user_id != {uid:String}"
    " AND state IN {open:Array(String)})"
)


async def delete_ingestions_by_user(org: str, user_id: str, *, ch: _CHClient | None = None) -> int:
    ch = ch or _default_client()
    # Sequential: a replica behind the cancel or the job would copy nothing, and the
    # delete below still takes the cancel.
    with sequential_reads():
        await ch.execute(
            _KEEP_OTHERS_CANCELS, params={"org": org, "uid": user_id, "open": list(OPEN_STATES)}
        )
    n = 0
    for table in _INGESTION_TABLES:
        n += await count_then_mutate(
            table,
            count_where=ORG_UID,
            mutation="DELETE",
            mutation_where=ORG_UID,
            params={"org": org, "uid": user_id},
            final=False,
            ch=ch,
        )
    return n
