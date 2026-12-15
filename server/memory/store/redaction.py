"""The in-place redaction of a historical memory version, of every profile
version built from that memory (live heads included), and of every derived copy
of their text.

A redaction replaces content bytes and keeps rows, so audit, history and
lineage still see that a version existed, who wrote it and when. What holds
the text of a version, and what this module scrubs:

  loom.memory / loom.memory_versions, the version row itself:
    `value`, `value_json` (the FINAL projection serves it while it is populated
    and `value` holds no object), `evidence` (a quote of the value),
    `rejection_reason` (a reviewer's words about the value, which can quote it; the
    row stays `rejected`), `entities` and `concepts` (terms extracted from it).
    `value_preview` is MATERIALIZED from `value` and is recomputed by the mutation.
  loom.memory_embeddings, one row per identity, key, scope and model
    (`content_excerpt` and its lc/stem/lemma forms, `embedding`, `entities`,
    `concepts`), and loom.memory_chunks, the verbatim chunks of a long value
    (`content`, `caption`, `embedding`):
    these are keyed per key, not per version, and hold the text of whichever
    version wrote them. Every row of the key that does not hold the live head's
    text is deleted: an embedding row judged by its real content hash (64
    lowercase hex) against the live head's, by its excerpt otherwise, a chunk by
    the chunks ClickHouse holds as live, or under Postgres, for a `memory.set`
    chunk, by the chunks the authority's live heads of the key write. That takes
    superseded versions merges have not dropped yet, retired chunks, and, when
    the key has no live head (it was deleted first, as a redaction of the newest
    text requires), all of them. The rows serving the live head are never
    touched, nor an embedding row a newer write stamped after the redaction
    began, unless it carries the redacted text, nor a fence that holds no text
    at all. Chunks carry no version: a write landing between the head read and
    the purge loses its chunks until it is written again.
  loom.memory_code_links, the key's links to code: a link made from another
    value of the key (a superseded or deleted row, or one the worker has not
    relinked yet) may hold `suggestion`, a rewrite of that value's text; it is
    blanked. The links made from the live head's value keep theirs.
  loom.shared and loom.shared_versions, a copy promoted from the key: every version
    whose `value` is the redacted text is scrubbed in both tables and the key's search
    rows (scope 'shared') below the next shared version after the copy, or all of them
    for the newest, are deleted, unless the live head holds the text too
    (`shared_copies`, `scrub_shared_copies`). A version a merge of loom.shared folded
    away is found in loom.shared_versions. A copy an earlier redact scrubbed is reached
    again. Writes
    racing the redaction are listed on docs/features/memory/history-and-provenance.md.
  loom.memory_records, loom.memory_record_versions, loom.memory_record_fields and
    loom.memory_record_conflicts, a decision's typed record: `decision.record` writes
    the version's row and a record of the same fields under the same key and writer.
    The records of the redacted versions (`redaction_lineage.records_of_versions`) are
    deleted from the four tables, a conflict row by either record it names
    (`decision_record_scrubs`). The live head's record stays. A record of another
    schema that a caller wrote with `memory.record.write`, and one
    `memory.set_from_messages` projected from a transcript, are no version's copy.
  The user's profiles built from the memory: a profile worker writes what a
    model made of the user's facts and names the facts it read in the row's
    trace (`profile.fold:<label>:<memory ids>`). Every version whose trace
    names the redacted memory is scrubbed the same way, head included, since a
    trace names the memory and not its version (`profile_keys_built_from`).

Out of scope, with the reason:
  `tags`, `files`: caller-supplied labels, not the value's text.
  `content_sha256`: a hash, kept so audit rows still verify.
  loom.memory_evidence: the source transcript a fact was extracted from, not
    the memory; erasure owns it.
  memory_belief_sources, memory_chunk_sources: links by id and hash, no text.
  loom.memory_event_refs: a branch ref holds one token of the text it was made from
    (a name with a `/`, `-` or `_`). A ref of text the key no longer holds is a
    tombstone, which the ref sweep purges after `tombstone_purge.TOMBSTONE_DAYS` (seven
    days); erasure covers the table.
  The entity graph tables: another plane, with its own erasure steps.
  The answer cache and the ask precedents quoting the key are deleted by the
  memory.redact handler.
  Stored idempotency answers (24 hours) may quote the text in a peer's excerpt:
    a replay of the same request with the same key, by its own caller; an
    erasure removes them.

The version rows are rewritten with ALTER UPDATE (mutations_sync = 2). Each
derived-row purge has a count twin over the same predicate, so
a second run finds nothing.
"""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any, NamedTuple
from uuid import UUID

from server.core import pg
from server.core.ch import sequential_reads
from server.core.repo_base import _CHClient, _default_client
from server.core.vectors.index import state as index_state
from server.memory.domain.decision_schema import SCHEMA_NAME
from server.memory.domain.delete_marks import TRACE_BODY_SQL
from server.memory.domain.redaction_lineage import (
    REDACTED_VALUE,
    RecordStamp,
    Version,
    is_content_hash,
    later_copies,
)
from server.memory.domain.search_types import SHARED_AGENT
from server.memory.domain.set_chunk_session import set_chunk_session_id
from server.memory.domain.vector_index import MEMORY_INDEX
from server.memory.store import pg_memory
from server.memory.store.rows import IdentityKey
from server.memory.store.sql import _SEQUENTIAL

# Each rewrite is spelled out per table, so the mutation inventory test sees it.
_MEMORY_SCRUB = """ALTER TABLE loom.memory UPDATE
    value = '"[REDACTED]"', value_json = '{}', evidence = '', rejection_reason = '',
    entities = [], concepts = []"""
_VERSIONS_SCRUB = """ALTER TABLE loom.memory_versions UPDATE
    value = '"[REDACTED]"', value_json = '{}', evidence = '', rejection_reason = '',
    entities = [], concepts = []"""
# The derived rows that do not serve the live head are deleted, not rewritten:
# an UPDATE of memory_embeddings leaves patch parts that switch the fact leg's
# codes-first read off, and the erasure purges delete these tables the same
# way (a lightweight DELETE writes only the row mask; the bytes leave at the
# part's next merge).
_EMBEDDINGS_PURGE = "DELETE FROM loom.memory_embeddings"
_PURGE_ACTOR = "process:memory-redact"
_CHUNKS_PURGE = "DELETE FROM loom.memory_chunks"
# A decision's record is deleted whole, as the version's other derived rows are: the
# redacted version row is the marker that a version existed.
_RECORDS_PURGE = "DELETE FROM loom.memory_records"
_RECORD_VERSIONS_PURGE = "DELETE FROM loom.memory_record_versions"
_RECORD_FIELDS_PURGE = "DELETE FROM loom.memory_record_fields"
_RECORD_CONFLICTS_PURGE = "DELETE FROM loom.memory_record_conflicts"
# A key's decision records: the sort-key prefix of loom.memory_records,
# loom.memory_record_versions and loom.memory_record_conflicts.
_DECISION_KEY = (
    "org = {org:String} AND namespace = {ns:String} AND schema_name = {schema:String} "
    "AND memory_key = {key:String}"
)
_LINKS_SCRUB = "ALTER TABLE loom.memory_code_links UPDATE suggestion = '', judged_hash = ''"
_SHARED_SCRUB = """ALTER TABLE loom.shared UPDATE value = '"[REDACTED]"'"""
# The history of shared copies holds each version too: `loom.shared_versions_mv` copies
# an insert, never a mutation.
_SHARED_VERSIONS_SCRUB = """ALTER TABLE loom.shared_versions UPDATE value = '"[REDACTED]"'"""
_MARK_REDACTED = ", redacted_at = {ts:DateTime}, redaction_reason = {rb:String}"
# The user's profile versions whose trace names the memory among those they were
# built from (`profile.fold:<label>:<id>,<id>,...`, a move's marker after it).
# Redacted versions count too: a retried redact must reach the same profile keys as the
# call that failed. The builders write only under agent '-', which lets the sort key
# prune to the user.
_BUILT_FROM = f"""namespace = {{ns:String}} AND agent = '-' AND user_id = {{u:String}}
  AND memory_type = 'profile'
  AND startsWith(source_trace, 'profile.fold:')
  AND has(splitByRegexp('[:,]', {TRACE_BODY_SQL}), toString({{mid:UUID}}))"""
# A version the scrub has yet to clear: not redacted, or redacted with its rejection
# reason left, as a build one release behind leaves it.
_UNSCRUBBED = "(redacted_at IS NULL OR rejection_reason != '')"
# The named version and the later versions of its key that copy its text (`copies`,
# `redaction_lineage.later_copies`), by the key; the profile versions built from the
# memory. The named version takes the latest call's time and reason; a copy or a profile
# version already scrubbed keeps its first.
_REDACTED_ROWS = (
    "org = {org:String}\n"
    "  AND ((namespace = {ns:String} AND agent = {agent:String} AND user_id = {u:String}"
    " AND session_id = {sid:String} AND memory_key = {key:String} AND memory_id = {mid:UUID}"
    " AND (version = {v:UInt64} OR (version IN {copies:Array(UInt64)} AND " + _UNSCRUBBED + ")))"
    " OR (" + _UNSCRUBBED + " AND " + _BUILT_FROM + "))"
)


@dataclass(frozen=True)
class Scrub:
    """One table's rewrite: `update` is the ALTER ... UPDATE or DELETE FROM
    head, and `where` selects the rows that still hold text."""

    table: str
    update: str
    where: str
    params: dict[str, Any] = field(default_factory=dict)

    def count_sql(self) -> str:
        return f"SELECT count() AS n FROM {self.table} WHERE {self.where}"

    def update_sql(self) -> str:
        sync = "mutations_sync" if self.update.startswith("ALTER") else "lightweight_deletes_sync"
        return f"{self.update}\nWHERE {self.where}\nSETTINGS {sync} = 2"


async def run_scrubs(
    scrubs: list[Scrub], *, apply: bool, ch: _CHClient | None = None
) -> dict[str, int]:
    """Rows holding text per table; with `apply`, rewrite them (a table whose
    count is 0 is not rewritten). A delete of search documents is followed by a purge
    request for their namespace: the memory vector index holds copies of their
    vectors, which its next audit drops with a rebuild. Until then no search serves
    one, since a search takes its rows from `loom.memory_embeddings`."""
    ch = ch or _default_client()
    counts: dict[str, int] = {}
    for s in scrubs:
        row = await ch.query_one(s.count_sql(), params=s.params)
        n = int((row or {}).get("n") or 0)
        counts[s.table] = counts.get(s.table, 0) + n
        if apply and n:
            await ch.execute(s.update_sql(), params=s.params)
            if s.update == _EMBEDDINGS_PURGE:
                await index_state.request_purge(
                    MEMORY_INDEX, s.params["org"], s.params["ns"], actor=_PURGE_ACTOR, ch=ch
                )
    return counts


async def delete_by_key(
    table: str, where: str, params: dict[str, Any], *, ch: _CHClient | None = None
) -> int:
    """Delete `table`'s rows matching `where`; the number deleted (none: no
    mutation is issued)."""
    counts = await run_scrubs(
        [Scrub(table, f"ALTER TABLE {table} DELETE", where, params)], apply=True, ch=ch
    )
    return counts[table]


async def delete_llm_response_cache_by_key(
    org: str, memory_key: str, *, ch: _CHClient | None = None
) -> int:
    """`memory.redact`: every cached answer whose window held the redacted
    key leaves with the value it quoted."""
    return await delete_by_key(
        "loom.llm_response_cache",
        "org = {org:String} AND has(window_keys, {key:String})",
        {"org": org, "key": memory_key},
        ch=ch,
    )


async def delete_code_answers_by_key(
    org: str, memory_key: str, *, ch: _CHClient | None = None
) -> int:
    """`memory.redact`: every cached code.ask answer whose memory excerpts held the
    redacted key, its tombstone versions included. The count that decides whether to
    delete reads sequentially, so it sees an answer another replica just stored. A
    lightweight delete, gone from every replica's reads when this returns: the table
    carries a vector column a mutation would rewrite."""
    where = "org = {org:String} AND has(memory_keys, {key:String})"
    scrub = Scrub(
        "loom.code_answers", "DELETE FROM loom.code_answers", where, {"org": org, "key": memory_key}
    )
    with sequential_reads():
        counts = await run_scrubs([scrub], apply=True, ch=ch)
    return counts["loom.code_answers"]


async def delete_code_answers_quoting(
    org: str, keys: list[str], *, ch: _CHClient | None = None
) -> None:
    """Every cached code.ask answer whose memory excerpts held any of `keys`: one
    lightweight delete, which the asking request does not wait on."""
    await (ch or _default_client()).execute(
        "DELETE FROM loom.code_answers "
        "WHERE org = {org:String} AND hasAny(memory_keys, {keys:Array(String)}) "
        "SETTINGS lightweight_deletes_sync = 0",
        params={"org": org, "keys": keys},
    )


async def keys_redacted(
    org: str, namespace: str, keys: list[str], *, ch: _CHClient | None = None
) -> bool:
    """Whether any of `keys` in `namespace` has a redacted version. Read sequentially:
    a stamp another replica just wrote must be seen."""
    ch = ch or _default_client()
    with sequential_reads():
        row = await ch.query_one(
            "SELECT 1 AS hit FROM loom.memory_versions "
            "WHERE org = {org:String} AND namespace = {ns:String} "
            "AND memory_key IN {keys:Array(String)} AND redacted_at IS NOT NULL LIMIT 1",
            params={"org": org, "ns": namespace, "keys": keys},
        )
    return row is not None


async def delete_ask_precedents_by_key(
    org: str, memory_key: str, *, ch: _CHClient | None = None
) -> int:
    """`memory.redact`: every precedent whose window or citations held the
    redacted key."""
    return await delete_by_key(
        "loom.memory_ask_precedents",
        "org = {org:String} AND has(arrayConcat(window_keys, cited_keys), {key:String})",
        {"org": org, "key": memory_key},
        ch=ch,
    )


async def redact_versions(
    key: IdentityKey,
    memory_id: str,
    version: int,
    *,
    when: datetime,
    reason_blob: str,
    head: tuple[str, int] | None,
    profiles: Sequence[tuple[str, str]],
    ch: _CHClient | None = None,
) -> list[int]:
    """Scrub the named (memory_id, version) of `key`, the later versions of the key that
    copy its text and the user's profile versions built from the memory, in two mutations
    on loom.memory and memory_versions. Under Postgres its rows are scrubbed first, only
    while the key's live head is still `head`, with the heads of `profiles` locked: the
    (session_id, memory_key) of the user's profile keys built from the memory
    (`profile_keys_built_from`). Returns the later copies scrubbed."""
    ch = ch or _default_client()
    org, namespace, agent, user_id, session_id, memory_key = key
    if pg.enabled():
        # ClickHouse's versions of the key, which hold those past the journal's horizon.
        delivered = await _key_history(key, memory_id, version, settings="", ch=ch)
        leases, copies = await pg_memory.redact(
            key,
            memory_id,
            version,
            when=when,
            reason_blob=reason_blob,
            head=head,
            delivered=delivered,
            profiles=profiles,
        )
        # A publisher of the old text still in flight lands before ClickHouse is scrubbed.
        await pg.wait_out(leases)
    else:
        live = head[1] if head and UUID(str(head[0])) == UUID(str(memory_id)) else None
        history = await _key_history(key, memory_id, version, settings=_SEQUENTIAL, ch=ch)
        copies = later_copies(history, version, live=live)
    params = {
        "org": org,
        "ns": namespace,
        "agent": agent,
        "u": user_id,
        "sid": session_id,
        "key": memory_key,
        "mid": memory_id,
        "v": version,
        "copies": copies,
        "ts": when,
        "rb": reason_blob,
    }
    for update in (_MEMORY_SCRUB, _VERSIONS_SCRUB):
        await ch.execute(
            f"{update}{_MARK_REDACTED}\nWHERE {_REDACTED_ROWS}\nSETTINGS mutations_sync = 2",
            params=params,
        )
    return copies


async def _key_history(
    key: IdentityKey,
    memory_id: str,
    version: int,
    *,
    settings: str,
    ch: _CHClient,
) -> list[Version]:
    """The key's versions of the memory in ClickHouse from `version` on, ascending: what
    `redaction_lineage.later_copies` follows. No lock holds the key here: a restore of the
    redacted text landing during the redaction is a copy and is scrubbed too, so the text
    does not come back."""
    org, namespace, agent, user_id, session_id, memory_key = key
    rows = await ch.query_all(
        f"""
        SELECT version, toStringCutToZero(content_sha256) AS sha FROM loom.memory_versions
        WHERE org = {{org:String}} AND namespace = {{ns:String}} AND agent = {{agent:String}}
          AND user_id = {{u:String}} AND session_id = {{sid:String}}
          AND memory_key = {{key:String}} AND memory_id = {{mid:UUID}} AND version >= {{v:UInt64}}
        ORDER BY version {settings}
        """,
        params={
            "org": org,
            "ns": namespace,
            "agent": agent,
            "u": user_id,
            "sid": session_id,
            "key": memory_key,
            "mid": memory_id,
            "v": version,
        },
    )
    return [Version(int(r["version"]), str(r["sha"])) for r in rows]


async def key_versions(
    key: IdentityKey, memory_ids: Sequence[str], *, ch: _CHClient | None = None
) -> list[Version]:
    """Every version of `key` with its content hash, under any memory id (a key written
    again after a delete takes a new one), in no order: the stamps a decision's records
    are matched to. Under the Postgres authority the journal's versions of `memory_ids`
    under the key are added, so a version not yet delivered to ClickHouse counts."""
    ch = ch or _default_client()
    org, namespace, agent, user_id, session_id, memory_key = key
    rows = await ch.query_all(
        f"""
        SELECT version, toStringCutToZero(content_sha256) AS sha FROM loom.memory_versions
        WHERE org = {{org:String}} AND namespace = {{ns:String}} AND agent = {{agent:String}}
          AND user_id = {{u:String}} AND session_id = {{sid:String}}
          AND memory_key = {{key:String}}
        {_SEQUENTIAL}
        """,
        params={
            "org": org,
            "ns": namespace,
            "agent": agent,
            "u": user_id,
            "sid": session_id,
            "key": memory_key,
        },
    )
    versions = [Version(int(r["version"]), str(r["sha"])) for r in rows]
    if pg.enabled():
        versions += await pg_memory.key_versions(key, memory_ids)
    return versions


async def decision_records(key: IdentityKey, *, ch: _CHClient | None = None) -> list[RecordStamp]:
    """The decision records `key`'s writer wrote under the key, each with the first
    version stamp it was written at and its fields, oldest first. `decision.record`
    links no memory, so a record with a `memory_id` is a caller's own and is not read.
    The current rows are read with the version mirror: a copy a write left after a
    purge of the mirror is still found."""
    ch = ch or _default_client()
    org, namespace, agent, user_id, session_id, memory_key = key
    writer = (
        f"{_DECISION_KEY} AND identity_agent = {{agent:String}} "
        "AND user_id = {u:String} AND session_id = {sid:String} AND memory_id IS NULL"
    )
    rows = await ch.query_all(
        f"""
        SELECT toString(record_id) AS rid, min(version) AS first_version,
               argMin(record_json, version) AS fields
        FROM (
            SELECT record_id, version, record_json FROM loom.memory_record_versions
            WHERE {writer}
            UNION ALL
            SELECT record_id, version, record_json FROM loom.memory_records
            WHERE {writer}
        )
        GROUP BY record_id
        ORDER BY first_version, rid
        {_SEQUENTIAL}
        """,
        params={
            "org": org,
            "ns": namespace,
            "schema": SCHEMA_NAME,
            "key": memory_key,
            "agent": agent,
            "u": user_id,
            "sid": session_id,
        },
    )
    return [RecordStamp(str(r["rid"]), int(r["first_version"]), str(r["fields"])) for r in rows]


def decision_record_scrubs(
    org: str, namespace: str, memory_key: str, record_ids: Sequence[str]
) -> list[Scrub]:
    """The purges of the decision records `record_ids` of one key: every row of each
    record in the three record tables, and every conflict row of the key that names one
    as its prior or incoming record (it holds that record's value of the field). The
    version mirror goes last: `decision_records` reads it, so a repeat finds again the
    records of a purge that failed before it."""
    ids = sorted(record_ids)
    keyed = {"org": org, "ns": namespace, "schema": SCHEMA_NAME, "key": memory_key, "ids": ids}
    of_key = f"{_DECISION_KEY} AND record_id IN {{ids:Array(UUID)}}"
    return [
        Scrub("loom.memory_records", _RECORDS_PURGE, of_key, keyed),
        Scrub(
            "loom.memory_record_fields",
            _RECORD_FIELDS_PURGE,
            "org = {org:String} AND namespace = {ns:String} AND schema_name = {schema:String} "
            "AND record_id IN {ids:Array(UUID)}",
            {"org": org, "ns": namespace, "schema": SCHEMA_NAME, "ids": ids},
        ),
        Scrub(
            "loom.memory_record_conflicts",
            _RECORD_CONFLICTS_PURGE,
            f"{_DECISION_KEY} AND (prior_record_id IN {{ids:Array(UUID)}} "
            "OR incoming_record_id IN {ids:Array(UUID)})",
            keyed,
        ),
        Scrub("loom.memory_record_versions", _RECORD_VERSIONS_PURGE, of_key, keyed),
    ]


async def purge_decision_records(
    org: str,
    namespace: str,
    memory_key: str,
    record_ids: Sequence[str],
    *,
    ch: _CHClient | None = None,
) -> None:
    """Delete the decision records `record_ids` of one key from every record table. The
    counts that decide whether a statement runs read sequentially, so they see a row
    another replica just wrote."""
    with sequential_reads():
        await run_scrubs(
            decision_record_scrubs(org, namespace, memory_key, record_ids), apply=True, ch=ch
        )


async def profile_keys_built_from(
    org: str, namespace: str, user_id: str, memory_id: str, *, ch: _CHClient | None = None
) -> list[dict[str, Any]]:
    """The user's profile keys with a version built from `memory_id`, redacted or
    not, each with the newest such version. Under the Postgres authority the journal's are
    added, so a lock on a profile key whose version is not yet in ClickHouse still refuses
    the redact."""
    ch = ch or _default_client()
    delivered: list[dict[str, Any]] = await ch.query_all(
        f"""
        SELECT agent, session_id, memory_key, max(version) AS newest
        FROM loom.memory_versions
        WHERE org = {{org:String}} AND {_BUILT_FROM}
        GROUP BY agent, session_id, memory_key
        ORDER BY agent, session_id, memory_key
        """,
        params={"org": org, "ns": namespace, "u": user_id, "mid": memory_id},
    )
    if not pg.enabled():
        return delivered
    newest: dict[tuple[str, str, str], int] = {}
    for r in [
        *delivered,
        *await pg_memory.profile_keys_built_from(org, namespace, user_id, memory_id),
    ]:
        k = (str(r["agent"]), str(r["session_id"]), str(r["memory_key"]))
        newest[k] = max(newest.get(k, 0), int(r["newest"]))
    return [
        {"agent": a, "session_id": s, "memory_key": m, "newest": v}
        for (a, s, m), v in sorted(newest.items())
    ]


async def _live_texts(
    ch: _CHClient, org: str, ns: str, agent: str, user_id: str, session_id: str, key: str
) -> tuple[list[str], list[str]]:
    """The excerpts of the key's live embedding rows and the hashes of its live
    chunks: the text a scrub must leave in place."""
    params = {"org": org, "ns": ns, "a": agent, "u": user_id, "s": session_id, "k": key}
    excerpts = await ch.query_all(
        """
        SELECT DISTINCT content_excerpt AS t FROM loom.memory_embeddings FINAL
        WHERE org = {org:String} AND namespace = {ns:String} AND agent = {a:String}
          AND user_id = {u:String} AND session_id = {s:String} AND memory_key = {k:String}
          AND tombstoned_at IS NULL
        """,
        params=params,
    )
    chunks = await ch.query_all(
        """
        SELECT DISTINCT content_sha256 AS t FROM loom.memory_chunks FINAL
        WHERE org = {org:String} AND namespace = {ns:String} AND agent = {a:String}
          AND user_id = {u:String} AND parent_memory_key = {k:String}
          AND tombstoned_at IS NULL
        """,
        params=params,
    )
    return [str(r["t"]) for r in excerpts], [_hash_text(r["t"]) for r in chunks]


async def set_chunk_count(
    org: str,
    namespace: str,
    agent: str,
    user_id: str,
    memory_key: str,
    *,
    ch: _CHClient | None = None,
) -> int:
    """One past the highest index of the key's `memory.set` chunk rows, retired ones
    included (0 with none): how far a plan of a live head must reach to name every chunk
    it wrote."""
    ch = ch or _default_client()
    row = await ch.query_one(
        f"""
        SELECT ifNull(maxOrNull(chunk_index) + 1, 0) AS n FROM loom.memory_chunks
        WHERE org = {{org:String}} AND namespace = {{ns:String}} AND agent = {{a:String}}
          AND user_id = {{u:String}} AND session_id = {{s:String}}
          AND parent_memory_key = {{k:String}}
        {_SEQUENTIAL}
        """,
        params={
            "org": org,
            "ns": namespace,
            "a": agent,
            "u": user_id,
            "s": set_chunk_session_id(memory_key),
            "k": memory_key,
        },
    )
    return int((row or {}).get("n") or 0)


def _hash_text(value: Any) -> str:
    if isinstance(value, (bytes, bytearray)):
        return bytes(value).decode("utf-8", "replace").rstrip("\x00")
    return str(value)


async def key_derivative_scrubs(
    org: str,
    namespace: str,
    agent: str,
    user_id: str,
    session_id: str,
    memory_key: str,
    *,
    head_live: bool,
    live_link_inputs: str = "",
    through: int | None,
    redacted_sha: str = "",
    live_sha: str = "",
    set_chunks_kept: Sequence[str] | None,
    ch: _CHClient | None = None,
) -> list[Scrub]:
    """The purges of one key's embedding and chunk rows that hold text the live head does
    not, and the blanking of its code links' suggestions not made from the live head's
    value (`live_link_inputs`), by the module docstring's rules.

    head_live: False when the key has no live head; every row is stale then.
    through: the redaction's version stamp; a hashed row stamped after it is a newer
        write's (None: no bound).
    redacted_sha / live_sha: the redacted version's and the live head's content hashes.
    set_chunks_kept: the chunk hashes the Postgres authority's live heads write; None on
        the ClickHouse authority."""
    ch = ch or _default_client()
    live_excerpts: list[str] = []
    live_chunks: list[str] = []
    if head_live:
        live_excerpts, live_chunks = await _live_texts(
            ch, org, namespace, agent, user_id, session_id, memory_key
        )
    ident = {"org": org, "ns": namespace, "a": agent, "u": user_id, "k": memory_key}
    bound: dict[str, Any] = {}
    hashed = "match(content_sha256, '^[0-9a-f]{64}$')"  # a real hash, as `is_content_hash`
    # Not the live head's text: by the row's real hash when it has one, else its excerpt.
    other_text = "content_excerpt NOT IN {live:Array(String)}"
    if head_live and is_content_hash(live_sha):
        other_text = f"if({hashed}, content_sha256 != {{ls:String}}, {other_text})"
        bound["ls"] = live_sha
    # Not a newer write's: a row without a real hash cannot be matched to a write, so it
    # is judged whenever it landed.
    not_newer = "1"
    if through is not None:
        not_newer = f"(version <= {{tv:UInt64}} OR NOT ({hashed}))"
        bound["tv"] = through
    # Or the redacted text itself, whenever it landed.
    redacted = "0"
    if is_content_hash(redacted_sha) and redacted_sha != live_sha:
        redacted = "content_sha256 = {rh:String}"
        bound["rh"] = redacted_sha
    # Never a fence: it holds no text (no excerpt, no terms, a placeholder vector) and
    # keeps an older vector in flight hidden under a 'high' head.
    not_fence = (
        "NOT (content_excerpt = '' AND embedding_dim = 0 AND empty(entities) AND empty(concepts))"
    )
    stale = f"((({other_text}) AND {not_newer}) OR {redacted}) AND {not_fence}"
    stale_chunk = "content_sha256 NOT IN {live:Array(FixedString(64))}"
    chunk_params: dict[str, Any] = {"live": live_chunks}
    if set_chunks_kept is not None:
        # ClickHouse may still hold an older value's chunks as live: a memory.set chunk is
        # judged by what the authority's heads write instead.
        stale_chunk = (
            "if(session_id = {ss:String}, "
            f"content_sha256 NOT IN {{kept:Array(FixedString(64))}}, {stale_chunk})"
        )
        chunk_params |= {"ss": set_chunk_session_id(memory_key), "kept": list(set_chunks_kept)}
    return [
        Scrub(
            "loom.memory_embeddings",
            _EMBEDDINGS_PURGE,
            "org = {org:String} AND namespace = {ns:String} AND agent = {a:String} "
            "AND user_id = {u:String} AND session_id = {s:String} "
            f"AND memory_key = {{k:String}} AND {stale}",
            {**ident, "s": session_id, "live": live_excerpts, **bound},
        ),
        Scrub(
            "loom.memory_chunks",
            _CHUNKS_PURGE,
            "org = {org:String} AND namespace = {ns:String} AND agent = {a:String} "
            "AND user_id = {u:String} AND parent_memory_key = {k:String} "
            f"AND {stale_chunk}",
            {**ident, **chunk_params},
        ),
        Scrub(
            "loom.memory_code_links",
            _LINKS_SCRUB,
            "org = {org:String} AND namespace = {ns:String} AND agent = {a:String} "
            "AND user_id = {u:String} AND session_id = {s:String} AND memory_key = {k:String} "
            "AND suggestion != '' AND inputs_hash != {live:String}",
            {**ident, "s": session_id, "live": live_link_inputs},
        ),
    ]


class SharedCopy(NamedTuple):
    """A loom.shared version promoted from the redacted key: its key and version, the
    key's next shared version from any source (0 when it is the newest), and its stored
    value."""

    memory_key: str
    version: int
    next_shared_version: int
    value: str


async def shared_copies(
    org: str, namespace: str, source: str, *, ch: _CHClient | None = None
) -> list[SharedCopy]:
    """Every shared version promoted from `source` (a `promotion_source`), live, demoted
    or superseded, from loom.shared and from the history of shared copies
    (loom.shared_versions), which keeps a version a merge of loom.shared has folded
    away. One row a (key, version): where the two tables differ, the value that is not
    the scrubbed one, so a copy scrubbed in one table alone is still matched by its
    text. Read sequentially: a promotion another replica just wrote must be seen."""
    ch = ch or _default_client()
    rows = await ch.query_all(
        """
        SELECT memory_key, version, value, next_shared_version FROM (
            SELECT memory_key, version, value, promoted_from,
                   leadInFrame(version, 1, toUInt64(0)) OVER (
                       PARTITION BY memory_key ORDER BY version
                       ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING
                   ) AS next_shared_version
            FROM (
                -- one row per version: a duplicate insert would make the lead the row's
                -- own version
                SELECT memory_key, version,
                       argMax(value, value != {redacted:String}) AS value,
                       any(promoted_from) AS promoted_from
                FROM (
                    SELECT memory_key, version, value, promoted_from
                    FROM loom.shared
                    WHERE org = {org:String} AND namespace = {ns:String}
                    UNION ALL
                    SELECT memory_key, version, value, promoted_from
                    FROM loom.shared_versions
                    WHERE org = {org:String} AND namespace = {ns:String}
                )
                WHERE memory_key IN (
                    SELECT memory_key FROM loom.shared
                    WHERE org = {org:String} AND namespace = {ns:String}
                      AND has(promoted_from, {src:String})
                    UNION ALL
                    SELECT memory_key FROM loom.shared_versions
                    WHERE org = {org:String} AND namespace = {ns:String}
                      AND has(promoted_from, {src:String})
                )
                GROUP BY memory_key, version
            )
        )
        WHERE has(promoted_from, {src:String})
        """
        + _SEQUENTIAL,
        params={"org": org, "ns": namespace, "src": source, "redacted": REDACTED_VALUE},
    )
    return [
        SharedCopy(r["memory_key"], int(r["version"]), int(r["next_shared_version"]), r["value"])
        for r in rows
    ]


async def scrub_shared_copies(
    org: str,
    namespace: str,
    source: str,
    copies: Sequence[SharedCopy],
    *,
    ch: _CHClient | None = None,
) -> None:
    """Purge the shared search rows under the `copies`' keys, then scrub the copies'
    values. A key's rows go below the next shared version after its last copy, or all of
    them when that copy is the newest: a promotion writes its vector at the copy's
    version, a demote and the embedding worker above it, and the rows below are older
    shared versions it replaced, which `FINAL` would serve once the copy's rows are gone.
    The counts that decide whether a statement runs read sequentially, so they see a
    vector another replica just wrote, such as the embedding worker's for a copy's stub."""
    # Each key's last copy decides its bound.
    bounds = {c.memory_key: c.next_shared_version for c in sorted(copies, key=lambda c: c.version)}
    ns_params = {"org": org, "ns": namespace}
    copies_where = (
        "org = {org:String} AND namespace = {ns:String} "
        "AND has(promoted_from, {src:String}) "
        "AND (memory_key, version) IN {pairs:Array(Tuple(String, UInt64))} "
        "AND value != {redacted:String}"
    )
    copies_params = {
        **ns_params,
        "src": source,
        "pairs": sorted({(c.memory_key, c.version) for c in copies}),
        "redacted": REDACTED_VALUE,
    }
    scrubs = [
        Scrub(
            "loom.memory_embeddings",
            _EMBEDDINGS_PURGE,
            "org = {org:String} AND namespace = {ns:String} AND agent = {a:String} "
            "AND user_id = '-' AND session_id = '-' AND scope = 'shared' "
            "AND memory_key IN {keys:Array(String)} "
            "AND arrayExists(b -> b.1 = memory_key AND (b.2 = 0 OR version < b.2), "
            "{bounds:Array(Tuple(String, UInt64))})",
            {
                **ns_params,
                "a": SHARED_AGENT,
                "keys": sorted(bounds),
                "bounds": sorted(bounds.items()),
            },
        ),
        Scrub("loom.shared", _SHARED_SCRUB, copies_where, copies_params),
        Scrub("loom.shared_versions", _SHARED_VERSIONS_SCRUB, copies_where, copies_params),
    ]
    with sequential_reads():
        await run_scrubs(scrubs, apply=True, ch=ch)


async def redacted_since(after: datetime, *, ch: _CHClient | None = None) -> list[dict[str, Any]]:
    """The versions a redaction scrubbed in ClickHouse after `after`: (org, memory_id,
    version, redaction_reason), oldest redaction first. A scan of the history mirror, for
    `loom reconcile` after a Postgres restore."""
    ch = ch or _default_client()
    rows = await ch.query_all(
        "SELECT org, toString(memory_id) AS memory_id, version, redaction_reason "
        "FROM loom.memory_versions WHERE redacted_at > {after:DateTime} "
        "ORDER BY redacted_at, org, memory_id, version",
        params={"after": after.replace(microsecond=0)},
    )
    return [dict(r) for r in rows]


__all__ = [
    "REDACTED_VALUE",
    "Scrub",
    "SharedCopy",
    "decision_record_scrubs",
    "decision_records",
    "key_derivative_scrubs",
    "key_versions",
    "purge_decision_records",
    "set_chunk_count",
    "profile_keys_built_from",
    "redact_versions",
    "redacted_since",
    "run_scrubs",
    "scrub_shared_copies",
    "shared_copies",
]
