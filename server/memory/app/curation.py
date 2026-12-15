"""Audit / curation surfaces for memory.

- history         — full version trail of one memory_key (incl. tombstoned/redacted)
- timeline        — temporal-window query across the identity tuple
- redact          — scrub a historical row, preserving the version chain
- import_curated  — split a curated markdown doc into per-section memories
"""

from __future__ import annotations

import asyncio
import logging
import re
import time
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import datetime
from typing import Any

from fastapi import HTTPException

from server.core import namespace_write_marks
from server.core.ch import CHClient, get_client
from server.core.cursors import (
    decode_bound_cursor,
    encode_bound_cursor,
    not_issued,
    sent_instant,
)
from server.core.datetimes import as_aware_utc, naive_utc_now
from server.core.errors import ChecksRequiredError, QuotaExceededError, caller_text
from server.core.hashing import sha256_value_json as _content_sha256_of_stored
from server.core.naming import named
from server.core.past_time import bound_time, record_bound_ns
from server.identity.app.request_scope import request_scope
from server.identity.domain.read_scope import (
    WHOLE_NAMESPACE,
    ReadFilters,
    scope_and,
    scope_where,
)
from server.memory.api.models_bulk import (
    MemoryImportCuratedInput,
    MemoryImportCuratedOutput,
    MemoryImportCuratedRow,
)
from server.memory.api.models_crud import MemoryRedactInput, MemoryRedactOutput, MemorySetInput
from server.memory.api.models_temporal import (
    HeldFor,
    MemoryBacklinksInput,
    MemoryBacklinksOutput,
    MemoryDigestsInput,
    MemoryDigestsOutput,
    MemoryHistoryInput,
    MemoryHistoryOutput,
    MemoryOutlineInput,
    MemoryOutlineOutput,
    MemoryTimelineInput,
    MemoryTimelineOutput,
    _BacklinkDigest,
    _BacklinkEdge,
    _BacklinkRelated,
    _BacklinkVersion,
    _DigestRow,
    _MemoryHistoryRow,
    _MemoryTimelineEntry,
    _OutlineCommunity,
    _OutlineHub,
    _OutlineSession,
)
from server.memory.app import identity as identity_app
from server.memory.app import webhooks
from server.memory.app.decision_trust import apply_head_trust
from server.memory.app.past_time import HistoryGuard, history_guard
from server.memory.app.provenance import writer_actor
from server.memory.app.upstream_worklist import dependents_total
from server.memory.domain.decision_schema import is_decision
from server.memory.domain.delete_marks import trace_body
from server.memory.domain.past_time import is_correction, retirement_time, world_start
from server.memory.domain.promotion_source import promotion_source
from server.memory.domain.provenance import CURATED_DOC_UNNAMED
from server.memory.domain.redaction_lineage import REDACTED_VALUE, records_of_versions
from server.memory.domain.sensitivity import listed_text, value_reads_high
from server.memory.domain.suite_gate import served_hash
from server.memory.domain.temporal_sql import served_status_sql
from server.memory.domain.webhook_events import memory_change
from server.memory.store.history import HistoryTarget, HistoryVersion
from server.memory.store.rows import MemoryRow
from server.observability import audit as _audit
from server.observability.budget_shape import note_budget_shape

_CURATED_KEY_SLUG = re.compile(r"[^a-z0-9]+")

log = logging.getLogger(__name__)


def _slugify_for_memory_key(heading: str) -> str:
    """Heading → memory_key. Lowercase, non-alnum → _, trim _."""
    s = heading.lower().strip()
    s = _CURATED_KEY_SLUG.sub("_", s).strip("_")
    return s[:80] or "section"


def _split_curated_doc(content: str, heading_level: int) -> list[tuple[str, str]]:
    """Split markdown into (heading, body) sections at the given heading
    level. Headings BELOW the split level are kept inline as part of
    the body; headings ABOVE prefix the most recent section's heading
    (`Parent / Child`). Pre-heading prologue (anything before the first
    matching heading) lands under heading 'preface' so nothing is lost.
    """
    lines = content.splitlines()
    sections: list[tuple[str, list[str]]] = []
    current_heading = "preface"
    current_body: list[str] = []
    parent_chain: list[str] = []

    for line in lines:
        stripped = line.lstrip()
        # Track higher-level headings (above the split point) so we
        # can prefix them onto the next at-level heading we see.
        if stripped.startswith("#") and " " in stripped:
            hashes = stripped.split(" ", 1)[0]
            if all(c == "#" for c in hashes):
                depth = len(hashes)
                if depth < heading_level:
                    parent_chain = parent_chain[: depth - 1]
                    parent_chain.append(stripped[len(hashes) :].strip())
                    continue
                if depth == heading_level:
                    if current_body or current_heading != "preface":
                        sections.append((current_heading, current_body))
                    raw = stripped[len(hashes) :].strip()
                    current_heading = " / ".join(parent_chain + [raw]) if parent_chain else raw
                    current_body = []
                    continue
        current_body.append(line)

    if current_body or current_heading != "preface":
        sections.append((current_heading, current_body))

    # Drop empty preface
    result: list[tuple[str, str]] = []
    for h, body_lines in sections:
        body = "\n".join(body_lines).strip()
        if not body and h == "preface":
            continue
        result.append((h, body))
    return result


async def handle_memory_digests(input: MemoryDigestsInput) -> MemoryDigestsOutput:
    """Session digests of a namespace, oldest session first.

    A digest is the one derived row loom writes on every ingest; serving it on the wire lets a
    caller audit its fidelity to the turns it compresses without database access.
    `session_id` "*" or "-" lists all."""
    from server.core.ch import get_client as _get_client

    ch = _get_client()
    where = "org = {o:String} AND namespace = {n:String} AND tombstoned_at IS NULL"
    params: dict[str, Any] = {"o": input.org, "n": input.namespace, "lim": int(input.limit) + 1}
    if named(input.session_id, wildcard=True):
        where += " AND session_id = {s:String}"
        params["s"] = input.session_id
    where += scope_and(request_scope(), params)
    from server.memory.store.summary_pages import verified_summary_page

    rows = await verified_summary_page(
        ch, org=input.org, namespace=input.namespace, where=where, params=params, limit=input.limit
    )
    page = rows[: int(input.limit)]
    # Checking every digest's text is CPU work; it runs off the event loop.
    return MemoryDigestsOutput(
        rows=await asyncio.to_thread(_digest_rows, page),
        truncated=len(rows) > len(page),
    )


def _digest_rows(page: list[dict[str, Any]]) -> list[_DigestRow]:
    return [
        _DigestRow(
            session_id=str(r.get("session_id") or ""),
            summary_text=listed_text(r.get("summary_text")),
            # a digest an earlier build wrote may still hold a high shape as a key fact
            key_facts=[str(k) for k in (r.get("key_facts") or []) if not value_reads_high(k)],
            derived_from=[str(k) for k in (r.get("derived_from") or [])],
            valid_at=r.get("valid_at"),
            created_at=r.get("created_at"),
            version=int(r.get("version") or 0),
        )
        for r in page
    ]


def _headline(text: Any, limit: int = 160) -> str:
    """The first sentence or line of a digest, clipped."""
    t = " ".join(listed_text(text).split())
    for sep in (". ", "; ", " — "):
        i = t.find(sep)
        if 0 < i < limit:
            return t[: i + (1 if sep == ". " else 0)].strip()
    return t[:limit].rstrip()


def _day(v: Any) -> str:
    return str(v or "")[:10]


async def handle_memory_outline(input: MemoryOutlineInput) -> MemoryOutlineOutput:
    """A namespace's table of contents from structure alone, with no model call. Its hubs
    are ranked from `loom.entity_degree` and tested against the rows that name them
    (`graph_entities.hubs`)."""
    from server.core.ch import get_client as _get_client

    ch = _get_client()
    base = {"o": input.org, "n": input.namespace}
    counts = await ch.query_all(
        "SELECT memory_type, count() AS c FROM loom.memory FINAL "
        "WHERE org = {o:String} AND namespace = {n:String} AND tombstoned_at IS NULL "
        "AND status = 'active' AND memory_key NOT LIKE 'chunk:%' GROUP BY memory_type",
        base,
    )
    rows_by_type = {str(r["memory_type"]): int(r["c"]) for r in counts}
    sessions: list[_OutlineSession] = []
    sessions_total = 0
    if int(input.sessions_limit) > 0:
        from server.memory.store.summary_pages import verified_summary_page

        digests = await verified_summary_page(
            ch,
            org=input.org,
            namespace=input.namespace,
            where="org = {o:String} AND namespace = {n:String} AND tombstoned_at IS NULL",
            params=base,
            limit=input.sessions_limit,
            order="newest",
        )
        total = await ch.query_all(
            "SELECT count() AS c FROM loom.session_summaries FINAL "
            "WHERE org = {o:String} AND namespace = {n:String} AND tombstoned_at IS NULL",
            base,
        )
        sessions_total = int((total or [{}])[0].get("c") or 0)
        page = digests[: int(input.sessions_limit)]
        # Checking every digest's text is CPU work; it runs off the event loop.
        headlines = await asyncio.to_thread(
            lambda: [_headline(r.get("summary_text")) for r in page]
        )
        for r, headline in zip(page, headlines, strict=True):
            sessions.append(
                _OutlineSession(
                    session_id=str(r.get("session_id") or ""),
                    date=_day(r.get("d")),
                    headline=headline,
                    key_facts=int(r.get("kf") or 0),
                    rows=int(r.get("df") or 0),
                )
            )
    hubs: list[_OutlineHub] = []
    if int(input.hubs_limit) > 0:
        from server.memory.app import graph_entities

        # The degree ranks; a hub is listed only while a live row names it in a pair.
        deg = await graph_entities.hubs(
            ch, org=input.org, namespace=input.namespace, limit=int(input.hubs_limit)
        )
        hubs = [_OutlineHub(entity=str(r["entity"]), degree=int(r.get("degree") or 0)) for r in deg]
    communities: list[_OutlineCommunity] = []
    if int(input.communities_limit) > 0:
        comms = await ch.query_all(
            "SELECT community_id, any(label) AS label, max(size) AS size, "
            "toString(max(computed_at)) AS last_computed FROM loom.entity_communities "
            "WHERE org = {o:String} AND namespace = {n:String} AND level = 0 "
            "AND computed_at = (SELECT max(computed_at) FROM loom.entity_communities "
            "WHERE org = {o:String} AND namespace = {n:String}) "
            "GROUP BY community_id ORDER BY size DESC, community_id LIMIT {lim:UInt32}",
            {**base, "lim": int(input.communities_limit)},
        )
        communities = [
            _OutlineCommunity(
                community_id=int(r["community_id"]),
                label=str(r.get("label") or ""),
                size=int(r.get("size") or 0),
                computed_at=str(r.get("last_computed") or ""),
            )
            for r in comms
        ]
    profile_chars = 0
    if named(input.user_id):
        prof = await ch.query_all(
            "SELECT length(value) AS chars FROM loom.memory FINAL "
            "WHERE org = {o:String} AND namespace = {n:String} AND user_id = {u:String} "
            "AND memory_type = 'profile' AND tombstoned_at IS NULL "
            "ORDER BY created_at DESC LIMIT 1",
            {**base, "u": input.user_id},
        )
        profile_chars = int((prof or [{}])[0].get("chars") or 0)
    return MemoryOutlineOutput(
        rows_by_type=rows_by_type,
        sessions=sessions,
        sessions_total=sessions_total,
        hubs=hubs,
        communities=communities,
        profile_chars=profile_chars,
    )


async def handle_memory_backlinks(input: MemoryBacklinksInput) -> MemoryBacklinksOutput:
    """What points at one memory: version chain, digests whose lineage names it, typed links
    in and out, the links of the memories resting on it, evidence count, and the memories
    sharing its entities. Eight indexed reads, no model call."""
    from server.core.ch import get_client as _get_client

    ch = _get_client()
    base = {"o": input.org, "n": input.namespace, "k": input.memory_key}
    lim = int(input.limit)
    versions = await ch.query_all(
        "SELECT version, status, toString(created_at) AS created_at FROM loom.memory_versions "
        "WHERE org = {o:String} AND namespace = {n:String} AND memory_key = {k:String} "
        "ORDER BY version DESC LIMIT {lim:UInt32}",
        {**base, "lim": lim},
    )
    digests = await ch.query_all(
        "SELECT session_id, toString(coalesce(valid_at, created_at)) AS d "
        "FROM loom.session_summaries FINAL "
        "WHERE org = {o:String} AND namespace = {n:String} AND tombstoned_at IS NULL "
        "AND has(derived_from, {k:String}) ORDER BY d DESC LIMIT {lim:UInt32}",
        {**base, "lim": lim},
    )
    links_in = await ch.query_all(
        "SELECT from_key AS memory_key, relation, toString(created_at) AS created_at "
        "FROM loom.operator_edges FINAL WHERE org = {o:String} AND namespace = {n:String} "
        "AND to_key = {k:String} AND tombstoned_at IS NULL "
        "ORDER BY created_at DESC LIMIT {lim:UInt32}",
        {**base, "lim": lim},
    )
    links_out = await ch.query_all(
        "SELECT to_key AS memory_key, relation, toString(created_at) AS created_at "
        "FROM loom.operator_edges FINAL WHERE org = {o:String} AND namespace = {n:String} "
        "AND from_key = {k:String} AND tombstoned_at IS NULL "
        "ORDER BY created_at DESC LIMIT {lim:UInt32}",
        {**base, "lim": lim},
    )
    # Both link tables are ReplacingMergeTree(created_at): a tombstone is a newer
    # version of the same key, so only the latest version says whether it is live.
    ev = await ch.query_all(
        "SELECT count() AS c FROM ("
        "  SELECT evidence_id, argMax(tombstoned_at, created_at) AS tomb_latest "
        "  FROM loom.memory_belief_sources "
        "  WHERE org = {o:String} AND namespace = {n:String} AND memory_key = {k:String} "
        "  GROUP BY evidence_id HAVING tomb_latest IS NULL)",
        base,
    )
    from server.memory.app import graph_support
    from server.memory.store import graph_reads

    # A memory is listed only while a live row under its key names the shared entity,
    # once the relink pass has gone past the namespace.
    related = await ch.query_all(
        graph_reads.sharing_memories_sql(
            supported=await graph_support.applies(input.org, input.namespace)
        ),
        {"org": input.org, "ns": input.namespace, "k": input.memory_key, "lim": lim},
    )
    return MemoryBacklinksOutput(
        memory_key=input.memory_key,
        found=bool(versions),
        versions=[
            _BacklinkVersion(
                version=int(r.get("version") or 0),
                status=str(r.get("status") or ""),
                created_at=str(r.get("created_at") or ""),
            )
            for r in versions
        ],
        digests=[
            _BacklinkDigest(session_id=str(r.get("session_id") or ""), date=_day(r.get("d")))
            for r in digests
        ],
        links_in=[
            _BacklinkEdge(
                memory_key=str(r.get("memory_key") or ""),
                relation=str(r.get("relation") or ""),
                created_at=str(r.get("created_at") or ""),
            )
            for r in links_in
        ],
        links_out=[
            _BacklinkEdge(
                memory_key=str(r.get("memory_key") or ""),
                relation=str(r.get("relation") or ""),
                created_at=str(r.get("created_at") or ""),
            )
            for r in links_out
        ],
        dependents_total=await dependents_total(
            input.org, input.namespace, input.memory_key, scope=request_scope()
        ),
        evidence_count=int((ev or [{}])[0].get("c") or 0),
        related=[
            _BacklinkRelated(
                memory_key=str(r.get("memory_key") or ""),
                shared_entities=[str(e) for e in (r.get("shared") or [])],
            )
            for r in related
        ],
    )


# The most versions one further reading of a history page takes.
# not a setting: it is the largest `limit` the wire model admits for one page.
_HISTORY_READ_MAX = 500


def _history_cursor_scope(input: MemoryHistoryInput) -> list[str]:
    """What a cursor of this request is bound to: the op, the identity, the key and the
    period as sent. A cursor reads back only under them."""
    return [
        "memory.history",
        input.org,
        input.namespace,
        input.agent,
        input.user_id,
        input.session_id,
        input.memory_key,
        sent_instant(input.since),
        sent_instant(input.until),
    ]


def _history_below(input: MemoryHistoryInput) -> int | None:
    """The version a page continues below: the last one the page before covered."""
    if input.cursor is None:
        return None
    _, extra = decode_bound_cursor(input.cursor, _history_cursor_scope(input))
    if not extra.isdigit():
        raise not_issued()
    return int(extra)


def _served_sha256(r: HistoryVersion) -> str:
    """The hash of the value the version serves: what memory.get answers for it as the
    head, and what a required suite's results for a restore of it are recorded under.
    Under ClickHouse an object is served as its JSON column renders it (`SERVED_VALUE`),
    without a null member or an empty object, with a whole float as an integer and a
    dotted key nested, so the hash of the stored text can differ. Under Postgres a head
    serves its stored text, and the history's JSON column is ClickHouse's copy, which is
    not what it serves."""
    from server.core import pg

    column = "" if pg.enabled() else r.value_json
    return served_hash({"value": r.value, "value_json": column})


def _history_row(r: HistoryVersion, guard: HistoryGuard) -> _MemoryHistoryRow:
    import server.memory.store as memory_repo

    withheld = guard.withholds(r)
    valid_from, valid_basis = world_start(r)
    written_at = _version_time(r.version)
    # The reason is a reviewer's own text and can quote the value: it is served only with
    # the text. A redaction clears it; a build one release behind redacts and leaves it.
    text_served = not withheld and r.redacted_at is None
    return _MemoryHistoryRow(
        memory_id=r.memory_id,
        version=r.version,
        value=None if withheld else memory_repo.read_memory_value(r.value),
        confidence=float(r.confidence),
        source_trace=trace_body(r.source_trace),
        pinned=bool(r.pinned),
        created_at=r.created_at,
        expires_at=r.expires_at,
        tombstoned_at=r.tombstoned_at,
        redacted_at=guard.redacted_at(r),
        redaction_reason=guard.redaction_reason(r),
        content_sha256=_served_sha256(r) if r.value and not withheld else "",
        withheld="refused" if guard.refused(r) else None,
        actor=r.actor,
        source_class=r.source_class,
        agent=r.agent,
        written_at=written_at,
        status=r.status,
        rejection_reason=(r.rejection_reason or None)
        if r.status == "rejected" and text_served
        else None,
        conflict_with=list(r.conflict_with),
        tags=list(r.tags),
        verified_at=r.verified_at,
        verified_by=r.verified_by,
        verified_sha256=r.verified_sha256,
        lock_mode=r.lock_mode,
        lock_reason=r.lock_reason,
        lock_until=r.lock_until,
        valid_from=valid_from,
        valid_basis=valid_basis,
        valid_to=None if r.valid_to is None else as_aware_utc(r.valid_to),
        # A tombstone records a delete, dated by `tombstoned_at`, whatever it carries.
        retired_at=None
        if r.tombstoned_at is not None
        else retirement_time(r.version, r.invalid_at),
        amend=is_correction(str(r.source_trace or "")),
        held_for=None
        if written_at is None
        else HeldFor(
            start=as_aware_utc(written_at),
            end=None if r.next_version is None else bound_time(r.next_version),
        ),
    )


async def _audit_high_history(
    input: MemoryHistoryInput, rows: list[HistoryVersion], guard: HistoryGuard
) -> None:
    """Every served version of a row with any 'high' version is audited, as memory.get
    audits the head: the version before a sweep labelled the row holds the same value
    unlabelled."""
    import server.memory.store as memory_repo

    high_ids = {str(r.memory_id) for r in rows if r.sensitivity == "high"}
    plain_ids = {str(r.memory_id) for r in rows} - high_ids
    high_ids |= await memory_repo.high_memory_ids(
        input.org, input.namespace, input.memory_key, sorted(plain_ids)
    )
    audited = [
        {"memory_key": input.memory_key, "memory_id": str(r.memory_id), "version": r.version}
        for r in rows
        # a redacted or withheld version served no value
        if str(r.memory_id) in high_ids and r.redacted_at is None and not guard.withholds(r)
    ]
    if audited:
        note_budget_shape("audited")
    await _audit.emit_many(
        "memory.sensitive_read",
        org=input.org,
        namespace=input.namespace,
        actor=writer_actor(input.agent),
        subjects=audited,
    )


async def _lost_versions(
    input: MemoryHistoryInput, rows: Sequence[HistoryVersion]
) -> list[tuple[str, int]]:
    """The (memory_id, version) of each of `rows`, read from ClickHouse's history, that
    the Postgres authority lost (`pg_memory.held_revisions`): a commit a failover lost,
    which the history lists no more than a read of the key serves it. No version is lost
    on the ClickHouse authority."""
    from server.core import pg
    from server.memory.store import pg_memory

    if not rows or not pg.enabled():
        return []
    held = await pg_memory.held_revisions(
        input.org,
        input.namespace,
        input.memory_key,
        [(r.memory_id, r.agent, r.user_id, r.session_id, r.version) for r in rows],
    )
    return [(r.memory_id, r.version) for r in rows if (r.memory_id, r.version) not in held]


async def handle_memory_history(input: MemoryHistoryInput) -> MemoryHistoryOutput:
    """Version history of one memory_key, newest-first, including
    tombstoned/redacted rows — the audit trail. Read from the append-only mirror
    loom.memory_versions; the RMT rows in loom.memory are not a history — a merge keeps only
    the head. Under Postgres it waits until ClickHouse holds the namespace's committed rows,
    a write that answered at its commit among them, reads sequentially when the barrier
    says so, and leaves out the versions the authority lost (`_lost_versions`).

    `since` and `until` keep the revisions recorded in that period, and `cursor`
    continues below the last revision the page before covered. Every page passes the
    guards (`history_guard`). A page whose revisions the guards all hide reads on, and
    `next_cursor` is set only by a page that lists a revision, so a key the guards hide
    answers every page as a key that was never written.
    """
    from contextlib import nullcontext

    import server.memory.store as memory_repo
    from server.core.ch import sequential_reads
    from server.memory.app.search import pg_validation
    from server.memory.store import pg_memory

    started_s = int(time.time())
    cursor_scope = _history_cursor_scope(input)
    below = _history_below(input)
    after_ns = None if input.since is None else record_bound_ns(input.since)
    through_ns = None if input.until is None else record_bound_ns(input.until)
    identity = memory_repo.Identity(
        org=input.org,
        namespace=input.namespace,
        agent=input.agent,
        user_id=input.user_id,
        session_id=input.session_id,
    )
    sequential = await pg_validation.admit(input.org, [input.namespace], owed=pg_memory.MEMORY_ROW)
    reach = input.limit
    lost: list[tuple[str, int]] = []
    while True:
        with sequential_reads() if sequential else nullcontext():
            rows = await memory_repo.list_history(
                identity,
                input.memory_key,
                # A read after lost versions were found takes as many more rows: a run
                # of them longer than the page is passed in a few reads, not one per page.
                limit=min(reach + 1 + len(lost), _HISTORY_READ_MAX + 1),
                scope=request_scope(),
                after_ns=after_ns,
                through_ns=through_ns,
                below=below,
                without=lost,
            )
        if found := await _lost_versions(input, rows):
            # Read again without them: the versions on either side of a lost one are
            # then compared with each other, and the page is filled from what is left.
            lost += found
            continue
        more, rows = len(rows) > reach, rows[:reach]
        guard = await history_guard(input.org, input.namespace, input.memory_key, rows, started_s)
        listed = [r for r in rows if not guard.hides(r)]
        if listed or not more:
            break
        below, reach = rows[-1].version, _HISTORY_READ_MAX
    last = rows[-1].version if rows else 0
    if len(listed) > input.limit:
        # A further reading takes more revisions than the page holds.
        more, listed = True, listed[: input.limit]
        last = listed[-1].version
    next_cursor = None
    if more and listed:
        next_cursor = encode_bound_cursor(cursor_scope, bound_time(last), str(last))
    await _audit_high_history(input, listed, guard)
    return MemoryHistoryOutput(
        rows=[_history_row(r, guard) for r in listed], next_cursor=next_cursor
    )


# When a timeline row happened: its stated start, else its write, except that a fact
# that ended before it was written, with no start, happened at its end.
_EVENT_AT = (
    "if(valid_at IS NULL AND valid_to < created_at, valid_to, coalesce(valid_at, created_at))"
)


async def fetch_timeline(
    *,
    org: str,
    namespace: str,
    entities: Sequence[str] = (),
    tags: list[str] | None = None,
    memory_key_prefix: str = "",
    since: datetime | None = None,
    until: datetime | None = None,
    top_k: int = 50,
    order: str = "desc",
    scope: ReadFilters,
    ch: CHClient | None = None,
) -> list[dict[str, Any]]:
    """CH query behind `memory.timeline`. Returns raw rows ordered by when each
    happened (`_EVENT_AT`); `since`/`until` filter on the same time; `entities` are the
    stored names a row may name (`EntityIdentity.matching`). Serves what
    every other read serves: deleted, expired and retired (superseded, duplicate,
    proposed, rejected) rows are left out.

    No scope check here — the empty-filter refusal lives in the wire handler;
    an all-empty scope yields an unscoped query the caller must not make.
    """
    ch = ch or get_client()
    where_clauses = [
        "org = {org:String}",
        "namespace = {ns:String}",
        "embedding_dim > 0",  # embed-pending placeholders excluded
        "scope = 'private'",
        # The latest version of a deleted row keeps its vector, so tombstoned_at is
        # the only thing that says it is gone.
        "tombstoned_at IS NULL",
        "(expires_at IS NULL OR expires_at > now())",
        served_status_sql(),
    ]
    params: dict[str, Any] = {
        "org": org,
        "ns": namespace,
    }
    where_clauses.extend(scope_where(scope, params))
    if entities:
        where_clauses.append("hasAny(entities, {entity:Array(String)})")
        params["entity"] = list(entities)
    if tags:
        where_clauses.append("hasAny(tags, {tags:Array(String)})")
        params["tags"] = list(tags)
    if memory_key_prefix:
        where_clauses.append("startsWith(memory_key, {prefix:String})")
        params["prefix"] = memory_key_prefix
    if since is not None:
        where_clauses.append(f"{_EVENT_AT} >= {{since:DateTime}}")
        params["since"] = since
    if until is not None:
        where_clauses.append(f"{_EVENT_AT} <= {{until:DateTime}}")
        params["until"] = until

    order_dir = "DESC" if order == "desc" else "ASC"
    params["lim"] = int(top_k)

    # The names a row holds, for the identity entry, only when an entity filter already
    # reads the column.
    named = ", entities" if entities else ""
    # count() OVER () returns the total matching alongside the top_k page,
    # so count + page is one round-trip.
    sql = f"""
    SELECT
        memory_key, memory_type, content_excerpt,
        valid_at, created_at, namespace, agent, user_id, session_id{named},
        count() OVER () AS total_matching
    FROM loom.memory_embeddings FINAL
    WHERE {" AND ".join(where_clauses)}
    -- created_at is second-precision; tie-break by version (nanosecond write
    -- order) so same-second events still order by when they happened, not by
    -- memory_key alphabetically.
    ORDER BY {_EVENT_AT} {order_dir}, version {order_dir}
    LIMIT {{lim:UInt32}}
    """
    return await ch.query_all(sql, params=params)


async def handle_memory_timeline(input: MemoryTimelineInput) -> MemoryTimelineOutput:
    """Memories about an entity (or tag/key-prefix scope) in temporal
    order — answers "what happened with X over time", which vector search
    structurally can't (cosine has no ordering). Query lives in
    `fetch_timeline`.
    """
    if not (input.entity or input.tags or input.memory_key_prefix):
        # Refuse a full-table scan. Caller must scope the query.
        raise HTTPException(
            status_code=400,
            detail={
                "code": "TIMELINE_REQUIRES_FILTER",
                "message": "Provide at least one of entity / tags / memory_key_prefix",
            },
        )

    identity = None
    entities: tuple[str, ...] = ()
    if input.entity:
        identity = await identity_app.resolve(
            input.org, input.namespace, [input.entity], op="memory.timeline"
        )
        identity_app.note_capped("memory.timeline", identity, [input.entity])
        entities = identity.matching(input.entity)
        if not entities:
            # a person hides the name (or it has no canonical form): it matches no row
            return MemoryTimelineOutput(events=[], identity=identity.block() or None)
    scope = request_scope()
    rows = await fetch_timeline(
        org=input.org,
        namespace=input.namespace,
        entities=entities,
        tags=list(input.tags),
        memory_key_prefix=input.memory_key_prefix,
        since=input.since,
        until=input.until,
        top_k=int(input.top_k),
        order=input.order,
        scope=scope,
    )

    events = [
        _MemoryTimelineEntry(
            memory_key=str(r["memory_key"]),
            memory_type=str(r["memory_type"]),
            content_excerpt=str(r["content_excerpt"]),
            valid_at=r.get("valid_at"),
            created_at=r["created_at"],
            namespace=str(r["namespace"]),
        )
        for r in rows
    ]
    await apply_head_trust(input.org, list(zip(events, rows, strict=True)))
    total = int(rows[0]["total_matching"]) if rows else 0
    block = None
    if identity is not None:
        matched = {e for r in rows for e in r.get("entities") or ()}
        block = identity.block(scope=scope, matched=matched) or None
    return MemoryTimelineOutput(events=events, total_matching=total, identity=block)


async def handle_memory_redact(input: MemoryRedactInput) -> MemoryRedactOutput:
    """Scrub the text of a historical memory version in place, and every
    derived copy of it (see `memory_repo.redaction` for the columns).

    Refuses the live head — the caller must memory.delete first, so this
    audit-time op can't silently lose live data. A lock on the memory's key, or
    on a profile key built from it, refuses the whole redact.
    """
    import server.memory.store as memory_repo

    version = int(input.version)  # the validator took a decimal string to an int
    target = await memory_repo.find_history_target(input.org, input.memory_id, version)
    if target is None:
        return MemoryRedactOutput(redacted=False)
    # Addressed by org-wide id: ADMIN on the row's namespace is checked here
    # (the transport had no namespace to bind).
    from server.auth.authz import row_in_scope
    from server.operations.base import Role as _Role

    if not await row_in_scope(input.org, target.namespace, _Role.ADMIN):
        return MemoryRedactOutput(redacted=False)

    return await redact_version(
        input.org,
        target,
        version,
        memory_id=input.memory_id,
        reason=input.reason or "",
        redacted_by=input.redacted_by or "",
    )


async def redact_version(
    org: str,
    target: HistoryTarget,
    version: int,
    *,
    memory_id: str,
    reason: str,
    redacted_by: str,
    gated: bool = True,
) -> MemoryRedactOutput:
    """`memory.redact` of `target`'s `version` once the caller may: the scrub of the
    version, its copies on the key and the profile versions built from it, their derived
    rows, and the caches and precedents quoting them. With `gated` False (`loom reconcile`
    running a recorded redaction again) no lock refuses it: the redaction was allowed
    when it was made. The live head is refused either way."""
    import server.memory.store as memory_repo

    # All versions of a memory share one memory_id, so "is this the live head"
    # is a VERSION comparison, not a memory_id one. Refuse only when the caller
    # targets the head's version — scrubbing that would destroy live data.
    identity = memory_repo.Identity(
        org=org,
        namespace=target.namespace,
        agent=target.agent,
        user_id=target.user_id,
        session_id=target.session_id,
    )
    # A hashed search row stamped after this is a newer write's, unless it carries the
    # redacted text.
    through = memory_repo.next_version()
    head = await memory_repo.get_by_key(
        identity,
        target.memory_key,
        fresh=True,  # the head must be seen: a miss here could let a redact hit live data
        strong=True,  # ... and so must its latest version
        scope=WHOLE_NAMESPACE,
    )
    if head is not None and head.version == version:
        return MemoryRedactOutput(redacted=False, refused_head=True)
    if head is not None and gated:
        # Scrubbing a historical version of a locked key is a deletion of its
        # evidence: both lock modes refuse it.
        from server.memory.domain import lock as _lock

        _lock.assert_unlocked(head, "delete", op="memory.redact")
    # A lock on a profile key built from this memory refuses the redact before
    # anything is scrubbed, as a lock on the memory's own key does.
    profiles = await _profiles_built_from(org, target, memory_id, gated=gated)
    # A live head's link inputs, which the scrubs below read, need the code registry:
    # refuse before the first mutation while it is unread, so nothing is half scrubbed.
    from server.code.domain.index.repos import require_registry_read

    require_registry_read()

    now = naive_utc_now()
    reason_blob = reason[:512]
    by_blob = redacted_by[:128]
    # The named version, its copies on the key and every profile version built from it go
    # in one call: two mutations. A failure after them is reported, and a retry reaches
    # the same rows, since the lookups count redacted versions too.
    copies = await memory_repo.redact_versions(
        (
            org,
            target.namespace,
            target.agent,
            target.user_id,
            target.session_id,
            target.memory_key,
        ),
        memory_id,
        version,
        when=now,
        reason_blob=f"{reason_blob}|{by_blob}",
        head=(str(head.memory_id), head.version) if head is not None else None,
        profiles=[(p.session_id, p.memory_key) for p in profiles],
    )
    # The key's embedding and chunk rows are per key, not per version: scrub every one
    # whose text is not the live head's, the head read again now (every older one once
    # the key is deleted or its head was scrubbed).
    head_now = await memory_repo.get_by_key(
        identity, target.memory_key, fresh=True, strong=True, scope=WHOLE_NAMESPACE
    )
    if head_now is not None and head_now.redacted_at is not None:
        head_now = None
    records = await _purge_decision_records(org, target, [version, *copies], head_now)
    scrubs = await memory_repo.key_derivative_scrubs(
        org,
        target.namespace,
        target.agent,
        target.user_id,
        target.session_id,
        target.memory_key,
        head_live=head_now is not None,
        live_link_inputs=await _live_link_inputs(org, head_now),
        through=through,
        redacted_sha=target.content_sha256,
        live_sha=_live_sha(head_now),
        set_chunks_kept=await _kept_set_chunks(
            org, target.namespace, target.agent, target.user_id, target.memory_key
        ),
    )
    await memory_repo.run_scrubs(scrubs, apply=True)
    shared_keys = await _scrub_shared_copies(org, target, head_now)
    from server.memory.app.definition_review import redact_candidates

    await redact_candidates(org, target, head_now, copies)
    await _scrub_profile_derivatives(org, target, profiles, through=through)
    # A redacted value may already be quoted in a cached answer (7-day TTL), a precedent
    # (30 days) or a cached code.ask answer; each carries the keys of the memory it was
    # shown, so the text leaves with the row it quoted. A failure here is reported, not
    # swallowed: an ADMIN scrub that left the quote in place is not a completed redaction.
    # A scrubbed profile key may be the only row of a window that quoted the text, and so
    # may a shared copy's key, when the copy was promoted under another key. Windows hold
    # bare keys and every user's profile shares its key, so this reach is org-wide.
    cache_rows = precedent_rows = 0
    quoted = {*shared_keys, *(p.memory_key for p in profiles)} - {target.memory_key}
    for key in [target.memory_key, *sorted(quoted)]:
        cache_rows += await memory_repo.delete_llm_response_cache_by_key(org, key)
        cache_rows += await memory_repo.delete_code_answers_by_key(org, key)
        precedent_rows += await memory_repo.delete_ask_precedents_by_key(org, key)
    # Receivers hear of each version scrubbed, the later copies on the key included,
    # and of the newest one of each profile key built from the memory.
    await webhooks.announce(
        [("memory.redacted", memory_change(target, v)) for v in [version, *copies]]
        + [("memory.redacted", memory_change(p.head, p.newest)) for p in profiles if p.head]
    )
    # A `loom authority migrate` pre-copy holds the version too: the namespace leaves it,
    # to be copied again, redacted, by the next pass. The profiles and the shared copies
    # share the namespace. After the announcement, as it alone needs the copy's Postgres:
    # when it fails, the caller's retry removes it, and receivers already heard.
    from server.core import authority_copy

    if (copy := await authority_copy.marker()) is not None:
        await authority_copy.forget(copy, org, [target.namespace])
    return MemoryRedactOutput(
        redacted=True,
        redacted_at=now,
        cache_rows_deleted=cache_rows,
        precedent_rows_deleted=precedent_rows,
        records_deleted=records,
    )


async def _purge_decision_records(
    org: str, target: HistoryTarget, redacted: list[int], head_now: MemoryRow | None
) -> int:
    """Delete the typed records of the `redacted` versions of a decision's key, the named
    version and its later copies (`redaction_lineage.records_of_versions`); returns how
    many records. A version of any other memory reads no record table, and a key with no
    record of its writer reads nothing more. A failed read or purge raises: the
    redaction is not reported as made with a record left."""
    import server.memory.store as memory_repo

    # A journal revision whose payload was cleared names no type: it is read as a decision.
    if target.memory_type is not None and not is_decision(target.memory_type, target.tags):
        return 0
    key = (
        org,
        target.namespace,
        target.agent,
        target.user_id,
        target.session_id,
        target.memory_key,
    )
    records = await memory_repo.decision_records(key)
    if not records:
        return 0
    live = head_now.version if head_now is not None else None
    memory_ids = {target.memory_id}
    if head_now is not None:
        memory_ids.add(str(head_now.memory_id))  # a key written again takes a new id
    history = await memory_repo.key_versions(key, sorted(memory_ids))
    record_ids = records_of_versions(history, redacted, records, live=live)
    if not record_ids:
        return 0
    await memory_repo.purge_decision_records(org, target.namespace, target.memory_key, record_ids)
    # A delete moves no write mark: a record read answered before the purge is not reused.
    await namespace_write_marks.bump(org, target.namespace, "record")
    return len(record_ids)


async def quotes_a_redacted_key(org: str, namespace: str, keys: list[str]) -> bool:
    """For code.ask: whether any of `keys` of `namespace` has a redacted version. An
    unreadable stamp counts as one."""
    import server.memory.store as memory_repo

    try:
        return await memory_repo.keys_redacted(org, namespace, keys)
    except Exception as e:  # noqa: BLE001 — unknown: the answer is not cached
        log.debug("code.ask redaction read failed: %s", e)
        return True


async def delete_code_answers_quoting(org: str, keys: list[str]) -> None:
    """Every cached code.ask answer whose memory excerpts held any of `keys`."""
    import server.memory.store as memory_repo

    await memory_repo.delete_code_answers_quoting(org, keys)


@dataclass
class _ProfileScrub:
    """One profile key built from a redacted memory: the newest version built from
    it and the key's head."""

    agent: str
    session_id: str
    memory_key: str
    newest: int
    head: MemoryRow | None = None


async def _profiles_built_from(
    org: str, target: HistoryTarget, memory_id: str, *, gated: bool = True
) -> list[_ProfileScrub]:
    """The user's profile keys with a version built from the memory, each with its
    head; with `gated`, raises 423 LOCKED when a key's lock refuses a delete."""
    import server.memory.store as memory_repo
    from server.memory.domain import lock as _lock

    rows = await memory_repo.profile_keys_built_from(
        org, target.namespace, target.user_id, memory_id
    )
    profiles = [
        _ProfileScrub(str(r["agent"]), str(r["session_id"]), str(r["memory_key"]), int(r["newest"]))
        for r in rows
    ]
    for p in profiles:
        p.head = await memory_repo.get_by_key(
            memory_repo.Identity(
                org=org,
                namespace=target.namespace,
                agent=p.agent,
                user_id=target.user_id,
                session_id=p.session_id,
            ),
            p.memory_key,
            fresh=True,
            strong=True,
            scope=WHOLE_NAMESPACE,
        )
        if gated:
            _lock.assert_unlocked(p.head, "delete", op="memory.redact")
    return profiles


async def _scrub_profile_derivatives(
    org: str, target: HistoryTarget, profiles: list[_ProfileScrub], *, through: int
) -> None:
    """Scrub each listed profile key's derived rows: a model wrote them from the
    redacted text. The caller has scrubbed the versions; the worker rebuilds a
    scrubbed head from the user's current facts."""
    import server.memory.store as memory_repo

    for p in profiles:
        # The head read again now: one folded since without the memory keeps its rows. A
        # scrubbed head keeps no text, so none of the key's derived rows is live then.
        head = await memory_repo.get_by_key(
            memory_repo.Identity(
                org=org,
                namespace=target.namespace,
                agent=p.agent,
                user_id=target.user_id,
                session_id=p.session_id,
            ),
            p.memory_key,
            fresh=True,
            strong=True,
            scope=WHOLE_NAMESPACE,
        )
        if head is not None and (head.version <= p.newest or head.redacted_at is not None):
            head = None
        scrubs = await memory_repo.key_derivative_scrubs(
            org,
            target.namespace,
            p.agent,
            target.user_id,
            p.session_id,
            p.memory_key,
            head_live=head is not None,
            live_link_inputs=await _live_link_inputs(org, head),
            # A dropped head bounds nothing: a fold racing the redaction loses its search
            # row too, and the next fold rebuilds it.
            through=through if head is not None else None,
            live_sha=_live_sha(head),
            set_chunks_kept=await _kept_set_chunks(
                org, target.namespace, p.agent, target.user_id, p.memory_key
            ),
        )
        await memory_repo.run_scrubs(scrubs, apply=True)


async def _scrub_shared_copies(
    org: str, target: HistoryTarget, head_now: MemoryRow | None
) -> set[str]:
    """Scrub the shared copies promoted from the key that hold the redacted text, or that
    an earlier run scrubbed, and their search rows; return the copies' keys."""
    import server.memory.store as memory_repo

    if head_now is not None and head_now.content_sha256 == target.content_sha256:
        return set()
    source = promotion_source(
        org, target.namespace, target.agent, target.user_id, target.session_id, target.memory_key
    )
    shared = [
        c
        for c in await memory_repo.shared_copies(org, target.namespace, source)
        if c.value == REDACTED_VALUE or _content_sha256_of_stored(c.value) == target.content_sha256
    ]
    if not shared:
        return set()
    await memory_repo.scrub_shared_copies(org, target.namespace, source, shared)
    # A mutation moves no write mark: an answer from before the scrub is not reused.
    await namespace_write_marks.bump(org, target.namespace, "memory")
    return {c.memory_key for c in shared}


def _live_sha(head: MemoryRow | None) -> str:
    return head.content_sha256 if head is not None else ""


async def _kept_set_chunks(
    org: str, namespace: str, agent: str, user_id: str, key: str
) -> list[str] | None:
    """Under Postgres, the chunk hashes the key's live heads write, in any session; None
    on the ClickHouse authority, whose live chunks are the heads'."""
    import server.memory.store as memory_repo
    from server.core import pg
    from server.memory.app.set_chunks import set_chunk_identities
    from server.memory.store import pg_memory

    if not pg.enabled():
        return None
    ident = (namespace, agent, user_id, key)
    heads = (await pg_memory.chunk_heads(org, [ident], servable=False)).get(ident, [])
    if not heads:
        return []
    reach = await memory_repo.set_chunk_count(org, namespace, agent, user_id, key)
    return sorted(
        {
            sha
            for value, kind in heads
            for _, sha in set_chunk_identities(value, kind, key, at_least=reach)
        }
    )


async def _live_link_inputs(org: str, head: MemoryRow | None) -> str:
    """The inputs hash a code link made from the live head carries ('' with none)."""
    from server.memory.app.code_link_reads import inputs_now
    from server.memory.store import code_links

    # in the head shape the link worker hashes, so the two can only agree
    rows = await code_links.memory_heads(org, [head.memory_id]) if head is not None else []
    return inputs_now(org, rows[0]) if rows else ""


async def handle_memory_import_curated(
    input: MemoryImportCuratedInput,
) -> MemoryImportCuratedOutput:
    """Split a curated markdown doc into sections, write each via
    handle_memory_set, returning per-section verdicts.

    The caller chose to import this doc, so we don't queue candidates for
    review — but check_on_commit still fires, so a section contradicting a
    pinned memory is rejected per-row.
    """
    from server.memory.app.write import handle_memory_set

    sections = _split_curated_doc(input.content, input.heading_level)
    rows: list[MemoryImportCuratedRow] = []
    written = merged = rejected = skipped = 0

    source_uri = (input.source_uri or "").strip() or CURATED_DOC_UNNAMED
    base_tags = ["source-kind:curated_doc"] + list(input.extra_tags)

    for heading, body in sections:
        if not body.strip():
            rows.append(
                MemoryImportCuratedRow(
                    memory_key=_slugify_for_memory_key(heading),
                    section_heading=heading,
                    bytes_written=0,
                    verdict="skipped",
                    rejection_reason="empty section body",
                )
            )
            skipped += 1
            continue

        memory_key = _slugify_for_memory_key(heading)
        set_input = MemorySetInput(
            org=input.org,
            namespace=input.namespace,
            agent="-",
            user_id="-",
            session_id="-",
            memory_key=memory_key,
            memory_type="semantic",
            value=body,
            tags=base_tags + [f"section:{heading[:80]}"],
            confidence=1.0,
            source_trace=f"curated_doc://{source_uri}#{heading}",
        )

        try:
            result = await handle_memory_set(set_input)
        except ChecksRequiredError as e:
            # The other sections are still written; this one waits for the suite's results.
            rows.append(
                MemoryImportCuratedRow(
                    memory_key=memory_key,
                    section_heading=heading,
                    bytes_written=0,
                    verdict="rejected_checks_required",
                    rejection_reason=e.message,
                )
            )
            rejected += 1
            continue
        except QuotaExceededError as e:
            # Each later new key is refused the same way; revisions of live keys go on.
            rows.append(
                MemoryImportCuratedRow(
                    memory_key=memory_key,
                    section_heading=heading,
                    bytes_written=0,
                    verdict="rejected_quota",
                    rejection_reason=caller_text(e),
                )
            )
            rejected += 1
            continue
        except HTTPException as e:
            detail: dict[str, Any] = e.detail if isinstance(e.detail, dict) else {}
            code = (detail or {}).get("code") if isinstance(detail, dict) else None
            if code == "PINNED_CONFLICT":
                rows.append(
                    MemoryImportCuratedRow(
                        memory_key=memory_key,
                        section_heading=heading,
                        bytes_written=0,
                        verdict="rejected_pinned",
                        rejection_reason=(
                            (detail or {}).get("message", "") if isinstance(detail, dict) else ""
                        ),
                        pinned_blocker_id=(
                            (detail or {}).get("pinned_blocker_id")
                            if isinstance(detail, dict)
                            else None
                        ),
                    )
                )
                rejected += 1
                continue
            # Any other failure: report skipped rather than abort the import.
            rows.append(
                MemoryImportCuratedRow(
                    memory_key=memory_key,
                    section_heading=heading,
                    bytes_written=0,
                    verdict="skipped",
                    rejection_reason=f"{code or 'ERROR'}: {(detail or {}).get('message', '')[:200] if isinstance(detail, dict) else str(detail)[:200]}",  # noqa: E501
                )
            )
            skipped += 1
            continue

        # duplicate_of set means the write deduped onto an existing memory;
        # there's no separate "merged" signal, so dedup counts as merged.
        if result.duplicate_of:
            verdict = "duplicate"
            merged += 1
        else:
            verdict = "written"
            written += 1
        rows.append(
            MemoryImportCuratedRow(
                memory_key=memory_key,
                section_heading=heading,
                bytes_written=len(body),
                verdict=verdict,
            )
        )

    return MemoryImportCuratedOutput(
        rows=rows,
        written=written,
        merged=merged,
        rejected=rejected,
        skipped=skipped,
    )


def _version_time(version: Any) -> Any:
    """A version's write time: versions are epoch nanoseconds (`time.time_ns()`); anything
    outside a sane range is None."""
    from server.memory.store.rows import version_time

    try:
        ns = int(version)
    except (TypeError, ValueError):
        return None
    if not 10**18 <= ns < 4 * 10**18:  # 2001..2096
        return None
    return version_time(ns)
