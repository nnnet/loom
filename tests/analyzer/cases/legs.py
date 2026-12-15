"""The additive arms and helper legs of memory.search
(server/memory/app/retrieval/, memory/app/search/,
memory/store/, memory/app/deep_evidence.py): the chunk
leg's stages, the lexical union fallback, the key-match arm, graph / triple
/ derived / summary / state / temporal fetches, the keyed memory reads."""

from __future__ import annotations

from datetime import UTC, datetime
from types import SimpleNamespace
from typing import Any

from server.core.tag_sql import TagFilter
from server.identity.domain.read_scope import WHOLE_NAMESPACE, ReadFilters
from server.memory.domain.search_types import RowKey
from tests.analyzer.cases._common import AGENT, MODEL, NS, ORG, VEC, chunk_cand, rows_by_substring
from tests.analyzer.cases.search import _q
from tests.analyzer.corpus import Case, RecordingCH
from tests.unit.memory_rows import memory_head

MS = "server.memory.app.retrieval"
HS = "server.memory.app.search.sql"
MR = "server.memory.store"
DE = "server.memory.app.deep_evidence"

_AS_OF = datetime(2026, 1, 1, tzinfo=UTC)


def _stage2_row(session: str, index: int) -> dict[str, Any]:
    from tests.unit.test_chunk_two_stage import _stage2_row as real

    return dict(real(session, index))


_CHUNK_ROWS = rows_by_substring(
    {
        "system.columns": [{"n": 1}],
        "concat('chunk:'": [_stage2_row("s1", 3), _stage2_row("s2", 0)],
        "loom.memory_chunks": [chunk_cand("s1", 3), chunk_cand("s2", 0)],
    }
)


async def _chunks(ch: RecordingCH, c: dict[str, Any]) -> None:
    from server.memory.app.retrieval.chunks import _search_memory_chunks

    q = _q(
        entity_filter=["nate"] if c["entities"] else [],
        query_text="binoculars trip" if c["words"] else "42",
        top_k=5,
        session_ids=["s1"] if c["session_ids"] else [],
        user_id="alice" if c["user_id"] else None,
    )
    await _search_memory_chunks(ch, q, {"q": q.query_vec})


async def _search_trace(ch: RecordingCH, c: dict[str, Any]) -> None:
    from server.memory.app.retrieval import vector_search_trace

    await vector_search_trace(_q(entity_filter=["nate"] if c["entities"] else []), ch=ch)


async def _lexical(ch: RecordingCH, c: dict[str, Any]) -> None:
    from server.memory.app.retrieval.side_legs import _lexical_recall_fallback

    q = _q(
        query_text="grace hash join bucket spilling bug",
        top_k=5,
        scope=c["scope"],
        memory_type="preference" if c["memory_type"] else None,
        user_id="alice" if c["user_id"] else None,
        tags=["kind:lesson"] if c["tags"] else [],
    )
    await _lexical_recall_fallback(ch, q, limit=50, max_distance=0.9)


def _leg_input(c: dict[str, Any]) -> Any:
    """A request as the handler's leg predicates read it (agent, run, tags)."""
    from types import SimpleNamespace

    return SimpleNamespace(
        org=ORG,
        namespace=NS,
        agent=AGENT if c.get("agent") else "*",
        run_id="r" if c.get("run_id") else "",
        tags=["kind:lesson"] if c.get("tags") else [],
        tags_soft=False,
        include_duplicates=None,
    )


async def _anchor_pool(ch: RecordingCH, c: dict[str, Any]) -> None:
    """The entity / temporal anchor pool, with the tag and agent filters."""
    from server.memory.app.search.sql import _anchor_pool_where, anchor_pool_sql

    params: dict[str, Any] = {"org": ORG, "ns": NS, "limit": 30, "qv": VEC, "model": MODEL}
    where = _anchor_pool_where(_leg_input(c), params)
    preds = []
    if c["entities"]:
        params["ents"] = ["nate"]
        preds.append("hasAny(e.entities, {ents:Array(String)})")
    if c["dates"]:
        params["anchor_dates"] = ["2026-01-01"]
        preds.append(
            "arrayExists(d -> (e.temporal_anchor IS NOT NULL AND abs(dateDiff('day', e.temporal_anchor, "
            "parseDateTimeBestEffortOrNull(d))) <= 14) OR (e.valid_at IS NOT NULL AND "
            "abs(dateDiff('day', e.valid_at, parseDateTimeBestEffortOrNull(d))) <= 14), {anchor_dates:Array(String)})"
        )
    if not preds:
        return
    await ch.query_all(
        anchor_pool_sql(" AND ".join(where) + " AND (" + " OR ".join(preds) + ")", params["limit"]),
        params,
    )


async def _digest_descent(ch: RecordingCH, c: dict[str, Any]) -> None:
    """The digest descent's per-session read, with the tag filter."""
    from server.memory.app.search.sql import _digest_descent_where, digest_descent_sql

    params: dict[str, Any] = {"org": ORG, "ns": NS, "sid": "s1", "k": 5, "qv": VEC, "model": MODEL}
    where = _digest_descent_where(_leg_input(c), params)
    await ch.query_all(digest_descent_sql(" AND ".join(where)), params)


_KEY_WHERE = " AND ".join(
    [
        "e.org = {org:String}",
        "e.namespace = {ns:String}",
        "e.embedding_model = {model:String}",
        "e.embedding_dim > 0",
        "e.tombstoned_at IS NULL",
        "e.status IN ('active', 'duplicate', 'conflicted')",
        "(e.agent = {agent:String} OR e.scope = 'shared')",
    ]
)
_KEY_PARAMS = {
    "org": ORG,
    "ns": NS,
    "model": MODEL,
    "agent": AGENT,
    "run_id": "r",
    "stems": ["task", "worktre", "path"],
    "limit": 30,
    "min_strength": 0.5,
    "qv": [0.0] * 8,
    "pool_keys": ["user_task_worktree", "user_task_status"],
}


async def _key_match(ch: RecordingCH, c: dict[str, Any]) -> None:
    from server.memory.app.search.sql import key_match_component_sql, key_match_sql

    where = _KEY_WHERE + (" AND e.run_id = {run_id:String}" if c["run_id"] else "")
    if c["tags"]:
        where += " AND hasAny(e.tags, {tags:Array(String)})"
    fn = key_match_component_sql if c["component"] else key_match_sql
    await ch.query_all(fn(where), {**_KEY_PARAMS, "tags": ["kind:lesson"]})


async def _key_match_precheck(ch: RecordingCH, c: dict[str, Any]) -> None:
    from server.memory.app.search.sql import key_match_precheck_sql

    await ch.query_all(
        key_match_precheck_sql(), {"org": ORG, "ns": NS, "stems": _KEY_PARAMS["stems"]}
    )


async def _graph_legs(ch: RecordingCH, c: dict[str, Any]) -> None:
    from server.memory.app.retrieval import (
        fetch_derived_aggregate,
        fetch_graph_neighbors,
        fetch_triple_matched_memories,
    )

    acc = ["n", "n2"] if c["accessible"] else None
    await fetch_graph_neighbors(
        ch,
        org=ORG,
        namespace=NS,
        seed_entities=["clickhouse", "nate"],
        hops=c["hops"],
        hub_skip_degree=0 if c["triples"] else 500,
        accessible_namespaces=acc,
    )
    await fetch_triple_matched_memories(
        ch,
        org=ORG,
        namespace=NS,
        query_triples=[("user", "likes", "tea")],
        verb_sets=[["likes", "enjoy"]] if c["triples"] else None,
    )
    await fetch_derived_aggregate(
        ch,
        org=ORG,
        namespace=NS,
        subject="user",
        predicate="likes" if c["triples"] else None,
        category="food" if c["hops"] == 2 else None,
        object_like="tea" if c["triples"] else None,
        subject_canonical_expanded=["user", "me"] if c["accessible"] else None,
        since=_AS_OF if c["accessible"] else None,
    )


async def _summary_legs(ch: RecordingCH, c: dict[str, Any]) -> None:
    from server.memory.app.retrieval import (
        fetch_current_state_observation,
        fetch_entity_summaries,
        fetch_session_summaries,
        fetch_temporal_diff,
    )

    user = "alice" if c["user_id"] else None
    await fetch_session_summaries(
        ch,
        org=ORG,
        namespace=NS,
        agent=AGENT,
        user_id=user,
        query_vec=VEC,
        embedding_model=MODEL,
        run_id="run-1" if c["user_id"] else None,
    )
    await fetch_entity_summaries(
        ch,
        org=ORG,
        namespace=NS,
        agent=AGENT,
        user_id=user,
        query_vec=VEC,
        embedding_model=MODEL,
        entity_filter=["nate"],
    )
    await fetch_current_state_observation(
        ch,
        org=ORG,
        namespace=NS,
        agent=AGENT,
        user_id=user,
        query_vec=VEC,
        embedding_model=MODEL,
        entity_filter=["nate"],
    )
    await fetch_temporal_diff(
        ch,
        org=ORG,
        namespace=NS,
        agent=AGENT,
        user_id=user,
        operand_vecs=[VEC, VEC],
        embedding_model=MODEL,
        observation_date="2026-01-01" if c["observed"] else None,
        to_observation=c["observed"],
        run_id="run-1" if c["user_id"] else "",
    )


async def _related_by_entities(ch: RecordingCH, c: dict[str, Any]) -> None:
    """memory.related past its source row: the namespace scan of the rows sharing an
    entity, then the excerpts of the matches."""
    from server.memory import store as M
    from server.memory.store import Identity

    ident = Identity(org=ORG, namespace=NS, agent=AGENT, user_id="-", session_id="-")
    await M.find_related_by_entities(ident, "k1", ch=ch, scope=WHOLE_NAMESPACE)


_RELATED_ROWS = rows_by_substring(
    {
        "SELECT entities, sensitivity": [{"entities": ["alice"], "sensitivity": "low"}],
        "AS overlap_count": [
            {
                "memory_id": "00000000-0000-0000-0000-000000000001",
                "memory_key": "k2",
                "memory_type": "decision",
                "version": 1,
                "agent": AGENT,
                "user_id": "-",
                "session_id": "-",
                "shared_entities": ["alice"],
                "overlap_count": 1,
            }
        ],
    }
)


async def _memory_reads(ch: RecordingCH, c: dict[str, Any]) -> None:
    from server.memory import store as M
    from server.memory.store import Identity

    ident = Identity(org=ORG, namespace=NS, agent=c["agent"], user_id=c["user_id"], session_id="-")
    as_of = _AS_OF if c["as_of"] else None
    await M.get_many_by_keys(ident, ["k1", "k2"], ch=ch, scope=WHOLE_NAMESPACE)
    await M.get_by_key(
        ident,
        "k1",
        ch=ch,
        include_expired=not c["as_of"],
        include_tombstoned=c["as_of"],
        include_usage_totals=c["as_of"],
        scope=WHOLE_NAMESPACE,
    )
    await M.get_by_id(
        "00000000-0000-0000-0000-000000000001",
        org=ORG,
        ch=ch,
        include_tombstoned=c["as_of"],
        include_usage_totals=c["as_of"],
        scope=WHOLE_NAMESPACE,
        namespace=NS,
    )
    await M.heads_by_ids(
        ORG, NS, ["00000000-0000-0000-0000-000000000001"], ch=ch, strong=c["as_of"]
    )
    await M.list_by_namespace(
        ident,
        memory_type="preference" if c["as_of"] else None,
        pinned_only=c["as_of"],
        key_prefix="user_" if c["as_of"] else None,
        order_by=c["order_by"],
        # memory.list's tag match (every tag, both sides lowercased), or memory.search's exact one.
        tag_filter=(
            TagFilter(("kind:lesson", "kind:fact"), "folded_all")
            if c["as_of"]
            else TagFilter(("kind:lesson",), "exact_any")
        ),
        include_tombstoned=c["as_of"],
        exclude_high_sensitivity=c["as_of"],
        ch=ch,
        include_duplicates=c["as_of"],
        include_lapsed=c["as_of"],
        exclude_transcripts=not c["as_of"],
        exclude_memory_types=[] if c["as_of"] else ["episodic", "reflection"],
        scope=WHOLE_NAMESPACE,
    )
    await M.count_by_namespace(
        ident,
        memory_type="preference" if c["as_of"] else None,
        key_prefix="user_" if c["as_of"] else None,
        source_trace="s" if c["as_of"] else None,
        tag_filter=TagFilter(("kind:lesson", "kind:fact"), "folded_all") if c["as_of"] else None,
        created_since=as_of,
        ch=ch,
        include_duplicates=c["as_of"],
        scope=WHOLE_NAMESPACE,
    )
    await M.list_history(ident, "k1", ch=ch, scope=WHOLE_NAMESPACE)
    await M.list_history(
        ident,
        "k1",
        without=[("00000000-0000-0000-0000-000000000001", 1)],
        ch=ch,
        scope=WHOLE_NAMESPACE,
    )
    await M.find_related_by_entities(ident, "k1", ch=ch, scope=WHOLE_NAMESPACE)
    # the head of each key that carries an id, and the consolidation run that names a
    # deleted id as a source at its tombstone's second
    from server.memory.store import consolidation_runs

    one = "00000000-0000-0000-0000-000000000001"
    await M.live_heads(ORG, [one], [NS], strong=c["as_of"], ch=ch)
    await consolidation_runs.merged_into(
        ORG, [(NS, one, datetime(2026, 1, 1))], strong=c["as_of"], ch=ch
    )


async def _past_time_search(ch: RecordingCH, scope: Any, record_ns: int, *, narrowed: bool) -> None:
    """The two legs of a search at another time over the as-of set: about the record
    alone, where the set applies the served statuses, expiry and validity end, and about
    a world time, where it does not; unfiltered, and with every filter of a search."""
    from server.memory.app.retrieval.lexical import _lexical_score_expr
    from server.memory.store import past_time, past_time_search

    words = _q(query_text="binoculars trip", search_mode="lexical")
    for served in (("active", "conflicted"), None):
        search = past_time_search.SearchSet(
            query=past_time.ScopeQuery(
                org=ORG,
                namespace=NS,
                agent="bot" if narrowed else "*",
                user_id="u1" if narrowed else "*",
                session_id="s1" if narrowed else "*",
            ),
            served=served,
            memory_type="preference" if narrowed else None,
            excluded_types=() if narrowed else ("episodic", "profile", "reflection"),
            tags=("kind:fact",) if narrowed else (),
            run_id="run-1" if narrowed else None,
            session_ids=("s1", "s2") if narrowed else (),
            exclude_keys=("k9",) if narrowed else (),
        )
        as_of = past_time_search.as_of_set(
            search, record_ns, scope=scope, since_s=1_700_000_000, margin_s=60
        )
        sql, params = past_time_search.vector_leg(as_of, ORG, NS, MODEL, VEC, 60)
        await past_time_search.candidates(sql, params, "value_distance", ch=ch)
        score_params: dict[str, Any] = {}
        score = _lexical_score_expr(words, score_params)
        sql, params = past_time_search.words_leg(as_of, score, 60)
        await past_time_search.candidates(sql, params | score_params, "score", ch=ch)


async def _upstream_reads(ch: RecordingCH, c: dict[str, Any]) -> None:
    """The statements of upstream notes: the watched edges out of keys and into them, the
    namespace's edge windows, the versions of keys without their text and their changes
    since a time, and the keys moved rows went to."""
    from datetime import UTC, datetime

    from server.identity.domain.read_scope import ReadFilters
    from server.memory.store import operator_edges, upstream_reads

    scope = (
        ReadFilters(scope="own_session", user_id="u1", session_id="s1")
        if c["narrowed"]
        else WHOLE_NAMESPACE
    )
    await operator_edges.counted_edges(ORG, NS, ["k1", "k2"], ch=ch)
    # Every stored column of the watched edges out of one key, for an edge write to copy.
    await operator_edges.watched_edge_rows(ORG, NS, "k1", ch=ch)
    await upstream_reads.ladder_versions(ORG, NS, ["k1", "k2"], scope=scope, ch=ch)
    await operator_edges.edges_into(ORG, NS, ["k1"], ch=ch)
    await operator_edges.window_end(ORG, NS, after="", rows=100_000, ch=ch)
    await operator_edges.counted_edge_window(ORG, NS, after="", end="k9", ch=ch)
    await operator_edges.counted_edge_window(ORG, NS, after="k9", end=None, ch=ch)
    await operator_edges.any_counted_edge(ORG, NS, ch=ch)
    since = datetime(2026, 1, 1, tzinfo=UTC)
    await upstream_reads.changed_upstreams(
        ORG, NS, {"k1": since, "k2": since}, scope=scope, limit=2_000, ch=ch
    )
    # The keys the rows a move retired went to.
    moved = "00000000-0000-0000-0000-000000000001"
    await upstream_reads.keys_of_ids(ORG, NS, [moved], scope=scope, ch=ch)


async def _past_time_reads(ch: RecordingCH, c: dict[str, Any]) -> None:
    """The statements of a read of memory at another time, whole-namespace and narrowed."""
    from server.identity.domain.read_scope import ReadFilters
    from server.memory.store import history, past_time, refusals

    scope = (
        ReadFilters(scope="own_session", user_id="u1", session_id="s1")
        if c["narrowed"]
        else WHOLE_NAMESPACE
    )
    ids = [("bot", "u1", "s1", "k1"), ("bot", "u1", "s1", "k2")]
    record_ns = 1_700_000_000_000_000_000
    await past_time.versions_at(ORG, NS, ids, record_ns, scope=scope, ch=ch)
    # a list's page: the versions without their text, then the text of the ones it serves
    await past_time.versions_at(ORG, NS, ids, record_ns, scope=scope, text=False, ch=ch)
    await past_time.version_rows(ORG, NS, [(ids[0], 3), (ids[1], 1)], scope=scope, ch=ch)
    # the versions held of the keys a run was served, the versions at or below the
    # ones it names with the text of those alone, today's rows of those that changed,
    # and the passages of its documents
    await past_time.ladder(ORG, NS, ["k1", "k2"], scope=scope, ch=ch)
    await past_time.versions_naming(
        ORG, NS, [(ids[0], 3), (ids[1], 1)], record_ns, scope=scope, ch=ch
    )
    await past_time.rows_today(ORG, NS, ids, scope=scope, ch=ch)
    from server.knowledge.store import past_time as documents_then

    await documents_then.passages_named(ORG, NS, [("doc://a", 3, 0)], [("doc://b", 4)], ch=ch)
    # whether the namespace holds a document the retired-version purge reaches
    await documents_then.holds_imported(ORG, NS, ch=ch)
    await past_time.bounds_and_heads(ORG, NS, ids, record_ns, scope=scope, ch=ch)
    # with no key asked, the directory leg alone
    await past_time.bounds_and_heads(ORG, NS, [], record_ns, scope=scope, ch=ch)
    # the erasure ledger alone, and with the sizes leg of the probes' refusal scopes
    await past_time.ledger_and_sizes(ORG, NS, 1_700_000_000, 60, [], ch=ch)
    passage = "a removed passage of more tokens than one anchor hashes, to its end"
    probes = [
        refusals.read_probe((ORG, NS, user), [passage], erasure_only=erasure_only)
        for user, erasure_only in (("u1", False), ("u1", True), ("u2", False))
    ]
    await past_time.ledger_and_sizes(ORG, NS, 1_700_000_000, 60, probes, ch=ch)
    # the digest match of those probes: the candidates, then the anchors of a long text
    await refusals.refused_sized(ch, [(probe, [3, 0]) for probe in probes])
    await past_time.holders_at(
        ORG, NS, ["k1"], record_ns, user_id="u1" if c["narrowed"] else None, scope=scope, ch=ch
    )
    await past_time.key_of_id(ORG, NS, "00000000-0000-0000-0000-000000000001", scope=scope, ch=ch)
    await past_time.namespaces_of_id(ORG, "00000000-0000-0000-0000-000000000001", ch=ch)
    await past_time.before_retained_history(ORG, NS, record_ns, scope=scope, ch=ch)
    await _past_time_search(ch, scope, record_ns, narrowed=c["narrowed"])
    await history.earliest_version_in_namespace(ORG, NS, scope=scope, ch=ch)
    # the text of the first ranked shared copies the history serves
    await past_time.shared_rows(ORG, NS, [("k1", 3), ("k2", 1)], 5, ch=ch)
    # the versions the shared copies hold of the keys a run was served, and the current
    # copy of each
    await past_time.shared_ladder(ORG, NS, ["k1", "k2"], ch=ch)
    await past_time.shared_heads(ORG, NS, keys=["k1", "k2"], ch=ch)
    # the keys that changed in a window: the key that ends a page's span, the page to
    # the end of the scope and up to a key, its detail rows and the counts; narrowed,
    # with a retention window and without what a user erasure's fence drops, which the
    # two statements of the history start leave out too
    changed = past_time.ChangeQuery(
        org=ORG,
        namespace=NS,
        agent="bot" if c["narrowed"] else None,
        user_id="u1" if c["narrowed"] else None,
        session_id=None,
        since_ns=record_ns - 86_400_000_000_000,
        until_ns=record_ns,
        retention_days=30 if c["narrowed"] else None,
        now_s=1_700_000_000,
        fenced_users=("u2",) if c["narrowed"] else (),
    )
    await past_time.changed_keys(
        changed,
        scope=scope,
        kinds=["added", "deleted"] if c["narrowed"] else [],
        after=ids[0] if c["narrowed"] else None,
        limit=10,
        ch=ch,
    )
    await ch.query_all(*past_time._changes(changed, scope=scope, after=ids[0], up_to=ids[1]))
    await past_time._change_details(ch, changed, [(ids[0], 3)])
    await past_time.change_counts(changed, scope=scope, ch=ch)
    fenced = changed.fenced_users
    await past_time.before_retained_history(
        ORG, NS, record_ns, scope=scope, fenced_users=fenced, ch=ch
    )
    await history.earliest_version_in_namespace(ORG, NS, scope=scope, fenced_users=fenced, ch=ch)
    # a list's keys: the first page of a whole namespace by its head at the record time,
    # and a later page of one identity under a prefix, for a world time
    head = past_time.HeadFilters(
        served=("active", "conflicted"),
        memory_type="preference",
        tag_filter=TagFilter(("kind:lesson", "kind:fact"), "folded_all"),
        source_trace="s",
        pinned_only=True,
        conflicted_only=True,
    )
    listed = (
        past_time.ScopeQuery(ORG, NS, "bot", "u1", "s1", prefix="user_")
        if c["narrowed"]
        else past_time.ScopeQuery(ORG, NS, "*", "*", "*", head=head)
    )
    await past_time.keys_at(
        listed,
        record_ns,
        scope=scope,
        after=ids[0] if c["narrowed"] else None,
        limit=101,
        since_s=1_700_000_000,
        margin_s=60,
        ch=ch,
    )


async def _memory_finders(ch: RecordingCH, c: dict[str, Any]) -> None:
    from server.memory import store as M

    user = "alice" if c["user_id"] else None
    vec = VEC if c["vector"] else None
    await M.find_by_content_terms(
        org=ORG,
        namespace=NS,
        terms=["deploy", "window"],
        scope=c["scope"],
        agent=AGENT,
        user_id=user,
        cues=["friday"] if c["vector"] else None,
        ch=ch,
    )
    await M.find_by_identifier(
        org=ORG,
        namespace=NS,
        identifiers=["PR-1"],
        query_embedding=vec,
        scope=c["scope"],
        agent=AGENT,
        user_id=user,
        case_insensitive=c["vector"],
        order="cosine" if c["vector"] else "recent",
        ch=ch,
    )
    await M.find_by_key_facet(
        org=ORG, namespace=NS, facets=["deploy"], scope=c["scope"], agent=AGENT, user_id=user, ch=ch
    )
    await M.find_by_key_prefix(
        org=ORG,
        namespace=NS,
        prefixes=["user_"],
        scope=c["scope"],
        agent=AGENT,
        user_id=user,
        ch=ch,
    )
    await M.find_chunks_by_identifier(
        org=ORG,
        namespace=NS,
        identifiers=["PR-1"],
        query_embedding=vec,
        scope=c["scope"],
        agent=AGENT,
        case_insensitive=c["vector"],
        markers=["fixed"] if c["vector"] else None,
        order="cosine" if c["vector"] else "recent",
        ch=ch,
    )
    await M.find_chunks_by_session_date(
        org=ORG,
        namespace=NS,
        start_date="2026-01-01",
        end_date="2026-01-31",
        query_embedding=vec,
        scope=c["scope"],
        agent=AGENT,
        ch=ch,
    )
    await M.find_history_target(ORG, "00000000-0000-0000-0000-000000000001", 7, ch=ch)
    await M.get_canonical_row(ORG, "00000000-0000-0000-0000-000000000001", ch=ch)
    await M.consolidated_dependents_of(ORG, NS, "k1", ch=ch)
    await M.live_source_keys(ORG, NS, ["k1"], ch=ch)
    # The user_id axis drives a rollback's two history reads with and without a retention
    # window in force.
    window = {"retention_days": 30, "now_s": 1_700_000_000} if c["user_id"] else {}
    await M.earliest_version_in_namespace(ORG, NS, **window, ch=ch)
    await M.fetch_version_rows(ORG, NS, [("k1", 1)], ch=ch)
    await M.status_before(
        memory_head(org=ORG, namespace=NS, agent=AGENT, memory_key="k1", version=7), ch=ch
    )
    await M.rollback_change_rows(
        ORG, NS, 5, memory_keys=["k1"] if c["vector"] else None, **window, ch=ch
    )
    await M.find_duplicate_clusters(ORG, NS, ch=ch)
    await M.find_orphan_duplicates(ORG, NS, ch=ch)
    # The served-duplicate truth read, the canonical read, the collapse worklist
    # The user_id axis drives both forms: a read bounded to one user and the whole namespace.
    dup_scope = (
        ReadFilters(scope="own_user", user_id="u1", session_id=None)
        if c["user_id"]
        else WHOLE_NAMESPACE
    )
    rows = [RowKey(NS, "a", "-", "-", "k1"), RowKey(NS, "a", "-", "-", "k2")]
    await M.status_by_rows(ORG, rows, scope=dup_scope, ch=ch)
    await M.canonical_rows_by_ids(
        ORG, [NS], ["00000000-0000-0000-0000-000000000001"], scope=dup_scope, ch=ch
    )
    await M.superseded_successors(ORG, rows[:1], scope=dup_scope, ch=ch)
    await M.live_ids_in_scope(
        ORG, [NS], ["00000000-0000-0000-0000-000000000001"], scope=dup_scope, ch=ch
    )
    await M.find_duplicate_pairs(ORG, NS, key_prefix="user_" if c["vector"] else "", ch=ch)
    await M.embedding_mirror_for_keys(ORG, NS, ["k1"], ch=ch)
    await M.divergent_namespaces(ORG, since_days=7 if c["vector"] else 0, ch=ch)
    await M.live_embedding_rows_for_key(
        ch, org=ORG, namespace=NS, agent=AGENT, user_id="-", session_id="-", memory_key="k1"
    )
    await M.live_shared_embedding_rows_for_key(ch, org=ORG, namespace=NS, memory_key="k1")
    await M.live_shared_embedding_rows_for_key(
        ch, org=ORG, namespace=NS, memory_key="k1", strong=True
    )


_STUB_KEY = {
    "org": ORG,
    "namespace": NS,
    "agent": AGENT,
    "user_id": "-",
    "session_id": "s1",
    "scope": "private",
    "embedding_model": MODEL,
    "memory_key": "k1",
}
# A candidate stub and its confirmation, so the selection reaches its FINAL read.
_STUB_ROWS = rows_by_substring(
    {"HAVING argMax(embedding_dim": [_STUB_KEY], "PREWHERE embedding_dim": [_STUB_KEY]}
)


async def _embedding_stubs(ch: RecordingCH, c: dict[str, Any]) -> None:
    """The embedding worker's reads exclude held rows before their limits; the heads of
    the stubs it picked are one keyed read."""
    from server.memory import store as M

    await M.find_embedding_stubs(batch_size=10, max_attempts=3, ch=ch, exclude_orgs=frozenset())
    await M.stub_heads([(ORG, NS, AGENT, "-", "s1", "k1")], ch=ch)


# A qualifying physical row, so the expiry read goes past its probe.
_EXPIRED_ROWS = rows_by_substring({"SELECT 1": [{"1": 1}]})


async def _expired_candidates(ch: RecordingCH, c: dict[str, Any]) -> None:
    """The expiry sweep's batch statement: the keys that hold a qualifying physical row,
    of their heads the ones still due, and the projection of those."""
    from server.memory import store as M

    org = ORG if c["filters"] else None
    ns = NS if c["filters"] else None
    refused = ("held",) if c["filters"] else ()
    await M.find_expired_candidates(org_filter=org, namespace_filter=ns, ch=ch, refused=refused)


# A live head that no embedding row mirrors, so the queue reaches its keyed read of the
# key's embedding rows.
_QUEUE_ROWS = rows_by_substring(
    {
        "FROM loom.memory AS m FINAL": [
            {
                "org": ORG,
                "namespace": NS,
                "agent": AGENT,
                "user_id": "-",
                "session_id": "-",
                "memory_key": "k1",
                "memory_type": "semantic",
                "content_excerpt": "a copied fact",
                "content_sha256": "a" * 64,
                "created_at": datetime(2026, 1, 1, tzinfo=UTC),
                "version": 1,
            }
        ]
    }
)


async def _queue_for_embedding(ch: RecordingCH, c: dict[str, Any]) -> None:
    """A writer's stub for a memory stored without its vector: the keys' live heads,
    then the scope, model and hash of each key's live embedding rows."""
    from server.memory import store as M

    await M.queue_for_embedding([(ORG, NS, AGENT, "-", "-", "k1")], embedding_model=MODEL, ch=ch)


async def _keys_and_fence(ch: RecordingCH, c: dict[str, Any]) -> None:
    from server.memory import store as M
    from server.memory.store import reads

    # memory.keys' one read of the namespace, and the write fence's reads before an insert:
    # the versions above, then the column hashes of a copy and the row it copies
    await M.live_keys(ORG, NS, scope=WHOLE_NAMESPACE, limit=10, ch=ch)
    row = {"agent": AGENT, "user_id": "-", "session_id": "-", "memory_key": "k", "version": 1}
    await M.versions_above(ORG, NS, [row], ch=ch)
    await M.copy_hashes(ORG, NS, [(AGENT, "-", "-", "k", 1), (AGENT, "-", "-", "k", 2)], ch=ch)
    await reads.guidance_heads([(ORG, NS, AGENT, "-", "-", "k")])
    # memory.search's date window: the served rows' dates, read before the cut
    await reads.row_dates([(ORG, NS, AGENT, "-", "-", "k")])
    # memory.import's read of each key's newest version in every session of the identity
    pinned = ReadFilters(scope="own_user", user_id="u1", session_id=None)
    for user_id, scope in (("-", WHOLE_NAMESPACE), ("u1", pinned)):
        await M.key_heads_across_sessions(ORG, NS, AGENT, user_id, ["k1", "k2"], scope=scope, ch=ch)
    # and its read of the category links already stored for its keys
    from server.memory.store import categories

    await categories.link_states(ORG, NS, ["k1", "k2"], ch=ch)


# The citation read's answer: one row, so the keyed value read runs.
_CITED_ROWS = rows_by_substring(
    {
        "AS id, version, sensitivity": [
            {
                "memory_key": "k",
                "id": "00000000-0000-0000-0000-000000000001",
                "version": 1,
                "sensitivity": "",
                "value_len": 10,
                "redacted": False,
                "agent": AGENT,
                "user_id": "-",
                "session_id": "-",
                "memory_type": "semantic",
                "source_class": "tool",
                "updated_at": _AS_OF,
            }
        ],
    }
)


async def _live_revisions(ch: RecordingCH, c: dict[str, Any]) -> None:
    from server.memory.store.reads import live_revisions

    # namespace.audit / namespace.validate's citation read: by id, by identity, by both
    await live_revisions(
        ORG,
        NS,
        scope=WHOLE_NAMESPACE,
        memory_ids=[] if c["named"] == "identity" else ["00000000-0000-0000-0000-000000000001"],
        identities=[] if c["named"] == "id" else [(AGENT, "-", "-", "k")],
        hash_max_bytes=1 << 16,
        ch=ch,
    )


async def _proposal_decision_reads(ch: RecordingCH, c: dict[str, Any]) -> None:
    from server.memory.store.reads import pending_heads_by_keys, whole_rows

    # memory.proposal_decide: every pending head of its keys, then the picked rows whole
    await pending_heads_by_keys(ORG, NS, ["k1", "k2"], cap=2000, ch=ch)
    head = {"memory_id": "00000000-0000-0000-0000-000000000001", "version": 1}
    await whole_rows(ORG, NS, [head], ch=ch)


async def _memory_workers(ch: RecordingCH, c: dict[str, Any]) -> None:
    from server.memory import store as M
    from server.memory.domain.repair_walk import KeySlice
    from server.memory.store import key_slices

    org = ORG if c["filters"] else None
    ns = NS if c["filters"] else None
    since = 3600 if c["filters"] else None
    await M.find_embedding_stubs(
        batch_size=10,
        max_attempts=3,
        org_filter=org,
        namespace_filter=ns,
        ch=ch,
        exclude_orgs=frozenset(),
    )
    # whom a job's call over a session is for: its newest live version's writer
    await M.session_writers([(ORG, NS, AGENT, "-", "s1")], ch=ch)
    # the orphan scan: the windowed one against the served slot's rows by content hash,
    # and one slice of the walk on the identity
    await M.find_memories_without_embedding_rows(
        batch_size=10,
        embedding_model=MODEL,
        since_seconds=3600,
        org_filter=org,
        namespace_filter=ns,
        ch=ch,
    )
    after = (NS, AGENT, "-", "-", "k1") if c["filters"] else None
    key_slice = KeySlice(ORG, after, (NS, AGENT, "-", "-", "k9"))
    await M.find_orphans_in_slice(batch_size=10, key_slice=key_slice, namespace_filter=ns, ch=ch)
    # the walk's reads: the next org, the end of a slice, the agent's keys a step passed
    # and the key a resumed walk goes on from
    await key_slices.next_memory_org(ORG, org_filter=org, namespace_filter=ns, ch=ch)
    await M.slice_end(ORG, after, rows=50_000, namespace_filter=ns, ch=ch)
    await key_slices.agent_keys_through(ORG, after, (NS, AGENT, "-", "-", "k9"), ch=ch)
    await key_slices.agent_key_at(ORG, NS, AGENT, 7, ch=ch)
    # memory.reindex's read, with and without the missing-model filter, from the
    # newest memory and below a cursor's position
    for below in (None, M.ReindexPosition(1_700_000_000, AGENT, "-", "-", "k9")):
        await M.find_memories_to_reindex(
            ORG, NS, embedding_model="m", force=not c["filters"], limit=10, after=below, ch=ch
        )
    await M.find_unentitied_keys(
        batch_size=10,
        org_filter=org,
        namespace_filter=ns,
        since_seconds=since,
        ch=ch,
        exclude_orgs=frozenset(),
    )
    await M.find_unentitied_keys(
        batch_size=10,
        key_slice=key_slice,
        namespace_filter=ns,
        ch=ch,
        exclude_orgs=frozenset(),
    )
    await M.find_unentitied_memories(
        batch_size=10,
        org_filter=org,
        namespace_filter=ns,
        since_seconds=since,
        ch=ch,
        exclude_orgs=frozenset(),
    )
    await M.find_expired_candidates(org_filter=org, namespace_filter=ns, ch=ch, refused=())
    await M.reconcile_embedding_status(ORG, NS, dry_run=not c["filters"], ch=ch)
    await M.heal_divergent_entities(ch=ch)
    # The entity extractor's batched write and its exact-key read
    await M.memory_rows_by_identity_keys([(ORG, NS, AGENT, "-", "-", "k1")], ch=ch)
    # bulk_set's live-row lookup reads the same keys with sequential consistency
    await M.memory_rows_by_identity_keys([(ORG, NS, AGENT, "-", "-", "k1")], ch=ch, sequential=True)
    # namespace.rollback's reinstate reads each key's head, a deleted one included
    await M.memory_rows_by_identity_keys(
        [(ORG, NS, AGENT, "-", "-", "k1")], ch=ch, sequential=True, include_tombstoned=True
    )
    # and each key's live vector row, whose resolver mark a stub of the same text keeps
    await M.conflict_marks([(ORG, NS, AGENT, "-", "-", "k1")], model="m", ch=ch)
    # The sensitivity sweep's owed facts read ClickHouse's head version
    await M.clickhouse_head_versions([(ORG, NS, AGENT, "-", "-", "k1")], ch=ch)
    await ch.query_all(M.status_divergence_sql(), {})


_ENTITY_KEY = {
    "org": ORG,
    "namespace": NS,
    "agent": AGENT,
    "user_id": "-",
    "session_id": "-",
    "memory_key": "k1",
}
_ENTITY_SHA = "a" * 64


def _entity_rows() -> Any:
    """A head at the version extracted and one search document of it, so the entity pass
    reaches its commit and its mirror copy."""
    from server.memory import store as M
    from tests.unit.memory_rows import projection_row

    head = projection_row(
        org=ORG, namespace=NS, agent=AGENT, memory_key="k1", version=1, content_sha256=_ENTITY_SHA
    )
    document = {
        **M.EMBEDDING_PERSISTED_COLS,
        **_ENTITY_KEY,
        "scope": "private",
        "embedding_model": MODEL,
        "embedding": VEC,
        "embedding_dim": len(VEC),
        "content_sha256": _ENTITY_SHA,
        "version": 1,
    }
    return rows_by_substring(
        {
            "FROM loom.memory_embeddings FINAL": [document],
            "SELECT DISTINCT": [{**_ENTITY_KEY, "scope": "private", "embedding_model": MODEL}],
            "FROM loom.memory FINAL": [head],
        }
    )


async def _entity_write(ch: RecordingCH, c: dict[str, Any]) -> None:
    """The entity extractor's candidate read and its batched write over the head read."""
    from server.memory import store as M

    await M.read_unentitied_rows([_ENTITY_KEY], ch=ch)
    item = {**_ENTITY_KEY, "version": 1, "content_sha256": _ENTITY_SHA, "entities": ["alice"]}
    await M.apply_entities_batch([item], ch=ch)


async def _deep_evidence(ch: RecordingCH, c: dict[str, Any]) -> None:
    from server.memory.app.deep_evidence import fetch_raw_evidence

    await fetch_raw_evidence(
        org=ORG,
        namespace=NS,
        memory_keys=["k1", "k2"],
        max_chars_per_memory=800,
        max_chars_total=4000,
        ch=ch,
    )


async def _stored_session_digest(ch: RecordingCH, c: dict[str, Any]) -> None:
    """The stored digest of a session, then the heads of the keys it names."""
    from server.memory.store.summary_sources import stored_session_digest

    await stored_session_digest(
        ch,
        org=ORG,
        namespace=NS,
        agent=AGENT,
        user_id="-",
        session_id="s1",
        embedding_model=MODEL,
        max_value_chars=4000,
    )


async def _served_sums(ch: RecordingCH, c: dict[str, Any]) -> None:
    """The served sums of `namespace.summary` and the Flow summary."""
    from server.memory.store import served

    since = datetime(2026, 1, 1, tzinfo=UTC).date()
    await served.served_sum(ORG, NS, since, ch=ch)
    await served.served_sums(ORG, [NS], since, ch=ch)


async def _sharing_agents(ch: RecordingCH, c: dict[str, Any]) -> None:
    """The Flow summary's per-agent read with the pack sizes."""
    from server.identity.app.me_routes import (
        _CROSS_NAMESPACE_SCOPES,
        _SHARING_RECALL_OPS,
        _SHARING_WRITE_OPS,
        _sharing_agent_statement,
    )

    await ch.query_all(
        _sharing_agent_statement("SELECT {ns:String}"),
        {
            "org": ORG,
            "ns": NS,
            "wops": _SHARING_WRITE_OPS,
            "rops": _SHARING_RECALL_OPS,
            "cross": list(_CROSS_NAMESPACE_SCOPES),
        },
    )


async def _stale_links(ch: RecordingCH, c: dict[str, Any]) -> None:
    from server.memory.store.code_links import stale_of_served

    await stale_of_served(
        ORG,
        NS,
        ["changed", "missing"],
        ["k"] if c["keys"] else None,
        trunk="",
        tag_namespaces=[("repo:acme/a", "code-a")],
        readable=["code-a"],
        limit=5,
        ch=ch,
    )


async def _link_pages(ch: RecordingCH, c: dict[str, Any]) -> None:
    from server.memory.store import code_links

    after = (ORG, NS, AGENT, "-", "-", "k") if c["after"] else None
    await code_links.backfill_page(after, 5, ["code-a"], ch=ch)
    key = (ORG, "code-a", "p.py", "f", NS, "00000000-0000-0000-0000-000000000001")
    await code_links.sweep_page(key if c["after"] else None, 5, ch=ch)
    await code_links.pending(
        ORG,
        "code-a",
        days=14,
        after=(1, "A" * 32) if c["after"] else None,
        before=10,
        limit=5,
        ch=ch,
    )
    await code_links._heads(ch, [(ORG, NS, AGENT, "-", "-", "k")], ["code-a"])
    # under Postgres: a page's links of every org, and the delete of those no head holds
    mid = "00000000-0000-0000-0000-000000000001"
    await code_links.for_memories_in([(ORG, mid)], ch=ch)
    await _unlinkable_under_postgres(ch, {ORG: {mid}}, code_links.TABLE)


async def _revision_cursors(ch: RecordingCH, c: dict[str, Any]) -> None:
    """Postgres mode's link worker: a rescan page of namespaces and whole orgs (one shape
    from the ranges' start or after an identity), the first pass's queue-tail and view
    reads, a read of named cursors, and the erasure's scrub and delete of the cursors and
    rescan entries of the erased namespaces."""
    from server.code.store.index.base import CodeRepoBase
    from server.erasure.store import steps_memory
    from server.memory.store import code_links

    after = (ORG, NS, AGENT, "-", "-", "k")
    await code_links.rescan_page([(ORG, ""), (ORG, NS)], after, 5, ["code-a"], ch=ch)
    await code_links.queue_namespaces(0, ch=ch)
    await code_links.queue_view_listed(ch=ch)
    await CodeRepoBase(ch).state_of_keys(ORG, "memory_code_links", [f"seq/{ORG}/{NS}"])  # type: ignore[arg-type]
    await steps_memory._scrub_rescan_entries(ORG, {NS}, "bob", ch)  # type: ignore[arg-type]
    await steps_memory._delete_namespace_cursors(ORG, {NS}, ch)  # type: ignore[arg-type]


class _Runner:
    """The migrate runner's clickhouse_connect client, recorded in `ch`. Each read counts
    one, so the step reaches its drop."""

    def __init__(self, ch: RecordingCH) -> None:
        self.ch = ch

    def query(self, sql: str, parameters: Any = None, settings: Any = None) -> Any:
        self.ch.calls.append(("query_all", sql, dict(parameters or {})))
        return SimpleNamespace(result_rows=[(1,)])

    def command(self, sql: str, settings: Any = None) -> None:
        self.ch.calls.append(("command", sql, {}))

    def close(self) -> None: ...


async def _queue_view_drop(ch: RecordingCH, c: dict[str, Any]) -> None:
    """Postgres mode's drop of the code-link queue's view, once the worker's marker is
    written: the view and marker reads and the drop, on a client of its own."""
    from unittest import mock

    from server.core.schema import link_queue_view, migrate

    runner = _Runner(ch)
    with mock.patch.object(migrate, "client", lambda **_: runner):
        link_queue_view.drop(runner)  # type: ignore[arg-type]


# The scrub finds one rescan entry whose `after` names a memory of the erased namespace.
_RESCAN_ROWS = rows_by_substring(
    {
        "startsWith(state_key": [
            {
                "state_key": f"rescan/{ORG}/{NS}",
                "state_value": f'{{"after": ["{ORG}", "{NS}", "{AGENT}", "-", "-", "k"]}}',
                "version": 3,
            }
        ],
    }
)


async def _unlinkable_under_postgres(
    ch: RecordingCH, by_org: dict[str, set[str]], table: str
) -> None:
    """The sweep's delete of `table` under Postgres, where no head holds these memories."""
    from server.memory.store import code_links, pg_memory

    async def none(ids: Any) -> set[tuple[str, str]]:
        return set()

    real = pg_memory.linkable_ids
    pg_memory.linkable_ids = none  # type: ignore[assignment]
    try:
        await code_links._drop_unlinkable_pg(ch, by_org, table=table)
    finally:
        pg_memory.linkable_ids = real  # type: ignore[assignment]


async def _unlinked_reads(ch: RecordingCH, c: dict[str, Any]) -> None:
    from server.memory.store import code_links

    await code_links.linkable_of_namespace(ORG, NS, ["k"] if c["scoped"] else None, limit=5, ch=ch)
    await code_links.code_namespaces([(ORG, "code-a")] if c["scoped"] else None, ch=ch)
    await code_links.link_states(ORG, NS, ["00000000-0000-0000-0000-000000000001"], ch=ch)


_REF_MID = "00000000-0000-0000-0000-000000000001"
_REF = {"org": ORG, "namespace": NS, "memory_id": _REF_MID, "code_namespace": "code-a", "ref": "12"}
# The ref sweep reads a page and finds its memory gone and one ref long tombstoned; an
# insert lands in an org with an erasure under way.
_REF_ROWS = rows_by_substring(
    {
        "ORDER BY org, namespace, memory_id, code_namespace, ref LIMIT": [_REF],
        "FROM loom.memory_event_refs FINAL WHERE (": [_REF | {"version": 3}],
        "version FROM loom.memory_event_refs WHERE": [_REF | {"version": 2}],
        "FROM loom.erasure_requests": [{"org": ORG}],
    }
)


async def _event_refs(ch: RecordingCH, c: dict[str, Any]) -> None:
    from server.memory.store import code_links, event_refs

    keys = [(NS, _REF_MID)]
    await event_refs.refs_for_memories(ORG, keys, ch=ch)
    await event_refs.cued_for_memories(ORG, keys, ch=ch)
    await event_refs.cued_in_namespace(
        ORG,
        NS,
        cns="code-a" if c["scoped"] else "",
        keys=["k"] if c["scoped"] else (),
        limit=5,
        ch=ch,
    )
    await event_refs.code_namespaces_of(ORG, NS, ch=ch)
    await event_refs.has_cued_refs(ORG, NS, ["code-a", "repo:0123456789"], ch=ch)
    await event_refs.ref_repos(ch=ch)
    head = {"namespace": NS, "agent": AGENT, "user_id": "-", "session_id": "-", "memory_key": "k"}
    await event_refs.first_written(ORG, [head | {"mid": _REF_MID, "sha": "a" * 64}], ch=ch)
    # under Postgres, a page's refs and first writes of every org
    await event_refs.refs_for_memories_in([(ORG, NS, _REF_MID)], ch=ch)
    page = [head | {"org": ORG, "mid": _REF_MID, "sha": "a" * 64}]
    await event_refs.first_written_in(page, ch=ch)
    await _unlinkable_under_postgres(ch, {ORG: {_REF_MID}}, event_refs.TABLE)
    after = (ORG, NS, _REF_MID, "code-a", "12") if c["scoped"] else None
    await code_links.sweep_page(after, 5, table=event_refs.TABLE, ch=ch)
    row = event_refs.ref_row(_REF, written_at=datetime(2026, 1, 1))
    await event_refs.insert([row], ch=ch)


async def _instruction_refs(ch: RecordingCH, c: dict[str, Any]) -> None:
    from server.memory.store import instructions

    own = ReadFilters(scope="own_user", user_id="u1", session_id=None)
    await instructions.locate_repo_keys(
        ORG,
        [NS],
        "repo:0123456789",
        scope=own if c["narrowed"] else WHOLE_NAMESPACE,
        prefixes=["01234567-89ab"] if c["prefixes"] else (),
        ch=ch,
    )
    await instructions.refs_for_repo(ORG, "0123456789", ch=ch)
    await instructions.refs_for_memories(ORG, NS, ["00000000-0000-0000-0000-000000000001"], ch=ch)
    await instructions.org_has_refs(ORG, ch=ch)
    # Under an erasure (the rows below answer one), a ref of a gone memory is deleted again.
    ref = instructions.RefRow(namespace=NS, memory_id="00000000-0000-0000-0000-000000000001")
    await instructions.insert_refs(ORG, "0123456789", [ref], ch=ch)


def cases() -> list[Case]:
    return [
        Case(
            "chunk_leg",
            f"{MS}.chunks",
            _chunks,
            {
                "words": (True, False),
                "entities": (False, True),
                "session_ids": (False, True),
                "user_id": (False, True),
            },
            rows=_CHUNK_ROWS,
        ),
        Case(
            "search_trace",
            f"{MS}.search",
            _search_trace,
            {"entities": (False, True)},
        ),
        Case(
            "lexical_fallback",
            f"{MS}.side_legs",
            _lexical,
            {
                "scope": ("private", "shared"),
                "memory_type": (False, True),
                "user_id": (False, True),
                "tags": (False, True),
            },
        ),
        Case(
            "key_match",
            HS,
            _key_match,
            {"component": (False, True), "run_id": (False, True), "tags": (False, True)},
        ),
        Case("key_match_precheck", HS, _key_match_precheck),
        # The arms that read loom.memory_embeddings outside the fact leg
        Case(
            "anchor_pool",
            HS,
            _anchor_pool,
            {
                "entities": (True, False),
                "dates": (False, True),
                "agent": (False, True),
                "run_id": (False, True),
                "tags": (False, True),
                # codes first, and the exact statement with its one sort
                "vector_search_quantized_codes": (True, False),
            },
        ),
        Case(
            "digest_descent",
            HS,
            _digest_descent,
            {"agent": (False, True), "run_id": (False, True), "tags": (False, True)},
        ),
        Case(
            "graph_legs",
            f"{MS}.graph",
            _graph_legs,
            {"hops": (1, 2), "triples": (False, True), "accessible": (False, True)},
            # A count above zero, so the aggregate goes on to its item list.
            rows=rows_by_substring({"SELECT count() AS cnt, sum(numeric_value)": [{"cnt": 1}]}),
        ),
        Case(
            "summary_legs",
            f"{MS}.summaries",
            _summary_legs,
            {
                "user_id": (False, True),
                "observed": (False, True),
            },
        ),
        Case(
            "memory_repo.reads",
            MR,
            _memory_reads,
            {
                "agent": ("*", "bot"),
                "user_id": ("-", "alice"),
                "as_of": (False, True),
                "order_by": ("created_at_desc", "created_at_asc"),
            },
        ),
        Case("memory_repo.related", MR, _related_by_entities, {}, rows=_RELATED_ROWS),
        Case("memory_repo.past_time", MR, _past_time_reads, {"narrowed": (False, True)}),
        Case("memory_repo.upstream", MR, _upstream_reads, {"narrowed": (False, True)}),
        Case(
            "memory_repo.finders",
            MR,
            _memory_finders,
            {"scope": ("private", "shared"), "user_id": (False, True), "vector": (False, True)},
        ),
        Case("memory_repo.workers", MR, _memory_workers, {"filters": (False, True)}),
        Case("memory_repo.entity_write", MR, _entity_write, {}, rows=_entity_rows()),
        Case(
            "memory_repo.embedding_stubs",
            MR,
            _embedding_stubs,
            {},
            rows=_STUB_ROWS,
        ),
        Case(
            "memory_repo.expired_candidates",
            MR,
            _expired_candidates,
            {"filters": (False, True)},
            rows=_EXPIRED_ROWS,
        ),
        Case(
            "memory_repo.queue_for_embedding",
            MR,
            _queue_for_embedding,
            {},
            rows=_QUEUE_ROWS,
        ),
        Case("memory_repo.keys_and_fence", MR, _keys_and_fence, {}),
        Case(
            "memory_repo.live_revisions",
            MR,
            _live_revisions,
            {"named": ("id", "identity", "both")},
            rows=_CITED_ROWS,
        ),
        Case("memory_repo.proposal_decision_reads", MR, _proposal_decision_reads, {}),
        Case("deep_evidence", DE, _deep_evidence, {}),
        Case(
            "summary_sources.stored_session_digest",
            "server.memory.store.summary_sources",
            _stored_session_digest,
            {},
            rows=rows_by_substring(
                {
                    "SELECT derived_from, key_facts": [
                        {"derived_from": ["k"], "key_facts": ["a fact"]}
                    ]
                }
            ),
        ),
        Case("served.sums", "server.memory.store.served", _served_sums, {}),
        Case("me_routes.sharing_agents", "server.identity.app.me_routes", _sharing_agents, {}),
        Case(
            "code_links.stale_of_served",
            "server.memory.store.code_links",
            _stale_links,
            {"keys": (False, True)},
        ),
        Case(
            "code_links.pages",
            "server.memory.store.code_links",
            _link_pages,
            {"after": (False, True)},
        ),
        Case(
            "code_links.revision_cursors",
            "server.memory.store.code_links",
            _revision_cursors,
            {},
            rows=_RESCAN_ROWS,
        ),
        Case(
            "code_links.queue_view_drop",
            "server.core.schema.link_queue_view",
            _queue_view_drop,
        ),
        Case(
            "code_links.unlinked_reads",
            "server.memory.store.code_links",
            _unlinked_reads,
            {"scoped": (False, True)},
        ),
        Case(
            "event_refs.reads",
            "server.memory.store.event_refs",
            _event_refs,
            {"scoped": (False, True)},
            rows=_REF_ROWS,
        ),
        Case(
            "instruction_refs.reads",
            "server.memory.store.instructions",
            _instruction_refs,
            {"prefixes": (False, True), "narrowed": (False, True)},
            rows_by_substring({"loom.erasure_requests": [{"org": ORG}]}),
        ),
    ]
