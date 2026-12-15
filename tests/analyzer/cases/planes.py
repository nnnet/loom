"""The operation planes outside search: every read-shaped handler driven
through its Input model (required fields from the identity, optional
fields empty and then filled with typed dummies — the `filled` axis), and
the repositories / services those handlers and the workers read through.

Handlers that call an LLM or an embedder (set, add, consolidate, ask,
search) are left out: their statements are covered from the repositories
they call, and a provider round trip has no place in a statement corpus.
"""

from __future__ import annotations

import datetime as _dt
import importlib
import inspect
import math
import sys
import types
import typing
from dataclasses import replace
from typing import Any

from server.core.naming import not_reserved_sql
from server.core.tag_sql import TagFilter
from server.identity.domain.read_scope import (
    WHOLE_NAMESPACE,
    ReadFilters,
    scope_and,
)
from server.knowledge.app import copy_freshness
from server.knowledge.domain.date_range import DateRange
from server.memory.domain import fact_scope
from tests.analyzer.cases._common import AGENT, MODEL, NS, ORG, SMALL_VEC, rows_by_substring
from tests.analyzer.corpus import Case, RecordingCH, is_drive_defect
from tests.unit.session_reach_fakes import mine_only

# An org admin's scope as `resolve_org_scope` builds it: a hidden restricted namespace, no
# mirror and the collections it cannot read
# (`tests/unit/test_projection_failures_org_scope.py` pins it to the builder).
ADMIN_SCOPE = (
    " AND (NOT startsWith(namespace, {col_prefix:String})"
    " OR namespace IN {col_readable:Array(String)})"
    f" AND {not_reserved_sql()}"
    " AND namespace NOT IN {ns_hidden:Array(String)}"
)
ADMIN_SCOPE_PARAMS = {"col_prefix": "col-", "col_readable": [NS], "ns_hidden": ["restricted"]}

_UUID = "00000000-0000-0000-0000-000000000001"
_DT = _dt.datetime(2026, 1, 1, tzinfo=_dt.UTC)

# Required-field values by name; anything else gets a typed dummy.
_BY_NAME: dict[str, Any] = {
    "org": ORG,
    "from_org": ORG,
    "namespace": NS,
    "from_namespace": NS,
    "to_namespace": "n2",
    "target_namespace": "n2",
    "agent": AGENT,
    "from_agent": AGENT,
    "to_agent": "bot2",
    "claiming_agent": "bot2",
    "memory_key": "k1",
    "from_key": "k1",
    "to_key": "k2",
    "memory_id": _UUID,
    "from_memory_id": _UUID,
    "record_id": _UUID,
    "erasure_id": _UUID,
    "run_id": _UUID,
    "proposal_id": _UUID,
    "pattern_id": _UUID,
    "failure_ids": [_UUID],
    "policy_id": "p1",
    "candidate_id": _UUID,
    "thread_id": "t1",
    "confirm_thread_id": "t1",
    "session_id": "s1",
    "schema_name": "ticket",
    "name": "ticket",
    "owner_email": "owner@example.test",
    "subject": "corpus@example.test",
    "role": "writer",
    "decision": "approve",
    "outcome": "success",
    "realized_outcome": "success",
    "operation": "memory.get",
    "query": "deploy window",
    "seed_entity": "user",
    "entity": "user",
    "entity_a": "user",
    "entity_b": "clickhouse",
    "adapter_name": "adapter",
    "source_uri": "doc://a",
    "source_uris": ["doc://a"],
    "canonical_uri": "doc://a",
    "duplicate_uri": "doc://b",
    "confirm_duplicate_uri": "doc://b",
    "canonical_id": _UUID,
    "duplicate_id": _UUID,
    "confirm_canonical_key": "k1",
    "memory_keys": ["k1", "k2"],
    "memory_key_a": "k1",
    "memory_key_b": "k2",
    "blob_key": "b1",
    "from_date": "2026-01-01",
    "to_date": "2026-02-01",
    "as_of": "2026-01-01T00:00:00Z",
    "category_name": "work",
    "kind": "category",
    "pattern": "secret",
    "fields": {"title": "x"},
    "payload": {},
    "path": "src/a.py",
    "target": "k1",
    "action": "keep",
    "reason": "corpus",
    "ttl_seconds": 60,
    "value": "v",
    "batch_id": _UUID,
    "label": "notes",
    "addition": "x",
    "old": "x",
    "new": "y",
    "goal": "g",
    "status": "done",
    "confirm_subject": "corpus@example.test",
    "tool_name": "t",
    "trace": "t",
    "situation": "s",
    "steps": ["a"],
    "graph": {},
    "question": "q",
    "locations": [],
    "git_head": "abc",
    # A reviewed revision's content hash (`conflicts.bulk_accept`).
    "memory_sha256": "0" * 64,
    "peer_sha256": "0" * 64,
    "cursor": "",
}

_SKIP_HANDLERS = {
    # LLM / embedder round trips, or writers whose statements the repos render.
    "handle_memory_set",
    "handle_memory_pin",
    "handle_memory_update",
    "handle_memory_update_by_id",
    "handle_memory_consolidate",
    "handle_memory_reindex",
    "handle_knowledge_add",
    "handle_knowledge_bulk_add",
    "handle_knowledge_upsert",
    "handle_knowledge_synthesize",
    "handle_knowledge_search",
    "handle_memory_import_curated",
    "handle_conversation_append",
    "handle_conversation_compact",
    "handle_decision_record",
    "handle_decision_precedents",
    "handle_observe_record",
    "handle_observe_crystallize",
    "handle_cost_record_turns",
    "handle_namespace_restore",
    "handle_memory_clear",
    "handle_memory_copy_to",
    "handle_memory_cross_promote",
    "handle_erasure_request",
    "handle_memory_delete",
    "handle_memory_redact",
    "handle_memory_outcome_run",
    "handle_memory_record_write",
    "handle_blacklist_sweep",
    "handle_memory_stack",
    "handle_working_memory_set",
    "handle_working_memory_append",
    "handle_working_memory_replace",
    "handle_context_offload",
    "handle_run_begin",
    "handle_memory_resolve_orphan_duplicates",
}

# Handler modules whose optional input fields reach no statement: the
# filled input renders the same shapes as the empty one.
_FILL_INERT = frozenset(
    {
        "namespace_validate",
        "grants",
        "_grants_invites",
        "context_offload",
        "knowledge",
        "_memory_consolidate",
        "_memory_evidence_reads",
        "_memory_restore",
        "_namespace_membership",
        "_namespace_snapshot",
        "_namespace_catalog",
        # The handler takes its scope from the admission binding, never its input's
        # fields; population_limit is a bound parameter.
        "_namespace_inventory",
        # window_days and limit are bound parameters.
        "_namespace_worklist",
        # days sets two bound parameters, the first day and the row limit.
        "_namespace_findings_history",
        # The input is the org and the namespace alone, both bound parameters.
        "sql_access",
    }
)

# Handlers whose `input` parameter carries no annotation.
_UNTYPED = {
    "handle_memory_digests": "MemoryDigestsInput",
    "handle_memory_outline": "MemoryOutlineInput",
    "handle_memory_backlinks": "MemoryBacklinksInput",
    "handle_memory_history": "MemoryHistoryInput",
    "handle_memory_timeline": "MemoryTimelineInput",
    "handle_admin_users": "AdminUsersInput",
    "handle_agents_connected": "AgentsConnectedInput",
    "handle_erasure_list": "ErasureListInput",
    "handle_conversation_threads": "ConversationThreadsInput",
    "handle_knowledge_update_metadata": "KnowledgeUpdateMetadataInput",
    "handle_memory_get_by_id": "MemoryGetByIdInput",
    "handle_memory_restore": "MemoryRestoreInput",
    "handle_memory_evidence": "MemoryEvidenceInput",
}

# (case name, handler module): the case name is the analyzer shape id, the module
# is where that plane's handlers live.
HANDLER_MODULES = (
    ("facts", "server.memory.app.facts"),
    ("namespace", "server.identity.app.namespace"),
    ("_namespace_membership", "server.identity.app.namespace_membership"),
    ("_namespace_snapshot", "server.identity.app.namespace_snapshot"),
    ("_namespace_catalog", "server.identity.app.namespace_catalog"),
    ("namespace_validate", "server.identity.app.namespace_validate"),
    ("_namespace_inventory", "server.identity.app.namespace_inventory"),
    ("_namespace_worklist", "server.identity.app.namespace_worklist"),
    ("_namespace_findings_history", "server.identity.app.namespace_findings_history"),
    ("namespace_ontology", "server.identity.app.namespace_ontology"),
    ("memory_records", "server.memory.app.records"),
    ("_memory_curation", "server.memory.app.curation"),
    ("_memory_query", "server.memory.app.query"),
    ("_memory_ops", "server.memory.app.ops"),
    ("_memory_consolidate", "server.memory.app.consolidate"),
    ("_memory_evidence_reads", "server.memory.app.evidence_reads"),
    ("_memory_recall", "server.memory.app.recall"),
    ("memory", "server.memory.app.handlers"),
    ("_memory_restore", "server.memory.app.restore"),
    ("conversations", "server.knowledge.app.conversations"),
    ("cost", "server.insights.app.cost"),
    ("run", "server.tasks.app.run"),
    ("decision", "server.memory.app.decision"),
    ("working_memory", "server.memory.app.working_memory"),
    ("admin_users", "server.identity.app.admin_users"),
    ("erasure", "server.erasure.app.handlers"),
    ("knowledge", "server.knowledge.app.writes"),
    ("_knowledge_reads", "server.knowledge.app.document_reads"),
    ("_knowledge_dedup", "server.knowledge.app.dedup"),
    ("grants", "server.identity.app.grants"),
    ("_grants_invites", "server.identity.app.invites"),
    ("policy", "server.identity.app.history_policy_ops"),
    ("learnings", "server.memory.app.learnings"),
    ("blacklist", "server.memory.app.blacklist"),
    ("conflicts", "server.memory.app.conflicts_ops"),
    ("context_offload", "server.memory.app.context_offload"),
    ("audit", "server.insights.app.audit"),
    ("agents", "server.insights.app.agents"),
    ("memory_for_file", "server.memory.app.for_file"),
    ("memory_proposals", "server.memory.app.proposals_ops"),
    ("sql_access", "server.insights.app.sql_access"),
)


def _input_models() -> dict[str, type]:
    from pydantic import BaseModel

    # Every wire model module is loaded by the registry; collect the *Input
    # models from each of them, wherever its domain package keeps it.
    importlib.import_module("server.operations.registry")
    out: dict[str, type] = {}
    for mod_name, mod in sorted(sys.modules.items()):
        if mod is None or not (mod_name.startswith("server.operations.") or ".api." in mod_name):
            continue
        for name, cls in inspect.getmembers(mod, inspect.isclass):
            if issubclass(cls, BaseModel) and name.endswith("Input"):
                out.setdefault(name, cls)
    return out


def _dummy_for(annotation: Any, name: str) -> Any:
    origin = typing.get_origin(annotation)
    if origin is typing.Literal:
        return typing.get_args(annotation)[0]
    if origin in (types.UnionType, typing.Union):
        args = [a for a in typing.get_args(annotation) if a is not type(None)]
        if args and typing.get_origin(args[0]) is typing.Literal:
            return typing.get_args(args[0])[0]
        if name in _BY_NAME:
            return _BY_NAME[name]
        return _dummy_for(args[0], name) if args else "x"
    if name in _BY_NAME:
        return _BY_NAME[name]
    if origin in (list, tuple, set):
        (inner,) = typing.get_args(annotation)[:1] or (str,)
        return [_dummy_for(inner, name)]
    if origin is dict:
        return {}
    if annotation is bool:
        return True
    if annotation is int:
        return 5
    if annotation is float:
        return 0.5
    if annotation is _dt.datetime:
        return _DT
    if inspect.isclass(annotation) and hasattr(annotation, "model_fields"):
        return make_input(annotation, filled=False)
    if annotation is str:
        if name.endswith(("_at", "_date", "since", "until", "as_of", "before", "after")):
            return "2026-01-01T00:00:00Z"
        if name.endswith("_id") or name.endswith("_ids"):
            return _UUID
        return "x"
    return None


def make_input(cls: type, *, filled: bool) -> Any:
    """Build an Input model: required fields by name / type, optional fields
    left at their defaults or (filled) set to typed dummies; a field the
    model refuses is dropped and the build retried."""
    from pydantic import ValidationError

    hints = typing.get_type_hints(cls)
    values: dict[str, Any] = {}
    for fname, info in cls.model_fields.items():
        if info.is_required() or filled:
            v = _dummy_for(hints.get(fname, str), fname)
            if v is not None:
                values[fname] = v
    retyped: set[str] = set()
    for _ in range(24):
        try:
            return cls(**values)
        except ValidationError as exc:
            bad = {str(e["loc"][0]) for e in exc.errors() if e.get("loc")}
            if not bad:
                raise
            progressed = False
            for b in bad:
                if b in values and b not in retyped:
                    # The by-name value did not fit this model: try the typed dummy once.
                    retyped.add(b)
                    v = _dummy_for(hints.get(b, str), f"__typed__{b}")
                    if v is not None:
                        values[b] = v
                        progressed = True
                        continue
                if b in values:
                    values.pop(b, None)
                    progressed = True
            if not progressed:
                raise
    return cls(**values)


def _handler_cases_for(module: str) -> list[tuple[Any, type]]:
    mod = importlib.import_module(module)
    models = _input_models()
    out = []
    for name, fn in inspect.getmembers(mod, inspect.iscoroutinefunction):
        if (
            not name.startswith("handle_")
            or name in _SKIP_HANDLERS
            or fn.__module__ != mod.__name__
        ):
            continue
        # The input, plus any keyword a direct caller sets (it keeps its default here).
        params = [p for p in inspect.signature(fn).parameters.values() if p.default is p.empty]
        if len(params) != 1:
            continue
        ann = params[0].annotation
        cls = models.get(
            _UNTYPED.get(name) or (ann if isinstance(ann, str) else getattr(ann, "__name__", ""))
        )
        if cls is None:
            continue
        out.append((fn, cls))
    return out


def _handler_drive(module: str):
    # Import now, before any drive: a module first imported under the patched
    # client would bind the stub for good. The operations package first, the
    # way the app loads (identity/app/namespace.py and identity/api/namespace.py
    # import each other).
    importlib.import_module("server.operations.registry")
    importlib.import_module(module)

    async def _drive(ch: RecordingCH, c: dict[str, Any]) -> None:
        failures: list[str] = []
        defect: BaseException | None = None
        pairs = _handler_cases_for(module)
        for fn, cls in pairs:
            try:
                inp = make_input(cls, filled=c["filled"])
            except Exception as exc:  # noqa: BLE001 — an input the dummies cannot satisfy
                failures.append(f"{fn.__name__}: input {type(exc).__name__}: {str(exc)[:80]}")
                continue
            before = len(ch.calls)
            try:
                await fn(inp)
            except Exception as exc:  # noqa: BLE001 — a handler that stopped after its first statement still rendered it
                if is_drive_defect(exc):
                    # The siblings still render; the case reports the defect after them
                    defect = defect or exc
                elif len(ch.calls) == before:
                    failures.append(f"{fn.__name__}: {type(exc).__name__}: {str(exc)[:80]}")
        if not pairs:
            raise RuntimeError("no handler with a typed Input model")
        if defect is not None:
            raise defect
        if failures and not ch.calls:
            raise RuntimeError("; ".join(failures))

    return _drive


_HANDLER_ROWS = rows_by_substring(
    {
        "system.columns": [{"name": "consumer", "n": 1}],
        # cost.summary: the rollup's marks, so its rollup read and cache totals render after them.
        "AS this_month": [{"this_month": _DT.date(), "marks": []}],
        "loom.namespace_registry": [
            {
                "org": ORG,
                "namespace": NS,
                "owner_email": "owner@example.test",
                "visibility": "private",
                "join_policy": "request",
                "status": "active",
                "roles": "{}",
                "categories": [],
                "description": "",
            }
        ],
        "FROM loom.categories FINAL": [{"category_id": "c1", "name": "work", "description": ""}],
        # conversation.threads: the page of threads, then the keyed read of their counts
        # and last turns, so the titles lookup after them renders too.
        "AS msg_count": [{"thread_id": "t1", "msg_count": 1, "first_seen": _DT, "last_seen": _DT}],
        "{tids:Array(String)}": [{"thread_id": "t1", "n": 1, "last_turn": ("a", "user", "x")}],
        # namespace.worklist: one waiting row no read served, so the usage totals of the
        # listed ids, the namespace's served sum and the runs behind the listed key render
        # after the ranking read.
        "LIMIT {lim:UInt32} BY kind": [
            {
                "kind": "conflict",
                "id": _UUID,
                "memory_key": "k1",
                "agent": AGENT,
                "user_id": "-",
                "session_id": "-",
                "version": 1,
                "redacted_at": None,
                "source_class": "asserted",
                "sensitivity": "",
                "updated_at": _DT,
                "verified_by": "",
                "verified_at": None,
                "served_count": 0,
                "served_agents": 0,
                "last_served_at": None,
                "total": 1,
            }
        ],
        # insights.sql_access: one SQL user covers the namespace, so the read of its
        # views renders after the scope read.
        "FROM loom.sql_access FINAL": [{"user_name": "bi", "scope": "namespace", "at": _DT}],
        # namespace.findings_history: one stored day, so the answer builds a code and a
        # day from the row.
        "FROM loom.namespace_finding_counts FINAL": [
            {
                "day": _DT.date(),
                "computed_at": _DT,
                "complete": 1,
                "counts": {"audit.hash_keys": 2},
                "ran": ["audit.hash_keys"],
                "severity": {"audit.hash_keys": "warning"},
                "rule_versions": {"audit.hash_keys": 1},
                "rules_skipped": [],
                "rose": ["audit.hash_keys"],
                "rule_changed": [],
                "not_run": [],
                "not_shown": [],
            }
        ],
        # admin.users: one subject on the page and its one membership, so the page's
        # membership, last-active and contact reads render after the subject read.
        "SELECT DISTINCT subject FROM (": [{"subject": "corpus@example.test"}],
        "subject IN {page:Array(String)}": [
            {
                "subject": "corpus@example.test",
                "namespace": NS,
                "role": "writer",
                "granted_at": _DT,
                "pending_role": "",
                "is_owner": 0,
            }
        ],
        "count()": [{"n": 1}],
    }
)


# A live row for the memory ops that resolve their target first (memory.outcome
# looks it up in scope before it reads the evidence totals).
_MEMORY_ROW = {
    "memory_id": _UUID,
    "org": ORG,
    "namespace": NS,
    "agent": AGENT,
    "user_id": "-",
    "session_id": "-",
    "memory_key": "k1",
    "memory_type": "fact",
    "value": '"v"',
    "value_text": '"v"',
    "confidence": 0.9,
    "version": 1,
    "pinned": False,
    "created_at": _DT,
}
_MEMORY_LOOKUPS = rows_by_substring(
    {
        "SELECT created_at, memory_key": [_MEMORY_ROW],
        "value AS value_text": [_MEMORY_ROW],
    }
)


def _memory_ops_rows(sql: str, params: dict[str, Any]) -> list[dict[str, Any]]:
    return _MEMORY_LOOKUPS(sql, params) or _HANDLER_ROWS(sql, params)


# --------------------------------------------------------------------------- repos


async def _session_search(ch: RecordingCH, reach: Any, scope: Any, f: bool) -> None:
    """Session search's statements: the word statistics, each source's words ranking scored
    and unscored and its partition count, the sessions with recordings, each source's turn
    numbers and the titles; and a ref read's: which namespaces hold the session, and each
    source's window."""
    from server.knowledge.app import bm25 as kb
    from server.knowledge.store import session_lexical as L

    kb.reset_cache()  # a cached answer would leave the statistics read out
    await kb.session_stats(
        ch,
        org=ORG,
        namespaces=[NS],
        corpora=("conversation", "evidence"),
        floor_months={NS: 202606} if f else {},
        tokens=["deploy", "window"],
    )
    turns = L.TurnFilter(
        org=ORG,
        namespaces=[NS],
        reach=reach,
        mine=f,
        narrow="any" if f else "all",
        narrow_tokens=["deploy", "window"],
        phrase_tokens=["connection", "reset"] if f else [],
        phrase_re=r"\bconnection\s+reset\b" if f else "",
        since=_DT if f else None,
        until=_DT if f else None,
        agent=AGENT if f else None,
        thread_id="t1" if f else None,
        role="user" if f else None,
        run_id="r1" if f else None,
        user_id="u1" if f else None,
        exclude_thread="now" if f else None,
        repo="2b36" if f else None,
        saved_only=f,
        scope=scope,
        partition_floor="202606" if f else "",
        named_session=True,
    )
    scoring = L.Scoring(tokens=["deploy", "window"], idfs=[1.2, 0.7], avgdl=12.0)
    counted = ["deploy"]
    await L.rank_conversations(turns, scoring, window=22, order="relevance", counted=counted, ch=ch)
    await L.rank_conversations(turns, None, window=22, order="recent", ch=ch)
    await L.candidate_partitions(turns, ch=ch)
    # Saved messages are conversations only.
    kept = replace(turns, saved_only=False)
    await L.rank_evidence(kept, scoring, window=22, order="relevance", counted=counted, ch=ch)
    await L.rank_evidence(kept, None, window=22, order="recent", ch=ch)
    await L.candidate_partitions(kept, table=L.EVIDENCE, ch=ch)
    await L.sessions_with_conversations(ORG, [(NS, "s1"), (NS, "t1")], ch=ch)
    await L.conversation_turn_numbers(ORG, [(NS, "t1", "m1"), (NS, "t2", "m1")], ch=ch)
    await L.session_writers(ORG, [(NS, "s1"), (NS, "t1")], ch=ch)
    await L.evidence_turn_numbers(ORG, [(NS, "s1", "user", "ab")], ch=ch)
    await L.thread_titles(ORG, [(NS, "t1")], ch=ch)
    # conversation.get {ref}: where the session is, then its window from either source.
    await L.session_source(ORG, [NS, "team"], "s1", ch=ch)
    writers = ["human:me@x"] if f else None
    await L.conversation_window(ORG, NS, "t1", 1, 7, writers=writers, ch=ch)
    await L.evidence_window(ORG, NS, "s1", 1, 7, writers=writers, ch=ch)


async def _conversations(ch: RecordingCH, c: dict[str, Any]) -> None:
    from server.identity.domain.read_scope import WHOLE_NAMESPACE, ReadFilters
    from server.knowledge.domain.session_reach import NamespaceReach, Reach
    from server.knowledge.store import conversations as R

    f = c["filters"]
    # A shared namespace with recording off, with a retention window when filtered.
    reach = Reach(
        me="human:a@x.io",
        mine=("human:a@x.io",),
        by_ns={NS: NamespaceReach(NS, False, False, False, 1_700_000_000 if f else 0, "")},
    )
    await R.session_reach_rows(ORG, [NS], ch=ch)
    await R.fetch_thread(ORG, NS, AGENT, "t1", ch=ch)
    await R.list_thread(
        ORG,
        NS,
        AGENT,
        "t1",
        run_id="r1" if f else None,
        after=(_DT, "m1") if f else None,
        reach=reach,
        ch=ch,
    )
    await R.count_thread_msgs(ORG, NS, AGENT, "t1", reach=reach, ch=ch)
    # Saved-message search under a token pinned to one user.
    pinned = ReadFilters(scope="own_user", user_id="u1", session_id=None)
    await _session_search(ch, reach, pinned if f else WHOLE_NAMESPACE, f)
    await R.message_exists(ORG, NS, AGENT, "t1", "m1", live_only=f, ch=ch)
    await R.message_state(ORG, NS, AGENT, "t1", "m1", user_id="u1", ch=ch)
    await R.embedding_state(
        ORG,
        NS,
        AGENT,
        "t1",
        "m1",
        user_id="u1",
        embedding_model="m",
        role="user",
        content="x",
        ch=ch,
    )
    await R.saved_message_owner(ORG, NS, AGENT, "t1", "m1", ch=ch)
    await R.saved_message_ids(
        ORG, NS, AGENT if f else "*", "t1", ["m1", "m2"], scope=pinned, user_id="u1", ch=ch
    )
    await R.list_saved_messages(
        ORG,
        NS,
        AGENT,
        scope=pinned,
        user_id="u1",
        listed=1264,
        conversation_id="t1" if f else None,
        before=(_DT, "t1", "m1") if f else None,
        ch=ch,
    )
    for table in R.SAVED_MESSAGE_TABLES:
        await R.unsave_message(
            table, ORG, NS, AGENT, "t1", "m1", user_id="u1", remove=f, when=_DT, ch=ch
        )
    await R.namespace_logging_enabled(ORG, NS, ch=ch)
    await R.tombstone_messages(ORG, NS, AGENT, "t1", ["m1"], when=_DT, ch=ch)
    await R.tombstone_embedding_if_message_gone(ORG, NS, AGENT, "t1", "m1", ch=ch)
    # conversation.undo_import: the batch's size, its next page, that page tombstoned, and
    # the threads a stopped call left titled.
    from server.knowledge.store import conversation_batches as B

    writers = ["human:a@x.io", "process:tok"]
    await B.batch_size(ORG, NS, writers, "imp_0123456789abcdef", ch=ch)
    await B.batch_page(ORG, NS, writers, "imp_0123456789abcdef", turns=1000, ch=ch)
    page = {(AGENT, "t1"): ["m1", "m2"], (AGENT, "t2"): ["m3"]}
    await B.tombstone_batch_page(ORG, NS, writers, "imp_0123456789abcdef", page, when=_DT, ch=ch)
    await B.left_titled_threads(ORG, NS, writers, "imp_0123456789abcdef", threads=10, ch=ch)


# A tombstoned message, so the writer's re-check tombstones its embedding.
_CONVERSATION_ROWS = rows_by_substring({"max(tombstoned_at) AS gone": [{"n": 1, "gone": _DT}]})


# A transcript turn already stored, unsaved and unowned, whose embedding row is
# unflagged (`embedded`) or never landed: saving it flags the message row and
# either flags the embedding row or writes it.
def _logged_turn_rows(embedded: bool):
    return rows_by_substring(
        {
            "groupUniqArray(user_id)": [
                {
                    "n": 1,
                    "role": "assistant",
                    "content": "the logged answer",
                    "run_id": "r1",
                    "last_ts": _DT,
                    "owners": ["-"],
                    "tombstoned": False,
                    "unsaved": 1,
                }
            ],
            "countIf(live AND embedding_model": [
                {"current": 1 if embedded else 0, "unsaved": 1 if embedded else 0, "foreign": 0}
            ],
        }
    )


async def _source_push(ch: RecordingCH, c: dict[str, Any]) -> None:
    from server.knowledge.store import source_push

    await source_push.get(ORG, NS, _UUID, ch=ch)
    await source_push.drive_page(("", "", ""), ch=ch)
    await source_push.sealed_page(("", "", ""), ch=ch)


async def _save_logged_turn(ch: RecordingCH, c: dict[str, Any]) -> None:
    from server.knowledge.api.models_conversations import ConversationSaveMessageInput
    from server.knowledge.app.conversations import handle_conversation_save_message

    await handle_conversation_save_message(
        ConversationSaveMessageInput(
            org=ORG,
            namespace=NS,
            agent=AGENT,
            conversation_id="t1",
            message_id="m1",
            role="assistant",
            content="the saved answer",
            user_id="u1",
        )
    )


async def _knowledge(ch: RecordingCH, c: dict[str, Any]) -> None:
    from server.knowledge.store import chunks as K
    from server.knowledge.store import documents as D
    from server.knowledge.store import mirrors as M

    f = c["filters"]
    await K.count_active_by_uri(ORG, NS, ["doc://a"], ch=ch)
    await K.count_active_for_doc(ORG, NS, "doc://a", ch=ch)
    await K.live_versions_by_uri(ORG, NS, ["doc://a"], embedding_model="m", ch=ch)
    await K.count_matching_chunk_hashes(
        ORG, NS, ["h1"], excluding_source_uri="doc://b" if f else "", ch=ch
    )
    await K.find_chunk_duplicate_clusters(ORG, NS, ch=ch)
    await K.find_chunk_duplicate_clusters(ORG, NS, exclude=_WITHHELD.sql, ch=ch)
    await M.mirrors_of(ORG, [NS], ch=ch)
    await M.mirrors_of(ORG, [NS], live_only=True, ch=ch)
    await K.find_doc_by_content_sha256(
        ORG, NS, "s" * 64, excluding_source_uri="doc://b" if f else "", ch=ch
    )
    await K.find_doc_duplicate_clusters(ORG, NS, ch=ch)
    await K.find_doc_duplicate_clusters(ORG, NS, exclude=_WITHHELD.sql, ch=ch)
    await K.list_for_doc(ORG, NS, "doc://a", embedding_model="m", ch=ch)
    await K.mark_doc_superseded(
        ORG, NS, "doc://a", embedding_model="m" if f else None, when=_DT, ch=ch
    )
    await K.mark_docs_superseded(ORG, NS, {"doc://a": 5}, when=_DT, ch=ch)
    await K.retire_versions(ORG, NS, [("doc://a", 5)], embedding_models=["m"], when=_DT, ch=ch)
    await K.delete_versions(ORG, NS, [("doc://a", 5)], ch=ch)
    await D.get_many_by_uris(ORG, NS, ["doc://a"], include_superseded=f, ch=ch)
    await D.get_one(ORG, NS, "doc://a", include_superseded=f, ch=ch)
    await D.ordinary_live_source_uris(ORG, NS, ["doc://a"], ch=ch)
    # The documents behind a page of search hits, by their addresses.
    await D.page_documents(ORG, [(NS, "doc://a"), ("n2", "doc://b")], ch=ch)
    await D.current_document_counts(ORG, [NS, "n2"], ch=ch)
    await D.list_with_chunk_counts(
        ORG,
        [NS],
        include_superseded=f,
        tag_filter=TagFilter(("t",), "folded_any") if f else None,
        dated=DateRange(_DT.replace(tzinfo=None), _DT.replace(tzinfo=None)) if f else None,
        uri_prefixes=["doc://"] if f else None,
        cursor=(_DT, NS, "doc://a") if f else None,
        ch=ch,
    )
    # The list by the documents' dates: its first page, and a later one.
    await D.list_with_chunk_counts(
        ORG, [NS, "n2"], order="recent", cursor=(_DT, NS, "doc://a") if f else None, ch=ch
    )
    # The list without the copies of a withheld source and of an unread namespace.
    await D.list_with_chunk_counts(ORG, [NS, "n2"], exclude=_WITHHELD.sql, ch=ch)
    # A repository's list of attached documents: the documents made from its files left out.
    await D.list_with_chunk_counts(ORG, [NS], tags_none=["source-kind:repo_file"], ch=ch)


async def _vector_index(ch: RecordingCH, c: dict[str, Any]) -> None:
    """Every statement on the index table's state and every index insert made inside
    ClickHouse."""
    from server.core.vectors.index import state as S
    from server.knowledge.domain.vector_index import DOCUMENT_INDEX as DOCS
    from server.knowledge.store import vector_index as V

    await S.read_state(DOCS, ORG, ch=ch)
    await S.declared_width(DOCS, ch=ch)
    reason = '{"reason": "erasure"}'
    await S.write_reset(DOCS, ORG, [NS, "n2"], detail=reason, actor="process:x", ch=ch)
    await S.write_reset_every_index(DOCS, detail='{"reason": "reembed"}', actor="process:x", ch=ch)
    await S.read_pending_drops(DOCS, ORG, ch=ch)
    await S.read_fill_wait(DOCS, ORG, [NS, "n2"], ch=ch)
    await S.read_fill_wait(DOCS, ORG, None, ch=ch)
    await V.copy_revision_rows(
        ORG,
        NS,
        "doc://a",
        revision=2,
        upto_version=5,
        to_namespace="n2",
        to_version=7,
        model="m",
        dim=8,
        ch=ch,
    )
    await V.fill_versions(ORG, NS, "doc://a", [5, 6], model="m", dim=8, ch=ch)
    # What the op that sets a namespace's method writes, and reads before it does.
    await S.write_method(DOCS, ORG, NS, "hnsw", actor="user:x", ch=ch)
    await V.live_chunks(ORG, NS, model="m", ch=ch)
    await S.other_graph_bytes((DOCS,), DOCS, ORG, NS, ch=ch)
    await V.oldest_clickhouse_version(ch=ch)


# The index build's reads find one partition, one index row and one process below the
# migration, so each statement after them renders; the delete's poll finds it done.
_INDEX_BUILD_ROWS = rows_by_substring(
    {
        "SELECT DISTINCT _partition_id": [{"partition_id": "0a1b"}],
        "uniqExact(source_uri": [{"n": 1, "keys": 1, "dead": 0}],
        "FROM system.parts": [
            {"parts": 1, "n": 1, "estimate": 1, "graph_bytes": 0, "disk_bytes": 0}
        ],
        "FROM loom.instances": [{"newest_age_ms": 1, "live": 0}],
        "is_done = 0": [],
        "system.mutations": [
            {"mutation_id": "m1", "is_done": 1, "parts_to_do": 0, "latest_fail_reason": ""}
        ],
    }
)


async def _vector_index_build(ch: RecordingCH, c: dict[str, Any]) -> None:
    """Every statement of the index build: its state read and write, the walk and its
    counts, the checks, the reads of a stored vector's candidates, the fleet read and
    the delete of a stray `build` row."""
    from server.core import instances
    from server.core.vectors.index import build as B
    from server.core.vectors.index import state as S
    from server.erasure.store import steps_ledgers
    from server.knowledge.domain.vector_index import DOCUMENT_INDEX as DOCS
    from server.knowledge.store import vector_index as V

    span: dict[str, Any] = {"model": "m", "dim": 8, "after": "doc://a", "upto": "doc://b"}
    await S.build_states(DOCS, ch=ch)
    await S.build_state(DOCS, ORG, NS, ch=ch)
    await S.write_build(
        DOCS,
        ORG,
        NS,
        "building",
        detail='{"phase": "fill"}',
        keep=["fill_started_at"],
        stamp=["dropped_at"],
        actor="process:x",
        ch=ch,
    )
    await V.batch_end(ORG, NS, model="m", after="doc://a", rows=10, ch=ch)
    await V.missing(ORG, NS, **span, ch=ch)
    await V.fill(ORG, NS, **span, rows=10, ch=ch)
    await V.counts(ORG, NS, model="m", after="doc://a", upto="doc://b", ch=ch)
    await V.counts(ORG, NS, model="m", after="doc://b", upto=None, ch=ch)
    await V.parts(ORG, NS, model="m", ch=ch)
    await B.index_cache_bytes(ch=ch)
    await V.sample(ORG, NS, model="m", vectors=1, ch=ch)
    await V.sample(ORG, NS, model="m", vectors=30, ch=ch)
    own = ("doc://a", 0, 1)
    read: dict[str, Any] = {"model": "m", "of": own, "count": 160}
    read.update(candidate_list=256, seconds=60)
    await V.candidates_of_stored(ORG, NS, **read, ch=ch)
    await V.nearest_keys(ORG, NS, **read, keys=20, ch=ch)
    await V.exact_neighbours(ORG, NS, model="m", dim=8, of=own, count=10, ch=ch)
    await V.held_keys(ORG, NS, model="m", keys=[own, ("doc://b", 1, 2)], ch=ch)
    await V.orphans(ch=ch)
    await instances.read_below(ch, 155)
    await steps_ledgers.delete_index_build_row(ORG, NS, ch=ch)


# The memory index's reads find one partition and one index row, so each statement
# after them renders; the delete's poll finds it done.
_MEMORY_INDEX_ROWS = rows_by_substring(
    {
        "SELECT DISTINCT _partition_id": [{"partition_id": "0a1b", "scope": "agent"}],
        "uniqExact(toString(scope)": [{"n": 1, "keys": 1, "dead": 0}],
        "is_done = 0": [],
        "system.mutations": [
            {"mutation_id": "m1", "is_done": 1, "parts_to_do": 0, "latest_fail_reason": ""}
        ],
        "FROM system.parts": [
            {
                "partition_id": "0a1b",
                "parts": 1,
                "n": 1,
                "estimate": 1,
                "graph_bytes": 0,
                "disk_bytes": 0,
            }
        ],
    }
)


async def _memory_vector_index(ch: RecordingCH, c: dict[str, Any]) -> None:
    """Every statement of the memory index: its writes and purge request, the
    selection's count, the build's walk, counts and checks, and the reads of a stored
    vector's candidates. The cap axis turns the index on, so the state writes render."""
    from server.core.vectors.index import state as S
    from server.erasure.store import steps_ledgers
    from server.memory.domain.vector_index import INDEX_SPECS, MEMORY_INDEX
    from server.memory.store import vector_index as V

    await V.insert_index_rows([], ch=ch)
    # The org's state as a write read it: the namespace has an index, so it takes one.
    S._cache[(MEMORY_INDEX, ORG)] = (
        math.inf,
        S._State([{"namespace": NS, "slot": "method", "value": "hnsw"}], frozenset({NS}), 8),
    )
    await S.request_purge(MEMORY_INDEX, ORG, NS, actor="process:x", ch=ch)
    await S.request_purge_within(MEMORY_INDEX, ORG, NS, actor="process:x", ch=ch)
    S.forget(MEMORY_INDEX, ORG)
    await S.write_size(MEMORY_INDEX, ORG, NS, detail='{"rows": 1}', actor="process:x", ch=ch)
    await S.other_graph_bytes(INDEX_SPECS, MEMORY_INDEX, ORG, NS, ch=ch)
    await V.sizes(min_rows=10, ch=ch)
    start = '["agent", "a", "-", "-", "k"]'
    span: dict[str, Any] = {"model": "m", "dim": 8, "after": "", "upto": start}
    await V.batch_end(ORG, NS, model="m", after="", rows=10, ch=ch)
    await V.missing(ORG, NS, **span, ch=ch)
    await V.fill(ORG, NS, **span, rows=10, ch=ch)
    await V.counts(ORG, NS, model="m", after="", upto=start, ch=ch)
    await V.counts(ORG, NS, model="m", after=start, upto=None, ch=ch)
    await V.parts(ORG, NS, model="m", ch=ch)
    await V.sample(ORG, NS, model="m", vectors=1, ch=ch)
    await V.sample(ORG, NS, model="m", vectors=30, ch=ch)
    own = ("agent", "a", "-", "-", "k", 1)
    read: dict[str, Any] = {"model": "m", "of": own, "count": 160}
    read.update(candidate_list=256, seconds=60)
    await V.candidates_of_stored(ORG, NS, **read, ch=ch)
    await V.nearest_keys(ORG, NS, **read, keys=20, ch=ch)
    await V.exact_neighbours(ORG, NS, model="m", dim=8, of=own, count=10, ch=ch)
    await V.held_keys(ORG, NS, model="m", keys=[own], ch=ch)
    await V.orphans(ch=ch)
    await steps_ledgers.delete_index_build_row(ORG, NS, table="loom.memory_vector_state", ch=ch)


# The candidate statement finds one index row, so the keyed read renders.
_INDEX_READ_ROWS = rows_by_substring(
    {
        "FROM loom.chunk_vectors": [
            {
                "namespace": NS,
                "source_uri": "doc://a",
                "chunk_idx": 0,
                "doc_version": 1,
                "distance": 0.1,
                "retired": 0,
            }
        ]
    }
)


async def _vector_index_read(ch: RecordingCH, c: dict[str, Any]) -> None:
    """A document search through a namespace's vector index: the state it reads, the
    candidate statement and the keyed read of `loom.chunks`."""
    from server.core.vectors.index import state as S
    from server.knowledge.app import vector_index_read
    from server.knowledge.app.search import HybridSearchQuery
    from server.knowledge.domain.vector_index import DOCUMENT_INDEX as DOCS

    await S.org_build_states(DOCS, ORG, ch=ch)
    query = HybridSearchQuery(
        org=ORG, namespaces=(NS,), embedding_model=MODEL, query_vec=SMALL_VEC, top_k=4
    )
    try:
        assert await vector_index_read.page(query, (NS,), ch) is not None
    finally:
        vector_index_read.reset_skips()


async def _revision_heads(ch: RecordingCH, c: dict[str, Any]) -> None:
    """A citation check's identifier read. Under the Postgres authority it reads deleted
    rows too and then asks Postgres for the heads, which this drive answers with none."""
    from server.knowledge.store import documents as D
    from server.knowledge.store import pg_documents

    async def _no_heads(*_: Any, **__: Any) -> dict[str, Any]:
        return {}

    real = pg_documents.head_revisions
    pg_documents.head_revisions = _no_heads  # type: ignore[assignment]
    try:
        await D.revision_heads(ORG, NS, ["doc://a"], ch=ch)
    finally:
        pg_documents.head_revisions = real  # type: ignore[assignment]


async def _document_heads(ch: RecordingCH, c: dict[str, Any]) -> None:
    """Stewardship's read of a document target's head, then the read that returns a
    deleted head too. Under the Postgres authority both read deleted rows and then ask
    Postgres for the heads, which this drive answers with none."""
    from server.knowledge.store import documents as D
    from server.knowledge.store import pg_documents

    async def _no_heads(*_: Any, **__: Any) -> dict[str, Any]:
        return {}

    real = pg_documents.head_hashes
    pg_documents.head_hashes = _no_heads  # type: ignore[assignment]
    try:
        await D.document_heads(ORG, NS, ["doc://a"], ch=ch)
        await D.document_heads(ORG, NS, ["doc://a"], deleted=True, ch=ch)
    finally:
        pg_documents.head_hashes = real  # type: ignore[assignment]


async def _ledgers(ch: RecordingCH, c: dict[str, Any]) -> None:
    from server.core import namespace_write_marks as W
    from server.insights.store import audit as A
    from server.memory.store import blacklist as B
    from server.memory.store import conflicts as C
    from server.memory.store import lifecycle as L
    from server.memory.store import reads as memory_reads
    from server.memory.store import redaction as R

    f = c["filters"]
    await A.earliest_audit_ts(ch=ch)
    await A.latest_checkpoints(10, ch=ch)
    await A.list_by_request_id("r1", ch=ch)
    await A.verify_page((0, 3600), ch=ch)
    await A.verify_page((0, 3600), after=[ORG, NS, "memory.set", 1, "r1", "0" * 64], ch=ch)
    await A.latest_progress("audit.verify_progress", ch=ch)
    await A.system_rows_since("audit.verify_requeue", None, ch=ch)
    await A.system_rows_since("audit.verify_requeue", 1.5, ch=ch)
    await A.reported_tamper_keys(90000, ch=ch)
    await A.window_stats(_DT, _DT, ch=ch)
    await C.allowlist_exists(ORG, NS, "k1", "k2", ch=ch)
    await C.allowlist_list(ORG, NS, ch=ch)
    await C.allowlist_pairs(ORG, NS, [("k1", "k2")], ch=ch)
    await C.allowlisted_peers(ORG, NS, "k1", ch=ch)
    await C.pair_still_held(ORG, NS, "k1", "0" * 64, "k2", "1" * 64, ch=ch)
    await C.allowlist_remove(ORG, NS, "k1", "k2", "note", _DT, ch=ch)
    await C.list_conflicted(ORG, NS, before_version=5 if f else None, ch=ch, scope=WHOLE_NAMESPACE)
    await C.count_review(ORG, NS, scope=WHOLE_NAMESPACE, ch=ch)
    # The lineage a `derived` row's standing is read from, before it retires another.
    await memory_reads.derived_sources(ORG, NS, _UUID, "k1", limit=65, ch=ch)
    await C.lookup_target(ORG, NS, _UUID, ch=ch)
    await C.mark_active_by_ids(ORG, [_UUID], ch=ch, namespace=NS)
    await C.settle(
        ORG, namespace=NS, retire=[_UUID], activate=[], audit_note="note", when=_DT, ch=ch
    )
    await B.find_active_pattern(_UUID, org=ORG if f else None, ch=ch)
    await B.list_for_scope(ORG, NS, scope="namespace" if f else None, ch=ch)
    await B.tombstone_pattern(_UUID, _DT, ch=ch)
    await W.blacklist_updated_at(ch=ch)
    await W.last_writes(ORG, [NS, "n2"], ch=ch)
    await L.delete_procedure_runs_by_key(ORG, NS, "k1", ch=ch)
    await R.delete_llm_response_cache_by_key(ORG, "k1", ch=ch)
    await R.delete_ask_precedents_by_key(ORG, "k1", ch=ch)
    await R.profile_keys_built_from(ORG, NS, "u1", _UUID, ch=ch)
    key = (ORG, NS, AGENT, "u1", "s1", "k1")
    await R.redact_versions(key, _UUID, 1, when=_DT, reason_blob="r|admin", head=None, ch=ch)
    # Postgres's chunk purge (the heads' kept set) and the ClickHouse authority's (none).
    for live, through, kept in ((True, 1, ["c" * 64]), (False, None, None)):
        scrubs = await R.key_derivative_scrubs(
            ORG,
            NS,
            AGENT,
            "u1",
            "s1",
            "k1",
            head_live=live,
            through=through,
            redacted_sha="a" * 64,
            live_sha="b" * 64,
            set_chunks_kept=kept,
            ch=ch,
        )
        await R.run_scrubs(scrubs, apply=False, ch=ch)
        for s in scrubs:  # the recorder counts no rows, so the purges are sent here
            await ch.execute(s.update_sql(), params=s.params)
    await R.set_chunk_count(ORG, NS, AGENT, "u1", "k1", ch=ch)
    # A redacted decision version's records: the two reads, then each purge and its count.
    await R.key_versions(key, [_UUID], ch=ch)
    await R.decision_records(key, ch=ch)
    record_scrubs = R.decision_record_scrubs(ORG, NS, "k1", [_UUID])
    await R.run_scrubs(record_scrubs, apply=False, ch=ch)
    for s in record_scrubs:
        await ch.execute(s.update_sql(), params=s.params)
    from server.memory.store import embeddings as E

    await E.live_vectors(ORG, NS, [(AGENT, "u1", "s1", "k1")], model="m", ch=ch)


_FAILED_BATCH = {
    "queue_id": _UUID,
    "agent": AGENT,
    "user_id": "u1",
    "session_id": "s1",
    "status": "failed",
    "version": 1,
    "past_last_day": 0,
}


async def _services(ch: RecordingCH, c: dict[str, Any]) -> None:
    from server.memory.app import conflicts as CF
    from server.memory.app import digest_chain as DC
    from server.memory.app import entity_communities as EC
    from server.memory.app import entity_resolution as ER
    from server.memory.app import extraction_queue as EQ
    from server.memory.app import identity as IDN
    from server.memory.app import namespace_retrieval_defaults as RD
    from server.memory.app import procedure_ledger as PL
    from server.memory.app import projection_failures as PF
    from server.memory.app.curation import fetch_timeline
    from server.memory.store import conflict_candidates as conflict_candidates
    from server.memory.store import shared as SH
    from server.memory.store.definition_claims import definition_claims, definition_heads
    from server.memory.store.definition_exceptions import definition_exceptions

    ew = fact_scope.EVERYWHERE_KEY
    f = c["filters"]
    await PF.list_projection_failures(
        org=ORG,
        namespace=NS if f else None,
        projection="entity_graph" if f else "",
        status="active" if f else "",
        ch=ch,
    )
    await PF.scan_active_projection_failures(ch=ch, exclude_orgs=frozenset())
    await PF.scan_active_projection_failures(after=(_DT, _UUID), ch=ch, exclude_orgs=frozenset())
    await PF.mark_projection_failures_resolved(org=ORG, failure_ids=[_UUID], ch=ch)
    await PF.list_projection_failures(
        org=ORG, scope_where=ADMIN_SCOPE, scope_params=ADMIN_SCOPE_PARAMS, ch=ch
    )
    await PF.mark_projection_failures_resolved(
        org=ORG,
        failure_ids=[_UUID],
        scope_where=ADMIN_SCOPE,
        scope_params=ADMIN_SCOPE_PARAMS,
        ch=ch,
    )
    await EQ.claim_batch(
        limit=10,
        lease_seconds=60,
        exclude_orgs=["held"] if f else [],
        ch=ch,
        org_filter=ORG if f else None,
        namespace_filter=NS if f else None,
    )
    await EQ.list_status(
        org=ORG,
        namespace=NS,
        scope=WHOLE_NAMESPACE,
        agent=AGENT if f else None,
        user_id="alice" if f else None,
        session_id="s1" if f else None,
        queue_id=_UUID if f else None,
        status="pending" if f else None,
        ch=ch,
    )
    # The caller's own batches: one user's under a narrowed token, else the namespace's.
    own = ReadFilters(scope="own_user", user_id="u1", session_id=None) if f else WHOLE_NAMESPACE
    by = "process:sa:a"
    await EQ.list_own_status(
        org=ORG, namespace=NS, queue_ids=[_UUID, "q2"], enqueued_by=by, scope=own, ch=ch
    )
    await EQ.requeue_own_failed(
        org=ORG, namespace=NS, queue_ids=[_UUID], enqueued_by=by, scope=own, max_attempts=3, ch=ch
    )
    await EQ.pending_count(
        org=ORG, namespace=NS, agent=AGENT if f else None, user_id="alice" if f else None, ch=ch
    )
    # a request still waiting on its last day before the queue's TTL
    await EQ.drop_expiring(ch=ch, org_filter=ORG if f else None, namespace_filter=NS if f else None)
    await EC.community_assignment(ch, org=ORG, namespaces=[NS, "n2"], entities=["nate", "sam"])
    await EC.fetch_communities(ch, org=ORG, namespace=NS)
    # a tested namespace whose read found no pair: the probe, then the removal
    await EC.has_pass(ch, ORG, NS)
    await EC.retire_passes(ch, ORG, NS)
    # a name-matching read's identity: the gather's rounds, the far side, a search's names
    nate = await IDN.resolve(ORG, NS, ["Nate"], op="memory.timeline", ch=ch)
    await IDN.hidden_among(nate, ["sam"], op="memory.timeline", ch=ch)
    await IDN.search_names(ORG, [NS, "n2"], ["Nate"], op="memory.search", ch=ch)
    # the whole namespace's identity: the communities pass, the export, consolidation
    await IDN.namespace_mapping(ORG, NS, ch=ch)
    # the resolver's reads for never-seen names: the blocking keys, a cut file's range
    await ER.resolve_entities_for_write(ORG, NS, ["Nate", "src/app/entity_res"], ch=ch)
    await DC.neighbours(
        ch, org=ORG, namespace=NS, agent=AGENT, user_id="alice", session_id="s1", at=_DT
    )
    await PL.cost_by_revision(org=ORG, namespace=NS, memory_key="k1", pool=[1])
    await PL.count_since(org=ORG, namespace=NS, memory_key="k1", since="2026-01-01")
    await PL.failure_notes(org=ORG, namespace=NS, memory_key="k1")
    await PL.stats_by_revision(org=ORG, namespace=NS, memory_key="k1")
    await PL.unfolded(org=ORG, namespace=NS, memory_key="k1", since="2026-01-01")
    # The per-write peer read — stage A, stage B, the join fallback.
    _peer = {
        "org": ORG,
        "ns": NS,
        "mt": "preference",
        "self_key": "k1",
        "emb": SMALL_VEC,
        "max_dist": 0.5,
        "dim": len(SMALL_VEC),
        **fact_scope.peer_params(ew),
    }
    await ch.query_all(conflict_candidates._peer_candidates_sql(32), params={**_peer, "k": 32})
    await ch.query_all(
        conflict_candidates._PEER_ROWS_SQL, params={**_peer, "ids": [(AGENT, "-", "-", "k2")]}
    )
    await CF._peer_rows_joined(ch, dict(_peer))
    # A writer bounded to one user: its peers in its scope, others' pinned rows.
    one_user = ReadFilters(scope="own_user", user_id="u1", session_id=None)
    await CF.nearest_peer_rows(ch, dict(_peer), one_user, write_scope=ew)
    scoped = dict(_peer)
    await CF._peer_rows_joined(ch, scoped, scope_and(one_user, scoped, "m"))
    await CF._foreign_pinned_rows(ch, dict(_peer), one_user, write_scope=ew)
    # A move's destination write: the same reads, the key it renames left out.
    renamed = {**_peer, "renamed_key": "k0"}
    await CF.nearest_peer_rows(ch, dict(renamed), write_scope=ew)
    await CF._peer_rows_joined(ch, renamed, conflict_candidates.not_renamed_key(renamed, "m"))
    await CF._foreign_pinned_rows(ch, dict(renamed), one_user, write_scope=ew)
    await CF.check_against_shared(
        org=ORG, namespace=NS, target_key="k1", memory_type="preference", embedding=SMALL_VEC
    )
    await CF.resolve_conflict_floor(ORG, NS, "preference")
    await SH.shared_definitions(ORG, NS, 10, ch=ch)
    await SH.definition_rows(ORG, NS, 10, ch=ch)
    await definition_heads(ORG, NS, scope=WHOLE_NAMESPACE, limit=11, ch=ch)
    located = [("00000000-0000-0000-0000-000000000001", 1)]
    await definition_claims(ORG, NS, scope=WHOLE_NAMESPACE, heads=located, names_max=16384, ch=ch)
    await definition_exceptions(ORG, NS, ["definition/arr", "definition/revenue"], ch=ch)
    await SH.fetch_shared(ORG, NS, "definition/arr", strong=True, ch=ch)
    await SH.newest_shared_vector_version(ORG, NS, "definition/arr", ch=ch)
    RD.clear_cache()
    await RD.resolve(ORG, NS, ch=ch)
    await CF.prefetch_write_config(ORG, NS, "preference", "k1")
    await fetch_timeline(
        org=ORG,
        namespace=NS,
        entities=["nate"] if f else (),
        tags=["ops"] if f else None,
        memory_key_prefix="user_" if f else "",
        since=_DT if f else None,
        until=_DT if f else None,
        order="asc" if f else "desc",
        ch=ch,
        scope=WHOLE_NAMESPACE,
    )


async def _list_score(ch: RecordingCH, c: dict[str, Any]) -> None:
    """memory.list's `sort_by=score` path (the wildcard axes
    leave WHERE and the writer columns are selected); the handler drive's
    filled input takes the first literal, `recency`."""
    from server.memory.api.models_crud import MemoryListInput
    from server.memory.app.query import _list_by_score

    w = c["wildcard"]
    inp = MemoryListInput(
        org=ORG,
        namespace=NS,
        agent="*" if w else AGENT,
        user_id="*" if w else "-",
        sort_by="score",
        prefix="lesson_",
        memory_type="semantic" if not w else None,
        quotas={"semantic": 3} if w else None,
        tags=["ops", "infra"] if w else [],
        # Every tag, both sides lowercased.
        tags_every=w,
    )
    # The served-set flags, as the handler builds them
    await _list_by_score(
        inp,
        TagFilter(("ops", "infra"), "folded_all") if w else None,
        {"include_duplicates": w, "include_superseded": w, "include_proposed": w},
        {"ref_states": None, "id_prefix": ""},
    )


async def _list_instruction_filters(ch: RecordingCH, c: dict[str, Any]) -> None:
    """memory.list's instruction-file filters: the refs probe `instruction_state` makes, and
    the id predicates it (`state`, a refs subquery) and `marker` add to the page, the counts
    and the score order."""
    from server.memory.api.models_crud import MemoryListInput
    from server.memory.app.query import MemoryIdFilter, _list_by_score
    from server.memory.store import instructions as refs_store
    from server.memory.store.reads import Identity, count_by_namespace, list_by_namespace

    await refs_store.any_memory_in_state(ORG, NS, ["present", "kept"], ch=ch)
    ids: MemoryIdFilter = {
        "ref_states": ["present", "kept"] if c["state"] else None,
        "id_prefix": "00000000-0000" if c["marker"] else "",
    }
    every = Identity(org=ORG, namespace=NS, agent="*", user_id="*", session_id="*")
    await list_by_namespace(every, scope=WHOLE_NAMESPACE, preview=True, limit=101, ch=ch, **ids)
    await count_by_namespace(every, scope=WHOLE_NAMESPACE, ch=ch, **ids)
    await _list_by_score(
        MemoryListInput(org=ORG, namespace=NS, agent="*", sort_by="score"),
        None,
        {"include_duplicates": False, "include_superseded": False, "include_proposed": False},
        ids,
    )


async def _conversation_threads(ch: RecordingCH, c: dict[str, Any]) -> None:
    """conversation.threads under each `fields` choice that changes the keyed read:
    every field, the count alone, the last turn alone; across agents and for one."""
    from server.knowledge.api.models_conversations import ConversationThreadsInput
    from server.knowledge.app.conversations import handle_conversation_threads

    await handle_conversation_threads(
        ConversationThreadsInput(org=ORG, namespace=NS, agent=c["agent"], fields=c["fields"])
    )


# memory.instructions_plan: one memory the locate finds, so the served-days read and the head
# read by identity key render after the locate and the refs read.
_INSTRUCTIONS_ROWS = rows_by_substring(
    {
        "AS last_updated": [
            {
                "namespace": NS,
                "agent": AGENT,
                "user_id": "-",
                "session_id": "-",
                "memory_key": "k1",
                "head_id": _UUID,
                "head_tags": ["repo:0123456789", "source:claude-code", "source_role:user"],
                "head_status": "active",
                "head_live": 1,
                "head_reinforcement": 1,
                "last_updated": _DT,
            }
        ],
    }
)


async def _instructions_plan(ch: RecordingCH, c: dict[str, Any]) -> None:
    """memory.instructions_plan through its input model; a named id the locate did not
    find adds the head read by id."""
    from server.memory.api.models_instructions import InstructionFile, InstructionsPlanInput
    from server.memory.app.instructions_plan import handle_instructions_plan

    named = ["00000000-0000-0000-0000-000000000002"] if c["named"] else []
    await handle_instructions_plan(
        InstructionsPlanInput(
            org=ORG,
            namespaces=[NS],
            repo="repo:0123456789",
            client="claude-code",
            files=[InstructionFile(path="AGENTS.md", text="# App\n\n- Run make check.\n")],
            memory_ids=named,
        )
    )


async def _category_guard(ch: RecordingCH, _v: dict[str, Any]) -> None:
    """namespace.register_category with a precondition: the read of the live category,
    which a register without one never makes."""
    from server.identity.api.models_namespace_catalog import NamespaceRegisterCategoryInput
    from server.identity.app.namespace_catalog import handle_namespace_register_category

    await handle_namespace_register_category(
        NamespaceRegisterCategoryInput(
            org=ORG, namespace=NS, name="ticket", if_match_sha256="absent"
        )
    )


async def _budget_warning_events(ch: RecordingCH, _v: dict[str, Any]) -> None:
    from server.tasks.store import budget_notifications

    await budget_notifications.event_seqs(ORG, "warnings", _UUID, ch=ch)
    row = {"org": ORG, "inbox": "warnings", "task_id": _UUID, "seq": 1}
    await budget_notifications.insert_event(row, ch=ch)
    await budget_notifications.remove_event(row, ch=ch)


async def _reminder_statements(ch: RecordingCH, _v: dict[str, Any]) -> None:
    """The reminder worker's selection, from the start and from a stored cursor, one
    namespace's inbox, the count of its drafts as the pass asks for it, and the removal
    of a task it just posted."""
    from server.memory.app import reminders as reminder_pass
    from server.memory.domain.definitions import PRIVATE_CANDIDATE_KINDS
    from server.memory.store import learnings
    from server.memory.store import reminders as selection
    from server.tasks.store import reminders as posted

    await selection.named_inboxes(("", ""), 200, ch=ch)
    await selection.named_inboxes((ORG, NS), 200, ch=ch)
    await selection.reminder_inbox(ORG, NS, ch=ch)
    await learnings.quality_by_namespace(
        reminder_pass._DRAFTS,
        {"org": ORG, "ns": NS, "kinds": list(PRIVATE_CANDIDATE_KINDS)},
        None,
    )
    await posted.remove_posted(ORG, "reviews", _UUID, ch=ch)


async def _user_correction_reads(ch: RecordingCH, v: dict[str, Any]) -> None:
    """A declared capture's reads of the keys its run was served and of the keys a read in
    its session served, the namespace switch it checks, and memory.user_corrections.list's
    events and weekly totals."""
    from server.identity.store import namespaces
    from server.memory.store import read_receipts, user_corrections

    await read_receipts.keys_served_to_run(ORG, NS, "run-1", _DT, 32, ch=ch)
    await read_receipts.keys_read_in_session(
        ORG, NS, ["k1", "k2"], _DT, session_id="s1", run_id="run-1", ch=ch
    )
    # A capture that names no run matches its session alone.
    await read_receipts.keys_read_in_session(
        ORG, NS, ["k1"], _DT, session_id="s1", run_id="-", ch=ch
    )
    # A person's catch-up position in a code namespace (code.catch_up)
    await read_receipts.cursor_watermark(ORG, NS, "code_catch_up", "prefix:src/", "alice", ch=ch)
    await namespaces.user_corrections_switch(ORG, NS, ch=ch)
    await user_corrections.corrections(
        ORG,
        NS,
        author="human:alice" if v["own"] else None,
        since=_DT,
        include_dismissed=v["own"],
        limit=50,
        ch=ch,
    )
    await user_corrections.weekly_counts(ORG, NS, _DT, ch=ch)


async def _revision_reads(ch: RecordingCH, _v: dict[str, Any]) -> None:
    """run.revision_runs's reads of one item's served receipts and of the runs that read
    it. Its handler stops at an item with no pair, so the count of each revision, the
    tally of its runs and the read of the listed runs' rows are driven here."""
    from server.memory.store import receipt_reads
    from server.tasks.store import runs

    item = (ORG, NS, "memory", "k1")
    await receipt_reads.revision_pairs(ch, *item, since=_DT, until=_DT, limit=513)
    groups = [[(1, "a" * 64), (2, "a" * 64)], [(3, "")], [(0, "")]]
    await receipt_reads.revision_counts(ch, *item, since=_DT, until=_DT, groups=groups)
    await receipt_reads.run_tally(
        ch, *item, since=_DT, until=_DT, groups=groups, run_namespaces=[NS, "team"], listed=50
    )
    await runs.runs_by_id(ch, ORG, [NS, "team"], ["r1", "r2"], key="k1")
    # run.compare_revisions's read of two revisions' runs, inside a task set: its handler
    # stops at a version the record does not hold.
    await receipt_reads.run_comparison(
        ch,
        *item,
        since=_DT,
        until=_DT,
        groups=groups[:2],
        run_namespaces=[NS, "team"],
        task_set={"agent": [], "environment": ["ci"], "model": ["m-large", ""], "consumer": []},
        listed=10,
    )
    # Its read of what the two sides' runs cost, which it makes only when a side holds
    # a run.
    await receipt_reads.runs_cost(
        ch,
        *item,
        since=_DT,
        until=_DT,
        groups=groups[:2],
        run_namespaces=[NS, "team"],
        task_set={"agent": [], "environment": ["ci"], "model": ["m-large", ""], "consumer": []},
        now=_DT,
    )
    # The pin section's count of the readers of every memory key of a namespace.
    await receipt_reads.broad_readers(
        ORG,
        NS,
        since=_DT,
        recall_ops=["memory.search", "context.pack"],
        min_readers=3,
        min_days=3,
        limit=2001,
        ch=ch,
    )


async def _session_runs(ch: RecordingCH, c: dict[str, Any]) -> None:
    """The session-run ledger reads: the run under an id, the sessions of a run, the idle
    sweep's two legs, a run's spend over its window, the items its receipts name, and the
    time a re-sent turn is recorded with."""
    from server.insights.store import cost
    from server.tasks.domain.reliance import Reported
    from server.tasks.store import runs

    await runs.active_runs_by_id(ch, ORG, "mcp-" + "0" * 40)
    await runs.run_sessions(ch, ORG, "r1")
    await runs.idle_session_runs(ch, idle_seconds=1800, limit=500)
    # The client leg: its candidates, then one run's row at the picked version and the
    # newest request under it.
    await runs.idle_client_runs(ch, idle_seconds=14400, limit=500)
    await runs.fetch_run(ch, ORG, NS, "r1", version=1)
    await runs.last_request_at(ch, ORG, "r1", _DT)
    await runs.run_cost(ch, ORG, NS, "s1", _DT, _DT)
    # run.reliance's handler stops at a missing run row, so its read is driven here: by
    # the run's own label, with the label of the session the run was opened in, and
    # over other namespaces the call names.
    window, session = (_DT, _DT), "mcp-" + "0" * 40
    own, both = runs.run_label("r1", window), runs.run_label("r1", window, session)
    report = [Reported("k1", 1)]
    await runs.receipted_items(ch, ORG, NS, own, report)
    await runs.receipted_items(ch, ORG, NS, both, report)
    await runs.receipted_items(ch, ORG, NS, own, report, others=["team"])
    await runs.receipted_items(ch, ORG, NS, both, report, others=["team"])
    # The same read narrowed to named items, and for one request in place of a run.
    await runs.receipted_items(ch, ORG, NS, own, report, keys=["k1"])
    await runs.receipted_items(ch, ORG, NS, runs.request_label("q1"), [])
    # Whether receipts were kept when the run began, the passages of the documents it
    # was served, and the runs one item was served to.
    await runs.receipts_kept_by(ch, ORG, NS, _DT)
    await runs.receipted_passages(ch, ORG, NS, own, ["doc://a"])
    await runs.receipted_passages(ch, ORG, NS, both, ["doc://a"])
    await runs.receipted_passages(ch, ORG, NS, runs.request_label("q1"), ["doc://a"])
    await runs.runs_served(ch, ORG, NS, "memory", "k1")
    await cost.recorded_turn_times(ORG, NS, "s1", ["m1"], ch=ch)
    # The curator worker's read of pass rows: no op reaches it.
    await runs.pass_rows(ch, ORG, [NS], 1_700_000_000, 10)
    # And its read of the rows of requests for opinions, which `curator.status` shares.
    await runs.request_rows(ch, ORG, [NS], 1_700_000_000, 5)


async def _run_story_reads(ch: RecordingCH, c: dict[str, Any]) -> None:
    """The run reads no handler drive here reaches: a run's row with its version (the
    summary fill of a session brief), the heads of several runs in one read, in full and
    as run.active reads them, of a namespace and of a pull request, as a linked run shown
    only as presence is read, and the keys of the decisions each of several runs
    recorded: their run-id field rows, then those records' states."""
    from server.memory.store import records
    from server.tasks.store import runs

    await runs.fetch_run(ch, ORG, NS, "r1", versioned=True)
    await runs.run_heads(ch, ORG, [(NS, "r1"), ("team", "r2")])
    await runs.run_heads(ch, ORG, [(NS, "r1"), ("team", "r2")], columns=runs.ACTIVE_HEAD_COLUMNS)
    await runs.run_heads(ch, ORG, [(NS, "r1"), ("team", "r2")], columns=runs.LINKED_HEAD_COLUMNS)
    await runs.run_heads(
        ch, ORG, [(NS, "r1"), ("team", "r2")], columns=runs.LINKED_PRESENCE_HEAD_COLUMNS
    )
    await records.decision_keys_for_runs(ORG, NS, ["r1", "r2"], per_run=50, ch=ch)


async def _run_state_reads(ch: RecordingCH, c: dict[str, Any]) -> None:
    """The run's live-state reads: one run's row, as run.progress and run.get read it
    (their handlers stop at a missing run row), the rows of several runs, with and
    without the liveness window, run.active's read of several namespaces, bare and with
    every filter it binds, and the read of the caller's runs on one branch."""
    from server.tasks.store import run_state

    await run_state.fetch_state(ch, ORG, NS, "r1")
    pairs = [(NS, "r1"), ("team", "r2")]
    await run_state.states_of(ch, ORG, pairs)
    await run_state.states_of(ch, ORG, pairs, live_within_s=3600)
    await run_state.namespace_states(ch, ORG, [NS, "team"])
    await run_state.namespace_states(
        ch,
        ORG,
        [NS],
        closed_within_s=86_400,
        task_id="T-1",
        clients=["codex"],
        actors=["human:ana@x.io"],
        repo_ids=["0123456789"],
    )
    await run_state.namespace_states(
        ch,
        ORG,
        [NS, "team"],
        closed_within_s=14 * 86_400,
        actors=["human:ana@x.io"],
        repo_ids=["0123456789"],
        branches=["feat/x"],
    )


async def _run_check_reads(ch: RecordingCH, c: dict[str, Any]) -> None:
    """A run's check reads: the count its limit takes before a write, its newest checks,
    and the per-name summaries of several runs every reader shares."""
    from server.tasks.store import run_checks

    await run_checks.counts(ch, ORG, NS, "r1", ["c1", "c2"])
    await run_checks.recent(ch, ORG, NS, "r1")
    await run_checks.summaries(ch, ORG, [(NS, "r1"), ("team", "r2")])


async def _run_intent_reads(ch: RecordingCH, c: dict[str, Any]) -> None:
    """The intent reads: run.intent's overlap read, its file arm and its unresolved-symbol
    arm, each with the live-run subquery, and run.get's read of one run's intents, in its
    repository and in every one."""
    from server.tasks.store import run_intents

    repo_id, member = "0123456789", "abcdefabcd"
    files = [(repo_id, "src/a.py"), (member, "svc/use.py")]
    await run_intents.overlap_hits(ch, ORG, repo_id, files, ["pkg.f"], ns=NS, run_id="r1")
    await run_intents.for_run(ch, ORG, repo_id, NS, "r1")
    await run_intents.for_run(ch, ORG, "", NS, "r1")


async def _question_reads(ch: RecordingCH, c: dict[str, Any]) -> None:
    """The question statements: a run's open questions and its questions (the `q_run_id`
    bloom reads), the open questions of the runs `run.active` lists, a namespace's open
    questions for its caller and the counts of several namespaces (both by the question
    inboxes they own), a poll's read by the whole sort key, the tasks of listed runs that
    wait on a person (by the whole key), `task.list` and `task.counts` with `for_me`, and
    the decision record versions a served answer reads."""
    from server.memory.store import records
    from server.tasks.store import questions, repo

    me = ["human:ana@x.io"]
    await questions.open_for_run(ORG, NS, "r1", limit=6, ch=ch)
    await questions.for_run(ORG, NS, "r1", ch=ch)
    await questions.open_counts_by_run(ORG, ["r1", "r2"], ch=ch)
    await questions.open_for_namespace(ORG, NS, me, limit=1001, ch=ch)
    await questions.question_counts(ORG, [NS, "team"], me, ch=ch)
    task_id = "00000000-0000-4000-8000-000000000001"
    await repo.fetch_task(ORG, task_id, inbox=f"questions-{NS}", ch=ch)
    await repo.task_waits(ORG, [("work", task_id)], ch=ch)
    await repo.list_tasks(ORG, inbox=f"questions-{NS}", for_me=me, ch=ch)
    await repo.inbox_counts(ORG, namespace=NS, me=me, ch=ch)
    await records.decision_record_versions(
        ORG, NS, [("decision:k", "00000000-0000-4000-8000-000000000002")], ch=ch
    )


async def _decision_target_reads(ch: RecordingCH, c: dict[str, Any]) -> None:
    """The reads of a decision key's state: its record history, its decision rows inside a
    read scope, the namespaces holding an active record at it; and a namespace's decision
    keys whose rows or records took a version after a cut cursor and below a bound, and
    whose live rows lapse after a cut cursor."""
    from server.memory.domain.upstream import ChangeCursor, LapseCursor
    from server.memory.store import records, upstream_reads

    scope = (
        ReadFilters(scope="own_user", user_id="u1", session_id=None)
        if c["narrowed"]
        else WHOLE_NAMESPACE
    )
    keys = ["decision:0123456789abcdef", "decision:fedcba9876543210"]
    await records.decision_record_history(ORG, NS, keys, ch=ch)
    await records.decision_rows_in_scope(ORG, NS, keys, scope=scope, ch=ch)
    await records.namespaces_holding(ORG, keys[0], limit=11, ch=ch)
    since = 1_700_000_000_000_000_000
    await upstream_reads.decision_changes_since(
        ORG, NS, ChangeCursor(since, keys[0]), limit=2_000, until=since + 10**12, ch=ch
    )
    at = _dt.datetime(2026, 1, 1)
    await upstream_reads.decision_lapses_since(
        ORG, NS, LapseCursor(at, keys[0]), until=at + _dt.timedelta(minutes=10), limit=2_000, ch=ch
    )


async def _runs_without_passes(ch: RecordingCH, c: dict[str, Any]) -> None:
    """The reads that leave a curator pass's row out and that no other drive reaches:
    run.list's ungraded page and its count (a filled input takes the first value of
    `grade`, which filters nothing), and the newest run heads of a context pack."""
    from server.tasks.api.models_run import RunListInput
    from server.tasks.app import run

    await run.handle_run_list(RunListInput(org=ORG, namespace=NS, grade="ungraded"))
    await run.recent_run_heads(ch, org=ORG, namespace=NS, agent="*", user_id="-", limit=10)


async def _brief_revision(ch: RecordingCH, c: dict[str, Any]) -> None:
    from server.memory.store import session_briefs

    scope = (
        ReadFilters(scope="own_user", user_id="u1", session_id=None)
        if c["bound"]
        else WHOLE_NAMESPACE
    )
    await session_briefs.by_revision(
        ch, ORG, NS, "handoff/example", 1, scope=scope, snapshot=c["snapshot"]
    )


async def _stewardship_reads(ch: RecordingCH, c: dict[str, Any]) -> None:
    """The two reads every stewardship op derives from: a namespace's newest assignment
    and review per target, and one target's newest rows with the namespace row."""
    from server.memory.store import stewardship

    await stewardship.namespace_state(ORG, NS, 1001, ch=ch)
    await stewardship.target_events(ORG, NS, "memory", "k1", AGENT, 20, ch=ch)


async def _schema_check_reads(ch: RecordingCH, c: dict[str, Any]) -> None:
    """The reads of the schema-check table: one target's newest `define` or `remove`
    row, the namespace's attached checks, a target's results from the newest and from
    a time, and whether a target holds one result."""
    from server.knowledge.store import schema_checks

    await schema_checks.newest_definition_event(ORG, NS, "memory", "k1", AGENT, ch=ch)
    result_id = "5f0c8b52-7d4e-4c55-9a51-0d1c2b3a4f5e"
    await schema_checks.result_exists(ORG, NS, "memory", "k1", AGENT, result_id, ch=ch)
    await schema_checks.attached(ORG, NS, 501, ch=ch)
    await schema_checks.results(ORG, NS, "memory", "k1", AGENT, before=None, limit=21, ch=ch)
    await schema_checks.results(
        ORG, NS, "memory", "k1", AGENT, before=_dt.datetime(2026, 1, 1), limit=21, ch=ch
    )


async def _rebuild_session_chunks(ch: RecordingCH, c: dict[str, Any]) -> None:
    """The provider rebuild's read of a session's chunks around one stored without a
    vector."""
    from server.insights.store import provider_staging

    await provider_staging.session_chunks(ORG, NS, "s1", 0, 64, ch=ch)


async def _profiles(ch: RecordingCH, c: dict[str, Any]) -> None:
    """The profile schema reads and the structured profile's source reads: a
    user's facts (with and without the fold's key rule), their digest, the
    profile row, its head's pin and lock, and the users whose profile is behind, each unbounded and under
    an `own_user` scope."""
    from server.identity.domain.read_scope import WHOLE_NAMESPACE, ReadFilters
    from server.memory.store import profile_schemas, profile_sources

    await profile_schemas.get(ORG, NS, ch=ch)
    await profile_schemas.list_active(
        exclude_orgs=["o2"],
        after=("o1", "a"),
        limit=10,
        only=("o1", "b"),
        waiting=[("o1", "c", "0" * 64)],
        ch=ch,
    )
    own = ReadFilters(scope="own_user", user_id="u1", session_id=None)
    for scope in (WHOLE_NAMESPACE, own):
        for keys in (False, True):
            await profile_sources.user_facts(
                org=ORG,
                namespace=NS,
                user_id="u1",
                types=["preference"],
                limit=5,
                scope=scope,
                user_keys_only=keys,
                ch=ch,
            )
        await profile_sources.sources_digest(
            org=ORG, namespace=NS, user_id="u1", scope=scope, ch=ch
        )
        await profile_sources.profile_row(
            org=ORG, namespace=NS, user_id="u1", label="structured_profile", scope=scope, ch=ch
        )
        await profile_sources.profile_head_hold(
            org=ORG, namespace=NS, user_id="u1", label="structured_profile", scope=scope, ch=ch
        )
        await profile_sources.users_behind(
            org=ORG,
            namespace=NS,
            label="structured_profile",
            schema_sha256="0" * 64,
            cooldown_seconds=600,
            limit=10,
            skip=("u2",),
            refused={"u3": ("0" * 16, 1)},
            timeout_seconds=60,
            max_memory_bytes=4 * 1024**3,
            scope=scope,
            ch=ch,
        )


async def _namespace_in_use(ch: RecordingCH, c: dict[str, Any]) -> None:
    """The check a name registration makes: a grant, a source, a mirror or any census
    row of the name."""
    from server.identity.store import namespace_census

    await namespace_census.in_use(ORG, NS, ["loom.memory"], ch=ch)


async def _skill_reads(ch: RecordingCH, c: dict[str, Any]) -> None:
    """The reads of `loom.skills`: the acts a listing or a save folds over its
    namespaces, the `delete` rows and last deciding acts a pack's listing folds, one
    skill's acts, and the text of one revision; and what `skill.delete` issues: the
    check for its unfinished removal and the removal of one revision's rows and of a
    whole skill's; and what `skill.usage` reads: the acts of one namespace's skills,
    the `origin` of the rows that decide its forks' lineage, and the `delete` rows and
    last deciding acts of the forks' originals, by namespace and name."""
    from server.identity.store import skills as skills_repo

    await skills_repo.usage_acts(ORG, NS, ch=ch)
    await skills_repo.origins(ORG, NS, [("deploy-notes", 1), ("runbook", 3)], ch=ch)
    await skills_repo.last_acts_but(
        ORG,
        [NS, "n2"],
        ("save", "reject", "delete"),
        every=("delete",),
        names=["deploy-notes", "runbook"],
        ch=ch,
    )
    await skills_repo.namespace_acts(ORG, [NS, "n2"], ch=ch)
    await skills_repo.last_acts_but(
        ORG, [NS, "n2"], ("save", "reject", "delete"), every=("delete",), ch=ch
    )
    await skills_repo.skill_acts(ORG, NS, "deploy-notes", ch=ch)
    # the acts and the texts of the skills a run was served, one statement each
    await skills_repo.acts_of(ORG, NS, ["deploy-notes", "runbook"], ch=ch)
    await skills_repo.contents(
        ORG, NS, [("deploy-notes", 1, 1, "0" * 64), ("runbook", 4, 3, "1" * 64)], ch=ch
    )
    await skills_repo.body(ORG, NS, "deploy-notes", 1, 1, "0" * 64, ch=ch)
    await skills_repo.removal_unfinished(ORG, NS, "deploy-notes", 4, revision=2, ch=ch)
    await skills_repo.remove_below(
        ORG, NS, "deploy-notes", 4, revision=2, acts=("save", "publish", "reject"), ch=ch
    )
    await skills_repo.remove_below(ORG, NS, "deploy-notes", 4, ch=ch)


async def _skill_fetches(ch: RecordingCH, c: dict[str, Any]) -> None:
    """The request ledger's answered `skill.get` rows of one published hash, which
    `skill.usage` counts."""
    from datetime import datetime

    from server.identity.store import skill_fetches

    await skill_fetches.fetch_groups(
        ORG, NS, datetime(2030, 1, 1), {"0" * 64: datetime(2030, 1, 2)}, 10_001, ch=ch
    )


async def _grants_repo(ch: RecordingCH, c: dict[str, Any]) -> None:
    """The grants `collection.create` reads to find another holder of the name, the
    member count `namespace.inventory` takes over a collection's lineage, the requests
    `grants.pending_for_me` reads, here an org admin's second window under a claim, and
    the admins a draft skill's answer counts besides its contributors; `grants.list`
    reads through its handler."""
    from server.identity.store import grants as grants_repo

    await grants_repo.list_active(ORG, NS, ch=ch)
    await grants_repo.count_active_admins(ORG, NS, excluding=["alice", "sa:nightly"], ch=ch)
    await grants_repo.member_count(ORG, ["col-a", "col-b"], ch=ch)
    # The readers a user erasure's status counts over the lineages of the org's sources.
    await grants_repo.reader_counts(ORG, ["col-a", "col-b"], ch=ch)
    await grants_repo.pending_to_decide(
        ORG,
        ["alice", "alice@x.io"],
        claim=[NS],
        after=(1_700_000_000, NS, "bob"),
        ch=ch,
    )


async def _invites_repo(ch: RecordingCH, c: dict[str, Any]) -> None:
    """The version read every invitation write takes (`grants.invite`, an accept, a cancel),
    a page of the open invitations past the first, the maker read a user erasure's grant
    step takes, and two reads the handler cases never reach, run without mail on input
    naming a handle no row holds and no invitation: the membership read an emailed
    invitation takes and the kind read an invitation, a notice and an accept take. The
    handlers read the rest."""
    from datetime import UTC, datetime

    from server.identity.domain.invites import Invite
    from server.identity.store import invites as invites_repo
    from server.identity.store import namespaces as namespaces_repo

    made = Invite(
        org=ORG,
        namespace=NS,
        invite_id="0" * 64,
        email="a@example.com",
        role="writer",
        created_by="user:1",
        created_at=datetime(2026, 1, 1, tzinfo=UTC),
        expires_at=1_800_000_000,
    )
    await invites_repo.put(made, ch=ch)
    # A page after the first: the handler case reads the first page, which has no bound.
    await invites_repo.open_on(
        ORG, NS, 1_700_000_000, 20, after=(made.created_at, made.invite_id), ch=ch
    )
    await invites_repo.made_by(ORG, "user:1", ch=ch)
    await namespaces_repo.holds_login_email(ORG, "a@example.com", ch=ch)
    await namespaces_repo.active_kind(ORG, NS, ch=ch)
    await namespaces_repo.login_emails(ORG, ["ann", "bea"], ch=ch)
    await namespaces_repo.logging_ever_set(ORG, NS, ch=ch)


async def _mentor_evidence(ch: RecordingCH, c: dict[str, Any]) -> None:
    """The evidence ladder `mentor.brief` reads at each brief."""
    from server.insights.app import mentor_rules
    from server.insights.store import mentor as mentor_store

    who = (ORG, NS, "agent-a", 604800)
    await mentor_store.call_evidence(
        *who,
        searches=mentor_rules.SEARCHES,
        gets=mentor_rules.GETS,
        ch=ch,
    )
    await mentor_store.indexed_writes(*who, model="fake-ngram-1024", ch=ch)
    await mentor_store.reported_keys(*who, ch=ch)
    await mentor_store.graded_runs(*who, ch=ch)


async def _inspect_reads(ch: RecordingCH, c: dict[str, Any]) -> None:
    """Every read `memory.inspect` makes of one view, under the whole namespace or a
    narrowed scope."""
    from server.identity.domain.read_scope import WHOLE_NAMESPACE, ReadFilters
    from server.memory.store import inspect as store

    scope = (
        WHOLE_NAMESPACE
        if c["scope"] == "namespace"
        else ReadFilters(scope="own_user", user_id="u1", session_id=None)
    )
    view = (ORG, NS, c["subject"], "x1", c["view"])
    await store.view_counts(*view, scope=scope, ch=ch)
    await store.view_tags(*view, scope=scope, limit=20, ch=ch)
    await store.view_categories(*view, scope=scope, ch=ch)
    await store.view_newest(*view, scope=scope, limit=10, ch=ch)
    await store.version_counts(ORG, NS, [_INSPECT_ID], ch=ch)
    await store.subject_calls(
        ORG,
        NS,
        c["subject"],
        "x1",
        window_seconds=604800,
        skip_consumers=["loom-ui", "loom-assistant"],
        ch=ch,
    )


_INSPECT_ID = "00000000-0000-0000-0000-000000000001"


async def _knowledge_inspect_reads(ch: RecordingCH, c: dict[str, Any]) -> None:
    """Every read `knowledge.inspect` makes: the documents, chunks, retired ingestions,
    extraction coverage and knowledge.ingest jobs, and the decision rows under the whole
    namespace or a narrowed scope."""
    from server.identity.domain.read_scope import WHOLE_NAMESPACE, ReadFilters
    from server.knowledge.store import inspect as store
    from server.memory.store.document_decisions import decisions_by_document

    scope = (
        WHOLE_NAMESPACE
        if c["scope"] == "namespace"
        else ReadFilters(scope="own_user", user_id="u1", session_id=None)
    )
    await store.document_groups(ORG, NS, ch=ch)
    await store.retired_versions(ORG, NS, ch=ch)
    await store.chunk_models(ORG, NS, ch=ch)
    await store.chunk_health(ORG, NS, "fake-ngram-1024", ch=ch)
    await store.newest_documents(ORG, NS, limit=20, ch=ch)
    # The listing without the copies of a withheld source and of an unread namespace.
    await store.newest_documents(ORG, NS, limit=20, exclude=_WITHHELD.sql, ch=ch)
    await store.document_chunks(ORG, NS, ["docs/a.md"], "fake-ngram-1024", ch=ch)
    await store.document_retired_versions(ORG, NS, ["docs/a.md"], ch=ch)
    await store.longer_document_uris(ORG, NS, ["docs/a.md"], ch=ch)
    await store.extraction_health(ORG, NS, ch=ch)
    await store.ingestion_health(ORG, NS, lease_s=120.0, ch=ch)
    await store.source_jobs(ORG, NS, ["docs/a.md"], lease_s=120.0, ch=ch)
    await store.sources_without_document(ORG, NS, limit=20, lease_s=120.0, ch=ch)
    await decisions_by_document(ORG, NS, ["docs/a.md"], scope=scope, ch=ch)
    # The per-format reads namespace.tune's extractor drafts make.
    await store.format_unavailable_sources(ORG, NS, lease_s=120.0, ch=ch)
    await store.extraction_by_format(ORG, NS, ch=ch)


async def _tune_document_reads(ch: RecordingCH, c: dict[str, Any]) -> None:
    """The document reads behind `namespace.tune`'s chunking draft."""
    from server.knowledge.app.tune import MAX_DOCUMENT_CHARS, MAX_SAMPLE_CHARS
    from server.knowledge.store import tune as store

    await store.sample_documents(
        ORG, NS, limit=50, max_chars=MAX_DOCUMENT_CHARS, total_chars=MAX_SAMPLE_CHARS, ch=ch
    )
    await store.document_writers(ORG, NS, limit=20, ch=ch)


async def _tune_reads(ch: RecordingCH, c: dict[str, Any]) -> None:
    """Every read `namespace.tune` makes of the namespace's rows, under the whole
    namespace or a narrowed scope."""
    from server.identity.domain.read_scope import WHOLE_NAMESPACE, ReadFilters
    from server.identity.store import namespace_tune as store

    scope = (
        WHOLE_NAMESPACE
        if c["scope"] == "namespace"
        else ReadFilters(scope="own_user", user_id="u1", session_id=None)
    )
    await store.writing_agents(ORG, NS, scope=scope, limit=20, ch=ch)
    await store.key_prefixes(
        ORG, NS, scope=scope, min_rows=5, name_pattern="^[a-z]+$", limit=500, ch=ch
    )
    await store.plain_tags(
        ORG, NS, scope=scope, min_rows=5, name_pattern="^[a-z]+$", limit=500, ch=ch
    )
    await store.tag_spellings(ORG, NS, ["billing"], scope=scope, ch=ch)
    await store.extraction_writers(ORG, NS, scope=scope, limit=20, ch=ch)
    await store.written_by_extraction(ORG, NS, [("a", "-", "-", "k1")], scope=scope, ch=ch)
    await store.tagged_rows(ORG, NS, "billing", scope=scope, limit=5, ch=ch)
    await store.tagged_in_other_categories(ORG, NS, "billing", scope=scope, ch=ch)


async def _facts_source_status(ch: RecordingCH, c: dict[str, Any]) -> None:
    from server.memory.api.models_facts import FactsListInput
    from server.memory.app.facts import _source_statuses_for

    await _source_statuses_for(
        ch,
        FactsListInput(org=ORG, namespace=NS),
        {("user", "uses", "clickhouse"): ["k1", "k2"]},
    )


async def _facts_pair_support(
    ch: RecordingCH, c: dict[str, Any], *, windowed: bool = False
) -> None:
    """A hop of `facts.traverse` and a frontier of `facts.path` over co-occurrence pairs
    in a namespace the relink pass has gone past: each pair is tested against the rows
    its links name by their sort key, now and at a past time, under each ranking of a
    hop."""
    from server.memory.store.fact_graph import (
        _edge_set_sql,
        _path_frontier_sql,
        _traverse_hop_sql,
    )

    now = "AND (valid_to IS NULL OR valid_to >= now())"
    then = (
        "AND (valid_from IS NULL OR valid_from <= {as_of:DateTime})"
        " AND (valid_to IS NULL OR valid_to >= {as_of:DateTime})"
    )
    params = {"org": ORG, "ns": NS, "top_k_per_hop": 5, "min_co": 1, "frontier": ["alice"]}
    for validity, past in ((now, False), (then, True)):
        at = {**params, "as_of": _dt.datetime(2026, 1, 1)} if past else params
        for rank_by in ("co_occur", "specificity"):
            hop = _traverse_hop_sql(
                typed=False,
                relation_predicate="",
                validity_predicate=validity,
                rank_by=rank_by,
                supported=True,
                past=past,
                windowed=windowed,
            )
            await ch.query_all(hop, params={**at, "visited": ["alice"]})
        edges = _edge_set_sql(
            typed=False, relation_predicate="", validity_predicate=validity, open_ended=past
        )
        frontier = _path_frontier_sql(edges, supported=True, past=past, windowed=windowed)
        await ch.query_all(frontier, params=at)


async def _facts_pair_support_windowed(ch: RecordingCH, c: dict[str, Any]) -> None:
    """The same hop and frontier as a walk and a path send them first: only each
    parent's first pairs in rank order are tested, and a row says when that may not be
    the answer of the statements above."""
    await _facts_pair_support(ch, c, windowed=True)


async def _facts_relation_support(ch: RecordingCH, c: dict[str, Any]) -> None:
    """`facts.list`, `facts.related` and a labeled hop of `facts.traverse` in a namespace
    the relink pass has gone past: each relation is tested against the rows its links
    name, now and at a past time, with every candidate tested and with a window."""
    from server.memory.store import fact_relations
    from server.memory.store.fact_graph import _traverse_hop_sql

    params = {"org": ORG, "ns": NS, "lim": 51, "ent": ["alice"], "subj": ["alice"]}
    hop = {"top_k_per_hop": 5, "min_co": 1, "frontier": ["alice"], "visited": ["alice"]}
    for past in (False, True):
        at = {**params, "as_of": _dt.datetime(2026, 1, 1)} if past else params
        interval = fact_relations.interval_sql(past=past)
        where = ["org = {org:String}", "namespace = {ns:String}", interval]
        page = {"having": "", "sort_by": "co_occur", "past": past}
        for named in (False, True):
            names = [*where, "subject IN {subj:Array(String)}"] if named else where
            for sql in fact_relations.list_statements(names, **page, named=named):
                await ch.query_all(sql, params=at)
        for sql in fact_relations.related_statements(past=past):
            await ch.query_all(sql, params=at)
        for rank_by, windowed in (("co_occur", False), ("co_occur", True), ("cosine", True)):
            walked = _traverse_hop_sql(
                typed=True,
                relation_predicate="",
                validity_predicate=f"AND {interval}",
                rank_by=rank_by,
                supported=True,
                past=past,
                windowed=windowed,
            )
            await ch.query_all(walked, params={**at, **hop})


async def _graph_readers_support(ch: RecordingCH, c: dict[str, Any]) -> None:
    """The readers of the graph beside the `facts` operations in a namespace the relink
    pass has gone past: the expansion hop of a search now and at the query's date, its
    triple match, the entities a summary and an outline verify, the pairs of the
    communities pass, the export and the memories a backlink lists."""
    from server.memory.store import graph_reads

    params = {"org": ORG, "ns": NS}
    hop = {
        "org": ORG,
        "ns_scope": [NS],
        "tested": [NS],
        "seeds": ["alice"],
        "exclude": ["alice"],
        "min_co": 1,
        "lim": 20,
    }
    for past in (False, True):
        expansion = graph_reads.expansion_hop_sql("", supported=True, past=past)
        await ch.query_all(expansion, params={**hop, "qd": "2026-01-01" if past else ""})
    stated = ["relation IN {rels0:Array(String)}", "subject = {sub0:String}"]
    match = graph_reads.triple_match_sql([stated], max_keys=50, supported=True)
    await ch.query_all(match, params={**params, "rels0": ["works_at"], "sub0": "alice"})
    walked = {"frontier": ["alice"], "visited": [], "top_k_per_hop": 1, "min_co": 1}
    for named in graph_reads.named_statements():
        await ch.query_all(named, params={**params, **walked})
    pairs = graph_reads.community_pairs_sql(supported=True)
    await ch.query_all(pairs, params={**params, "min_co": 1, "lim": 100})
    # the count of the pairs that read held, asked when it returns no row
    counted = graph_reads.community_pairs_sql(counted=True)
    await ch.query_all(counted, params={**params, "min_co": 1, "lim": 100})
    await ch.query_all(graph_reads.export_pairs_sql(live_only=True, supported=True), params=params)
    await ch.query_all(
        graph_reads.export_relations_sql(live_only=True, supported=True), params=params
    )
    sharing = graph_reads.sharing_memories_sql(supported=True)
    await ch.query_all(sharing, params={**params, "k": "k1", "lim": 20})


async def _live_triple_holders(ch: RecordingCH, c: dict[str, Any]) -> None:
    """The row links of a triple joined to the live rows they name, each with the
    sort key a link carried to the row's current value is written with."""
    from server.memory.app import graph_holders

    await graph_holders.live_holders(ORG, NS, [("alice", "know", "bob")], ch=ch, rows=[_UUID])


async def _single_valued_settle_reads(ch: RecordingCH, c: dict[str, Any]) -> None:
    """The reads of a settle after a row stops holding its facts: the facts the rows
    link, by the link table's sort key, and every observation of their relations."""
    from server.memory.store import graph_settle

    await graph_settle.linked_facts(ORG, NS, [_UUID], ch=ch)
    await graph_settle.relation_rows(ORG, NS, [("alice", "lives_in")], ch=ch)


async def _restored_pair_link_rows(ch: RecordingCH, c: dict[str, Any]) -> None:
    """The rows a drop of pair links reads after its DELETE, with the sort key the
    links it writes back name each row by."""
    from server.memory.app import edge_links

    scope = types.SimpleNamespace(org=ORG, namespace=NS)
    await edge_links._restore_kept_links(
        scope, [(_UUID, "0" * 64, "alice", "bob")], set(), [], ch=ch
    )


async def _rows_along_retirements(ch: RecordingCH, c: dict[str, Any]) -> None:
    """The rows a follow reads along a chain of retirements, with the sort key a
    successor's link names its winner by."""
    from server.memory.app import triple_follow

    scope = types.SimpleNamespace(org=ORG, namespace=NS)
    await triple_follow._rows_along_chains(scope, [_UUID], ch=ch)


async def _curator_reads(ch: RecordingCH, c: dict[str, Any]) -> None:
    """The statements of `server.memory.store.curator`. The status read of the harmed ids,
    the stale code links and the citation read are statements of other modules."""
    from server.memory.store import curator as store
    from server.memory.store import worklist

    await store.proposal_queue(ORG, NS, ch=ch)
    await store.proposals_filed(ORG, NS, ch=ch)
    await store.proposal_decisions(ORG, NS, ch=ch)
    # The decisions people made on the proposals a stored opinion names.
    await store.decisions_by_people(ORG, NS, [_UUID], since_s=0, limit=5000, ch=ch)
    await store.harmed(ORG, NS, limit=20, ch=ch)
    await store.failed_keys(ORG, NS, limit=20, ch=ch)
    await store.rows_by_key(ORG, NS, ["k1"], statuses=("active",), limit=20, ch=ch)
    # The rows at the identities the namespace's open problem reports name.
    await store.rows_by_identity(ORG, NS, [("a", "-", "-", "k1")], statuses=("active",), ch=ch)
    await store.rows_tagged(ORG, NS, "source-changed", statuses=("active",), limit=20, ch=ch)
    pin = "00000000-0000-0000-0000-000000000001"
    await store.pinned_rows(ORG, NS, statuses=("active",), limit=20, ch=ch)
    await store.shown_chars(ORG, NS, [{"id": pin, "version": 1}], ch=ch)
    await store.citing_rows(ORG, NS, statuses=("active",), limit=20, ch=ch)
    await store.cited_evidence(ORG, NS, [{"id": pin, "version": 1}], ch=ch)
    # The worklist's ranking with the facts whose cited document changed among its kinds.
    await worklist.ranked(ORG, NS, _DT.date(), 20, scope=WHOLE_NAMESPACE, evidence_ids=[pin], ch=ch)
    await store.served_days(ORG, NS, window_days=7, min_days=3, limit=20, ch=ch)
    await store.served_days_of(ORG, NS, [pin], window_days=7, ch=ch)
    await store.unpinned_ids(ORG, NS, [pin], statuses=("active",), ch=ch)
    await store.usage_labelled(ORG, NS, ch=ch)
    await store.used_since(ORG, NS, [pin], days=30, ch=ch)
    # The scheduled pass's selection and its read of one namespace's mode.
    await store.opted_in(limit=20, refused=["x"], ch=ch)
    await store.pass_mode(ORG, NS, ch=ch)
    # The model step's reads: the proposals a model may be sent, then their cut text.
    await store.opinion_rows(ORG, NS, limit=20, ch=ch)
    # A request's read of the proposals it names.
    await store.opinion_rows(ORG, NS, limit=1, ids=[pin], ch=ch)
    await store.opinion_texts(ORG, NS, [{"id": pin, "version": 1}], chars=2000, ch=ch)
    # The plan of `curator.opinions_request`: the pending proposals among the ids named.
    await store.chosen_rows(ORG, NS, [pin], ch=ch)


async def _decision_sources(ch: RecordingCH, c: dict[str, Any]) -> None:
    """The statements of the lineage edge store (`server.memory.store.decision_sources`),
    the document head read the lineage takes (`documents.head_facts`) and the head's
    labels a decision's quote links from (`documents.head_labels`)."""
    from server.knowledge.store import documents
    from server.memory.domain.lineage import LineageEdge
    from server.memory.store import decision_sources as store

    key = (NS, "loom-decisions", "-", "-", "k1")
    edge = LineageEdge(
        org=ORG,
        key=key,
        doc_namespace=NS,
        source_uri="a.md",
        memory_id=_UUID,
        section="Intro",
        doc_revision=1,
        origin="document",
        item_type="other_document",
        item_time=None,
        quotes=(),
        outcome_quote_sha256="",
        check_flags=(),
        state="live",
        cause="",
        kept_by="",
        pass_id="p",
        version=5,
    )
    await store.write_edges([edge], ch=ch)
    await store.edges_of_decisions(ORG, [key], ch=ch)
    await store.edges_of_documents(ORG, NS, ["a.md"], namespace=NS, ch=ch)
    await store.edges_of_documents(ORG, NS, ["a.md"], ch=ch)
    await store.set_edge_state([edge], state="retired", cause="deleted", ch=ch)
    await store.set_edge_state(
        [edge], state="kept", kept_by="pinned", judged_version=3, scrub_text=True, ch=ch
    )
    await store.set_edge_state([edge], state="deleted", cause="retention", ch=ch)
    await store.set_edge_state([edge], state="deleted", cause="erasure", ch=ch)
    await store.rewrite_edges([(edge, 5)], ch=ch)
    await store.drop_edges(ORG, [edge], ch=ch)
    await store.kept_ids(ORG, [_UUID], ch=ch)
    await store.kept_edges(ORG, NS, 20, ch=ch)
    await store.edge_namespaces(refused=["x"], ch=ch)
    await store.extractor_namespaces(refused=["x"], ch=ch)
    await store.unbacked_keys(ORG, NS, 500, after="k0", ch=ch)
    await store.unbacked_keys(ORG, NS, 500, doc=(NS, "a.md"), ch=ch)
    await store.unbacked_keys(ORG, NS, 100, doc=(NS, "pr:github.com/a/b#7"), exact=True, ch=ch)
    await store.content_authors(ORG, NS, [("k1", "a" * 64)], ch=ch)
    await store.document_fingerprints(ORG, [NS, "docs"], ch=ch)
    await store.candidates(ORG, NS, [NS], 2001, rotation=7, ch=ch)
    await store.cascade_counts(ORG, NS, ch=ch)
    await store.cascade_counts(ORG, NS, source_name="drive", ch=ch)
    await store.source_decisions(ORG, NS, "drive", ch=ch)
    await store.orphans(ORG, ch=ch)
    await store.last_versions(ORG, NS, ["k1"], ch=ch)
    await documents.head_facts(ORG, NS, ["a.md"], ch=ch)
    await documents.head_labels(ORG, NS, ["a.md"], ch=ch)


async def _decision_reviews(ch: RecordingCH, c: dict[str, Any]) -> None:
    """The statements of the review record store (`server.memory.store.decision_reviews`):
    a decision's records, the upgrade backfill's candidates and namespaces, the reconcile
    leg's keyset pages and its stored state, the deletes of a purge and of an upgrade
    record an erasure reached; then the versions a correction's texts are read from."""
    from server.memory.store import decision_reviews as store
    from server.memory.store import history
    from server.memory.store.rows import Identity

    await store.records_of(ORG, [(NS, _UUID)], ch=ch)
    await store.attested_without_records(ORG, NS, limit=500, ch=ch)
    await store.namespaces_with_attested_decisions(ORG, ch=ch)
    since = _dt.datetime(2026, 1, 2, 3, 4, 5)
    await store.reviewed_since(ORG, since, after=None, limit=500, ch=ch)
    await store.reviewed_since(ORG, since, after=(NS, _UUID), limit=500, ch=ch)
    await store.reviewed_orgs(refused=["x"], ch=ch)
    await store.delete_by_review_ids(ORG, NS, _UUID, ["r1"], ch=ch)
    await store.delete_by_memory_ids(ORG, NS, [_UUID], ch=ch)
    await store.leg_state(ORG, ch=ch)
    identity = Identity(org=ORG, namespace=NS, agent=AGENT, user_id="-", session_id="-")
    await history.versions_by_hashes(identity, "k1", ["a" * 64, "b" * 64], ch=ch)


async def _deleted_documents(ch: RecordingCH, c: dict[str, Any]) -> None:
    """The reads of a page of deleted documents (`knowledge.list deleted_only`): the
    page, with and without a cursor and prefixes, then the removal events of its
    addresses and the retirement rows of its sources."""
    from server.knowledge.store import deletions, documents

    since = _dt.datetime(2026, 1, 1)
    await documents.list_deleted(ORG, NS, window_start=since, before=None, limit=51, ch=ch)
    await documents.list_deleted(
        ORG,
        NS,
        window_start=since,
        before=(_dt.datetime(2026, 2, 1), "b.md"),
        uri_prefixes=["notes/", "specs/"],
        limit=51,
        ch=ch,
    )
    await deletions.removal_events(ORG, NS, ["a.md", "b.md"], since, ch=ch)
    await deletions.retirements(
        ORG, NS, ["drive"], since=since, until=_dt.datetime(2026, 2, 1), ch=ch
    )


async def _report_reads(ch: RecordingCH, c: dict[str, Any]) -> None:
    """A namespace's open reports: the count by kind, then the targets they are about;
    then what the reports on one of the namespace's own items state; then the open
    requests on a dispute's claims, for a maintainer and for one reporter."""
    from server.knowledge.store import reports as store

    await store.open_counts(ORG, NS, ch=ch)
    await store.open_on_targets(ORG, NS, 20, ch=ch)
    await store.item_report_refs(ORG, NS, "memory", "k1", limit=501, ch=ch)
    claims = [("k1", "a" * 64), ("k2", "b" * 64)]
    await store.open_on_memory_claims(ORG, NS, claims, reporter=None, per_claim=21, ch=ch)
    await store.open_on_memory_claims(ORG, NS, claims, reporter="alice", per_claim=21, ch=ch)


async def _discussion_turn_reads(ch: RecordingCH, c: dict[str, Any]) -> None:
    """The turn-map reads by key: the maps of several revisions with their turns and with
    the header columns only (`knowledge.get` without include_turns), a search page's 50
    cited revisions across namespaces, then whether any version of a map is stored at one
    key (`knowledge.move`'s whole-copy branch), then the newest map's item columns of each
    document a decision's quote cites."""
    from server.knowledge.store import discussion_turns as store

    keys = [(NS, "doc://a", 3), (NS, "doc://b", 1)]
    await store.turn_maps_many(ORG, keys, ch=ch)
    page = [(f"{NS}-{i % 3}", f"doc://{i}", i + 1) for i in range(50)]
    await store.turn_maps_many(ORG, page, ch=ch)
    await store.turn_maps_many(ORG, keys, with_turns=False, ch=ch)
    await store.has_turn_map(ORG, NS, "doc://a", 3, ch=ch)
    await store.item_rows(ORG, NS, ["doc://a", "doc://b"], ch=ch)


async def _waiting_corrections(ch: RecordingCH, c: dict[str, Any]) -> None:
    """The worklist's corrections that stopped or whose plan waits: the namespace's, as
    an admin lists them, then one opener's."""
    from server.knowledge.store import corrections as store

    await store.waiting_corrections(ORG, NS, opened_by=None, limit=20, ch=ch)
    await store.waiting_corrections(ORG, NS, opened_by="human:alice", limit=20, ch=ch)


async def _report_corrections(ch: RecordingCH, c: dict[str, Any]) -> None:
    """`curator.status`'s read of the newest correction on each report it lists."""
    from server.knowledge.store import corrections as store

    await store.newest_by_reports(ORG, NS, ["7f3c2a9e5b1d4c60", "2b8e6d1f0a4c7359"], ch=ch)


async def _legal_holds(ch: RecordingCH, c: dict[str, Any]) -> None:
    """Every statement of `server.knowledge.store.legal_holds`: a namespace's active holds
    (and those of several namespaces), their count and the namespaces holding one, a page
    of holds (named namespaces, then every namespace the org-wide view reads), one hold
    and the highest number, the holds an erasure marks; the head reads coverage makes (in memory and for a stored page), the
    let-go set of a release, a hold's documents (all, those waiting, those a removal lets
    go), the held documents per source tag and the namespace's own retention; what a
    release lets run (its groups, their addresses, those another hold keeps), the waiting
    deletions per hold and per document, a source's held documents, and the release leg's
    reads of hold versions and its delete of a scrubbed hold's older versions."""
    from server.knowledge.store import legal_holds as store

    other = "n2"
    pairs = [(NS, 7), (other, 9)]
    await store.active_rows(ORG, NS, ch=ch)
    await store.active_rows_in(ORG, [NS, other], ch=ch)
    await store.active_count(ORG, NS, ch=ch)
    await store.active_namespaces(ORG, None, ch=ch)
    await store.active_namespaces(ORG, [NS, other], ch=ch)
    page = {"include_released": True, "after": (NS, 7), "limit": 50, "ch": ch}
    await store.rows_page(ORG, [NS, other], **page)
    visible = (
        " AND namespace NOT IN {ns_hidden:Array(String)}",
        {"ns_hidden": ["restricted"]},
    )
    await store.rows_page(ORG, None, visible=visible, **page)
    await store.row(ORG, NS, 7, ch=ch)
    await store.last_number(ORG, NS, ch=ch)
    await store.marked_candidates(ORG, NS, _DT, ch=ch)
    await store.source_tags_of(ORG, NS, ["kb://a.md", "kb://b.md"], ch=ch)
    await store.source_combos(ORG, NS, ["weekly", "standup"], ch=ch)
    await store.document_rows(ORG, [NS, other], ch=ch)
    await store.page_source_combos(ORG, pairs, ch=ch)
    await store.page_document_presence(ORG, pairs, ch=ch)
    await store.let_go(ORG, NS, 7, ["0" * 64], ch=ch)
    await store.documents_page(ORG, NS, 7, after="kb://a.md", limit=101, ch=ch)
    gone = ["0" * 64]
    await store.documents_page(ORG, NS, 7, after="", limit=101, waiting_only=True, ch=ch)
    await store.documents_page(ORG, NS, 7, after="", limit=101, gone=gone, ch=ch)
    await store.documents_page(ORG, NS, 7, after="", limit=101, waiting_only=True, gone=gone, ch=ch)
    await store.on_hold_by_source(ORG, [NS, other], ch=ch)
    await store.namespace_retention_days(ORG, NS, ch=ch)
    await store.would_run_counts(ORG, NS, 7, gone, ch=ch)
    groups = [("weekly", "store_retired"), ("", "retention")]
    await store.would_run_addresses(ORG, NS, 7, gone, groups, limit=1000, ch=ch)
    await store.still_held_addresses(ORG, NS, 7, gone, limit=1000, ch=ch)
    await store.deferred_counts(ORG, [NS, other], ch=ch)
    await store.deferred_on_document_targets(ORG, [NS, other], ch=ch)
    await store.deferred_causes(ORG, NS, ["0" * 64], ch=ch)
    await store.held_count_of_source(ORG, NS, "weekly", ch=ch)
    await store.holds_versions([(ORG, NS), (ORG, other)], ch=ch)
    await store.scrubbed_with_older(100, ch=ch)
    await store.delete_older_versions(ORG, NS, {7: 1_900_000_000 * 10**9}, ch=ch)


async def _copy_rules(ch: RecordingCH, c: dict[str, Any]) -> None:
    """The reads of `server.memory.store.copy_rules`: a rule by its id, the live count the
    cap reads and the list; the schedule worker's read of the rules that are due; then an
    evaluation's three reads, the source memories a rule selects (one condition, then all
    eight, then under a narrowed scope, then with `served_to`, then with `served_to`
    and a key prefix), the readers of the candidates' keys and content hashes that a
    `served_to` rule reads from the receipts, the destination's rows at their keys and
    the copies the rule's runs proposed."""
    from server.memory.domain.copy_rules import CopyRuleConditions
    from server.memory.store import copy_rules as store
    from server.memory.store import receipt_reads
    from server.memory.store.reads import rows_at_keys

    await store.find(ORG, NS, "runbooks", ch=ch)
    await store.live_count(ORG, NS, ch=ch)
    await store.list_live(ORG, NS, 100, ch=ch)
    await store.due(_DT, 51, refused=["held"], ch=ch)
    every = {
        "memory_type": "semantic",
        "key_prefix": "runbook/",
        "tags_all": ["runbook"],
        "tags_any": ["oncall"],
        "pinned": True,
        "verified": True,
        "updated_within_days": 30,
        "agent": AGENT,
    }
    own_user = ReadFilters(scope="own_user", user_id="u1", session_id=None)
    served = {"readers": 3, "within_days": 30}
    for conditions, scope in (
        ({"pinned": True}, WHOLE_NAMESPACE),
        (every, WHOLE_NAMESPACE),
        (every, own_user),
        ({"pinned": True, "served_to": served}, WHOLE_NAMESPACE),
        ({"key_prefix": "runbook/", "served_to": served}, WHOLE_NAMESPACE),
    ):
        await store.candidates(
            ORG,
            NS,
            CopyRuleConditions.model_validate(conditions),
            now=_DT,
            scope=scope,
            limit=1001,
            ch=ch,
        )
    pairs = [("k1", "a" * 64), ("k2", "b" * 64)]
    await receipt_reads.readers_by_key(ORG, NS, pairs, since=_DT, ch=ch)
    await rows_at_keys(ORG, "n2", ["k1", "k2"], ch=ch)
    source_id = "00000000-0000-4000-8000-000000000001"
    await store.copies(ORG, "n2", "runbooks", NS, [source_id], listed=100, ch=ch)


async def _copy_rule_runs(ch: RecordingCH, c: dict[str, Any]) -> None:
    """The reads of `server.memory.store.copy_rule_runs`: one rule's last unattended run,
    and the runs of the rule ids one list answers."""
    from server.memory.store import copy_rule_runs as store

    await store.find(ORG, NS, "runbooks", ch=ch)
    await store.for_namespace(ORG, NS, ["runbooks", "notes"], ch=ch)


# The handlers whose org-wide reads `resolve_org_scope` scopes: an org admin's
# `*` claim renders the whole-org branch, the corpus's listed claim the member one.
_ORG_ROLLUPS = frozenset({"cost", "learnings", "audit", "agents"})


async def _proposals(ch: RecordingCH, c: dict[str, Any]) -> None:
    """The reads behind `memory.proposals`: the count, the locate in either order, from
    the start of the queue and from a cursor's position, and the preview fetch, with and
    without the prefix, tags and keys, under the whole namespace or a narrowed scope, and
    the keys that hold a page's hashes. The handlers case fills
    `count_only` and its stub locates no row, which leaves the filtered locate, the fetch
    and the comparison undriven. Then the history that gives each key the floor of its
    graded counts and the counts read with it, and the reads of the
    sources a page states: the live threads, the kinds of the review candidates and the
    sessions that hold a run. Last, the reads of capture review: the counts of a `mine`
    listing and a writer's queue of waiting captures, which the expiry pass reads."""
    from server.knowledge.store import conversations
    from server.memory.app import proposals
    from server.memory.store import learnings
    from server.memory.store import proposals as store
    from server.tasks.store import runs

    scope = (
        WHOLE_NAMESPACE
        if c["scope"] == "namespace"
        else ReadFilters(scope="own_session", user_id="u1", session_id="s1")
    )
    prefix, tags, keys = ("k", ["billing"], ["k1", "k2"]) if c["filters"] else ("", [], [])
    await store.count_pending(ch, ORG, NS, prefix=prefix, tags=tags, keys=keys, scope=scope)
    await store.locate_pending(
        ch,
        ORG,
        NS,
        prefix=prefix,
        tags=tags,
        keys=keys,
        scope=scope,
        cap=2000,
        oldest_first=c["order"] == "oldest",
        after=(_DT.replace(tzinfo=None), _UUID) if c["cursor"] else None,
    )
    await store.fetch_previews(ch, ORG, NS, [(_UUID, 1)], scope)
    await store.same_text(ch, ORG, NS, ["ab" * 32], scope)
    await store.text_floors(ch, ORG, NS, [(AGENT, "-", "-", "k1", "ab" * 32)])
    await proposals.graded_counts(ch, ORG, NS, ["k1", "k2"], scope, floors={"k1": 1})
    await conversations.live_threads(ORG, NS, ["t1", "t2"], reach=mine_only(NS), ch=ch)
    await learnings.candidate_kinds(ORG, NS, [_UUID], ch=ch)
    await runs.sessions_with_runs(ch, ORG, NS, ["s1", "s2"])
    await store.count_captures(
        ch,
        ORG,
        NS,
        prefix=prefix,
        tags=tags,
        keys=keys,
        scope=scope,
        captures_of=AGENT,
        expiring_before=1_700_000_000,
    )
    await store.count_deleted_captures(
        ch, ORG, NS, scope=scope, captures_of=AGENT, since=1_700_000_000
    )
    await store.capture_queue(ch, ORG, NS, AGENT, limit=90)


async def _memory_evidence_turns(ch: RecordingCH, c: dict[str, Any]) -> None:
    """The evidence rows `memory.evidence` reads with the thread and turn each names, then,
    under the whole namespace, the caller's session reach and the live turns of those
    threads in it."""
    from server.memory.api.models_lifecycle import MemoryEvidenceInput
    from server.memory.app import evidence_turns

    scope = (
        WHOLE_NAMESPACE
        if c["scope"] == "namespace"
        else ReadFilters(scope="own_session", user_id="u1", session_id="s1")
    )
    inp = MemoryEvidenceInput(org=ORG, namespace=NS, agent=AGENT, memory_key="k1")
    await evidence_turns.evidence_rows(ch, inp, [_UUID], scope)


_EVIDENCE_TURN_ROWS = rows_by_substring(
    {
        "FROM loom.memory_evidence": [
            {"eid": _UUID, "role": "user", "content": "x", "ev_session": "t1", "turn_id": "m1"}
        ],
    }
)


async def _definition_draft_reads(ch: RecordingCH, c: dict[str, Any]) -> None:
    from server.knowledge.store import gaps, query_history
    from server.memory.store import learnings

    await gaps.gap_for_draft(ORG, NS, "gap")
    await gaps.draft_queries(ORG, NS, ["revenue"], 3)
    # The drafts section of `curator.status`: the questions still kept, then the
    # drafts that wait, all of them and those a call names.
    await gaps.gap_heads(ORG, NS, ["gap"])
    await learnings.pending_curator_drafts(ORG, NS, limit=20, ch=ch)
    await learnings.pending_curator_drafts(ORG, NS, limit=20, candidate_ids=[_UUID], ch=ch)
    # The drafts decided in the last 30 days, in counts.
    await learnings.curator_draft_decisions(ORG, NS, ch=ch)
    # The worklist's drafts that wait: their count, then the oldest of them without text.
    await learnings.open_curator_drafts(ORG, NS, limit=20, ch=ch)
    await learnings.open_curator_draft_rows(ORG, NS, limit=20, ch=ch)
    await query_history.find(ORG, NS, "metrics", ch=ch)
    await query_history.list_sources(ORG, NS, 10, ch=ch)
    await query_history.active_after(_UUID, 10, refused=["held"], ch=ch)
    await learnings.list_by_status(
        ORG, NS, "pending", exclude_source_kinds=("query_history",), ch=ch
    )
    await learnings.private_candidate_namespaces("org = {org:String}", {"org": ORG})
    await learnings.quality_by_namespace("org = {org:String}", {"org": ORG}, [])
    await learnings.private_candidates_after(ORG, NS, "")
    await learnings.scrub_private_candidate(ORG, NS, _UUID)
    await learnings.delete_candidate_through(ORG, NS, _UUID, 1)


async def _curator_question_reads(ch: RecordingCH, c: dict[str, Any]) -> None:
    """What the curator's question walk reads beside the gap draft's statements: the
    latest gap build, whether the namespace holds a shared document, and the three
    search legs over the chunks written for no one user."""
    from server.knowledge.app.search import (
        HybridSearchQuery,
        hybrid_search,
        keys_search,
        lexical_search,
    )
    from server.knowledge.store import documents, gaps

    await gaps.latest_gaps(ORG, NS, limit=20, ch=ch)
    await gaps.namespaces_to_build(7, 10, refused=["held"], min_askers=3, ch=ch)
    await gaps.namespaces_to_build(7, 10, refused=["held"], min_askers=3, last=["off"], ch=ch)
    await documents.shared_document_exists(ORG, NS, ch=ch)
    query = HybridSearchQuery(
        org=ORG,
        namespaces=(NS,),
        embedding_model=MODEL,
        query_vec=SMALL_VEC,
        top_k=4,
        tokens=["refund"],
        idfs=[1.0],
        avgdl=10.0,
        keys=["refund"],
        shared_only=True,
    )
    await hybrid_search(query, ch=ch)
    await lexical_search(query, ch=ch)
    await keys_search(query, ch=ch)


async def _dated_search_legs(ch: RecordingCH, c: dict[str, Any]) -> None:
    """The three legs of a knowledge.search narrowed by every tag, by the time Loom
    wrote the chunk and by the document's date."""
    from server.knowledge.app.search import (
        HybridSearchQuery,
        hybrid_search,
        keys_search,
        lexical_search,
    )

    at = _DT.replace(tzinfo=None)
    query = HybridSearchQuery(
        org=ORG,
        namespaces=(NS,),
        embedding_model=MODEL,
        query_vec=SMALL_VEC,
        top_k=4,
        tags=["team"],
        tags_every=True,
        since_seconds=3600,
        dated=DateRange(at, at),
        tokens=["refund"],
        idfs=[1.0],
        avgdl=10.0,
        keys=["refund"],
    )
    await hybrid_search(query, ch=ch)
    await lexical_search(query, ch=ch)
    await keys_search(query, ch=ch)


async def _postings_leg(ch: RecordingCH, c: dict[str, Any]) -> None:
    """The lexical leg's statements over a namespace's postings: the read of the
    statistics with the counts the leg compares, the ranking and its next window, the
    key read and the statement that orders one tie group. `filtered` adds the key set
    of the request's filters to the ranking."""
    from server.knowledge.app import bm25 as knowledge_bm25
    from server.knowledge.app.search import HybridSearchQuery, _common_where
    from server.knowledge.store import chunk_terms

    at = _DT.replace(tzinfo=None)
    filters: dict[str, Any] = (
        {"tags": ["team"], "tags_every": True, "since_seconds": 3600, "dated": DateRange(at, at)}
        if c["filtered"]
        else {}
    )
    tokens = ["refund", "policy"]
    query = HybridSearchQuery(
        org=ORG,
        namespaces=(NS,),
        embedding_model=MODEL,
        query_vec=SMALL_VEC,
        top_k=4,
        tokens=tokens,
        idfs=[1.0, 2.0],
        avgdl=10.0,
        shared_only=c["shared_only"],
        **filters,
    )
    where, common = _common_where(query)
    params = common | chunk_terms.token_params(tokens) | {"idfs": [1.0, 2.0], "avgdl": 10.0}
    scope: dict[str, Any] = {
        "tokens": len(tokens),
        "shared_only": c["shared_only"],
        "key_set": where if c["filtered"] else (),
    }
    knowledge_bm25.reset_cache()
    await knowledge_bm25.corpus_stats(ch, org=ORG, namespaces=[NS], embedding_model=MODEL)
    await chunk_terms.ranked(ch, params, window=8, **scope)
    await chunk_terms.ranked(ch, params, window=16, after=(1, 2, 0), **scope)
    await chunk_terms.keys(ch, ORG, [NS], [(1, 0), (2, 3)])
    await chunk_terms.group_nearest(
        ch, where, params, tokens=len(tokens), bits=1, places=3, shared_only=c["shared_only"]
    )


# A source past the withhold bound in one namespace, and a namespace whose stamps could
# not be read.
_WITHHELD = copy_freshness.Withheld(
    frozenset({(NS, "11111111-1111-4111-8111-111111111111")}), frozenset({"n2"})
)


async def _withheld_search_legs(ch: RecordingCH, c: dict[str, Any]) -> None:
    """The legs of a knowledge.search over two namespaces, without the copies of a
    withheld source and of an unread namespace: the scan, the ranked lexical leg, the
    exact-key leg and the leg ordered by date."""
    from server.knowledge.app.search import (
        HybridSearchQuery,
        hybrid_search,
        keys_search,
        lexical_search,
        recent_page,
    )

    async def withheld(*_a: object, **_k: object) -> copy_freshness.Withheld:
        return _WITHHELD

    query = HybridSearchQuery(
        org=ORG,
        namespaces=(NS, "n2"),
        embedding_model=MODEL,
        query_vec=SMALL_VEC,
        top_k=4,
        tokens=["refund"],
        idfs=[1.0],
        avgdl=10.0,
        keys=["refund"],
    )
    before = copy_freshness.withheld
    copy_freshness.withheld = withheld  # type: ignore[assignment]
    try:
        await hybrid_search(query, ch=ch)
        await lexical_search(query, ch=ch)
        await keys_search(query, ch=ch)
        await recent_page(query, ch=ch)
    finally:
        copy_freshness.withheld = before


async def _recent_search_leg(ch: RecordingCH, c: dict[str, Any]) -> None:
    """The order statement of a knowledge.search ordered by date, bare and narrowed by
    every tag, by the time Loom wrote the chunk and by the document's date; on a later
    page, after its cursor's position, with the read of the documents answered before."""
    from server.knowledge.app.search import HybridSearchQuery, answered_before, recent_page

    at = _DT.replace(tzinfo=None)
    f = c["filtered"]
    query = HybridSearchQuery(
        org=ORG,
        namespaces=(NS,),
        embedding_model=MODEL,
        query_vec=[],
        top_k=15,
        tags=["team"] if f else [],
        tags_every=f,
        since_seconds=3600 if f else None,
        dated=DateRange(at, at) if f else None,
        tokens=["refund"],
        recent=True,
        after=(at, NS, "policies/refunds.md", 2) if c["paged"] else None,
    )
    await recent_page(query, ch=ch)
    if c["paged"]:
        await answered_before(query, [(NS, "policies/returns.md")], ch=ch)


def _ranked_lexical_rows(sql: str, params: dict[str, Any]) -> list[dict[str, Any]]:
    """The ranking's answer, for the lexical leg and for the exact-key leg: a full
    window of one score, so the leg also orders the tie group and reads the page's
    rows."""
    key = {"namespace": NS, "source_uri": "policies/refunds.md", "doc_version": 2}
    if "lexical_bits" in sql:
        return [
            {**key, "chunk_idx": i, "lexical": 1.0, "lexical_bits": 7}
            for i in range(params["window"])
        ]
    if "AS matched_n" in sql:
        return [{**key, "chunk_idx": i, "matched_n": 1} for i in range(params["window"])]
    if "{bits:UInt64}" in sql or "{matched_n:UInt32}" in sql:
        return [{**key, "chunk_idx": 0, "distance": 0.5}]
    return []


async def _ranked_lexical_leg(ch: RecordingCH, c: dict[str, Any]) -> None:
    """The three statements of knowledge.search's ranked lexical leg (the ranking, the
    one that orders a tie group at the page's cut and the row read at the page's keys),
    bare and narrowed by every tag, by the time Loom wrote the chunk and by the
    document's date. Then a fused search's reads at keys: which ranked keys the scope
    holds, the distances of hits that share a score, and the rows of the page's hits,
    one of them with the distance a tie gave it. Last, the same three statements of
    the exact-key leg."""
    import math
    from dataclasses import replace

    from server.knowledge.app import lexical_leg, search
    from server.knowledge.app.search import ChunkHit, HybridSearchQuery
    from server.knowledge.store import source_candidates

    at = _DT.replace(tzinfo=None)
    f = c["filtered"]
    query = HybridSearchQuery(
        org=ORG,
        namespaces=(NS,),
        embedding_model=MODEL,
        query_vec=SMALL_VEC,
        top_k=4,
        tags=["team"] if f else [],
        tags_every=f,
        since_seconds=3600 if f else None,
        dated=DateRange(at, at) if f else None,
        tokens=["refund"],
        idfs=[1.0],
        avgdl=10.0,
    )
    await lexical_leg.rank(query, ch=ch)
    hits = [
        ChunkHit(NS, "policies/refunds.md", i, "", [], math.inf, doc_version=2, unread=True)
        for i in range(2)
    ]
    where, params = await search._where(query, ch)
    held = {name: value for name, value in params.items() if name not in ("q", "top_k")}
    await source_candidates.chunks_at([search.key_of(hit) for hit in hits], "", where, held, ch=ch)
    await lexical_leg.distances(query, hits, ch=ch)
    await lexical_leg.read(query, [hits[0], replace(hits[1], distance=0.5)], ch=ch)
    await lexical_leg.keys_page(replace(query, keys=["refund"]), ch=ch)


async def _matched_search_legs(ch: RecordingCH, c: dict[str, Any]) -> None:
    """The legs of a knowledge.search that keeps the chunks holding every word of its
    query and a literal string: the scan, the exact-key leg, the three statements of
    the ranked lexical leg and the leg ordered by date. Then a search ordered by date
    whose query holds no word, which matches on the literal alone, on a later page with
    the read of the documents answered before."""
    from dataclasses import replace

    from server.knowledge.app import lexical_leg
    from server.knowledge.app.search import (
        HybridSearchQuery,
        answered_before,
        hybrid_search,
        keys_search,
        recent_page,
    )

    query = HybridSearchQuery(
        org=ORG,
        namespaces=(NS,),
        embedding_model=MODEL,
        query_vec=SMALL_VEC,
        top_k=4,
        every_token=["refund", "window"],
        contains="max-insert-threads",
        tokens=["refund", "window"],
        idfs=[1.0, 1.0],
        avgdl=10.0,
        keys=["refund"],
    )
    await hybrid_search(query, ch=ch)
    await keys_search(query, ch=ch)
    await lexical_leg.rank(query, ch=ch)
    await recent_page(replace(query, recent=True), ch=ch)
    at = _DT.replace(tzinfo=None)
    literal = HybridSearchQuery(
        org=ORG,
        namespaces=(NS,),
        embedding_model=MODEL,
        query_vec=[],
        top_k=15,
        contains="ERR_QUOTA_EXCEEDED",
        recent=True,
        after=(at, NS, "policies/refunds.md", 2),
    )
    await recent_page(literal, ch=ch)
    await answered_before(literal, [(NS, "policies/returns.md")], ch=ch)


async def _regression_suites(ch: RecordingCH, c: dict[str, Any]) -> None:
    """The reads of a namespace's regression suites (every head, one head, one revision)
    and the reads that say which origin runs still exist and who filed the origin
    reports."""
    from server.knowledge.store import reports, suites
    from server.tasks.store import runs

    await suites.heads(ORG, NS, ch=ch)
    await suites.head(ORG, NS, "billing", ch=ch)
    await suites.head(ORG, NS, "billing", 2, ch=ch)
    await runs.existing_run_ids(ch, ORG, [(NS, "run-1")])
    await reports.reporters(ORG, [(NS, "a" * 32)], ch=ch)


async def _suite_results(ch: RecordingCH, c: dict[str, Any]) -> None:
    """The reads behind a suite's results: the heads with their case ids (every suite,
    one suite) and the sets of one memory key under its suite. Then the reads behind a
    proposal listing's checks: what each suite covers, and the counts of the listed
    keys' sets."""
    from server.knowledge.store import suite_results, suites

    await suites.heads_with_ids(ORG, NS, ch=ch)
    await suites.heads_with_ids(ORG, NS, "billing", ch=ch)
    await suite_results.sets_for(
        ORG, NS, "billing/refunds", "billing", "a" * 64, 2, target_kind="memory", ch=ch
    )
    await suites.selections(ORG, NS, ch=ch)
    await suite_results.newest_counts(
        ORG, NS, ["billing/refunds", "billing/plans/pro"], target_kind="memory", ch=ch
    )


async def _suite_drafts(ch: RecordingCH, c: dict[str, Any]) -> None:
    """The reads of a suite's pending drafts: one suite's with their text (all of them,
    the ids a publish names), the count for every suite and for one, the suites that
    hold one with the oldest first, and the ids a dismissal names."""
    from server.knowledge.store import suite_drafts

    ids = ["draft-0123456789ab", "draft-ba9876543210"]
    await suite_drafts.pending(ORG, NS, "billing", ch=ch)
    await suite_drafts.pending(ORG, NS, "billing", ids, ch=ch)
    await suite_drafts.pending_counts(ORG, NS, ch=ch)
    await suite_drafts.pending_counts(ORG, NS, "billing", ch=ch)
    await suite_drafts.pending_suites(ORG, NS, limit=10, ch=ch)
    await suite_drafts.pending_ids(ORG, NS, "billing", ids, ch=ch)


async def _suite_copies(ch: RecordingCH, c: dict[str, Any]) -> None:
    """The reads of the boot's copy of a ClickHouse-only deployment's suite rows into
    Postgres: the namespaces that hold one, and a page of a namespace's rows."""
    from server.knowledge.store import suite_copies

    await suite_copies.namespaces(("", ""), ch=ch)
    await suite_copies.namespaces((ORG, NS), ch=ch)
    at = _dt.datetime(2026, 1, 1)
    after = {
        "loom.knowledge_suites": ("billing", 3),
        "loom.knowledge_suite_results": ("billing/refunds", "billing", at),
        "loom.knowledge_suite_drafts": ("billing", "draft-0123456789ab", at),
    }
    for table in suite_copies.TABLES:
        await suite_copies.page(table, ORG, NS, None, ch=ch)
        await suite_copies.page(table, ORG, NS, after[table], ch=ch)


def cases() -> list[Case]:
    out = [
        Case(
            f"handlers.{name.lstrip('_')}",
            module,
            _handler_drive(module),
            {
                "filled": (False,) if name in _FILL_INERT else (False, True),
                **({"claim": ("listed", "*")} if name in _ORG_ROLLUPS else {}),
            },
            rows=_memory_ops_rows if name == "_memory_ops" else _HANDLER_ROWS,
        )
        for name, module in HANDLER_MODULES
    ]
    out.append(
        Case(
            "handlers.instructions_plan",
            "server.memory.app.instructions_plan",
            _instructions_plan,
            {"named": (False, True)},
            rows=_INSTRUCTIONS_ROWS,
        )
    )
    out.append(
        Case(
            "handlers.conversation_threads",
            "server.knowledge.app.conversations",
            _conversation_threads,
            {"fields": (None, ["msg_count"], ["last_role"]), "agent": ("*", AGENT)},
            rows=_HANDLER_ROWS,
        )
    )
    out.append(
        Case(
            "handlers.category_guard",
            "server.identity.app.namespace_catalog",
            _category_guard,
            {},
            rows=_HANDLER_ROWS,
        )
    )
    out.append(
        Case(
            "memory_proposals",
            "server.memory.store.proposals",
            _proposals,
            {
                "filters": (False, True),
                "scope": ("namespace", "own_session"),
                "order": ("newest", "oldest"),
                "cursor": (False, True),
            },
        )
    )
    out.append(
        Case(
            "memory_evidence_turns",
            "server.memory.app.evidence_turns",
            _memory_evidence_turns,
            {"scope": ("namespace", "own_session")},
            rows=_EVIDENCE_TURN_ROWS,
        )
    )
    out.append(
        Case(
            "definition_draft_reads",
            "server.knowledge.store.query_history",
            _definition_draft_reads,
            {},
        )
    )
    out.append(
        Case(
            "curator_question_reads",
            "server.knowledge.store.documents",
            _curator_question_reads,
            {},
        )
    )
    out.append(
        Case("knowledge_search.dated_legs", "server.knowledge.app.search", _dated_search_legs, {})
    )
    out.append(
        Case(
            "knowledge_search.postings_leg",
            "server.knowledge.store.chunk_terms",
            _postings_leg,
            {"shared_only": (False, True), "filtered": (False, True)},
        )
    )
    out.append(
        Case(
            "knowledge_search.withheld_legs",
            "server.knowledge.app.search",
            _withheld_search_legs,
            {},
        )
    )
    out.append(
        Case(
            "knowledge_search.recent_leg",
            "server.knowledge.store.source_candidates",
            _recent_search_leg,
            {"filtered": (False, True), "paged": (False, True)},
        )
    )
    out.append(
        Case(
            "knowledge_search.ranked_lexical_leg",
            "server.knowledge.store.lexical",
            _ranked_lexical_leg,
            {"filtered": (False, True)},
            rows=_ranked_lexical_rows,
        )
    )
    out.append(
        Case(
            "knowledge_search.matched_legs",
            "server.knowledge.store.lexical",
            _matched_search_legs,
            {},
            rows=_ranked_lexical_rows,
        )
    )
    out.append(Case("session_runs.ledger", "server.tasks.store.runs", _session_runs, {}))
    out.append(
        Case(
            "runs.story_reads",
            "server.tasks.store.runs",
            _run_story_reads,
            {},
            # A field row names a record, so the states read follows.
            rows=rows_by_substring(
                {"FROM loom.memory_record_fields": [{"rec": _UUID, "rid": "r1"}]}
            ),
        )
    )
    out.append(Case("run_state.reads", "server.tasks.store.run_state", _run_state_reads, {}))
    out.append(Case("run_checks.reads", "server.tasks.store.run_checks", _run_check_reads, {}))
    out.append(Case("run_intents.reads", "server.tasks.store.run_intents", _run_intent_reads, {}))
    out.append(Case("questions.reads", "server.tasks.store.questions", _question_reads, {}))
    out.append(
        Case(
            "decision_targets.reads",
            "server.memory.store.records",
            _decision_target_reads,
            {"narrowed": (False, True)},
        )
    )
    out.append(
        Case(
            "user_corrections.reads",
            "server.memory.store.user_corrections",
            _user_correction_reads,
            {"own": (False, True)},
        )
    )
    out.append(
        Case(
            "read_receipts.revision_reads",
            "server.memory.store.receipt_reads",
            _revision_reads,
            {},
        )
    )
    out.append(
        Case(
            "runs.without_passes",
            "server.tasks.store.runs",
            _runs_without_passes,
            {},
            # The count reads its one row; the page and the heads are empty.
            rows=lambda sql, params: [{"n": 0}] if "count() AS n" in sql else [],
        )
    )
    out.append(
        Case(
            "budget_warnings.events",
            "server.tasks.store.budget_notifications",
            _budget_warning_events,
            {},
        )
    )
    out.append(
        Case(
            "namespace_reminder.statements",
            "server.memory.store.reminders",
            _reminder_statements,
            {},
        )
    )
    out.append(
        Case(
            "provider_rebuild.session_chunks",
            "server.insights.store.provider_staging",
            _rebuild_session_chunks,
            {},
        )
    )
    out.append(Case("profiles", "server.memory.store.profile_sources", _profiles, {}))
    out.append(Case("grants_repo", "server.identity.store.grants", _grants_repo, {}))
    out.append(
        Case(
            "invites_repo",
            "server.identity.store.invites",
            _invites_repo,
            {},
            rows=lambda sql, _p: [{"v": 1}] if "max(version)" in sql else [],
        )
    )
    out.append(
        Case("namespace_in_use", "server.identity.store.namespace_census", _namespace_in_use, {})
    )
    out.append(Case("skills", "server.identity.store.skills", _skill_reads, {}))
    out.append(Case("skill_fetches", "server.identity.store.skill_fetches", _skill_fetches, {}))
    out.append(Case("curator_status", "server.memory.store.curator", _curator_reads, {}))
    out.append(
        Case("decision_sources", "server.memory.store.decision_sources", _decision_sources, {})
    )
    out.append(
        Case("decision_reviews", "server.memory.store.decision_reviews", _decision_reviews, {})
    )
    out.append(
        Case("deleted_documents", "server.knowledge.store.deletions", _deleted_documents, {})
    )
    out.append(Case("facts_source_status", "server.memory.app.facts", _facts_source_status, {}))
    out.append(
        Case("facts_pair_support", "server.memory.store.fact_graph", _facts_pair_support, {})
    )
    out.append(
        Case(
            "facts_pair_support_windowed",
            "server.memory.store.fact_graph",
            _facts_pair_support_windowed,
            {},
        )
    )
    out.append(
        Case(
            "facts_relation_support",
            "server.memory.store.fact_relations",
            _facts_relation_support,
            {},
        )
    )
    out.append(
        Case(
            "graph_readers_support",
            "server.memory.store.graph_reads",
            _graph_readers_support,
            {},
        )
    )
    out.extend(
        [
            Case(
                "live_triple_holders",
                "server.memory.app.graph_holders",
                _live_triple_holders,
                {},
            ),
            Case(
                "single_valued_settle_reads",
                "server.memory.store.graph_settle",
                _single_valued_settle_reads,
                {},
            ),
            Case(
                "restored_pair_link_rows",
                "server.memory.app.edge_links",
                _restored_pair_link_rows,
                {},
            ),
            Case(
                "rows_along_retirements",
                "server.memory.app.triple_follow",
                _rows_along_retirements,
                {},
            ),
        ]
    )
    out.append(
        Case(
            "report_counts",
            "server.knowledge.store.reports",
            _report_reads,
            {},
            # The count is an aggregate that unpacks exactly one row.
            rows=lambda sql, params: [{}],
        )
    )
    out.append(
        Case(
            "discussion_turns.reads",
            "server.knowledge.store.discussion_turns",
            _discussion_turn_reads,
            {},
        )
    )
    out.append(
        Case(
            "waiting_corrections",
            "server.knowledge.store.corrections",
            _waiting_corrections,
            {},
        )
    )
    out.append(
        Case(
            "report_corrections",
            "server.knowledge.store.corrections",
            _report_corrections,
            {},
        )
    )
    out.append(Case("copy_rules", "server.memory.store.copy_rules", _copy_rules, {}))
    # A scrubbed hold with one older version, so the release leg's delete renders.
    older = rows_by_substring(
        {"AND hold_no IN {nos:Array(UInt32)}": [{"hold_no": 7, "version": 1}]}
    )
    out.append(
        Case("legal_holds", "server.knowledge.store.legal_holds", _legal_holds, {}, rows=older)
    )
    out.append(Case("copy_rule_runs", "server.memory.store.copy_rule_runs", _copy_rule_runs, {}))
    out.append(
        Case(
            "namespace_tune",
            "server.identity.store.namespace_tune",
            _tune_reads,
            {"scope": ("namespace", "own_user")},
            # Each read answers one row with every column the drafts read back.
            rows=lambda sql, params: [
                {
                    "agent": "a",
                    "user_id": "-",
                    "session_id": "-",
                    "memory_key": "k1",
                    "prefix": "k1",
                    "rows": 1,
                    "total": 1,
                    "tag": "billing",
                }
            ],
        )
    )
    out.append(
        Case(
            "memory_inspect",
            "server.memory.store.inspect",
            _inspect_reads,
            {
                "subject": ("user", "agent", "session"),
                "view": ("own", "others"),
                "scope": ("namespace", "own_user"),
            },
            # One listed row, so the preview read runs too.
            rows=lambda sql, params: [
                {
                    "id": _INSPECT_ID,
                    "version": 1,
                    "versions": 1,
                    "sensitivity": "",
                    "value_preview": '"x"',
                    "cut": 0,
                }
            ],
        )
    )
    out.append(
        Case(
            "knowledge_inspect",
            "server.knowledge.store.inspect",
            _knowledge_inspect_reads,
            {"scope": ("namespace", "own_user")},
            # Each read answers one row with every column the reads return.
            rows=lambda sql, params: [{"n": 0, "source_uri": "docs/a.md"}],
        )
    )
    out.append(
        Case(
            "namespace_tune_documents",
            "server.knowledge.store.tune",
            _tune_document_reads,
            {},
            rows=lambda sql, params: [{"agent": "a", "rows": 1, "total": 1}],
        )
    )
    out.append(
        Case(
            "mentor_evidence",
            "server.insights.store.mentor",
            _mentor_evidence,
            {},
            # Each read is an aggregate: one row, every column it reads back.
            rows=lambda sql, params: [{"n": 0, "retention_days": 0}],
        )
    )
    out.append(
        Case(
            "memory_list_score",
            "server.memory.app.query",
            _list_score,
            {"wildcard": (False, True)},
        )
    )
    out.append(
        Case(
            "memory_list_instruction_filters",
            "server.memory.app.query",
            _list_instruction_filters,
            {"state": (False, True), "marker": (False, True)},
        )
    )
    out += [
        Case(
            "conversation_repo",
            "server.knowledge.store.conversations",
            _conversations,
            {"filters": (False, True)},
            rows=_CONVERSATION_ROWS,
        ),
        Case(
            "conversation_save_logged_turn",
            "server.knowledge.app.conversations",
            _save_logged_turn,
            rows=_logged_turn_rows(embedded=True),
        ),
        Case(
            "conversation_save_unembedded_turn",
            "server.knowledge.app.conversations",
            _save_logged_turn,
            rows=_logged_turn_rows(embedded=False),
        ),
        Case(
            "knowledge_repos",
            "server.knowledge.store.chunks",
            _knowledge,
            {"filters": (False, True)},
            # A list page with a row, so its chunk counts are read too, the id of the
            # deleted version, so the deletes of its postings bind one, and no term row
            # left by the first of them, so the second renders.
            rows=rows_by_substring(
                {
                    "content_preview": [
                        {"namespace": NS, "source_uri": "doc://a", "ingested_at": _DT}
                    ],
                    "SELECT arrayMap(r -> sipHash64(": [{"ids": [1]}],
                    "count() AS term_rows": [{"term_rows": 0}],
                }
            ),
        ),
        Case("vector_index", "server.knowledge.store.vector_index", _vector_index, {}),
        Case(
            "vector_index_build",
            "server.knowledge.store.vector_index",
            _vector_index_build,
            {},
            _INDEX_BUILD_ROWS,
        ),
        Case(
            "memory_vector_index",
            "server.memory.store.vector_index",
            _memory_vector_index,
            {"memory_vector_index_max_namespaces_per_org": (4,)},
            _MEMORY_INDEX_ROWS,
        ),
        Case(
            "vector_index_read",
            "server.knowledge.app.vector_index_read",
            _vector_index_read,
            {},
            _INDEX_READ_ROWS,
        ),
        Case(
            "knowledge_revision_heads",
            "server.knowledge.store.documents",
            _revision_heads,
            {"storage_authority": ("clickhouse", "postgres")},
        ),
        Case(
            "knowledge_document_heads",
            "server.knowledge.store.documents",
            _document_heads,
            {"storage_authority": ("clickhouse", "postgres")},
        ),
        Case(
            "session_brief_revision",
            "server.memory.store.session_briefs",
            _brief_revision,
            {"bound": (False, True), "snapshot": (None, (1, "a" * 64))},
        ),
        Case("stewardship_reads", "server.memory.store.stewardship", _stewardship_reads, {}),
        Case(
            "schema_check_reads",
            "server.knowledge.store.schema_checks",
            _schema_check_reads,
            {},
        ),
        Case("source_push_repos", "server.knowledge.store.source_push", _source_push, {}),
        Case("regression_suites", "server.knowledge.store.suites", _regression_suites, {}),
        Case("suite_results", "server.knowledge.store.suite_results", _suite_results, {}),
        Case("suite_drafts", "server.knowledge.store.suite_drafts", _suite_drafts, {}),
        Case("suite_copies", "server.knowledge.store.suite_copies", _suite_copies, {}),
        Case("ledger_repos", "server.insights.store.audit", _ledgers, {"filters": (False, True)}),
        Case(
            "plane_services",
            "server.memory.app.projection_failures",
            _services,
            {"filters": (False, True)},
            # A failed batch drives the retry mutation.
            rows=rows_by_substring(
                {"SELECT queue_id, agent, user_id, session_id, status, version": [_FAILED_BATCH]}
            ),
        ),
    ]
    return out
