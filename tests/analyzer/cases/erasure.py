"""The erasure saga (server/erasure/store/): every step's
count + mutation under the user and namespace scopes, as a single namespace and a
namespace list, and under the session scope, lightweight vs part-rewrite; the census (the
Substrate registry), the exports, the request ledger reads."""

from __future__ import annotations

import contextlib
import functools
import importlib
import inspect
from datetime import datetime
from typing import Any

from tests.analyzer.cases._common import ORG, rows_by_substring
from tests.analyzer.corpus import Case, RecordingCH

STEP_MODULES = (
    "server.erasure.store.steps_memory",
    "server.erasure.store.steps_graph",
    "server.erasure.store.steps_ledgers",
    "server.erasure.store.steps_index_vectors",
    "server.erasure.store.steps_discussion_turns",
)
# A partition drop is one statement, inside a saga or not.
ONE_FORM_MODULES = ("server.erasure.store.steps_index_vectors",)
# The modules with a session saga's steps (`saga_steps.SESSION_STEPS`).
SESSION_STEP_MODULES = ("server.erasure.store.steps_memory", "server.erasure.store.steps_ledgers")
_SESSION_SCOPE = '{"namespace": "n", "session_id": "s"}'

CENSUS_MODULE = "server.erasure.store.census"
EXPORTS_MODULE = "server.erasure.store.exports"

_ID = "00000000-0000-0000-0000-0000000000a1"

# The mutation runner: the count says "one row" so the ALTER renders; the
# poll finds its mutation done; a saga's pending-mutation lookup finds none.
_ROWS = rows_by_substring(
    {
        # No pre-copy exists: the marker read answers its one aggregate row, empty, so
        # the drive carries on to the reads after the census.
        "FROM loom.authority_copy": [{"m": []}],
        # The index table's step finds one partition, so its drop renders. Before
        # "count()", which its read also holds.
        "SELECT _partition_id AS partition_id": [{"partition_id": "0a1b", "n": 1}],
        "is_done = 0": [],
        "system.mutations": [
            {"mutation_id": "m1", "is_done": 1, "parts_to_do": 0, "latest_fail_reason": ""}
        ],
        # The postings step's count after its delete of term rows finds none left, so its
        # delete of chunk rows renders. Before "count()", which it also holds.
        "count() AS term_rows": [{"term_rows": 0}],
        # The entity name prune finds one name of the user's that no one else holds, so its
        # re-point, deletes and check render.
        "{cands:Array(Tuple(String, String))}": [],
        "AS ns, toString(held) AS name FROM (": [{"ns": "n", "name": "x"}],
        "count()": [{"n": 1}],
        # A user-scope step's scope reads find one row each, so its bound mutation renders.
        " AS keys": [{"keys": ["k"]}],
        # One chunk row of the user, so the postings step's deletes by chunk render.
        "SELECT namespace, version_id, chunk_idx FROM loom.chunk_terms": [
            {"namespace": "n", "version_id": 1, "chunk_idx": 0}
        ],
        "SELECT DISTINCT namespace, memory_key FROM (": [{"namespace": "n", "memory_key": "k"}],
        # One turn map of the user, so its whole-key delete renders.
        "SELECT DISTINCT namespace, source_uri, revision FROM loom.discussion_turns": [
            {"namespace": "n", "source_uri": "doc://a", "revision": 1}
        ],
        # graph keys and document uris are read as hashes of their key columns
        ") AS h FROM ": [{"h": 1}],
        "AS id FROM (SELECT record_id": [{"id": _ID}],
        # one summary of the user's memories, so the steps that retire summaries render
        "toString(memory_id) AS id FROM (SELECT ": [
            {
                "ns": "n",
                "agent": "a",
                "user_id": "bob",
                "session_id": "-",
                "memory_key": "k",
                "id": _ID,
            }
        ],
        "AS id FROM loom.memory ": [{"id": _ID}],
        "SELECT DISTINCT namespace, memory_key FROM loom.shared": [
            {"namespace": "n", "memory_key": "k"}
        ],
        "AS sha FROM loom.document_blobs": [{"namespace": "n", "sha": "a" * 64}],
        "SELECT DISTINCT namespace, correction_id FROM loom.corrections": [
            {"namespace": "n", "correction_id": "cor-" + "a" * 20 + "-01"}
        ],
        "SELECT DISTINCT candidate_id FROM loom.learnings_queue": [{"candidate_id": _ID}],
        "SELECT * FROM loom.learnings_queue FINAL": [
            {"candidate_id": _ID, "status": "pending", "proposed_value": "r", "version": 1}
        ],
        # The conversation export's size pass finds one turn, so its text read renders.
        "AS bytes_before_previous": [
            {
                "namespace": "n",
                "thread_id": "t",
                "ts": datetime(2026, 1, 1),
                "msg_id": "m",
                "row_bytes": 1,
                "bytes_before": 0,
            }
        ],
    }
)


def _steps(module: str, suffix: str) -> list[Any]:
    mod = importlib.import_module(module)
    return [
        f
        for name, f in inspect.getmembers(mod, inspect.isfunction)
        if f.__module__ == mod.__name__
        and name.endswith(suffix)
        and name.split("_")[0]
        in ("tombstone", "delete", "supersede", "scrub", "retire", "drop", "prune")
    ]


async def _run_steps(
    ch: RecordingCH, c: dict[str, Any], module: str, suffix: str, *scope: Any
) -> None:
    from server.erasure.store import mutations as erasure_mutations

    saga = "erasure-corpus" if c["saga"] else ""
    with erasure_mutations.saga_scope(saga):
        for fn in _steps(module, suffix):
            params = inspect.signature(fn).parameters
            # A user step keyed by the user id and the user's spellings (the code traces)
            # takes both, and one scoped to the namespaces it claimed (the label scrub)
            # takes them.
            spelled = (["alice"],) if {"user_id", "spellings"} <= params.keys() else ()
            claimed = (["n", "n2"],) if "namespaces" in params else ()
            try:
                await fn(ORG, *scope, *spelled, *claimed, ch=ch)
            except Exception:  # noqa: BLE001 — one step's stub mismatch must not hide the rest
                continue


async def _by_namespace(module: str, ch: RecordingCH, c: dict[str, Any]) -> None:
    value = ["n", "n2"] if c["namespaces"] == "list" else "n"
    await _run_steps(ch, c, module, "_by_namespace", value)


async def _by_user(module: str, ch: RecordingCH, c: dict[str, Any]) -> None:
    await _run_steps(ch, c, module, "_by_user", "alice")
    # The index table's user scope is a read: the saga drops the namespaces it names.
    names = getattr(importlib.import_module(module), "namespaces_of_user", None)
    if names is not None:
        await names(ORG, "alice", ch=ch)


async def _by_session(module: str, ch: RecordingCH, c: dict[str, Any]) -> None:
    await _run_steps(ch, c, module, "_by_session", "n", "s")


async def _lineage_steps(ch: RecordingCH, c: dict[str, Any]) -> None:
    """The lineage edge steps: a scrub round's key read, stamp and delete (the stub
    answers a key every round, so the scrub stops at its round bound), and the namespace
    delete; with `repair`, re-verify's count and the forms bounded to a census."""
    from server.erasure.store import mutations as erasure_mutations
    from server.erasure.store import steps_lineage

    value: Any = ["n", "n2"] if c["scope"] == "namespace_list" else "n"
    before = datetime(2026, 1, 2, 3, 4, 5) if c["repair"] else None
    with erasure_mutations.saga_scope("erasure-corpus"):
        if before is not None:
            census_scope = "user" if c["scope"] == "user_id" else "namespace"
            scope = "alice" if c["scope"] == "user_id" else value
            await steps_lineage.count_before(ORG, census_scope, scope, verified_at=before, ch=ch)
        with contextlib.suppress(RuntimeError):
            if c["scope"] == "user_id":
                await steps_lineage.scrub_user_edges(ORG, "alice", before=before, ch=ch)
            else:
                await steps_lineage.scrub_cross_edges(ORG, value, before=before, ch=ch)
        if c["scope"] != "user_id":
            await steps_lineage.delete_edges_by_namespace(ORG, value, before=before, ch=ch)


_LINEAGE_KEY = {
    "namespace": "n",
    "agent": "loom-decisions",
    "user_id": "-",
    "session_id": "-",
    "memory_key": "k",
    "doc_namespace": "n2",
    "source_uri": "a.md",
    "top": 1,
}


def _lineage_rows(sql: str, params: dict[str, Any]) -> list[dict[str, Any]]:
    return [_LINEAGE_KEY] if "AS top FROM loom.decision_sources" in sql else _ROWS(sql, params)


async def _session_census_and_reads(ch: RecordingCH, c: dict[str, Any]) -> None:
    """The session census, and the ledger read a session delete reuses and caps by."""
    from server.erasure.store import census as erasure_census
    from server.erasure.store import ledger as erasure_ledger

    await erasure_census.residue_census(ORG, "session", _SESSION_SCOPE, ch=ch)
    await erasure_ledger.open_session_sagas(ORG, "n", "s", requester="human:alice", ch=ch)


async def _census_and_reads(ch: RecordingCH, c: dict[str, Any]) -> None:
    from server.erasure.store import census as erasure_census
    from server.erasure.store import health as erasure_health
    from server.erasure.store import ledger as erasure_ledger
    from server.erasure.store import mutations as erasure_mutations
    from server.erasure.store import reclaim, stamped, steps_graph, steps_ledgers

    scope_value: Any = (
        ["n", "n2"]
        if c["scope"] == "namespace_list"
        else ("n" if c["scope"] == "namespace" else "alice")
    )
    scope_type = "user_id" if c["scope"] == "user_id" else "namespace"
    spellings = ["alice"] if scope_type == "user_id" else None
    await erasure_census.residue_census(ORG, scope_type, scope_value, ch=ch, spellings=spellings)
    cut = datetime(2026, 1, 1)
    # what an older build's saga stamped, which `loom erasure-re-verify --purge` deletes
    await stamped.count_stamped(ORG, scope_type, scope_value, before=cut, ch=ch)
    await stamped.delete_stamped(ORG, scope_type, scope_value, before=cut, ch=ch)
    from server.erasure.store import steps_pg

    names = scope_value if isinstance(scope_value, list) else [scope_value]
    by_user = scope_type == "user_id"
    async for _ in steps_pg.documents_in_clickhouse(
        ORG, None if by_user else names, "alice" if by_user else None, ch=ch
    ):
        pass
    await steps_graph.count_orphan_row_links(ORG, scope_type, scope_value, verified_at=cut, ch=ch)
    await steps_graph.delete_orphan_row_links(ORG, scope_type, scope_value, verified_at=cut, ch=ch)
    # The receipt step as a re-verify of a completed erasure bounds it, and its count.
    if by_user:
        await steps_ledgers.delete_read_receipts_by_user(ORG, ["alice"], up_to_recorded=True, ch=ch)
    else:
        await steps_ledgers.delete_read_receipts_by_namespace(ORG, scope_value, before=cut, ch=ch)
    await steps_ledgers.count_late_read_receipts(
        ORG, scope_type, scope_value, spellings=["alice"], verified_at=cut, ch=ch
    )
    if by_user:  # the namespaces whose retraction claims the user's label scrub takes
        await steps_ledgers.usage_label_namespaces(ORG, ["alice"], ch=ch)
    await erasure_ledger.list_failed_requests(org=ORG, ch=ch)
    await erasure_ledger.list_failed_requests(ch=ch)
    await erasure_ledger.list_completed_requests(since=datetime(2026, 1, 1), org=ORG, ch=ch)
    await erasure_ledger.list_completed_requests(since=datetime(2026, 1, 1), ch=ch)
    await erasure_ledger.list_stuck_in_progress(
        stale_threshold_seconds=300, max_attempts=5, batch_size=10, ch=ch
    )
    await erasure_ledger.list_unabandoned_exhausted(
        stale_threshold_seconds=300, max_attempts=5, batch_size=10, ch=ch
    )
    # A page after the first: the handler case reads the first page, which has no bound.
    await erasure_ledger.list_requests(
        ORG, status=None, limit=20, scope_where="", scope_params={}, after=(cut, _ID), ch=ch
    )
    await erasure_health.orphan_graph_namespaces(org=ORG, ch=ch)
    await erasure_health.orphan_graph_namespaces(ch=ch)
    await erasure_health.integrity_counts(ch=ch)
    await erasure_ledger.fetch_request_status("erasure-1", ch=ch)
    await erasure_ledger.mirror_mark(ORG, _ID, ch=ch)
    await erasure_ledger.promote_mirror_mark(ORG, _ID, ch=ch)
    # The compaction pass: which servers it reads, its listing, a table's masked parts and
    # mutations, its mask, the newest finished one, on one server and on every server of a
    # cluster, and the receipts it reads by page and stamps.
    await reclaim.cluster(ch)
    for cluster in ("", "default"):
        await reclaim.masked_tables(ch, cluster)
        await reclaim.is_masked(ch, "loom.memory", cluster)
        await reclaim.mutations_running(ch, "loom.memory", cluster)
        await reclaim.masks(ch, "loom.memory", cluster)
        await reclaim.last_mask_done(ch, "loom.memory", cluster)
    await reclaim.apply_deleted_mask(ch, "loom.memory")
    for after in (None, _ID):
        await erasure_ledger.unstamped_completed(
            before=cut, refused=["held"], after=after, limit=1000, ch=ch
        )
    await erasure_ledger.stamp_storage_clear([_ID], cut, before=cut, ch=ch)
    await erasure_mutations.find_pending_mutation("loom.memory", "tag", ch=ch)


async def _exports(ch: RecordingCH, c: dict[str, Any]) -> None:
    from server.erasure.store import exports as erasure_exports

    scope_type = c["scope_type"]
    value = "alice" if scope_type == "user_id" else "n"
    await erasure_exports.export_memory(
        ORG, scope_type, value, include_tombstoned=c["include_tombstoned"], limit=100, ch=ch
    )
    await erasure_exports.export_conversations(
        ORG,
        scope_type,
        value,
        include_tombstoned=c["include_tombstoned"],
        limit=100,
        max_bytes=1000,
        as_of=datetime(2026, 1, 2),
        ch=ch,
    )
    await erasure_exports.export_conversation_threads(
        ORG, scope_type, value, include_tombstoned=c["include_tombstoned"], limit=100, ch=ch
    )
    await erasure_exports.export_agent_events(ORG, scope_type, value, limit=100, ch=ch)
    await erasure_exports.export_knowledge(ORG, "namespace", "n", limit=100, ch=ch)
    await erasure_exports.export_knowledge(ORG, "user_id", "u", limit=100, ch=ch)
    await erasure_exports.export_audit_namespace(ORG, "n", limit=100, ch=ch)
    await erasure_exports.export_audit_by_subject_substring(ORG, "alice", limit=100, ch=ch)


# A sort-key value of each cursor parameter type the refusal capture binds.
_PAGE_KEY_VALUES = {
    "String": "x",
    "UInt32": 1,
    "UInt64": 1,
    "FixedString(64)": "a" * 64,
    "DateTime": datetime(2026, 1, 1),
    "UUID": _ID,
}


def _first_page(sql: str, params: dict[str, Any]) -> list[dict[str, Any]]:
    """A full first page of each source, so its next page's cursor renders too, and one
    summary of the user's memories, so a user capture's summary pass renders."""
    from server.erasure.store import refusals

    if "page_key" not in sql:
        summary = {"ns": "n", "agent": "a", "user_id": "bob", "session_id": "-"}
        return [{**summary, "memory_key": "k", "id": _ID, "version": 1}]
    if "after0" in params:
        return []
    table = sql.split(" FROM ", 1)[1].split(" ", 1)[0]
    page_key = tuple(
        "private" if column == "scope" else _PAGE_KEY_VALUES[kind]
        for column, kind in refusals._SORT_KEYS[table]
    )
    identity = {"org": ORG, "namespace": "n", "agent": "a", "user_id": "alice", "session_id": "-"}
    row = {"memory_key": "k", "version": 1, "value_json": "{}", "value": '"x"'}
    return [{**identity, **row, "page_key": page_key} for _ in range(refusals._PAGE)]


async def _consent_capture(ch: RecordingCH, c: dict[str, Any]) -> None:
    from server.erasure.store import refusals

    for kind, value in (("namespace", "n"), ("user_id", "alice")):
        for table, projection in refusals._sources():
            await refusals._capture_source(
                ch, table, projection, ORG, kind, value, tag="erasure.memory_refusals"
            )


def cases() -> list[Case]:
    steps: list[Case] = []
    for module in STEP_MODULES:
        leaf = module.rsplit(".", 1)[1]
        forms = (False,) if module in ONE_FORM_MODULES else (False, True)
        steps += [
            Case(
                f"erasure.{leaf}_by_namespace",
                module,
                functools.partial(_by_namespace, module),
                {"namespaces": ("one", "list"), "saga": forms},
                rows=_ROWS,
            ),
            Case(
                f"erasure.{leaf}_by_user",
                module,
                functools.partial(_by_user, module),
                {"saga": forms},
                rows=_ROWS,
            ),
        ]
    steps += [
        Case(
            f"erasure.{module.rsplit('.', 1)[1]}_by_session",
            module,
            functools.partial(_by_session, module),
            {"saga": (False, True)},
            rows=_ROWS,
        )
        for module in SESSION_STEP_MODULES
    ]
    return [
        *steps,
        Case(
            "erasure.steps_lineage",
            "server.erasure.store.steps_lineage",
            _lineage_steps,
            {"scope": ("namespace", "namespace_list", "user_id"), "repair": (False, True)},
            rows=_lineage_rows,
        ),
        Case(
            "erasure.session_census_and_ledger",
            CENSUS_MODULE,
            _session_census_and_reads,
            {},
            rows=_ROWS,
        ),
        Case(
            "erasure.consent_capture",
            "server.erasure.store.refusals",
            _consent_capture,
            {},
            rows=_first_page,
        ),
        Case(
            "erasure.census_and_ledger",
            CENSUS_MODULE,
            _census_and_reads,
            {"scope": ("namespace", "namespace_list", "user_id")},
            rows=_ROWS,
        ),
        Case(
            "erasure.exports",
            EXPORTS_MODULE,
            _exports,
            {"scope_type": ("namespace", "user_id"), "include_tombstoned": (False, True)},
            rows=_ROWS,
        ),
    ]
