"""Worker registry — single source of truth for background loops.

Each worker declares itself once here (name, enabling setting, interval,
pass callable); the supervisor iterates the registry to boot, monitor,
and drain.

To add a worker: implement `async def run_pass()` in the owning domain's
`server/<domain>/workers/<name>.py`, then add a `_Worker(...)` row to
`_WORKERS` (a pass that needs settings reads them at pass time). Each row's
defaults are in docs/reference/workers.md, generated from this table.

On a cell, a worker's work for an org that is not active (suspended, or in a state
this build does not know) stops by two calls a pass makes:

- `org_registry.work_refused()` once, before its pick reads: None takes nothing (the
  cell gate is shut), and every pick read leaves out the orgs it lists, so a suspended
  org's queued work waits in place and takes no slot. This check is what the org stop
  wait rests on: a pass that checks at its start writes until its deadline, within the
  wait (tests/unit/test_org_stop_model.py);
- `org_registry.takes_work(org, refused)` for every item, after it is read or claimed
  and before the first write, outward call or provider call for it. It refuses the rows
  a deleted org left in ClickHouse, which no pick read leaves out. Most passes filter
  the rows once, after the read (`org_registry.taken`); a pass that checks as it reaches
  each item also stops an org suspended mid-pass sooner, which the wait does not need.
  A refused item gets nothing from the pass: it is not failed, parked, retried, settled
  or deleted, and no attempt is counted; what a claim statement itself wrote stands.

A leg that only deletes, and a worker that deletes by age or at its writer's request,
are not checked: a deletion leaves nothing behind. Every worker is in `ORG_PICKS` or
`ORG_FREE_WORKERS` below, and the publication lanes, which every serving process runs
outside the supervisor, are in `LANE_PICKS` (tests/unit/test_worker_org_picks.py).
"""

from __future__ import annotations

import ast
import functools
import importlib
import re
from collections import Counter
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from typing import Literal, TypedDict, cast

from server.core.paths import REPO_ROOT
from server.settings import settings
from server.workers.first_pass import OwnedTable, Scope, due_hook


@dataclass(frozen=True)
class WorkerSpec:
    """Declarative description of a background worker.

    `pass_callable` is invoked once per interval; it should be idempotent
    and reasonably bounded (the supervisor wraps it with timeout +
    crash recovery, but a single pass that takes hours blocks both the
    next pass and graceful shutdown).
    """

    name: str
    interval_seconds: float
    # The supervisor awaits this and discards the return, so a worker's
    # run_pass can hand back its result dataclass directly (no None wrapper).
    pass_callable: Callable[[], Awaitable[object]]
    # The pass deadline. None → `default_max_pass_seconds()`:
    # four intervals, at least DEADLINE_FLOOR_SECONDS (a 5 s worker's pass
    # may wait on a provider retry loop), at most DEADLINE_CAP_SECONDS. A
    # pass past its deadline is cancelled and counted as a failure.
    max_pass_seconds: float | None = None
    # How many `code_git_fetch_timeout_s` budgets the pass adds on top of
    # `max_pass_seconds`. That is the one setting of the sum a runtime update
    # can change (the others are read from the environment at start), so
    # `deadline_seconds()` reads it when asked, not when the specs are built.
    git_fetch_budgets: int = 0
    # Asked once, when the supervisor starts this worker (the
    # lease is held). True → the first pass runs now instead of after the
    # boot stagger — a weekly worker whose output table is empty or older
    # than its interval must not wait crc32(name) % interval (up to days) on
    # a deployment whose processes live a few hours. None → the stagger. Fail-quiet: an error or a
    # slow answer (FIRST_PASS_DUE_TIMEOUT_SECONDS) reads as "not due".
    first_pass_due: Callable[[], Awaitable[bool]] | None = None
    # The generic form of `first_pass_due`. The tables this worker's pass
    # fills and the (org, namespace) pairs it fills them for; with both set
    # and no `first_pass_due` of its own, the first pass is due when any
    # owned table holds no row for a namespace in scope (one statement per
    # table, `server.workers.first_pass`). A worker with a finer notion of
    # "owed" (code_graph_stats: stale stamps) keeps its own hook.
    owned_tables: tuple[OwnedTable, ...] = ()
    due_scope: Scope | None = None
    # The sleep after a clean pass that found nothing
    # (`pass_context.mark_idle()`); None → `interval_seconds`. A worker whose
    # work arrives in bursts asks often while there is some and seldom while
    # there is none, instead of scanning its table at one cadence for both.
    idle_interval_seconds: float | None = None
    # The sleep after a clean pass that left work it could not finish
    # (`pass_context.mark_behind()`); None → `interval_seconds`. A worker that catches up
    # in bounded passes runs the next one soon instead of an interval later.
    behind_interval_seconds: float | None = None

    def deadline_seconds(self, git_fetch_timeout_s: float | None = None) -> float:
        """The pass deadline. `git_fetch_timeout_s` is the timeout the budgets are
        priced at: the supervisor reads it once at admission and gives the pass the
        same value; None reads the live setting."""
        seconds = self.max_pass_seconds
        if seconds is not None and seconds > 0:
            fetch_s = (
                settings.code_git_fetch_timeout_s
                if git_fetch_timeout_s is None
                else git_fetch_timeout_s
            )
            return float(seconds) + self.git_fetch_budgets * float(fetch_s)
        return default_max_pass_seconds(self.interval_seconds)

    def first_pass_hook(self) -> Callable[[], Awaitable[bool]] | None:
        """The check the supervisor asks at start: the worker's own
        `first_pass_due`, else the empty-table rule derived from
        `owned_tables` + `due_scope`, else none (the stagger)."""
        if self.first_pass_due is not None:
            return self.first_pass_due
        if self.owned_tables and self.due_scope is not None:
            return due_hook(self.name, self.owned_tables, self.due_scope)
        return None


DEADLINE_FLOOR_SECONDS = 60.0
DEADLINE_CAP_SECONDS = 900.0
FIRST_PASS_DUE_TIMEOUT_SECONDS = 30.0


def default_max_pass_seconds(interval_seconds: float) -> float:
    """min(4 x interval, 900), floored at 60 s."""
    four = 4.0 * float(interval_seconds)
    return float(min(DEADLINE_CAP_SECONDS, max(DEADLINE_FLOOR_SECONDS, four)))


# The modes a worker row can run under: an authority, or a Postgres cell.
Mode = Literal["clickhouse", "postgres", "cell"]


@dataclass(frozen=True)
class _Worker:
    """One row of the registry table: how `_enabled_workers` builds a
    worker's `WorkerSpec` from settings. Setting names are strings so the
    table reads settings when the specs are built, not at import."""

    name: str
    # Imported only when the worker is enabled: boot stays fast and a worker's
    # optional dependencies stay optional.
    module: str
    # The settings flag that switches it on; None → always on.
    enabled: str | None
    # Seconds between passes, or the setting that holds them.
    interval: str | int
    pass_attr: str = "run_pass"
    # A second settings flag the worker needs beyond its own (the ledger
    # it reads, the plane it serves); off → the worker is off.
    also_requires: str | None = None
    # The mode the worker has work in; None → every mode. "cell" is a Postgres
    # deployment with LOOM_CELL set. Outside it the row is not started, whatever
    # its switch says.
    runs_under: Mode | None = None
    # WorkerSpec.idle_interval_seconds from this settings field.
    idle_interval: str | None = None
    # WorkerSpec.behind_interval_seconds from this settings field.
    behind_interval: str | None = None
    # WorkerSpec.max_pass_seconds: float() of a settings field.
    max_pass_setting: str | None = None
    # Seconds added to `max_pass_setting`: a harness timeout leaves the steps
    # around the harness (fetch, submodules, apply) no time of their own.
    max_pass_headroom: float = 0.0
    # Git attempts of a checkout move, each of which may run for
    # `code_git_fetch_timeout_s` (a retry doubles a step); added on top of the headroom.
    max_pass_fetch_budgets: int = 0
    # The same count, read from a module attribute of the worker's own module, for a
    # pass whose git sequence is a list there: the budget is derived from the list it
    # runs (`compiler_tier.checkout_move_attempts`), never counted by hand.
    max_pass_fetch_budgets_attr: str | None = None
    # WorkerSpec.max_pass_seconds from this module attribute.
    max_pass_attr: str | None = None
    # WorkerSpec.first_pass_due from this module attribute.
    first_pass_due: str | None = None
    # WorkerSpec.owned_tables / due_scope from the module's OWNED_TABLES +
    # due_scope.
    owned_tables: bool = False

    def cadence_seconds(self) -> int | float:
        if isinstance(self.interval, int):
            return self.interval
        return cast(int | float, getattr(settings, self.interval))


def _spec_for(row: _Worker) -> WorkerSpec:
    """Import an enabled worker and build its spec — the `WorkerSpec(...)`
    each row would otherwise spell out, field for field."""
    mod = importlib.import_module(row.module)
    pass_callable = getattr(mod, row.pass_attr)
    max_pass = None
    if row.max_pass_setting is not None:
        max_pass = float(getattr(settings, row.max_pass_setting)) + row.max_pass_headroom
    if row.max_pass_attr is not None:
        max_pass = float(getattr(mod, row.max_pass_attr))
    fetch_budgets = row.max_pass_fetch_budgets
    if row.max_pass_fetch_budgets_attr is not None:
        fetch_budgets = int(getattr(mod, row.max_pass_fetch_budgets_attr))
    return WorkerSpec(
        row.name,
        row.cadence_seconds(),
        pass_callable,
        max_pass_seconds=max_pass,
        git_fetch_budgets=fetch_budgets if row.max_pass_attr is None else 0,
        first_pass_due=getattr(mod, row.first_pass_due) if row.first_pass_due else None,
        owned_tables=mod.OWNED_TABLES if row.owned_tables else (),
        due_scope=mod.due_scope if row.owned_tables else None,
        idle_interval_seconds=(
            getattr(settings, row.idle_interval) if row.idle_interval is not None else None
        ),
        behind_interval_seconds=(
            getattr(settings, row.behind_interval) if row.behind_interval is not None else None
        ),
    )


# What a compiler tier's pass gets beyond its harness timeout.
_TIER_HEADROOM_S = 1800.0

# Every background worker, in the order the supervisor boots them. Whether a
# row runs by default is its setting's default (docs/reference/workers.md).
_WORKERS: tuple[_Worker, ...] = (
    _Worker(
        "embedding_worker",
        "server.memory.workers.embedding",
        "embedding_worker_enabled",
        "embedding_worker_interval_seconds",
        idle_interval="embedding_worker_idle_interval_seconds",
    ),
    _Worker(
        "audit_verifier",
        "server.insights.workers.audit_verifier",
        "audit_verifier_enabled",
        "audit_verifier_interval_seconds",
        behind_interval="audit_verifier_behind_interval_seconds",
    ),
    _Worker(
        "adoption_telemetry",
        "server.insights.workers.adoption_telemetry",
        "adoption_telemetry_enabled",
        300,
        first_pass_due="first_pass_due",
    ),
    _Worker(
        "recalibration",
        "server.memory.workers.recalibration",
        "recalibration_enabled",
        "recalibration_interval_seconds",
    ),
    _Worker(
        "code_calibration",
        "server.code.workers.calibration",
        "code_calibration_enabled",
        "code_calibration_interval_seconds",
        max_pass_attr="MAX_PASS_SECONDS",
    ),
    _Worker(
        "erasure_recovery",
        "server.erasure.workers.recovery",
        "erasure_recovery_enabled",
        "erasure_recovery_interval_seconds",
    ),
    # Erases the orgs org.delete moved to `deleting`.
    _Worker(
        "org_delete",
        "server.erasure.workers.org_delete",
        None,
        "org_delete_interval_seconds",
    ),
    _Worker(
        "erasure_reclaim",
        "server.erasure.workers.reclaim",
        "erasure_reclaim_enabled",
        "erasure_reclaim_interval_seconds",
    ),
    _Worker(
        "retention_reconcile",
        "server.memory.workers.retention_reconcile",
        "retention_reconcile_enabled",
        "retention_reconcile_interval_seconds",
    ),
    _Worker(
        "retention_recalc",
        "server.erasure.workers.retention_recalc",
        "retention_reconcile_enabled",
        "retention_reconcile_interval_seconds",
    ),
    _Worker(
        "retention_backfill",
        "server.erasure.workers.retention_backfill",
        "retention_reconcile_enabled",
        "retention_reconcile_interval_seconds",
    ),
    _Worker(
        "retention_restamp",
        "server.erasure.workers.retention_restamp",
        "retention_reconcile_enabled",
        "retention_reconcile_interval_seconds",
    ),
    _Worker(
        "document_blob_gc",
        "server.knowledge.workers.blob_gc",
        "document_blob_gc_enabled",
        "document_blob_gc_interval_seconds",
    ),
    _Worker(
        "knowledge_ingest",
        "server.knowledge.workers.ingest",
        "knowledge_ingest_enabled",
        "knowledge_ingest_interval_seconds",
        idle_interval="knowledge_ingest_idle_interval_seconds",
        max_pass_setting="knowledge_ingest_max_pass_seconds",
    ),
    _Worker(
        "namespace_gc",
        "server.identity.workers.namespace_gc",
        "namespace_gc_worker_enabled",
        "namespace_gc_interval_seconds",
    ),
    _Worker(
        "projection_repair",
        "server.memory.workers.projection_repair",
        "projection_repair_enabled",
        "projection_repair_interval_seconds",
    ),
    # The Postgres authority's audit outbox; the revisions a request did not publish are
    # the publication lanes' (`server.memory.app.pg_lanes`).
    _Worker(
        "pg_delivery",
        "server.memory.workers.pg_delivery",
        "pg_delivery_enabled",
        "pg_delivery_interval_seconds",
        idle_interval="pg_delivery_idle_interval_seconds",
        runs_under="postgres",
    ),
    # The knowledge documents a request committed and did not publish.
    _Worker(
        "knowledge_pg_delivery",
        "server.knowledge.workers.pg_delivery",
        "pg_delivery_enabled",
        "pg_delivery_interval_seconds",
        idle_interval="pg_delivery_idle_interval_seconds",
        runs_under="postgres",
    ),
    # Postgres retention: idempotency keys, deletion evidence, settled deliveries and
    # expired ingestion jobs. Always on under the Postgres authority, whatever
    # pg_delivery_enabled says: switching delivery off must not stop retention.
    _Worker(
        "pg_retention_sweep",
        "server.memory.workers.pg_retention_sweep",
        None,
        "pg_delivery_interval_seconds",
        idle_interval="pg_delivery_idle_interval_seconds",
        runs_under="postgres",
    ),
    _Worker(
        "knowledge_pg_retention_sweep",
        "server.knowledge.workers.pg_retention_sweep",
        None,
        "pg_delivery_interval_seconds",
        idle_interval="pg_delivery_idle_interval_seconds",
        runs_under="postgres",
    ),
    # Clears the payloads of the Postgres authority's revisions every ClickHouse backup
    # holds.
    _Worker(
        "pg_payload_clear",
        "server.memory.workers.pg_payload_clear",
        "pg_payload_clear_enabled",
        "pg_payload_clear_interval_seconds",
        runs_under="postgres",
    ),
    # Always on under the Postgres authority: the memory journal's hourly partitions, 48 h
    # ahead, and the drop of empty past ones. Every 10 s, which is how soon a partition whose
    # lock was refused is tried again.
    _Worker(
        "pg_journal_partitions",
        "server.memory.workers.pg_journal_partitions",
        None,
        10,
        runs_under="postgres",
    ),
    _Worker(
        "usage_fold",
        "server.memory.workers.usage_fold",
        "usage_fold_enabled",
        "usage_fold_interval_seconds",
        behind_interval="usage_fold_behind_interval_seconds",
    ),
    # Raises the Postgres usage counter rows the fold passed short of their totals. A tick
    # every 300 s; a walk starts once a `usage_reconcile_interval_seconds`. Off with the
    # fold: the counters then freeze, as documented.
    _Worker(
        "usage_reconcile",
        "server.memory.workers.usage_reconcile",
        "usage_fold_enabled",
        300,
        runs_under="postgres",
    ),
    # A tick every 300 s; a namespace's pass is due once a `curator_cadence_seconds`.
    _Worker("curator", "server.memory.workers.curator", "curator_enabled", 300),
    # Always on: naming a namespace's reminder inbox is the opt-in, and a pass with none
    # named is one statement. It reads neither the curator's switch nor a curator mode.
    _Worker("namespace_reminder", "server.memory.workers.namespace_reminder", None, 3600),
    # Always on: each pass reads the live switch `copy_rule_runs_enabled`, which a row
    # here would read once at boot. A pass with no rule due is two statements: the fleet
    # read and the due read. A pass that left due rules and moved them is followed by
    # the next one after the behind interval.
    _Worker(
        "copy_rule_runs",
        "server.memory.workers.copy_rule_runs",
        None,
        900,
        behind_interval="copy_rule_runs_behind_interval_seconds",
    ),
    # Always on: deletes the KeeperMap keys a dead process left behind.
    _Worker(
        "keeper_sweep",
        "server.workers.keeper_sweep",
        None,
        "keeper_sweep_interval_seconds",
    ),
    # Always on a cell: its copy of its orgs' rows in the router's org directory, and the
    # registration of the orgs placed before the directory.
    _Worker(
        "org_directory_sync",
        "server.identity.workers.org_directory_sync",
        None,
        2,
        runs_under="cell",
    ),
    _Worker("org_backfill", "server.identity.workers.org_backfill", None, 60, runs_under="cell"),
    # Always on a cell with a router: the daily round reconciling the router's email-to-org
    # index for each org the cell holds. A pass that stopped at its budget with orgs left is
    # followed by the next one after the behind interval.
    _Worker(
        "identity_index_reconcile",
        "server.identity.workers.identity_index_reconcile",
        None,
        86400,
        runs_under="cell",
        behind_interval="identity_index_reconcile_behind_interval_seconds",
    ),
    # Always on under the Postgres authority. A pass may run two timed-out recounts besides
    # its budget: the headroom is the timeout's upper bound, the pass budget (PASS_BUDGET_S)
    # and a minute for connects and locks.
    _Worker(
        "org_usage_recount",
        "server.identity.workers.org_usage_recount",
        None,
        60,
        max_pass_setting="org_usage_recount_timeout_s",
        max_pass_headroom=420.0,
        runs_under="postgres",
    ),
    # Always on: the exports and imports a platform admin queued over the API, one a pass.
    _Worker(
        "instance_transfers",
        "server.cli.instance_jobs",
        None,
        "instance_transfer_interval_seconds",
        max_pass_setting="instance_transfer_max_pass_seconds",
    ),
    # One LLM call per write the conflict check marked.
    _Worker(
        "conflict_resolver",
        "server.memory.workers.conflict_resolver",
        "memory_conflict_resolver_enabled",
        "memory_conflict_resolver_interval_seconds",
        max_pass_setting="memory_conflict_resolver_max_pass_seconds",
    ),
    # Always on: links the facts a row holds by its memory key's link alone to the row.
    # A sweep is cut into passes a minute apart; the next sweep waits the setting.
    _Worker(
        "graph_relink",
        "server.memory.workers.graph_relink",
        None,
        60,
        idle_interval="graph_relink_interval_s",
        max_pass_attr="MAX_PASS_SECONDS",
        first_pass_due="first_pass_due",
    ),
    # Always on: the one-time identity pass keys every stored name, repairs the graph
    # rows of reversed joins and sweeps the alias map, a namespace at a time; after its
    # walk, a pass a minute catches up the orgs it stepped past.
    _Worker(
        "entity_redecide",
        "server.memory.workers.entity_redecide",
        None,
        60,
        max_pass_attr="MAX_PASS_SECONDS",
    ),
    _Worker(
        "orphan_vector_reconcile",
        "server.memory.workers.orphan_vector_reconcile",
        "orphan_vector_reconcile_enabled",
        "orphan_vector_reconcile_interval_seconds",
    ),
    _Worker(
        "sensitivity_sweep",
        "server.memory.workers.sensitivity_sweep",
        "sensitivity_sweep_enabled",
        "sensitivity_sweep_interval_seconds",
    ),
    _Worker(
        "conversation_titler",
        "server.knowledge.workers.conversation_titler",
        "conversation_titler_enabled",
        "conversation_titler_interval_seconds",
    ),
    _Worker(
        "query_history",
        "server.knowledge.workers.query_history",
        "knowledge_query_history_enabled",
        "knowledge_query_history_interval_seconds",
        max_pass_setting="knowledge_query_history_max_pass_seconds",
    ),
    _Worker(
        "knowledge_gaps",
        "server.knowledge.workers.knowledge_gaps",
        "knowledge_gaps_enabled",
        "knowledge_gaps_interval_seconds",
        first_pass_due="first_pass_due",  # Misses waiting → now
        max_pass_setting="knowledge_gaps_max_pass_seconds",
    ),
    _Worker(
        "profile_consolidation",
        "server.memory.workers.profile_consolidation",
        "profile_consolidation_enabled",
        "profile_consolidation_interval_seconds",
    ),
    _Worker(
        "structured_profile",
        "server.memory.workers.structured_profile",
        "structured_profile_enabled",
        "structured_profile_interval_seconds",
        idle_interval="structured_profile_idle_interval_seconds",
        max_pass_setting="structured_profile_max_pass_seconds",
    ),
    _Worker(
        "reflection_distill",
        "server.memory.workers.reflection_distill",
        "reflection_distill_enabled",
        "reflection_distill_interval_seconds",
    ),
    _Worker(
        "entity_extractor",
        "server.memory.workers.entity_extractor",
        "entity_extract_enabled",
        "entity_extract_interval_seconds",
        idle_interval="entity_extract_idle_interval_seconds",
        max_pass_setting="entity_extract_max_pass_seconds",
    ),
    _Worker(
        "memory_code_links",
        "server.memory.workers.code_links",
        "memory_code_links_enabled",
        "memory_code_links_interval_seconds",
        # a recheck of a big range writes as it goes and resumes; this bounds one pass
        max_pass_setting="memory_code_links_max_pass_seconds",
    ),
    _Worker(
        "code_doc_anchors",
        "server.knowledge.workers.doc_anchors",
        "code_doc_anchors_enabled",
        "code_doc_anchors_interval_seconds",
        # a follow of a big range writes as it goes and resumes from its cursors
        max_pass_setting="code_doc_anchors_max_pass_seconds",
    ),
    _Worker(
        "code_doc_anchors_reconcile",
        "server.knowledge.workers.doc_anchors",
        "code_doc_anchors_enabled",
        "code_doc_anchors_interval_seconds",
        pass_attr="run_reconcile_pass",
        max_pass_attr="RECONCILE_PASS_S",
    ),
    _Worker(
        "memory_expiry_sweep",
        "server.memory.workers.expiry_sweep",
        "memory_expiry_sweep_enabled",
        "memory_expiry_sweep_interval_seconds",
    ),
    _Worker(
        "delete_version_check",
        "server.memory.workers.delete_version_check",
        "delete_version_check_enabled",
        "delete_version_check_interval_seconds",
        idle_interval="delete_version_check_idle_interval_seconds",
    ),
    _Worker(
        "observe_extract",
        "server.memory.workers.observe_extract",
        "observe_extract_enabled",
        "observe_extract_interval_seconds",
        # P99 113 s measured; the default would be 900 anyway
        # at a 300 s interval, pinned so an interval change cannot lower it.
        max_pass_setting="observe_extract_max_pass_seconds",
    ),
    _Worker(
        "extraction_queue",
        "server.memory.workers.extraction_queue",
        "extraction_queue_enabled",
        "extraction_queue_interval_seconds",
        max_pass_setting="extraction_queue_max_pass_seconds",
    ),
    _Worker(
        "code_ingest",
        "server.code.workers.ingest",
        "code_ingest_enabled",
        "code_ingest_interval_seconds",
        # 900 s by default (p99 pass ~114 s at a 120 s interval); a setting.
        max_pass_setting="code_ingest_max_pass_seconds",
    ),
    _Worker(
        "code_scip_apply",
        "server.code.workers.scip_apply",
        "code_scip_apply_enabled",
        "code_scip_apply_interval_seconds",
    ),
    # The per-merge compiler tiers: scip-clang, scip-typescript, scip-python
    # and scip-go. Each pass runs under its harness timeout plus headroom, not
    # the four-interval default: a window over a large tree (and a fresh pod's
    # first configure or install) takes far longer than the interval, and an
    # entry's harness timeout must fire before the pass is cancelled mid-apply.
    # A pass that ends before an entry whose last run would not fit its time left
    # resumes there after the behind interval (`compiler_tier.run_tier`).
    _Worker(
        "code_scip_delta",
        "server.code.workers.scip_delta",
        "code_scip_delta_enabled",
        "code_scip_delta_interval_seconds",
        max_pass_setting="code_scip_delta_timeout_seconds",
        max_pass_headroom=_TIER_HEADROOM_S,
        behind_interval="code_tier_behind_interval_seconds",
        # The checkout move's whole sequence: the fetch, the forced checkout and the
        # two submodule sync-update pairs, each run once more after a timeout. The
        # count is that list's (`compiler_tier.checkout_move_attempts`, via the
        # worker module), so a longer sequence cannot outgrow the budget again.
        max_pass_fetch_budgets_attr="CHECKOUT_MOVE_ATTEMPTS",
    ),
    _Worker(
        "code_scip_ts_delta",
        "server.code.workers.scip_ts_delta",
        "code_scip_ts_delta_enabled",
        "code_scip_ts_delta_interval_seconds",
        max_pass_setting="code_scip_ts_delta_timeout_seconds",
        max_pass_headroom=_TIER_HEADROOM_S,
        behind_interval="code_tier_behind_interval_seconds",
        # fetch and forced checkout
        max_pass_fetch_budgets=2,
    ),
    _Worker(
        "code_scip_py_delta",
        "server.code.workers.scip_py_delta",
        "code_scip_py_delta_enabled",
        "code_scip_py_delta_interval_seconds",
        max_pass_setting="code_scip_py_delta_timeout_seconds",
        max_pass_headroom=_TIER_HEADROOM_S,
        behind_interval="code_tier_behind_interval_seconds",
        # fetch and forced checkout
        max_pass_fetch_budgets=2,
    ),
    _Worker(
        "code_scip_go_delta",
        "server.code.workers.scip_go_delta",
        "code_scip_go_delta_enabled",
        "code_scip_go_delta_interval_seconds",
        max_pass_setting="code_scip_go_delta_timeout_seconds",
        max_pass_headroom=_TIER_HEADROOM_S,
        behind_interval="code_tier_behind_interval_seconds",
        # fetch and forced checkout
        max_pass_fetch_budgets=2,
    ),
    # The C++ tier's full re-index (seeds and heals scip_commit) and the
    # SQL <-> C++ crossref.
    _Worker(
        "code_scip_full",
        "server.code.workers.scip_full",
        "code_scip_full_enabled",
        "code_scip_full_interval_seconds",
        max_pass_setting="code_scip_full_timeout_seconds",
        # the checkout move (fetch, checkout, submodules) may take 4 h with its
        # retries, then the apply and the repack
        max_pass_headroom=6 * 3600.0,
        behind_interval="code_tier_behind_interval_seconds",
    ),
    _Worker(
        "code_crossref",
        "server.code.workers.crossref",
        "code_crossref_enabled",
        "code_crossref_interval_seconds",
    ),
    _Worker(
        "code_pr_history",
        "server.code.workers.pr_history",
        "code_pr_history_enabled",
        "code_pr_history_interval_seconds",
    ),
    _Worker(
        "knowledge_source_sync",
        "server.knowledge.workers.source_sync",
        "knowledge_source_sync_enabled",
        "knowledge_source_sync_interval_seconds",
        idle_interval="knowledge_source_sync_idle_interval_seconds",
        # the pass stops starting sources at three quarters of it
        max_pass_setting="knowledge_source_sync_max_pass_seconds",
    ),
    _Worker(
        "knowledge_source_requests",
        "server.knowledge.workers.source_requests",
        "knowledge_source_sync_enabled",
        # one keys-only scan of every org's state rows a pass, which reads the whole
        # state key column; a sync request's turn starts within it
        60,
        # a pass runs the sync worker's turns, under the sync pass's bound
        max_pass_setting="knowledge_source_sync_max_pass_seconds",
    ),
    _Worker(
        "knowledge_source_retire",
        "server.knowledge.workers.source_retirements",
        None,
        "knowledge_source_sync_interval_seconds",
        # a pass that found no queued entry, with the copy age scan back at its start
        idle_interval="knowledge_source_sync_idle_interval_seconds",
        # one page of the assigned sources and their states for a quarter of it, then
        # the retirement queue, which stops starting sources at three quarters
        max_pass_attr="MAX_PASS_SECONDS",
    ),
    # Always on under the Postgres authority: a pass with no link past its deadline is
    # one read.
    _Worker(
        "worker_account_link_sweep",
        "server.knowledge.workers.worker_account_links",
        None,
        60,
        runs_under="postgres",
    ),
    # Deletes the retired chunk versions of imported documents past
    # knowledge_retired_version_purge_seconds; no statement while that is 0. A pass that
    # stopped at a bound of its own is followed by the next one after the behind interval.
    _Worker(
        "knowledge_retired_purge",
        "server.knowledge.workers.retired_purge",
        None,
        3600,
        behind_interval="knowledge_retired_purge_behind_interval_seconds",
    ),
    # Backfills the lineage edge of each standing mined decision that has none; a
    # namespace whose write mark has not moved costs no statement.
    _Worker("decision_cascade", "server.memory.workers.decision_cascade", None, 300),
    # Builds, verifies and drops the document vector index of each namespace whose
    # method is `hnsw`; one read of the state table when there is none.
    _Worker(
        "knowledge_vector_index",
        "server.knowledge.workers.vector_index",
        None,
        60,
        # the work a pass starts inside its budget, and the statements that end it
        max_pass_attr="MAX_PASS_SECONDS",
    ),
    # Completes each namespace's postings, checks them hourly and removes the postings
    # of chunks that are gone; one read when no namespace holds a document chunk. A pass
    # that stopped at its budget with postings left to write is followed by the next one
    # after the behind interval.
    _Worker(
        "knowledge_chunk_terms",
        "server.knowledge.workers.chunk_terms",
        None,
        60,
        behind_interval="knowledge_chunk_terms_behind_interval_seconds",
        # the read of every namespace, the budget, and the last batch's count and fill
        max_pass_attr="MAX_PASS_SECONDS",
    ),
    # Selects the namespaces whose memory vectors get an HNSW index, then builds,
    # verifies and drops each one's index; one read of the state table when there is
    # none and the index is turned off.
    _Worker(
        "memory_vector_index",
        "server.memory.workers.vector_index",
        None,
        60,
        # the work a pass starts inside its budget, and the statements that end it
        max_pass_attr="MAX_PASS_SECONDS",
    ),
    _Worker(
        "knowledge_source_push",
        "server.knowledge.workers.source_push",
        "knowledge_source_push_enabled",
        "knowledge_source_push_interval_seconds",
        max_pass_setting="knowledge_source_push_max_pass_seconds",
    ),
    _Worker(
        "code_embed_recovery",
        "server.code.workers.embed_recovery",
        "code_embed_recovery_enabled",
        "code_embed_recovery_interval_seconds",
        idle_interval="code_embed_recovery_idle_interval_seconds",
    ),
    _Worker(
        "entity_communities",
        "server.memory.workers.entity_communities",
        "entity_communities_enabled",
        "entity_communities_interval_seconds",
        # a pass that stopped at its time budget mid-walk: the rest follows soon
        behind_interval="entity_communities_behind_interval_seconds",
    ),
    _Worker(
        "code_graph_stats",
        "server.code.workers.graph_stats",
        "code_graph_stats_enabled",
        "code_graph_stats_interval_seconds",
        first_pass_due="first_pass_due",  # Empty table → now
        # An hour for ten namespaces' unit-risk rows; the
        # 900 s cap stays for every other worker
        max_pass_setting="code_graph_stats_max_pass_seconds",
    ),
    _Worker(
        "tracker_test_daily",
        "server.tracker.workers.test_daily",
        "tracker_test_daily_enabled",
        "tracker_test_daily_interval_seconds",
        # Six days × two paced remote statements per pass;
        # A namespace with no rolled day runs at boot
        max_pass_setting="tracker_test_daily_max_pass_seconds",
        owned_tables=True,
    ),
    _Worker(
        "code_summary",
        "server.code.workers.summary",
        "code_summary_enabled",
        "code_summary_interval_seconds",
    ),
    _Worker(
        "task_lease_sweep",
        "server.tasks.workers.lease_sweep",
        "task_lease_sweep_enabled",
        "task_lease_sweep_interval_seconds",
        idle_interval="task_lease_sweep_idle_interval_seconds",
    ),
    # oauth_signin_state_sweep: always-on; drops loom.oauth_signin_state keys past
    # their credential's expiry.
    _Worker(
        "oauth_signin_state_sweep",
        "server.auth.claims",
        None,
        "oauth_signin_state_sweep_interval_seconds",
        pass_attr="sweep",
    ),
    _Worker(
        "mcp_session_run_sweep",
        "server.tasks.workers.session_run_sweep",
        None,
        "mcp_session_run_sweep_interval_seconds",
        max_pass_attr="MAX_PASS_SECONDS",
    ),
    _Worker(
        "task_webhook_deliver",
        "server.tasks.workers.webhook_deliver",
        "task_webhook_deliver_enabled",
        "task_webhook_deliver_interval_seconds",
        # up to 200 inboxes × a 10 s ack window is far past four intervals
        max_pass_attr="MAX_PASS_SECONDS",
        idle_interval="task_webhook_deliver_idle_interval_seconds",
    ),
    _Worker(
        "memory_webhook_deliver",
        "server.memory.workers.webhook_deliver",
        "memory_webhook_deliver_enabled",
        "memory_webhook_deliver_interval_seconds",
        # the POST budget: webhook_deliver._post_budget_seconds
        max_pass_setting="memory_webhook_deliver_max_pass_seconds",
        idle_interval="memory_webhook_deliver_idle_interval_seconds",
    ),
    _Worker(
        "tracker_links",
        "server.tracker.workers.links",
        "tracker_links_enabled",
        "tracker_links_interval_seconds",
        # one bounded tracker read per issue of the window (~2,300 for 90
        # days), sequential: minutes, not the four-interval default
        max_pass_setting="tracker_links_max_pass_seconds",
        # A namespace with no candidate row runs at boot, not after
        # crc32(name) % 86400 seconds
        owned_tables=True,
    ),
    _Worker(
        "tracker_embed",
        "server.tracker.workers.embed",
        "tracker_embed_enabled",
        "tracker_embed_interval_seconds",
        # the first fill is ~38k rows in batches through the embedder
        # (minutes); the cursor advances per page, so a cut pass resumes
        max_pass_setting="tracker_embed_max_pass_seconds",
        owned_tables=True,
    ),
    _Worker(
        "code_backport_gaps",
        "server.code.workers.backport_gaps",
        "code_backport_gaps_enabled",
        "code_backport_gaps_interval_seconds",
        # The report reads the PR ledger: no ledger, no pass.
        also_requires="code_pr_history_enabled",
        # Paced and budgeted inside the pass: the setting is the ceiling, not the plan
        max_pass_setting="code_backport_gaps_max_pass_seconds",
    ),
    _Worker(
        "code_coverage_notify",
        "server.code.workers.coverage_notify",
        "code_coverage_notify_enabled",
        "code_coverage_notify_interval_seconds",
        also_requires="code_intel_enabled",
        idle_interval="code_coverage_notify_idle_interval_seconds",
    ),
    _Worker(
        "code_coverage_import",
        "server.code.workers.coverage_import",
        "code_coverage_import_enabled",
        "code_coverage_import_interval_seconds",
        also_requires="code_intel_enabled",
        # 64 slices of a nightly run, two source statements each
        max_pass_setting="code_coverage_import_max_pass_seconds",
    ),
)


# How each mode reads in /v1/admin/workers.status and docs/reference/workers.md.
RUNS_UNDER_TEXT: dict[Mode, str] = {
    "clickhouse": "under the ClickHouse memory authority",
    "postgres": "under the Postgres memory authority",
    "cell": "with LOOM_CELL set",
}


def _outside_mode(row: _Worker) -> Mode | None:
    """The mode the row runs under when this process is not in it; None in its mode."""
    from server.core import pg

    if row.runs_under == "cell":
        in_mode = bool(settings.cell)
    else:
        in_mode = row.runs_under in (None, pg.authority())
    return None if in_mode else row.runs_under


def _is_enabled(row: _Worker) -> bool:
    if _outside_mode(row) is not None:
        return False
    if row.enabled is not None and not getattr(settings, row.enabled):
        return False
    return row.also_requires is None or bool(getattr(settings, row.also_requires))


def enabled_workers() -> list[WorkerSpec]:
    """The specs of the enabled rows, in table order. Imports happen here,
    not at module import, so a worker that touches an external service is
    imported only when it is on. Re-reads settings on each call."""
    return [_spec_for(row) for row in _WORKERS if _is_enabled(row)]


def enabled_worker_names() -> list[str]:
    """The names of the enabled rows, in table order, without importing a worker."""
    return [row.name for row in _WORKERS if _is_enabled(row)]


def runs_nowhere_else() -> bool:
    """Whether a worker this process does not run runs nowhere. True under chDB, whose data
    directory one process opens (Settings._check_chdb); false on a server, where a workers
    pod may run what this process does not."""
    return settings.storage == "chdb"


def worker_spec(name: str) -> WorkerSpec:
    """The spec of worker `name`, whether or not this process runs it."""
    return _spec_for(next(row for row in _WORKERS if row.name == name))


def pass_deadline_seconds(name: str) -> float:
    """The deadline the supervisor enforces on a pass of worker `name`."""
    return worker_spec(name).deadline_seconds()


class WorkerMeta(TypedDict):
    enabled: bool
    # The mode the worker runs under when this process is not in it.
    outside_mode: Mode | None
    interval_seconds: int | float
    # The wait after a pass that found no work; None for a worker that has none.
    idle_interval_seconds: int | float | None


def worker_meta() -> dict[str, WorkerMeta]:
    """Enable state and cadence of EVERY worker, disabled ones included —
    what `/v1/admin/workers.status` renders beside the supervised set."""
    return {
        row.name: {
            "enabled": _is_enabled(row),
            "outside_mode": _outside_mode(row),
            "interval_seconds": row.cadence_seconds(),
            "idle_interval_seconds": getattr(settings, row.idle_interval)
            if row.idle_interval
            else None,
        }
        for row in _WORKERS
    }


def worker_descriptions() -> dict[str, str]:
    """What every worker does, in one sentence: the first of its module's docstring, or of
    its pass function's for a row that runs a module another row runs under another
    function than `run_pass`. "" for a worker whose source states none. It reads the
    source files and imports no worker; `docs/reference/workers.md` prints the same
    sentences."""
    shared = {m for m, n in Counter(row.module for row in _WORKERS).items() if n > 1}
    return {
        row.name: _docstring_sentence(
            row.module,
            row.pass_attr if row.module in shared and row.pass_attr != "run_pass" else None,
        )
        for row in _WORKERS
    }


@functools.cache
def _docstring_sentence(module: str, function: str | None) -> str:
    """The first sentence of `module`'s docstring, or of its top-level `function`'s; ""
    when the file cannot be read or parsed, or states none."""
    path = REPO_ROOT / (module.replace(".", "/") + ".py")
    try:
        tree = ast.parse(path.read_text(encoding="utf-8"))
    except (OSError, SyntaxError, ValueError):
        return ""
    if function is None:
        return _first_sentence(ast.get_docstring(tree))
    for node in tree.body:
        if isinstance(node, ast.FunctionDef | ast.AsyncFunctionDef) and node.name == function:
            return _first_sentence(ast.get_docstring(node))
    return ""


def _first_sentence(text: str | None) -> str:
    """The first sentence of a docstring's first paragraph, on one line and at most 200
    characters. The rule is the documentation generator's
    (`scripts/codegen/page_summary.py`, which the server cannot import);
    tests/unit/test_worker_registry_rows.py holds the two together."""
    if not text:
        return ""
    para = " ".join(text.strip().split("\n\n")[0].split())
    # Not after "e.g." or "i.e.", which never end a sentence.
    end = re.search(r"(?<!\.\.)(?<![eE]\.g\.)(?<![iI]\.e\.)(?<=[.!?])\s+(?=[A-Z`*(])", para)
    sentence = (para[: end.start()] if end else para).replace("**", "")
    limit = 200
    if len(sentence) <= limit:
        return sentence
    head = sentence[: limit - 1]
    if sentence[limit - 1] not in " ,;:":  # the cut falls inside a word: drop that word
        head = head.rsplit(" ", 1)[0]
    drop = ",;:—-/ "
    if head.count("`") % 2 and not sentence.count("`") % 2:
        # The cut falls inside a code span: end before it and the bracket around it.
        head, drop = head[: head.rfind("`")], drop + "(["
    return head.rstrip(drop) + "…"


@dataclass(frozen=True)
class OrgPicks:
    """The dotted names of a worker's pick reads, each taking `refused` or `exclude_orgs`
    or calling `org_registry.work_refused` itself, and of the functions that check each
    item with `org_registry.takes_work`."""

    reads: tuple[str, ...]
    checks: tuple[str, ...]


def _picks(reads: str | tuple[str, ...], checks: str | tuple[str, ...] = ()) -> OrgPicks:
    """`checks` defaults to `reads`: one function that reads and checks."""
    reads = (reads,) if isinstance(reads, str) else reads
    checks = (checks,) if isinstance(checks, str) else checks
    return OrgPicks(reads, checks or reads)


# Each worker that takes no org's item, and why.
ORG_FREE_WORKERS: dict[str, str] = {
    "keeper_sweep": "deletes the KeeperMap keys and lease rows a dead process held",
    "adoption_telemetry": "sends the deployment's adoption counts; writes no org's rows",
    "recalibration": "probes the embedder for one deployment-wide row",
    "audit_verifier": "checks the audit log's hashes; its alarm rows are its own findings",
    "erasure_reclaim": "rewrites parts without the rows an erasure already deleted",
    "retention_reconcile": "sets table TTLs, which delete by age",
    "retention_recalc": "recalculates the expiry parts record, so TTLs delete by age",
    "retention_backfill": "writes each row's retention stamps, so TTLs delete by age",
    "retention_restamp": "writes a retention change onto older rows, so TTLs delete by age",
    "document_blob_gc": "deletes originals no live document names",
    "namespace_gc": "erases idle bench namespaces: a deletion",
    "pg_retention_sweep": "deletes rows past their retention, by age",
    "knowledge_pg_retention_sweep": "deletes rows past their retention, by age",
    "pg_payload_clear": "drops payloads ClickHouse's history holds: a deletion",
    "pg_journal_partitions": "adds and drops the journal's empty hourly partitions; no org's rows",
    "orphan_vector_reconcile": "tombstones vectors whose memory is gone: a deletion",
    "delete_version_check": "finishes deletes their writers asked for",
    "erasure_recovery": "resumes erasures their writers asked for: a deletion",
    "knowledge_source_retire": "finishes queued source deletions",
    "worker_account_link_sweep": "undoes account links that did not complete: a deletion",
    "knowledge_retired_purge": (
        "deletes replaced versions of imported-class documents and old tombstones of what"
        " documents derive, by age"
    ),
    "oauth_signin_state_sweep": "deletes expired sign-in keys",
    "org_directory_sync": "writes the org registry itself, from the router's directory",
    "org_backfill": "registers the cell's orgs in the router's directory",
    "org_delete": "erases the orgs a platform admin deleted: a deletion",
    "org_usage_recount": "corrects each org's usage counters from its live rows; no org's rows",
}

_CODE_TIER = _picks("server.code.app.index.compiler_tier.run_tier")

# Every other worker: the reads its pass picks items with, and its per-item checks.
ORG_PICKS: dict[str, OrgPicks] = {
    "identity_index_reconcile": _picks(
        "server.identity.workers.identity_index_reconcile.run_pass",
        "server.identity.workers.identity_index_reconcile._round",
    ),
    "embedding_worker": _picks(
        "server.memory.store.sweeps.find_embedding_stubs",
        "server.memory.workers.embedding.run_pass",
    ),
    "code_calibration": _picks("server.code.workers.calibration._run"),
    "knowledge_ingest": _picks(
        ("server.knowledge.store.pg_jobs.due", "server.knowledge.store.ingestions.due"),
        "server.knowledge.workers.ingest.run_pass",
    ),
    "projection_repair": _picks(
        "server.memory.app.projection_failures.scan_active_projection_failures",
        "server.memory.workers.projection_repair.run_pass",
    ),
    "pg_delivery": _picks(
        "server.memory.store.pg_memory.claim_outbox",
        "server.memory.app.pg_delivery.publish_audit_outbox",
    ),
    "knowledge_pg_delivery": _picks(
        "server.knowledge.store.pg_documents.claim_due",
        "server.knowledge.app.pg_delivery.publish_due",
    ),
    "usage_fold": _picks(
        (
            "server.memory.workers.usage_fold._fold_batch",
            "server.memory.workers.usage_fold.acted_pass",
        )
    ),
    "usage_reconcile": _picks(
        "server.memory.workers.usage_reconcile.run_pass",
        "server.memory.workers.usage_reconcile._step",
    ),
    "curator": _picks(
        "server.memory.store.curator.opted_in", "server.memory.workers.curator._tick"
    ),
    "namespace_reminder": _picks("server.memory.app.reminders.run"),
    "decision_cascade": _picks(
        (
            "server.memory.store.decision_sources.edge_namespaces",
            "server.memory.store.decision_sources.extractor_namespaces",
        ),
        "server.memory.app.decision_cascade.sweep_namespace",
    ),
    "copy_rule_runs": _picks(
        "server.memory.store.copy_rules.due", "server.memory.workers.copy_rule_runs._pass"
    ),
    # A transfer's orgs are known only once its map is read: it waits as a whole. Under the
    # Postgres authority a transfer job's claim takes it whatever its orgs, under no org,
    # and the check sends one an org holds back to wait a pass.
    "instance_transfers": _picks(
        "server.identity.store.instance_transfers.open_transfers",
        "server.cli.instance_jobs._wait_for_orgs",
    ),
    "conflict_resolver": _picks(
        "server.memory.workers.conflict_resolver._queued",
        "server.memory.workers.conflict_resolver._resolve_one",
    ),
    "graph_relink": _picks("server.memory.app.graph_relink.relink"),
    "entity_redecide": _picks(
        "server.memory.store.entity_identity.next_namespace",
        "server.memory.app.entity_redecide._Pass",
    ),
    "sensitivity_sweep": _picks("server.memory.workers.sensitivity_sweep.run_pass"),
    "conversation_titler": _picks(
        "server.knowledge.store.conversations.titler_candidates",
        "server.knowledge.workers.conversation_titler.run_pass",
    ),
    "query_history": _picks("server.knowledge.workers.query_history.run_pass"),
    "knowledge_gaps": _picks("server.knowledge.workers.knowledge_gaps.run_pass"),
    "profile_consolidation": _picks(
        "server.memory.workers.profile_consolidation.run_pass",
        "server.memory.workers.profile_consolidation._fold",
    ),
    "structured_profile": _picks(
        "server.memory.store.profile_schemas.list_active",
        "server.memory.workers.structured_profile.run_pass",
    ),
    "reflection_distill": _picks(
        "server.memory.app.session_outcomes.run_distillation",
        (
            "server.memory.app.session_outcomes.label_sessions",
            "server.memory.app.session_outcomes.distil_contrasts",
        ),
    ),
    "entity_extractor": _picks(
        (
            "server.memory.store.entities.find_unentitied_keys",
            "server.memory.store.entities.find_unentitied_memories",
        ),
        "server.memory.workers.entity_extractor.run_pass",
    ),
    "memory_code_links": _picks(
        (
            "server.memory.app.code_links.link_memories",
            "server.memory.app.event_refs.extract_memories",
            "server.memory.app.code_link_recheck.recheck_all",
        )
    ),
    "code_doc_anchors": _picks(("server.knowledge.app.anchor_pass.follow_all",)),
    "code_doc_anchors_reconcile": _picks(
        (
            "server.knowledge.app.anchor_reconcile.reconcile",
            "server.knowledge.app.link_pass.verify_links",
        ),
        (
            "server.knowledge.app.anchor_reconcile.reconcile",
            "server.knowledge.app.link_pass._step",
        ),
    ),
    "memory_expiry_sweep": _picks(
        "server.memory.store.sweeps.find_expired_candidates", "server.memory.app.expiry.run_pass"
    ),
    "observe_extract": _picks(
        "server.memory.workers.observe_extract.find_ready_sessions",
        "server.memory.workers.observe_extract.run_pass",
    ),
    "extraction_queue": _picks(
        "server.memory.app.extraction_queue.claim_batch",
        "server.memory.workers.extraction_queue.run_pass",
    ),
    "code_ingest": _picks("server.code.app.index.ingest_pass._run"),
    "code_scip_apply": _picks("server.code.workers.scip_apply._run"),
    "code_scip_delta": _CODE_TIER,
    "code_scip_ts_delta": _CODE_TIER,
    "code_scip_py_delta": _CODE_TIER,
    "code_scip_go_delta": _CODE_TIER,
    "code_scip_full": _CODE_TIER,
    "code_crossref": _picks("server.code.workers.crossref.run_pass"),
    "code_pr_history": _picks("server.code.workers.pr_history._run"),
    "knowledge_source_sync": _picks("server.knowledge.app.source_sync.run_sync"),
    "knowledge_source_requests": _picks("server.knowledge.app.source_requests.run_once"),
    "knowledge_vector_index": _picks("server.core.vectors.index.build.run_once"),
    "knowledge_chunk_terms": _picks("server.knowledge.workers.chunk_terms.run_once"),
    "memory_vector_index": _picks(
        ("server.memory.app.vector_index_build.select", "server.core.vectors.index.build.run_once")
    ),
    "knowledge_source_push": _picks("server.knowledge.workers.source_push.run_pass"),
    "code_embed_recovery": _picks(
        "server.code.workers.embed_recovery._run",
        (
            "server.code.workers.embed_recovery._run",
            "server.code.workers.embed_recovery._embed_rows",
            "server.code.workers.embed_recovery._republish",
        ),
    ),
    "entity_communities": _picks("server.memory.app.entity_communities.run_entity_communities"),
    "code_graph_stats": _picks("server.code.workers.graph_stats._run"),
    "tracker_test_daily": _picks("server.tracker.workers.test_daily._run"),
    "code_summary": _picks("server.code.workers.summary._run"),
    "task_lease_sweep": _picks(
        ("server.tasks.store.repo.sweep_candidates", "server.tasks.store.repo.lease_strays"),
        ("server.tasks.app.sweep.sweep_once", "server.tasks.app.sweep.reconcile_leases"),
    ),
    "mcp_session_run_sweep": _picks("server.tasks.app.run._close_each"),
    "task_webhook_deliver": _picks("server.tasks.workers.webhook_deliver.deliver_once"),
    "memory_webhook_deliver": _picks("server.memory.workers.webhook_deliver.deliver_once"),
    "tracker_links": _picks("server.tracker.workers.links._run"),
    "tracker_embed": _picks("server.tracker.workers.embed._run"),
    "code_backport_gaps": _picks("server.code.workers.backport_gaps._run"),
    "code_coverage_notify": _picks(
        "server.code.store.coverage_watches.pending_watches", "server.code.app.watches.notify_once"
    ),
    "code_coverage_import": _picks("server.code.workers.coverage_import.run_pass"),
}

# The publication lanes (server/memory/app/pg_lanes.py) follow the same rule: their claim
# leaves out the refused orgs and each pass step checks its claims (`_Pass.takes`).
LANE_PICKS = _picks(
    "server.memory.store.pg_memory.claim_due", "server.memory.app.pg_delivery._Pass"
)

# Every other server function or statement constant that holds SKIP LOCKED, and why it
# is no pick: a new Postgres claim cannot go unlisted.
NOT_PICKS: dict[str, str] = {
    "server.core.idempotency.sweep_expired": "deletes expired keys",
    "server.core.jobs._SWEEP_ENQUEUED": "deletes jobs enqueued before their retention",
    "server.core.jobs._SWEEP_EXPIRED": "deletes jobs a retention past their expiry",
    "server.core.jobs._SWEEP_FINISHED": "deletes jobs finished before their retention",
    "server.core.jobs._TAKE": "takes by id what `jobs.claim` picked past the refused orgs",
    "server.core.scan_slots.CLAIM_SQL": "takes a scan slot for a search, no queued work",
    "server.erasure.store.pg_ledger.sweep": "deletes ledger rows by age",
    "server.knowledge.store.pg_documents.sweep_erasure_evidence": "deletes old evidence",
    "server.knowledge.store.pg_documents.sweep_settled": "deletes settled deliveries",
    "server.knowledge.store.pg_jobs._EXPIRE": "deletes expired jobs",
    "server.knowledge.store.pg_jobs._TAKE": "takes by key a job `pg_jobs.due` read",
    "server.memory.store.pg_memory.clear_payloads": "drops payloads ClickHouse holds",
    "server.memory.store.pg_memory.sweep_erasure_evidence": "deletes old evidence",
    "server.memory.store.pg_memory.sweep_settled": "deletes settled deliveries",
    "server.memory.store.pg_memory.sweep_staged": "deletes staged vectors no delivery owes",
}

_MEMORY_RETENTION = ("server.memory.workers.pg_retention_sweep",)
_KNOWLEDGE_RETENTION = ("server.knowledge.workers.pg_retention_sweep",)
_ORG_DELETE = ("server.erasure.app.org_delete",)

# The Postgres writes only leader-run code sends (a worker pass or a leader duty, never a
# request, a CLI, a bench or a gate), each with the modules that may reference it: every
# function on the path from a worker or a duty to a statement fenced by the workers
# election's term (`server.core.election_fence`), so a deposed term's write matches nothing.
# tests/unit/test_election_fence_census.py holds the forms and the references.
LEADER_WRITES: dict[str, tuple[str, ...]] = {
    "server.core.leases.sweep_dead_keys": ("server.workers.keeper_sweep",),
    "server.core.org_registry.sweep_readers": ("server.core.instances",),
    # The cell heartbeat sweep, which the leader's beat (`tick`, its own module) runs.
    "server.core.instances._prune": (),
    "server.erasure.store.pg_ledger.sweep": ("server.erasure.workers.recovery",),
    "server.erasure.store.pg_ledger.backfill": ("server.erasure.workers.recovery",),
    "server.memory.store.pg_memory.clear_payloads": ("server.memory.workers.pg_payload_clear",),
    "server.memory.store.pg_memory.fold_usage": (
        "server.memory.workers.usage_fold",
        "server.memory.workers.usage_reconcile",
    ),
    "server.core.idempotency.sweep_expired": _MEMORY_RETENTION,
    "server.memory.store.pg_memory.sweep_erasure_evidence": _MEMORY_RETENTION,
    "server.memory.store.pg_memory.sweep_settled": _MEMORY_RETENTION,
    "server.memory.store.pg_memory.sweep_staged": _MEMORY_RETENTION,
    "server.knowledge.store.pg_documents.sweep_erasure_evidence": _KNOWLEDGE_RETENTION,
    "server.knowledge.store.pg_documents.sweep_settled": _KNOWLEDGE_RETENTION,
    "server.knowledge.store.pg_jobs.expire": _KNOWLEDGE_RETENTION,
    # In the instance_transfers worker's pass (`_clear_leftovers`).
    "server.identity.store.pg_transfers.sweep": ("server.cli.instance_jobs",),
    "server.core.jobs.sweep_expired": ("server.identity.store.pg_transfers",),
    # No caller yet: a first one is named here.
    "server.core.jobs.sweep": (),
    "server.core.jobs.sweep_enqueued": (),
    "server.core.usage_counts.uncount": ("server.identity.workers.org_usage_recount",),
    "server.identity.store.org_replica.require": ("server.identity.workers.org_backfill",),
    "server.identity.store.org_replica.mark_backfilled": ("server.identity.workers.org_backfill",),
    "server.erasure.app.org_delete.run": ("server.erasure.workers.org_delete",),
    "server.erasure.store.org_deletions.start": _ORG_DELETE,
    "server.erasure.store.org_deletions.save": _ORG_DELETE,
    # These two write only on the `conn` of the batch's fenced transaction.
    "server.erasure.store.org_deletions.raise_quiet": _ORG_DELETE,
    "server.erasure.store.org_scope.delete_pg_batch": _ORG_DELETE,
}

# The Postgres writes leader-run code sends that LEADER_WRITES leaves out, and why: (a) a
# sender that runs no term sends it too, and a fence would make it match nothing; (b) a
# claim of its own orders it against a later writer; (c) DDL whose overlapping passes are
# harmless. A new leader-only write is fenced, or named here with its reason.
UNFENCED_LEADER_WRITES: dict[str, str] = {
    "server.memory.store.pg_memory.claim_due": (
        "no leader write: every serving process's publication lanes and a write's admission "
        "help claim deliveries, under a SKIP LOCKED claim and its lease"
    ),
    "server.memory.store.pg_memory.complete": (
        "no leader write: the completion of a lane's or an admission's claim, or a commit's own"
    ),
    "server.knowledge.store.pg_documents.claim_due": (
        "(a) `loom reconcile` claims deliveries too; (b) a SKIP LOCKED claim and its lease"
    ),
    "server.knowledge.store.pg_documents.complete": (
        "(a, b) the completion of a `claim_due` claim, by its token"
    ),
    "server.identity.store.org_replica.apply": (
        "(a) `loom cell restore` sends it too; a row lands only above the version held, and "
        "the cursor moves only forward within a generation"
    ),
    "server.core.usage_counts.recount": (
        "(a) `loom org-usage recount` sends it too; an advisory lock orders recounts of a pair"
    ),
    "server.erasure.store.pg_ledger.abandon": (
        "(a) the erasure replay sends it too; it writes only a row neither completed nor abandoned"
    ),
    "server.identity.store.pg_transfers.fail": "(a) a request's write a worker reaches too",
    "server.memory.store.pg_memory.claim_outbox": "(b) the claim's `due_at` bound",
    "server.memory.store.pg_memory.drop_outbox": "(b) under a `claim_outbox` claim",
    "server.memory.store.pg_memory.fail_outbox": "(b) under a `claim_outbox` claim",
    "server.core.jobs._TAKE": "(b) a job's claim: a run writes under the job's token",
    "server.core.jobs.renewed": "(b) a run's writes, each under the job's token",
    "server.knowledge.store.pg_jobs._TAKE": "(b) a job's claim, by its lease",
    "server.cli.instance_jobs._run": "(b) a ledger transfer's run, under its lease",
    "server.memory.store.pg_journal.add_partition": "(c) DDL: two passes at once are harmless",
    "server.memory.store.pg_journal.drop_empty": "(c) DDL: two passes at once are harmless",
    "server.core.scan_slots.CLAIM_SQL": "no leader write: a search's scan slot",
}
