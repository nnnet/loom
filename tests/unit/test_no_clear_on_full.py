"""Request-path caches are bounded `TtlCache`s that drop one entry at a time.

Four walks of server/, extractor/ and source_worker/, each with an allowlist: a cache is
converted, never listed, and a map that is no cache is listed with why it stays small. A
site not listed fails, and so does a listed one that no longer matches.

1. Clear-on-full: an `if` or `while` whose test calls `len(E)` and whose body calls
   `E.clear()`. A full cache that empties itself sends every key's next request to its
   miss read at once.
2. Maps with no bound: a module-level empty dict or set that a function writes into,
   in a module that never calls `len()` on it. Each listed one carries a reason that
   starts with a tag saying why it stays small.
3. Every `TtlCache(` call in server/ is a module-level assignment and passes `name=`
   as a string literal no other call uses, the names are `CACHE_NAMES`, and the ones
   whose `maxsize` is a lambda (a setting of their own) are `OWN_SETTING_CAPS`.
4. Hand-written evictions: `E.popitem(last=False)`, `E.pop(next(iter(E)))` and
   `del E[next(iter(E))]`, and a pop or `del` from E of a key that `min(E, ...)` or a
   loop over `sorted(E, ...)` picked, outside server/core/ttl_cache.py.
   `loom.cache.evictions` cannot see them.
"""

from __future__ import annotations

import ast
from pathlib import Path

import pytest

from server.core.ttl_cache import CACHE_NAMES, OWN_SETTING_CAPS

ROOT = Path(__file__).resolve().parents[2]
ROOTS = ("server", "extractor", "source_worker")

# Census 1. A site stays when it is not a cache, when a miss does no I/O and changes no
# answer, or when it is a leader-local worker map off the request path.
CLEAR_ON_FULL: dict[str, str] = {
    "server/cli/instance_import.py::rows": "a write batch flushed at _BATCH, not a cache",
    "server/code/app/index/sandbox.py::buf": "an output buffer dropped past its limit",
    "server/core/runtime_overrides.py::_unparsed": "a warn-once set: a clear repeats a log line",
    "server/erasure/store/steps_pg.py::batch": "one call's capture batch, flushed at 1000 rows",
    "server/llm/client.py::cache": "built clients per override model: a miss reads nothing",
    "server/core/ratelimit_shared.py::self._memo": "a slot-index memo: a miss rehashes",
    "server/observability/otel_exporters.py::self._last": "metric-point dedup",
    "server/workers/holds.py::self._until": "prunes expired holds first; worker-local",
    "server/memory/workers/conflict_resolver.py::attempts": "a leader-local worker counter",
    "server/memory/workers/entity_extractor.py::_parse_fail_streaks": "a leader-local counter",
    "server/code/app/index/pass_fetch.py::_REFUSED_ONCE": "refused shas, in the ingest pass",
}

_IN_FLIGHT = "in-flight: an entry leaves when its task, lock holder or read ends"
_CODE_KEYED = "code-keyed: keys come from the code or the deployment's configuration"
_PER_ORG = "per-org: one entry per org this process served"
_PER_MIRROR = "per-mirror: keyed by a mirror directory on this host"
_OWED = "owed: an entry is work still to do, and leaves when its flush does it"
_PRUNED = "in-flight: a wait, refusal or scan of the leader's pass, pruned at each pass once over"
_REPLACED = (
    "replaced: a worker's last good read, replaced whole by the next, never larger than one read"
)
TAGS = ("in-flight:", "owed:", "code-keyed:", "per-org:", "per-mirror:", "replaced:")

# Census 2. A map keyed by a namespace, subject, consumer, session, agent, query or
# commit fits no tag, so it is a TtlCache instead, unless it holds a worker's last good
# read whole (`replaced:`), which is no larger than that read.
UNBOUNDED: dict[str, str] = {
    "server/assistant/app/runtime.py::_running": _IN_FLIGHT,
    "server/auth/aliases.py::_GENERATION": "per-org: a change count, never dropped (a lower one could equal an in-flight read's)",
    "server/auth/attempts.py::_blocks": "code-keyed: one block per attempt kind the code names",
    "server/auth/attempts.py::_refused_at": "code-keyed: one time per attempt kind the code names",
    "server/auth/authz.py::_forgets": "per-org: a forget count, never dropped (a lower one could equal an in-flight read's)",
    "server/auth/issuer_keys.py::_fetching": _IN_FLIGHT,
    "server/auth/keyring.py::_warned": _CODE_KEYED,
    "server/auth/machines.py::_discovered": "code-keyed: the issuers of the trusts an operator registered",
    "server/auth/oauth.py::_exchanging": _IN_FLIGHT,
    "server/auth/oauth.py::_refused_logged_at": _CODE_KEYED,
    "server/auth/tenancy.py::_held": _PER_ORG,
    "server/core/org_registry.py::_legacy": "per-org: the cell's live orgs marked legacy_name",
    "server/boot.py::_BOOT_TASKS": _IN_FLIGHT,
    "server/boot.py::_WARM": _CODE_KEYED,
    "server/clients/_http.py::_ca_clients": _CODE_KEYED,
    "server/code/app/common.py::_ASK_CACHE_COUNTERS": _CODE_KEYED,
    "server/code/app/common.py::_TRACE_TASKS": _IN_FLIGHT,
    "server/code/app/commit_cache.py::_RUNNING": _IN_FLIGHT,
    "server/code/app/index/bootstrap.py::_CHMOD_FAILED": _PER_MIRROR,
    "server/code/app/index/bootstrap.py::_MIRROR_JOBS": _PER_MIRROR,
    "server/code/app/index/compiler_tier.py::_unshared_logged": _PER_MIRROR,
    "server/code/app/index/compiler_tier.py::_last_runs": "code-keyed: a configured entry a compiler tier runs here, pruned to them at each pass",
    "server/code/app/index/maintainers.py::_UNSYNCED": "code-keyed: an operator entry whose sync waited for the registry's first read",
    "server/code/app/index/mirrors.py::_QUEUED": "in-flight: a mirror leaves when its clone starts",
    "server/code/app/index/mirrors.py::_MERGE_BELOW": "per-mirror: a ledger-merge cursor per mirror and entry on this host",
    "server/code/app/index/pass_fetch.py::_EXTRA_FETCHED_AT": _PER_MIRROR,
    "server/code/app/index/pass_fetch.py::_FETCHED_THIS_PASS": "in-flight: emptied at each pass's start",
    "server/code/app/index/pass_fetch.py::_PR_HEADS_FETCHED_AT": _PER_MIRROR,
    "server/code/app/index/pass_fetch.py::_UNPINNED": _PER_MIRROR,
    "server/code/app/index/shards.py::_unkept_since": "code-keyed: a configured entry's mirror, pruned to them at each sweep",
    "server/code/app/index/tier_health.py::_HELD": "per-mirror: a not-due tier of an entry this host indexes, dropped when the entry is forgotten",
    "server/code/app/index/pr_overlay.py::_RUNNING": _IN_FLIGHT,
    "server/code/app/index_status.py::_ledger_passes_inflight": _IN_FLIGHT,
    "server/code/app/index_status.py::_status_refreshing": _IN_FLIGHT,
    "server/code/app/search/vector.py::_DEFAULT_VECTOR_MODEL_WARNED": _CODE_KEYED,
    "server/code/domain/index/repos.py::_config_errors_logged": _CODE_KEYED,
    "server/code/domain/index/repos.py::_skipped_logged": _CODE_KEYED,
    "server/code/workers/embed_recovery.py::_key_refused_since": "per-org: an org the provider refused, all dropped when the first one's wait ends",
    "server/code/workers/embed_recovery.py::_unpublished": _OWED,
    "server/code/workers/embed_recovery.py::_watermark": "code-keyed: one watermark per table",
    "server/code/workers/pr_history.py::_searched": "code-keyed: the GitHub tokens the deployment configures",
    "server/core/background.py::_buffer_drainers": _CODE_KEYED,
    "server/core/background.py::_registered_tasks": _IN_FLIGHT,
    "server/core/ch.py::_COLUMN_TYPES": _CODE_KEYED,
    "server/core/ch.py::_PROJECTION_WARNED": _CODE_KEYED,
    "server/core/ch_schema_guard.py::_SCHEMA_GUARD_WARNED": _CODE_KEYED,
    "server/core/errors.py::_LOOM_CODES": _CODE_KEYED,
    "server/core/errors.py::_logged_at": _CODE_KEYED,
    "server/core/fail_open.py::_FAIL_OPEN_LAST_LOG": _CODE_KEYED,
    "server/core/fail_open.py::_FAIL_OPEN_SINCE_LOG": _CODE_KEYED,
    "server/core/fail_open.py::_FAIL_OPEN_TOTAL": _CODE_KEYED,
    "server/core/grant_cache.py::_generation": "per-org: a change count per (org, kind), never dropped",
    "server/core/grant_cache.py::_marks": "per-org: a watermark mark per (org, kind), never dropped",
    "server/core/grant_cache.py::_running": _IN_FLIGHT,
    "server/core/grant_cache.py::_seen": "per-org: a change count per (org, kind), never dropped",
    "server/core/grant_cache.py::_warned": _CODE_KEYED,
    "server/core/namespace_write_marks.py::_pending": _OWED,
    "server/core/org_quota.py::_limits": "per-org: an org's own limits, rebuilt from each override snapshot",
    "server/core/org_quota.py::_unusable": _CODE_KEYED,
    "server/core/readiness.py::_CHECKS": _CODE_KEYED,
    "server/core/rmt_carry.py::_TABLES": _CODE_KEYED,
    "server/core/rmt_carry.py::_WARNED": _CODE_KEYED,
    "server/core/rmt_carry.py::_prints": "in-flight: an entry leaves when its generation's writes end",
    "server/core/runtime_files.py::_pruned": _CODE_KEYED,
    "server/core/runtime_overrides.py::_own": _CODE_KEYED,
    "server/core/schema/status.py::_created_cache": _CODE_KEYED,
    "server/core/settings_overrides.py::_applied": _CODE_KEYED,
    "server/core/settings_overrides.py::_assigned": _CODE_KEYED,
    "server/core/settings_overrides.py::_started_with": _CODE_KEYED,
    "server/core/settings_overrides.py::_warned": _CODE_KEYED,
    "server/core/tenant_slots.py::_VECTOR_SCANS": _PER_ORG,
    "server/core/tenant_slots.py::_inflight_overrides": _CODE_KEYED,
    "server/core/tenant_slots.py::_unusable": _CODE_KEYED,
    "server/core/vectors/patch_parts.py::_cache": "code-keyed: one reading per table",
    "server/core/vectors/index/state.py::_cache": _PER_ORG,
    "server/core/vectors/index/state.py::_fleet": "code-keyed: one beat per index spec",
    "server/core/vectors/index/state.py::_verified": _PER_ORG,
    "server/embedding/_cache.py::_INFLIGHT": _IN_FLIGHT,
    "server/embedding/embedder.py::_secondary": _CODE_KEYED,
    "server/erasure/app/saga.py::_DETACHED": _IN_FLIGHT,
    "server/erasure/store/health.py::_OTEL_INDEX_CACHE": "code-keyed: one entry per telemetry database",
    "server/erasure/workers/retention_restamp.py::_refusals": _CODE_KEYED,
    "server/identity/app/history_policy.py::_count_tasks": _IN_FLIGHT,
    "server/identity/app/namespace_classification.py::_cache": _PER_ORG,
    "server/identity/app/namespace_classification.py::_closed": _PER_ORG,
    "server/identity/app/namespace_kinds.py::_cache": _PER_ORG,
    "server/identity/app/restricted_access.py::_TASKS": _IN_FLIGHT,
    "server/identity/app/retention_stamp.py::_INFLIGHT": _IN_FLIGHT,
    "server/identity/workers/org_usage_recount.py::_passed_over": "per-org: an org's recount that timed out, dropped when its retry is due",
    "server/insights/app/analysis.py::_running": _PER_ORG,
    "server/insights/app/provider_barrier.py::_sweep_stale": "in-flight: a sweep pass's blockers, emptied when the pass ends",
    "server/insights/workers/usage_cost_rollup.py::_retry_at": "owed: an hour still to roll up, dropped once rolled up or past LOOKBACK",
    "server/knowledge/app/copy_freshness.py::_reading": _IN_FLIGHT,
    "server/knowledge/app/extractors.py::_declared": _CODE_KEYED,
    "server/knowledge/app/extractors.py::_unreadable": _CODE_KEYED,
    "server/knowledge/app/grep.py::_ORG_SLOTS": "in-flight: an org's running knowledge.grep calls, deleted when the count returns to 0",
    "server/knowledge/app/lexical_leg.py::_COUNTERS": _CODE_KEYED,
    "server/knowledge/workers/chunk_terms.py::_INSTRUMENTS": _CODE_KEYED,
    "server/llm/customer.py::_logged_at": _CODE_KEYED,
    "server/llm/gateway.py::_logged_at": "code-keyed: one entry per gateway status and code",
    "server/llm/traits.py::_TRAITS": _CODE_KEYED,
    "server/memory/app/after_write.py::_SCOPES": _IN_FLIGHT,
    "server/memory/app/after_write.py::_TASKS": _IN_FLIGHT,
    "server/memory/app/blacklist_guard.py::_covered": "per-org: a policy generation the pattern cache covers, per policy scope",
    "server/memory/app/blacklist_guard.py::_org_slots": _PER_ORG,
    "server/memory/app/blacklist_guard.py::_pending_hits": _OWED,
    "server/memory/app/code_grounding.py::_WARNED": _CODE_KEYED,
    "server/memory/app/decision_cascade.py::_DISCOVERED": _REPLACED,
    "server/memory/app/definition_disputes.py::_locating": _IN_FLIGHT,
    "server/memory/app/graph_settle.py::_owed": _OWED,
    "server/memory/app/graph_settle.py::_settling": _IN_FLIGHT,
    "server/memory/app/graph_write_marks.py::_projecting": _IN_FLIGHT,
    "server/memory/app/graph_write_marks.py::_unrecorded": _OWED,
    "server/memory/app/intent_marks.py::_pending": _OWED,
    "server/memory/app/pg_delivery.py::_partitions": "code-keyed: one entry per sent table",
    "server/memory/app/pipeline.py::_REGISTRY": _CODE_KEYED,
    "server/memory/app/scope_ended.py::_reading": _IN_FLIGHT,
    "server/memory/app/search/user_contradicted.py::_LOADING": _IN_FLIGHT,
    "server/memory/app/worklist.py::_next": _IN_FLIGHT,
    "server/memory/app/worklist.py::_running": _IN_FLIGHT,
    "server/memory/app/worklist.py::_waiting": _IN_FLIGHT,
    "server/memory/store/usage.py::_IN_FLIGHT": _IN_FLIGHT,
    "server/memory/workers/structured_profile.py::_backoff": _PRUNED,
    "server/memory/workers/structured_profile.py::_namespace_backoff": _PRUNED,
    "server/memory/workers/structured_profile.py::_refused": _PRUNED,
    "server/memory/workers/structured_profile.py::_scans": _PRUNED,
    "server/memory/workers/webhook_deliver.py::_warned_missing_secret": _CODE_KEYED,
    "server/observability/audit.py::_dropped": _CODE_KEYED,
    "server/observability/budget.py::_loading": _IN_FLIGHT,
    "server/observability/budget.py::_waiting": "in-flight: stale keys the background read takes within a second",
    "server/observability/events_stream.py::_dropped": _CODE_KEYED,
    "server/observability/instance.py::_cache": _CODE_KEYED,
    "server/observability/metrics_gauges.py::_worker_failure_streaks": _CODE_KEYED,
    "server/observability/metrics_gauges.py::_worker_partial_failures": _CODE_KEYED,
    "server/observability/metrics_gauges.py::_repair_walk_started": _CODE_KEYED,
    "server/observability/metrics_gauges.py::_code_tier_sweeps": "code-keyed: one per compiler tier and scope",
    "server/observability/metrics_gauges.py::_code_mirror_bytes": "code-keyed: one per other workers pod, replaced whole each host round",
    "server/observability/metrics_gauges.py::_lineage_lags": "code-keyed: one per decision cascade gauge",
    "server/observability/provider_health.py::_state": _CODE_KEYED,
    "server/observability/usage_meter.py::_totals": "per-org: a total per (org, day, meter), dropped after its day once flushed",
    "server/settings/_loaded.py::LOADING": _CODE_KEYED,
    "server/storage/retention_state.py::_published_at": _CODE_KEYED,
    "server/storage/retention_state.py::_readings": _CODE_KEYED,
    "server/tasks/app/budget_notifications.py::_serial": _PER_ORG,
    "server/tasks/app/wakeups.py::_waiters": _IN_FLIGHT,
    "server/tasks/store/runs.py::_keeper_errors_logged": _CODE_KEYED,
    "server/tasks/workers/webhook_deliver.py::_warned_missing_secret": _CODE_KEYED,
    "server/tracker/app/similar.py::_BACKGROUND": _IN_FLIGHT,
    "server/tracker/domain/sources.py::_warned": _CODE_KEYED,
    "source_worker/loom_source_worker/sync.py::_claim_failed_logged_at": _CODE_KEYED,
}

# Census 4.
HAND_WRITTEN_LRU: dict[str, str] = {
    "server/core/ratelimit.py::buckets": "limiter: per-key state of a rate limiter",
    "server/router/limits.py::self._calls": "limiter: per-key state of a rate limiter",
    "server/clients/slack.py::times": "limiter: per-token pacing of Slack's rate limits",
    "server/router/app.py::self._placed": "per-org: one placement per org the router routes",
    "server/core/org_quota.py::_hints": "per-org: the orgs seen at a limit; a dropped one is refused at its commit instead",
    "server/code/app/anchor_reads.py::self": "a parsed-file map built per follow pass",
    "server/memory/app/decision_cascade.py::_SEEN": (
        "the lineage worker's last backfill of each namespace, at most SEEN_MAX: a dropped"
        " one costs one extra backfill"
    ),
}


def _trees() -> list[tuple[str, ast.Module]]:
    out = []
    for root in ROOTS:
        for path in sorted((ROOT / root).rglob("*.py")):
            out.append((path.relative_to(ROOT).as_posix(), ast.parse(path.read_text(), str(path))))
    return out


def clear_on_full(rel: str, tree: ast.Module) -> set[str]:
    found = set()
    for node in ast.walk(tree):
        if not isinstance(node, (ast.If, ast.While)):
            continue
        measured = {
            ast.unparse(c.args[0])
            for c in ast.walk(node.test)
            if isinstance(c, ast.Call)
            and isinstance(c.func, ast.Name)
            and c.func.id == "len"
            and len(c.args) == 1
            and isinstance(c.args[0], (ast.Name, ast.Attribute))
        }
        for stmt in node.body:
            for c in ast.walk(stmt):
                if (
                    isinstance(c, ast.Call)
                    and isinstance(c.func, ast.Attribute)
                    and c.func.attr == "clear"
                    and not c.args
                    and ast.unparse(c.func.value) in measured
                ):
                    found.add(f"{rel}::{ast.unparse(c.func.value)}")
    return found


def _empty_map(value: ast.expr | None) -> bool:
    if isinstance(value, ast.Dict):
        return not value.keys
    if not isinstance(value, ast.Call):
        return False
    func = value.func
    name = func.id if isinstance(func, ast.Name) else getattr(func, "attr", "")
    if name == "defaultdict":
        return True
    return name in ("dict", "set", "OrderedDict") and not value.args and not value.keywords


def unbounded_maps(rel: str, tree: ast.Module) -> set[str]:
    maps = set()
    for node in tree.body:
        if isinstance(node, ast.Assign) and len(node.targets) == 1:
            target, value = node.targets[0], node.value
        elif isinstance(node, ast.AnnAssign):
            target, value = node.target, node.value
        else:
            continue
        if isinstance(target, ast.Name) and _empty_map(value):
            maps.add(target.id)
    if not maps:
        return set()
    measured, written = set(), set()
    for node in ast.walk(tree):
        if (
            isinstance(node, ast.Call)
            and isinstance(node.func, ast.Name)
            and node.func.id == "len"
            and node.args
            and isinstance(node.args[0], ast.Name)
        ):
            measured.add(node.args[0].id)
    for fn in ast.walk(tree):
        if not isinstance(fn, (ast.FunctionDef, ast.AsyncFunctionDef)):
            continue
        for node in ast.walk(fn):
            if isinstance(node, (ast.Assign, ast.AugAssign, ast.AnnAssign)):
                targets = node.targets if isinstance(node, ast.Assign) else [node.target]
                for target in targets:
                    for sub in ast.walk(target):
                        if isinstance(sub, ast.Subscript) and isinstance(sub.value, ast.Name):
                            written.add(sub.value.id)
            if (
                isinstance(node, ast.Call)
                and isinstance(node.func, ast.Attribute)
                and node.func.attr in ("add", "setdefault", "update")
                and isinstance(node.func.value, ast.Name)
            ):
                written.add(node.func.value.id)
    return {f"{rel}::{name}" for name in (maps & written) - measured}


def cache_calls(rel: str, tree: ast.Module) -> list[tuple[str, str | None, bool, bool]]:
    """(where, name literal or None, built at module level, `maxsize` a lambda) of each
    `TtlCache(` call."""
    top = set()
    for node in tree.body:
        if isinstance(node, (ast.Assign, ast.AnnAssign)) and isinstance(node.value, ast.Call):
            top.add(id(node.value))
    out = []
    for node in ast.walk(tree):
        if isinstance(node, ast.Call) and getattr(node.func, "id", "") == "TtlCache":
            kw = {k.arg: k.value for k in node.keywords}
            name = kw.get("name")
            literal = name.value if isinstance(name, ast.Constant) else None
            own = isinstance(kw.get("maxsize"), ast.Lambda)
            out.append((f"{rel}:{node.lineno}", literal, id(node) in top, own))
    return out


def _map_of(node: ast.expr) -> str:
    """`E` of `E`, `E.items()` or `E.keys()`."""
    if isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute):
        node = node.func.value
    return ast.unparse(node)


def _picked_from(node: ast.expr, picked: dict[str, str]) -> str | None:
    """The map whose oldest entry `node` names: `min(E, ...)`, or a name that `min(E, ...)`
    or a loop over `sorted(E, ...)` bound in the same function."""
    if isinstance(node, ast.Name):
        return picked.get(node.id)
    if isinstance(node, ast.Call) and getattr(node.func, "id", "") == "min" and node.args:
        return _map_of(node.args[0])
    return None


def _picked_evictions(rel: str, fn: ast.AST) -> set[str]:
    """Each map in `fn` that a pop or `del` drops the key `_picked_from` names from."""
    picked: dict[str, str] = {}
    for node in ast.walk(fn):
        if isinstance(node, ast.Assign) and isinstance(node.targets[0], ast.Name):
            if (held := _picked_from(node.value, {})) is not None:
                picked[node.targets[0].id] = held
        if isinstance(node, (ast.For, ast.AsyncFor)) and isinstance(node.target, ast.Name):
            it = node.iter.value if isinstance(node.iter, ast.Subscript) else node.iter
            if isinstance(it, ast.Call) and getattr(it.func, "id", "") == "sorted" and it.args:
                picked[node.target.id] = _map_of(it.args[0])
    found = set()
    for node in ast.walk(fn):
        dropped: list[tuple[ast.expr, ast.expr]] = []
        if isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute) and node.args:
            if node.func.attr == "pop":
                dropped.append((node.func.value, node.args[0]))
        if isinstance(node, ast.Delete):
            dropped += [(t.value, t.slice) for t in node.targets if isinstance(t, ast.Subscript)]
        for held, key in dropped:
            if _picked_from(key, picked) == ast.unparse(held):
                found.add(f"{rel}::{ast.unparse(held)}")
    return found


def hand_written_lrus(rel: str, tree: ast.Module) -> set[str]:
    found = set()
    for fn in ast.walk(tree):
        if isinstance(fn, (ast.FunctionDef, ast.AsyncFunctionDef)):
            found |= _picked_evictions(rel, fn)
    for node in ast.walk(tree):
        if isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute):
            held = ast.unparse(node.func.value)
            oldest = f"next(iter({held}))"
            if node.func.attr == "popitem" and any(
                k.arg == "last" and isinstance(k.value, ast.Constant) and k.value.value is False
                for k in node.keywords
            ):
                found.add(f"{rel}::{held}")
            if node.func.attr == "pop" and node.args and ast.unparse(node.args[0]) == oldest:
                found.add(f"{rel}::{held}")
        if isinstance(node, ast.Delete):
            for target in node.targets:
                if isinstance(target, ast.Subscript):
                    held = ast.unparse(target.value)
                    if ast.unparse(target.slice) == f"next(iter({held}))":
                        found.add(f"{rel}::{held}")
    return found


TREES = _trees()


def _found(walk) -> set[str]:  # type: ignore[no-untyped-def]
    out: set[str] = set()
    for rel, tree in TREES:
        out |= walk(rel, tree)
    return out


def _check(found: set[str], allowed: dict[str, str]) -> None:
    unlisted = sorted(found - set(allowed))
    stale = sorted(set(allowed) - found)
    assert not unlisted, f"a cache that must be a bounded TtlCache: {unlisted}"
    assert not stale, f"listed but no longer found, remove: {stale}"


def test_no_cache_empties_itself_when_full() -> None:
    _check(_found(clear_on_full), CLEAR_ON_FULL)


def test_every_unbounded_module_map_says_why_it_stays_small() -> None:
    _check(_found(unbounded_maps), UNBOUNDED)
    untagged = [k for k, why in UNBOUNDED.items() if not why.startswith(TAGS)]
    assert not untagged, f"a reason starts with one of {TAGS}: {untagged}"


def test_every_ttl_cache_is_built_once_under_its_own_name() -> None:
    calls = [c for rel, tree in TREES if rel.startswith("server/") for c in cache_calls(rel, tree)]
    unnamed = [where for where, name, _, _ in calls if name is None]
    nested = [where for where, _, top, _ in calls if not top]
    names = [name for _, name, _, _ in calls if name is not None]
    repeated = sorted({n for n in names if names.count(n) > 1})
    assert not unnamed, f"pass name= as a string literal: {unnamed}"
    assert not nested, f"build a TtlCache at module level: {nested}"
    assert not repeated, f"a cache name used twice: {repeated}"
    assert set(names) == CACHE_NAMES, (
        f"CACHE_NAMES lacks {sorted(set(names) - CACHE_NAMES)}, "
        f"names no cache {sorted(CACHE_NAMES - set(names))}"
    )
    own = {name for _, name, _, own in calls if own}
    assert own == OWN_SETTING_CAPS, f"maxsize a lambda: {sorted(own)}"


def test_no_hand_written_lru_outside_the_cache() -> None:
    found = {k for k in _found(hand_written_lrus) if not k.startswith("server/core/ttl_cache.py")}
    _check(found, HAND_WRITTEN_LRU)


def _walk(source: str, walk):  # type: ignore[no-untyped-def]
    return walk("planted.py", ast.parse(source))


@pytest.mark.parametrize(
    "source",
    [
        "def f():\n    if len(X) > 8:\n        X.clear()\n",
        "def f(k):\n    if k not in X and len(X) >= 8:\n        X.clear()\n",
        "def f(r):\n    if len(X) + len(r) > 8:\n        X.clear()\n",
    ],
)
def test_a_planted_clear_on_full_is_found(source: str) -> None:
    assert _walk(source, clear_on_full) == {"planted.py::X"}


@pytest.mark.parametrize(
    "source",
    [
        "_X: dict[tuple[str, str], int] = {}\ndef f(k):\n    _X[k] = 1\n",
        "_X = set()\ndef f(k):\n    _X.add(k)\n",
    ],
)
def test_a_planted_unbounded_map_is_found(source: str) -> None:
    assert _walk(source, unbounded_maps) == {"planted.py::_X"}
    assert _walk(source + "def g():\n    return len(_X)\n", unbounded_maps) == set()


def test_a_planted_ttl_cache_without_a_name_or_inside_a_function_is_found() -> None:
    source = 'A = TtlCache(1.0)\ndef f():\n    return TtlCache(1.0, name="x", maxsize=lambda: 2)\n'
    assert [(name, top, own) for _, name, top, own in _walk(source, cache_calls)] == [
        (None, True, False),
        ("x", False, True),
    ]


@pytest.mark.parametrize(
    "source",
    [
        "def f():\n    X.popitem(last=False)\n",
        "def f():\n    X.pop(next(iter(X)))\n",
        "def f():\n    X.pop(min(X, key=lambda k: X[k][0]), None)\n",
        "def f():\n    old = min(X, key=X.get)\n    del X[old]\n",
        "def f():\n    for k in sorted(X, key=X.get)[:8]:\n        X.pop(k, None)\n",
    ],
)
def test_a_planted_hand_written_lru_is_found(source: str) -> None:
    assert _walk(source, hand_written_lrus) == {"planted.py::X"}


def test_a_stale_entry_fails() -> None:
    with pytest.raises(AssertionError, match="no longer found"):
        _check(set(), {"planted.py::X": "gone"})
