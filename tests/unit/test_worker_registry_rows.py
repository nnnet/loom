"""Each row of the worker registry names real settings, and a worker that is
switched off is never imported.

`test_worker_registry_snapshot` pins the specs the rows build. These tests
pin the rows themselves: the switch and cadence names are Settings fields of
the right kind (a string that names nothing would only fail when the worker
is enabled), and `enabled_workers()` imports only what it runs, which keeps
boot fast and a disabled worker's optional dependencies optional.
"""

from __future__ import annotations

import ast
import importlib
import importlib.util
import json
import os
import subprocess
import sys
from collections import Counter
from pathlib import Path

import pytest

from server.settings import Settings
from server.workers import registry

ROOT = Path(__file__).resolve().parents[2]
_FIELDS = Settings.model_fields
_ROWS = registry._WORKERS
# The rows with work under the Postgres authority only, and on a cell only.
_POSTGRES_ROWS = {
    "pg_delivery",
    "knowledge_pg_delivery",
    "pg_retention_sweep",
    "knowledge_pg_retention_sweep",
    "auth_pg_retention_sweep",
    "identity_pg_retention_sweep",
    "pg_payload_clear",
    "org_usage_recount",
    "usage_reconcile",
    "worker_account_link_sweep",
}
_CELL_ROWS = {"org_directory_sync", "org_backfill"}


def test_worker_names_are_unique() -> None:
    names = [w.name for w in _ROWS]
    assert len(names) == len(set(names))


@pytest.mark.parametrize("row", _ROWS, ids=[w.name for w in _ROWS])
def test_a_rows_switches_are_boolean_settings(row: registry._Worker) -> None:
    for switch in (row.enabled, row.also_requires):
        if switch is not None:
            assert switch in _FIELDS and _FIELDS[switch].annotation is bool, switch


@pytest.mark.parametrize("row", _ROWS, ids=[w.name for w in _ROWS])
def test_a_rows_cadences_use_numbers_or_numeric_settings(row: registry._Worker) -> None:
    if isinstance(row.interval, int):
        assert row.interval > 0
        assert registry._spec_for(row).interval_seconds == row.interval
        assert registry.worker_meta()[row.name]["interval_seconds"] == row.interval
    names = [row.idle_interval, row.max_pass_setting, row.interval]
    for name in (n for n in names if isinstance(n, str)):
        assert name in _FIELDS and _FIELDS[name].annotation in (int, float), name


_CADENCE_SETTINGS = {
    "usage_fold": "usage_fold_interval_seconds",
    "keeper_sweep": "keeper_sweep_interval_seconds",
    "instance_transfers": "instance_transfer_interval_seconds",
    "conflict_resolver": "memory_conflict_resolver_interval_seconds",
    "oauth_signin_state_sweep": "oauth_signin_state_sweep_interval_seconds",
    "mcp_session_run_sweep": "mcp_session_run_sweep_interval_seconds",
    "pg_delivery": "pg_delivery_interval_seconds",
}


@pytest.mark.parametrize("name", sorted(_CADENCE_SETTINGS))
def test_a_workers_spec_takes_its_cadence_from_its_setting(
    name: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    from server.settings import settings

    (row,) = [w for w in _ROWS if w.name == name]
    interval = _CADENCE_SETTINGS[name]
    assert row.interval == interval
    monkeypatch.setattr(settings, interval, 7)
    assert registry._spec_for(row).interval_seconds == 7


def test_only_the_always_on_worker_runs_with_every_switch_off() -> None:
    """A fresh interpreter, so a module another test imported cannot mask an
    eager import. It runs the default mode, the ClickHouse authority with no cell:
    an always-on row of another mode is neither started nor imported."""
    probe = """
import json, sys
from server.settings import Settings, settings
from server.workers import registry
for name, field in Settings.model_fields.items():
    if name.endswith("_enabled") and field.annotation is bool:
        setattr(settings, name, False)
before = set(sys.modules)
specs = registry.enabled_workers()
imported = set(sys.modules) - before
print(json.dumps({
    "specs": [s.name for s in specs],
    "always_on": [
        w.name for w in registry._WORKERS if w.enabled is None and registry._outside_mode(w) is None
    ],
    "imported_switched_off": sorted(
        w.module for w in registry._WORKERS if w.enabled is not None and w.module in imported
    ),
    "imported_other_mode": sorted(
        w.module for w in registry._WORKERS if registry._outside_mode(w) and w.module in imported
    ),
    "preloaded": sorted(w.module for w in registry._WORKERS if w.module in before),
}))
"""
    env = {"PATH": os.environ.get("PATH", ""), "LOOM_ENV_FILE": "", "PYTHONPATH": str(ROOT)}
    out = subprocess.run(
        [sys.executable, "-c", probe], capture_output=True, text=True, env=env, cwd=ROOT, timeout=60
    )
    assert out.returncode == 0, out.stderr[-2000:]
    got = json.loads(out.stdout.strip().splitlines()[-1])
    assert got["specs"] == got["always_on"]
    # the always-on Postgres and cell rows
    assert set(got["specs"]).isdisjoint(_POSTGRES_ROWS | _CELL_ROWS)
    assert got["imported_switched_off"] == []
    assert got["imported_other_mode"] == []
    assert got["preloaded"] == [], "importing the registry must not import a worker"


def _row(name: str) -> registry._Worker:
    return next(w for w in _ROWS if w.name == name)


def test_the_memory_expiry_sweep_row() -> None:
    row = _row("memory_expiry_sweep")
    assert row.module == "server.memory.workers.expiry_sweep"
    assert row.enabled == "memory_expiry_sweep_enabled"
    assert row.interval == "memory_expiry_sweep_interval_seconds"
    assert importlib.util.find_spec(row.module) is not None


_DEADLINE_SETTINGS = {
    "entity_extractor": "entity_extract_max_pass_seconds",
    "extraction_queue": "extraction_queue_max_pass_seconds",
    "instance_transfers": "instance_transfer_max_pass_seconds",
    "memory_code_links": "memory_code_links_max_pass_seconds",
    "observe_extract": "observe_extract_max_pass_seconds",
    "tracker_embed": "tracker_embed_max_pass_seconds",
    "tracker_links": "tracker_links_max_pass_seconds",
    "tracker_test_daily": "tracker_test_daily_max_pass_seconds",
}


@pytest.mark.parametrize("name", sorted(_DEADLINE_SETTINGS))
def test_a_workers_spec_takes_its_pass_deadline_from_its_setting(
    name: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    from server.settings import settings

    (row,) = [w for w in _ROWS if w.name == name]
    assert row.max_pass_setting == _DEADLINE_SETTINGS[name]
    monkeypatch.setattr(settings, row.max_pass_setting, 42.0)
    assert registry._spec_for(row).max_pass_seconds == 42.0


# The clang tier's budget is `None` here because it is not a number in the row: it
# is the checkout move's attempt count, derived from the step list the move runs
# (`compiler_tier.checkout_move_attempts`). The other three run the fetch and the
# forced checkout, no retry, so their two commands are two attempts.
@pytest.mark.parametrize(
    ("name", "harness_setting", "attempts"),
    [
        ("code_scip_delta", "code_scip_delta_timeout_seconds", None),
        ("code_scip_ts_delta", "code_scip_ts_delta_timeout_seconds", 2),
        ("code_scip_py_delta", "code_scip_py_delta_timeout_seconds", 2),
        ("code_scip_go_delta", "code_scip_go_delta_timeout_seconds", 2),
    ],
)
def test_a_compiler_tiers_pass_deadline_covers_its_checkout_move(
    name: str, harness_setting: str, attempts: int | None, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The checkout steps run under `code_git_fetch_timeout_s`; the pass outlives
    the harness timeout by the headroom plus every attempt's budget, so a slow first
    fetch is not cut by the supervisor before the harness runs. Every attempt of the
    move is budgeted: a row that counts commands rather than attempts (six for a
    twelve-attempt move) leaves the last commands outside the deadline."""
    from server.code.app.index import compiler_tier
    from server.settings import settings

    if attempts is None:
        attempts = compiler_tier.checkout_move_attempts()
    monkeypatch.setattr(settings, harness_setting, 3500.0)
    monkeypatch.setattr(settings, "code_git_fetch_timeout_s", 3600.0)
    spec = registry._spec_for(_row(name))
    assert spec.git_fetch_budgets == attempts
    assert spec.deadline_seconds() == 3500.0 + registry._TIER_HEADROOM_S + attempts * 3600.0


def test_the_extraction_queue_keeps_four_intervals_while_its_deadline_is_unset(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from server.settings import settings

    row = _row("extraction_queue")
    monkeypatch.setattr(settings, "extraction_queue_max_pass_seconds", 0.0)
    monkeypatch.setattr(settings, "extraction_queue_interval_seconds", 60)
    assert registry._spec_for(row).deadline_seconds() == 240.0


def test_a_pass_deadline_is_a_setting_or_derived_in_its_worker() -> None:
    """No row pins a number: a deadline is a setting, or a constant its worker derives."""
    for row in _ROWS:
        assert not hasattr(row, "max_pass_seconds"), row.name


def test_the_delete_version_check_row() -> None:
    row = _row("delete_version_check")
    assert row.module == "server.memory.workers.delete_version_check"
    assert row.enabled == "delete_version_check_enabled"
    assert row.interval == "delete_version_check_interval_seconds"
    assert row.idle_interval == "delete_version_check_idle_interval_seconds"
    assert importlib.util.find_spec(row.module) is not None


def test_structured_profile_enabled_switches_the_structured_profile_worker(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from server.settings import settings

    row = _row("structured_profile")
    assert row.enabled == "structured_profile_enabled"
    assert row.max_pass_setting == "structured_profile_max_pass_seconds"
    monkeypatch.setattr(settings, "structured_profile_enabled", True)
    assert registry._is_enabled(row)
    monkeypatch.setattr(settings, "structured_profile_enabled", False)
    assert not registry._is_enabled(row)
    assert "structured_profile" not in [s.name for s in registry.enabled_workers()]


def _deployment(monkeypatch: pytest.MonkeyPatch, authority: str, cell: str) -> set[str]:
    """The names `enabled_worker_names()` lists with every switch on, in one mode."""
    from server.settings import settings

    for name, field in _FIELDS.items():
        if name.endswith("_enabled") and field.annotation is bool:
            monkeypatch.setattr(settings, name, True)
    monkeypatch.setattr(settings, "storage_authority", authority)
    monkeypatch.setattr(settings, "cell", cell)
    return set(registry.enabled_worker_names())


def test_a_clickhouse_only_deployment_starts_no_postgres_or_cell_worker(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Loom Lite on chDB is this mode too: its settings check refuses any other authority
    and LOOM_CELL (test_chdb.py)."""
    names = _deployment(monkeypatch, "clickhouse", "")
    assert names.isdisjoint(_POSTGRES_ROWS | _CELL_ROWS)


def test_a_postgres_cell_starts_every_postgres_and_cell_worker(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    names = _deployment(monkeypatch, "postgres", "c1")
    assert _POSTGRES_ROWS | _CELL_ROWS <= names


def test_a_postgres_deployment_off_a_cell_starts_no_cell_worker(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    names = _deployment(monkeypatch, "postgres", "")
    assert _POSTGRES_ROWS <= names
    assert names.isdisjoint(_CELL_ROWS)


def test_worker_meta_reports_a_row_outside_its_mode_as_disabled(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from server.settings import settings

    _deployment(monkeypatch, "clickhouse", "")
    assert settings.pg_delivery_enabled
    meta = registry.worker_meta()["pg_delivery"]
    assert meta["enabled"] is False and meta["outside_mode"] == "postgres"
    assert registry.worker_meta()["keeper_sweep"]["outside_mode"] is None  # every mode


def test_a_spec_is_built_by_name_outside_its_mode(monkeypatch: pytest.MonkeyPatch) -> None:
    _deployment(monkeypatch, "clickhouse", "")
    spec = registry.worker_spec("pg_delivery")
    assert spec.name == "pg_delivery"
    assert registry.pass_deadline_seconds("pg_delivery") == spec.deadline_seconds()


def _docstring(row: registry._Worker, shared: set[str]) -> str | None:
    """The docstring a row's description is cut from: its module's, or its pass function's
    for a row that shares its module and runs another function than `run_pass`."""
    tree = ast.parse((ROOT / (row.module.replace(".", "/") + ".py")).read_text(encoding="utf-8"))
    if row.module not in shared or row.pass_attr == "run_pass":
        return ast.get_docstring(tree)
    functions = (n for n in tree.body if isinstance(n, ast.FunctionDef | ast.AsyncFunctionDef))
    return ast.get_docstring(next(n for n in functions if n.name == row.pass_attr))


def test_every_worker_has_a_description_and_it_is_the_generators_sentence() -> None:
    """Fails when a worker has no sentence, or when the registry cuts a docstring by
    another rule than the documentation generator's: the status route and the workers
    reference would then describe one worker in two ways."""
    from scripts.codegen.page_summary import first_sentence

    shared = {m for m, n in Counter(w.module for w in _ROWS).items() if n > 1}
    described = registry.worker_descriptions()
    assert list(described) == [w.name for w in _ROWS]
    cut = 0
    for row in _ROWS:
        text = described[row.name]
        assert text and "\n" not in text and len(text) <= 200, row.name
        assert text == first_sentence(_docstring(row, shared)), row.name
        cut += text.endswith("…")
    # Both the sentence end and the cut at 200 characters are exercised.
    assert 0 < cut < len(_ROWS)


def test_a_description_cut_inside_a_code_span_ends_before_the_span() -> None:
    """Fails when the registry's cut at 200 characters keeps half a code span, whose
    backtick the workers reference pairs with the next one on the page, or when the
    registry cuts such a docstring by another rule than the documentation generator's."""
    from scripts.codegen.page_summary import first_sentence

    lead = "Sweeps " + "row " * 44 + "under"
    doc = lead + " (`reason: too_many_rows`) and stops"
    assert registry._first_sentence(doc) == first_sentence(doc) == lead + "…"


def test_two_rows_of_one_module_have_their_own_descriptions(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Fails when the second row of a module answers the first row's sentence, or when a
    pass function the file does not define raises instead of giving no description."""
    from scripts.codegen.page_summary import first_sentence

    described = registry.worker_descriptions()
    follow, reconcile = _row("code_doc_anchors"), _row("code_doc_anchors_reconcile")
    assert follow.module == reconcile.module
    assert described[follow.name] != described[reconcile.name]
    assert described[reconcile.name] == first_sentence(_docstring(reconcile, {reconcile.module}))
    # A module one row runs is described by its docstring, whatever its pass is named.
    sweep = _row("oauth_signin_state_sweep")
    assert sweep.pass_attr != "run_pass"
    assert described[sweep.name] == first_sentence(_docstring(sweep, set()))
    rows = (
        registry._Worker("first", follow.module, None, 60),
        registry._Worker("second", follow.module, None, 60, pass_attr="no_such_pass"),
    )
    monkeypatch.setattr(registry, "_WORKERS", rows)
    assert registry.worker_descriptions() == {"first": described[follow.name], "second": ""}


def test_reading_descriptions_imports_no_worker() -> None:
    """Fails when describing the workers imports one: the status read would then load a
    switched-off worker's optional dependencies. A fresh interpreter, so a module another
    test imported cannot mask the import."""
    probe = """
import json, sys
from server.workers import registry
before = set(sys.modules)
described = registry.worker_descriptions()
imported = set(sys.modules) - before
print(json.dumps({
    "described": len(described),
    "imported": sorted(w.module for w in registry._WORKERS if w.module in imported),
    "preloaded": sorted(w.module for w in registry._WORKERS if w.module in before),
}))
"""
    env = {"PATH": os.environ.get("PATH", ""), "LOOM_ENV_FILE": "", "PYTHONPATH": str(ROOT)}
    out = subprocess.run(
        [sys.executable, "-c", probe], capture_output=True, text=True, env=env, cwd=ROOT, timeout=60
    )
    assert out.returncode == 0, out.stderr[-2000:]
    got = json.loads(out.stdout.strip().splitlines()[-1])
    assert got == {"described": len(_ROWS), "imported": [], "preloaded": []}


def test_a_worker_without_a_readable_docstring_has_no_description(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Fails when a row whose module has no source file raises, or answers text."""
    rows = (registry._Worker("gone", "server.workers.no_such_module", None, 60),)
    monkeypatch.setattr(registry, "_WORKERS", rows)
    assert registry.worker_descriptions() == {"gone": ""}
