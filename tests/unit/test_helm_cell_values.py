"""The cell overlay: git mirrors cloned on the workers pods only, the cell's settings, and
the refusals beside `cache.cloneMirrors` (`scripts/gates/helm_cell_values.py`)."""

from __future__ import annotations

import logging
import shutil
from pathlib import Path

import pytest

from scripts.gates import helm_cell_values
from scripts.gates.helm_metadata_egress import render, sets
from server.core import pg, retirement
from server.settings import Settings, settings
from server.settings._file import read_settings_file

pytestmark = pytest.mark.skipif(
    not shutil.which("helm"), reason="needs helm (the CI helm job runs it)"
)


def test_the_cell_values_gate_passes() -> None:
    helm_cell_values.main()


def test_a_postgres_cell_web_process_opens_the_7_connections_the_chart_counts(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The Postgres cell's sizes, loaded as its web pods load them, give a serving process
    the caps server/core/pg.py keeps: its pool with the tenant reserve's connections, and
    its short, long and proof sessions. They add up to 7, the chart's figure a process. The
    election's session is counted once for the release: the lease holder alone opens it."""
    overlays = helm_cell_values.POSTGRES_CELL
    cell = helm_cell_values.postgres_cell(render(*overlays, *sets(helm_cell_values.bucket_set())))
    path = tmp_path / "loom.yaml"
    path.write_text(helm_cell_values.cell_settings_file(overlays))
    values = read_settings_file(str(path), set(Settings.model_fields))
    for name in (
        "LOOM_PG_POOL_MAX_SIZE",
        "LOOM_PG_DEDICATED_MAX_SESSIONS",
        "LOOM_PG_DEDICATED_LONG_MAX_SESSIONS",
    ):
        values[name.removeprefix("LOOM_").lower()] = int(cell.env[name])
    loaded = Settings.model_validate(values)
    for field in (
        "pg_pool_max_size",
        "pg_dedicated_max_sessions",
        "pg_dedicated_long_max_sessions",
        "tenant_pool_reserve",
    ):
        monkeypatch.setattr(settings, field, getattr(loaded, field))
    monkeypatch.setattr(retirement.get_gate(), "role", "server")
    reading = pg.pool_reading()
    election = reading["dedicated"].pop("election")
    connections = reading["max"] + sum(c["max"] for c in reading["dedicated"].values())
    assert connections == helm_cell_values.PROCESS_CONNECTIONS == 7
    assert election["max"] == helm_cell_values.ELECTION == 1
    assert cell.pod_figure == connections * int(cell.env["LOOM_WEB_WORKERS"])


@pytest.mark.parametrize(
    "overlays",
    [helm_cell_values.CELL, helm_cell_values.CLICKHOUSE_ONLY_CELL],
    ids=["postgres cell", "clickhouse-only cell"],
)
def test_the_cell_settings_file_loads_without_an_unknown_key(
    tmp_path: Path, caplog: pytest.LogCaptureFixture, overlays: tuple[str, ...]
) -> None:
    path = tmp_path / "loom.yaml"
    path.write_text(helm_cell_values.cell_settings_file(overlays))
    with caplog.at_level(logging.WARNING, logger="server.settings._file"):
        values = read_settings_file(str(path), set(Settings.model_fields))
    assert not caplog.records, caplog.text
    assert values["self_signup"] == "off" and values["self_signup_new_org"] is False
    Settings.model_validate(values)


def test_a_cell_that_names_no_bucket_refuses_to_start(tmp_path: Path) -> None:
    path = tmp_path / "loom.yaml"
    path.write_text(helm_cell_values.cell_settings_file(bucket=""))
    values = read_settings_file(str(path), set(Settings.model_fields))
    with pytest.raises(ValueError, match="needs LOOM_DOCUMENT_S3_BUCKET"):
        Settings.model_validate(values)


@pytest.mark.parametrize(
    "overlays",
    [helm_cell_values.CELL, helm_cell_values.CLICKHOUSE_ONLY_CELL],
    ids=["postgres cell", "clickhouse-only cell"],
)
def test_a_cell_requires_codes_and_holds_codes_first_off_in_both_modes(
    tmp_path: Path, overlays: tuple[str, ...]
) -> None:
    path = tmp_path / "loom.yaml"
    path.write_text(helm_cell_values.cell_settings_file(overlays))
    loaded = Settings.model_validate(read_settings_file(str(path), set(Settings.model_fields)))
    assert loaded.vector_codec_required is True
    assert loaded.vector_search_quantized_codes is False
    assert loaded.namespace_scan_ceiling_rows == 25_000


@pytest.mark.parametrize(
    "overlays",
    [helm_cell_values.CELL, helm_cell_values.CLICKHOUSE_ONLY_CELL],
    ids=["postgres cell", "clickhouse-only cell"],
)
def test_the_overlay_sets_the_clearing_switch_a_daily_backup_and_the_derived_horizon(
    tmp_path: Path, overlays: tuple[str, ...]
) -> None:
    """The Postgres cell clears with these; on the ClickHouse-only deployment the switch
    is inert, as the clearing worker runs only under Postgres
    (docs/operations/clickhouse-cloud.md)."""
    path = tmp_path / "loom.yaml"
    path.write_text(helm_cell_values.cell_settings_file(overlays))
    loaded = Settings.model_validate(read_settings_file(str(path), set(Settings.model_fields)))
    assert loaded.pg_payload_clear_enabled is True
    assert loaded.ch_backup_interval_minutes == 1440
    assert loaded.pg_payload_restore_horizon_minutes == 0


@pytest.mark.parametrize(
    "overlays",
    [helm_cell_values.CELL, helm_cell_values.CLICKHOUSE_ONLY_CELL],
    ids=["postgres cell", "clickhouse-only cell"],
)
def test_a_cell_keeps_the_event_ledgers_90_days_in_both_modes(
    tmp_path: Path, overlays: tuple[str, ...]
) -> None:
    path = tmp_path / "loom.yaml"
    path.write_text(helm_cell_values.cell_settings_file(overlays))
    loaded = Settings.model_validate(read_settings_file(str(path), set(Settings.model_fields)))
    assert loaded.retention_agent_events_days == 90


@pytest.mark.parametrize(
    "overlays", [(), helm_cell_values.EKS, helm_cell_values.CLOUD], ids=["chart", "eks", "cloud"]
)
def test_without_the_cell_overlay_the_event_ledgers_are_kept_forever(
    overlays: tuple[str, ...],
) -> None:
    rendered = helm_cell_values.cell_settings_file(overlays, bucket="")
    assert "retention_agent_events_days" not in rendered
