"""The migration that creates loom.erasure_hold_waits is the number the erasure request
gate and hold placement wait for: renumbering the file moves the constant with it."""

from __future__ import annotations

from pathlib import Path

from server.erasure.domain.scopes import HOLD_WAITS_MIGRATION
from server.knowledge.domain.legal_holds import LEGAL_HOLDS_MIGRATION
from tests.unit.schema_ddl import column_names

MIGRATIONS = Path(__file__).resolve().parents[2] / "schemas" / "migrations"


def test_the_constant_names_the_file_that_creates_the_table() -> None:
    (path,) = MIGRATIONS.glob("*_erasure_hold_waits.sql")
    assert int(path.name.split("_", 1)[0]) == HOLD_WAITS_MIGRATION
    text = path.read_text()
    assert "CREATE TABLE IF NOT EXISTS loom.erasure_hold_waits" in text
    assert "ENGINE = ReplacingMergeTree(version)" in text
    assert "ORDER BY (org, namespace, erasure_id, source_uri)" in text


def test_no_other_file_takes_the_number() -> None:
    taken = [p.name for p in MIGRATIONS.glob(f"{HOLD_WAITS_MIGRATION:03d}_*.sql")]
    assert taken == [f"{HOLD_WAITS_MIGRATION:03d}_erasure_hold_waits.sql"]


def test_placement_opens_after_the_tables_holds_need() -> None:
    """A fleet at HOLD_WAITS_MIGRATION carries loom.legal_holds too."""
    assert HOLD_WAITS_MIGRATION > LEGAL_HOLDS_MIGRATION


def test_a_wait_row_carries_every_column() -> None:
    """Under FINAL the newest version is served whole: a row without a column would land
    its default over the value the wait kept."""
    import asyncio

    from server.erasure.app import hold_waits
    from server.erasure.store import hold_waits as store

    written: list[dict[str, object]] = []

    async def stored(*_a: object, **_k: object) -> dict[str, dict[str, object]]:
        return {}

    async def write(rows: list[dict[str, object]], **_k: object) -> None:
        written.extend(rows)

    before = (store.stored_rows, store.write)
    store.stored_rows, store.write = stored, write  # type: ignore[assignment]
    try:
        asyncio.run(
            hold_waits.record_waits(
                "acme",
                "legal",
                "00000000-0000-0000-0000-000000000001",
                "namespace",
                {"doc://a": (1,)},
                reference="",
            )
        )
    finally:
        store.stored_rows, store.write = before  # type: ignore[assignment]
    (row,) = written
    assert sorted(row) == sorted(column_names("erasure_hold_waits"))
