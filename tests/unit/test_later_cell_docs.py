"""The pages and messages about a later cell's attach say what the build does: a later
cell attaches once the first serves, the routers go first, and the capacity step for the
first cell is a limit with headroom, never a close (docs/architecture/cells.md, "A later
cell's attach")."""

from __future__ import annotations

import re
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]

# Every page and module that described a later cell as never attached.
_NAMED = (
    "docs/architecture/cells.md",
    "docs/operations/cell-administration.md",
    "docs/operations/cell-update.md",
    "docs/operations/cell-attach.md",
    "server/cli/cell_attach.py",
    "server/cli/cell_each_http.py",
    "server/cli/cell_update_run.py",
    "server/router/cell_admin.py",
    "server/router/directory.py",
    "server/router/app.py",
)


def _text(path: str) -> str:
    return re.sub(r"\s+", " ", (ROOT / path).read_text())


def test_no_page_or_message_says_a_later_cell_is_never_attached() -> None:
    old = re.compile(
        r"stays `?attaching`?|attaches the first cell only|no later cell is attached"
        r"|later cell is not attached|no attach places|stays prepared",
        re.IGNORECASE,
    )
    found = {path: old.findall(_text(path)) for path in _NAMED}
    assert {path: hits for path, hits in found.items() if hits} == {}


def test_the_pages_say_to_attach_a_later_cell_after_every_router_replica() -> None:
    attach = _text("docs/operations/cell-attach.md")
    assert "Every `loom router serve` replica runs the release that attaches a later cell" in (
        attach
    )
    rolling = _text("docs/architecture/cells.md").split("## Rolling upgrades", 1)[1]
    rolling = rolling.split("\n## ", 1)[0]
    assert "attach a later cell only once every `loom router serve` replica" in rolling


def test_the_first_cell_is_limited_with_headroom_and_clickhouse_only_names_its_limit() -> None:
    budget = _text("docs/operations/postgres.md")
    assert "never close it: limit it with headroom" in budget
    capacity = _text("docs/architecture/failure-and-recovery.md")
    assert "limited with headroom, never closed" in capacity
    assert (
        "the move to the Postgres authority, which lands with `loom authority migrate "
        "--apply`, not available in this build" in capacity
    )
    status = re.sub(r" {2,}", " ", _text("docs/architecture/authority-migration.md"))
    # `--abort` after a freeze is in this build; `--apply` as a command is not.
    assert "| `--apply`'s freeze and fence, and `--abort` before or after them | yes |" in status
    assert "| `--apply` as a command (the fence wait, delta, switch) | no |" in status


def test_the_routers_go_first_for_the_release_that_places_created_orgs_on_later_cells() -> None:
    upgrades = _text("docs/operations/upgrades.md").split("## Upgrade procedure", 1)[1]
    assert (
        "Moving to a build whose first cell lets the router place created orgs on later "
        "cells: every `loom router serve` replica runs it before any first cell's processes do"
        in upgrades
    )
    # The rolling-upgrade signal names the releases that retire it.
    assert "treats every create as `any_cell` and ignores the key" in upgrades
    assert "the release after it drops the key" in upgrades
    rolling = _text("docs/architecture/cells.md").split("## Rolling upgrades", 1)[1]
    rolling = rolling.split(" ## ", 1)[0]
    assert "every router replica runs it before any first cell's processes do" in rolling
    # A later cell of the build before refuses remove_org_admin for the orgs placed on it.
    for page in (upgrades, rolling):
        assert "Every later cell runs it before the first cell too" in page


def test_the_first_cell_closes_only_where_created_orgs_have_a_later_cell() -> None:
    budget = _text("docs/operations/postgres.md")
    assert "if none is open, then close the first cell or bound it with" in budget
    assert "This deployment has no close step for the first cell." in budget
    choice = _text("docs/architecture/cells.md").split("### Where new orgs go", 1)[1]
    assert "This changes nothing in a ClickHouse-only deployment" in choice.split(" ### ")[0]
