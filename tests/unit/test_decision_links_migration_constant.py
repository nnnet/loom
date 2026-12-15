"""The decision links gate names the migration that lets every table hold the decision
cause and the rests_on kind.

Writers of either wait until every replica runs that migration. This test fails when the
constant differs from the file's number, so a renumbered file cannot open the gate early
or late.
"""

from __future__ import annotations

from server.core.paths import MIGRATIONS_DIR
from server.knowledge.domain.decision_links import DECISION_LINKS_MIGRATION


def test_the_gate_names_the_decision_mark_cause_migration() -> None:
    files = sorted(p.name for p in MIGRATIONS_DIR.glob("*_decision_mark_cause.sql"))
    assert files == [f"{DECISION_LINKS_MIGRATION:03d}_decision_mark_cause.sql"]
