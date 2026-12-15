"""`tests/fixtures/fleet_namespaces.json`, the shared cases of the rule that picks the
namespaces a person's view of runs and questions reads (docs/features/runs.md, "Which
namespaces a person's view reads"): each case's answer follows from the rule as that page
states it. Every surface that implements the rule tests itself against the same cases."""

from __future__ import annotations

import json
import re
from typing import Any

from server.core.paths import REPO_ROOT

FIXTURE = REPO_ROOT / "tests" / "fixtures" / "fleet_namespaces.json"
# A namespace name a person can select (the dashboard's NAMESPACE_NAME).
_NAME = re.compile(r"^[a-z0-9][a-z0-9-]{0,127}$")
# Kinds that hold no runs: reference namespaces, collections and personal namespaces.
_LEFT_OUT = frozenset({"code", "tracker", "qa", "collection", "personal"})


def _rule(rows: list[dict[str, Any]], selected: str, limit: int) -> dict[str, Any]:
    kept: list[str] = []
    for row in rows:
        name = str(row.get("namespace") or "")
        if (
            _NAME.match(name)
            and not name.startswith("col-")
            and row.get("status", "active") == "active"
            and row.get("kind") not in _LEFT_OUT
            and name not in kept
        ):
            kept.append(name)
    ordered = sorted(kept, key=lambda n: (n != selected, n))
    return {"namespaces": ordered[:limit], "total": len(kept)}


def test_every_case_follows_the_documented_rule() -> None:
    doc = json.loads(FIXTURE.read_text(encoding="utf-8"))
    assert doc["limit"] == 20 and doc["cases"]
    for case in doc["cases"]:
        assert _rule(case["rows"], case["selected"], doc["limit"]) == case["want"], case["name"]
