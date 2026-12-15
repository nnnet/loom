"""What a viewer sees of a run (`server/tasks/domain/run_visibility.py`): the tier, the
projection of each tier, the hidden overlap of every overlap shape, who sees a run, and
the disclosure the presence allow-lists are named by."""

from __future__ import annotations

import itertools
import json
import re
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any, get_args

import pytest

from server.settings.catalog import TaskSettings
from server.tasks.domain.intents import OverlapPair
from server.tasks.domain.run_visibility import (
    ACTIVE_PRESENCE_KEYS,
    HIDDEN_OVERLAP_KEYS,
    HIDDEN_RUN,
    LINKED_PRESENCE_KEYS,
    PRESENCE_CHECK_KEYS,
    PRESENCE_OVERLAP_KEYS,
    PRESENCE_REQUIREMENT_KEYS,
    PresenceScope,
    Tier,
    hidden_overlap,
    project_active,
    project_linked,
    project_overlap,
    project_overlaps,
    rank_seen,
    tier_of,
    visible_to,
)

ROOT = Path(__file__).resolve().parents[2]
DISCLOSURE = json.loads((ROOT / "tests/fixtures/presence_disclosure.json").read_text())
SEEN = datetime(2030, 1, 1)

# Every key an active run can carry, each with a value no projection may leak.
ACTIVE_ROW: dict[str, Any] = {
    "run_id": "r1",
    "namespace": "team",
    "agent": "claude",
    "client": "claude-code",
    "actor": "human:ben@x.io",
    "user_id": "u1",
    "session_id": "s1",
    "repo": "acme/api",
    "repo_id": "0123456789",
    "branch": "feat",
    "head_sha": "abc",
    "task_id": "T-1",
    "goal": "the goal",
    "doing": "editing billing",
    "last_action": "ran pytest",
    "state": "working",
    "reason": "",
    "state_since": "2030-01-01T00:00:00.000Z",
    "last_activity_at": "2030-01-01T00:00:00.000Z",
    "started_at": "2030-01-01T00:00:00.000Z",
    "closed_at": "",
    "checks": [{"name": "pytest", "latest": "fail", "streak": 2, "last_ran_at": "x"}],
    "intents": {"paths": 2, "sample": ["a.py"], "overlaps": [], "extra": 1},
    "open_questions": 1,
    "oldest_question": {"question_id": "q1"},
    "pr_numbers": [812],
    "presence_only": False,
    "own": True,
    "cwd": "/home/ben/wt/api",
    "visible_to": [{"kind": "you", "name": ""}],
}
LINKED_ROW: dict[str, Any] = {
    "run_id": "r1",
    "namespace": "team",
    "client": "codex",
    "started_by": "human:ben@x.io",
    "started_at": "2030-01-01T00:00:00.000Z",
    "outcome": "completed",
    "goal": "the goal",
    "summary": {"text": "what it did"},
    "link_source": "pr_number",
    "checks": [{"name": "ruff", "latest": "pass", "streak": 1, "first_failed_at": "x"}],
    "requirements": [{"id": "R1", "covered": True, "text": "secret text"}],
    "pr_number": 812,
    "presence_only": False,
}
OTHER: dict[str, Any] = {
    "run_id": "r2",
    "namespace": "other",
    "agent": "codex",
    "client": "codex",
    "actor": "human:ben@x.io",
    "branch": "feat",
    "last_activity_at": "2030-01-01T00:00:00.000Z",
    "their_paths": ["src/other.py"],
    "summary": "rewrite billing",
    "own": False,
}


def _pair(kind: str, direction: str = "", path: str = "", symbol: str = "") -> OverlapPair:
    """A pair with the other run's file `src/their.py`, which no hidden overlap names."""
    return OverlapPair(("other", "r2"), kind, direction, path, symbol, "src/their.py", SEEN)  # type: ignore[arg-type]


# ---- the tier ----------------------------------------------------------------------


# Every combination a viewer who does not read the run's namespace is shown anything at,
# as (restricted, scope, presence, audience): tier. Every other combination is NONE.
_SHOWN = {
    (False, "maintainers", "on", "maintainer"): Tier.PRESENCE,
    (False, "maintainers", "on", "reader"): Tier.HIDDEN,
    (False, "readers", "on", "maintainer"): Tier.PRESENCE,
    (False, "readers", "on", "reader"): Tier.PRESENCE,
}
_COMBINATIONS = list(
    itertools.product(
        (True, False),
        ("maintainers", "readers", "off"),
        ("on", "off", ""),
        ("maintainer", "reader", "none"),
    )
)


@pytest.mark.parametrize(
    ("readable", "restricted", "scope", "presence", "audience", "expected"),
    [
        # A reader of the namespace sees the whole run, whatever else holds.
        *((True, *c, Tier.FULL) for c in _COMBINATIONS),
        *((False, *c, _SHOWN.get(c, Tier.NONE)) for c in _COMBINATIONS),
    ],
)
def test_the_tier_of_every_combination(
    readable: bool,
    restricted: bool,
    scope: Any,
    presence: str,
    audience: Any,
    expected: Tier,
) -> None:
    tier = tier_of(
        readable=readable,
        restricted=restricted,
        scope=scope,
        presence=presence,
        audience=audience,
    )
    assert tier is expected


def test_the_scope_alias_spells_the_settings_values() -> None:
    """The domain's `PresenceScope` and the settings field name the same values: the
    settings package imports no plane, so it spells them itself."""
    field = TaskSettings.model_fields["run_presence_scope"]
    assert set(get_args(PresenceScope)) == set(get_args(field.annotation))


def test_a_presence_row_keeps_only_the_allow_listed_keys() -> None:
    out = project_active(ACTIVE_ROW, Tier.PRESENCE, own=True)
    assert out is not None and set(out) == ACTIVE_PRESENCE_KEYS
    assert out["presence_only"] is True
    assert [set(c) for c in out["checks"]] == [PRESENCE_CHECK_KEYS]
    assert set(out["intents"]) == {"paths", "sample", "overlaps"}
    assert "the goal" not in json.dumps(out) and "editing billing" not in json.dumps(out)


def test_a_presence_linked_row_keeps_only_the_allow_listed_keys() -> None:
    out = project_linked(LINKED_ROW, Tier.PRESENCE)
    assert out is not None and set(out) == LINKED_PRESENCE_KEYS
    assert out["presence_only"] is True
    assert [set(c) for c in out["checks"]] == [PRESENCE_CHECK_KEYS]
    assert [set(r) for r in out["requirements"]] == [PRESENCE_REQUIREMENT_KEYS]
    assert "secret text" not in json.dumps(out) and "what it did" not in json.dumps(out)


@pytest.mark.parametrize("tier", [Tier.HIDDEN, Tier.NONE])
def test_hidden_and_none_list_no_run(tier: Tier) -> None:
    assert project_active(ACTIVE_ROW, tier, own=False) is None
    assert project_linked(LINKED_ROW, tier) is None


def test_the_directory_and_who_sees_it_are_on_own_full_rows_only() -> None:
    own = project_active(ACTIVE_ROW, Tier.FULL, own=True)
    theirs = project_active(ACTIVE_ROW, Tier.FULL, own=False)
    presence = project_active(ACTIVE_ROW, Tier.PRESENCE, own=True)
    assert own is not None and {"cwd", "visible_to"} <= set(own)
    assert theirs is not None and not {"cwd", "visible_to"} & set(theirs)
    assert set(theirs) == set(ACTIVE_ROW) - {"cwd", "visible_to"}
    assert presence is not None and not {"cwd", "visible_to"} & set(presence)


def test_an_overlap_is_projected_to_the_other_runs_tier() -> None:
    pair = _pair("same_path", path="src/billing.py")
    full = project_overlap(pair, Tier.FULL, OTHER)
    presence = project_overlap(pair, Tier.PRESENCE, OTHER)
    hidden = project_overlap(pair, Tier.HIDDEN, OTHER)
    assert full is not None and full["summary"] == "rewrite billing"
    assert (full["hidden"], full["presence_only"]) == (False, False)
    assert presence is not None and set(presence) == PRESENCE_OVERLAP_KEYS
    assert presence["presence_only"] is True and "summary" not in presence
    assert hidden is not None and set(hidden) == HIDDEN_OVERLAP_KEYS
    assert project_overlap(pair, Tier.NONE, OTHER) is None


@pytest.mark.parametrize(
    ("kind", "direction", "path", "symbol", "shown"),
    [
        # Both runs change the file: the viewer's file.
        ("same_path", "", "src/billing.py", "", ("src/billing.py", "")),
        # Both runs change the symbol: the symbol alone.
        ("same_symbol", "", "src/billing.py", "charge", ("", "charge")),
        # The viewer's file calls the symbol the other run changes: the file and symbol.
        ("radius", "calls", "src/api.py", "charge", ("src/api.py", "charge")),
        # The other run's file calls the viewer's symbol: the symbol alone.
        ("radius", "called_by", "", "charge", ("", "charge")),
    ],
)
def test_a_hidden_overlap_names_only_the_viewers_own_side(
    kind: str, direction: str, path: str, symbol: str, shown: tuple[str, str]
) -> None:
    out = hidden_overlap(_pair(kind, direction, path, symbol))
    assert set(out) == HIDDEN_OVERLAP_KEYS and "src/their.py" not in json.dumps(out)
    assert (out["kind"], out["direction"]) == (kind, direction)
    assert (out["path"], out["symbol"]) == shown
    assert (out["hidden"], out["presence_only"]) == (True, False)


def test_a_hidden_overlap_is_answered_once_however_many_runs_make_it() -> None:
    first = OverlapPair(("x", "r1"), "same_path", "", "a.py", "", "a.py", SEEN)
    second = OverlapPair(("y", "r2"), "same_path", "", "a.py", "", "a.py", SEEN)
    shown = OverlapPair(("n", "r3"), "same_path", "", "a.py", "", "a.py", SEEN)
    gone = OverlapPair(("z", "r4"), "same_path", "", "b.py", "", "b.py", SEEN)
    tiers = {
        ("x", "r1"): Tier.HIDDEN,
        ("y", "r2"): Tier.HIDDEN,
        ("n", "r3"): Tier.FULL,
        ("z", "r4"): Tier.NONE,
    }
    others = {("n", "r3"): {**OTHER, "run_id": "r3", "namespace": "n"}}
    ranked = rank_seen([first, second, shown, gone], tiers)
    assert [p.other for p in ranked] == [("n", "r3"), HIDDEN_RUN]
    out = project_overlaps(ranked, tiers, others, limit=20)
    assert [(o["hidden"], o.get("run_id")) for o in out] == [(False, "r3"), (True, None)]
    assert len(project_overlaps(ranked, tiers, others, limit=1)) == 1


def _same_path(other: tuple[str, str], path: str, minute: int) -> OverlapPair:
    return OverlapPair(other, "same_path", "", path, "", path, SEEN + timedelta(minutes=minute))


def test_hidden_overlaps_come_in_one_order_however_many_runs_make_them() -> None:
    """Hidden runs z1 (a.py, b.py) and z2 (c.py, seen last) are ranked and cut as one
    hidden run holding all three: the hidden overlaps follow the viewer's files, one a
    round beside the named run's, and tell neither how many runs make them nor when."""
    named = ("n", "r1")
    shown = [_same_path(named, f"n{i}.py", i) for i in range(3)]
    two = [_same_path(("x", "z1"), "a.py", 0), _same_path(("x", "z1"), "b.py", 0)]
    two.append(_same_path(("y", "z2"), "c.py", 60))
    one = [_same_path(("x", "z1"), p, m) for p, m in (("c.py", 0), ("b.py", 5), ("a.py", 9))]
    tiers = {named: Tier.FULL, ("x", "z1"): Tier.HIDDEN, ("y", "z2"): Tier.HIDDEN}
    others = {named: {**OTHER, "run_id": "r1", "namespace": "n"}}

    def answer(hidden: list[OverlapPair], limit: int) -> list[tuple[bool, str]]:
        out = project_overlaps(rank_seen([*shown, *hidden], tiers), tiers, others, limit)
        return [(o["hidden"], o["path"]) for o in out]

    assert (
        answer(two, 20)
        == answer(one, 20)
        == [
            (False, "n2.py"),
            (True, "a.py"),
            (False, "n1.py"),
            (True, "b.py"),
            (False, "n0.py"),
            (True, "c.py"),
        ]
    )
    assert answer(two, 4) == answer(one, 4)


# ---- who sees a run ----------------------------------------------------------------


@pytest.mark.parametrize(
    ("presence", "scope", "repo", "restricted", "added"),
    [
        (
            "on",
            "maintainers",
            "acme/api",
            False,
            [{"kind": "repo_maintainers", "name": "acme/api"}],
        ),
        ("on", "readers", "acme/api", False, [{"kind": "repo_readers", "name": "acme/api"}]),
        ("on", "off", "acme/api", False, []),
        ("off", "maintainers", "acme/api", False, []),
        # A run that names no repository.
        ("on", "maintainers", "", False, []),
        # A run of a restricted namespace, which no one outside it sees.
        ("on", "maintainers", "acme/api", True, []),
        ("on", "readers", "acme/api", True, []),
    ],
)
def test_who_sees_a_run(
    presence: str, scope: Any, repo: str, restricted: bool, added: list[Any]
) -> None:
    base = [{"kind": "you", "name": ""}, {"kind": "namespace_readers", "name": "team"}]
    assert visible_to("team", presence, scope, repo, restricted=restricted) == base + added


# ---- the disclosure ----------------------------------------------------------------


def test_the_disclosure_fixture_names_every_presence_key() -> None:
    assert set(DISCLOSURE["active"]) == ACTIVE_PRESENCE_KEYS
    assert set(DISCLOSURE["linked"]) == LINKED_PRESENCE_KEYS


def test_the_scope_settings_row_names_every_disclosed_word() -> None:
    page = (ROOT / "docs/reference/configuration.md").read_text()
    (row,) = [line for line in page.splitlines() if line.startswith("| `LOOM_RUN_PRESENCE_SCOPE`")]
    words = [w for part in DISCLOSURE.values() for w in part.values() if w]
    missing = [
        w
        for w in words
        if not any(
            re.search(rf"\b{re.escape(s)}\b", row) for s in ([w] if isinstance(w, str) else w)
        )
    ]
    assert not missing, f"the run_presence_scope description does not name {missing}"
