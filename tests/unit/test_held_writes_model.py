"""The held-writes state model (`held_writes_model.py`) as a test.

Each design rule the model checks is one flag; with the rule flipped, a small scenario
reaches the named violation, so the model still tells the rule apart from its absence.
The design's own runs, and the rules caught only in larger scenarios, take a minute or more
each and are the script's (`python3 tests/unit/held_writes_model.py`, with
`--mutation-sweep` for the rules).
"""

from __future__ import annotations

import contextlib
import io
from collections.abc import Iterator

import pytest

from tests.unit import held_writes_model as model

# (rule flipped, the scenario that catches it, the violation it reaches)
_FAST = [
    ("verdict_with_head", "erasure-N", "head_moves_only_with_admitted_verdict"),
    ("supersede_check", "bounds", "older_held_superseded_by_newer_commit"),
    ("rechecks_in_commit", "bounds", "older_held_superseded_by_newer_commit"),
    ("recheck_erasure_ledger", "erasure-N-1", "no_erased_content_served"),
    ("erase_held_rows", "erasure-N", "erased_held_content_removed_within_bound"),
    ("held_erasure_sweep", "erasure-N-1", "erased_held_content_removed_within_bound"),
    ("match_on_completion", "erasure-N-1", "no_erased_content_served"),
    ("defer_on_unfinished_erasure", "erasure-N-1", "no_erased_content_served"),
    ("held_bounds", "bounds-ns", "held_bounds_respected"),
    ("ns_bound_check", "bounds-ns", "held_bounds_respected"),
    ("bound_before_store", "bounds-ns", "answer_503_stores_nothing"),
    ("held_not_a_revision", "erasure-N", "held_content_published_only_after_admitted"),
    ("bound_check_in_hold_txn", "bounds-ns", "held_bounds_respected"),
    ("org_bound_lock", "bounds", "held_bounds_respected"),
    ("idempotent_held_answer", "erasure-N", "idempotent_retry_replays_held"),
    ("bulk_set_not_held", "bounds", "delete_pin_bulk_never_held"),
]


@pytest.fixture(autouse=True)
def _design() -> Iterator[None]:
    yield
    model.DESIGN.clear()
    model.DESIGN.update(model.DEFAULT_DESIGN)


def _run(scenario: str, *flipped: str) -> tuple[bool, str | None]:
    for name in flipped:
        model.DESIGN[name] = not model.DEFAULT_DESIGN[name]
    with contextlib.redirect_stdout(io.StringIO()):
        ok, _states, _secs, violation = model.run_all(verbose=False, only=[scenario])
    return ok, violation


def test_every_rule_is_checked_here_or_named_as_caught_only_by_the_full_run() -> None:
    full_run_only = {
        "recheck_erased_ids",
        "recheck_blacklist",
        "recheck_policy_generation",
        "delete_pin_direct",
        "lease_fence",
        "verdict_once",
        "admit_in_commit_order",
    }
    tested = {rule for rule, _, _ in _FAST}
    assert tested | full_run_only == set(model.DEFAULT_DESIGN)
    assert not tested & full_run_only
    assert all(model.DEFAULT_DESIGN.values())


@pytest.mark.parametrize(("rule", "scenario", "violation"), _FAST)
def test_a_flipped_rule_reaches_its_violation(rule: str, scenario: str, violation: str) -> None:
    assert _run(scenario, rule) == (False, violation)
