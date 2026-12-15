"""The state model of `loom authority migrate` (`authority_migration_model`), with reduced
bounds, each search a few seconds: as designed it finds no violation, and each rule it can
see, flipped, gives one. The full bounds, and the erasure and idempotency scenario left out
here, take about 15 minutes:
`python3 tests/unit/authority_migration_model.py --mutation-report`."""

from __future__ import annotations

import contextlib
import io
import itertools
from collections.abc import Iterator

import pytest

from tests.unit import authority_migration_model as model

# A scenario with the writers it does not need left out, so each search takes seconds.
_WRITES = ("writes", {"CLI_RUNS": 0, "MERGE": 0})
_ROLE = ("writes", {"CLI_RUNS": 0, "MERGE": 0, "ROLE_USER": 1})
_ERASURE = ("erasure", {"P_WRITES": 0, "MERGE": 0})
_VERIFICATION = ("verification", {"P_WRITES": 0, "CLI_RUNS": 0})
_IDEMPOTENCY = ("idempotency", {"CLI_RUNS": 0, "ROLE_USER": 0, "ASYNC": 0})

# Each rule whose mutation the model catches: where, and the invariant it breaks.
CAUGHT = {
    "boot_check": (_WRITES, "never_two_writing_authorities"),
    "fence_wait": (_WRITES, "acked_write_in_serving_authority"),
    "async_queue_empty": (_WRITES, model.CONVERGE),
    "fp_before_read": (_WRITES, model.CONVERGE),
    "switch_pg_first": (_WRITES, model.CONVERGE),
    "fence_precondition": (_ROLE, "acked_write_in_serving_authority"),
    "recovery_reads_pg": (_WRITES, model.CONVERGE),
    "abort_refuses_postgres": (_WRITES, model.CONVERGE),
    "abort_grant_back": (_WRITES, model.CONVERGE),
    "fp_content_sha": (_ERASURE, model.CONVERGE),
    "partset_sees_mutations": (_ERASURE, model.CONVERGE),
    "ledger_in_window": (_ERASURE, model.CONVERGE),
    "new_user_precondition": (_VERIFICATION, model.CONVERGE),
    "verify_readback": (_VERIFICATION, "verification_never_passes_on_differing_copy"),
    "record_after_verify": (_VERIFICATION, model.CONVERGE),
    "fp_not_watermark": (_IDEMPOTENCY, model.CONVERGE),
    "idem_in_window": (_IDEMPOTENCY, "idempotent_retry_replays"),
}
# Rules that cover each other: flipping all of them is caught, flipping fewer is masked.
COVERING = {
    ("mutation_check", "erasure_check"): (_ERASURE, "no_erased_or_redacted_content_in_postgres"),
    ("copy_final", "answer_check"): (_WRITES, model.CONVERGE),
    # A lock not taken: its check on every replica refuses, and so does the switch's.
    ("fence_lock", "fence_verify", "switch_recheck"): (_WRITES, model.CONVERGE),
}
# The rules the model cannot see at full bounds, and why. Each stays in the design as
# defence in depth or for what the model does not check.
_LOCKED = "the fence's lock (fence_lock) refuses every statement of the old user"
MASKED = {
    "freeze": _LOCKED + ", which no longer boots a replica that writes",
    "cli_check": _LOCKED + ", which the CLI writes as",
    "drain_lifts_fence": "stopping with the fence on is safe too; lifting it is what lets "
    "the erasure finish, which the model does not check",
    "scope_one_txn": "nothing reads the copy before the switch, and a crash between the "
    "two commits leaves the scope unrecorded, so a pass copies it again",
    "scope_delete_first": "a row the upsert keeps differs from the read, which "
    "verification (verify_readback) compares",
}


@pytest.fixture(autouse=True)
def _as_designed() -> Iterator[None]:
    yield
    model.DESIGN.clear()
    model.DESIGN.update(model.AS_DESIGNED)
    model.ENV.clear()
    model.ENV.update(model.ENV_DEFAULT)


def _search(scenario: tuple[str, dict[str, int]], *flipped: str) -> tuple[int, str]:
    """The search's exit code and its first line of output (the violation, if any)."""
    for rule in flipped:
        model.DESIGN[rule] = not model.DESIGN[rule]
    out = io.StringIO()
    with contextlib.redirect_stdout(out):
        code, _states, _secs, _where = model.run_scenarios([scenario[0]], scenario[1], quiet=True)
    return code, (out.getvalue().splitlines() or [""])[0]


def _cases(cases: dict) -> list:
    return [pytest.param(k, v, id=str(k)) for k, v in cases.items()]


def test_every_rule_is_caught_or_its_masking_explained() -> None:
    """Fails when a rule is added to the design without a mutation that catches it or a
    reason the model cannot see it."""
    pairs = {r for pair in COVERING for r in pair}
    assert set(model.DESIGN) == set(CAUGHT) | pairs | set(MASKED)
    assert not (set(CAUGHT) & pairs) and not (set(CAUGHT) & set(MASKED))
    assert not (pairs & set(MASKED))


@pytest.mark.parametrize(
    "scenario", [_WRITES, _ERASURE, _VERIFICATION, _IDEMPOTENCY], ids=lambda s: s[0]
)
def test_the_design_breaks_no_invariant(scenario: tuple[str, dict[str, int]]) -> None:
    """Fails when the design as written reaches a state that breaks an invariant."""
    assert _search(scenario) == (0, "")


@pytest.mark.parametrize(("rule", "expected"), _cases(CAUGHT))
def test_a_rule_flipped_breaks_an_invariant(rule: str, expected: tuple) -> None:
    """Fails when the model finds no violation, or another one, with a rule it is meant to
    catch turned off: the model would not check that rule."""
    scenario, invariant = expected
    assert _search(scenario, rule) == (1, f"VIOLATION: {invariant}")


@pytest.mark.parametrize(("rules", "expected"), _cases(COVERING))
def test_covering_rules_flipped_together_break_an_invariant(rules: tuple, expected: tuple) -> None:
    """Fails when rules that cover each other are not caught together, or when any fewer of
    them are: a rule that needs no partner belongs in `CAUGHT`."""
    scenario, invariant = expected
    assert _search(scenario, *rules) == (1, f"VIOLATION: {invariant}")
    for n in range(1, len(rules)):
        for fewer in itertools.combinations(rules, n):
            model.DESIGN.update(model.AS_DESIGNED)
            assert _search(scenario, *fewer) == (0, ""), fewer


@pytest.mark.parametrize("record", ["clickhouse", "migrating", "postgres"])
def test_an_admin_creates_the_new_user_whatever_clickhouse_records(record: str) -> None:
    """Fails when the model lets ClickHouse's record stop the second user's creation: an
    administrator creates it and runs `loom ch-setup --print-sql`'s grants for it, and
    neither reads the record (`ch_setup._moving` guards only what `loom ch-setup` runs
    itself). A GRANT to Loom's user is no step of its own: the fence revokes nothing, so a
    grant changes nothing it holds."""
    s = model.rep(model.initial_states()[0], new_user=False, ch_auth=record)
    steps = [label for label, _ in model.admin_steps(s)]
    assert steps == ["admin: CREATE USER for the new ClickHouse user"]
