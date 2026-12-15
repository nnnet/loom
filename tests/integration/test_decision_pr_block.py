"""`decision.pr_block` on live ClickHouse, in this process: a PR's block from the
decisions its linked runs recorded.

The block lists a run's current decisions with a `Loom-Run:` line for the run; a later
call over the applied body adds a new decision, removes a superseded one with its
successor's line, adds a second session's decision on the same PR, and changes nothing when
nothing moved. A user-scoped or high-sensitivity decision is counted and never shown, a
namespace the caller cannot read is not counted at all, and a decision that turns high
leaves the block as private. A run with two PRs gives each decision to one of them by the
paths it names. With every decision superseded the block keeps its markers around the
empty-state line.

Skips without LOOM_CH_HOST.
"""

from __future__ import annotations

import asyncio
import itertools
import uuid
from collections.abc import AsyncIterator, Iterator
from datetime import UTC, datetime, timedelta
from typing import Any

import pytest

from server.memory.api.models_pr_block import DecisionPrBlockInput, DecisionPrBlockOutput
from server.memory.domain import pr_block
from tests.integration._in_process import stores
from tests.integration._resources import as_person, unique_org

pytestmark = [pytest.mark.asyncio, pytest.mark.usefixtures("ch_target_required")]

REMOTE = "https://github.com/acme/pr-block.git"
REPO = "github.com/acme/pr-block"
ALICE, BOB = "alice@example.com", "bob@example.com"
PR = 7
# Each decision is made a second after the one before, an hour ago: the block lists its
# entries by when they were made, which two records in one second would leave to the key.
_MADE = (
    datetime.now(UTC).replace(tzinfo=None, microsecond=0)
    - timedelta(hours=1)
    + timedelta(seconds=i)
    for i in itertools.count()
)


@pytest.fixture(scope="module")
async def ch() -> AsyncIterator[Any]:
    async with stores() as client:
        yield client


@pytest.fixture(autouse=True)
def registry_read() -> Iterator[None]:
    """A registry read that lists no repository: the PR's repository is one Loom does not
    index, so the block reads the runs that linked themselves to the PR."""
    from server.code.domain.index.repos import set_registry_repos

    set_registry_repos([], frozenset())
    yield
    set_registry_repos([], frozenset())


@pytest.fixture
def space(ch: Any) -> dict[str, str]:
    tag = uuid.uuid4().hex[:8]
    return {"org": unique_org("pr-block"), "ns": f"coding-{tag}", "tag": tag}


def _run_id(label: str) -> str:
    return f"{label}-{uuid.uuid4().hex[:8]}"


async def _begin(s: dict[str, str], run_id: str) -> None:
    from server.tasks.api.models_run import RunBeginInput
    from server.tasks.app.run import handle_run_begin

    with as_person(ALICE, s["org"], s["ns"]):
        await handle_run_begin(
            RunBeginInput(
                org=s["org"],
                namespace=s["ns"],
                agent="claude",
                run_id=run_id,
                goal="Retry failed uploads",
                repo=REMOTE,
                branch="feat/retry",
            )
        )


async def _link(s: dict[str, str], run_id: str, pr: int) -> None:
    from server.tasks.api.models_run import RunProgressInput
    from server.tasks.app.run_progress import handle_run_progress

    with as_person(ALICE, s["org"], s["ns"]):
        out = await handle_run_progress(
            RunProgressInput(org=s["org"], namespace=s["ns"], run_id=run_id, pr_number=pr)
        )
    assert out.skipped == [], out.skipped
    await asyncio.sleep(0.01)  # each link a millisecond apart at least


async def _decide(
    s: dict[str, str],
    scenario: str,
    run_id: str,
    *,
    outcome: str = "",
    files: list[str] | None = None,
    namespace: str = "",
    user_id: str = "-",
    subject: str = ALICE,
) -> str:
    from server.memory.api.models_decision import DecisionRecordInput
    from server.memory.app.decision import handle_decision_record

    ns = namespace or s["ns"]
    with as_person(subject, s["org"], ns):
        out = await handle_decision_record(
            DecisionRecordInput(
                org=s["org"],
                namespace=ns,
                agent="claude",
                user_id=user_id,
                run_id=run_id,
                category="design",
                scenario=f"{scenario} {s['tag']}",
                reasoning=f"Because {scenario.lower()} matters",
                outcome=outcome or f"Settled: {scenario.lower()}",
                alternatives=["Do nothing — rejected: uploads keep failing", "Retry forever"],
                files=files,
                valid_at=next(_MADE),
            )
        )
    return out.memory_key


async def _block(
    s: dict[str, str], pr: int = PR, *, namespace: str = "", **kw: Any
) -> DecisionPrBlockOutput:
    """The block for `pr`, asked by Alice as a writer of `namespace` alone (default the
    space's)."""
    from server.memory.app.pr_block import handle_decision_pr_block

    ns = namespace or s["ns"]
    with as_person(ALICE, s["org"], ns):
        out = await handle_decision_pr_block(
            DecisionPrBlockInput(org=s["org"], namespace=ns, repo=REPO, pr_number=pr, **kw)
        )
    assert out.degraded == [], out.degraded
    return out


async def _row_id(ch: Any, s: dict[str, str], key: str) -> str:
    row = await ch.query_one(
        "SELECT toString(memory_id) AS id FROM loom.memory FINAL"
        " WHERE org = {org:String} AND namespace = {ns:String} AND memory_key = {key:String}"
        " AND user_id = '-'",
        params={"org": s["org"], "ns": s["ns"], "key": key},
    )
    assert row is not None, key
    return str(row["id"])


async def _supersede(ch: Any, s: dict[str, str], old: str, new: str) -> None:
    """`new` supersedes `old`, as conflicts.resolve settles a conflict between them."""
    from server.memory.api.models_conflicts import ConflictsResolveInput
    from server.memory.app.conflicts_ops import handle_conflicts_resolve
    from server.memory.store import lifecycle

    ids = {k: await _row_id(ch, s, k) for k in (old, new)}
    peers = {ids[old]: ids[new], ids[new]: ids[old]}
    await lifecycle.write_versions_by_ids(
        s["org"],
        list(peers),
        lambda r: {"status": "conflicted", "conflict_with": [peers[str(r.memory_id)]]},
        namespace=s["ns"],
    )
    out = await handle_conflicts_resolve(
        ConflictsResolveInput(
            org=s["org"], namespace=s["ns"], memory_id=ids[new], decision="revise", reason="moved"
        )
    )
    assert out.resolved


def _outside(body: str) -> tuple[str, str]:
    """The text before and after the block in `body`."""
    found = pr_block.find_block(body)
    assert isinstance(found, pr_block.Found)
    return body[: found.start], body[found.end :]


async def _two_decisions(s: dict[str, str]) -> tuple[str, str, str]:
    """Run R linked to the PR with decisions D1 and D2."""
    run = _run_id("r")
    await _begin(s, run)
    d1 = await _decide(s, "Where uploads retry", run)
    d2 = await _decide(s, "How long a retry waits", run)
    await _link(s, run, PR)
    return run, d1, d2


async def test_block_lists_a_runs_decisions(space: dict[str, str]) -> None:
    run, d1, d2 = await _two_decisions(space)
    out = await _block(space)
    assert [d.key for d in out.decisions] == [d1, d2]
    assert [d.namespace for d in out.decisions] == [space["ns"]] * 2
    assert out.runs == [run] and out.runs_from == ["linked"]
    assert d1 in out.block and d2 in out.block and f"Loom-Run: {run}" in out.block
    assert out.body is None and out.offer_hash == out.hash and out.forge == "github"


async def test_title_only_edit_after_d3_adds_one(space: dict[str, str]) -> None:
    run, _, _ = await _two_decisions(space)
    text = "Retries failed uploads.\n\nCloses #12.\n"
    applied = await _block(space, body=text)
    assert applied.changed and applied.body is not None
    assert applied.body.startswith(text)
    d3 = await _decide(space, "Which errors retry", run)
    out = await _block(space, body=applied.body)
    assert [d.key for d in out.added] == [d3] and out.removed == []
    assert out.changed and out.body is not None
    assert _outside(out.body) == _outside(applied.body)


async def test_superseded_decision_is_removed_with_its_successor(
    ch: Any, space: dict[str, str]
) -> None:
    run, d1, d2 = await _two_decisions(space)
    applied = await _block(space, body="Retries failed uploads.\n")
    d4 = await _decide(space, "Where uploads retry now", run, outcome="Retry in the worker")
    await _supersede(ch, space, d1, d4)
    out = await _block(space, body=applied.body)
    assert [(r.key, r.why, r.successor_line) for r in out.removed] == [
        (d1, "superseded", "Retry in the worker")
    ]
    assert out.removed[0].line == "Settled: where uploads retry"
    assert [d.key for d in out.decisions] == [d2, d4]
    assert d1 not in out.block


async def test_second_session_on_the_branch_adds_its_decision(space: dict[str, str]) -> None:
    run, d1, d2 = await _two_decisions(space)
    applied = await _block(space, body="Retries failed uploads.\n")
    second = _run_id("r2")
    await _begin(space, second)
    await _link(space, second, PR)
    d5 = await _decide(space, "Where retry counts live", second)
    out = await _block(space, body=applied.body)
    assert [d.key for d in out.added] == [d5]
    assert out.runs == [run, second]
    assert f"Loom-Run: {run}" in out.block and f"Loom-Run: {second}" in out.block


async def test_second_call_is_current(space: dict[str, str]) -> None:
    await _two_decisions(space)
    applied = await _block(space, body="Retries failed uploads.\n")
    again = await _block(space, body=applied.body)
    assert again.changed is False and again.body == applied.body
    assert again.hash == applied.hash and again.added == [] and again.removed == []


async def test_kept_private(space: dict[str, str]) -> None:
    run, d1, d2 = await _two_decisions(space)
    mine = "Keep my retry notes to myself"
    await _decide(space, "Personal retry notes", run, outcome=mine, user_id="alice")
    pin = "The badge PIN is 4471 for the upload rack"
    await _decide(space, "Upload rack access", run, outcome=pin)
    out = await _block(space)
    assert [d.key for d in out.decisions] == [d1, d2]
    assert (out.withheld.private, out.withheld.sensitive) == (1, 1)
    assert len(out.withheld.private_keys) == 1
    for word in (mine, pin, "4471", space["ns"], "github.com", "sensitive"):
        assert word not in out.block, word
        assert word not in out.preview, word


async def test_user_scoped_record_over_a_team_row_is_withheld(space: dict[str, str]) -> None:
    run, d1, d2 = await _two_decisions(space)
    team, theirs = "Retry from the queue", "Retry from the client"
    shared = await _decide(space, "Where retries start", run, outcome=team)
    again = await _decide(
        space, "Where retries start", run, outcome=theirs, user_id="bob", subject=BOB
    )
    assert again == shared
    out = await _block(space)
    assert [d.key for d in out.decisions] == [d1, d2]
    assert out.withheld.private == 1
    assert [k.key for k in out.withheld.private_keys] == [shared]
    assert team not in out.block and theirs not in out.block


async def test_unreadable_namespace_uncounted(space: dict[str, str]) -> None:
    run, d1, d2 = await _two_decisions(space)
    other = f"other-{space['tag']}"
    hidden = "Retry through the other team's proxy"
    await _decide(space, "Which proxy retries", run, outcome=hidden, namespace=other)
    out = await _block(space, namespaces=[other])
    assert [d.key for d in out.decisions] == [d1, d2]
    assert (out.withheld.private, out.withheld.sensitive, out.more) == (0, 0, 0)
    assert out.not_current.model_dump() == {"superseded": 0, "retired": 0, "expired": 0}
    assert hidden not in out.block and other not in out.block
    # Its reader, naming the run, is shown it.
    seen = await _block(space, namespace=other, run_id=run)
    assert [d.line for d in seen.decisions] == [hidden]


async def test_later_high_is_removed_private(ch: Any, space: dict[str, str]) -> None:
    from server.memory.store import lifecycle

    _, d1, d2 = await _two_decisions(space)
    applied = await _block(space, body="Retries failed uploads.\n")
    await lifecycle.write_versions_by_ids(
        space["org"],
        [await _row_id(ch, space, d1)],
        lambda _: {"sensitivity": "high"},
        namespace=space["ns"],
    )
    out = await _block(space, body=applied.body)
    assert [(r.key, r.why, r.successor_line) for r in out.removed] == [(d1, "private", "")]
    assert [d.key for d in out.decisions] == [d2]
    assert out.withheld.sensitive == 1
    assert d1 not in out.block


async def test_twelve_decisions(space: dict[str, str]) -> None:
    run = _run_id("r")
    await _begin(space, run)
    for i in range(12):
        await _decide(space, f"Retry rule {i:02d}", run)
    await _link(space, run, PR)
    out = await _block(space)
    assert len(out.decisions) == 10 and out.more == 2


async def test_two_prs_of_one_session(space: dict[str, str]) -> None:
    pr_a, pr_b = 11, 12
    upload, billing = "services/upload/handler.py", "services/billing/invoice.py"
    run = _run_id("r")
    await _begin(space, run)
    await _link(space, run, pr_a)
    d1 = await _decide(space, "Where uploads retry", run, files=[upload])
    await _link(space, run, pr_b)
    d2 = await _decide(space, "How invoices round", run, files=[billing])

    a = await _block(space, pr_a, pr_files=[upload])
    assert [d.key for d in a.decisions] == [d1]
    b = await _block(space, pr_b, pr_files=[billing])
    assert [d.key for d in b.decisions] == [d2]
    assert b.elsewhere.model_dump() == {"count": 1, "prs": [pr_a]}
    assert [d.key for d in (await _block(space, pr_a, pr_files=[upload])).decisions] == [d1]

    retry = "services/upload/retry.py"
    d3 = await _decide(space, "Which upload errors retry", run, files=[retry])
    a = await _block(space, pr_a, pr_files=[upload, retry])
    assert [d.key for d in a.decisions] == [d1, d3]
    b = await _block(space, pr_b, pr_files=[billing])
    assert [d.key for d in b.decisions] == [d2]
    assert b.elsewhere.model_dump() == {"count": 2, "prs": [pr_a]}


async def test_all_superseded_empties_the_block(ch: Any, space: dict[str, str]) -> None:
    run, d1, d2 = await _two_decisions(space)
    applied = await _block(space, body="Retries failed uploads.\n")
    elsewhere = f"elsewhere-{space['tag']}"  # the successors belong to no run of the PR
    for old, scenario in ((d1, "Where uploads retry now"), (d2, "How long a retry waits now")):
        new = await _decide(space, scenario, elsewhere)
        await _supersede(ch, space, old, new)
    out = await _block(space, body=applied.body)
    assert out.decisions == [] and [r.why for r in out.removed] == ["superseded"] * 2
    assert pr_block.empty_line([run]) in out.block
    assert out.body is not None and isinstance(pr_block.find_block(out.body), pr_block.Found)
    assert out.not_current.superseded == 2
    assert out.offer_hash == ""


async def test_no_run_and_no_decisions(space: dict[str, str]) -> None:
    out = await _block(space)
    assert (out.runs, out.decisions, out.block, out.hash) == ([], [], "", "")
    run = _run_id("r")
    await _begin(space, run)
    await _link(space, run, PR)
    out = await _block(space)
    assert out.runs == [run] and out.decisions == [] and out.block == ""
