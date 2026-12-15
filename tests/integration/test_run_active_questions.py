"""A run that waits on a person reads so on the board: an open question puts the run in
`waiting_on_person` with reason `question` and names it; an answer or a dismissal takes
it back to `working`; and a Loom task blocked on a person puts the run that names it in
`waiting_on_person` with reason `task_blocked`.

Needs LOOM_BASE_URL.
"""

from __future__ import annotations

import sys
from pathlib import Path
from typing import Any

import httpx
import pytest

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))

from tests.integration._resources import letters_id, past_rate_limit, unique_org  # noqa: E402

pytestmark = pytest.mark.asyncio

NS = "board"
OPTIONS = [
    {"id": "a", "label": "Pin the runner image by digest", "why": "it drifted twice"},
    {"id": "b", "label": "Float on the latest tag", "why": "fewer bumps"},
]


class _Api:
    """The server's ops for one org, each call under the token it names."""

    def __init__(self, url: str, org: str, tokens: dict[str, str]) -> None:
        self.url, self.org, self.tokens = url, org, tokens

    async def call(self, who: str, op: str, **body: Any) -> dict[str, Any]:
        headers = {"Authorization": f"Bearer {self.tokens[who]}"}
        async with httpx.AsyncClient(base_url=self.url, timeout=90.0, trust_env=False) as c:
            r = await past_rate_limit(
                lambda: c.post(
                    f"/v1/{op}", json={"org": self.org, "namespace": NS, **body}, headers=headers
                )
            )
        assert r.status_code == 200, f"{op}: {r.status_code} {r.text[:600]}"
        return dict(r.json())

    async def working_run(self) -> str:
        """A run begun as a coding plugin begins one, with its turn open."""
        begun = await self.call(
            "service",
            "run.begin",
            agent="claude-code",
            goal="Pin the CI runner image",
            environment="claude-code",
            presence="off",
        )
        run_id = str(begun["run_id"])
        await self.call("service", "run.progress", run_id=run_id, turn_open=True, signal_seq=1)
        return run_id

    async def ask(self, run_id: str) -> dict[str, Any]:
        return await self.call(
            "service",
            "question.ask",
            agent="claude-code",
            run_id=run_id,
            question=f"Which runner image does the deploy job use? {letters_id()}",
            options=OPTIONS,
            recommended="a",
            recommended_reason="The image drifted twice this month.",
        )

    async def board(self, run_id: str) -> dict[str, Any]:
        listed = await self.call("service", "run.active")
        (run,) = [r for r in listed["runs"] if r["run_id"] == run_id]
        return run


@pytest.fixture
def api(control_plane_url: str, mint_test_token: Any) -> _Api:
    org = unique_org("run-board")
    return _Api(
        control_plane_url,
        org,
        {
            "service": mint_test_token(
                org=org, namespaces=[NS], roles=["writer"], subject="ci-runner"
            ),
            "admin": mint_test_token(org=org, namespaces=[NS], roles=["admin", "writer"]),
        },
    )


async def test_a_question_waits_on_a_person_until_it_is_answered_or_dismissed(
    api: _Api,
) -> None:
    run_id = await api.working_run()
    assert (await api.board(run_id))["state"] == "working"

    asked = await api.ask(run_id)
    run = await api.board(run_id)
    assert (run["state"], run["reason"], run["open_questions"]) == (
        "waiting_on_person",
        "question",
        1,
    ), run
    assert run["oldest_question"] == {
        "question_id": asked["question_id"],
        "inbox": f"questions-{NS}",
        "namespace": NS,
    }, run
    story = await api.call("service", "run.get", run_id=run_id)
    assert (story["state"]["state"], story["state"]["reason"]) == ("waiting_on_person", "question")
    assert story["state"]["state_since"] == run["state_since"], (story["state"], run)

    await api.call(
        "admin", "question.answer", agent="loom-ui", question_id=asked["question_id"], choice="a"
    )
    run = await api.board(run_id)
    assert (run["state"], run["open_questions"]) == ("working", 0), run
    assert "oldest_question" not in run, run

    second = await api.ask(run_id)
    assert (await api.board(run_id))["state"] == "waiting_on_person"
    await api.call("service", "task.cancel", task_id=second["question_id"], reason="moot")
    run = await api.board(run_id)
    assert (run["state"], run["open_questions"]) == ("working", 0), run


async def test_a_task_blocked_on_a_person_holds_the_run_that_names_it(api: _Api) -> None:
    inbox = f"board-work-{letters_id()}"
    await api.call("admin", "inbox.register", inbox=inbox, owner_agent="worker")
    made = await api.call("admin", "task.create", inbox=inbox, kind="chore", title="tag it")
    task_id = made["task"]["task_id"]
    claimed = await api.call("service", "task.claim", task_id=task_id, agent="worker")
    run_id = await api.working_run()
    await api.call("service", "run.progress", run_id=run_id, task_id=task_id, signal_seq=2)
    assert (await api.board(run_id))["state"] == "working"

    await api.call(
        "service",
        "task.block",
        task_id=task_id,
        agent="worker",
        fence=claimed["task"]["fence"],
        reason="which tag?",
        blocked_on="human",
    )
    run = await api.board(run_id)
    assert (run["state"], run["reason"], run["open_questions"]) == (
        "waiting_on_person",
        "task_blocked",
        0,
    ), run
    story = await api.call("service", "run.get", run_id=run_id)
    assert story["state"]["reason"] == "task_blocked", story["state"]
