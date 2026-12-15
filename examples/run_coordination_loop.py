"""A software factory's loop on the run plane: a worker reports checks against its task's
requirements and asks a person when it cannot decide, while an orchestrator polls for the
runs that are stuck or wait on a person.

The worker is one `agent.run.scope(...)`:

  1. `run.begin` with the task's id and its acceptance list as `requirements`, then a
     report that opens the run's turn, so the run reads `working`.
  2. `run.check(...)` reports a check with the requirement it covers. `run.get` marks a
     requirement covered once a check naming it passed and no later check of that name
     failed.
  3. `run.ask(...)` posts a question to the namespace's question inbox, and `.wait()`
     holds the worker until a person answers it or an earlier answer settles it. While
     it waits, the run reads `waiting_on_person` with the reason `question`.
  4. On exit `run.complete` closes the run with its summary.

The orchestrator polls `run.active` every 5 seconds for the runs that are `stuck` or
`waiting_on_person`, with a one-hour idle window because a build can run for 40 minutes,
and prints each change. It acts on none: Loom reports, the orchestrator decides.

Run against any Loom:
    export LOOM_BASE_URL=http://localhost:7777
    export LOOM_API_KEY=<token>          # with auth on
    python examples/run_coordination_loop.py

The worker prints its question's id. Answer it from another terminal with
`loom questions answer <id> recommended --namespace examples`, or on the dashboard's
Tasks page. Once a person answered it there, a second run of the script is answered
from that decision and asks nobody.

`tests/unit/test_examples_smoke.py` runs the loop against a scripted Loom.
"""

from __future__ import annotations

import asyncio
import os

from loom import Agent

TASK_ID = "fix-flaky-upload"
REQUIREMENTS = [
    {"id": "R1", "text": "The upload test passes ten times in a row."},
    {"id": "R2", "text": "The upload module passes the linter."},
]
QUESTION = "Should a failed upload be retried before the request fails?"
OPTIONS = [
    {"id": "retry", "label": "Retry twice, then fail", "why": "Rides out a storage node restart"},
    {"id": "fail", "label": "Fail at once", "why": "The caller already retries"},
]
# The states the orchestrator watches, and how long a run with an open turn may report
# nothing before it reads `stuck`: the deployment's 30 minutes is shorter than a build.
WATCHED = ["stuck", "waiting_on_person"]
IDLE_SECONDS = 3600
POLL_SECONDS = 5.0


async def work(agent: Agent) -> str:
    """One task as a run: two checks of R1 around a question to a person, one of R2, and
    a summary on exit. Returns the answer's label, '' when the question was dismissed."""
    async with agent.run.scope(
        goal="Fix the flaky upload test", task_id=TASK_ID, requirements=REQUIREMENTS
    ) as run:
        await run.progress(doing="Reproducing the flaky upload test")
        await run.check(
            "pytest",
            "fail",
            command="pytest tests/test_upload.py",
            summary="1 failed: test_upload_after_restart",
            requirement="R1",
        )
        question = await run.ask(
            QUESTION,
            OPTIONS,
            "retry",
            recommended_reason="The failure is a storage node restart, which a retry outlasts.",
            context="test_upload_after_restart fails when the node restarts mid-upload.",
        )
        print(f"asked {question.question_id}: {question.status}")
        if question.is_open:
            # The id's first 8 characters, as `loom questions` lists it.
            short, ns = question.question_id[:8], agent.namespace
            print(f"answer it: loom questions answer {short} recommended --namespace {ns}")
        await question.wait()
        print(f"answer: {question.label or '-'} ({question.status})")
        if not question.label:
            # Dismissed: nobody decided, so the task stops here.
            run.status = "cancelled"
            return ""
        await run.progress(doing=f"Applying the answer: {question.label}")
        await run.check(
            "pytest",
            "pass",
            command="pytest tests/test_upload.py --count 10",
            summary="10 passed",
            requirement="R1",
        )
        await run.check("ruff", "pass", command="ruff check src/upload", requirement="R2")
        run.summary = {"done": f"Failed uploads: {question.label}. The test passes ten times."}
        return question.label


async def watch(agent: Agent, namespaces: list[str], done: asyncio.Event) -> None:
    """The orchestrator's poll: print each run that becomes stuck or starts waiting on a
    person, and each that stops, until `done` is set."""
    seen: dict[str, str] = {}
    while True:
        answer = await agent.run.active(
            namespaces=namespaces, states=WATCHED, stuck_idle_seconds=IDLE_SECONDS
        )
        now = {r["run_id"]: f"{r['state']} ({r['reason']})" for r in answer.get("runs", [])}
        for run_id, state in now.items():
            if seen.get(run_id) != state:
                print(f"orchestrator: {run_id} is {state}")
        for run_id in seen.keys() - now.keys():
            print(f"orchestrator: {run_id} is no longer stuck or waiting")
        seen = now
        try:
            await asyncio.wait_for(done.wait(), POLL_SECONDS)
            return
        except TimeoutError:
            continue


async def main() -> None:
    org = os.environ.get("LOOM_ORG", "dev")
    namespace = os.environ.get("LOOM_NAMESPACE", "examples")
    async with (
        Agent(org, namespace, "factory-worker") as worker,
        Agent(org, namespace, "factory-orchestrator") as orchestrator,
    ):
        done = asyncio.Event()
        poll = asyncio.create_task(watch(orchestrator, [namespace], done))
        try:
            await work(worker)
        finally:
            done.set()
            await poll


if __name__ == "__main__":
    asyncio.run(main())
