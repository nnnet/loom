---
title: Coordinate parallel coding agents on one repository
description: See every coding agent your team runs, warn agents before they change the same code, answer their questions, and trace a line to the run that wrote it.
seo:
  title: Coordinate parallel coding agents
---

# Parallel coding agents on one repository

ClickHouse Loom shows every coding agent your team runs on a repository, tells an agent
when another active run is changing the code it is about to edit, holds the questions an
unattended agent asks a person, and traces a line of code back to the run that wrote it.

The board, the checks, the questions and the warnings about the same file need a Loom
token and the Claude Code or Codex plugin, or the Python SDK. Warnings about the callers
of a changed symbol need the repository in the code index; tracing a line, catching up
and the runs of a merged pull request also need PR history
([before you start](../features/runs.md#before-you-start)). Loom reports what each run
does. It never stops, assigns or messages an agent.

## What you get

- **Active runs.** Each run's state (working, waiting on you, stuck), what it is doing,
  its branch, worktree and checks, on the Runs page and from `loom runs`.
  [Active runs](../features/runs.md#active-runs)
- **Overlaps before an edit.** The plugin tells an agent which other active run is
  changing the file it edits, or a symbol that file calls. The agent keeps going unless
  its change touches that work, and then tells its person first.
  [Before an edit](../features/runs.md#before-an-edit)
- **Questions.** An agent with no person attending asks with
  [`question.ask`](../reference/operations/question.md#questionask) and waits.
  A person answers on the Tasks page or with `loom questions`, and the answer is
  recorded as a decision that settles the same question next time.
  [Questions](../features/tasks-and-decisions.md#questions)
- **Checks and requirement coverage.** A run reports the tests and linters it ran, from
  its session or from CI, and which of its task's requirements each one covers.
  [Checks](../features/runs.md#checks)
- **Why a line exists.** The merged pull request that last changed a line, the run that
  made the change, and that run's goal, checks and decisions.
  [Why a line exists](../features/code-index/history-and-prs.md#why-a-line-exists)
- **Catch up.** What merged in a folder since you last looked, with the runs and
  decisions behind each pull request.
  [Catch up on an area](../features/code-index/history-and-prs.md#catch-up-on-an-area)
- **An open pull request's evidence.** The runs that produced it, with their checks and
  which requirements passed, before you read the diff.
  [Runs linked to a PR](../features/code-index/history-and-prs.md#runs-linked-to-a-pr)
- **Who sees what.** A teammate's run is read in full only through a shared team
  namespace or a grant. A repository's maintainers see that it runs, never its goal or
  replies. [Who sees a run](../features/runs.md#who-sees-a-run)

## A day with parallel agents

### Watch your sessions

A developer runs three coding sessions in three worktrees of `acme/api`. `loom runs`
lists them, one row a run, with its worktree, branch and checks and a state such as
"Waiting on you: permission prompt shown 5 min ago" or "Stuck: pytest failing, 3 in a
row". `loom runs --watch` lists them again every 10 seconds. The Runs page's Active tab
shows the same runs, beside the runs of other people in the namespaces the developer
reads, and the sidebar's Runs badge counts the runs that need the developer: a question,
a permission prompt, a task blocked on a person, or a stuck run
([on the dashboard](../features/runs.md#on-the-dashboard)).

### Two sessions, one type

A Codex session on `feat/invoice-rename` changes `billing.models.Invoice`. A Claude Code
session of the same developer is about to edit a file that calls it. In a repository the
code index holds, the plugin tells the second session's agent before that edit:

```text
Loom: your other codex run on branch feat/invoice-rename (active 2 min ago) is changing `billing.models.Invoice`, which this file calls. Keep going unless your edit changes `Invoice`'s signature or how this file calls it. If it does, tell your person first and name that run.
```

Two runs that edit the same file are told so whether or not the repository is indexed.
A teammate's run in a namespace the developer does not read is shown only when that run
chose presence. Under the default scope, a developer who reads the repository's code
index but does not maintain it gets a line that names nothing of the other run:

```text
Loom: Another active run on this repository is changing `billing.models.Invoice`, which this file calls (details hidden). Keep going unless your edit changes `Invoice`'s signature or how this file calls it. If it does, tell your person first that another run is changing `Invoice`. Maintainers of acme/api can see which run.
```

Nothing is locked, and both runs can still change the file
([overlaps you cannot see in full](../features/runs.md#overlaps-you-cannot-see-in-full)).

### From a line to the session that wrote it

A reviewer reads a line that looks wrong and runs
`loom why src/billing/rounding.py:40-60 --repo acme/api`. It names the merged pull
requests that last changed those lines and the runs linked to each: the goal, the
summary, the requirements and whether each is covered, the checks, and the decisions the
run recorded. On the dashboard, **Why** on a step of a merged pull request's review brief
shows the same. A run recorded in a namespace the reviewer does not read is shown to a
maintainer of the repository as presence: its person, client, checks and requirement
coverage, with "Details hidden". Anyone else reads "No run you can read is linked. Runs
are shared through a team namespace or a grant." With PR history off, `loom why` says
"PR history is off on this deployment: an operator sets
LOOM_CODE_PR_HISTORY_ENABLED=true."

### A question from an unattended run

A run with no person attending, such as a nightly job or a worker an orchestrator
started, reaches a choice it should not make alone. It asks with `question.ask`: the
question, two to six options and the one it recommends. The question waits in the
namespace's question inbox, `questions-<namespace>`, and the run reads
`waiting_on_person` until someone answers. The person it is for sees it on the Tasks
page's **Questions for you** tile and in the header's task bell, and a Claude Code
session start tells them, at most once a day:

```text
1 agent question for you in questions-my-team: answer it in the Loom dashboard or with `loom questions`.
```

**Accept recommendation** on the Tasks page, or `loom questions answer <id> recommended`
at a terminal, records the answer as a decision and wakes the run. A later question that
a person already decided is answered from that decision without asking anyone
([precedents](../features/tasks-and-decisions.md#asking)). An agent whose person attends
the conversation asks there instead, and the Claude Code plugin records that answer as a
decision too.

### Catch up after time away

Back after a week away, a developer runs `loom catch-up src/billing/` in the checkout. It
lists the pull requests merged in that folder since the developer last caught up there,
oldest first and grouped by module, each with its review brief's headline, the changed
definitions others call most, the runs linked to it, their checks and their decisions. At
a terminal it then keeps the newest one as the developer's position, so the next
catch-up starts after it; `--no-remember` keeps none. The repository's **Catch up** tab
on the dashboard lists the same, with **Mark as caught up**.

### A factory loop

An orchestrator starts worker runs on tasks and watches them. Each worker reports its
checks against its task's requirements and asks a person when it cannot decide. The
orchestrator polls [`run.active`](../reference/operations/run.md#runactive) for the runs
that are stuck or wait on a person, and decides what to do about them. `examples/run_coordination_loop.py` is that loop:

```python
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
import contextlib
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


async def work(agent: Agent) -> None:
    """One task as a run: two checks of R1 around a question to a person, one of R2, and
    a summary on exit."""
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
            return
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


async def watch(agent: Agent, namespaces: list[str], done: asyncio.Event) -> None:
    """The orchestrator's poll: print each run that becomes stuck or starts waiting on a
    person, and each that stops, until `done` is set."""
    seen: dict[str, str] = {}
    while not done.is_set():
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
        with contextlib.suppress(TimeoutError):
            await asyncio.wait_for(done.wait(), POLL_SECONDS)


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
```

`stuck_idle_seconds` sets the idle window for one call, so a run whose build reports
nothing for 40 minutes does not read `stuck` under the 30-minute default
([states](../features/runs.md#states)).

### Review an open agent pull request

A reviewer opens a pull request an agent produced. `loom runs --pr 851 --repo acme/api`
lists the runs linked to it, active or closed in the last 30 days, with their state and
checks. `loom runs show <run>` prints one of them: its goal, summary, checks,
requirements and whether each is covered, commits, intents, decisions and questions. In a
repository the code index holds, the review brief drawer's **Go to PR** with the pull
request's number shows the same runs' checks and requirements
([`code.review_brief`](../reference/operations/code.md#codereview_brief) with
`open: true`). An active run the reviewer cannot read is listed to a maintainer as
presence and left out for anyone else
([runs of a pull request](../features/runs.md#runs-of-a-pull-request)). With no run to
list, the command says "No run you can read is linked. Runs are shared through a team
namespace or a grant."

### Run it for a team

An operator turns on PR history (`LOOM_CODE_PR_HISTORY_ENABLED`), so that lines,
catch-ups and merged pull requests resolve to runs, and sets the run and question
settings:

- `LOOM_RUN_STUCK_IDLE_SECONDS` and `LOOM_RUN_STUCK_FAIL_STREAK` decide when a run reads
  `stuck`.
- `LOOM_RUN_INTENT_HOOK_ENABLED` decides whether the plugins ask before an edit or
  record the file after it.
- `LOOM_RUN_PRESENCE_SCOPE` decides who outside a run's namespace sees that it runs.
- `LOOM_QUESTION_PRECEDENT_MIN_SIMILARITY` and `LOOM_QUESTION_PRECEDENT_FROM_AGENTS`
  decide when an earlier answer settles a question.

These take effect on the next read, set from the dashboard's Deployment settings or with
`loom settings set` ([run coordination](../reference/configuration.md#run-coordination),
[questions](../reference/configuration.md#questions)); the plugins pick up
`LOOM_RUN_INTENT_HOOK_ENABLED` at their next session start. Teammates who want each
other's whole runs share a team namespace, the plugin's namespace setting. A person's user
erasure deletes the live state, links, intents and checks that carry their identity
([erasure](../architecture/run-coordination.md#erasure)), and two builds serve these
tables side by side during an upgrade
([rolling upgrades](../architecture/run-coordination.md#rolling-upgrades)).
[Measuring use](../architecture/run-coordination.md#measuring-use) gives the queries
that count how the team uses them.

## Try it on one machine

1. Start the [quickstart](../getting-started/quickstart.md) stack and install the
   [Claude Code plugin](../features/integrations/claude-code.md).
2. In a clone that has an `origin` remote, add a second worktree on a branch of its own
   (`git worktree add ../api-2 -b try-overlap`). Start a Claude Code session in each with
   `LOOM_ORG=dev LOOM_NAMESPACE=local claude`, so both runs land in the stack's default
   namespace.
3. Give each session a task, then run `loom runs --namespace local --all`. It lists both
   runs with their state. With no token, as on the quickstart stack, no run counts as
   yours, so `--all` lists them.
4. Ask both sessions to edit the same file. Before its first edit of that file, the
   second session's agent is told that the other run is editing it.
5. From a checkout of the Loom repository, with the Python SDK installed, run
   `python examples/run_coordination_loop.py`. It prints its question's id and the
   command to answer it. In another terminal, run
   `loom questions answer <id> recommended --namespace examples`. The worker wakes,
   reports its passing checks and closes its run.
6. Run the script again. The first answer came from a person at a terminal, so the
   second run's question comes back `settled_by_precedent` and asks nobody. An answer
   from an agent's shell or a pipe is the agent's, and settles nothing.

## Every action on every surface

The runs and PR history pages each hold one table of every way to take their actions,
from the operation to the dashboard and the coding plugins:
[runs](../features/runs.md#every-action-on-every-surface) and
[PR history](../features/code-index/history-and-prs.md#every-action-on-every-surface).
[Questions](../features/tasks-and-decisions.md#questions) covers asking and answering
through the op, the SDK, the command line and the Tasks page.
[Client coverage](../features/runs.md#client-coverage) says what each coding client
reports: the Claude Code and Codex plugins report a run's live state, Cline's hooks begin
no run, and a client that reaches Loom only through MCP begins no run of its own.

## What it does not do

- **No locks.** An overlap is advice. Loom never locks a file or holds an edit back.
- **No transcripts on the board.** The board shows what a run reports: its state, what
  it is doing in one sentence, its last action, checks and overlaps. A conversation is
  recorded only where the namespace turns recording on
  ([conversations and sessions](../features/conversations-and-sessions.md)).
- **No action on a stuck run.** A state is a report. Loom never stops, restarts,
  reassigns or messages a run: a person or an orchestrator decides.
- **No writes to a tracker.** Loom holds no credential that writes to GitHub or Linear.
  A receiver your team runs posts a finished task's result
  ([post task results](../guides/post-task-results.md)).
- **No cost on the board.** The board shows no tokens or cost. A run's turns and model
  cost are recorded on the run ([what a run records](../features/runs.md#what-a-run-records),
  [cost and usage](../features/observability/cost-and-usage.md)).

## Related

- [Runs](../features/runs.md)
- [Questions](../features/tasks-and-decisions.md#questions)
- [History, PRs and releases](../features/code-index/history-and-prs.md)
- [Run coordination architecture](../architecture/run-coordination.md)
- [Post checks from CI](../guides/grade-runs-from-ci.md#post-checks-from-ci)
- [Software factory memory](multi-agent.md)
- [Runs and PR history](runs-and-pr-history.md)
