"""question.ask and question.answer end to end over HTTP.

Pins: an answer wakes the asker's waiting poll and is recorded as a decision with its
run, its answerer and how it came; a later run asking the same question is settled by a
person's precedent, never by an agent's; a person's question is `for_me` for that person
alone and a question of a service run for anyone; a run holds at most five open
questions; `task.create` posts no question; a dismissed question records no decision; a
question past its deadline reads `expired` and still takes an answer; a poll says when
the run ended; a 128-character namespace gets a question inbox; another tenant answers
as for a missing question; several answers to one question text serve each question its
own answer; a user erasure removes a person's questions and leaves no answer text on a
task row.

The cases that tell one person from another need a server that enforces auth
(LOOM_AUTH_REQUIRED=true): without it every caller is the same `-`.
"""

from __future__ import annotations

import asyncio
import sys
import time
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import httpx
import pytest

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "sdk" / "python"))
sys.path.insert(0, str(ROOT))

from tests.integration._resources import letters_id, past_rate_limit, unique_org  # noqa: E402

pytestmark = pytest.mark.asyncio

NS, TEAM = "asking", "asking-team"
OPTIONS = [
    {"id": "a", "label": "Pin the runner image by digest", "why": "it drifted twice"},
    {"id": "b", "label": "Float on the latest tag", "why": "fewer bumps"},
]
MAYA, SAM = "human:maya@loom.test", "human:sam@loom.test"


class _Api:
    """The server's ops for one org, each call under the token it names."""

    def __init__(self, url: str, org: str, tokens: dict[str, str]) -> None:
        self.url, self.org, self.tokens = url, org, tokens

    async def send(self, who: str, op: str, **body: Any) -> httpx.Response:
        headers = {"Authorization": f"Bearer {self.tokens[who]}"}
        async with httpx.AsyncClient(base_url=self.url, timeout=90.0, trust_env=False) as c:
            return await past_rate_limit(
                lambda: c.post(f"/v1/{op}", json={"org": self.org, **body}, headers=headers)
            )

    async def call(self, who: str, op: str, **body: Any) -> dict[str, Any]:
        r = await self.send(who, op, **body)
        assert r.status_code == 200, f"{op}: {r.status_code} {r.text[:600]}"
        return dict(r.json())

    async def run(self, who: str, namespace: str = NS) -> str:
        """A run `who` begins as a coding plugin does, with presence off."""
        begun = await self.call(
            who,
            "run.begin",
            namespace=namespace,
            agent="claude-code",
            goal="Pin the CI runner image",
            environment="claude-code",
            presence="off",
        )
        return str(begun["run_id"])

    async def ask(
        self, who: str, run_id: str, question: str, namespace: str = NS, **more: Any
    ) -> dict[str, Any]:
        return await self.call(
            who,
            "question.ask",
            namespace=namespace,
            agent="claude-code",
            run_id=run_id,
            question=question,
            options=OPTIONS,
            recommended="a",
            recommended_reason="The image drifted twice this month.",
            **more,
        )

    async def poll(self, who: str, asked: dict[str, Any], wait: int = 0) -> dict[str, Any]:
        namespace = asked["inbox"].removeprefix("questions-")
        return await self.call(
            who,
            "question.ask",
            namespace=namespace,
            agent="claude-code",
            question_id=asked["question_id"],
            to=asked["inbox"],
            wait_seconds=wait,
        )

    async def answer(
        self, who: str, asked: dict[str, Any], choice: str, namespace: str = NS, **more: Any
    ) -> dict[str, Any]:
        return await self.call(
            who,
            "question.answer",
            namespace=namespace,
            agent="loom-ui",
            question_id=asked["question_id"],
            choice=choice,
            **more,
        )

    async def decisions(self, who: str, scenario: str, namespace: str = NS) -> list[dict[str, Any]]:
        found = await self.call(
            who,
            "decision.precedents",
            namespace=namespace,
            query=scenario,
            category="question",
            top_k=25,
        )
        return [dict(p) for p in found["precedents"] if p["scenario"] == scenario]


async def _auth_on(url: str) -> bool:
    async with httpx.AsyncClient(base_url=url, timeout=10.0) as c:
        r = await c.get("/v1/me/service_accounts")
    return r.status_code == 401


@pytest.fixture
async def api(control_plane_url: str, mint_test_token: Any) -> _Api:
    """Two people of two namespaces, a service account of both, and an org admin."""
    if not await _auth_on(control_plane_url):
        pytest.skip("needs a server that enforces auth (LOOM_AUTH_REQUIRED=true)")
    org = unique_org("questions")

    def person(subject: str) -> str:
        return mint_test_token(
            org=org,
            namespaces=[NS, TEAM],
            roles=["writer"],
            subject=subject,
            is_service_account=False,
        )

    return _Api(
        control_plane_url,
        org,
        {
            "maya": person("maya@loom.test"),
            "sam": person("sam@loom.test"),
            "service": mint_test_token(
                org=org, namespaces=[NS, TEAM], roles=["writer"], subject="ci-runner"
            ),
            "admin": mint_test_token(
                org=org, namespaces=["*"], roles=["org_admin", "admin", "writer"]
            ),
        },
    )


async def test_an_answer_wakes_the_waiting_asker_and_is_recorded_as_a_decision(
    api: _Api,
) -> None:
    run_id = await api.run("service")
    question = f"Which runner image does the deploy job use? {letters_id()}"
    asked = await api.ask("service", run_id, question)
    assert asked["status"] == "open", asked
    assert asked["inbox"] == f"questions-{NS}" and asked["addressed_to"] == "", asked
    assert asked["question_id"] in asked["next"], asked

    # The namespace's people see it waiting, and the run lists it.
    listed = await api.call("maya", "namespace.worklist", namespace=NS, kinds=["question"])
    entries = [e for e in listed["entries"] if e["kind"] == "question"]
    assert [e["target_key"] for e in entries] == [asked["question_id"]], listed
    assert entries[0]["state"] == "for_anyone" and question not in str(entries), entries
    story = await api.call("service", "run.get", namespace=NS, run_id=run_id)
    assert [(q["question_id"], q["status"]) for q in story["questions"]] == [
        (asked["question_id"], "open")
    ], story["questions"]

    waiting = asyncio.create_task(api.poll("service", asked, wait=30))
    await asyncio.sleep(1.0)
    note = f"note {letters_id()}"
    answered_at = time.monotonic()
    answered = await api.answer("sam", asked, "a", note=note, consumer="loom-ui")
    assert answered["status"] == "answered", answered
    polled = await waiting
    # A wait on another process sees the answer at its next re-read, two seconds apart.
    assert time.monotonic() - answered_at < 3.5, polled
    assert polled["status"] == "answered", polled
    answer = polled["answer"]
    assert (answer["choice"], answer["label"], answer["note"]) == ("a", OPTIONS[0]["label"], note)
    assert (answer["answered_by"], answer["answered_via"]) == (SAM, "dashboard"), answer
    assert answer["decision_record_id"] == answered["answer"]["decision_record_id"], answer

    (decision,) = await api.decisions("service", question)
    assert decision["run_id"] == run_id and decision["question_id"] == asked["question_id"]
    assert (decision["decision_maker"], decision["answered_via"]) == (SAM, "dashboard")
    assert decision["outcome"] == OPTIONS[0]["label"] and decision["reasoning"] == note
    assert decision["alternatives"] == [f"{OPTIONS[1]['label']}: {OPTIONS[1]['why']}"], decision
    story = await api.call("service", "run.get", namespace=NS, run_id=run_id)
    (row,) = story["questions"]
    assert row["status"] == "answered" and row["answer"]["label"] == OPTIONS[0]["label"], row

    # A second run asking the same question is answered by the person's decision.
    again = await api.ask("service", await api.run("service"), question)
    assert again["status"] == "settled_by_precedent", again
    assert again["answer"]["label"] == OPTIONS[0]["label"], again
    assert again["answer"]["answered_by"] == SAM, again
    assert again["answer"]["decision_record_id"] == decision["record_id"], again
    got = await api.call("service", "task.get", namespace=NS, task_id=again["question_id"])
    assert got["task"]["status"] == "done", got

    # An answer from the agent command line settles nothing: the next run is asked.
    other = f"Which cache does the build use? {letters_id()}"
    first = await api.ask("service", await api.run("service"), other)
    by_agent = await api.answer("sam", first, "b", consumer="loom-cli-agent")
    assert by_agent["answer"]["answered_via"] == "agent_http", by_agent
    asked_again = await api.ask("service", await api.run("service"), other)
    assert asked_again["status"] == "open", asked_again


async def test_a_persons_question_is_for_that_person_and_a_service_runs_for_anyone(
    api: _Api,
) -> None:
    question = f"Should the release wait for the canary? {letters_id()}"
    mayas = await api.ask("maya", await api.run("maya", TEAM), question, namespace=TEAM)
    assert mayas["addressed_to"] == MAYA, mayas
    services = await api.ask(
        "service", await api.run("service", TEAM), f"Retry the flaky job? {letters_id()}", TEAM
    )
    in_ns = await api.ask("service", await api.run("service"), f"Bump the SDK? {letters_id()}")
    inbox = f"questions-{TEAM}"

    async def listed(who: str) -> set[str]:
        out = await api.call(
            who, "task.list", namespace=TEAM, inbox=inbox, for_me=True, statuses=["blocked"]
        )
        return {t["task_id"] for t in out["tasks"]}

    assert await listed("maya") == {mayas["question_id"], services["question_id"]}
    assert await listed("sam") == {services["question_id"]}

    async def counted(who: str) -> tuple[dict[tuple[str, bool], int], list[str]]:
        out = await api.call(
            who,
            "task.counts",
            namespace=TEAM,
            question_namespaces=[TEAM, NS, "asking-elsewhere"],
        )
        return (
            {(q["namespace"], q["for_me"]): q["n"] for q in out["questions"]},
            out["question_namespaces_read"],
        )

    # One call answers both namespaces; the one the token does not name is left out.
    assert await counted("maya") == ({(TEAM, True): 2, (NS, True): 1}, [TEAM, NS])
    assert await counted("sam") == ({(TEAM, True): 1, (TEAM, False): 1, (NS, True): 1}, [TEAM, NS])
    counts = await api.call("sam", "task.counts", namespace=TEAM, inbox=inbox)
    assert {(c["for_me"], c["n"]) for c in counts["counts"]} == {(True, 1), (False, 1)}, counts
    assert in_ns["status"] == "open"

    # Sam's answer to Maya's question does not settle her next one.
    await api.answer("sam", mayas, "a", namespace=TEAM, consumer="loom-ui")
    again = await api.ask("maya", await api.run("maya", TEAM), question, namespace=TEAM)
    assert again["status"] == "open", again


async def test_a_run_holds_five_open_questions_and_task_create_posts_none(api: _Api) -> None:
    run_id = await api.run("service")
    asked = [await api.ask("service", run_id, f"Question {i} {letters_id()}") for i in range(5)]
    sixth = await api.send(
        "service",
        "question.ask",
        namespace=NS,
        agent="claude-code",
        run_id=run_id,
        question="A sixth question",
        options=OPTIONS,
        recommended="a",
    )
    assert sixth.status_code == 409 and "QUESTION_LIMIT" in sixth.text, sixth.text
    for a in asked:
        assert a["question_id"] in sixth.text, sixth.text

    created = await api.send(
        "service",
        "task.create",
        namespace=NS,
        inbox=asked[0]["inbox"],
        kind="question",
        title="a question posted as a task",
    )
    assert created.status_code == 422, created.text


async def test_a_dismissed_question_records_no_decision(api: _Api) -> None:
    question = f"Drop the legacy endpoint? {letters_id()}"
    asked = await api.ask("service", await api.run("service"), question)
    await api.call("service", "task.cancel", namespace=NS, task_id=asked["question_id"], reason="x")
    polled = await api.poll("service", asked)
    assert polled["status"] == "dismissed" and polled["answer"] is None, polled
    late = await api.send(
        "sam",
        "question.answer",
        namespace=NS,
        agent="loom-ui",
        question_id=asked["question_id"],
        choice="a",
    )
    assert late.status_code == 409 and "QUESTION_DISMISSED" in late.text, late.text
    assert await api.decisions("service", question) == []


async def test_a_question_past_its_deadline_reads_expired_and_still_takes_an_answer(
    api: _Api,
) -> None:
    deadline = datetime.now(UTC) + timedelta(seconds=2)
    question = f"Ship the hotfix tonight? {letters_id()}"
    asked = await api.ask(
        "service", await api.run("service"), question, deadline=deadline.isoformat()
    )
    assert asked["status"] == "open", asked
    await asyncio.sleep(3.0)
    polled = await api.poll("service", asked)
    assert polled["status"] == "expired" and "deadline" in polled["next"], polled
    await api.answer("sam", asked, "b", consumer="loom-ui")
    polled = await api.poll("service", asked)
    assert polled["status"] == "answered" and polled["answer"]["choice"] == "b", polled
    assert [d["outcome"] for d in await api.decisions("service", question)] == [OPTIONS[1]["label"]]


async def test_a_poll_says_when_the_run_ended(api: _Api) -> None:
    run_id = await api.run("service")
    asked = await api.ask("service", run_id, f"Rotate the key now? {letters_id()}")
    assert asked["run_ended"] is False, asked
    await api.call("service", "run.complete", namespace=NS, run_id=run_id, status="completed")
    polled = await api.poll("service", asked)
    assert polled["run_ended"] is True and polled["status"] == "open", polled


async def test_a_namespace_of_128_characters_gets_a_question_inbox(
    api: _Api, mint_test_token: Any
) -> None:
    long_ns = "long-" + "x" * 123
    api.tokens["long"] = mint_test_token(
        org=api.org, namespaces=[long_ns], roles=["writer"], subject="long-runner"
    )
    asked = await api.ask("long", await api.run("long", long_ns), "A question", namespace=long_ns)
    inbox = asked["inbox"]
    assert inbox.startswith("questions-") and len(inbox) <= 128, asked
    polled = await api.call(
        "long",
        "question.ask",
        namespace=long_ns,
        agent="claude-code",
        question_id=asked["question_id"],
        wait_seconds=0,
    )
    assert polled["status"] == "open" and polled["inbox"] == inbox, polled


async def test_another_tenant_answers_as_for_a_missing_question(
    api: _Api, mint_test_token: Any
) -> None:
    asked = await api.ask("service", await api.run("service"), f"Merge it? {letters_id()}")
    other_org = unique_org("questions-other")
    api.tokens["other"] = mint_test_token(
        org=other_org, namespaces=[NS], roles=["admin", "writer"], subject="other-tenant"
    )
    for op, body in (
        ("question.answer", {"question_id": asked["question_id"], "choice": "a"}),
        ("question.ask", {"question_id": asked["question_id"], "to": asked["inbox"]}),
    ):
        async with httpx.AsyncClient(base_url=api.url, timeout=30.0, trust_env=False) as c:
            r = await c.post(
                f"/v1/{op}",
                json={"org": other_org, "namespace": NS, "agent": "x", **body},
                headers={"Authorization": f"Bearer {api.tokens['other']}"},
            )
        assert r.status_code == 404, (op, r.text)
    polled = await api.poll("service", asked)
    assert polled["status"] == "open", polled


async def test_each_question_serves_its_own_answer_among_several_to_one_text(
    api: _Api,
) -> None:
    question = f"Which region hosts the new cluster? {letters_id()}"
    q1 = await api.ask("maya", await api.run("maya"), question)
    sams_note = f"note {letters_id()}"
    await api.answer("sam", q1, "a", note=sams_note, consumer="loom-ui")
    # Addressed to Maya: Sam's answer does not settle it.
    q2 = await api.ask("maya", await api.run("maya"), question)
    assert q2["status"] == "open", q2
    mayas_note = f"note {letters_id()}"
    await api.answer("maya", q2, "b", note=mayas_note, consumer="loom-cli")
    q3 = await api.ask("maya", await api.run("maya"), question)
    assert q3["status"] == "settled_by_precedent", q3
    # Unaddressed: Maya's addressed answer does not settle it.
    q4 = await api.ask("service", await api.run("service"), question)
    assert q4["status"] == "open", q4
    await api.answer("sam", q4, "a", consumer="loom-ui")

    p1, p2, p3, p4 = [await api.poll("maya", q) for q in (q1, q2, q3, q4)]
    assert (p1["answer"]["answered_by"], p1["answer"]["note"]) == (SAM, sams_note), p1
    assert p1["answer"]["label"] == OPTIONS[0]["label"], p1
    assert (p2["answer"]["answered_by"], p2["answer"]["note"]) == (MAYA, mayas_note), p2
    assert p2["answer"]["label"] == OPTIONS[1]["label"], p2
    assert p3["status"] == "settled_by_precedent", p3
    assert (p3["answer"]["label"], p3["answer"]["answered_by"]) == (OPTIONS[1]["label"], MAYA)
    keys = {p["answer"]["decision_key"] for p in (p1, p2, p3, p4)}
    assert len(keys) == 1, keys
    records = [p["answer"]["decision_record_id"] for p in (p1, p2, p4)]
    assert len(set(records)) == 3, records
    assert p3["answer"]["decision_record_id"] == p2["answer"]["decision_record_id"]

    # An unaddressed precedent settles anyone, Maya included.
    q5 = await api.ask("maya", await api.run("maya"), question)
    assert q5["status"] == "settled_by_precedent", q5
    assert q5["answer"]["decision_record_id"] == p4["answer"]["decision_record_id"], q5
    assert q5["answer"]["label"] == OPTIONS[0]["label"], q5


async def test_ordinary_tasks_still_write_beside_the_question_columns(api: _Api) -> None:
    await api.call(
        "admin", "inbox.register", namespace=NS, inbox="asking-work", owner_agent="worker"
    )
    made = [
        await api.call(
            "admin", "task.create", namespace=NS, inbox="asking-work", kind="chore", title=t
        )
        for t in ("first", "second")
    ]
    await api.call(
        "admin", "task.claim", namespace=NS, task_id=made[0]["task"]["task_id"], agent="worker"
    )
    await api.call(
        "admin", "task.cancel", namespace=NS, task_id=made[1]["task"]["task_id"], reason="x"
    )
    asked = await api.ask("maya", await api.run("maya"), f"Tag it? {letters_id()}")
    await api.answer("sam", asked, "a", consumer="loom-ui")
    listed = await api.call(
        "maya",
        "task.list",
        namespace=NS,
        inbox=asked["inbox"],
        fields=["q_addressed_to", "title"],
    )
    (row,) = listed["tasks"]
    assert row["q_addressed_to"] == MAYA, row


async def test_a_user_erasure_removes_the_persons_questions_and_leaves_no_answer_text(
    api: _Api, ch_client: Any
) -> None:
    mayas = await api.ask("maya", await api.run("maya"), f"Rename the bucket? {letters_id()}")
    # Maya posts on a service run: the question is hers, addressed to nobody.
    posted = await api.ask("maya", await api.run("service"), f"Drop the index? {letters_id()}")
    assert posted["addressed_to"] == "", posted
    text, note = f"text {letters_id()}", f"note {letters_id()}"
    await api.answer("sam", mayas, "other", text=text, note=note, consumer="loom-ui")

    async def erase(user: str) -> dict[str, Any]:
        last: dict[str, Any] = {}
        for _ in range(6):
            last = await api.call(
                "admin",
                "erasure.request",
                scope_type="user_id",
                scope_value=user,
                requester="test-suite",
            )
            if last["status"] == "completed":
                return last
        raise AssertionError(f"the erasure did not complete: {last}")

    erased = await erase("sam@loom.test")
    assert erased["residue_count"] == 0, erased
    # No row version of a task or of its events holds the answer's text or note; the
    # decision keeps both, and its answerer, until decisions are erased by answerer.
    for table in ("loom.tasks", "loom.task_events"):
        held = ch_client.query(
            f"SELECT count() FROM {table} WHERE org = {{org:String}} "
            "AND (positionUTF8(toString(tuple(*)), {t:String}) > 0 "
            "OR positionUTF8(toString(tuple(*)), {n:String}) > 0)",
            parameters={"org": api.org, "t": text, "n": note},
        ).result_rows[0][0]
        assert held == 0, table
    # Nor does any row version name Sam: the answer's `done` event and the row's
    # `last_actor` name the answer process, not the answerer.
    for table in ("loom.tasks", "loom.task_events"):
        named = ch_client.query(
            f"SELECT count() FROM {table} WHERE org = {{org:String}} "
            "AND positionCaseInsensitiveUTF8(toString(tuple(*)), 'sam@loom.test') > 0",
            parameters={"org": api.org},
        ).result_rows[0][0]
        assert named == 0, table
    polled = await api.poll("maya", mayas)
    assert polled["status"] == "answered" and polled["answer"]["choice"] == "other", polled

    erased = await erase("Maya@Loom.test")
    assert erased["residue_count"] == 0, erased
    ids = {mayas["question_id"], posted["question_id"]}
    left = ch_client.query(
        "SELECT DISTINCT toString(task_id) FROM loom.tasks WHERE org = {org:String}",
        parameters={"org": api.org},
    ).result_rows
    assert ids.isdisjoint({r[0] for r in left}), left
