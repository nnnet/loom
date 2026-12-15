"""question.ask over an in-memory task store: the ask's refusals, the default inbox it
registers, the open-question limit, a question a person's decision settles, the order in
which its texts are masked, checked against the blacklist and searched, and the poll by
`question_id` that reads the question in its inbox and waits for its answer.

The run, the precedent search and the decision write are fakes (`World`); the task
store is `FakeRepo` of test_task_inbox.py; the blacklist is the real guard over a pattern
list the test sets.
"""

from __future__ import annotations

import asyncio
import contextlib
import json
import time
import uuid
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock

import pytest
from fastapi import HTTPException

import server.auth.authz as authz
from server.auth import fail_closed
from server.core import request_work
from server.core.errors import (
    LoomServerError,
    NotAQuestionInboxError,
    NotFoundError,
    QuestionInboxTakenError,
    QuestionLimitError,
    RunNotActiveError,
    RunNotYoursError,
    ValidationError,
)
from server.memory.api.models_decision import DecisionPrecedentsInput, DecisionRow
from server.memory.app import blacklist_guard
from server.memory.app.blacklist_guard import BlacklistPattern
from server.memory.app.decisions import decision_key
from server.observability import degradations
from server.operations.registry import OPERATIONS_BY_NAME
from server.tasks.api.models_question import QuestionAskInput, QuestionOption
from server.tasks.app import questions
from server.tasks.app.run_resolve import ResolvedRun
from server.tasks.domain.questions import QUESTION_INBOX_CREATOR, default_inbox
from server.transport import mcp_runs
from tests.unit.test_task_inbox import (  # noqa: F401 — fixture
    ORG,
    FakeRepo,
    _caller,
    fake,
)

NS = "team"
RUN = "run-1"
MAYA = "human:maya@loom.test"
OPTIONS = [
    QuestionOption(id="a", label="Pin by digest", why="it drifted"),
    QuestionOption(id="b", label="Float on latest"),
]
TOKEN = "ghp_" + "a" * 36


class World:
    """What question.ask reads beside the task store, as the test sets it."""

    def __init__(self, fake: FakeRepo) -> None:  # noqa: F811
        self.fake = fake
        self.run: dict[str, Any] = {"status": "active"}
        self.run_row_missing = False
        # The run's person (run_person) and the caller's own label (label_actor).
        self.person = ""
        self.me = ""
        self.precedents: list[DecisionRow] = []
        self.search_fails = False
        self.searched: list[DecisionPrecedentsInput] = []
        self.recorded: list[tuple[Any, Any]] = []
        self.version_reads: list[tuple[str, list[tuple[str, str]]]] = []
        self.versions: dict[str, DecisionRow] = {}
        self.events: list[str] = []
        self.calls: list[str] = []


@pytest.fixture
def world(fake: FakeRepo, monkeypatch: pytest.MonkeyPatch) -> World:  # noqa: F811
    w = World(fake)
    monkeypatch.setattr(questions, "repo", fake)

    async def resolve_run(org: str, namespace: str, explicit: str) -> ResolvedRun:
        return ResolvedRun(namespace=namespace, run_id=explicit or RUN, row=w.run, claimed=False)  # type: ignore[arg-type]

    async def run_person(org: str, namespace: str, run_id: str) -> str:
        return w.person

    async def precedents(input: DecisionPrecedentsInput) -> Any:
        w.calls.append("precedents")
        w.searched.append(input)
        if w.search_fails:
            raise RuntimeError("the search is down")
        return SimpleNamespace(precedents=list(w.precedents))

    async def record(input: Any, *, provenance: Any) -> Any:
        w.calls.append("decision.record")
        w.recorded.append((input, provenance))
        rid = str(uuid.uuid4())
        key = decision_key("question", input.scenario)
        w.versions[rid] = DecisionRow(
            memory_key=key,
            namespace=input.namespace,
            scenario=input.scenario,
            outcome=input.outcome,
            reasoning=input.reasoning,
            decision_maker=provenance.decision_maker,
            answered_via=provenance.answered_via,
            addressed_to=provenance.addressed_to,
            made_at="2026-06-01T12:00:00",
            record_id=rid,
        )
        return SimpleNamespace(memory_key=key, record_id=rid)

    async def versions(org: str, namespace: str, refs: list[tuple[str, str]]) -> dict[str, Any]:
        w.version_reads.append((namespace, list(refs)))
        return {rid: w.versions[rid] for _, rid in refs if rid in w.versions}

    async def fetch_run(client: Any, org: str, namespace: str, run_id: str) -> Any:
        return None if w.run_row_missing else dict(w.run)

    async def open_for_run(org: str, namespace: str, run_id: str, *, limit: int) -> list[Any]:
        rows = [
            t
            for t in fake.tasks.values()
            if t["kind"] == "question"
            and t["status"] in ("blocked", "todo", "triage", "in_progress")
            and json.loads(t["brief"])["run_id"] == run_id
        ]
        return rows[:limit]

    monkeypatch.setattr(questions, "resolve_run", resolve_run)
    monkeypatch.setattr(questions, "run_person", run_person)
    monkeypatch.setattr(questions, "label_actor", lambda: w.me)
    monkeypatch.setattr(questions, "handle_decision_precedents", precedents)
    monkeypatch.setattr(questions, "handle_decision_record", record)
    monkeypatch.setattr(questions, "decision_versions", versions)
    monkeypatch.setattr(questions, "runs_store", SimpleNamespace(fetch_run=fetch_run))
    monkeypatch.setattr(questions, "get_client", lambda: None)
    monkeypatch.setattr(questions, "store", SimpleNamespace(open_for_run=open_for_run))
    monkeypatch.setattr(questions, "record_question_event", lambda e, via="": w.events.append(e))
    monkeypatch.setattr(blacklist_guard, "_ensure_loaded", AsyncMock())
    monkeypatch.setattr(blacklist_guard, "note_hit", AsyncMock())
    monkeypatch.setattr(blacklist_guard, "_cache", [])
    degradations.begin()
    blacklist_guard.begin_request_budget()
    return w


def _pattern(text: str, namespace: str = NS, kind: str = "substring") -> BlacklistPattern:
    compiled = blacklist_guard.compile_regex(text) if kind == "regex" else None
    return BlacklistPattern(
        pattern_id=str(uuid.uuid4()),
        org=ORG,
        namespace=namespace,
        pattern=text,
        pattern_type=kind,
        scope="namespace",
        reason="not here",
        compiled=compiled,
    )


def _ask_input(**over: Any) -> QuestionAskInput:
    body: dict[str, Any] = {
        **_caller(NS, "claude-code"),
        "run_id": RUN,
        "question": "Which runner image does the deploy job use?",
        "options": OPTIONS,
        "recommended": "a",
        "recommended_reason": "drift",
    }
    body.update(over)
    return QuestionAskInput(**body)


async def ask(**over: Any) -> Any:
    return await questions.handle_question_ask(_ask_input(**over))


def _precedent(**over: Any) -> DecisionRow:
    body: dict[str, Any] = {
        "memory_key": decision_key("question", "Which runner image does the deploy job use?"),
        "namespace": NS,
        "scenario": "Which runner image does the deploy job use?",
        "outcome": "Pin by digest",
        "similarity": 0.7,
        "stage": "decided",
        "decision_maker": "human:sam@loom.test",
        "answered_via": "dashboard",
        "made_at": "2026-05-01T09:00:00",
        "record_id": "r-precedent",
    }
    body.update(over)
    return DecisionRow(**body)


def _questions(fake: FakeRepo) -> list[dict[str, Any]]:  # noqa: F811
    return [t for t in fake.tasks.values() if t["kind"] == "question"]


# ------------------------------------------------------------ refusals


@pytest.mark.parametrize(
    ("over", "field"),
    [
        ({"question": "  "}, "question"),
        # Judged as stored: control characters are dropped.
        ({"question": "\x00\x07 \x1b"}, "question"),
        # No letter or digit: its answer's decision would have no key.
        ({"question": "???"}, "question"),
        ({"options": OPTIONS[:1]}, "options"),
        ({"options": [OPTIONS[0], OPTIONS[0]]}, "options"),
        ({"options": [OPTIONS[0], QuestionOption(id="Other", label="x")]}, "options"),
        ({"recommended": "c"}, "recommended"),
        ({"deadline": datetime.now(UTC) - timedelta(minutes=1)}, "deadline"),
    ],
)
async def test_each_cross_field_rule_is_a_422_naming_its_field(
    world: World, over: dict[str, Any], field: str
) -> None:
    with pytest.raises(ValidationError) as refused:
        await ask(**over)
    assert refused.value.status_code == 422 and refused.value.extra.get("field") == field
    assert _questions(world.fake) == []


async def test_only_an_active_run_asks_and_a_persons_run_only_for_that_person(
    world: World,
) -> None:
    world.run["status"] = "completed"
    with pytest.raises(RunNotActiveError) as ended:
        await ask()
    assert ended.value.status_code == 409
    world.run["status"] = "active"
    world.person, world.me = MAYA, "human:sam@loom.test"
    with pytest.raises(RunNotYoursError) as theirs:
        await ask()
    assert theirs.value.status_code == 409
    world.me = MAYA
    asked = await ask()
    assert asked.addressed_to == MAYA and asked.status == "open"
    (row,) = _questions(world.fake)
    assert json.loads(row["brief"])["addressed_to"] == MAYA


async def test_the_default_inbox_is_registered_once_for_the_run_namespace(world: World) -> None:
    first = await ask()
    second = await ask(question="Which cache does the build use?")
    inbox = default_inbox(NS)
    assert first.inbox == second.inbox == inbox
    row = world.fake.inboxes[(ORG, inbox)]
    assert row["owner_namespace"] == NS and row["created_by"] == QUESTION_INBOX_CREATOR
    assert [k for k in world.fake.inboxes if k[1] == inbox] == [(ORG, inbox)]


async def test_a_default_inbox_another_namespace_holds_is_refused(world: World) -> None:
    inbox = default_inbox(NS)
    world.fake.inboxes[(ORG, inbox)] = {"org": ORG, "inbox": inbox, "owner_namespace": "other"}
    with pytest.raises(QuestionInboxTakenError) as taken:
        await ask()
    assert taken.value.status_code == 409 and taken.value.extra["inbox"] == inbox


async def test_to_names_a_registered_question_inbox(world: World) -> None:
    with pytest.raises(NotAQuestionInboxError) as named:
        await ask(to="reviews")
    assert named.value.status_code == 422
    with pytest.raises(HTTPException) as missing:
        await ask(to="questions-nowhere")
    assert missing.value.status_code == 404


async def test_a_denied_poster_is_refused_and_review_or_auto_post_blocked_on_a_human(
    world: World, monkeypatch: pytest.MonkeyPatch
) -> None:
    for mode in ("review", "auto"):
        monkeypatch.setattr(questions, "_decide_mode", AsyncMock(return_value=(mode, None)))
        asked = await ask(question=f"Question for {mode}?")
        row = world.fake.tasks[asked.question_id]
        assert (row["status"], row["blocked_on"]) == ("blocked", "human"), mode
        assert world.fake.leases.rows[asked.question_id]["owner"] == ""
    monkeypatch.setattr(questions, "_decide_mode", AsyncMock(return_value=("deny", None)))
    with pytest.raises(HTTPException) as denied:
        await ask(question="Denied?")
    assert denied.value.status_code == 403
    assert denied.value.detail["code"] == "TASK_POSTER_DENIED"


async def test_the_sixth_open_question_of_a_run_is_refused_naming_the_five(world: World) -> None:
    asked = [await ask(question=f"Question {i}?") for i in range(5)]
    with pytest.raises(QuestionLimitError) as limit:
        await ask(question="Question 6?")
    named = {q["question_id"] for q in limit.value.extra["open_questions"]}
    assert named == {a.question_id for a in asked}
    assert len(_questions(world.fake)) == 5


# ------------------------------------------------------------ settled by a precedent


async def test_a_persons_decision_on_the_same_question_settles_it(world: World) -> None:
    world.precedents = [_precedent()]
    settled = await ask()
    assert settled.status == "settled_by_precedent"
    row = world.fake.tasks[settled.question_id]
    assert (row["status"], row["blocked_on"]) == ("done", "")
    assert [e["event"] for e in world.fake.events if e["task_id"] == settled.question_id] == [
        "created",
        "done",
    ]
    assert settled.question_id not in world.fake.leases.rows
    outcome = json.loads(row["outcome"])
    assert outcome["decision_record_id"] == "r-precedent" and outcome["similarity"] == 1.0
    # The precedent is served with the similarity the outcome stores.
    assert [p.similarity for p in settled.precedents] == [1.0]
    assert json.loads(row["brief"])["precedents"][0]["similarity"] == 1.0
    assert settled.answer is not None and settled.answer.label == "Pin by digest"
    assert settled.answer.answered_by == "human:sam@loom.test"
    # The ask held the precedent row: no version read.
    assert world.version_reads == []
    assert world.events == ["settled"]


async def test_a_same_question_precedent_behind_three_others_is_listed_first(
    world: World,
) -> None:
    # The search scores the same question's decision below three others.
    world.precedents = [
        _precedent(memory_key=f"decision:other-{n}", outcome="Other", similarity=score)
        for n, score in enumerate((0.79, 0.75, 0.71))
    ] + [_precedent(similarity=0.68)]
    settled = await ask()
    assert settled.status == "settled_by_precedent"
    same = _precedent().memory_key
    assert [(p.memory_key, p.similarity) for p in settled.precedents] == [
        (same, 1.0),
        ("decision:other-0", 0.79),
        ("decision:other-1", 0.75),
    ]
    brief = json.loads(world.fake.tasks[settled.question_id]["brief"])
    assert [r["memory_key"] for r in brief["precedents"]] == [
        same,
        "decision:other-0",
        "decision:other-1",
    ]


async def test_the_same_question_with_other_options_keeps_its_score(world: World) -> None:
    # Recorded under this question's key, but choosing an option this ask does not offer.
    world.precedents = [_precedent(outcome="Build from source")]
    asked = await ask()
    assert asked.status == "open"
    assert [p.similarity for p in asked.precedents] == [0.7]
    # The label is matched with spacing and case aside.
    world.precedents = [_precedent(outcome="  pin BY digest ")]
    assert (await ask(idempotency_key="again")).status == "settled_by_precedent"


async def test_a_similar_question_settles_only_above_the_threshold(world: World) -> None:
    world.precedents = [_precedent(memory_key="decision:other", similarity=0.84)]
    assert (await ask()).status == "open"
    world.precedents = [_precedent(memory_key="decision:other", similarity=0.9)]
    assert (await ask(question="Which runner image does the deploy job use now?")).status == (
        "settled_by_precedent"
    )


async def test_a_settled_answer_from_a_namespace_the_reader_cannot_read_has_no_label(
    world: World, monkeypatch: pytest.MonkeyPatch
) -> None:
    world.precedents = [
        _precedent(namespace="elsewhere", outcome="Secret choice", similarity=0.9),
    ]
    settled = await ask()
    assert settled.status == "settled_by_precedent"
    assert "act on answer.label" in settled.next

    reach: dict[str, bool | None] = {"elsewhere": False}

    async def row_reach(org: str, ns: str, role: Any = None) -> bool | None:
        return reach.get(ns, True)

    monkeypatch.setattr(authz, "row_reach", row_reach)
    for verdict in (False, None):  # refused, then a grant that cannot be read
        reach["elsewhere"] = verdict
        degradations.begin()
        request_work.begin()
        polled = await ask(question_id=settled.question_id, to=settled.inbox)
        assert polled.answer is not None and polled.answer.decision_namespace == "elsewhere"
        assert (polled.answer.label, polled.answer.answered_by) == ("", "")
        assert world.version_reads == []
        assert "cannot be read here" in polled.next and "act on" not in polled.next
        unread = "identity: question_reads_unverified" in degradations.current()
        # the poll named its question, and nothing is left to act on: an unread grant is
        # the server's failure
        assert unread is fail_closed.answered_unverified() is (verdict is None)


async def test_force_skips_the_search_and_a_failed_search_asks(world: World) -> None:
    world.precedents = [_precedent()]
    forced = await ask(force=True)
    assert forced.status == "open" and world.searched == []
    world.search_fails = True
    asked = await ask(question="Which cache does the build use?")
    assert asked.status == "open"
    assert any("precedents_failed" in d for d in degradations.current())


async def test_an_agents_decision_settles_nothing(world: World) -> None:
    world.precedents = [_precedent(answered_via="agent_http")]
    asked = await ask()
    assert asked.status == "open"
    assert [p.memory_key for p in asked.precedents] == [world.precedents[0].memory_key]


async def test_a_replay_by_key_answers_the_first_question_without_a_second(world: World) -> None:
    first = await ask(idempotency_key="k1")
    again = await ask(idempotency_key="k1")
    assert again.question_id == first.question_id
    assert len(_questions(world.fake)) == 1
    # A blacklist added since does not refuse the replay: nothing new is stored.
    blacklist_guard._cache.append(_pattern("runner image"))
    replay = await ask(idempotency_key="k1")
    assert replay.question_id == first.question_id


async def test_a_replay_found_under_the_create_claim_waits_outside_it(
    world: World, monkeypatch: pytest.MonkeyPatch
) -> None:
    first = await ask(idempotency_key="k1")
    # The key's first read misses (the racing ask had not landed); the read under the
    # claim finds it.
    lookup = world.fake.fetch_task_by_idempotency_key
    misses = iter([True])

    async def racing(org: str, inbox: str, subject: str, key: str) -> Any:
        return None if next(misses, False) else await lookup(org, inbox, subject, key)

    monkeypatch.setattr(world.fake, "fetch_task_by_idempotency_key", racing)
    claim = {"held": False}
    claim_of = questions._one_create_per_key

    @contextlib.asynccontextmanager
    async def watched(*args: Any) -> Any:
        async with claim_of(*args):
            claim["held"] = True
            try:
                yield
            finally:
                claim["held"] = False

    answer_for = questions._answer_for
    held_while_answering: list[bool] = []

    async def recorded(task: Any, wait_seconds: int, **kw: Any) -> Any:
        held_while_answering.append(claim["held"])
        return await answer_for(task, wait_seconds, **kw)

    monkeypatch.setattr(questions, "_one_create_per_key", watched)
    monkeypatch.setattr(questions, "_answer_for", recorded)
    again = await ask(idempotency_key="k1")
    assert again.question_id == first.question_id and held_while_answering == [False]
    assert len(_questions(world.fake)) == 1


async def test_the_same_question_from_the_same_run_finds_the_first(world: World) -> None:
    first = await ask()
    again = await ask(question="  which runner image does the deploy job use? ")
    assert again.question_id == first.question_id


# ------------------------------------------------------------ texts


async def test_a_credential_is_masked_before_it_is_stored_or_searched(world: World) -> None:
    asked = await ask(question=f"Rotate {TOKEN}?", context=f"the token {TOKEN} leaked", force=False)
    brief = json.loads(world.fake.tasks[asked.question_id]["brief"])
    assert TOKEN not in json.dumps(brief) and "[redacted]" in brief["context"]
    (searched,) = world.searched
    assert searched.query == "Rotate [redacted]?" and TOKEN not in searched.query


async def test_a_blacklisted_text_is_refused_before_any_search(world: World) -> None:
    blacklist_guard._cache.append(_pattern("forbidden plan"))
    with pytest.raises(HTTPException) as refused:
        await ask(options=[OPTIONS[0], QuestionOption(id="b", label="x", why="forbidden plan")])
    assert refused.value.status_code == 422 and refused.value.detail["code"] == "BLACKLISTED"
    with pytest.raises(HTTPException):
        await ask(question="Is the forbidden plan on?")
    assert world.searched == [] and _questions(world.fake) == []


async def test_a_to_question_is_checked_against_the_owners_blacklist_then_searched(
    world: World,
) -> None:
    world.fake.inboxes[(ORG, "questions-ops")] = {
        "org": ORG,
        "inbox": "questions-ops",
        "owner_namespace": "ops",
        "owner_agent": "questions",
        "posters": [],
        "accept_disclosure": ["internal"],
        "created_by": QUESTION_INBOX_CREATOR,
        "is_deleted": 0,
    }
    reads: list[str] = []
    real = world.fake.fetch_inbox_row

    async def counted(org: str, inbox: str) -> Any:
        reads.append(inbox)
        return await real(org, inbox)

    world.fake.fetch_inbox_row = counted  # type: ignore[method-assign]
    blacklist_guard._cache.append(_pattern("ops secret", namespace="ops"))
    with pytest.raises(HTTPException) as refused:
        await ask(to="questions-ops", question="Share the ops secret?")
    assert refused.value.detail["code"] == "BLACKLISTED" and world.searched == []
    reads.clear()
    asked = await ask(to="questions-ops")
    assert asked.inbox == "questions-ops" and reads == ["questions-ops"]
    (searched,) = world.searched
    assert (searched.namespace, searched.namespaces) == (NS, ["ops"])
    assert world.fake.tasks[asked.question_id]["namespace"] == "ops"


async def test_a_runs_questions_and_decisions_elsewhere_are_read_only_where_the_grant_admits(
    world: World, monkeypatch: pytest.MonkeyPatch
) -> None:
    world.precedents = [
        _precedent(namespace="elsewhere", outcome="Secret choice", similarity=0.9),
    ]
    settled = await ask()
    assert settled.status == "settled_by_precedent"
    world.precedents = []
    world.fake.inboxes[(ORG, "questions-ops")] = {
        "org": ORG,
        "inbox": "questions-ops",
        "owner_namespace": "ops",
        "owner_agent": "questions",
        "posters": [],
        "accept_disclosure": ["internal"],
        "created_by": QUESTION_INBOX_CREATOR,
        "is_deleted": 0,
    }
    away = await ask(to="questions-ops", question="Which runner image does the release use?")

    async def for_run(org: str, namespace: str, run_id: str, *, limit: int) -> list[Any]:
        return [t for t in world.fake.tasks.values() if t["kind"] == "question"]

    reach: dict[str, bool | None] = {}

    async def row_reach(org: str, ns: str, role: Any = None) -> bool | None:
        return reach.get(ns, True)

    monkeypatch.setattr(questions, "store", SimpleNamespace(for_run=for_run))
    monkeypatch.setattr(authz, "row_reach", row_reach)
    # the inbox's namespace, then the decision's, each read, refused and unread alone
    for which in ("ops", "elsewhere"):
        for verdict in (True, False, None):
            reach.clear()
            reach[which] = verdict
            world.version_reads.clear()
            degradations.begin()
            request_work.begin()
            listed = {q.question_id for q in await questions.questions_for_run(ORG, NS, RUN)}
            assert settled.question_id in listed
            assert (away.question_id in listed) is (which != "ops" or verdict is True)
            read_elsewhere = any(ns == "elsewhere" for ns, _ in world.version_reads)
            assert read_elsewhere is (which != "elsewhere" or verdict is True)
            unread = "identity: question_reads_unverified" in degradations.current()
            assert unread is (verdict is None)
            assert not fail_closed.answered_unverified()  # a listing marks nothing


async def test_an_owner_whose_grant_cannot_be_read_is_not_searched_and_is_named(
    world: World, monkeypatch: pytest.MonkeyPatch
) -> None:
    world.fake.inboxes[(ORG, "questions-ops")] = {
        "org": ORG,
        "inbox": "questions-ops",
        "owner_namespace": "ops",
        "owner_agent": "questions",
        "posters": ["claude-code"],  # a listed poster asks without a grant read
        "accept_disclosure": ["internal"],
        "created_by": QUESTION_INBOX_CREATOR,
        "is_deleted": 0,
    }

    async def row_reach(org: str, ns: str, role: Any = None) -> bool | None:
        return None if ns == "ops" else True

    monkeypatch.setattr(authz, "row_reach", row_reach)
    degradations.begin()
    await ask(to="questions-ops")
    (searched,) = world.searched
    assert (searched.namespace, searched.namespaces) == (NS, [])
    assert "identity: question_precedents_unverified" in degradations.current()


async def test_a_default_inbox_question_is_charged_one_check_of_its_text(
    world: World, monkeypatch: pytest.MonkeyPatch
) -> None:
    blacklist_guard._cache.append(_pattern("zz+q", kind="regex"))
    program = blacklist_guard._cache[0].compiled.programsize
    joined = "\n".join(questions._cleaned(_ask_input()).all())
    one = len(joined.encode()) * program
    monkeypatch.setattr(blacklist_guard, "REGEX_WORK_BUDGET", one)
    asked = await ask()
    assert asked.status == "open"
    assert blacklist_guard.regex_work_spent() == one


# ------------------------------------------------------------ the poll


async def test_a_poll_reads_the_question_in_the_inbox_it_names(world: World) -> None:
    asked = await ask()
    reads: list[tuple[str, str]] = []
    fetch = world.fake.fetch_task

    async def recorded(org: str, task_id: str, *, inbox: str = "") -> Any:
        reads.append(("inbox", inbox) if inbox else ("org", ""))
        return await fetch(org, task_id, inbox=inbox)

    world.fake.fetch_task = recorded  # type: ignore[method-assign]
    polled = await ask(question_id=asked.question_id, to=asked.inbox)
    assert polled.status == "open" and polled.inbox == asked.inbox
    assert reads == [("inbox", asked.inbox)]
    # Every ask field the poll does not use is named, a question-inbox `to` aside.
    assert polled.ignored_args == [
        "question",
        "options",
        "recommended",
        "recommended_reason",
        "run_id",
    ]

    reads.clear()
    plain = await questions.handle_question_ask(
        QuestionAskInput(**_caller(NS, "claude-code"), question_id=asked.question_id)
    )
    assert plain.ignored_args == [] and reads == [("inbox", default_inbox(NS))]

    reads.clear()
    missed = await questions.handle_question_ask(
        QuestionAskInput(**_caller("elsewhere", "claude-code"), question_id=asked.question_id)
    )
    assert missed.question_id == asked.question_id
    assert reads == [("inbox", default_inbox("elsewhere")), ("org", "")]
    assert world.events.count("poll_inbox_miss") == 1


async def test_a_poll_finds_nothing_it_may_not_read(
    world: World, monkeypatch: pytest.MonkeyPatch
) -> None:
    asked = await ask()
    poll = QuestionAskInput(**_caller(NS, "c"), question_id=asked.question_id, to=asked.inbox)
    for bad in ("not-a-uuid", str(uuid.uuid4())):
        with pytest.raises(NotFoundError):
            await questions.handle_question_ask(poll.model_copy(update={"question_id": bad}))
    row = world.fake.tasks[asked.question_id]
    brief = row["brief"]
    # A question whose brief this build does not read, and a task of another kind.
    row["brief"] = json.dumps({"v": 2})
    with pytest.raises(NotFoundError):
        await questions.handle_question_ask(poll)
    row.update(brief=brief, kind="chore")
    with pytest.raises(NotFoundError):
        await questions.handle_question_ask(poll)
    row["kind"] = "question"
    assert (await questions.handle_question_ask(poll)).status == "open"
    # A caller who reads neither the inbox's namespace nor posted it, wherever it looks.
    monkeypatch.setattr(questions, "_readable", AsyncMock(return_value=False))
    for to in (asked.inbox, "", "questions-elsewhere"):
        with pytest.raises(NotFoundError):
            await questions.handle_question_ask(poll.model_copy(update={"to": to}))


async def test_a_waiting_poll_wakes_when_the_question_is_answered(world: World) -> None:
    from server.tasks.api.models_question import QuestionAnswerInput

    asked = await ask()
    poll = QuestionAskInput(
        **_caller(NS, "c"), question_id=asked.question_id, to=asked.inbox, wait_seconds=10
    )
    waiting = asyncio.create_task(questions.handle_question_ask(poll))
    await asyncio.sleep(0.05)
    started = time.monotonic()
    await questions.handle_question_answer(
        QuestionAnswerInput(**_caller(NS, "loom-ui"), question_id=asked.question_id, choice="b")
    )
    polled = await asyncio.wait_for(waiting, 5)
    assert time.monotonic() - started < 1.0
    assert polled.status == "answered" and polled.answer is not None
    assert polled.answer.label == "Float on latest" and polled.waited_ms > 0


async def test_a_question_past_its_deadline_reads_expired(world: World) -> None:
    asked = await ask(deadline=datetime.now(UTC) + timedelta(hours=1))
    world.fake.tasks[asked.question_id]["deadline"] = datetime(2020, 1, 1)
    polled = await ask(question_id=asked.question_id, to=asked.inbox)
    assert polled.status == "expired" and "deadline passed" in polled.next
    assert "expired_read" in world.events


async def test_a_poll_says_whether_the_run_ended(world: World) -> None:
    asked = await ask()
    assert asked.run_ended is False
    world.run["status"] = "completed"
    polled = await ask(question_id=asked.question_id, to=asked.inbox)
    assert polled.run_ended is True and polled.status == "open"
    world.run_row_missing = True
    polled = await ask(question_id=asked.question_id, to=asked.inbox)
    assert polled.run_ended is False


def test_question_ask_never_takes_the_mcp_sessions_run() -> None:
    assert not mcp_runs.takes_run(OPERATIONS_BY_NAME["question.ask"])


def test_the_refusals_are_typed_errors() -> None:
    for error in (RunNotActiveError, QuestionLimitError, QuestionInboxTakenError):
        assert issubclass(error, LoomServerError) and error.status_code == 409
    assert NotAQuestionInboxError.status_code == 422
