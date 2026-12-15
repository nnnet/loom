"""`question.ask` and `question.answer`: an agent asks a person a typed question, which
waits as a task of kind `question` in a `questions-` inbox until a writer of the inbox's
owner namespace answers it, and the answer is recorded there as a decision.

No question text goes into a task event's `patch`, `note` or `reason`, and the task holds
no answer text and no answerer: its `outcome` keeps `ANSWER_OUTCOME_KEYS`, and the answer's
`done` event and `last_actor` name `ANSWER_ACTOR`. User erasure reaches a question by its
brief and poster, never by an event's actor. A served answer reads the decision record
version the answer wrote (`answer_view`).
"""

from __future__ import annotations

import asyncio
import json
import time
import uuid
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, fields
from typing import Any, Final, cast

from server.auth import authz
from server.auth.fail_closed import note_answered_unverified
from server.code.app.call_identity import own_actor_spellings
from server.core import leases
from server.core.ch import get_client
from server.core.datetimes import iso_utc_ms, parse_iso_dt, utc_now
from server.core.errors import (
    NotAQuestionInboxError,
    NotFoundError,
    PreconditionFailedError,
    QuestionAnsweredError,
    QuestionDismissedError,
    QuestionInboxTakenError,
    QuestionLimitError,
    RunNotActiveError,
    RunNotYoursError,
    ValidationError,
)
from server.core.naming import SENTINEL
from server.identity.app.request_scope import request_narrowed
from server.memory.api.models_decision import (
    DecisionPrecedentsInput,
    DecisionRecordInput,
    DecisionRow,
)
from server.memory.app import blacklist_guard
from server.memory.app.answer_provenance import answer_via
from server.memory.app.decision import (
    decision_versions,
    handle_decision_precedents,
    handle_decision_record,
)
from server.memory.app.decisions import decision_key, fields_without_key_text
from server.memory.app.provenance import label_actor
from server.memory.domain.decision_provenance import DecisionProvenance
from server.memory.domain.trust import HUMAN_PREFIX
from server.memory.domain.worklist import Caller, Entry
from server.observability import degradations, invocation
from server.observability.budget_shape import current_budget_shape, note_budget_shape
from server.observability.metrics import record_question_event
from server.operations.base import Role
from server.settings import settings
from server.tasks.api.models_question import (
    QuestionAnswer,
    QuestionAnswerInput,
    QuestionAnswerOutput,
    QuestionAskInput,
    QuestionAskOutput,
    QuestionPrecedent,
    QuestionSummary,
)
from server.tasks.app import wakeups as task_wakeups
from server.tasks.app.common import (
    TERMINAL,
    _actor,
    _caller_subject,
    _drop_lease,
    _err,
    _hidden_by_scope,
    _in_scope,
    _invalid,
    _load_inbox,
    _loads,
    _log_transition,
    _naive,
    _next_row,
    _readable,
    _record,
)
from server.tasks.app.run_resolve import ResolvedRun, resolve_run, run_person
from server.tasks.app.transitions import _one_create_per_key
from server.tasks.app.trust import _decide_mode, _require_poster
from server.tasks.domain.questions import (
    ANSWER_ACTOR,
    ANSWER_OUTCOME_KEYS,
    MAX_OPEN_PER_RUN,
    QUESTION_INBOX_AGENT,
    QUESTION_INBOX_CREATOR,
    QUESTION_INBOX_PREFIX,
    QUESTION_KIND,
    RESERVED_CHOICES,
    SETTLED_OUTCOME_KEYS,
    SHOWN_PRECEDENTS,
    Brief,
    Option,
    PrecedentFacts,
    alternatives,
    build_brief,
    default_inbox,
    derived_key,
    is_question,
    option_labelled,
    parse_brief,
    question_status,
    resolve_choice,
    settles,
)
from server.tasks.domain.run_text import clean
from server.tasks.store import questions as store
from server.tasks.store import repo as repo
from server.tasks.store import runs as runs_store
from server.tasks.store.rows import InboxRow, TaskRow

# The answer for a question the caller cannot read, whatever the reason.
NO_QUESTION: Final = "No question you can read has this id"

# The asking fields a poll (`question_id`) does not use, named in its `ignored_args`.
ASK_FIELDS: Final = (
    "question",
    "context",
    "options",
    "recommended",
    "recommended_reason",
    "links",
    "to",
    "deadline",
    "force",
    "idempotency_key",
    "run_id",
)

# The decision category of every answer: precedents are searched in it.
CATEGORY: Final = "question"

# The open questions of one namespace the worklist counts; past it the total is a floor.
# not a setting: it bounds one read.
COUNT_CAP: Final = 1000

# The questions run.get lists for one run, newest first.
RUN_QUESTIONS: Final = 50  # not a setting: run.get's bound


# ---------------------------------------------------------------- texts


@dataclass(frozen=True, slots=True)
class _Texts:
    """The ask's texts as stored: control characters dropped, credentials masked."""

    question: str
    context: str
    options: tuple[Option, ...]
    recommended_reason: str
    files: tuple[str, ...]
    urls: tuple[str, ...]

    def all(self) -> list[str]:
        out = [self.question, self.context, self.recommended_reason]
        for o in self.options:
            out += [o.label, o.why]
        return [t for t in (*out, *self.files, *self.urls) if t]


def _cleaned(input: QuestionAskInput) -> _Texts:
    return _Texts(
        question=clean(input.question, 1000).strip(),
        context=clean(input.context, 2000),
        options=tuple(Option(o.id, clean(o.label, 120), clean(o.why, 300)) for o in input.options),
        recommended_reason=clean(input.recommended_reason, 500),
        files=tuple(clean(f, 512) for f in input.links.files),
        urls=tuple(clean(u, 500) for u in input.links.urls),
    )


def _validate(input: QuestionAskInput, texts: _Texts) -> None:
    """The ask's cross-field rules, each a 422 naming its field. The question is judged as
    it is stored (`texts`), and must hold a letter or digit, which the decision an answer
    records is keyed on."""
    if not texts.question:
        raise ValidationError("question: say what you are asking", field="question")
    if fields_without_key_text(CATEGORY, texts.question):
        raise ValidationError(
            "question: needs a letter or digit, which its answer's decision is keyed on",
            field="question",
        )
    ids = [o.id for o in input.options]
    if len(ids) < 2:
        raise ValidationError("options: give 2 to 6 options", field="options")
    repeated = sorted({i for i in ids if ids.count(i) > 1})
    if repeated:
        raise ValidationError(f"options: ids must be unique: {repeated}", field="options")
    reserved = sorted(i for i in ids if i.lower() in RESERVED_CHOICES)
    if reserved:
        raise ValidationError(
            f"options: {reserved} reserved; `other` and `recommended` name no option",
            field="options",
        )
    if input.recommended not in ids:
        raise ValidationError(
            "recommended: name the id of the option you recommend", field="recommended"
        )
    if input.deadline is not None and _naive(input.deadline) <= _naive(utc_now()):
        raise ValidationError("deadline: give a time in the future", field="deadline")


# ---------------------------------------------------------------- question.ask


@dataclass(frozen=True, slots=True)
class _Found:
    """A precedent the search returned, and what the settle rule reads of it."""

    row: DecisionRow
    facts: PrecedentFacts


_FACT_FIELDS: Final = tuple(f.name for f in fields(PrecedentFacts))


async def handle_question_ask(input: QuestionAskInput) -> QuestionAskOutput:
    """Ask a person, or with `question_id` read a question asked before and wait for its
    answer."""
    if input.wait_seconds:
        note_budget_shape("wait")
    if input.question_id:
        return await _poll(input)
    texts = _cleaned(input)
    _validate(input, texts)
    run, addressed_to = await _asking_run(input)
    inbox_name = _inbox_name(input.to, run.namespace)
    subject = _caller_subject()
    key = input.idempotency_key or derived_key(
        run.namespace, run.run_id, texts.question, [o.id for o in input.options]
    )
    joined = "\n".join(texts.all())
    early_owner = "" if input.to else run.namespace
    search_early, early_work = await _passes_early(input, early_owner, joined)
    prec_t: asyncio.Task[list[_Found]] | None = None
    try:
        async with asyncio.TaskGroup() as tg:
            prior_t = tg.create_task(
                repo.fetch_task_by_idempotency_key(input.org, inbox_name, subject, key)
            )
            inbox_t = tg.create_task(
                _question_inbox(input.org, run.namespace, input.to, inbox_name)
            )
            open_t = tg.create_task(
                store.open_for_run(input.org, run.namespace, run.run_id, limit=MAX_OPEN_PER_RUN + 1)
            )
            if search_early:
                prec_t = tg.create_task(_precedents(input.org, texts, run.namespace, early_owner))
    except ExceptionGroup as eg:
        # The transport answers an ExceptionGroup as a 500: re-raise the child's own error
        # (the inbox's 409 or 404).
        raise eg.exceptions[0] from None
    prior = prior_t.result()
    if prior is not None:
        return await _answer_for(prior, input.wait_seconds)
    inbox = inbox_t.result()
    await _accepts_question(inbox, subject, input.agent)
    _under_limit(run.run_id, open_t.result())
    owner = str(inbox["owner_namespace"])
    if early_work and owner == early_owner:
        # The same text against the same patterns: charged once, as a write that starts over.
        blacklist_guard.rewind_regex_work(blacklist_guard.regex_work_spent() - early_work)
    await blacklist_guard.enforce_on_insert(org=input.org, namespace=owner, value=joined)
    if prec_t is not None:
        found = prec_t.result()
    else:
        found = [] if input.force else await _precedents(input.org, texts, run.namespace, owner)
    settled = None if input.force else _settling(found, addressed_to)
    row = _question_row(
        input,
        inbox,
        title=texts.question[:200],
        brief=_brief_of(input, texts, run, addressed_to, found),
        subject=subject,
        key=key,
    )
    async with _one_create_per_key(input.org, inbox_name, subject, key):
        prior = await repo.fetch_task_by_idempotency_key(input.org, inbox_name, subject, key)
        if prior is None:
            if settled is not None:
                task = await _post_settled(row, input.agent, settled)
            else:
                task = await _post_open(row, input.agent)
    if prior is not None:
        # Waited on outside the claim, so a concurrent ask of the key replays it too.
        return await _answer_for(prior, input.wait_seconds)
    record_question_event("settled" if settled else "asked")
    # The asker of this call found the settling precedent with its own grants: its answer
    # reads that row rather than the version again.
    held = next((f.row for f in found if f.facts is settled), None)
    versions = {held.record_id: held} if held is not None else None
    return await _answer_for(
        task, input.wait_seconds, found=[f.row for f in found], versions=versions
    )


def _inbox_name(to: str, run_namespace: str) -> str:
    """The inbox a question waits in: `to`, a question inbox, or the run namespace's."""
    if to and not to.startswith(QUESTION_INBOX_PREFIX):
        raise NotAQuestionInboxError(
            f"inbox {to!r} is not a question inbox: its name must start with "
            f"{QUESTION_INBOX_PREFIX!r}",
            inbox=to,
        )
    return to or default_inbox(run_namespace)


def _settling(found: Sequence[_Found], addressed_to: str) -> PrecedentFacts | None:
    """The precedent that answers the question already, if one does."""
    return settles(
        [f.facts for f in found],
        addressed_to=addressed_to,
        threshold=settings.question_precedent_min_similarity,
        from_agents=settings.question_precedent_from_agents,
    )


async def _asking_run(input: QuestionAskInput) -> tuple[ResolvedRun, str]:
    """The active run the question is asked on, and the person it is addressed to: the
    run's person when a person runs it, else '' (anyone)."""
    run = await resolve_run(input.org, input.namespace, input.run_id)
    status = str(run.row.get("status") or "")
    if status != "active":
        raise RunNotActiveError(
            f"run {run.run_id!r} is {status or 'not active'}: only an active run asks a person",
            run_id=run.run_id,
            status=status,
        )
    actor = await run_person(input.org, run.namespace, run.run_id)
    if actor.startswith(HUMAN_PREFIX) and actor != label_actor():
        raise RunNotYoursError(
            "a person's run takes questions only from that person's token; an orchestrator "
            "asks on its own run and routes with `to`"
        )
    return run, (actor if actor.startswith(HUMAN_PREFIX) else "")


async def _passes_early(input: QuestionAskInput, owner: str, joined: str) -> tuple[bool, int]:
    """Whether the question's text passes `owner`'s blacklist before the reads, so that
    its precedents are searched beside them, and the regex work that check spent.

    No text reaches the precedent search before it is masked and has passed the inbox
    owner's blacklist. The default inbox's owner is the run's namespace (any other owner
    is refused later), so its check runs before the reads; a `to` inbox's owner (`owner`
    '') is known only once the inbox is read, and its question is searched after the
    check."""
    before = blacklist_guard.regex_work_spent()
    passes = (
        bool(owner)
        and not input.force
        and await blacklist_guard.find_match(org=input.org, namespace=owner, value=joined) is None
    )
    return passes, blacklist_guard.regex_work_spent() - before


async def _accepts_question(inbox: InboxRow, subject: str, agent: str) -> None:
    """Refuse a poster the inbox does not take a question from."""
    name = str(inbox["inbox"])
    await _require_poster(inbox, subject, agent)
    mode, _ = await _decide_mode(inbox, subject=subject, agent=agent, kind=QUESTION_KIND, brief={})
    # A question waits for a person of the owner namespace in every mode but `deny`: it is
    # never claimed by an agent, so review and auto both post it blocked on a human.
    if mode == "deny":
        raise _err(
            403,
            "TASK_POSTER_DENIED",
            f"inbox {name!r} denies kind {QUESTION_KIND!r} from this poster",
        )
    if "internal" not in (inbox.get("accept_disclosure") or []):
        raise _invalid(f"inbox {name!r} does not accept disclosure 'internal'")


def _under_limit(run_id: str, open_rows: Sequence[Mapping[str, Any]]) -> None:
    """Refuse a sixth open question on one run, naming the five."""
    if len(open_rows) >= MAX_OPEN_PER_RUN:
        raise QuestionLimitError(
            f"run {run_id!r} has {MAX_OPEN_PER_RUN} open questions: wait for an answer or "
            "dismiss one with task.cancel before asking another",
            open_questions=[
                {"question_id": str(r["task_id"]), "title": str(r["title"])}
                for r in open_rows[:MAX_OPEN_PER_RUN]
            ],
        )


def _brief_of(
    input: QuestionAskInput,
    texts: _Texts,
    run: ResolvedRun,
    addressed_to: str,
    found: Sequence[_Found],
) -> dict[str, Any]:
    return build_brief(
        question=texts.question,
        context=texts.context,
        options=texts.options,
        recommended=input.recommended,
        recommended_reason=texts.recommended_reason,
        links={
            "files": list(texts.files),
            "pr_number": input.links.pr_number,
            "urls": list(texts.urls),
        },
        run_id=run.run_id,
        run_namespace=run.namespace,
        addressed_to=addressed_to,
        asked_via=invocation.call_transport() or "http",
        precedents=[_reference(f.row) for f in found[:SHOWN_PRECEDENTS]],
    )


def _reference(row: DecisionRow) -> dict[str, Any]:
    return {"memory_key": row.memory_key, "namespace": row.namespace, "similarity": row.similarity}


async def _question_inbox(org: str, run_ns: str, to: str, name: str) -> InboxRow:
    """The inbox `to` names (404 when absent), or the run namespace's default question
    inbox, registered here the first time a question is asked in it. A default inbox
    another namespace registered answers QUESTION_INBOX_TAKEN."""
    if to:
        return await _load_inbox(org, to)
    row = await repo.fetch_inbox_row(org, name)
    if row is None:
        now = _naive(utc_now())
        new: InboxRow = {
            "org": org,
            "inbox": name,
            "owner_agent": QUESTION_INBOX_AGENT,
            "owner_namespace": run_ns,
            "description": (
                "Questions agents ask the people of this namespace. Registered by question.ask."
            ),
            "posters": [],
            "accept_disclosure": ["confidential", "internal", "public_ok"],
            "default_lease_seconds": 1800,
            "max_attempts": 3,
            "max_defers": 5,
            "triage_escalate_after_seconds": 14_400,
            "webhook_url": "",
            "webhook_secret_ref": "",
            "created_by": QUESTION_INBOX_CREATOR,
            "created_at": now,
            "updated_at": now,
            "version": repo.next_version(),
            "is_deleted": 0,
        }
        await repo.insert_inbox_version(new)
        # A registration that raced this one wins by its version.
        row = await repo.fetch_inbox_row(org, name) or new
    if str(row["owner_namespace"]) != run_ns:
        raise QuestionInboxTakenError(
            f"inbox {name!r} belongs to another namespace: pass `to`, a question inbox your "
            "namespace's people answer",
            inbox=name,
        )
    return row


async def _precedents(org: str, texts: _Texts, run_ns: str, owner: str) -> list[_Found]:
    """The decided questions most like the masked question in the run's namespace and,
    when the caller reads it, the inbox owner's. A failed search answers none: the
    question is asked."""
    query = texts.question
    shape = current_budget_shape()
    try:
        named = []
        if owner != run_ns and await _reads(org, owner, "question_precedents_unverified"):
            named = [owner]
        out = await handle_decision_precedents(
            DecisionPrecedentsInput(
                org=org,
                namespace=run_ns,
                agent="*",
                query=query[:2000],
                category=CATEGORY,
                top_k=5,
                namespaces=named,
            )
        )
    except Exception as e:  # noqa: BLE001 — a failed precedent search asks the question
        degradations.partial("question_ask", "precedents_failed", e)
        return []
    finally:
        # The search notes its own shape; this call's is the ask's.
        note_budget_shape(shape)
    same = decision_key(CATEGORY, query)
    found = []
    for row in out.precedents:
        if _answers_this_question(row, same, texts.options):
            row = row.model_copy(update={"similarity": 1.0})
        found.append(_Found(row, PrecedentFacts(**{f: getattr(row, f) for f in _FACT_FIELDS})))
    # Most similar first again, a promoted precedent at its new score: the brief and the
    # answer keep the first three. Stable, so equals keep the search's order.
    found.sort(key=lambda f: f.row.similarity, reverse=True)
    return found


def _answers_this_question(row: DecisionRow, same_key: str, options: Sequence[Option]) -> bool:
    """Whether a precedent answered this very question: recorded under the question's own
    decision key, choosing one of its options. The search scores the precedent's whole
    statement (scenario, outcome, reason and alternatives) against the question alone, so
    the same question never scores near 1; such a precedent counts, and is served, as
    similarity 1. One that chose an option this question does not offer keeps its score."""
    return row.memory_key == same_key and option_labelled(options, row.outcome) is not None


def _question_row(
    input: QuestionAskInput,
    inbox: InboxRow,
    *,
    title: str,
    brief: dict[str, Any],
    subject: str,
    key: str,
) -> TaskRow:
    """A new question's row, as `task.create` builds one, blocked on a person."""
    now = _naive(utc_now())
    return {
        "org": input.org,
        "inbox": str(inbox["inbox"]),
        "namespace": str(inbox["owner_namespace"]),
        "task_id": str(uuid.uuid4()),
        "kind": QUESTION_KIND,
        "priority": 2,
        "disclosure": "internal",
        "status": "blocked",
        "reason": "",
        "blocked_on": "human",
        "not_before": None,
        "resume_at": None,
        "deadline": _naive(input.deadline),
        "defer_count": 0,
        "title": title,
        "brief": json.dumps(brief, sort_keys=True),
        "from_agent": input.agent,
        "from_subject": subject,
        "origin": "",
        "parent_task_id": None,
        "idempotency_key": key,
        "owner": "",
        "attempt": 0,
        "fence": 0,
        "lease_until": None,
        "outcome": "{}",
        "last_actor": "",
        "created_at": now,
        "updated_at": now,
        "version": 0,
        "is_deleted": 0,
    }


@dataclass(frozen=True, slots=True)
class _Inserted:
    """A question's insert. `replayed`: a racing create of the same key won, `row` is its
    question and it logs its own events; else `row` landed as version `seq` of `start`."""

    row: TaskRow
    replayed: bool
    start: TaskRow
    seq: int
    actor: str

    async def log_created(self, agent: str) -> None:
        # The event names the kind and nothing of the question's text.
        await _log_transition(
            self.start,
            self.row,
            self.seq,
            event="created",
            actor=self.actor,
            agent=agent,
            patch={"kind": QUESTION_KIND, "blocked_on": "human"},
        )


async def _insert(task: TaskRow, agent: str) -> _Inserted:
    start = cast(TaskRow, {**task, "status": ""})
    actor = _actor(f"process:{agent}")
    row, seq = await _next_row(start, actor=actor, status="blocked")
    stored = await repo.insert_created_task(row)
    replayed = str(stored["task_id"]) != str(row["task_id"])
    return _Inserted(stored if replayed else row, replayed, start, seq, actor)


async def _post_open(task: TaskRow, agent: str) -> TaskRow:
    new = await _insert(task, agent)
    if new.replayed:
        return new.row
    backend = await repo.lease_backend()
    await backend.ensure_row(str(new.row["task_id"]), str(new.row["org"]), str(new.row["inbox"]), 0)
    await new.log_created(agent)
    return new.row


async def _post_settled(task: TaskRow, agent: str, settled: PrecedentFacts) -> TaskRow:
    """The question, posted and closed at once by the precedent that settles it: two
    events, no lease row. The outcome names the precedent's decision version, never its
    text or its maker."""
    new = await _insert(task, agent)
    if new.replayed:
        return new.row
    await new.log_created(agent)
    outcome = {
        "settled_by_precedent": True,
        "decision_key": settled.memory_key,
        "decision_namespace": settled.namespace,
        "decision_record_id": settled.record_id,
        "similarity": settled.similarity,
        "answered_via": settled.answered_via,
    }
    done, _ = await _record(
        new.row,
        event="done",
        actor=new.actor,
        agent=agent,
        patch={"settled_by_precedent": True, "outcome_keys": list(SETTLED_OUTCOME_KEYS)},
        status="done",
        blocked_on="",
        outcome=json.dumps(outcome, sort_keys=True),
    )
    return done


async def _poll(input: QuestionAskInput) -> QuestionAskOutput:
    """A question asked before, read by its full sort key in the inbox `to` names, else in
    the body namespace's default question inbox; org-wide only when that misses. The inbox
    is where to look, never a grant: the row found answers only to its poster or a reader
    of its owner namespace."""
    if not repo.is_uuid(input.question_id):
        raise NotFoundError(NO_QUESTION)
    hinted = input.to.startswith(QUESTION_INBOX_PREFIX)
    hint = input.to if hinted else default_inbox(input.namespace)
    task = await repo.fetch_task(input.org, input.question_id, inbox=hint)
    if task is None:
        record_question_event("poll_inbox_miss")
        task = await repo.fetch_task(input.org, input.question_id)
    if task is None or not is_question(task) or not await _readable(task):
        raise NotFoundError(NO_QUESTION)
    ignored = [f for f in ASK_FIELDS if _sent(input, f) and not (f == "to" and hinted)]
    return await _answer_for(task, input.wait_seconds, ignored=ignored)


def _sent(input: QuestionAskInput, field: str) -> bool:
    default = QuestionAskInput.model_fields[field].get_default(call_default_factory=True)
    return bool(getattr(input, field) != default)


async def _wait(task: TaskRow, wait_seconds: int) -> TaskRow:
    """The question once it closes, or as it is when `wait_seconds` run out. A write on
    this process wakes the wait at once; one on another process is seen by the re-read
    every `RECHECK_SECONDS`."""
    deadline = time.monotonic() + wait_seconds
    key = task_wakeups.task_key(str(task["org"]), str(task["task_id"]))
    while task["status"] not in TERMINAL and (left := deadline - time.monotonic()) > 0:
        await task_wakeups.wait(key, left)
        fresh = await repo.fetch_task(
            str(task["org"]), str(task["task_id"]), inbox=str(task["inbox"])
        )
        if fresh is None:
            raise NotFoundError(NO_QUESTION)
        task = fresh
    return task


async def _answer_for(
    task: TaskRow,
    wait_seconds: int,
    *,
    found: Sequence[DecisionRow] = (),
    versions: Mapping[str, DecisionRow] | None = None,
    ignored: Sequence[str] = (),
) -> QuestionAskOutput:
    """The question as its asker reads it, after waiting up to `wait_seconds` while it is
    open. `found`: the precedents this call searched (a poll shows the brief's references);
    `versions`: the decision version a settle of this call holds."""
    brief = parse_brief(_loads(task.get("brief"), {}))
    if brief is None:
        raise NotFoundError(NO_QUESTION)
    started = time.monotonic()
    if wait_seconds > 0 and task["status"] not in TERMINAL:
        task = await _wait(task, wait_seconds)
        # The wait's shape, whatever a read under it noted.
        note_budget_shape("wait")
    waited_ms = int((time.monotonic() - started) * 1000)
    status = question_status(
        str(task["status"]), _loads(task.get("outcome"), {}), task.get("deadline"), utc_now()
    )
    if status == "expired":
        record_question_event("expired_read")
    answer, run = await asyncio.gather(
        answer_view(task, brief, versions),
        runs_store.fetch_run(get_client(), str(task["org"]), brief.run_namespace, brief.run_id),
    )
    task_id = str(task["task_id"])
    return QuestionAskOutput(
        question_id=task_id,
        inbox=str(task["inbox"]),
        run_id=brief.run_id,
        addressed_to=brief.addressed_to,
        status=status,
        precedents=_precedent_views(found, brief),
        answer=answer,
        run_ended=run is not None and str(run.get("status") or "") != "active",
        next=_next(status, task_id, str(task["inbox"]), answer),
        waited_ms=waited_ms,
        ignored_args=list(ignored),
    )


def _precedent_views(found: Sequence[DecisionRow], brief: Brief) -> list[QuestionPrecedent]:
    if found:
        return [
            QuestionPrecedent(
                memory_key=r.memory_key,
                namespace=r.namespace,
                scenario=r.scenario,
                outcome=r.outcome,
                similarity=r.similarity,
                decision_maker=r.decision_maker,
                answered_via=r.answered_via,
                addressed_to=r.addressed_to,
                made_at=r.made_at,
            )
            for r in found[:SHOWN_PRECEDENTS]
        ]
    return [
        QuestionPrecedent(
            memory_key=str(p.get("memory_key") or ""),
            namespace=str(p.get("namespace") or ""),
            similarity=float(p.get("similarity") or 0.0),
        )
        for p in brief.precedents[:SHOWN_PRECEDENTS]
    ]


def _next(status: str, question_id: str, inbox: str, answer: QuestionAnswer | None) -> str:
    key = answer.decision_key if answer else ""
    if status == "open":
        return (
            f'Call question.ask again with question_id "{question_id}", to "{inbox}" and '
            "wait_seconds (up to 30) to wait for the answer."
        )
    if status == "expired":
        return (
            "The deadline passed and nobody has answered; the question stays open. Keep "
            "waiting, or decide yourself and dismiss it with task.cancel."
        )
    if status == "settled_by_precedent":
        ns = answer.decision_namespace if answer else ""
        if answer is None or not answer.label:
            return (
                f"A person already decided this (decision {key} in {ns}), but its answer cannot "
                "be read here. If degraded names identity: question_reads_unverified, call "
                f'question.ask again later with question_id "{question_id}" and to "{inbox}"; '
                "otherwise ask with force and another idempotency_key to put the question to "
                "a person."
            )
        return f"A person already decided this (decision {key} in {ns}): act on answer.label."
    if status == "answered":
        return f"Act on answer.label; it is recorded as decision {key}."
    return (
        "The person dismissed this question; decide without it. To ask it again, send "
        "another idempotency_key."
    )


async def answer_view(
    task: TaskRow, brief: Brief, versions: Mapping[str, DecisionRow] | None = None
) -> QuestionAnswer | None:
    """The answer of a closed question, as served: the choice and the decision's address
    from the task's outcome, the rest from the decision record version the answer wrote
    (for a settled question, the precedent's). Never the key's active record: every answer
    to one question text in one namespace shares the key. A version that is gone leaves
    the label of an `other` answer, the text, the note and the answerer ''. `versions`:
    the versions a caller read already, by record id."""
    if task["status"] != "done":
        return None
    outcome = _loads(task.get("outcome"), {})
    key = str(outcome.get("decision_key") or "")
    ns = str(outcome.get("decision_namespace") or "")
    rid = str(outcome.get("decision_record_id") or "")
    if versions is None:
        versions = {}
        if key and ns and rid and await _reads_decisions(task, ns):
            versions = await decision_versions(str(task["org"]), ns, [(key, rid)])
    version = versions.get(rid)
    choice = str(outcome.get("choice") or "")
    option = brief.option(choice) if choice and choice != "other" else None
    return QuestionAnswer(
        choice=choice,
        label=option.label if option else (version.outcome if version else ""),
        text=version.outcome if version and choice == "other" else "",
        note=version.reasoning if version and outcome.get("noted") else "",
        answered_by=version.decision_maker if version else "",
        answered_via=str(outcome.get("answered_via") or ""),
        answered_at=parse_iso_dt(outcome.get("answered_at"))
        or (parse_iso_dt(version.made_at) if version else None),
        decision_key=key,
        decision_namespace=ns,
        decision_record_id=rid,
    )


async def _reads_decisions(task: TaskRow, ns: str) -> bool:
    """Whether a reader of `task` reads its answer's decision in `ns`: always in the
    task's namespace, where answers are written; a settled question's precedent in
    another namespace only for a reader of it."""
    if ns == str(task["namespace"]):
        return True
    # A poll names its question by id, and a settled answer's label is the decision's
    # alone: an unread grant leaves nothing to act on, so it marks the request too.
    reach = await authz.row_reach(str(task["org"]), ns, Role.VIEWER)
    if reach is None:
        degradations.partial("identity", "question_reads_unverified")
        note_answered_unverified()
    return bool(reach)


# ---------------------------------------------------------------- question.answer


async def handle_question_answer(input: QuestionAnswerInput) -> QuestionAnswerOutput:
    """Answer an open question as a writer of its inbox's owner namespace: the answer is
    recorded there as a decision, then the question closes and its asker wakes."""
    task, brief = await _answerable(input.org, input.question_id)
    task_id = str(task["task_id"])
    async with leases.holding(f"question.answer/{task_id}", ttl_s=30, wait_s=5) as held:
        if not held:
            raise PreconditionFailedError(
                "another answer to this question is being recorded; retry"
            )
        fresh = await repo.fetch_task(str(task["org"]), task_id, inbox=str(task["inbox"]))
        if fresh is None:
            raise NotFoundError(NO_QUESTION)
        task = fresh
        _refuse_closed(task)
        text_in = clean(input.text, 1000).strip()
        choice, label = resolve_choice(brief, input.choice.strip(), text_in)
        text = text_in if choice == "other" else ""
        text_unused = bool(text_in) and choice != "other"
        note = clean(input.note, 2000).strip()
        via = answer_via()
        by = _actor(f"process:{input.agent}")
        # The decision lands before the question closes: an answer is durable before it
        # is acknowledged.
        decided = await handle_decision_record(
            DecisionRecordInput(
                org=input.org,
                namespace=str(task["namespace"]),
                agent=input.agent,
                run_id=brief.run_id,
                category=CATEGORY,
                scenario=brief.question,
                outcome=label,
                alternatives=alternatives(brief, choice),
                reasoning=_reasoning(note, brief, choice),
                decision_maker=by,
                files=list(brief.links.get("files") or []) or None,
                stage="decided",
            ),
            provenance=DecisionProvenance(
                answered_via=via,
                addressed_to=brief.addressed_to,
                question_id=task_id,
                decision_maker=by,
            ),
        )
        stored = {
            "choice": choice,
            "decision_key": decided.memory_key,
            "decision_namespace": str(task["namespace"]),
            "decision_record_id": decided.record_id,
            "answered_via": via,
            "answered_at": utc_now().isoformat(),
            "noted": bool(note),
        }
        await _drop_lease(task)
        await _record(
            task,
            event="done",
            actor=ANSWER_ACTOR,
            agent=input.agent,
            patch={"outcome_keys": list(ANSWER_OUTCOME_KEYS)},
            status="done",
            blocked_on="",
            owner="",
            lease_until=None,
            outcome=json.dumps(stored, sort_keys=True, default=str),
        )
    record_question_event("answered", via)
    return QuestionAnswerOutput(
        question_id=task_id,
        status="answered",
        answer=QuestionAnswer(
            choice=choice,
            label=label,
            text=text,
            note=note,
            answered_by=by,
            answered_via=via,
            answered_at=parse_iso_dt(stored["answered_at"]),
            decision_key=decided.memory_key,
            decision_namespace=str(task["namespace"]),
            decision_record_id=decided.record_id,
        ),
        next="The asking agent's next poll returns this answer.",
        ignored_args=["text"] if text_unused else [],
    )


async def _answerable(org: str, question_id: str) -> tuple[TaskRow, Brief]:
    """The question and its brief, for a writer of its inbox's owner namespace. An unknown
    id, a task of another kind and a caller who may not answer read alike, as a poll of
    the id reads them: no question."""
    task = await repo.fetch_task(org, question_id)
    if task is None or not is_question(task) or _hidden_by_scope(task):
        raise NotFoundError(NO_QUESTION)
    brief = parse_brief(_loads(task.get("brief"), {}))
    if brief is None or not await _in_scope(org, str(task["namespace"]), write=True):
        raise NotFoundError(NO_QUESTION)
    return task, brief


def _refuse_closed(task: TaskRow) -> None:
    status = str(task["status"])
    if status == "done":
        outcome = _loads(task.get("outcome"), {})
        raise QuestionAnsweredError(
            "the question is already answered",
            decision_key=str(outcome.get("decision_key") or ""),
            decision_namespace=str(outcome.get("decision_namespace") or ""),
        )
    if status in TERMINAL:
        raise QuestionDismissedError("the question was dismissed; nothing waits for an answer")
    if status == "in_progress":
        raise _err(409, "TASK_IN_PROGRESS", "the task is owned; ask its owner")


def _reasoning(note: str, brief: Brief, choice: str) -> str:
    if note:
        return note
    if choice == brief.recommended and brief.recommended_reason:
        return brief.recommended_reason
    return "Chosen without a stated reason."


# ---------------------------------------------------------------- reads for other planes


async def open_questions_for(
    org: str, namespace: str, limit: int, caller: Caller
) -> tuple[int, bool, list[Entry]]:
    """The namespace worklist's `question` kind: the open questions of the namespace for
    the caller or for anyone, the oldest first, counted up to `COUNT_CAP`. An entry names
    the task, its inbox and its asking agent, and holds no text of the question."""
    if request_narrowed():
        return 0, False, []
    me = await own_actor_spellings(org)
    # One read counts and lists: one row past the cap says the count is a floor.
    rows = await store.open_for_namespace(org, namespace, me, limit=COUNT_CAP + 1)
    return (
        min(len(rows), COUNT_CAP),
        len(rows) > COUNT_CAP,
        [
            Entry(
                kind=QUESTION_KIND,
                target_kind="task",
                target_key=str(r["task_id"]),
                agent=str(r["from_agent"]) or SENTINEL,
                ref=str(r["task_id"]),
                revision=None,
                state="for_you" if r["addressed"] else "for_anyone",
                label=str(r["inbox"]),
                waiting_since=r["created_at"],
            )
            for r in rows[:limit]
        ],
    )


async def questions_for_run(org: str, run_ns: str, run_id: str) -> list[QuestionSummary]:
    """The questions a run asked, newest first: those whose inbox belongs to the run's
    namespace, and those in another namespace the caller reads. The answers' decisions
    are read once per decision namespace, and each namespace is checked once."""
    rows = await store.for_run(org, run_ns, run_id, limit=RUN_QUESTIONS)
    readable = {run_ns} | await _readable_of(org, {str(r["namespace"]) for r in rows} - {run_ns})
    kept: list[tuple[TaskRow, Brief]] = []
    for r in rows:
        brief = parse_brief(_loads(r.get("brief"), {}))
        if str(r["namespace"]) in readable and brief is not None:
            kept.append((r, brief))
    refs: dict[str, set[tuple[str, str]]] = {}
    for r, _ in kept:
        if r["status"] != "done":
            continue
        outcome = _loads(r.get("outcome"), {})
        ns = str(outcome.get("decision_namespace") or "")
        key = str(outcome.get("decision_key") or "")
        rid = str(outcome.get("decision_record_id") or "")
        if ns and key and rid:
            refs.setdefault(ns, set()).add((key, rid))
    # An answer is written in its question's namespace; a settled question's precedent
    # can be in another, read only by a reader of it.
    readable |= await _readable_of(org, set(refs) - readable)
    found = await asyncio.gather(
        *(decision_versions(org, ns, sorted(pairs)) for ns, pairs in refs.items() if ns in readable)
    )
    versions: dict[str, DecisionRow] = {rid: v for part in found for rid, v in part.items()}
    now = utc_now()
    out = []
    for r, brief in kept:
        out.append(
            QuestionSummary(
                question_id=str(r["task_id"]),
                title=str(r["title"])[:200],
                status=question_status(
                    str(r["status"]), _loads(r.get("outcome"), {}), r.get("deadline"), now
                ),
                inbox=str(r["inbox"]),
                inbox_namespace=str(r["namespace"]),
                addressed_to=str(r.get("q_addressed_to") or brief.addressed_to),
                asked_at=iso_utc_ms(r.get("created_at")),
                deadline=iso_utc_ms(r.get("deadline")),
                answer=await answer_view(r, brief, versions),
            )
        )
    return out


async def _readable_of(org: str, namespaces: set[str]) -> set[str]:
    """Those of `namespaces` the caller reads, each checked once."""
    names = sorted(namespaces)
    allowed = await asyncio.gather(*(_reads(org, ns, "question_reads_unverified") for ns in names))
    return {ns for ns, ok in zip(names, allowed, strict=True) if ok}


async def _reads(org: str, ns: str, unverified: str) -> bool:
    """Whether the caller reads `ns`, a namespace whose rows add to an answer the caller
    gets either way. A grant that cannot be read answers no and is named in `degraded`
    (`identity: <unverified>`), since the answer may then be short."""
    reach = await authz.row_reach(org, ns, Role.VIEWER)
    if reach is None:
        degradations.partial("identity", unverified)
    return bool(reach)
