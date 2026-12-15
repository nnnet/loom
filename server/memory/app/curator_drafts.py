"""The draft step of an `assist` pass: an answer to a repeated question or to an open
missing-knowledge report, drafted from one shared document as a private candidate for
an administrator's review.

After the question walk, the step takes the questions the walk counted as `draftable`,
the reports first and then the gaps, most asked first, and goes on with each from where
the walk left it. The first step that ends a question gives it its code:

5. the material a call would be shown was shown before, and the question was decided
   on it: `unchanged`, and no call;
6. one call, answered with one JSON object of an answer, a value and the quotes the
   value rests on (`curator_prompts.parse_draft`); the value must not read as sensitive;
7. each quote stands in the passage it names and in the cited revision of the document
   (`check_citations`);
8. the gap may still be drafted from, or the report is still open
   (`report_questions.still_open`): one that is gone ends as `erasure`, one that is no
   longer open as `report_closed`;
9. `memory.set` would take the answer as a fact under the question's draft key: a dry
   run, which writes nothing;
10. one `pending` review candidate is written, where the question has none.

The material is passages of one revision of one document: those of the walk's first
passage. The candidate holds the answer and a pointer to the document, its revision and
where each quote stands, never a quote's text. A report's candidate names the report by
its id (`codes.report_source`) and holds none of its words. It is not a fact: no search and no
listing of memories serves it, only an administrator of the namespace lists it, and a
person makes it a fact by accepting its hash (`curator_draft_review`).

Before every call the step reads again that the pass has time left, the namespace's
mode, the org's model switch, the curator's share of the namespace's daily cost cap and
the number of drafted answers that wait for review. One that cannot be read sends
nothing. The step runs only while every replica keeps a draft from everyone but the
namespace's administrators (docs/architecture/curator.md).
"""

from __future__ import annotations

import asyncio
import hashlib
import json
import time
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import timedelta
from typing import Any

from fastapi import HTTPException

from server.core import lease_writes, leases, pg
from server.core.datetimes import UNIX_EPOCH, to_naive_utc
from server.core.errors import LoomServerError
from server.core.naming import is_reserved_name
from server.knowledge.api.models_citations import Citation, CitationRef
from server.knowledge.app import report_questions
from server.knowledge.app.citations import check_citations
from server.knowledge.domain import citation_pointer
from server.knowledge.domain.citations import compared_text
from server.llm import client as llm_client
from server.llm import customer
from server.llm.json_text import strip_code_fence
from server.memory.app import curator_draft_review, curator_opinions, definition_queue
from server.memory.app import curator_gates as gates
from server.memory.app import curator_questions as questions
from server.memory.app.definition_drafts import candidate_id
from server.memory.app.write import handle_memory_set
from server.memory.domain import curator as codes
from server.memory.domain.curator_prompts import (
    DRAFT_PROMPT_VERSION,
    DRAFT_SYSTEM,
    Draft,
    draft_user,
    parse_draft,
)
from server.memory.domain.definitions import CURATOR_DRAFT_KIND
from server.memory.domain.prompt_fence import new_nonce
from server.memory.domain.sensitivity import detect_sensitivity
from server.memory.store import learnings, pg_learnings
from server.memory.store.rows import next_version
from server.observability import capture_consent, cost_accumulator, genai
from server.settings.budgets import llm_max_tokens
from server.tasks.app import run
from server.tasks.domain.session_runs import PASS_AGENT, pass_run_id
from server.workers import pass_context
from server.workers.cost_event import emit_worker_cost_event_for

# What the step's calls are recorded under: the spend the cap share is read against.
OPERATION = gates.OPERATION

# The refusal codes of `memory.set` a dry run can meet, each with the question's code.
# Any other refusal of the write path is `write_refused`.
_REFUSALS = {
    "BLACKLISTED": codes.QUESTION_BLACKLISTED,
    "PRECONDITION_FAILED": codes.QUESTION_KEY_HOLDS_FACT,
}
# What ends the step and leaves the questions it did not reach as `draftable`.
_LEFT = "left"


@dataclass(frozen=True, slots=True)
class Material:
    """What one call is shown of a question: passages of one revision of one document."""

    # The document's address and the revision the passages were written as.
    key: str
    revision: int
    passages: tuple[Any, ...]


def material_of(passages: Sequence[Any]) -> Material | None:
    """The material a question is drafted from: the walk's first passage and those of
    the same revision of its document. None for no passage, and for a document that
    records no revision, which no quote can cite."""
    if not passages or not int(passages[0].revision or 0):
        return None
    first = passages[0]
    same = [p for p in passages if (p.source_uri, p.revision) == (first.source_uri, first.revision)]
    return Material(str(first.source_uri), int(first.revision), tuple(same))


def material_hash(source_id: str, material: Material) -> str:
    """What a pass row keeps of the material a question was decided on: 12 hex digits of
    a hash of the question's source id (its gap, or its report), the document, its
    revision, each passage and the prompt's version, keyed under a label of its own.
    Every viewer of the namespace reads the row, and it names neither the document nor
    a passage."""
    shown = [
        source_id,
        material.key,
        material.revision,
        [
            [
                int(p.chunk_idx),
                hashlib.sha256(str(p.content).encode("utf-8", "replace")).hexdigest(),
            ]
            for p in material.passages
        ],
        DRAFT_PROMPT_VERSION,
    ]
    return questions.keyed(b"curator-draft-material", json.dumps(shown))[:12]


async def _shown_before(org: str, namespace: str) -> dict[str, set[str]]:
    """By question hash, the material hashes the namespace's last
    `DRAFT_LOOKBACK_ROWS` passes decided the question on. The rows are read through the
    statement every read of a pass uses, so a hash planted under a pass-shaped id is
    never read. An entry of another shape reads as not there."""
    seen: dict[str, set[str]] = {}
    for row in await run.pass_rows(org, [namespace], 0, codes.DRAFT_LOOKBACK_ROWS):
        walked = run.pass_metadata(row).get("questions")
        shown = walked.get("shown") if isinstance(walked, Mapping) else None
        for question, material in shown.items() if isinstance(shown, Mapping) else ():
            if isinstance(question, str) and isinstance(material, str):
                seen.setdefault(question, set()).add(material)
    return seen


async def _ask(
    org: str,
    namespace: str,
    question: str,
    material: Material,
    capture: str,
    work: curator_opinions.ModelWork,
) -> str:
    """One call: the model's answer to `question` from the passages of `material`. The
    call is the namespace's: made for `(org, namespace, loom-curator, -, -)` and
    recorded under `OPERATION`, whether it answers or fails."""
    genai.set_identity(
        org=org,
        namespace=namespace,
        agent=PASS_AGENT,
        user_id="-",
        session_id="-",
        operation=OPERATION,
        capture_level=capture,
    )
    texts = [str(p.content) for p in material.passages]
    started = time.monotonic()
    spend = cost_accumulator.begin_op()
    work.llm_calls += 1
    try:
        with genai.llm_stage("curator_answer"), customer.for_org(org, namespace=namespace):
            out = await asyncio.wait_for(
                llm_client.get_llm_client().complete(
                    DRAFT_SYSTEM,
                    draft_user(question, texts, new_nonce(question, *texts)),
                    max_tokens=llm_max_tokens("curator_answer"),
                    response_format={"type": "json_object"},
                ),
                timeout=codes.DRAFT_CALL_SECONDS,
            )
    finally:
        work.spend_usd += spend.cost_usd
        emit_worker_cost_event_for(
            org=org, namespace=namespace, operation=OPERATION, started=started, agent=PASS_AGENT
        )
    return strip_code_fence(getattr(out, "text", "") or "")


async def found_quotes(
    org: str, namespace: str, material: Material, draft: Draft
) -> tuple[list[Citation], list[Any]] | None:
    """The draft's quotes as citations of the material's revision, with the check's
    answer to each, when every quote stands in the passage it names and in the cited
    revision of the document; None when one does not."""
    for number, words in draft.quotes:
        if compared_text(words) not in compared_text(str(material.passages[number - 1].content)):
            return None
    ref = CitationRef(kind="document", key=material.key, version=material.revision)
    citations = [Citation(ref=ref, quote=words) for _, words in draft.quotes]
    answer = await check_citations(org, namespace, citations)
    if any(a.verdict != "found" for a in answer.citations):
        return None
    return citations, list(answer.citations)


async def _cited(
    org: str, namespace: str, material: Material, draft: Draft, run_id: str
) -> dict[str, Any] | None:
    """Step 7: the pointer a candidate stores when every quote is found
    (`found_quotes`); None when one is not. The pointer is the reference a fact keeps
    of the document (`citation_pointer.build`: where each quote stands, the hash of the
    text it stands in and the document row's hash) with the pass that drafted it, and
    holds no quote's text."""
    found = await found_quotes(org, namespace, material, draft)
    if found is None:
        return None
    citations, answers = found
    # One revision of one document is cited, so the citations make one reference.
    (kept,) = citation_pointer.build(citations, answers, [namespace] * len(citations))
    return {**kept, "run_id": run_id}


def candidate(
    org: str,
    namespace: str,
    question: questions.Question,
    value: str,
    pointer: dict[str, Any],
    started_s: int,
) -> dict[str, Any]:
    """The review candidate of a drafted answer to `question`, as the queue stores it.
    Its id is derived from the question's source id, so one question has one candidate,
    and no column holds a word of the question. `proposed_at` is the start of the pass:
    an erasure unfinished at any time since then refuses the write and, later, the
    promotion (`definition_queue.writing`)."""
    return {
        "candidate_id": candidate_id(org, namespace, CURATOR_DRAFT_KIND, question.source_id),
        "org": org,
        "namespace": namespace,
        "memory_key": question.key,
        "memory_type": "semantic",
        "proposed_value": json.dumps(value),
        "supporter_count": 0,
        "confidence_avg": 0.0,
        "supporters": [],
        "rationale": codes.DRAFT_RATIONALE,
        "source_kind": CURATOR_DRAFT_KIND,
        "source_resource_id": question.source_id,
        "agent": PASS_AGENT,
        "evidence": json.dumps(pointer),
        "status": "pending",
        "proposed_at": to_naive_utc(UNIX_EPOCH + timedelta(seconds=started_s)),
        "decided_at": None,
        "decided_by": "",
        "decision_reason": "",
        "version": next_version(),
    }


async def _refused(org: str, namespace: str, row: dict[str, Any]) -> str:
    """Step 9: the code of what keeps `memory.set` from taking the candidate's answer
    as a fact, '' when it would take it. The write is the one a promotion sends, as a
    dry run: it writes nothing. Its embedding is a call made for the org, recorded as
    the namespace's spend."""
    write = curator_draft_review.fact(org, namespace, row)
    started = time.monotonic()
    cost_accumulator.begin_op()
    try:
        with customer.for_org(org, namespace=namespace):
            answer = await handle_memory_set(write.model_copy(update={"dry_run": True}))
    except customer.HOLDS:
        raise
    except HTTPException as e:
        if e.status_code >= 500:
            raise
        code = e.detail.get("code") if isinstance(e.detail, dict) else ""
        return _REFUSALS.get(str(code), codes.QUESTION_WRITE_REFUSED)
    except LoomServerError as e:
        if e.status_code >= 500:
            raise
        return _REFUSALS.get(e.code, codes.QUESTION_WRITE_REFUSED)
    finally:
        emit_worker_cost_event_for(
            org=org, namespace=namespace, operation=OPERATION, started=started, agent=PASS_AGENT
        )
    if answer.conflict_verdict in ("merge", "duplicate"):
        return codes.QUESTION_DUPLICATE_OF_FACT
    if answer.conflict_verdict == "rejected":
        return codes.QUESTION_PINNED_CONFLICT
    # No check ran: the write path reads the answer as `high` and would embed no row.
    return "" if answer.conflict_verdict else codes.QUESTION_SENSITIVE_VALUE


async def write(row: dict[str, Any], began: float) -> str:
    """Step 10: write the candidate `row` where its question has none, and answer
    `drafted`; `already_drafted` when it has one, in any status. The read and the
    insert hold the candidate's review claim, so two writers of one question leave one
    row. A claim or a writer fence still busy after a short wait inside the time bound
    of the pass that began at `began` answers `store_busy`. Raises
    `definition_queue.EvidenceErased` when an erasure may have reached the namespace
    since the pass started.

    Under the Postgres authority the insert's key conflict is the claim: a row already
    there answers `already_drafted`, and the org's definition lock waited for past
    `pg_commit_lock_timeout_ms` answers `store_busy`."""
    if pg.enabled():
        try:
            drafted = await definition_queue.insert_first(row)
        except pg_learnings.LearningsBusy:
            return codes.QUESTION_STORE_BUSY
        return codes.QUESTION_DRAFTED if drafted else codes.QUESTION_ALREADY_DRAFTED
    org, namespace, cid = str(row["org"]), str(row["namespace"]), str(row["candidate_id"])
    left = codes.PASS_SECONDS - (time.monotonic() - began)
    wait_s = max(0.0, min(codes.DRAFT_FENCE_WAIT_SECONDS, left))
    claim = f"definition.review/{org}/{namespace}/{cid}"
    async with leases.holding(claim, ttl_s=30, wait_s=wait_s) as held:
        if not held:
            return codes.QUESTION_STORE_BUSY
        if await learnings.find_candidate(org, namespace, cid) is not None:
            return codes.QUESTION_ALREADY_DRAFTED
        try:
            await definition_queue.persist(row, wait_s=wait_s)
        except lease_writes.FenceUnavailableError:
            return codes.QUESTION_STORE_BUSY
    return codes.QUESTION_DRAFTED


@dataclass(frozen=True, slots=True)
class _Pass:
    """The pass a question is drafted in."""

    org: str
    namespace: str
    # Its monotonic start, its start in epoch seconds and its capture level.
    began: float
    started_s: int
    capture: str
    # When the gap build its questions come from was written, in epoch seconds.
    built_s: int
    # Whether the walk counted marked askers alone (`questions.Walk.marked_only`).
    marked_only: bool


# The code of a report that is no longer open, by what `still_open` answers of it.
_REPORT_ENDED = {
    report_questions.GONE: codes.QUESTION_ERASURE,
    report_questions.CLOSED: codes.QUESTION_REPORT_CLOSED,
}


async def _still_asked(at: _Pass, question: questions.Question) -> str:
    """Step 8: '' for a question a draft may still rest on, else its code. An erasure
    may have reached a gap's questions, or the gap lost its askers, counted as the walk
    counted them. A report is read again: it may be gone, or no longer open. A report
    read that fails raises, and the question ends as `store_busy`."""
    if question.gap is not None:
        return await questions.eligibility(
            at.org, at.namespace, question.gap, at.built_s, marked_only=at.marked_only
        )
    state = await report_questions.still_open(at.org, at.namespace, question.report_id)
    return _REPORT_ENDED.get(state, "")


async def _checked(
    at: _Pass, question: questions.Question, material: Material, draft: Draft
) -> str:
    """Steps 7 to 10 for a draft in the required form: the code the question ends
    with."""
    pointer = await _cited(at.org, at.namespace, material, draft, pass_run_id(at.started_s))
    if pointer is None:
        return codes.QUESTION_QUOTE_NOT_FOUND
    code = await _still_asked(at, question)
    if code:
        return code
    row = candidate(at.org, at.namespace, question, draft.value, pointer, at.started_s)
    return await _refused(at.org, at.namespace, row) or await write(row, at.began)


async def _drafted(
    at: _Pass,
    question: questions.Question,
    material: Material,
    work: curator_opinions.ModelWork,
) -> str:
    """Steps 6 to 10 for one question: the code it ends with. A failed call, a call out
    of time and a store that does not answer end the question for this pass only. A
    hold on the org's model calls and an erasure are raised to the step."""
    try:
        text = await _ask(at.org, at.namespace, question.text, material, at.capture, work)
    except customer.HOLDS:
        raise
    except TimeoutError as e:
        pass_context.note_failure(e, "timeout")
        return codes.QUESTION_TIMEOUT
    except Exception as e:  # noqa: BLE001 — one question's failed call must not fail the pass
        pass_context.note_failure(e, "model_error")
        return codes.QUESTION_MODEL_ERROR
    draft = parse_draft(text, len(material.passages))
    if isinstance(draft, str):
        return draft
    if detect_sensitivity(draft.value):
        return codes.QUESTION_SENSITIVE_VALUE
    try:
        return await _checked(at, question, material, draft)
    except customer.HOLDS:
        raise
    except definition_queue.EvidenceErased:
        raise
    except Exception as e:  # noqa: BLE001 — one question's failed check must not fail the pass
        pass_context.note_failure(e, "draft")
        return codes.QUESTION_STORE_BUSY


async def _gate(at: _Pass, work: curator_opinions.ModelWork) -> str:
    """Whether the next call may start, read before every call: '' when it may, else
    the code the questions not reached take, or `_LEFT` when they stay `draftable`.
    What stops the model work is left on `work`, as the model step leaves it."""
    pass_context.check_stop()
    if time.monotonic() - at.began >= codes.DRAFT_START_SECONDS:
        return codes.QUESTION_TIME_BOUND
    if not await curator_opinions.gate(at.org, at.namespace, work):
        return codes.QUESTION_OVER_CAP if work.code == codes.MODEL_OVER_CAP else _LEFT
    if not await gates.under_draft_cap(at.org, at.namespace):
        return codes.QUESTION_DRAFT_CAP
    return ""


async def _ready(org: str, namespace: str, work: curator_opinions.ModelWork) -> bool:
    """Whether the step may run at all: the model step was not stopped by a gate, the
    namespace is one a model may be sent content of, the deployment has a provider and
    every replica keeps a draft private. One that cannot be read is not met."""
    if work.code not in (codes.MODEL_OK, codes.MODEL_NOT_CALLED) or work.mode_changed:
        return False
    if is_reserved_name(namespace) or not await gates.provider():
        return False
    return await curator_draft_review.fleet_ready()


async def run_step(
    org: str,
    namespace: str,
    began: float,
    started_s: int,
    walked: questions.Walk,
    work: curator_opinions.ModelWork,
) -> None:
    """The draft step of the pass that began at `began` (monotonic) and `started_s`
    (epoch seconds): take up the questions `walked` counted as `draftable`, in the
    walk's order, with at most `DRAFT_CALLS_A_PASS` calls, and leave on `walked` the code each
    ended with and on `work` the calls made. A question not taken up stays
    `draftable`. No call is made before every replica keeps a draft private, or while
    `DRAFT_OPEN_MAX` drafted answers wait for review."""
    if not walked.draftable or not await _ready(org, namespace, work):
        return
    todo = walked.draftable
    if not await gates.under_draft_cap(org, namespace):
        for question, _ in todo:
            walked.record(question.hash, codes.QUESTION_DRAFT_CAP)
        return
    seen = await _shown_before(org, namespace)
    capture = await capture_consent.resolve_or_off(org, namespace)
    at = _Pass(org, namespace, began, started_s, capture, walked.built_s, walked.marked_only)
    calls = 0
    for n, (question, passages) in enumerate(todo):
        material = material_of(passages)
        if material is None:
            walked.record(question.hash, codes.QUESTION_NO_EVIDENCE)
            continue
        shown = material_hash(question.source_id, material)
        if shown in seen.get(question.hash, ()):
            walked.record(question.hash, codes.QUESTION_UNCHANGED, shown)
            continue
        if calls >= codes.DRAFT_CALLS_A_PASS:
            continue
        stopped = await _gate(at, work)
        if stopped:
            for later, _ in todo[n:] if stopped != _LEFT else ():
                walked.record(later.hash, stopped)
            break
        calls += 1
        try:
            code = await _drafted(at, question, material, work)
        except customer.HOLDS:
            # Switched off, or no longer read, since the gate read the switch.
            work.code = codes.MODEL_OFF
            break
        except definition_queue.EvidenceErased:
            # An erasure reached the namespace during the pass: no more is drafted in it.
            walked.record(question.hash, codes.QUESTION_ERASURE)
            break
        walked.record(question.hash, code, shown if code in codes.DRAFT_DECIDED else "")
    if work.code == codes.MODEL_NOT_CALLED and work.llm_calls:
        work.code = codes.MODEL_OK
