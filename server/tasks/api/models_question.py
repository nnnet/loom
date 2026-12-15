"""The question plane — `question.ask` and `question.answer`.

An agent asks a person a typed question: the question, two to six options each with why,
and the option it recommends. The question waits as a task of kind `question` in a
`questions-` inbox; a person's answer is recorded as a decision in the inbox's owner
namespace, and an earlier decision a person made on the same question settles a new one
without asking. Dismissing a question is `task.cancel`.
"""

from __future__ import annotations

from datetime import datetime
from typing import Annotated, Literal

from pydantic import BaseModel, Field

from server.operations.base import MCP_HIDDEN
from server.tasks.api.models_task import MAX_WAIT_SECONDS, _Caller
from server.tasks.domain.questions import QuestionStatus


class QuestionOption(BaseModel):
    # The option's id, which an answer names: letters, digits, `.`, `_` and `-`; `other`
    # and `recommended` are reserved.
    id: str = Field(min_length=1, max_length=40, pattern=r"^[A-Za-z0-9._-]+$")
    # What the person reads for this option.
    label: str = Field(min_length=1, max_length=120)
    # Why someone would choose it: its cost or consequence.
    why: str = Field(default="", max_length=300)


class QuestionLinks(BaseModel):
    # Repository paths the question is about; the decision an answer records names them.
    files: list[Annotated[str, Field(min_length=1, max_length=512)]] = Field(
        default_factory=list, max_length=20
    )
    # The pull request the question is about; 0 for none.
    pr_number: int = Field(default=0, ge=0, le=2_147_483_647)
    # Pages the person may read first, http or https.
    urls: list[Annotated[str, Field(max_length=500, pattern=r"^https?://\S+$")]] = Field(
        default_factory=list, max_length=5
    )


class QuestionAskInput(_Caller):
    """Ask, or with `question_id` read a question asked before and wait for its answer."""

    # The asking run; '' takes the run the X-Loom-Run-Id header claims in this namespace.
    run_id: str = Field(default="", max_length=128)
    # The question, required when asking; credentials in it are masked.
    question: str = Field(default="", max_length=1000)
    # What the person needs to know to answer.
    context: str = Field(default="", max_length=2000)
    # Two to six options, each with an id unique in the question.
    options: list[QuestionOption] = Field(default_factory=list, max_length=6)
    # The id of the option you recommend; required when asking.
    recommended: str = Field(default="", max_length=40)
    # Why you recommend it; an answer that takes it records this reason.
    recommended_reason: str = Field(default="", max_length=500)
    # Files, a pull request and pages the question is about.
    links: QuestionLinks = Field(default_factory=QuestionLinks)
    # Asking: the inbox to ask in, a name starting with `questions-`; '' asks in the run
    # namespace's default inbox. Polling: the answer's `inbox`, where the question is read.
    to: str = Field(default="", max_length=128)
    # When an open question reads `expired`; it stays open and can still be answered.
    deadline: datetime | None = Field(default=None, json_schema_extra=MCP_HIDDEN)
    # True asks even when an earlier decision would settle the question.
    force: bool = False
    # A question asked before: read it, and with `wait_seconds` wait for its answer.
    question_id: str = Field(default="", max_length=36)
    # Your key for this question; the same key returns the question it asked first. ''
    # derives one from the run, the question and the option ids.
    idempotency_key: str = Field(default="", max_length=128, json_schema_extra=MCP_HIDDEN)
    # Seconds to wait for an answer while the question is open, up to 30; 0 returns at once.
    wait_seconds: int = Field(default=0, ge=0, le=MAX_WAIT_SECONDS)


class QuestionPrecedent(BaseModel):
    # The decision's key.
    memory_key: str
    # The namespace the decision was found in.
    namespace: str
    # The question the decision answered.
    scenario: str = ""
    # What was decided.
    outcome: str = ""
    # How like this question it is, 0 to 1.
    similarity: float = 0.0
    # Who decided.
    decision_maker: str = ""
    # How the answer reached Loom.
    answered_via: str = ""
    # Whom the question was for; '' for anyone.
    addressed_to: str = ""
    # When it was decided, ISO UTC.
    made_at: str = ""


class QuestionAnswer(BaseModel):
    """An answer as it is served: the choice from the question's task, the rest read from
    the decision record version the answer wrote."""

    # The option id chosen, or `other`.
    choice: str = ""
    # The chosen option's label; for `other` and a settled question, the decision's outcome.
    label: str = ""
    # The answer's own words, for `other`.
    text: str = ""
    # The answerer's note.
    note: str = ""
    # Who answered; for a settled question, who made the decision that settled it.
    answered_by: str = ""
    # How the answer reached Loom: dashboard, cli, in_session, mcp, agent_http or http.
    answered_via: str = ""
    # When the answer was recorded.
    answered_at: datetime | None = None
    # The decision the answer is.
    decision_key: str = ""
    # The decision's namespace: the question inbox's owner.
    decision_namespace: str = ""
    # The decision record version this answer reads (memory.record_history takes it).
    decision_record_id: str = ""


class QuestionAskOutput(BaseModel):
    # The question's id: poll with it.
    question_id: str
    # The inbox the question waits in; send it as `to` when you poll.
    inbox: str = ""
    # The asking run.
    run_id: str
    # The person the question is for (the run's person); '' for anyone who answers there.
    addressed_to: str = ""
    # open, expired (the deadline passed; still open), answered, settled_by_precedent or
    # dismissed.
    status: QuestionStatus
    # Up to three earlier decisions like this question, most similar first.
    precedents: list[QuestionPrecedent] = Field(default_factory=list)
    # The answer, once answered or settled.
    answer: QuestionAnswer | None = None
    # True when the asking run is no longer active.
    run_ended: bool = False
    # What to do next.
    next: str = ""
    # Milliseconds the call waited for an answer.
    waited_ms: int = 0
    # Polling: the asking fields this call sent and did not use.
    ignored_args: list[str] = Field(default_factory=list)


class QuestionAnswerInput(_Caller):
    """Answer a question as a writer of the namespace its inbox belongs to; send that
    namespace as `namespace`."""

    # The question to answer.
    question_id: str = Field(min_length=1, max_length=36)
    # An option id, `recommended`, or `other` with `text`.
    choice: str = Field(min_length=1, max_length=40)
    # The answer in your own words; required with `other`, unused with an option.
    text: str = Field(default="", max_length=1000)
    # Why you chose it; recorded as the decision's reasoning.
    note: str = Field(default="", max_length=2000)


class QuestionAnswerOutput(BaseModel):
    # The question answered.
    question_id: str
    # Always `answered`: an answer to a closed question is refused.
    status: Literal["answered"]
    # The answer as recorded.
    answer: QuestionAnswer
    # What happens next.
    next: str = ""
    # `text` sent with an option other than `other`: not recorded.
    ignored_args: list[str] = Field(default_factory=list)


class QuestionSummary(BaseModel):
    """One question a run asked, as `run.get` lists it."""

    # The question's id; question.ask polls it.
    question_id: str
    # The question, cut to 200 characters.
    title: str
    # open, expired (the deadline passed; still open), answered, settled_by_precedent or
    # dismissed.
    status: QuestionStatus
    # The inbox it waits in.
    inbox: str
    # That inbox's owner namespace, where an answer is written.
    inbox_namespace: str
    # The person the question is for; '' for anyone.
    addressed_to: str = ""
    # When it was asked, ISO UTC.
    asked_at: str
    # When it reads expired, ISO UTC; '' for no deadline.
    deadline: str = ""
    # Set when answered or settled by a precedent.
    answer: QuestionAnswer | None = None
