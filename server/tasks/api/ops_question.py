"""The `question.*` operation declarations; their wire models are in `models_question`.

Dismissing a question is `task.cancel`; listing and counting them are `task.list` and
`task.counts` (`for_me`, `question_namespaces`).
"""

from __future__ import annotations

from server.operations.base import Operation, Role
from server.tasks.api.models_question import (
    QuestionAnswerInput,
    QuestionAnswerOutput,
    QuestionAskInput,
    QuestionAskOutput,
)
from server.tasks.app.questions import handle_question_answer, handle_question_ask

question_ask = Operation(
    name="question.ask",
    maturity="experimental",
    input_model=QuestionAskInput,
    output_model=QuestionAskOutput,
    handler=handle_question_ask,
    # A repeated ask returns the question its key posted first. No replay cache: a poll
    # repeats the same body and must read the question as it is now.
    idempotent=True,
    replays=False,
    required_role=Role.WRITER,
)

question_answer = Operation(
    name="question.answer",
    maturity="experimental",
    input_model=QuestionAnswerInput,
    output_model=QuestionAnswerOutput,
    handler=handle_question_answer,
    idempotent=False,
    required_role=Role.WRITER,
    audit=True,
    # Filed under the inbox's owner namespace, where the decision is written.
    audit_namespace=lambda _i, out: out.answer.decision_namespace if out is not None else "",
)

OPERATIONS = [question_ask, question_answer]
