"""Operations over the wire models in `server.memory.api.models_decision`."""

from __future__ import annotations

from server.memory.api.models_decision import (
    DecisionChainInput,
    DecisionChainOutput,
    DecisionOutcomeInput,
    DecisionOutcomeOutput,
    DecisionPrecedentsInput,
    DecisionPrecedentsOutput,
    DecisionRecordInput,
    DecisionRecordOutput,
)
from server.memory.api.models_pr_block import DecisionPrBlockInput, DecisionPrBlockOutput
from server.memory.app.decision import (
    handle_decision_chain,
    handle_decision_outcome,
    handle_decision_precedents,
    handle_decision_record,
)
from server.memory.app.pr_block import handle_decision_pr_block
from server.operations.base import Operation, Role

decision_record = Operation(
    name="decision.record",
    maturity="experimental",
    input_model=DecisionRecordInput,
    output_model=DecisionRecordOutput,
    handler=handle_decision_record,
    # Same category+scenario → supersedes; the record plane is versioned.
    idempotent=True,
    required_role=Role.WRITER,
    audit=True,
    # A coding plugin records a decision its person made in the session, as memory.set is
    # dual-use: deployment session protection admits the call.
    session_content=True,
)

decision_precedents = Operation(
    name="decision.precedents",
    maturity="experimental",
    input_model=DecisionPrecedentsInput,
    output_model=DecisionPrecedentsOutput,
    handler=handle_decision_precedents,
    idempotent=True,
    required_role=Role.VIEWER,
    audit=False,
)

decision_chain = Operation(
    name="decision.chain",
    maturity="experimental",
    input_model=DecisionChainInput,
    output_model=DecisionChainOutput,
    handler=handle_decision_chain,
    idempotent=True,
    required_role=Role.VIEWER,
    audit=False,
)

decision_outcome = Operation(
    name="decision.outcome",
    maturity="experimental",
    input_model=DecisionOutcomeInput,
    output_model=DecisionOutcomeOutput,
    handler=handle_decision_outcome,
    idempotent=False,
    required_role=Role.WRITER,
    audit=True,
)

decision_pr_block = Operation(
    name="decision.pr_block",
    maturity="experimental",
    input_model=DecisionPrBlockInput,
    output_model=DecisionPrBlockOutput,
    handler=handle_decision_pr_block,
    # Equal inputs and decision versions answer the same block, byte for byte.
    idempotent=True,
    required_role=Role.VIEWER,
    # A read: nothing is stored, and the logs hold counts and ids, never body text.
    audit=False,
)

OPERATIONS: list[Operation] = [
    decision_record,
    decision_precedents,
    decision_chain,
    decision_outcome,
    decision_pr_block,
]
