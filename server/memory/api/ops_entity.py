"""Operations over the wire models in `server.memory.api.models_entity`."""

from __future__ import annotations

from server.memory.api.models_entity import (
    EntityDecideInput,
    EntityDecideOutput,
    EntityHistoryInput,
    EntityHistoryOutput,
)
from server.memory.app.entity_decide import handle_entity_decide
from server.memory.app.entity_history import handle_entity_history
from server.operations.base import Operation, Role

entity_decide = Operation(
    name="entity.decide",
    maturity="experimental",
    input_model=EntityDecideInput,
    output_model=EntityDecideOutput,
    handler=handle_entity_decide,
    # A decision's id is deterministic: a repeat of one in force, and a revoke of a
    # revoked one, write nothing.
    idempotent=True,
    required_role=Role.ADMIN,
    # The handler writes the op's one audit row, strictly and before the decision. The
    # transport's row is written after the handler and is fail-open.
    audit=False,
    refused_instead=(
        "A namespace admin decides identity in the dashboard (Graph view, select the name, "
        "then Identity; or Settings → Structure → Entity identity)."
    ),
)

entity_history = Operation(
    name="entity.history",
    maturity="experimental",
    input_model=EntityHistoryInput,
    output_model=EntityHistoryOutput,
    handler=handle_entity_history,
    idempotent=True,
    required_role=Role.VIEWER,
    audit=False,
)

OPERATIONS: list[Operation] = [entity_decide, entity_history]
