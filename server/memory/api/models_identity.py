"""The `identity` block every read that matches entity names answers: for each name the
caller asked that the namespace's identity widened to more stored names, or hides, the
cluster the read matched (`server.memory.app.identity`)."""

from __future__ import annotations

from datetime import datetime
from typing import Any, Literal

from pydantic import BaseModel, Field, SerializerFunctionWrapHandler, model_serializer


class IdentityDecisionRef(BaseModel):
    """The person decision that shaped an asked name."""

    decision_id: str
    # `same`: a person joined the name's cluster; `not_entity`: a person hides the name.
    decision: Literal["same", "not_entity"]
    # Who recorded it, case-folded.
    actor: str
    decided_at: datetime


class IdentityEntry(BaseModel):
    # The asked name, canonicalised as a write stores it.
    asked: str
    # The namespace of the cluster; set when the read covers more than one namespace.
    namespace: str | None = None
    # The name the cluster is shown under: the name a person's newest `same` kept, else
    # the head of its star with the highest summed graph degree; when that name is
    # hidden, the visible member of highest graph degree.
    display_name: str
    # The stored names the read matched for it, at most 10: the asked name first, then
    # the display name, then by graph degree (the co-occurrence count Loom keeps per
    # name), then the clusters of the asked name's other spellings. A name a person
    # joined to the cluster counts before any row holds it.
    members_used: list[str] = Field(default_factory=list)
    # How many stored names the read matched for it.
    members_total: int = 0
    # True when a person marked the asked name not an entity: the read matched nothing
    # for it. Memory rows that name it are still served by their text.
    hidden: bool = False
    # The person decision that shaped it: a `same` that joined its cluster, or the
    # `not_entity` that hides it; null when the join is automatic.
    decision: IdentityDecisionRef | None = None


class OmitsEmptyIdentity(BaseModel):
    """An answer whose `identity` field is left out of the wire when it holds no entry."""

    @model_serializer(mode="wrap")
    def _omit_empty_identity(self, handler: SerializerFunctionWrapHandler) -> dict[str, Any]:
        data: dict[str, Any] = handler(self)
        if not getattr(self, "identity", None):
            data.pop("identity", None)
        return data
