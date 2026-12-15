"""The provenance a decision write stores: how its answer reached Loom and whom it was
for, decided by the server from the transport, the consumer and the run's person.

`answered_via` is declared provenance, never authorization: a body may claim
`in_session` only for a run of its own person, and the MCP transport and the
`loom-cli-agent` consumer override whatever the body says.
"""

from __future__ import annotations

from server.core.naming import named
from server.memory.app.provenance import label_actor, writer_actor
from server.memory.domain.decision_provenance import DecisionProvenance
from server.memory.domain.trust import HUMAN_PREFIX
from server.observability import invocation
from server.observability.consumer import (
    CLI_AGENT_CONSUMER,
    CLI_CONSUMER,
    UI_CONSUMER,
    current_consumer,
)
from server.observability.run_context import current_ledger_run
from server.tasks.app.run_resolve import run_person

# The value a body sends for a question its person answered in the session.
IN_SESSION = "in_session"
# The request field the provenance comes from, named in `ignored_args` when not stored.
FIELD = "answered_via"


def transport_override() -> str:
    """'mcp' on the MCP transport, 'agent_http' for a call whose consumer is
    `loom-cli-agent`, else ''."""
    if invocation.call_transport() == "mcp":
        return "mcp"
    return "agent_http" if current_consumer() == CLI_AGENT_CONSUMER else ""


def answer_via() -> str:
    """How a `question.answer` call reached Loom. Signals that disagree resolve toward the
    value that settles no later question: `mcp`, then `agent_http` (the agent CLI consumer,
    or an HTTP call that names its run), then `dashboard`, `cli` and plain `http`."""
    if invocation.call_transport() == "mcp":
        return "mcp"
    consumer = current_consumer()
    if consumer == CLI_AGENT_CONSUMER or current_ledger_run():
        return "agent_http"
    if consumer == UI_CONSUMER:
        return "dashboard"
    return "cli" if consumer == CLI_CONSUMER else "http"


async def record_provenance(
    org: str, namespace: str, run_id: str, body: str
) -> tuple[DecisionProvenance, list[str]]:
    """`decision.record`'s provenance and the request fields it did not apply. `body` is
    stored only as `in_session`, and only when `run_id` names a run in `namespace` whose
    person (`run_person`) is the caller as `label_actor` stamps it: then the decision is
    for that person, who made it. A run with no live-state row, another principal's run,
    a service's run and a caller with no sign-in vouch for no one."""
    forced = transport_override()
    if forced:
        return DecisionProvenance(answered_via=forced), ([FIELD] if body and body != forced else [])
    if body != IN_SESSION:
        return DecisionProvenance(), ([FIELD] if body else [])
    rid = named(run_id)
    person = await run_person(org, namespace, rid) if rid else ""
    if not person.startswith(HUMAN_PREFIX) or person != label_actor():
        return DecisionProvenance(), [FIELD]
    return DecisionProvenance(IN_SESSION, addressed_to=person, decision_maker=writer_actor()), []
