"""Which run a call acts on: the run its `run_id` names, else the run the request's
`X-Loom-Run-Id` header claims, in the call's namespace.

A run id is an address: a run that is absent, outside the caller's read scope, or one of
the server's own (an MCP session's, a curator's) answers as missing, with one message,
so an answer never confirms that a run the caller cannot reach exists. The header is a
claim, not an address: `resolve_run` takes it only for an active run of the caller's
namespace, and any other claimed run answers `RUN_REQUIRED`. `claimed_active_run` holds
only for the caller's own active run, and is False for any other.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import NoReturn

from server.code.app.call_identity import own_actor_spellings
from server.core.ch import get_client, sequential_reads
from server.core.errors import NotFoundError, RunRequiredError
from server.observability.run_context import claimed_run, clean_run_id
from server.tasks.app.run import _run_in_scope
from server.tasks.domain.session_runs import is_reserved_run_id
from server.tasks.store import run_state as state_store
from server.tasks.store import runs as runs_store
from server.tasks.store.rows import RunLedgerRow

# The answer for a named run the caller cannot reach, whatever the reason.
NO_RUN = "No run you can read has this id"
# The answer for a call that names no run and claims none it can act on.
PASS_RUN_ID = "pass run_id"


@dataclass(frozen=True, slots=True)
class ResolvedRun:
    namespace: str
    run_id: str
    # The run's `agent_runs` row, read with sequential consistency.
    row: RunLedgerRow
    # True when the run came from the X-Loom-Run-Id header.
    claimed: bool


def refuse_reserved(run_id: str) -> None:
    """NotFoundError for an id the server reserves (an MCP session's run, a curator's),
    which no caller addresses: the refusal reads nothing."""
    if is_reserved_run_id(run_id):
        raise NotFoundError(NO_RUN, run_id=run_id)


def requested_run_id(explicit: str) -> str:
    """The run a call names: its cleaned `run_id`, else the header's claim ('' for
    none). A handler that reads beside `resolve_run` reads with this id."""
    return clean_run_id(explicit) or claimed_run()


def _missing_or_required(claimed: bool, run_id: str) -> NoReturn:
    if claimed:
        raise RunRequiredError(PASS_RUN_ID)
    raise NotFoundError(NO_RUN, run_id=run_id)


async def resolve_run(org: str, namespace: str, explicit: str) -> ResolvedRun:
    """The run `explicit` (cleaned) names in `namespace`, which the transport gated, else
    the one the header claims, with its `agent_runs` row read with sequential
    consistency. A named run the caller cannot reach is NotFoundError; no run named and
    none claimed, or a claimed run that is not an active one the caller reaches, is
    RunRequiredError. A reserved id is refused before any read."""
    claimed = not clean_run_id(explicit)
    run_id = requested_run_id(explicit)
    if not run_id:
        raise RunRequiredError(PASS_RUN_ID)
    if is_reserved_run_id(run_id):
        _missing_or_required(claimed, run_id)
    # Sequential: a run begun a moment ago, on another replica, is found.
    with sequential_reads():
        row = await runs_store.fetch_run(get_client(), org, namespace, run_id)
    if row is None or not _run_in_scope(row):
        _missing_or_required(claimed, run_id)
    if claimed and row.get("status") != "active":
        raise RunRequiredError(PASS_RUN_ID)
    return ResolvedRun(namespace, run_id, row, claimed)


async def run_person(org: str, namespace: str, run_id: str) -> str:
    """The principal of the run `run_id` names in `namespace`: the `actor` its live-state
    row holds (folded, as `label_actor` stamps it), '' for a run with no such row, which
    vouches for no one. Read with sequential consistency, so a run begun a moment ago on
    another replica is found."""
    if is_reserved_run_id(run_id):
        return ""
    with sequential_reads():
        row = await state_store.fetch_state(get_client(), org, namespace, run_id)
    return str(row.get("actor") or "") if row else ""


async def claimed_active_run(org: str, namespace: str, run_id: str) -> bool:
    """Whether `run_id` names an active run of the caller in `namespace`: its live-state
    row says `active` and its actor is one of the caller's spellings. Read with sequential
    consistency, so a run begun a moment ago on another replica is found. A reserved id
    is never one."""
    if not run_id or is_reserved_run_id(run_id):
        return False
    with sequential_reads():
        row = await state_store.fetch_state(get_client(), org, namespace, run_id)
    if row is None or str(row.get("status") or "") != "active":
        return False
    return str(row.get("actor") or "") in await own_actor_spellings(org)
