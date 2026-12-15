"""MCP transport: each web process's cache of the one implicit run per token and
`Mcp-Session-Id`, which the ledger owns (docs/features/runs.md tells the whole story)."""

from __future__ import annotations

import asyncio
import logging
import math
import time
from dataclasses import dataclass
from datetime import datetime
from typing import Any

from server.core.background import TaskSet
from server.core.ch import quota_key_var, set_query_tag, set_quota_key
from server.core.naming import present
from server.core.ttl_cache import TtlCache
from server.tasks.domain.session_runs import ledger_subject, session_run_id

log = logging.getLogger(__name__)

# Cached runs per process (the session→agent cache's cap); past it the least
# recently used is forgotten.
SESSION_RUN_CAP = 4096
# A cached run is checked with the ledger at most this often, and a failed first
# begin tried again.
CHECK_INTERVAL_S = 60.0

# Ops that never take the session run: the ledger's own verbs (an explicit
# `run.begin` must mint its own id; a `run.complete` without an id must not
# close the session's run by accident), the code plane (its identity is
# the deployment's, resolved in the handler) and questions (a question is asked
# on the run the call names or claims, never on the session's own).
_NEVER_STAMPED_PREFIXES = ("run.", "code.", "question.")
# Ops whose `run_id` is part of the row's SCOPE, not its
# provenance. A working-memory block written with the session's run lands at
# run scope, where no other connection, the primer, or a later `replace`
# addressed without it ever reads it. They stay labelled on the ledger.
_RUN_SCOPED_PREFIXES = ("working_memory.",)
# The same, by op name: a conversation thread's `run_id` is its binding, so an
# update that names none keeps it; a brief save's `run_id` names the run whose change
# summary the save fills, which the session's run is not, so a save that names none
# fills none.
_RUN_SCOPED_OPS = frozenset({"conversation.update", "session.brief_save"})
# Ops whose handler reads the `run_id` it is given in the call's own namespace and refuses
# one that namespace does not hold. The session's run is filed in the session's default
# namespace, so such an op takes it only in a call addressed there (`addressed_home`),
# and only once the run's row is written (`row_written`). They stay labelled on the ledger.
_RUN_READ_OPS = frozenset({"knowledge.reports.submit"})
# Reads the session run labels although their input carries no `run_id`: every op of
# that kind that writes a read receipt. A receipt is filed under the label of its request
# and cannot take one later, so one written without it joins no run. An assistant call of
# `knowledge.search` is filed under its answer instead.
_LABELLED_READS = frozenset(
    {
        "search.query",
        "knowledge.search",
        "knowledge.get",
        "memory.get_by_id",
        "procedure.match",
        "memory.for_file",
        "skill.get",
    }
)


@dataclass(frozen=True)
class Caller:
    """Whose session it is: the token's subject, which binds the run id, and the
    user and session the call acts as, which the run row is filed under; "-"
    for each with no auth."""

    subject: str = "-"
    user_id: str = "-"
    session_id: str = "-"

    @classmethod
    def of_call(cls, auth: Any, op: Any, arguments: dict[str, Any]) -> Caller | None:
        """The caller the read scope gate's scope resolves to (`gates.read_scope`), so
        the run row stays inside that scope; None when the gate resolves none. The gate
        reads the op's input, so a key the input does not declare is not read here
        either: it never changes who the caller is."""
        from server.core.errors import AuthInsufficientError, IdentityIncompleteError
        from server.identity.domain.read_scope import resolve_read_filters

        declared = op.input_model.model_fields
        named = {k: v for k, v in arguments.items() if k in declared}
        try:
            scope = resolve_read_filters(
                requested=named.get("read_scope"),
                user_id=named.get("user_id"),
                session_id=named.get("session_id"),
                auth=auth,
            )
        except (AuthInsufficientError, IdentityIncompleteError):
            return None
        return cls(
            subject=subject_of(auth),
            user_id=(scope.user_id if scope.narrowed else None) or "-",
            session_id=(scope.session_id if scope.scope == "own_session" else None) or "-",
        )


def subject_of(auth: Any) -> str:
    """The token's subject; "-" with no auth."""
    return str(getattr(auth, "subject", "") or "-")


@dataclass
class SessionRun:
    run_id: str
    org: str
    namespace: str
    agent: str
    caller: Caller
    # The session its row is filed under: the one the token pins, else the MCP session.
    row_session_id: str
    # Wall clock when this process registered it: a new row starts here, before
    # the first call's ledger row.
    started_at: datetime
    # When this process last asked the ledger whether the run is still open.
    checked_at: float
    # The caller's ClickHouse quota key, which the detached begins and checks carry.
    quota_key: str = ""
    begin_task: asyncio.Task[None] | None = None


# Keyed by run id (two callers sending one session id hold two runs). A run the cap
# drops begins again on its session's next call here, which joins the run.
_RUNS: TtlCache[str, SessionRun] = TtlCache(
    math.inf, name="transport.mcp_runs", maxsize=SESSION_RUN_CAP, fresh_s=CHECK_INTERVAL_S
)
# Run id -> when its first begin failed; capped like _RUNS.
_BEGIN_FAILED_AT: TtlCache[str, float] = TtlCache(
    math.inf, name="transport.mcp_begin_failed", maxsize=SESSION_RUN_CAP, fresh_s=CHECK_INTERVAL_S
)
_PENDING = TaskSet()  # in-flight begins and checks


def reset() -> None:
    """Test hook: forget every session run without closing it."""
    _RUNS.clear()
    _BEGIN_FAILED_AT.clear()


def takes_run(op: Any) -> bool:
    """Whether a registry op belongs to a session run at all: its input model
    carries the identity `run_id`, outside the ledger's own and the code
    plane's verbs, or it is one of `_LABELLED_READS`. Reads that take a run
    are labelled (ledger ContextVar); writes are stamped (see `stamps_run`)."""
    name = str(getattr(op, "name", "") or "")
    if name in _LABELLED_READS:
        return True
    if name.startswith(_NEVER_STAMPED_PREFIXES):
        return False
    fields = getattr(getattr(op, "input_model", None), "model_fields", {}) or {}
    return "run_id" in fields


def stamps_run(op: Any, *, at_home: bool = True) -> bool:
    """Whether a registry op's `run_id` argument takes the session run: an op
    that is not `read_only` (a read's `run_id` is a filter) among those
    `takes_run` admits — the rule the MCP `readOnlyHint` reads, so an
    audited or `writes` op a viewer may call is stamped like any write — except
    ops whose `run_id` scopes or binds the row, or names the run a brief fills
    (`_RUN_SCOPED_PREFIXES`, `_RUN_SCOPED_OPS`), and except an op that reads its run
    (`_RUN_READ_OPS`) in a call that is not `at_home`: addressed to the namespace that
    holds the session's run (`addressed_home`)."""
    name = str(getattr(op, "name", ""))
    if not takes_run(op) or name.startswith(_RUN_SCOPED_PREFIXES) or name in _RUN_SCOPED_OPS:
        return False
    if name in _RUN_READ_OPS and not at_home:
        return False
    return not op.read_only


def reads_run(op: Any) -> bool:
    """Whether the op's handler reads the `run_id` it is given in the call's namespace
    (`_RUN_READ_OPS`), so a run stamped into it must have its row there."""
    return str(getattr(op, "name", "")) in _RUN_READ_OPS


def addressed_home(arguments: dict[str, Any], defaults: dict[str, str]) -> bool:
    """Whether a call acts in the org and namespace `defaults` name, where `ensure` files
    the session's run. `arguments` is the call once the caller's defaults are filled in,
    and each name is compared as the gates read it: a padded one is the name it pads."""
    return all(present(arguments.get(k)) == present(defaults.get(k)) for k in ("org", "namespace"))


def current(run_id: str) -> SessionRun | None:
    return _RUNS.get(run_id)


def session_label(session_id: str | None, defaults: dict[str, str] | None, subject: str) -> str:
    """The id of the session's run, which its reads are labelled with, without beginning
    the run. '' when the session has none: with no session id, or with no default org,
    namespace or agent. `run.begin` records it on the run it opens. It is the same on
    every web process: the wait after a failed begin is this process's alone
    (`run_id_for`), and another process labels the session's reads meanwhile."""
    if not session_id or not defaults:
        return ""
    org, namespace, agent = (str(defaults.get(k) or "") for k in ("org", "namespace", "agent"))
    if any(v in ("", "-") for v in (org, namespace, agent)):
        return ""
    return session_run_id(org, subject, session_id)


def run_id_for(
    session_id: str | None,
    defaults: dict[str, str] | None,
    caller: Caller | None,
    *,
    now: float | None = None,
) -> str | None:
    """The run id `ensure` answers with for this call, without beginning the run:
    None with no caller identity, when the session has no run (`session_label`), or
    while a failed begin waits out CHECK_INTERVAL_S on this process."""
    if caller is None:
        return None
    run_id = session_label(session_id, defaults, caller.subject)
    if not run_id:
        return None
    now = time.monotonic() if now is None else now
    failed_at = _BEGIN_FAILED_AT.get(run_id)
    if run_id not in _RUNS and failed_at is not None and now - failed_at < CHECK_INTERVAL_S:
        return None
    return run_id


async def ensure(
    session_id: str | None,
    defaults: dict[str, str] | None,
    caller: Caller | None,
    *,
    now: float | None = None,
) -> SessionRun | None:
    """The session's run, begun on first use in the org and namespace `defaults`
    name and filed under the first call's user and session; None when
    `run_id_for` is."""
    if not session_id or not defaults or caller is None:
        return None
    now = time.monotonic() if now is None else now
    run_id = run_id_for(session_id, defaults, caller, now=now)
    if run_id is None:
        return None
    run = _RUNS.get(run_id)
    if run is not None:
        if now - run.checked_at >= CHECK_INTERVAL_S:
            # A DELETE or the idle sweep may have closed it since: re-open it if so.
            run.checked_at = now
            run.begin_task = _PENDING.spawn(
                _begin(run, now=now, first=False), name=f"mcp-run-check:{run_id}", detached=True
            )
        return run
    from server.core.datetimes import naive_utc_now

    # Begun in the background: an awaited insert would hold the session's first
    # call for seconds on ClickHouse Cloud, and the call needs only the id.
    run = SessionRun(
        run_id=run_id,
        org=str(defaults["org"]),
        namespace=str(defaults["namespace"]),
        agent=str(defaults["agent"]),
        caller=caller,
        row_session_id=caller.session_id if caller.session_id != "-" else session_id,
        started_at=naive_utc_now(),
        checked_at=now,
        quota_key=quota_key_var.get(),
    )
    _RUNS.put(run_id, run)
    _BEGIN_FAILED_AT.pop(run_id)
    run.begin_task = _PENDING.spawn(
        _begin(run, now=now, first=True), name=f"mcp-run-begin:{run_id}", detached=True
    )
    return run


async def _begin(run: SessionRun, *, now: float, first: bool) -> None:
    """`run.begin` for a registered run unless a web process began it already. A
    failed `first` begin forgets the run for CHECK_INTERVAL_S; a failed check keeps it."""
    _attribute(run.quota_key)
    try:
        from server.core.datetimes import naive_utc_now
        from server.tasks.api.models_run import RunBeginInput
        from server.tasks.app.run import active_session_runs, begin_session_run

        if await active_session_runs(run.org, run.run_id):
            return
        # A closed run re-opens with its own start. A check that finds no row
        # at all (an erasure deleted it) begins a new run now, so no row dated
        # before the erasure comes back.
        started_at = run.started_at if first else naive_utc_now()
        await begin_session_run(
            RunBeginInput(
                org=run.org,
                namespace=run.namespace,
                agent=run.agent,
                run_id=run.run_id,
                user_id=run.caller.user_id,
                session_id=run.row_session_id,
                # The calls' text stays out: a read's query may reach any
                # namespace the caller reads, and the run's readers are this one's.
                goal=f"mcp session ({run.agent})",
                environment="mcp",
                consumer=run.agent,
                # The idle sweep counts only this token's calls as the session's.
                metadata={
                    "implicit": True,
                    "transport": "mcp",
                    "subject": ledger_subject(run.caller.subject),
                },
            ),
            started_at=started_at,
        )
    except Exception as e:  # noqa: BLE001 — the ledger never fails a tool call
        log.warning("mcp session run: run.begin failed for %s (non-fatal): %s", run.run_id, e)
        if first:
            if _RUNS.get(run.run_id) is run:
                _RUNS.pop(run.run_id)
            _BEGIN_FAILED_AT.put(run.run_id, now)


async def row_written(run_id: str, timeout_s: float) -> bool:
    """Whether the ledger holds the row of the session run `run_id` that this process
    registered (`ensure`). It waits at most `timeout_s` for the begin or the check in
    flight, which goes on past the wait, and reads nothing: a first begin that ended
    wrote the row or found it. False for a first begin that failed or has not ended by
    then, and for a run this process does not hold."""
    run = _RUNS.get(run_id)
    if run is None:
        return False
    begin = run.begin_task
    if begin is not None and not begin.done():
        if timeout_s <= 0:
            return False
        # `wait`, not `wait_for`: a wait that ends first leaves the begin running.
        await asyncio.wait({begin}, timeout=None if timeout_s == float("inf") else timeout_s)
        if not begin.done():
            return False
    # A failed first begin forgets the run (`_begin`).
    return _RUNS.get(run_id) is run


async def drain_ledger_writes() -> None:
    """Await every in-flight begin and check (a test's sync point)."""
    if len(_PENDING):
        await asyncio.gather(*_PENDING, return_exceptions=True)


async def close_session(session_id: str | None, org: str, subject: str) -> bool:
    """`DELETE /mcp`: the client ended the session; close its run, the one its id
    names for this token in its org (`session_run_id`), whichever web process
    served it. A close the ledger did not answer is left to the idle sweep."""
    if not session_id or not org:
        return False
    from server.core.background import detached_task

    run_id = session_run_id(org, subject, session_id)
    run = _RUNS.pop(run_id, None)
    begin = run.begin_task if run is not None else None
    closing = _close(org, run_id, begin, quota_key_var.get())
    return await detached_task(closing, name=f"mcp-run-end:{run_id}")


def _attribute(quota_key: str) -> None:
    """A detached task starts with no request context: name its statements and
    count them against the caller's quota, as the request's would be."""
    set_query_tag("mcp.session_run")
    set_quota_key(quota_key)


async def _close(org: str, run_id: str, begin: asyncio.Task[None] | None, quota_key: str) -> bool:
    _attribute(quota_key)
    if begin is not None and not begin.done():
        await asyncio.gather(begin, return_exceptions=True)  # complete after begin
    try:
        from server.tasks.app.run import close_session_run

        return await close_session_run(org, run_id, reason="session_end")
    except Exception as e:  # noqa: BLE001 — the idle sweep closes it later
        log.warning("mcp session run: close failed for %s (non-fatal): %s", run_id, e)
        return False


__all__ = [
    "CHECK_INTERVAL_S",
    "SESSION_RUN_CAP",
    "Caller",
    "SessionRun",
    "addressed_home",
    "close_session",
    "current",
    "drain_ledger_writes",
    "ensure",
    "reads_run",
    "reset",
    "row_written",
    "run_id_for",
    "session_label",
    "stamps_run",
    "subject_of",
    "takes_run",
]
