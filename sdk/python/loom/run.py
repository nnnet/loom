"""Run ledger client — one agent execution as a first-class object.

    run = await agent.run.begin(goal="Fix the flaky CI job", user_request=prompt)
    await agent.memory.set("ci:fix", "Pin the runner image.", run_id=run["run_id"])
    ...
    await agent.run.complete(run["run_id"], status="completed",
                             memories_used=["ci:flaky:2026-09"],
                             final_response="Pinned the runner image.")

`agent.run_scope(...)` does the same as an `async with` block, and also labels
the block's calls with the run (see `RunScope`).

`memories_used` is the credit-assignment signal: each key gets a `used`
usage event (search-side reinforcement), and on a completed run a positive
`evidence` event as well. `used_versions` names the version of each key the
run relied on, so `run.reliance` can say that the run was served that
revision. The server derives what the run wrote and recalled from the
run_id, and its cost from the session.

Pass the run_id on writes (memory.set, memory.update, observe.record). On a read
(memory.search, memory.ask) a body run_id filters to the run's own rows;
`run_scope` labels every call inside it with the `X-Loom-Run-Id` header instead.
"""

from __future__ import annotations

import asyncio
import dataclasses
import time
import uuid
from collections.abc import Coroutine, Mapping, Sequence
from contextvars import ContextVar
from datetime import datetime
from typing import TYPE_CHECKING, Any, Literal

# The run the calling task is inside, if any: `credit_answer` notes cited
# keys on it, writes carry its run_id, the scope completes it on exit.
_ACTIVE_RUN: ContextVar[RunScope | None] = ContextVar("loom_active_run", default=None)


def current_run() -> RunScope | None:
    """The scope of the run the caller is inside, or None. Inside a `SyncAgent` scope it
    is that `SyncRunScope`, whose `progress`, `check`, `intent`, `note`, `append_note` and
    `trace` block."""
    return _ACTIVE_RUN.get()


def current_run_id() -> str | None:
    scope = _ACTIVE_RUN.get()
    return scope.run_id if scope is not None and scope.run_id else None


def check(
    name: str,
    result: Literal["pass", "fail", "error", "skipped"],
    *,
    command: str = "",
    summary: str = "",
    requirement: str = "",
    duration_ms: int = 0,
    subagent: str = "",
    source: Literal["hook", "agent", "ci"] = "agent",
    check_id: str | None = None,
    ran_at: datetime | str | None = None,
) -> dict[str, Any]:
    """One check for the `checks` of `RunClient.progress` or `RunClient.complete`: what
    ran (`name`, a tool or suite such as "pytest"), how it ended, the command and a one-line
    `summary`, the id of the run's `requirement` it checks, and who saw it run (`source`).
    `check_id` (letters, digits and `._:/-`, at most 64 characters) defaults to a new id,
    so the dict sent again is stored once; `ran_at` defaults to when the server receives
    it."""
    out: dict[str, Any] = {
        "check_id": check_id or uuid.uuid4().hex,
        "name": name,
        "result": result,
        "source": source,
    }
    optional = {
        "command": command,
        "summary": summary,
        "requirement": requirement,
        "duration_ms": duration_ms,
        "subagent": subagent,
        "ran_at": ran_at.isoformat() if isinstance(ran_at, datetime) else ran_at,
    }
    out.update({k: v for k, v in optional.items() if v})
    return out


def _wire_commit(commit: Mapping[str, Any]) -> dict[str, Any]:
    """One commit of `commits` as the body carries it: a `datetime` `committed_at` as ISO
    8601 text."""
    out = dict(commit)
    at = out.get("committed_at")
    if isinstance(at, datetime):
        out["committed_at"] = at.isoformat()
    return out


def credit_answer(result: Mapping[str, Any]) -> None:
    """Inside a run scope, the keys a grounded `memory.ask` answer cited
    become the run's `memories_used`, each with the version the answer names
    for it (`memory_key_versions`); an abstention credits nothing."""
    scope = _ACTIVE_RUN.get()
    if (
        scope is not None
        and not result.get("abstain")
        and result.get("source") in ("synthesized", "precedent", "record")
    ):
        scope.note_cited(list(result.get("memory_keys") or []), result.get("memory_key_versions"))


def _version(value: Any) -> int:
    """`value` as a row version: an integer or its decimal text inside the unsigned
    64 bits the server takes. 0, which the server reads as unknown, for anything else:
    the server refuses a close that carries a version it cannot store."""
    if isinstance(value, str) and value.isascii() and value.isdigit():
        value = int(value)
    if isinstance(value, bool) or not isinstance(value, int):
        return 0
    return value if 0 < value < 2**64 else 0


# The write paths an ambient run stamps its id on. Reads are
# deliberately absent — `run_id` on a read is a filter to the run's own rows.
# Every call is labelled with the `X-Loom-Run-Id` header the server's ledger
# reads, which is the only place an op whose input has no `run_id` takes a run from.
AMBIENT_WRITE_PATHS: frozenset[str] = frozenset(
    {
        "/v1/memory.set",
        "/v1/memory.pin",
        "/v1/memory.update",
        "/v1/memory.set_from_messages",
        "/v1/memory.append_batch",
        "/v1/memory.bulk_set",
        "/v1/memory.link",
        "/v1/observe.record",
        "/v1/working_memory.set",
        "/v1/working_memory.append",
    }
)
# Only calls on these planes open the ambient run; a grants or namespace
# call never does.
AMBIENT_PLANE_PREFIXES: tuple[str, ...] = (
    "/v1/memory.",
    "/v1/observe.",
    "/v1/working_memory.",
    "/v1/context.",
)
AMBIENT_RUN_HEADER = "X-Loom-Run-Id"


def _require_coverage(
    op: str, payload: Mapping[str, Any], answer: Mapping[str, Any], fields: tuple[str, ...]
) -> None:
    """Raise `PastTimeNotAnswered` when the request sent one of `fields` and the answer
    has no `coverage`: a server that does not read them, as an older build during a
    rolling upgrade does not, answered as if they were not sent."""
    from loom.errors import PastTimeNotAnswered

    sent = tuple(f for f in fields if payload.get(f))
    if not sent or answer.get("coverage") is not None:
        return
    raise PastTimeNotAnswered(
        f"{op} was sent {', '.join(sent)} and its answer carries no coverage: the server "
        "that answered does not read them and answered without them. Send the request "
        "again; during a rolling upgrade an older build answers this way.",
        sent,
    )


def run_header(run_id: str | None) -> dict[str, str]:
    """The header that labels a call with `run_id`, or {} when it names no run
    or is not a header value. A run id is the caller's own string: one with a
    non-ASCII or control character cannot be sent as a header, and a label
    never fails the call it is on. The server strips a run id it stores, so
    the stripped id is the same label."""
    label = (run_id or "").strip()
    if label and label.isascii() and label.isprintable():
        return {AMBIENT_RUN_HEADER: label}
    return {}


def stamp_write(op_path: str, payload: dict[str, Any], run_id: str | None) -> None:
    """Carry `run_id` on a write body that names no run of its own."""
    if run_id and op_path in AMBIENT_WRITE_PATHS and str(payload.get("run_id") or "") in ("", "-"):
        payload["run_id"] = run_id


# Recall reads where a body `run_id` filters to the run's own rows (see
# `scope_label`). Run-keyed ledger reads (outcome_run, search_trace_log)
# are absent on purpose: there the run_id is the parameter.
RECALL_READ_PATHS: frozenset[str] = frozenset(
    {
        "/v1/memory.search",
        "/v1/memory.search_trace",
        "/v1/memory.ask",
        "/v1/memory.list",
    }
)


def scope_label(op_path: str, payload: dict[str, Any]) -> dict[str, str]:
    """Label a call with the active `run_scope`'s run.

    Every call inside the scope carries the run in `X-Loom-Run-Id`. The server
    reads a body `run_id` only on an op whose input declares one, so the header
    is what names the run on every other op's ledger row; it is a label,
    never a filter.

    The memory builders also inject `current_run_id()` into the body. On a
    recall read that is a FILTER (search only the run's own rows) and quietly
    returns nothing, so there the scope-injected run_id is taken off the body.
    An explicit run_id the caller passed to deliberately scope the read (one
    that differs from the active run) is left in the body; every other body
    is untouched. Returns the header to add, or {}."""
    rid = current_run_id()
    if not rid:
        return {}
    if op_path in RECALL_READ_PATHS and str(payload.get("run_id") or "") == rid:
        payload.pop("run_id", None)
    return run_header(rid)


class AmbientRun:
    """The run an `Agent` binds when no `run_scope` is open.

    Lazy: nothing is sent until the first memory-plane call, which begins a
    run whose goal is that call's query or key; every later call inside the
    Agent's lifetime, on any plane, carries the `X-Loom-Run-Id` header (a
    label the ledger reads, never a filter), and a write also carries
    `run_id` in its body (provenance).
    `Agent.close()` / `__aexit__` completes it (status `completed`, or
    `failed` when the block raised; outcome `none` — the SDK cannot say how
    the work went and never guesses). An explicit `run_scope` inside the
    block wins for the calls it covers. Ledger failures never fail a call.
    """

    def __init__(self, client: RunClient, *, goal: str = "") -> None:
        self._client = client
        self._goal = goal
        self.run_id: str = ""
        self.completed: dict[str, Any] | None = None
        self._lock: Any = None
        self._begin_failed = False
        self._t0: float = 0.0
        self.calls: int = 0

    @staticmethod
    def goal_of(payload: dict[str, Any], fallback: str) -> str:
        for k in ("query", "goal", "memory_key", "text"):
            v = payload.get(k)
            if isinstance(v, str) and v.strip():
                return v.strip()[:2000]
        return fallback[:2000]

    async def _ensure(self, payload: dict[str, Any]) -> str:
        if self.run_id or self._begin_failed:
            return self.run_id
        import asyncio

        if self._lock is None:
            self._lock = asyncio.Lock()
        async with self._lock:
            if self.run_id or self._begin_failed:
                return self.run_id
            agent = self._client._agent
            try:
                res = await self._client.begin(
                    goal=self._goal or self.goal_of(payload, f"sdk ambient run ({agent.agent})"),
                    environment="sdk",
                    # The Agent's consumer when it has one; the
                    # agent label is the fallback.
                    consumer=(str(getattr(agent, "consumer", "") or "") or str(agent.agent))[:64],
                    session_id=str(payload.get("session_id") or "") or None,
                    metadata={"implicit": True, "transport": "sdk"},
                )
                self.run_id = str(res.get("run_id") or "")
                self._t0 = time.perf_counter()
            except Exception:  # noqa: BLE001 — the ledger never fails a call
                self._begin_failed = True
        return self.run_id

    async def before_post(self, op_path: str, payload: dict[str, Any]) -> dict[str, str]:
        """The transport hook: a memory-plane call opens the run and a write
        carries its id in the body; every call while the run is open is labelled."""
        if current_run_id():
            return {}  # an explicit scope covers this call
        if not op_path.startswith(AMBIENT_PLANE_PREFIXES):
            # Another plane never opens the run (`run.begin` is the opening itself).
            return run_header(self.run_id)
        run_id = await self._ensure(payload)
        if not run_id:
            return {}
        self.calls += 1
        stamp_write(op_path, payload, run_id)
        return run_header(run_id)

    async def complete(self, *, failed: bool = False) -> dict[str, Any] | None:
        if not self.run_id or self.completed is not None:
            return self.completed
        try:
            self.completed = await self._client.complete(
                self.run_id,
                status="failed" if failed else "completed",
                outcome="negative" if failed else "none",
                duration_ms=int((time.perf_counter() - self._t0) * 1000) if self._t0 else 0,
                metadata={"closed_by": "sdk_close", "calls": self.calls},
            )
        except Exception:  # noqa: BLE001 — never masks the caller's exit
            self.completed = None
        return self.completed


if TYPE_CHECKING:
    from concurrent.futures import Future

    from loom.agent import Agent
    from loom.questions import Question


class RunClient:
    def __init__(self, agent: Agent) -> None:
        self._agent = agent

    async def begin(
        self,
        *,
        goal: str,
        user_request: str = "",
        expected_outcome: str = "",
        run_id: str = "",
        session_id: str | None = None,
        user_id: str | None = None,
        environment: str = "",
        model: str = "",
        consumer: str = "",
        role: str = "",
        metadata: dict[str, Any] | None = None,
        budget_usd: float = 0.0,
        budget_seconds: int = 0,
        requirements: Sequence[Mapping[str, str]] | None = None,
        repo: str = "",
        branch: str = "",
        head_sha: str = "",
        base_commit: str = "",
        task_id: str = "",
        presence: Literal["on", "off"] | None = "on",
    ) -> dict[str, Any]:
        """Open a run. Returns {run_id, status, started_at, next}. Pass the
        run_id on writes (memory.set, memory.update, observe.record); on
        memory.search or memory.ask a body run_id filters to the run's rows,
        so label reads with `run_scope` (the `X-Loom-Run-Id` header) instead.
        `role` (planner / executor / critic / your own word) tags the run's
        reflection `role:<role>` so a same-role memory.search(role=...)
        prefers it. `budget_usd` / `budget_seconds` (0 = none) set a budget
        that `get` reports as `over_budget` once the run goes past it;
        `budget_usd` needs `session_id`, whose turns are the run's spend.
        `requirements` = what the run must achieve, at most 20
        `{"id", "text"}` items with unique ids; a begin sent again without
        them keeps the stored ones.
        `repo` (`host/owner/name`, a remote URL or `owner/name`), `branch`,
        `head_sha`, `base_commit` and `task_id` go to the run's live state;
        `presence` is the run's choice of whether people outside its namespace
        may see that it runs: `on` shows its presence (never its goal or
        replies) to its repository's maintainers, as the deployment's
        `run_presence_scope` allows; None sends no choice, so a re-begin keeps
        the stored one and a run no begin chose for stays `off`. Each is sent
        only when set."""
        payload: dict[str, Any] = {
            "org": self._agent.org,
            "namespace": self._agent.namespace,
            "agent": self._agent.agent,
            "goal": goal,
            "user_request": user_request,
            "expected_outcome": expected_outcome,
            "environment": environment,
            "model": model,
            "consumer": consumer,
            "role": role,
            "metadata": metadata or {},
        }
        if budget_usd:
            payload["budget_usd"] = budget_usd
        if budget_seconds:
            payload["budget_seconds"] = budget_seconds
        if run_id:
            payload["run_id"] = run_id
        if session_id is not None:
            payload["session_id"] = session_id
        if user_id is not None:
            payload["user_id"] = user_id
        if requirements:
            payload["requirements"] = [dict(r) for r in requirements]
        live = {
            "repo": repo,
            "branch": branch,
            "head_sha": head_sha,
            "base_commit": base_commit,
            "task_id": task_id,
            "presence": presence,
        }
        payload.update({k: v for k, v in live.items() if v})
        return await self._agent.transport.post("/v1/run.begin", payload)

    async def progress(
        self,
        run_id: str,
        *,
        doing: str | None = None,
        turn_open: bool | None = None,
        waiting: Literal["", "permission", "asked_in_session"] | None = None,
        signal_seq: int | None = None,
        last_action: str | None = None,
        repo: str | None = None,
        branch: str | None = None,
        head_sha: str | None = None,
        base_commit: str | None = None,
        task_id: str | None = None,
        checks: Sequence[Mapping[str, Any]] | None = None,
        commits: Sequence[Mapping[str, Any]] | None = None,
        pr_number: int | None = None,
    ) -> dict[str, Any]:
        """Report a run's live state: what it is doing, whether a turn is open
        (`turn_open`), what waits on the person (`waiting`; "" clears), its last
        action, and its repository, branch and commits. A field left None keeps
        the stored value. `signal_seq` orders the turn and wait values (an older
        one than the server holds is not applied). `checks` = the checks the run
        ran, at most 50 (`check(...)` builds one), stored whatever the run's
        status; a run past 2,000 distinct check ids refuses them
        (`RUN_CHECKS_LIMIT`). `commits` = the commits the run made, at most 50,
        each {sha, branch, subject, committed_at} (`committed_at` a datetime or ISO
        8601 text), stored once a sha; `pr_number` = the pull request the run
        opened, which links its commits on its branch made before it merged; both
        need the run's repository. Returns {run_id, state_recorded,
        checks_recorded, commits_recorded, live_signal_at, skipped}: `skipped`
        names each field not applied, as "field: reason"."""
        fields = {
            "doing": doing,
            "turn_open": turn_open,
            "waiting": waiting,
            "signal_seq": signal_seq,
            "last_action": last_action,
            "repo": repo,
            "branch": branch,
            "head_sha": head_sha,
            "base_commit": base_commit,
            "task_id": task_id,
        }
        payload: dict[str, Any] = {
            "org": self._agent.org,
            "namespace": self._agent.namespace,
            "run_id": run_id,
            **{k: v for k, v in fields.items() if v is not None},
        }
        if checks:
            payload["checks"] = [dict(c) for c in checks]
        if commits:
            payload["commits"] = [_wire_commit(c) for c in commits]
        if pr_number is not None:
            payload["pr_number"] = pr_number
        return await self._agent.transport.post("/v1/run.progress", payload)

    async def intent(
        self,
        run_id: str = "",
        *,
        paths: Sequence[str] | None = None,
        symbols: Sequence[str] | None = None,
        diff: str = "",
        summary: str = "",
        source: Literal["edited", "declared"] = "declared",
        repo: str = "",
        branch: str = "",
        subagent: str = "",
    ) -> dict[str, Any]:
        """Record what a run is changing (repository-relative `paths`, qualified
        `symbols`, a unified `diff`) and hear of the other active runs on the same
        code. `run_id` "" names the run the ambient run header names. `source`
        "declared" is what the run plans, with a one-sentence `summary`; "edited" is
        what it has changed. Returns {recorded, run_id, overlaps, changed_on_trunk,
        cause, truncated}: each overlap names its `kind` (`same_path`,
        `same_symbol`, `radius`), the file or symbol, and the other run;
        `changed_on_trunk` lists, on a declared call, the files that changed on trunk
        since the run's base commit."""
        fields: dict[str, Any] = {
            "run_id": run_id,
            "paths": list(paths or []),
            "symbols": list(symbols or []),
            "diff": diff,
            "summary": summary,
            "repo": repo,
            "branch": branch,
            "subagent": subagent,
        }
        payload: dict[str, Any] = {
            "org": self._agent.org,
            "namespace": self._agent.namespace,
            "source": source,
            **{k: v for k, v in fields.items() if v},
        }
        return await self._agent.transport.post("/v1/run.intent", payload)

    async def complete(
        self,
        run_id: str,
        *,
        status: Literal["completed", "failed", "cancelled"] = "completed",
        final_response: str = "",
        confidence: float = 0.0,
        memories_used: list[str] | None = None,
        recalled_keys: list[str] | None = None,
        memories_delivered: list[str] | None = None,
        outcome: Literal["", "positive", "negative", "none"] = "",
        weight: int = 1,
        duration_ms: int = 0,
        metadata: dict[str, Any] | None = None,
        reflection: dict[str, Any] | None = None,
        retain: Literal["", "keep", "demote", "expire"] = "",
        used_versions: list[int | str] | None = None,
        summary: Mapping[str, Any] | None = None,
        checks: Sequence[Mapping[str, Any]] | None = None,
        commits: Sequence[Mapping[str, Any]] | None = None,
        pr_number: int | None = None,
    ) -> dict[str, Any]:
        """Close a run once. `memories_used` = memory_keys you relied on;
        `used_versions` = the version of each of them, in the same order (as
        `memory.ask` answers it in `memory_key_versions`; 0 for unknown), sent
        as decimal text; one entry for each key, or the server refuses the call.
        `recalled_keys` = memory_keys your searches RETURNED (recorded,
        never credited — a served row is not a relied-on row;
        ≤500, the plugin's hooks send the same list).
        `memories_delivered` = memory_keys the client put in front of the
        model; when given, a `memories_used` key outside it earns nothing.
        `reflection` = {what_worked, what_failed, assumptions, lessons,
        improvements: list[str], confidence} — process learning stored as a
        `reflection` memory, excluded from plain recall (search it with
        memory_type="reflection"). `summary` = {"done": what the run did,
        "dropped": [what it set out to do and dropped]}, stored on the run;
        omitted keeps the stored one. `checks`, `commits` and `pr_number` = the
        checks the run ran, the commits it made and the pull request it opened,
        as `progress` takes them. Returns {run_id, status, duration_ms,
        used_applied, evidence_applied, undelivered, memories_written,
        recalled, observations, reflection_key, checks_recorded,
        commits_recorded}."""
        payload: dict[str, Any] = {
            "org": self._agent.org,
            "namespace": self._agent.namespace,
            "run_id": run_id,
            "status": status,
            "final_response": final_response,
            "confidence": confidence,
            "memories_used": list(memories_used or []),
            "outcome": outcome,
            "weight": weight,
            "duration_ms": duration_ms,
            "metadata": metadata or {},
        }
        if reflection:
            payload["reflection"] = reflection
        if retain:
            # Keep (default) | demote (confidence now) | expire
            # (expiry + on_expire=demote, the sweep does it later).
            payload["retain"] = retain
        if recalled_keys:
            payload["recalled_keys"] = list(recalled_keys)[:500]
        if memories_delivered is not None:
            payload["memories_delivered"] = list(memories_delivered)
        if used_versions is not None:
            # Decimal text: a client that parses JSON numbers as doubles rounds a version.
            payload["used_versions"] = [str(v) for v in used_versions]
        if summary is not None:
            payload["summary"] = dict(summary)
        if checks:
            payload["checks"] = [dict(c) for c in checks]
        if commits:
            payload["commits"] = [_wire_commit(c) for c in commits]
        if pr_number is not None:
            payload["pr_number"] = pr_number
        return await self._agent.transport.post("/v1/run.complete", payload)

    async def retract_credit(
        self,
        run_id: str = "",
        *,
        since: datetime | str | None = None,
        until: datetime | str | None = None,
        dry_run: bool = False,
    ) -> dict[str, Any]:
        """Cancel the `used`, `evidence` and `harm` credit already posted, with
        compensating events: a run's (`run_id`), or your own labels credited in
        [`since`, `until`) (at most 30 days; `until` defaults to now). Pass one
        of `run_id` and `since`. Calling it twice cancels once. Returns
        {run_id, used_retracted, evidence_retracted, harm_retracted,
        events_written, more, dry_run}; `more` means call again."""
        payload: dict[str, Any] = {
            "org": self._agent.org,
            "namespace": self._agent.namespace,
            "run_id": run_id,
            "dry_run": dry_run,
        }
        for name, at in (("since", since), ("until", until)):
            if at is not None:
                payload[name] = at.isoformat() if isinstance(at, datetime) else at
        return await self._agent.transport.post("/v1/run.retract_credit", payload)

    def scope(self, **begin_kwargs: Any) -> RunScope:
        """`async with agent.run.scope(goal=...) as run:` — see RunScope."""
        return RunScope(self, **begin_kwargs)

    async def get(self, run_id: str) -> dict[str, Any]:
        """Replay one run: the row plus live derivations (recalled keys,
        memories written, observations, turns, cost_usd, elapsed_seconds and
        the `over_budget` list), its live `state` (`state`, `reason`,
        `state_since`, `doing`, `waiting` and the reported repository fields;
        null for a run that reports none) and `own`, whether the run is the
        caller's."""
        return await self._agent.transport.post(
            "/v1/run.get",
            {"org": self._agent.org, "namespace": self._agent.namespace, "run_id": run_id},
        )

    async def active(
        self,
        *,
        namespaces: Sequence[str] | None = None,
        repos: Sequence[str] | None = None,
        states: Sequence[str] | None = None,
        mine: bool = False,
        actors: Sequence[str] | None = None,
        clients: Sequence[str] | None = None,
        task_id: str = "",
        pr_number: int = 0,
        closed_within_seconds: int = 0,
        stuck_idle_seconds: int | None = None,
        limit: int = 100,
        my_repos: bool = False,
        with_intents: bool = False,
    ) -> dict[str, Any]:
        """The active runs of the agent's namespace and of `namespaces` (at most
        20; one the caller cannot read is left out and missing from
        `namespaces_read`), each with its `state` (`working`,
        `waiting_on_person`, `stuck`, `unknown`, or the closed status), `reason`,
        `state_since`, repository, branch, goal, `doing`, last activity and
        `checks`; the caller's own runs first (`own`, with `cwd`). `repos`,
        `states`, `mine`, `actors`, `clients` and `task_id` keep the runs that
        match; `closed_within_seconds` adds the runs closed that recently (above
        a day only with `task_id` or `pr_number`); `stuck_idle_seconds` replaces
        the deployment's idle window for this call. In the repositories `repos`
        names, and with `my_repos` those of the caller's own active runs, the
        active runs of other namespaces are listed as presence
        (`presence_only`: no goal, `doing` or replies) when the caller maintains
        the repository, or, under the deployment's `readers` scope, reads its
        code index; `repos_read` says, for each, why none were.
        `with_intents` adds each run's `intents`: the files it changes and its
        overlaps with other live runs. Returns {runs, truncated,
        namespaces_read, repos_read, presence_scope, generated_at}. Each filter
        is sent only when set; a server that predates the op answers 404
        (`NotFound`), and `NotAppliedError` is raised when one that predates
        `my_repos` ignored it.

        `pr_number`, with exactly one entry in `repos`, lists the runs linked to
        that pull request, open or merged, in every namespace the caller reads,
        each with `pr_numbers`, and no presence. A server that cannot filter by
        pull request would answer every run of the namespaces as though it were
        the pull request's; the SDK raises `NotAppliedError` instead."""
        payload: dict[str, Any] = {
            "org": self._agent.org,
            "namespace": self._agent.namespace,
            "limit": limit,
        }
        lists = {
            "namespaces": namespaces,
            "repos": repos,
            "states": states,
            "actors": actors,
            "clients": clients,
        }
        payload.update({k: list(v) for k, v in lists.items() if v})
        if mine:
            payload["mine"] = True
        if task_id:
            payload["task_id"] = task_id
        if pr_number:
            payload["pr_number"] = pr_number
        if closed_within_seconds:
            payload["closed_within_seconds"] = closed_within_seconds
        if stuck_idle_seconds is not None:
            payload["stuck_idle_seconds"] = stuck_idle_seconds
        if my_repos:
            payload["my_repos"] = True
        if with_intents:
            payload["with_intents"] = True
        return await self._agent.transport.post("/v1/run.active", payload)

    async def reliance(
        self,
        run_id: str | None = None,
        namespaces: Sequence[str] | None = None,
        *,
        request_id: str | None = None,
        include_content: bool = False,
        keys: Sequence[str] | None = None,
    ) -> dict[str, Any]:
        """What the run was served, at which revisions, and what its client
        reported relying on: `found`, `items` (each with `namespace`, `kind`,
        `key`, `state`, `revisions` and `last_served_at`), `truncated` and
        `coverage`. `request_id` lists what one request served instead of a
        run; send one of the two. `namespaces` are other namespaces whose
        receipts of the run are listed too; the caller needs `viewer` on each,
        else the call is refused. `include_content=True` adds to each revision
        the text the run was served where its history retains it (`match`,
        `served`) and to each item what it says now (`now`). `keys` keeps the
        items with those keys, which reaches an item a long run's answer cut.

        `PastTimeNotAnswered` is raised when `request_id`, `include_content`
        or `keys` was sent and the answer carries no `coverage`: a server that
        does not read them answered the plain list."""
        payload: dict[str, Any] = {
            "org": self._agent.org,
            "namespace": self._agent.namespace,
        }
        if run_id:
            payload["run_id"] = run_id
        if request_id:
            payload["request_id"] = request_id
        if namespaces:
            payload["namespaces"] = list(namespaces)
        if include_content:
            payload["include_content"] = True
        if keys:
            payload["keys"] = list(keys)
        answer = await self._agent.transport.post("/v1/run.reliance", payload)
        _require_coverage(
            "run.reliance", payload, answer, ("request_id", "include_content", "keys")
        )
        return answer

    async def revision_runs(
        self,
        key: str = "",
        kind: str = "memory",
        *,
        report_id: str = "",
        since: datetime | str | None = None,
        until: datetime | str | None = None,
        limit: int = 10,
        run_namespaces: Sequence[str] | None = None,
    ) -> dict[str, Any]:
        """The revisions of one memory, document or skill of the agent's
        namespace that reads were served in [`since`, `until`) (30 days up to
        now by default, at most 190), newest served first: `found`, `revisions`
        (each with `versions`, `written_at`, `comparable`, `revision_recorded`,
        the served times, `receipts`, `runs`, `session_runs`, `readers`, the
        runs that read it and a `statement`), `revisions_total`, `truncated`
        and `statement`. `key` is the memory key, the document's source URI or
        the skill's name.

        Of a revision's `runs`, `runs_readable` have a row in the namespace or
        in `run_namespaces` (each needs `viewer`; `@me` is the end user's
        personal collection), counted by grade in `grades`, by reliance in
        `reported`, `retrieved_only` and `reliance_unknown`, and listed in
        `runs_listed`; `runs_elsewhere` and `runs_ambiguous` count the rest.

        `report_id` names a problem report instead of `key` and `kind`: the
        answer is the one for the memory key or document the report is about,
        with `report` (its id, state, `target_version` and
        `resolution_revision`); a report that opens no item answers `found`
        false with a `reason`. A namespace admin also reads `reports` and
        `resolved_reports` on each revision and `reports_on_other_revisions`."""
        payload: dict[str, Any] = {
            "org": self._agent.org,
            "namespace": self._agent.namespace,
            "limit": limit,
        }
        if report_id:
            payload["report_id"] = report_id
        else:
            payload["kind"] = kind
            payload["key"] = key
        for name, at in (("since", since), ("until", until)):
            if at is not None:
                payload[name] = at.isoformat() if isinstance(at, datetime) else at
        if run_namespaces:
            payload["run_namespaces"] = list(run_namespaces)
        return await self._agent.transport.post("/v1/run.revision_runs", payload)

    async def compare_revisions(
        self,
        key: str,
        baseline: str | int,
        compared: str | int,
        kind: str = "memory",
        *,
        task_set: Mapping[str, Sequence[str]] | None = None,
        run_namespaces: Sequence[str] | None = None,
        since: datetime | str | None = None,
        until: datetime | str | None = None,
    ) -> dict[str, Any]:
        """Two revisions of one memory, document or skill of the agent's
        namespace compared by the runs each was served in [`since`, `until`)
        (30 days up to now by default, at most 190). `baseline` and `compared`
        each name a revision by one of its versions: copy it from the
        `versions` of a `revision_runs` answer (text or an integer; it is sent
        as decimal text).

        The answer holds `found`, `baseline` and `compared` (each with `runs`,
        `grades`, `pass_share` and its 95% Wilson interval
        `pass_share_interval`, the reliance counts of a memory, the duration
        quantiles, `values`: the agents, environments, models and consumers
        of its runs, and `cost`: what its runs cost in agent execution, its
        `agent_execution_usd` null where no run has a known cost),
        `served_both`, `outside_task_set`, `differs`, `cost_not_included`,
        `shared_preparation`, `suites` (for a memory, to an administrator of
        its namespace, the regression suites' result sets of the two
        contents), a `statement` and a `note`. A side holds the runs that
        were served its revision and not the other, with one row in the
        namespace or in `run_namespaces` (each needs `viewer`), inside
        `task_set`: up to 20 exact values for each of `agent`, `environment`,
        `model` and `consumer`, an empty string taking the runs that recorded
        none.

        A version the record does not hold answers `found` false with the side
        in `missing`. The answer states an association, not a cause."""
        payload: dict[str, Any] = {
            "org": self._agent.org,
            "namespace": self._agent.namespace,
            "kind": kind,
            "key": key,
            "baseline": str(baseline),
            "compared": str(compared),
        }
        if task_set:
            payload["task_set"] = {field: list(values) for field, values in task_set.items()}
        if run_namespaces:
            payload["run_namespaces"] = list(run_namespaces)
        for name, at in (("since", since), ("until", until)):
            if at is not None:
                payload[name] = at.isoformat() if isinstance(at, datetime) else at
        return await self._agent.transport.post("/v1/run.compare_revisions", payload)

    async def list(
        self,
        *,
        agent: str = "",
        session_id: str = "",
        status: str = "",
        limit: int = 50,
        memory_activity: str = "",
        grade: str = "",
        offset: int = 0,
        order_by: Literal[
            "started_desc",
            "started_asc",
            "duration_desc",
            "duration_asc",
            "relied_on_desc",
            "relied_on_asc",
        ] = "started_desc",
        q: str = "",
        served_key: str | None = None,
        served_kind: Literal["memory", "document", "skill"] = "memory",
    ) -> dict[str, Any]:
        """Runs in `order_by` order (newest first by default).

        `memory_activity="with"` keeps only runs that relied on or wrote a
        memory or went off the record, `"without"` only the others;
        `grade="ungraded"` the closed runs still owed a verdict (`"graded"`,
        `"pass"`, `"fail"` also work).
        `q` matches the goal, run id or agent, in any case; `offset` skips at
        most 100,000 runs. Filters apply before `limit`.

        `served_key` keeps only the runs whose read receipts name that item (a
        memory key, or with `served_kind` a document's source URI or a skill's
        name); the answer then carries `coverage`, and `PastTimeNotAnswered`
        is raised when it does not: a server that does not read `served_key`
        answered the unfiltered page.

        `total` is None on a full page after the first."""
        payload: dict[str, Any] = {
            "org": self._agent.org,
            "namespace": self._agent.namespace,
            "agent": agent,
            "session_id": session_id,
            "status": status,
            "limit": limit,
            "memory_activity": memory_activity,
            "grade": grade,
        }
        if offset:
            payload["offset"] = offset
        if order_by != "started_desc":
            payload["order_by"] = order_by
        if q.strip():
            payload["q"] = q
        if served_key:
            payload["served_key"] = served_key
            payload["served_kind"] = served_kind
        answer = await self._agent.transport.post("/v1/run.list", payload)
        _require_coverage("run.list", payload, answer, ("served_key",))
        return answer

    async def grade(
        self,
        grade: str,
        *,
        run_id: str = "",
        session_id: str = "",
        source: str = "caller",
        reason: str = "",
        ref: str = "",
    ) -> dict[str, Any]:
        """Record whether a closed run's result held up (`"pass"` / `"fail"`),
        usually once the verdict arrives: a maintainer confirmed the finding,
        CI passed, a reviewer rejected it. Pass `run_id` for one run or
        `session_id` for every closed run of a session. Each memory the runs
        relied on (`memories_used`) is counted against the grade. Under an
        owner-set `auto` proposal policy, the grade rejects a proposal among
        them once its failed graded runs reach `reject_after_fails`; no
        policy accepts one."""
        return await self._agent.transport.post(
            "/v1/run.grade",
            {
                "org": self._agent.org,
                "namespace": self._agent.namespace,
                "run_id": run_id,
                "session_id": session_id,
                "grade": grade,
                "source": source,
                "reason": reason,
                "ref": ref,
            },
        )


class RunScope:
    """One agent execution as an `async with` block.

        async with agent.run_scope(goal="Fix the flaky CI job") as run:
            answer = await agent.memory.ask("what broke CI last week?")
            ...
            run.final_response = "Pinned the runner image."

    `run.begin` on entry, then a `run.progress` that opens the run's turn (its
    live state reads `working` until it is idle; `progress()` reports more),
    sent beside the block, which waits on it only to send a report of its own;
    on exit `run.complete` with the keys the block's
    `memory.ask` answers cited (plus anything passed to `used()`), the version
    of each where an answer or a hit named one, status
    `completed` (or `run.status` when the block set it), `failed` on an
    exception or `cancelled` on a cancellation (either propagates after the
    ledger row is written), and outcome `positive` when memories were used on
    a clean exit, `negative` on failure, unless set explicitly, and
    `run.summary` when the block set it. Inside the block,
    writes without a run_id carry the run's, typed or through `Agent.call`
    (Session, AgentTools), and every call is labelled with it (`scope_label`).
    The ledger write is best-effort: a failed complete() never masks the
    block's own exception."""

    def __init__(self, client: RunClient, **begin_kwargs: Any) -> None:
        self._client = client
        self._begin_kwargs = begin_kwargs
        self.run_id: str = str(begin_kwargs.get("run_id") or "")
        self.used_keys: list[str] = []
        # The version the run relied on of a used key, where an answer or a hit named
        # one: the first recorded for the key.
        self.used_versions: dict[str, int] = {}
        # The keys the client put in front of the model (`delivered()`); None bounds nothing.
        self.delivered_keys: list[str] | None = None
        # The keys a memory.ask answer cited: the model read them, so they count as
        # delivered once `delivered()` bounds the credit.
        self.cited_keys: list[str] = []
        self.final_response: str = ""
        self.confidence: float = 0.0
        self.outcome: Literal["", "positive", "negative", "none"] = ""
        # How a block that ends without an exception closes the run.
        self.status: Literal["completed", "failed", "cancelled"] = "completed"
        self.metadata: dict[str, Any] = {}
        # What the run did and dropped ({"done", "dropped"}), sent with the close.
        self.summary: dict[str, Any] | None = None
        self.completed: dict[str, Any] | None = None
        self._token: Any = None
        self._t0: float = 0.0
        # The last signal_seq this scope took: each turn or wait report takes a higher one.
        self._last_seq = 0
        # The report that opens the run's turn, while it may still be in flight.
        self._turn: asyncio.Future[Any] | Future[Any] | None = None

    def used(self, *items: str | Mapping[str, Any]) -> None:
        """Name memories the run relied on (in addition to what recall cited): each a
        memory key, or a hit (a mapping with `memory_key` and `version`), which also
        names the version relied on."""
        for item in items:
            if isinstance(item, Mapping):
                self._use(str(item.get("memory_key") or ""), item.get("version"))
            else:
                self._use(item, None)

    def _use(self, key: str, version: Any) -> None:
        if not key:
            return
        if key not in self.used_keys:
            self.used_keys.append(key)
        named = _version(version)
        if named:
            self.used_versions.setdefault(key, named)

    def delivered(self, *keys: str) -> None:
        """Name memories the client put in front of the model. Once called, only the
        used keys among them and the keys an answer cited earn credit (a prompt that
        trimmed recall to fit credits what it kept), and run.complete carries only those,
        however many were shown."""
        self.delivered_keys = self.delivered_keys or []
        for k in keys:
            if k and k not in self.delivered_keys:
                self.delivered_keys.append(k)

    async def note(self, content: str, *, block_key: str = "scratchpad") -> dict[str, Any]:
        """Write the run's scratchpad block: the task's current
        state as the agent sees it. context.pack and memory.ask calls that
        carry this run_id in the body read it back before the memories; on
        memory.ask that body run_id also filters the read to the run's rows,
        and a read inside this scope sends the run as a header instead."""
        return await self._client._agent.working_memory.set(
            content, block_key=block_key, run_id=self.run_id
        )

    async def append_note(
        self, addition: str, *, block_key: str = "scratchpad", separator: str = "\n"
    ) -> dict[str, Any]:
        """Append to the run's scratchpad block."""
        return await self._client._agent.working_memory.append(
            addition, block_key=block_key, separator=separator, run_id=self.run_id
        )

    async def trace(
        self,
        /,
        actor: str,
        messages: list[dict[str, object]],
        **kwargs: Any,
    ) -> Any:
        """Write an actor's trace under the actor's identity:
        `memory.set_from_messages` with `user_id=actor` (lowercased) and
        this run's id. The extractor's dedup context is then that actor's own
        memories — another actor's plan in the context measured 0 of 9 of this
        actor's decided values stored, 9 of 9 under its own identity — and a
        namespace-wide read (the default `read_scope`) still sees every actor.
        Any `set_from_messages` keyword passes through."""
        return await self._client._agent.memory.set_from_messages(
            messages,
            user_id=str(actor).strip().lower() or None,
            run_id=self.run_id or None,
            **kwargs,
        )

    def note_cited(
        self, keys: list[str] | tuple[str, ...], versions: Sequence[Any] | None = None
    ) -> None:
        """The keys an answer cited, with the version it names for each (`versions`,
        parallel to `keys`). A server that sends no versions names none, and so does a
        list of another length than the keys: no entry of it is known to be a key's."""
        named = list(versions or [])
        if len(named) != len(keys):
            named = [None] * len(keys)
        for key, version in zip(keys, named, strict=True):
            if key:
                self.cited_keys.append(str(key))
                self._use(str(key), version)

    async def progress(
        self,
        *,
        doing: str | None = None,
        turn_open: bool | None = None,
        waiting: Literal["", "permission", "asked_in_session"] | None = None,
        last_action: str | None = None,
        repo: str | None = None,
        branch: str | None = None,
        head_sha: str | None = None,
        base_commit: str | None = None,
        task_id: str | None = None,
        checks: Sequence[Mapping[str, Any]] | None = None,
        commits: Sequence[Mapping[str, Any]] | None = None,
        pr_number: int | None = None,
    ) -> dict[str, Any] | None:
        """Report the run's live state, checks, commits and pull request (the fields of
        `RunClient.progress`; None keeps the stored value). A report of `turn_open`
        or `waiting` is stamped with a `signal_seq` above the last one this scope
        sent, so the server applies them in the order they were taken. A report
        waits for the one the scope sent on entry while that is in flight. Best
        effort: None when the report failed, never an exception."""
        signal = turn_open is not None or waiting is not None
        if self._turn is not None and not self._turn.done():
            # Until a run's first turn or wait value is stored, two reports read from one
            # row take one version and the one that lands last stands, whatever its
            # signal. The entry report is bounded by the transport's timeout and retries,
            # as this one is; `wait` leaves it running if this call is cancelled.
            await asyncio.wait({asyncio.wrap_future(self._turn)})
        return await self._report(
            signal_seq=self._next_signal() if signal else None,
            doing=doing,
            turn_open=turn_open,
            waiting=waiting,
            last_action=last_action,
            repo=repo,
            branch=branch,
            head_sha=head_sha,
            base_commit=base_commit,
            task_id=task_id,
            checks=checks,
            commits=commits,
            pr_number=pr_number,
        )

    async def check(
        self,
        name: str,
        result: Literal["pass", "fail", "error", "skipped"],
        *,
        command: str = "",
        summary: str = "",
        requirement: str = "",
        duration_ms: int = 0,
        check_id: str | None = None,
        ran_at: datetime | str | None = None,
    ) -> dict[str, Any] | None:
        """Report one check the run ran (`check(...)`, with `source` `agent`): what ran,
        how it ended, the command, a one-line `summary` and the id of the run's
        `requirement` it checks. It counts as the run's activity. Best effort, as
        `progress`: None when the report failed."""
        reported = check(
            name,
            result,
            command=command,
            summary=summary,
            requirement=requirement,
            duration_ms=duration_ms,
            check_id=check_id,
            ran_at=ran_at,
        )
        # RunScope's own report: a blocking scope's `progress` would block the loop this
        # runs on.
        return await RunScope.progress(self, checks=[reported])

    async def intent(
        self,
        *,
        paths: Sequence[str] | None = None,
        symbols: Sequence[str] | None = None,
        diff: str = "",
        summary: str = "",
        source: Literal["edited", "declared"] = "declared",
        repo: str = "",
        branch: str = "",
        subagent: str = "",
    ) -> dict[str, Any]:
        """Record what this run is changing and hear of the other active runs on the
        same code (the fields and answer of `RunClient.intent`). Unlike `progress`,
        a failure raises: the answer is what the caller asked for."""
        return await self._client.intent(
            self.run_id,
            paths=paths,
            symbols=symbols,
            diff=diff,
            summary=summary,
            source=source,
            repo=repo,
            branch=branch,
            subagent=subagent,
        )

    async def ask(
        self,
        question: str,
        options: Sequence[Mapping[str, str]],
        recommended: str,
        *,
        recommended_reason: str = "",
        context: str = "",
        links: Mapping[str, Any] | None = None,
        to: str = "",
        deadline: datetime | str | None = None,
        force: bool = False,
        idempotency_key: str = "",
    ) -> Question:
        """Ask a person on this run (`QuestionsClient.ask`) and report it as the run's
        last action. The `Question` is bound to the scope: once its `wait()` sees it
        closed, that is reported too."""
        asked = await self._client._agent.questions.ask(
            question,
            options,
            recommended,
            run_id=self.run_id,
            recommended_reason=recommended_reason,
            context=context,
            links=links,
            to=to,
            deadline=deadline,
            force=force,
            idempotency_key=idempotency_key,
        )
        asked = dataclasses.replace(asked, _scope=self)
        # RunScope's own report: a blocking scope's `progress` would block the loop this
        # runs on.
        await RunScope.progress(self, last_action="asked a question")
        return asked

    def _next_signal(self) -> int:
        """A signal_seq above the last one this scope took: the clock, in milliseconds."""
        self._last_seq = max(time.time_ns() // 1_000_000, self._last_seq + 1)
        return self._last_seq

    async def _report(self, **fields: Any) -> dict[str, Any] | None:
        """`RunClient.progress` for this run; None when it failed."""
        try:
            return await self._client.progress(self.run_id, **fields)
        except Exception:  # noqa: BLE001 — the ledger never fails the block
            return None

    def _opened(self, res: Mapping[str, Any]) -> Coroutine[Any, Any, dict[str, Any] | None]:
        """The step after `run.begin`, for the async and the blocking scope: take the
        run id and start the clock. The returned report opens the run's turn, with its
        signal taken now. The caller starts it beside the block, in a context bound to
        the run, and keeps it in `_turn`, which `progress` waits for."""
        self.run_id = str(res.get("run_id") or self.run_id)
        self._t0 = time.perf_counter()
        return self._report(turn_open=True, signal_seq=self._next_signal())

    async def __aenter__(self) -> RunScope:
        turn = self._opened(await self._client.begin(**self._begin_kwargs))
        self._token = _ACTIVE_RUN.set(self)
        # A task copies this context, so the report carries the run's label; only a report
        # of the block's own waits on it, however long its pacing, retries or answer take.
        self._turn = asyncio.ensure_future(turn)
        return self

    async def __aexit__(self, exc_type: Any, exc: Any, tb: Any) -> bool:
        if self._turn is not None:
            # The close supersedes a turn report still in flight.
            self._turn.cancel()
            self._turn = None
        if self._token is not None:
            _ACTIVE_RUN.reset(self._token)
            self._token = None
        status = self.status
        if exc_type is not None:
            status = "cancelled" if issubclass(exc_type, asyncio.CancelledError) else "failed"
        outcome = self.outcome
        if not outcome:
            if status == "failed":
                outcome = "negative"
            elif status == "completed" and self.used_keys:
                outcome = "positive"
        used, credited = list(self.used_keys), None
        if self.delivered_keys is not None:
            # Only the used keys among the delivered ones earn credit. Sending just those
            # as memories_used keeps the list within run.complete's bound and needs no
            # memories_delivered, which a server that predates it would ignore.
            shown = {k.strip() for k in (*self.delivered_keys, *self.cited_keys)}
            credited = [k for k in used if k.strip() in shown]
        sent = used if credited is None else credited
        # One version for each key sent, 0 for a key with none; no field when no key
        # has one, so a block that names no version sends the body it sent without it.
        versions: list[int | str] = [str(self.used_versions.get(k, 0)) for k in sent]
        try:
            self.completed = await self._client.complete(
                self.run_id,
                status=status,
                final_response=self.final_response,
                confidence=self.confidence,
                memories_used=sent,
                outcome=outcome,
                duration_ms=int((time.perf_counter() - self._t0) * 1000),
                metadata=self.metadata or None,
                used_versions=versions if any(v != "0" for v in versions) else None,
                summary=self.summary,
            )
        except Exception:  # noqa: BLE001 — the ledger never masks the block's outcome
            self.completed = None
        if isinstance(self.completed, dict) and credited is not None:
            # The server saw only the delivered keys: the client counts the rest.
            self.completed["undelivered"] = len(used) - len(credited)
        return False
