"""`run.intent`: record what a run is changing and answer the other active runs on the
same code.

A call names files, symbols or a diff. The rows are written first, then read back with
every other run's rows on the same keys, so of two runs that write the same file at the
same moment at least one sees the other
(docs/architecture/run-coordination.md#intents-and-overlaps). A row is keyed by the
file's repository: a caller's file in another repository of the run's repository group
is keyed by that repository. What the code index adds (the definitions a diff touches,
their callers, the files changed on trunk) is optional: each read has its own deadline,
and a read that misses it answers without that part.
"""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Awaitable, Iterable, Sequence
from dataclasses import dataclass
from datetime import datetime
from typing import Any

from server.code.app.search.priors import is_generated_file
from server.code.app.symbol.radius import Radius, intent_radius, trunk_changes
from server.code.domain.extract.py_layouts import is_vendored
from server.core.ch import get_client, own_write_reads
from server.core.datetimes import naive_utc_now_ms, to_naive_utc
from server.core.errors import RunNotYoursError
from server.memory.app.provenance import label_actor
from server.memory.domain.provenance import source_class_for
from server.observability import degradations, metrics
from server.observability.run_context import set_ledger_run
from server.settings import settings
from server.tasks.api.models_run import Overlap, RunIntentInput, RunIntentOutput, TrunkChange
from server.tasks.app import repo_ref, run_text, run_visibility
from server.tasks.app.run import _parse_metadata
from server.tasks.app.run_progress import RunCaller
from server.tasks.app.run_resolve import requested_run_id, resolve_run
from server.tasks.domain.intents import (
    INTENT_SUBAGENT_CHARS,
    INTENT_SUMMARY_CHARS,
    PATH_ROWS,
    RADIUS_ROWS,
    SYMBOL_ROWS,
    IntentHit,
    Mine,
    RepoPath,
    classify,
    excluded,
    from_code_index,
    normal_path,
    normal_symbol,
)
from server.tasks.domain.run_states import BRANCH_CHARS
from server.tasks.domain.run_text import clean
from server.tasks.domain.run_visibility import Tier
from server.tasks.domain.session_runs import is_reserved_run_id
from server.tasks.store import run_intents as intent_store
from server.tasks.store import run_state as state_store
from server.tasks.store.rows import RunIntentRow, RunStateRow

log = logging.getLogger(__name__)

# How long another run counts as live after its last activity.
LIVE_S = 3600  # not a setting: the liveness window of an overlap
# The deadlines of the code-index reads, and of both together: the plugins call this op
# before an edit, inside a hook with its own cap.
RADIUS_S = 0.25  # not a setting: the radius read's deadline inside the hook's cap
TRUNK_S = 0.15  # not a setting: the trunk read's deadline inside the hook's cap
OPTIONAL_S = 0.38  # not a setting: both reads' deadline inside the hook's cap
NOT_YOURS = "only the run's own person writes its intents; pass your own run_id"
# The tiers an overlap names the other run at.
_NAMED = (Tier.FULL, Tier.PRESENCE)


async def handle_run_intent(input: RunIntentInput) -> RunIntentOutput:
    """Record the run's intent and answer the overlaps with other live runs. A run that
    is off the record, closed, or names no repository records nothing (`cause`); another
    person's run is refused."""
    org, ns = input.org, input.namespace
    rid = requested_run_id(input.run_id)
    ch = get_client()
    with own_write_reads():
        resolved, stored = await asyncio.gather(
            resolve_run(org, ns, input.run_id),
            _fetch_state(ch, org, ns, rid),
            return_exceptions=True,
        )
    # Both reads have ended: a run the caller cannot reach answers before a failed read.
    if isinstance(resolved, BaseException):
        raise resolved
    if isinstance(stored, BaseException):
        raise stored
    set_ledger_run(resolved.run_id)
    run = resolved.row
    out = RunIntentOutput(run_id=resolved.run_id)
    if _parse_metadata(run.get("metadata")).get("off_record"):
        out.cause = "off_record"
        return out
    if run.get("status") != "active":
        out.cause = "run_not_active"
        return out
    caller = RunCaller(org)
    if stored is not None and not await caller.writes(str(stored.get("actor") or "")):
        raise RunNotYoursError(NOT_YOURS)
    repo_id = await _repo_id(org, input.repo, stored)
    if not repo_id:
        out.cause = "no_repository"
        return out

    paths = _paths(input.paths)
    symbols = list(dict.fromkeys(s for raw in input.symbols if (s := normal_symbol(raw))))
    # The same "" for a repository that is not indexed and one the caller cannot read.
    code_ns = await repo_ref.readable_code_namespace(org, repo_id, noted_as="run_intent")
    if not code_ns:
        out.cause = "repo_not_indexed"
    loop = asyncio.get_running_loop()
    deadline = loop.time() + OPTIONAL_S
    radius: Radius | None = None
    if code_ns and (input.diff or symbols):
        until = min(loop.time() + RADIUS_S, deadline)
        radius = await _radius(org, code_ns, paths, symbols, input.diff, until)
    intent = _intent(repo_id, paths, symbols, radius)
    # A declared call of a code-index reader whose run has a base: its files changed on
    # trunk since. Created here, outside the overlap read's consistency scope.
    trunk: asyncio.Task[list[dict[str, Any]]] | None = None
    base = str((stored or {}).get("base_commit") or "")
    if input.source == "declared" and code_ns and base:
        trunk = asyncio.create_task(
            _optional(
                "trunk",
                trunk_changes(org, code_ns, base, sorted({p for _, p in intent.own_paths})),
                [],
                min(loop.time() + TRUNK_S, deadline),
            )
        )
    try:
        rows = await _rows(input, run, stored, intent)
        await intent_store.insert(ch, rows)
        out.recorded = len(rows)
        out.overlaps, out.truncated = await _overlaps(
            ch,
            org,
            intent,
            rows,
            ns=resolved.namespace,
            run_id=resolved.run_id,
            caller=caller,
            person=str((stored or {}).get("actor") or "") or caller.actor,
            started=to_naive_utc((stored or {}).get("started_at") or run.get("started_at")),
            indexed=bool(code_ns),
        )
        if trunk is not None:
            out.changed_on_trunk = [TrunkChange(**c) for c in await trunk]
    finally:
        if trunk is not None and not trunk.done():
            trunk.cancel()
    return out


async def _fetch_state(ch: Any, org: str, ns: str, run_id: str) -> RunStateRow | None:
    """The run's live state; none read for no id or a reserved one, which resolve_run
    refuses."""
    if not run_id or is_reserved_run_id(run_id):
        return None
    return await state_store.fetch_state(ch, org, ns, run_id)


async def _repo_id(org: str, ref: str, stored: RunStateRow | None) -> str:
    """The repository the call names (resolved as run.progress resolves one), else the
    run's."""
    if ref.strip():
        return (await repo_ref.resolve(org, ref)).repo_id
    return str((stored or {}).get("repo_id") or "")


def _paths(raw: Iterable[str]) -> list[str]:
    """The paths an intent records: repository-relative, lockfiles, generated and vendored
    files left out, each once, at most `PATH_ROWS`."""
    kept = (p for r in raw if (p := normal_path(r)) and not _excluded(p))
    return list(dict.fromkeys(kept))[:PATH_ROWS]


def _excluded(path: str) -> bool:
    return excluded(path, generated=is_generated_file, vendored=is_vendored)


async def _radius(
    org: str, code_ns: str, paths: list[str], symbols: list[str], diff: str, until: float
) -> Radius | None:
    """What the change touches and its callers, by `until`; None past it or when the read
    fails. The read leaves out what `_intent` drops (a definition in an excluded file, a
    name past `SYMBOL_ROWS`), so its callers never take part of the cap. A caller read
    that reached its cap is noted: its callers are a floor."""
    read = intent_radius(
        org,
        code_ns,
        paths,
        symbols,
        diff,
        caller_limit=RADIUS_ROWS,
        name_limit=SYMBOL_ROWS,
        excluded=_excluded,
    )
    radius = await _optional("callers", read, None, until)
    if radius is not None and radius.capped:
        degradations.partial("run_intent", "callers_capped")
    return radius


async def _optional[T](part: str, read: Awaitable[T], empty: T, until: float) -> T:
    """`read`'s answer by `until` (the loop's clock), else `empty` with the part noted."""
    try:
        async with asyncio.timeout_at(until):
            return await read
    except TimeoutError:
        degradations.partial("run_intent", f"{part}_timeout")
        return empty
    except Exception as e:  # noqa: BLE001 — a code-index read never fails run.intent
        log.warning("run.intent: the %s read failed: %s", part, e)
        degradations.partial("run_intent", f"{part}_failed", e)
        return empty


@dataclass(frozen=True, slots=True)
class _Intent:
    """What the call records: the keyed path, symbol and radius rows, and the same as the
    classifier reads them."""

    repo_id: str
    paths: list[str]
    # (definition path, qualified name); path "" for a name the index does not place
    symbols: list[tuple[str, str]]
    # (caller repo_id, caller path, qualified name it calls)
    callers: list[tuple[str, str, str]]
    mine: Mine

    @property
    def own_paths(self) -> frozenset[RepoPath]:
        return self.mine.paths | self.mine.def_paths


def _intent(repo_id: str, paths: list[str], symbols: list[str], radius: Radius | None) -> _Intent:
    """The rows' keys: the files named, each touched or declared symbol at its definition,
    and each caller of one, cut to the per-kind caps. Excluded files are left out
    wherever they appear: a symbol defined in one, and so its callers, too. A caller
    is kept only of a symbol the call records."""
    touched = radius.touched if radius is not None else [(s, "") for s in symbols]
    named = [(p, s) for s, p in touched if s and not (p and _excluded(p))][:SYMBOL_ROWS]
    kept = {s for _, s in named}
    callers = [
        c for c in (radius.callers if radius else []) if c[2] in kept and not _excluded(c[1])
    ]
    callers = list(dict.fromkeys(callers))[:RADIUS_ROWS]
    caller_paths: dict[RepoPath, set[str]] = {}
    for crepo, cpath, called in callers:
        caller_paths.setdefault((crepo, cpath), set()).add(called)
    mine = Mine(
        paths=frozenset((repo_id, p) for p in paths),
        def_paths=frozenset((repo_id, p) for p, _ in named if p),
        symbols=frozenset((repo_id, s) for _, s in named),
        caller_paths={k: frozenset(v) for k, v in caller_paths.items()},
    )
    return _Intent(repo_id, paths, named, callers, mine)


async def _rows(
    input: RunIntentInput, run: Any, stored: RunStateRow | None, intent: _Intent
) -> list[RunIntentRow]:
    """The intent rows with the run's identity, the caller's principal, the branch the
    call or the run names, and on a declared call its summary (blacklist-masked)."""
    org, ns = input.org, input.namespace
    summary = ""
    if input.source == "declared" and input.summary.strip():
        texts, _ = await run_text.masked(
            org, ns, {"summary": (input.summary, INTENT_SUMMARY_CHARS)}
        )
        summary = texts["summary"]
    now = naive_utc_now_ms()
    actor = label_actor()
    source_class = source_class_for(default="observed" if input.source == "edited" else "asserted")
    branch = clean(input.branch, BRANCH_CHARS) or str((stored or {}).get("branch") or "")
    subagent = clean(input.subagent, INTENT_SUBAGENT_CHARS)

    def row(repo_id: str, path: str, symbol: str, kind: str) -> RunIntentRow:
        return RunIntentRow(
            org=org,
            repo_id=repo_id,
            path=path,
            symbol=symbol,
            namespace=ns,
            run_id=str(run["run_id"]),
            source=input.source,
            kind=kind,
            agent=str(run.get("agent") or ""),
            user_id=str(run.get("user_id") or "-"),
            session_id=str(run.get("session_id") or "-"),
            actor=actor,
            source_class=source_class,
            branch=branch,
            summary=summary,
            subagent=subagent,
            first_seen=now,
            last_seen=now,
        )

    return [
        *(row(intent.repo_id, p, "", "path") for p in intent.paths),
        *(row(intent.repo_id, p, s, "symbol") for p, s in intent.symbols),
        *(row(crepo, cpath, s, "radius") for crepo, cpath, s in intent.callers),
    ]


async def _overlaps(
    ch: Any,
    org: str,
    intent: _Intent,
    rows: Sequence[RunIntentRow],
    *,
    ns: str,
    run_id: str,
    caller: RunCaller,
    person: str,
    started: datetime | None,
    indexed: bool,
) -> tuple[list[Overlap], bool]:
    """The overlaps of run `(ns, run_id)`'s `rows` with other live runs the caller may
    see, the closest first, at most `OVERLAPS`, and whether the overlap read was cut.
    Another run of `person` (this run's person) on the same branch that is silent since
    `started` is left out (`_quiet_twin`). Unless the caller reads the repository's code
    index (`indexed`), the rows only a read of that index writes are left out: any of
    them would show that the repository is indexed."""
    if not rows:
        return [], False
    # The files `classify` matches: each row's own (repo_id, path).
    files = list(dict.fromkeys((r["repo_id"], r["path"]) for r in rows if r["path"]))
    # Another run's unresolved symbol meets only a symbol this run changes, in its
    # repository (`classify`).
    symbols = list(dict.fromkeys(s for _, s in intent.symbols))
    # Sequentially consistent: another run's rows written a moment ago are read.
    with own_write_reads():
        found, cut = await intent_store.overlap_hits(
            ch, org, intent.repo_id, files, symbols, ns=ns, run_id=run_id, live_s=LIVE_S
        )
    if cut:
        degradations.partial("run_intent", "overlap_rows_cut")
    if not indexed:
        found = [r for r in found if not from_code_index(str(r["kind"]), str(r["path"]))]
    hits = [_hit(r) for r in found]
    pairs = classify(intent.mine, hits)
    if not pairs:
        return [], cut
    others = list(dict.fromkeys(p.other for p in pairs))
    states = {
        (str(s["namespace"]), str(s["run_id"])): s
        for s in await state_store.states_of(ch, org, others, live_within_s=LIVE_S)
    }
    branch = rows[0]["branch"]
    kept = [
        p
        for p in pairs
        if p.other in states and not _quiet_twin(states[p.other], person, branch, started)
    ]
    tiers = await run_visibility.tiers(
        org,
        (run_visibility.tier_input(states[o]) for o in {p.other for p in kept}),
        scope=settings.run_presence_scope,
    )
    # The people of the runs an overlap names: which of them is the caller.
    named = {str(states[o].get("actor") or "") for o, t in tiers.items() if t in _NAMED}
    own = {actor for actor in named if await caller.owns(actor)}
    overlaps: list[Overlap] = []
    for shown in run_visibility.seen_overlaps(
        kept, states, tiers, own=own, summaries=_summaries(found)
    ):
        overlap = Overlap.model_validate(shown)
        overlaps.append(overlap)
        tier = "hidden" if overlap.hidden else "presence" if overlap.presence_only else "full"
        metrics.record_run_intent_overlap(kind=overlap.kind, tier=tier)
    return overlaps, cut


def _hit(row: dict[str, Any]) -> IntentHit:
    return IntentHit(
        repo_id=str(row["repo_id"]),
        path=str(row["path"]),
        symbol=str(row["symbol"]),
        namespace=str(row["namespace"]),
        run_id=str(row["run_id"]),
        kind=str(row["kind"]),
        seen_last=to_naive_utc(row["seen_last"]),
    )


def _quiet_twin(state: RunStateRow, actor: str, branch: str, started: datetime | None) -> bool:
    """Whether another run is this person's on this branch and silent since this run
    began: the same work picked up again, not a second run on it."""
    last = to_naive_utc(state.get("last_activity_at"))
    return (
        str(state.get("actor") or "") == actor
        and str(state.get("branch") or "") == branch
        and started is not None
        and last is not None
        and last < started
    )


def _summaries(rows: Iterable[dict[str, Any]]) -> dict[tuple[str, str], str]:
    """Each other run's declared summary: that of its most recently seen key that has one.
    The rows come from two statements, each read a slice at a time, so their order is
    not that of `seen_last`."""
    newest: dict[tuple[str, str], tuple[datetime, str]] = {}
    for r in rows:
        if not (text := str(r.get("o_summary") or "")):
            continue
        run, seen = (str(r["namespace"]), str(r["run_id"])), to_naive_utc(r["seen_last"])
        if run not in newest or seen > newest[run][0]:
            newest[run] = (seen, text)
    return {run: text for run, (_, text) in newest.items()}
