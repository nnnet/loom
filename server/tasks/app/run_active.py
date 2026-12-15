"""`run.active`: the active runs of the namespaces a caller reads, each with the state
computed from its live state, its run row and its checks, the caller's own runs first;
and, by repository, the presence of the active runs of other namespaces.

One read of `loom.run_state` by the namespaces' key prefix answers the candidate rows,
newest activity first. With `pr_number`, the candidates are instead the runs linked to
that pull request (`run_links.for_prs`) in every namespace the caller reads, and their
live-state rows are read by run. With `repos` or `my_repos`, a second read answers the
active runs of every other namespace in those repositories whose person chose presence,
for each repository the caller maintains (or reads, under
`LOOM_RUN_PRESENCE_SCOPE=readers`); each is tiered as soon as it is read
(`run_visibility`), and of one the caller does not read only its presence facts are kept.
The two reads run side by side unless `my_repos` takes the repositories from the first; a
call with `pr_number` or `task_id` reads no presence and asks no grant for it. The scope
is read once per call, so its tiers and its `presence_scope` agree. Sliced reads follow,
side by side: `agent_runs` gives each run's status (the truth for open or closed, which a
build that predates live state writes alone), start, goal and working directory, a run
shown as presence read apart with no free text (`PRESENCE_HEAD_COLUMNS`), `run_checks`
the check summaries that the state and the row show, and `loom.tasks` the open questions
of the runs and the tasks their rows name that wait on a person (`run_waits`). With
`with_intents`, the listed runs' intents and overlaps (`run_board`). No statement reads
`loom.agent_events`.
"""

from __future__ import annotations

import asyncio
from collections import Counter
from collections.abc import Collection, Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Any, NamedTuple, cast

from pydantic import TypeAdapter

from server.code.app import run_links
from server.code.app.call_identity import own_actor_spellings
from server.core.ch import get_client
from server.core.datetimes import iso_utc_ms, naive_utc_now_ms
from server.core.errors import OneRepoRequiredError, ValidationError
from server.knowledge.app.readable import readable_subset
from server.memory.domain.trust import fold_principal
from server.observability import metrics
from server.observability.budget_shape import note_budget_shape
from server.settings import settings
from server.tasks.api.models_run import (
    ActiveRun,
    PresenceCause,
    RepoRead,
    RunActiveInput,
    RunActiveOutput,
)
from server.tasks.app import linked_runs, repo_ref, run_board, run_visibility
from server.tasks.app.run_progress import WAIT_KEYS, RunWaits, run_waits, state_facts
from server.tasks.app.run_visibility import NO_REACH, RepoReach
from server.tasks.domain.repo_ref import NO_REPO, RepoRef
from server.tasks.domain.run_states import (
    CLOSED_STATUSES,
    CLOSED_WITHIN_ANY,
    STATE_ORDER,
    CheckSummary,
    Reason,
    StateFacts,
    StateLabel,
    Waits,
    check_summaries,
    check_summary_views,
    oldest_question,
    state_of,
)
from server.tasks.domain.run_visibility import PresenceScope, Tier, project_active
from server.tasks.store import run_checks as checks_store
from server.tasks.store import run_state as state_store
from server.tasks.store import runs as runs_store
from server.tasks.store.rows import OpenCountRow, RunStateRow

type Pair = tuple[str, str]

# The answer's runs, built as dicts and validated once.
_RUNS = TypeAdapter(list[ActiveRun])
# The slices of a pairs read in flight at once.
_SLICES_AT_ONCE = 4  # not a setting: one request's fan-out; the ClickHouse pool bounds the total
# The tiers a listed run is shown at; a run at any other is not listed, nor counted.
_LISTED = (Tier.FULL, Tier.PRESENCE)
# The repositories of the caller's own runs `my_repos` asks for at most, those of the
# most recently active first: a person works in a few, and the presence read binds them
# in one field.
MY_REPOS = 100  # not a setting: bounds the presence read's repository list
# What a run without an open question or a blocked task waits on.
_NO_WAITS = RunWaits(Waits(), ())


@dataclass(frozen=True, slots=True)
class _Plan:
    """What a call reads: its namespaces, the caller's spellings, the actors and
    repository ids it keeps, the repositories it names, the repository of its pull
    request, and its idle window.
    `matches_none` when a filter can match no run: `mine` that leaves no actor, or
    repositories that name no id."""

    namespaces: list[str]
    own: frozenset[str]
    actors: list[str]
    repo_ids: list[str]
    refs: list[tuple[str, RepoRef]]
    idle_s: int
    matches_none: bool
    pr_repo: RepoRef = NO_REPO


class _Found(NamedTuple):
    """The runs of other namespaces a presence read keeps, each with its tier, and
    whether the read was cut."""

    rows: list[RunStateRow]
    tiers: dict[Pair, Tier]
    truncated: bool
    # The same runs' `WAIT_KEYS`, kept apart for the waits read: a presence row drops its
    # task, which a task blocked on a person is read by.
    waited: list[RunStateRow]


@dataclass(frozen=True, slots=True)
class _Presence:
    """The repositories asked for, with the caller's audience on each and why their
    presence was not read, and what the presence read found."""

    read: list[RepoRead]
    found: _Found


@dataclass(frozen=True, slots=True)
class _Listed:
    """A run that passes the call's filters, with its state, its tier and what its
    `ActiveRun` is built from once the cut to `limit` keeps it."""

    stored: RunStateRow
    head: Mapping[str, Any]
    facts: StateFacts
    summaries: Sequence[CheckSummary]
    waits: Waits
    # The rows of its open questions, one a namespace they wait in.
    questions: Sequence[OpenCountRow]
    label: StateLabel
    reason: Reason
    since: datetime
    own: bool
    tier: Tier


async def handle_run_active(input: RunActiveInput) -> RunActiveOutput:
    now = naive_utc_now_ms()
    scope = settings.run_presence_scope
    plan = await _plan(input)
    runs: list[dict[str, Any]] = []
    truncated = False
    if plan.matches_none:
        presence = await _presence(input, plan, [], scope, read=False)
    else:
        rows, truncated, presence = await _candidates(input, plan, scope)
        found = presence.found
        tiers = dict.fromkeys(map(_pair, rows), Tier.FULL) | found.tiers
        waited = [*rows, *found.waited]
        rows = [*rows, *found.rows]
        heads, checks, waits = await _reads(input, rows, tiers, waited)
        listed, cut = _build(input, plan, rows, heads, checks, waits, tiers, now)
        readable = await _question_namespaces(input, plan, listed)
        runs, board_cut = await _views(input, plan, listed, scope, readable)
        truncated = truncated or cut or found.truncated or board_cut
    for tier, states in _tally(runs).items():
        metrics.record_run_active_rows(states, tier=tier)
    return RunActiveOutput(
        runs=_RUNS.validate_python(runs),
        truncated=truncated,
        namespaces_read=plan.namespaces,
        repos_read=presence.read,
        presence_scope=scope,
        generated_at=iso_utc_ms(now),
    )


async def _plan(input: RunActiveInput) -> _Plan:
    """The call's namespaces (its own and each named one the caller may read), the
    caller's spellings, the actors and repository ids it keeps, and its idle window.
    422, after the gate, for a pull request without exactly one repository, and for
    closed runs of more than a day without a task or a pull request."""
    if input.pr_number and len(input.repos) != 1:
        raise OneRepoRequiredError("name exactly one repository with pr_number")
    if input.closed_within_seconds > CLOSED_WITHIN_ANY and not (input.task_id or input.pr_number):
        raise ValidationError(
            f"closed_within_seconds above {CLOSED_WITHIN_ANY} needs task_id or pr_number"
        )
    namespaces, spellings, refs = await asyncio.gather(
        readable_subset(input.org, input.namespace, input.namespaces),
        own_actor_spellings(input.org),
        asyncio.gather(*(repo_ref.resolve(input.org, ref) for ref in input.repos)),
    )
    own = frozenset(spellings)
    actors = {fold_principal(actor) for actor in input.actors}
    if input.mine:
        actors = actors & own if actors else set(own)
    repo_ids = sorted({ref.repo_id for ref in refs if ref.repo_id})
    idle_s = input.stuck_idle_seconds
    return _Plan(
        namespaces=namespaces,
        own=own,
        actors=sorted(actors),
        repo_ids=repo_ids,
        refs=list(zip(input.repos, refs, strict=True)),
        idle_s=settings.run_stuck_idle_seconds if idle_s is None else idle_s,
        matches_none=(input.mine and not actors) or (bool(input.repos) and not repo_ids),
        pr_repo=refs[0] if input.pr_number else NO_REPO,
    )


async def _rows(input: RunActiveInput, plan: _Plan) -> tuple[list[RunStateRow], bool]:
    """The candidate live-state rows, newest activity first, and whether more matched
    than one call reads."""
    if input.pr_number:
        return await _linked_rows(input, plan), False
    rows = await state_store.namespace_states(
        get_client(),
        input.org,
        plan.namespaces,
        closed_within_s=input.closed_within_seconds,
        task_id=input.task_id,
        clients=input.clients,
        actors=plan.actors,
        repo_ids=plan.repo_ids,
    )
    return rows[: state_store.FLEET_ROWS], len(rows) > state_store.FLEET_ROWS


async def _linked_rows(input: RunActiveInput, plan: _Plan) -> list[RunStateRow]:
    """The live-state rows of the runs linked to pull request `pr_number` of the call's
    one repository, in every namespace the caller reads, read by run whatever their
    status; a run whose row has expired is built from its links (`_from_links`). The
    task, client and actor filters apply as the fleet read binds them. A run in a
    namespace the caller may not read is left out and not counted. Of a repository whose
    code namespace the caller may not read, only the runs that named the pull request
    themselves are linked to it: the resolver links the others from that repository's PR
    history, which would tell the caller its pull requests, as `run.get` keeps from it."""
    org, repo = input.org, plan.pr_repo
    links, code_ns = await asyncio.gather(
        run_links.for_prs(org, repo.repo_id, [input.pr_number]),
        repo_ref.readable_code_namespace(org, repo.repo_id, noted_as="run_active"),
    )
    if not code_ns:
        links = [link for link in links if link["link_source"] == "explicit"]
    readable = await linked_runs.readable_of(org, (str(link["namespace"]) for link in links))
    linked = {_pair(link): link for link in links if link["namespace"] in readable}
    if not linked:
        return []
    states = await state_store.states_of(get_client(), org, list(linked))
    stored = {_pair(row): row for row in states}
    rows = [stored.get(pair) or _from_links(link, repo) for pair, link in linked.items()]
    return [row for row in rows if _passes_filters(row, input, plan)]


def _from_links(link: Mapping[str, Any], repo: RepoRef) -> RunStateRow:
    """The live-state row of a linked run that has none, in the pull request's
    repository: its person and client as its links on the pull request hold them. Its
    run row gives its identity, status and times; it has no live signal."""
    return {
        "namespace": str(link["namespace"]),
        "run_id": str(link["run_id"]),
        "actor": str(link.get("link_actor") or ""),
        "client": str(link.get("link_client") or ""),
        "repo_id": repo.repo_id,
        "repo_name": repo.name,
    }


def _passes_filters(row: RunStateRow, input: RunActiveInput, plan: _Plan) -> bool:
    """Whether a linked run passes the task, client and actor filters `namespace_states`
    binds, compared as that read compares them."""
    return (
        (not input.task_id or row.get("task_id") == input.task_id)
        and (not input.clients or row.get("client") in input.clients)
        and (not plan.actors or row.get("actor") in plan.actors)
    )


async def _candidates(
    input: RunActiveInput, plan: _Plan, scope: PresenceScope
) -> tuple[list[RunStateRow], bool, _Presence]:
    """The namespaces' rows, whether more matched than one call reads, and the presence
    read. The presence read needs the rows only for `my_repos`, and a call with
    `pr_number` reads none; otherwise the namespace read runs beside it as a task, while
    the presence read runs in the request's own context, which keeps the grant verdicts
    and the budget shape it notes."""
    if input.my_repos or input.pr_number:
        rows, truncated = await _rows(input, plan)
        return rows, truncated, await _presence(input, plan, rows, scope, read=True)
    namespace_read = asyncio.create_task(_rows(input, plan))
    try:
        presence = await _presence(input, plan, [], scope, read=True)
        rows, truncated = await namespace_read
    finally:
        # A presence read that failed leaves the namespace read running: stop it, and
        # take whatever it ended with so no failure of it goes unretrieved.
        namespace_read.cancel()
        await asyncio.gather(namespace_read, return_exceptions=True)
    return rows, truncated, presence


def _asked(plan: _Plan, rows: Sequence[RunStateRow], my_repos: bool) -> dict[str, str]:
    """The repositories whose presence the call asks for, each with the name it is shown
    by until the registry names it: those `repos` resolve to, as sent, and with `my_repos`
    those of the caller's own active runs (the first `MY_REPOS`, newest activity first),
    as the run reported it."""
    asked = {ref.repo_id: sent for sent, ref in plan.refs if ref.repo_id}
    if not my_repos:
        return asked
    mine: dict[str, str] = {}
    for row in rows:
        rid = str(row.get("repo_id") or "")
        if rid and row.get("status") == "active" and str(row.get("actor") or "") in plan.own:
            mine.setdefault(rid, str(row.get("repo_name") or ""))
            if len(mine) == MY_REPOS:
                break
    return asked | {rid: name for rid, name in mine.items() if rid not in asked}


async def _presence(
    input: RunActiveInput,
    plan: _Plan,
    rows: Sequence[RunStateRow],
    scope: PresenceScope,
    *,
    read: bool,
) -> _Presence:
    """The repositories the call asks for presence in (`repos`, `my_repos`) with the
    caller's audience on each and, with `read`, the active runs of other namespaces in
    those the caller maintains, or reads under scope `readers`, each with its tier. None
    under scope `off`, nor for a call that filters by pull request or task, facts
    presence does not show; none of these asks a grant. Without `read` the call's filters
    match no run, so none of another namespace either."""
    asked = _asked(plan, rows, input.my_repos)
    unnamed = [sent for sent, ref in plan.refs if not ref.repo_id]
    unread = _call_cause(input, scope)
    reach = {} if unread else await run_visibility.audiences(input.org, asked)
    causes = {rid: unread or _cause(reach.get(rid, NO_REACH), scope) for rid in asked}
    kept = sorted(rid for rid, cause in causes.items() if not cause)
    found = _Found([], {}, False, [])
    if read and kept:
        found = await _read_presence(input, plan, kept, scope)
    listed = [
        _repo_read(name, rid, reach.get(rid, NO_REACH), causes[rid]) for rid, name in asked.items()
    ]
    listed += [_repo_read(sent, "", NO_REACH, "no_access") for sent in unnamed]
    return _Presence(read=listed, found=found)


async def _read_presence(
    input: RunActiveInput, plan: _Plan, repo_ids: list[str], scope: PresenceScope
) -> _Found:
    """The runs of other namespaces in `repo_ids`, each tiered at once under `scope`: a
    run at no listed tier is dropped there, and one shown as presence keeps its
    `PRESENCE_STATE_COLUMNS` alone, so no free text of it is held past this point, with
    its `WAIT_KEYS` kept apart for the waits read. The request is priced as shape
    `presence`."""
    note_budget_shape("presence")
    found = await state_store.repo_states(
        get_client(),
        input.org,
        repo_ids,
        exclude_nss=plan.namespaces,
        clients=input.clients,
        actors=plan.actors,
    )
    kept = found[: state_store.PRESENCE_ROWS]
    tiers = await run_visibility.tiers(input.org, map(run_visibility.tier_input, kept), scope=scope)
    listed = [row for row in kept if tiers[_pair(row)] in _LISTED]
    rows = [row if tiers[_pair(row)] is Tier.FULL else _presence_facts(row) for row in listed]
    return _Found(
        rows=rows,
        tiers={_pair(row): tiers[_pair(row)] for row in rows},
        truncated=len(found) > state_store.PRESENCE_ROWS,
        waited=[_only(row, WAIT_KEYS) for row in listed],
    )


def _presence_facts(row: Mapping[str, Any]) -> RunStateRow:
    """What a run shown as presence keeps of its live-state row."""
    return _only(row, state_store.PRESENCE_STATE_COLUMNS)


def _only(row: Mapping[str, Any], keys: Sequence[str]) -> RunStateRow:
    return cast("RunStateRow", {k: row[k] for k in keys if k in row})


def _call_cause(input: RunActiveInput, scope: PresenceScope) -> PresenceCause:
    """Why the call reads no repository's presence, whatever the caller's audience; ""
    when it may read some."""
    if scope == "off":
        return "scope_off"
    if input.pr_number:
        return "pr_filter"
    return "task_filter" if input.task_id else ""


def _cause(reach: RepoReach, scope: PresenceScope) -> PresenceCause:
    """Why a repository's presence is not read for the caller's audience on it; "" when
    it is."""
    if reach.unread:
        return "registry_unread"
    if reach.audience == "maintainer" or (reach.audience == "reader" and scope == "readers"):
        return ""
    return "not_maintainer" if reach.audience == "reader" else "no_access"


def _repo_read(name: str, repo_id: str, reach: RepoReach, cause: PresenceCause) -> RepoRead:
    """A repository the call asked for: the registry's name when the caller reads it, else
    the name the call or the caller's own run gave."""
    return RepoRead(repo=reach.name or name, repo_id=repo_id, audience=reach.audience, cause=cause)


async def _reads(
    input: RunActiveInput,
    rows: Sequence[RunStateRow],
    tiers: Mapping[Pair, Tier],
    waited: Sequence[RunStateRow],
) -> tuple[dict[Pair, dict[str, Any]], dict[Pair, list[CheckSummary]], dict[Pair, RunWaits]]:
    """Each row's run row head, by `(namespace, run_id)`, with the run's identity for the
    runs of a pull request; the check summaries of the rows whose state or display reads
    them: the runs that reported live state, and the closed ones (an active run with no
    live state reads `unknown` whatever its checks); and what each run of `waited` (the
    same runs, a presence row with the task columns its presence facts drop) waits on. A
    run shown as presence is read with no free text (`PRESENCE_HEAD_COLUMNS`). The run
    row, read alongside, decides which runs are active, so every row's waits are read: a
    closed live-state row, a candidate only with a closed window or a pull request, is
    active by its run row alone when a build that predates live state began it again."""
    ch, org = get_client(), input.org
    linked = bool(input.pr_number)
    checked = [_pair(r) for r in rows if r.get("live_signal_at") or r.get("status") != "active"]
    full = [_pair(r) for r in rows if tiers[_pair(r)] is Tier.FULL]
    shown = [_pair(r) for r in rows if tiers[_pair(r)] is not Tier.FULL]
    reads = [
        runs_store.run_heads(ch, org, pairs, columns=columns, concurrency=_SLICES_AT_ONCE)
        for pairs, columns in (
            (full, runs_store.LINKED_HEAD_COLUMNS if linked else runs_store.ACTIVE_HEAD_COLUMNS),
            (shown, runs_store.PRESENCE_HEAD_COLUMNS),
        )
        if pairs
    ]
    summaries, waits, *heads = await asyncio.gather(
        checks_store.summaries(ch, org, checked, concurrency=_SLICES_AT_ONCE),
        run_waits(ch, org, waited, concurrency=_SLICES_AT_ONCE),
        *reads,
    )
    by_pair = {_pair(head): head for part in heads for head in part}
    return by_pair, check_summaries(summaries), waits


def _build(
    input: RunActiveInput,
    plan: _Plan,
    rows: Sequence[RunStateRow],
    heads: Mapping[Pair, Mapping[str, Any]],
    checks: Mapping[Pair, Sequence[CheckSummary]],
    waits: Mapping[Pair, RunWaits],
    tiers: Mapping[Pair, Tier],
    now: datetime,
) -> tuple[list[_Listed], bool]:
    """The runs to list, sorted and cut to `limit`, and whether the cut left any out:
    each row whose run row remains (an erased run has none), with the status the run row
    holds and, while active, what it waits on, kept while active or closed inside the
    call's window, and in a state the call asks for. The caller's own runs come first,
    then each state group of `STATE_ORDER`, each by last activity, newest first."""
    listed: list[_Listed] = []
    for stored in rows:
        head = heads.get(_pair(stored))
        if head is None:
            continue
        facts = state_facts(head, stored)
        if not _in_window(facts, now, input.closed_within_seconds):
            continue
        summaries = checks.get(_pair(stored), [])
        # A closed run reads its close, and lists no open question.
        closed = facts.status in CLOSED_STATUSES
        wait = _NO_WAITS if closed else waits.get(_pair(stored), _NO_WAITS)
        label, reason, since = state_of(
            facts,
            summaries,
            wait.waits,
            now,
            idle_s=plan.idle_s,
            streak_n=settings.run_stuck_fail_streak,
        )
        if input.states and label not in input.states:
            continue
        listed.append(
            _Listed(
                stored=stored,
                head=head,
                facts=facts,
                summaries=summaries,
                waits=wait.waits,
                questions=wait.questions,
                label=label,
                reason=reason,
                since=since,
                own=str(stored.get("actor") or "") in plan.own,
                tier=tiers[_pair(stored)],
            )
        )
    # Two stable sorts: newest activity first, then by group, which keeps that order.
    listed.sort(key=lambda run: run.facts.last_activity_at, reverse=True)
    listed.sort(key=lambda run: (0 if run.own else 1, STATE_ORDER[run.label]))
    return listed[: input.limit], len(listed) > input.limit


async def _question_namespaces(
    input: RunActiveInput, plan: _Plan, listed: Sequence[_Listed]
) -> set[str]:
    """The namespaces whose open questions an answer may name (`oldest_question`): the
    call's, and those of the questions of the runs shown in full that the caller reads
    besides, checked in one `readable_subset` call. Listing a run does not make its
    namespace one of them: a pull request's run in a namespace outside the call's is
    checked with the rest, and a run shown as presence names no question. A question
    asked with `to` waits in its inbox owner's namespace, which the caller may not read:
    it counts in `open_questions` and is never named."""
    read = set(plan.namespaces)
    full = (run for run in listed if run.tier is Tier.FULL)
    others = sorted({str(q["namespace"]) for run in full for q in run.questions} - read)
    if others:
        read.update(await readable_subset(input.org, input.namespace, others))
    return read


def _in_window(facts: StateFacts, now: datetime, window_s: int) -> bool:
    """Whether a run is listed by its status: active, or closed within `window_s`
    seconds. A run its run row closed is judged by that close, whatever its live state
    says."""
    if facts.status not in CLOSED_STATUSES:
        return True
    closed = facts.closed_at
    return window_s > 0 and closed is not None and closed >= now - timedelta(seconds=window_s)


async def _views(
    input: RunActiveInput,
    plan: _Plan,
    listed: Sequence[_Listed],
    scope: PresenceScope,
    readable: Collection[str],
) -> tuple[list[dict[str, Any]], bool]:
    """The `ActiveRun` of each run the cut keeps, projected to its tier, and whether the
    intents read was cut: with `with_intents` each carries its intents, and the caller's
    own runs who sees them."""
    intents: dict[Pair, dict[str, Any]] = {}
    cut = False
    if input.with_intents and listed:
        intents, cut = await run_board.board_intents(
            input.org,
            {
                _pair(run.stored): run_board.BoardRun(run.stored, run.tier, run.facts.started_at)
                for run in listed
            },
            namespaces=plan.namespaces,
            own=plan.own,
            scope=scope,
        )
    views = [
        project_active(
            _view(input, run, intents.get(_pair(run.stored)), scope, readable),
            run.tier,
            own=run.own,
        )
        for run in listed
    ]
    return [view for view in views if view is not None], cut


def _view(
    input: RunActiveInput,
    run: _Listed,
    intents: dict[str, Any] | None,
    scope: PresenceScope,
    readable: Collection[str],
) -> dict[str, Any]:
    """The whole `ActiveRun` of a run listed, before its tier's projection: its identity
    and live state, its goal, its state, its checks, its open questions (counted wherever
    they wait and, on a run shown in full, the oldest named only in a `readable`
    namespace), whether it is the caller's own, its intents when asked for, on the
    caller's own runs shown in full its working directory and who sees it under `scope`,
    and, with `pr_number`, the pull request it is linked to. A run with no live-state row
    takes its identity from its run row."""
    stored, head, facts = run.stored, run.head, run.facts
    closed = facts.status in CLOSED_STATUSES
    whole_own = run.own and run.tier is Tier.FULL
    return {
        "run_id": stored["run_id"],
        "namespace": stored["namespace"],
        "agent": stored.get("agent") or head.get("agent") or "",
        "client": stored.get("client") or head.get("environment") or "",
        "actor": stored.get("actor") or "",
        "user_id": stored.get("user_id") or head.get("user_id") or "-",
        "session_id": stored.get("session_id") or head.get("session_id") or "-",
        "repo": stored.get("repo_name") or "",
        "repo_id": stored.get("repo_id") or "",
        "branch": stored.get("branch") or "",
        "head_sha": stored.get("head_sha") or "",
        "task_id": stored.get("task_id") or "",
        "goal": head.get("goal_head") or "",
        "doing": stored.get("doing") or "",
        "last_action": stored.get("last_action") or "",
        "state": run.label,
        "reason": run.reason,
        "state_since": iso_utc_ms(run.since),
        "last_activity_at": iso_utc_ms(facts.last_activity_at),
        "started_at": iso_utc_ms(facts.started_at),
        "closed_at": iso_utc_ms(facts.closed_at) if closed else "",
        "checks": check_summary_views(run.summaries),
        "presence_only": False,
        "intents": intents,
        "open_questions": run.waits.open_questions,
        "oldest_question": oldest_question(run.questions, readable)
        if run.tier is Tier.FULL
        else None,
        "own": run.own,
        "cwd": (head.get("cwd") or None) if whole_own else None,
        "visible_to": run_visibility.visible_for(
            input.org, str(stored["namespace"]), stored, scope=scope
        )
        if whole_own
        else None,
        "pr_numbers": [input.pr_number] if input.pr_number else None,
    }


def _tally(runs: Sequence[Mapping[str, Any]]) -> dict[str, Counter[str]]:
    """The runs answered by tier (`full`, `presence`) and state."""
    out: dict[str, Counter[str]] = {}
    for run in runs:
        tier = Tier.PRESENCE if run.get("presence_only") else Tier.FULL
        out.setdefault(tier.value, Counter())[str(run["state"])] += 1
    return out


def _pair(row: Mapping[str, Any]) -> Pair:
    return str(row["namespace"]), str(row["run_id"])
