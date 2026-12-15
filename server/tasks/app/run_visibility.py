"""The caller against runs outside the namespaces a read names: the caller's audience on
each repository, the tier of each run, the other run an overlap names, and who sees the
caller's own run.

`run.active` and `run.intent` read runs by repository, whatever their namespace, and
answer each through `tiers`, `seen_overlaps` and the projections of
`server/tasks/domain/run_visibility.py`.
The audience is decided per repository with `row_reach` on its trunk code namespace,
never with `code_reach`, which checks every code namespace the caller reads. Both are
decided once per request (the request's work bag holds the verdicts) and never cached
across requests, so a grant change is seen by the next request. A verdict that could not
be verified counts as no, and is named in `degraded`
(`identity: run_visibility_unverified`). The presence scope is passed in, read once by
the request, so every tier of one answer is decided under one scope.
"""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable, Collection, Iterable, Mapping, Sequence
from contextvars import ContextVar
from dataclasses import dataclass, field
from typing import Any

from server.auth.authz import may_be_restricted, row_reach
from server.auth.context import current_auth
from server.code.app.repo_scope import Repository, repositories_by_id
from server.code.domain.index.repos import RegistryUnread
from server.core import request_work
from server.core.datetimes import iso_utc_ms
from server.identity.app.namespace_classification import is_restricted_cached
from server.observability import degradations
from server.operations.base import Role
from server.tasks.domain.intents import OVERLAPS, OverlapPair, their_paths
from server.tasks.domain.run_states import known_presence
from server.tasks.domain.run_visibility import (
    HIDDEN_RUN,
    Audience,
    PresenceScope,
    Tier,
    project_overlaps,
    rank_seen,
    tier_of,
    visible_to,
)

type Pair = tuple[str, str]

# Grant checks in flight at once, as `code_reach` bounds its own: a presence read can
# name a namespace for each person of a large org.
_CHECKS_AT_ONCE = 32  # not a setting: a bound on one request's grant checks at once
# What `degraded` says when a grant check could not be verified.
_UNVERIFIED = "run_visibility_unverified"


@dataclass(frozen=True, slots=True)
class TierInput:
    """A run as its tier reads it: where it is, its repository and its presence choice."""

    namespace: str
    run_id: str
    repo_id: str
    presence: str


def tier_input(state: Mapping[str, Any]) -> TierInput:
    """A run's live-state row as its tier reads it."""
    return TierInput(
        namespace=str(state["namespace"]),
        run_id=str(state["run_id"]),
        repo_id=str(state.get("repo_id") or ""),
        presence=known_presence(state.get("presence")),
    )


@dataclass(frozen=True, slots=True)
class RepoReach:
    """The caller on one repository: its audience, the repository's owner/name when the
    caller reads its code index, and whether the code registry could be read at all."""

    audience: Audience
    name: str = ""
    unread: bool = False


NO_REACH = RepoReach("none")
_UNREAD = RepoReach("none", unread=True)


@dataclass(slots=True)
class _Memo:
    """One request's verdicts: (work bag, org, subject), each namespace it reads, each
    namespace that may be restricted and its reach on each repository. It holds the bag
    itself, never its id(), so a reused id cannot serve another request's verdicts."""

    key: tuple[object, str, str]
    readable: dict[str, bool] = field(default_factory=dict)
    restricted: dict[str, bool] = field(default_factory=dict)
    reach: dict[str, RepoReach] = field(default_factory=dict)


_MEMO: ContextVar[_Memo | None] = ContextVar("run_visibility_memo", default=None)


def _memo(org: str) -> _Memo:
    """The request's verdicts in `org`; a fresh, unkept set outside a request."""
    bag = request_work.current()
    key = (bag, org, str(getattr(current_auth(), "subject", "") or ""))
    memo = _MEMO.get()
    if bag is not None and memo is not None and memo.key[0] is bag and memo.key[1:] == key[1:]:
        return memo
    memo = _Memo(key)
    if bag is not None:
        _MEMO.set(memo)
    return memo


async def _each[T, R](items: Sequence[T], check: Callable[[T], Awaitable[R]]) -> list[R]:
    """`check` of each of `items`, in order, at most `_CHECKS_AT_ONCE` in flight."""
    gate = asyncio.Semaphore(_CHECKS_AT_ONCE)

    async def one(item: T) -> R:
        async with gate:
            return await check(item)

    return await asyncio.gather(*(one(item) for item in items))


async def audiences(org: str, repo_ids: Collection[str]) -> dict[str, RepoReach]:
    """The caller's reach on each repository of `repo_ids`: `maintainer` with admin on its
    trunk code namespace, `reader` when it reads it, else `none`, which a repository the
    code index does not hold and an id "" also answer. A check that could not be verified
    counts as no. One registry snapshot; when it cannot be read, every repository answers
    `none` (no presence and no hidden overlap) and the degradation is noted."""
    memo = _memo(org)
    todo = sorted({r for r in repo_ids if r} - memo.reach.keys())
    if todo:
        try:
            registry = repositories_by_id(org)
        except RegistryUnread as e:
            degradations.partial("run_presence", "registry_unread", e)
            memo.reach.update(dict.fromkeys(todo, _UNREAD))
        else:
            found = await _each(todo, lambda r: _reach(org, registry.get(r)))
            memo.reach.update(zip(todo, found, strict=True))
    return {r: memo.reach.get(r, NO_REACH) for r in repo_ids}


async def _reach(org: str, repo: Repository | None) -> RepoReach:
    """The caller's reach on `repo`; a check that could not be verified is noted."""
    if repo is None:
        return NO_REACH
    admin = await row_reach(org, repo.code_namespace, Role.ADMIN)
    if admin is True:
        return RepoReach("maintainer", repo.name)
    viewer = await row_reach(org, repo.code_namespace, Role.VIEWER)
    if admin is None or viewer is None:
        degradations.partial("identity", _UNVERIFIED)
    return RepoReach("reader", repo.name) if viewer is True else NO_REACH


async def tiers(org: str, items: Iterable[TierInput], *, scope: PresenceScope) -> dict[Pair, Tier]:
    """Each run's tier for the caller under `scope` (`tier_of`): whether it reads the
    run's namespace (`row_reach` once per namespace; a verdict that could not be verified
    counts as no and is noted), and, only for a run it does not read that chose presence
    while the scope is not `off`, whether the run's namespace may be restricted
    (`may_be_restricted`, once per namespace; a classification that cannot be read says
    it may) and, for a run of one that is not, the caller's audience on the run's
    repository."""
    runs = list(items)
    memo = _memo(org)
    todo = sorted({i.namespace for i in runs} - memo.readable.keys())
    verdicts = await _each(todo, lambda ns: row_reach(org, ns, Role.VIEWER))
    if None in verdicts:
        degradations.partial("identity", _UNVERIFIED)
    memo.readable.update((ns, v is True) for ns, v in zip(todo, verdicts, strict=True))
    shown = [
        i for i in runs if scope != "off" and i.presence == "on" and not memo.readable[i.namespace]
    ]
    todo = sorted({i.namespace for i in shown} - memo.restricted.keys())
    closed = await _each(todo, lambda ns: may_be_restricted(org, ns))
    memo.restricted.update(zip(todo, closed, strict=True))
    asked = {i.repo_id for i in shown if not memo.restricted[i.namespace]}
    reach = await audiences(org, asked) if asked else {}
    return {
        (i.namespace, i.run_id): tier_of(
            readable=memo.readable[i.namespace],
            # A namespace not asked about is one whose run is FULL or NONE without it.
            restricted=memo.restricted.get(i.namespace, True),
            scope=scope,
            presence=i.presence,
            audience=reach.get(i.repo_id, NO_REACH).audience,
        )
        for i in runs
    }


def seen_overlaps(
    pairs: Iterable[OverlapPair],
    states: Mapping[Pair, Mapping[str, Any]],
    tiers: Mapping[Pair, Tier],
    *,
    own: Collection[str],
    summaries: Mapping[Pair, str] | None = None,
) -> list[dict[str, Any]]:
    """The overlaps of `pairs` the caller sees, the closest first, at most `OVERLAPS`,
    each projected to its other run's tier (`rank_seen`, `project_overlaps`). A run at
    tier NONE is left out before ranking, and every HIDDEN run is ranked as one, named by
    none of its overlaps. Each other run at FULL or PRESENCE is named once, from its
    live-state row in `states`, as the caller's own when its `actor` is one of `own`, and,
    when `summaries` were read, with the summary it declared."""
    ranked = rank_seen(pairs, tiers)
    their = their_paths(ranked)
    views = {
        other: _overlap_other(
            states[other],
            their.get(other, []),
            own=str(states[other].get("actor") or "") in own,
            summary=None if summaries is None else summaries.get(other, ""),
        )
        for other in dict.fromkeys(p.other for p in ranked)
        if other != HIDDEN_RUN
    }
    return project_overlaps(ranked, tiers, views, OVERLAPS)


def _overlap_other(
    state: Mapping[str, Any], their: list[str], *, own: bool, summary: str | None
) -> dict[str, Any]:
    """The other run an overlap names (`project_overlap`'s `other`), from its live-state
    row: with its files that meet the caller's, whether it is the caller's own and, when
    it was read, the summary it declared; before its tier's projection drops what that
    tier does not show."""
    other = {
        "run_id": str(state["run_id"]),
        "namespace": str(state["namespace"]),
        "agent": str(state.get("agent") or ""),
        "client": str(state.get("client") or ""),
        "actor": str(state.get("actor") or ""),
        "branch": str(state.get("branch") or ""),
        "last_activity_at": iso_utc_ms(state.get("last_activity_at")),
        "their_paths": their,
        "own": own,
    }
    return other if summary is None else other | {"summary": summary}


def visible_for(
    org: str, namespace: str, state: Mapping[str, Any], *, scope: PresenceScope
) -> list[dict[str, str]]:
    """Who sees the caller's own run of `namespace` (`visible_to`), from its live state
    `state` ({} for none): while the run chose presence, `scope` is not `off` and the
    namespace is not restricted, its repository's maintainers or readers, the repository
    named as the run reported it (by its id when the run gave no name). The namespace's
    classification is the one the request's gate read (`is_restricted_cached`, no I/O),
    which the run's person may read. The code registry is not asked, so the answer tells
    no one whether the code index holds the repository; for a repository it does not
    hold, no one outside the namespace sees the run, and the answer names more people
    than see it, never fewer."""
    return visible_to(
        namespace,
        known_presence(state.get("presence")),
        scope,
        str(state.get("repo_name") or state.get("repo_id") or ""),
        restricted=is_restricted_cached(org, namespace),
    )
