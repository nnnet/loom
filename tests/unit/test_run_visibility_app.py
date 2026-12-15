"""The caller against runs outside the namespaces it reads
(`server/tasks/app/run_visibility.py`): its audience on a repository from the grant on
the repository's trunk code namespace, closed on any check it cannot verify and on a
restricted namespace, each verdict asked once per request and a bounded number at once,
no audience asked for a run the caller reads, and who sees the caller's own run."""

from __future__ import annotations

import asyncio
from typing import Any

import pytest

from server.code.app.repo_scope import Repository
from server.code.domain.index.repos import RegistryUnread
from server.core import request_work
from server.observability import degradations
from server.operations.base import Role
from server.tasks.app import run_visibility
from server.tasks.app.run_visibility import TierInput
from server.tasks.domain.run_visibility import PresenceScope, Tier

REPO, OTHER_REPO = "0123456789", "abcdefabcd"
CODE_NS = "code-acme-api"


class _Grants:
    """Verdicts by (namespace, role): True, False or None (could not be verified)."""

    def __init__(self) -> None:
        self.verdicts: dict[tuple[str, Role], bool | None] = {}
        self.asked: list[tuple[str, Role]] = []
        self.registry_reads = 0
        self.unread = False
        self.restricted: set[str] = set()
        self.classified: list[str] = []

    async def reach(self, org: str, ns: str, role: Role) -> bool | None:
        self.asked.append((ns, role))
        return self.verdicts.get((ns, role), False)

    async def may_be_restricted(self, org: str, ns: str) -> bool:
        self.classified.append(ns)
        return ns in self.restricted

    def cached(self, org: str, ns: str) -> bool:
        """The classification the request's gate read, as `is_restricted_cached` keeps it."""
        return ns in self.restricted

    def registry(self, org: str) -> dict[str, Repository]:
        self.registry_reads += 1
        if self.unread:
            raise RegistryUnread(org)
        return {REPO: Repository(REPO, "acme/api", CODE_NS)}


@pytest.fixture
def grants(monkeypatch: pytest.MonkeyPatch) -> _Grants:
    held = _Grants()
    degradations.begin()
    monkeypatch.setattr(run_visibility, "row_reach", held.reach)
    monkeypatch.setattr(run_visibility, "may_be_restricted", held.may_be_restricted)
    monkeypatch.setattr(run_visibility, "is_restricted_cached", held.cached)
    monkeypatch.setattr(run_visibility, "repositories_by_id", held.registry)
    return held


def _run(ns: str = "other", repo: str = REPO, presence: str = "on", rid: str = "r1") -> Any:
    return TierInput(namespace=ns, run_id=rid, repo_id=repo, presence=presence)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("admin", "viewer", "audience", "name"),
    [
        (True, True, "maintainer", "acme/api"),
        (False, True, "reader", "acme/api"),
        (False, False, "none", ""),
        # A verdict that could not be verified counts as no, and is noted.
        (None, True, "reader", "acme/api"),
        (None, None, "none", ""),
    ],
)
async def test_the_audience_is_the_grant_on_the_repositorys_code_namespace(
    grants: _Grants, admin: bool | None, viewer: bool | None, audience: str, name: str
) -> None:
    grants.verdicts = {(CODE_NS, Role.ADMIN): admin, (CODE_NS, Role.VIEWER): viewer}
    reach = (await run_visibility.audiences("o", [REPO]))[REPO]
    assert (reach.audience, reach.name, reach.unread) == (audience, name, False)
    assert {ns for ns, _ in grants.asked} == {CODE_NS}
    assert _unverified() == (admin is None)


def _unverified() -> bool:
    return any(d.startswith("identity: run_visibility_unverified") for d in degradations.current())


@pytest.mark.asyncio
async def test_a_namespace_whose_grant_could_not_be_verified_is_not_read_and_is_noted(
    grants: _Grants,
) -> None:
    grants.verdicts = {(CODE_NS, Role.ADMIN): True, ("other", Role.VIEWER): None}
    assert await run_visibility.tiers("o", [_run()], scope="maintainers") == {
        ("other", "r1"): Tier.PRESENCE
    }
    assert _unverified()


@pytest.mark.asyncio
async def test_a_repository_the_registry_does_not_hold_has_no_audience(grants: _Grants) -> None:
    out = await run_visibility.audiences("o", [OTHER_REPO, ""])
    assert {r: v.audience for r, v in out.items()} == {OTHER_REPO: "none", "": "none"}
    assert grants.asked == []


@pytest.mark.asyncio
async def test_an_unread_registry_answers_none_for_every_repository(grants: _Grants) -> None:
    grants.unread = True
    grants.verdicts = {(CODE_NS, Role.ADMIN): True, ("other", Role.VIEWER): False}
    out = await run_visibility.audiences("o", [REPO])
    assert (out[REPO].audience, out[REPO].unread) == ("none", True)
    assert any(d.startswith("run_presence: registry_unread") for d in degradations.current())
    assert await run_visibility.tiers("o", [_run()], scope="maintainers") == {
        ("other", "r1"): Tier.NONE
    }


@pytest.mark.asyncio
async def test_each_verdict_is_asked_once_per_request(grants: _Grants) -> None:
    grants.verdicts = {(CODE_NS, Role.ADMIN): True}
    request_work.begin()
    runs = [_run(rid="r1"), _run(rid="r2"), _run(ns="third", rid="r3")]
    first = await run_visibility.tiers("o", runs, scope="maintainers")
    again = await run_visibility.tiers("o", runs, scope="maintainers")
    assert (
        first
        == again
        == dict.fromkeys([("other", "r1"), ("other", "r2"), ("third", "r3")], Tier.PRESENCE)
    )
    assert sorted(grants.asked) == sorted(
        [("other", Role.VIEWER), ("third", Role.VIEWER), (CODE_NS, Role.ADMIN)]
    )
    assert grants.registry_reads == 1
    request_work.begin()
    await run_visibility.tiers("o", runs[:1], scope="maintainers")
    assert len(grants.asked) == 5, "a new request asks again"


@pytest.mark.asyncio
async def test_no_audience_is_asked_for_runs_the_caller_reads_or_that_show_nothing(
    grants: _Grants,
) -> None:
    grants.verdicts = {("n", Role.VIEWER): True, (CODE_NS, Role.ADMIN): True}
    runs = [_run(ns="n", rid="mine"), _run(rid="quiet", presence="off")]
    assert await run_visibility.tiers("o", runs, scope="maintainers") == {
        ("n", "mine"): Tier.FULL,
        ("other", "quiet"): Tier.NONE,
    }
    assert grants.registry_reads == 0 and (CODE_NS, Role.ADMIN) not in grants.asked
    assert await run_visibility.tiers("o", [_run()], scope="off") == {("other", "r1"): Tier.NONE}
    assert grants.registry_reads == 0 and grants.classified == []


@pytest.mark.asyncio
@pytest.mark.parametrize("reads", [False, True])
async def test_a_run_of_a_restricted_namespace_is_shown_to_no_one_outside_it(
    grants: _Grants, monkeypatch: pytest.MonkeyPatch, reads: bool
) -> None:
    """A restricted namespace answers as a name that does not exist to whoever does not
    read it (`may_be_restricted`, which says it may be when the classification cannot be
    read), so its runs are NONE even to the repository's maintainers, and no audience is
    asked for them. A reader of it sees them in full, and its classification is not
    asked."""
    grants.verdicts = {(CODE_NS, Role.ADMIN): True, ("vault", Role.VIEWER): reads}
    grants.restricted = {"vault"}
    asked: list[set[str]] = []
    audiences = run_visibility.audiences

    async def spy(org: str, repo_ids: Any) -> Any:
        asked.append(set(repo_ids))
        return await audiences(org, repo_ids)

    monkeypatch.setattr(run_visibility, "audiences", spy)
    runs = [_run(ns="vault", rid="v1", repo=OTHER_REPO), _run(rid="open")]
    assert await run_visibility.tiers("o", runs, scope="maintainers") == {
        ("vault", "v1"): Tier.FULL if reads else Tier.NONE,
        ("other", "open"): Tier.PRESENCE,
    }
    assert sorted(grants.classified) == (["other"] if reads else ["other", "vault"])
    assert asked == [{REPO}]


@pytest.mark.asyncio
async def test_no_more_than_the_bound_of_checks_run_at_once(
    grants: _Grants, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A presence read can name a namespace a person: the grant checks of `tiers` run a
    bounded number at a time, as `code_reach` runs its own."""
    monkeypatch.setattr(run_visibility, "_CHECKS_AT_ONCE", 3)
    running = peak = 0

    async def reach(org: str, ns: str, role: Role) -> bool:
        nonlocal running, peak
        running += 1
        peak = max(peak, running)
        await asyncio.sleep(0)
        running -= 1
        return False

    monkeypatch.setattr(run_visibility, "row_reach", reach)
    runs = [_run(ns=f"ns{i}", rid=f"r{i}") for i in range(20)]
    tiers = await run_visibility.tiers("o", runs, scope="maintainers")
    assert set(tiers.values()) == {Tier.NONE} and peak == 3


@pytest.mark.parametrize(
    ("scope", "state", "named"),
    [
        (
            "maintainers",
            {"repo_id": REPO, "repo_name": "acme/api"},
            [{"kind": "repo_maintainers", "name": "acme/api"}],
        ),
        (
            "readers",
            {"repo_id": REPO, "repo_name": "acme/api"},
            [{"kind": "repo_readers", "name": "acme/api"}],
        ),
        # A run that gave no name is named by its repository's id.
        ("maintainers", {"repo_id": REPO}, [{"kind": "repo_maintainers", "name": REPO}]),
        ("maintainers", {"repo_id": REPO, "presence": "off"}, []),
        ("maintainers", {}, []),
        ("off", {"repo_id": REPO, "repo_name": "acme/api"}, []),
        # A run of a restricted namespace: no maintainer or reader outside it sees it.
        ("maintainers", {"repo_id": REPO, "repo_name": "acme/api", "namespace": "vault"}, []),
        ("readers", {"repo_id": REPO, "repo_name": "acme/api", "namespace": "vault"}, []),
    ],
)
def test_who_sees_the_callers_run(
    grants: _Grants,
    scope: PresenceScope,
    state: dict[str, str],
    named: list[dict[str, str]],
) -> None:
    """The repository is named from the run's own state whatever the caller reads of the
    code index, and the code registry is never asked: the answer tells nothing of
    whether the code index holds the repository. The namespace's classification is the
    one the request's gate read, with no grant asked."""
    grants.restricted = {"vault"}
    ns = state.get("namespace", "n")
    out = run_visibility.visible_for("o", ns, {"presence": "on", **state}, scope=scope)
    assert out == [{"kind": "you", "name": ""}, {"kind": "namespace_readers", "name": ns}, *named]
    assert grants.asked == [] and grants.registry_reads == 0 and grants.classified == []
