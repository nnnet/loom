"""Presence leakage suite: what people outside a run's namespace read of it.

A run in namespace N of a registered repository carries a unique nonce in its goal,
`doing`, last action, requirement text, check command and summary, and declared intent
summary, and chose presence. Four principals read it:

- (a) reads N: the whole run (the positive control, so an empty answer cannot pass);
- (b) is admin on the repository's code namespace, not on N: its presence fields alone;
- (c) reads the repository's code namespace only: overlaps that name only its own file
  or symbol, and no run;
- (d) reads neither: nothing at all.

No answer to (b), (c) or (d) may hold a nonce, a key outside its allow-list, or a run
whose person chose no presence. Under scope `readers` (c) reads presence; under `off`
neither (b) nor (c) reads anything. Each scope is set through `/v1/admin/settings.set`
and cleared after; the override is deployment-wide, so the file runs without `-n`.

A run of a restricted namespace in the same repository chose presence too, on the same
file and one of its own: no answer to (b), (c) or (d), at any scope, names it or its
namespace, nor answers an overlap on its own file.

Needs LOOM_BASE_URL on a server with LOOM_AUTH_REQUIRED=true, and the ClickHouse
LOOM_CH_* names, where the repository is registered in a fresh org.
"""

from __future__ import annotations

import dataclasses
import json
import sys
import time
import typing
import uuid
from collections.abc import Callable
from pathlib import Path
from typing import Any

import httpx
import pytest

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))

from server.tasks.domain.run_visibility import (  # noqa: E402
    ACTIVE_PRESENCE_KEYS,
    HIDDEN_OVERLAP_KEYS,
    PRESENCE_OVERLAP_KEYS,
)
from tests.integration import _in_process  # noqa: E402
from tests.integration._eventually import (  # noqa: E402
    overrides_adopted_sync,
    registry_change_adopted,
)
from tests.integration._resources import unique_org  # noqa: E402

SHARED, QUIET, SYMBOL = "src/shared.py", "src/quiet.py", "pkg.shared_fn"
# The file only the run of the restricted namespace changes.
SEALED = "src/sealed.py"


@pytest.fixture(scope="module", autouse=True)
def _server_requires_a_bearer(control_plane_url: str) -> None:
    """A server that admits a call without a token has no boundary to check: the
    isolation gates run this file against one that enforces auth."""
    r = httpx.get(f"{control_plane_url}/v1/me/service_accounts", timeout=10.0)
    if r.status_code != 401:
        pytest.skip("needs a server that enforces auth (LOOM_AUTH_REQUIRED=true)")


@dataclasses.dataclass
class _World:
    base: str
    org: str
    code_ns: str
    name: str  # owner/name
    remote: str
    rid: str
    nonce: str  # in every free-text field of the run, and its directory
    branch: str  # a presence field: shown to a maintainer, to no one else outside
    ns: str  # the run's namespace
    tokens: dict[str, str]
    namespaces: dict[str, str]
    shown: str = ""  # the run that chose presence
    quiet: str = ""  # the run that chose none
    sealed: str = ""  # the run of the restricted namespace, which chose presence
    runs: dict[str, str] = dataclasses.field(default_factory=dict)  # each principal's own

    def post(self, who: str, op: str, body: dict[str, Any]) -> dict[str, Any]:
        payload = {"org": self.org, "namespace": self.namespaces[who], **body}
        with httpx.Client(base_url=self.base, timeout=30.0) as c:
            r = c.post(
                f"/v1/{op}", json=payload, headers={"Authorization": f"Bearer {self.tokens[who]}"}
            )
        assert r.status_code == 200, f"{who} {op}: {r.status_code} {r.text[:300]}"
        return typing.cast("dict[str, Any]", r.json())


def _set_scope(base: str, mint: Callable[..., str], body: dict[str, Any]) -> None:
    operator = mint(
        org="*", namespaces=["*"], roles=["platform_admin"], subject="presence-operator"
    )
    with httpx.Client(timeout=30.0) as c:
        r = c.post(
            f"{base}/v1/admin/settings.set",
            json={"name": "run_presence_scope", **body},
            headers={"Authorization": f"Bearer {operator}"},
        )
    assert r.status_code == 200, r.text
    overrides_adopted_sync()


@pytest.fixture(scope="module")
def _built() -> typing.Iterator[list[_World]]:
    """The world the module's first test builds, its repository deactivated once the
    module's tests are done."""
    from server.code.store.index import CodeRepo

    built: list[_World] = []
    yield built
    for w in built:

        async def unregister(w: _World = w) -> None:
            await CodeRepo().deactivate_code_repo(w.org, w.code_ns)

        _in_process.run(unregister)


@pytest.fixture
def world(
    control_plane_url: str, mint_test_token: Callable[..., str], _built: list[_World]
) -> _World:
    """The module's world, built by its first test: `mint_test_token` is a fixture of
    each test, so the world is kept here rather than in a fixture of the module."""
    if not _built:
        _built.append(_build(control_plane_url, mint_test_token))
    return _built[0]


def _build(base: str, mint: Callable[..., str]) -> _World:
    """A repository of a fresh org registered at an indexed head with no file, the run
    that shows its presence and the one that does not, the run of a restricted namespace
    that shows its presence, and one run of each other principal in the repository."""
    from server.code.app.index import repo_registry
    from server.code.domain.index.remote import repo_tag
    from server.code.store.index import CodeRepo
    from server.core.ch import get_client
    from server.core.datetimes import naive_utc_now

    tag = uuid.uuid4().hex[:8]
    org = unique_org("presence")
    code_ns, name = f"code-presence-{tag}", f"acme/presence-{tag}"
    remote = repo_registry.remote_for(name)
    rid = repo_tag(remote).removeprefix("repo:")
    nss = {
        "owner": f"team-{tag}",
        "a": f"team-{tag}",
        "b": f"maint-{tag}",
        "c": f"reader-{tag}",
        "d": f"other-{tag}",
        "vault": f"vault-{tag}",
    }

    def token(who: str, namespaces: list[str], role: str) -> str:
        return mint(
            org=org,
            subject=f"{who}-{tag}",
            namespaces=namespaces,
            roles=[role],
            ttl_seconds=1800,
            is_service_account=False,
        )

    tokens = {
        "owner": token("owner", [nss["owner"]], "writer"),
        "a": token("a", [nss["a"]], "viewer"),
        "b": token("b", [code_ns, nss["b"]], "admin"),
        "c": token("c", [code_ns, nss["c"]], "writer"),
        "d": token("d", [nss["d"]], "writer"),
        # Names the restricted namespace and holds a direct grant on it: both factors.
        "vault": token("vault", [nss["vault"]], "writer"),
    }

    async def register() -> None:
        # The restricted namespace's directory row and its person's grant, before any
        # request names the org, so the server's first classification read holds them.
        now = naive_utc_now().replace(microsecond=0)
        await get_client().insert(
            "loom.namespaces",
            [
                {
                    "org": org,
                    "namespace": nss["vault"],
                    "owner_email": f"vault-{tag}",
                    "description": "restricted runs",
                    "tags": [],
                    "active": True,
                    "kind": "memory",
                    "visibility": "private",
                    "classification": "restricted",
                    "created_at": now,
                    "updated_at": now,
                }
            ],
        )
        await get_client().insert(
            "loom.namespace_grants",
            [
                {
                    "org": org,
                    "namespace": nss["vault"],
                    "subject": f"vault-{tag}",
                    "role": "admin",
                    "granted_at": now,
                    "granted_by": "presence-suite",
                    "revoked_at": None,
                    "version": 1,
                    "status": "active",
                }
            ],
        )
        await repo_registry.insert_entry(
            org=org,
            namespace=code_ns,
            repo=name,
            branch="main",
            classification="standard",
            join_policy="approval",
            github_token="",
            path_prefixes=[],
            exclude=[],
            created_by="presence-suite",
        )
        await CodeRepo().set_state(org, code_ns, "git_head", uuid.uuid4().hex + "0" * 8)

    _in_process.run(register)
    registry_change_adopted(time.monotonic())
    w = _World(
        base,
        org,
        code_ns,
        name,
        remote,
        rid,
        uuid.uuid4().hex,
        f"feat/{uuid.uuid4().hex[:10]}",
        nss["owner"],
        tokens,
        nss,
    )
    n = w.nonce
    w.shown = w.post(
        "owner",
        "run.begin",
        {
            "agent": "claude",
            "goal": f"goal {n}",
            "repo": remote,
            "branch": w.branch,
            "presence": "on",
            "metadata": {"cwd": f"/home/owner/{n}"},
            "requirements": [{"id": "R1", "text": f"requirement {n}"}],
        },
    )["run_id"]
    w.post(
        "owner",
        "run.progress",
        {
            "run_id": w.shown,
            "turn_open": True,
            "signal_seq": 1,
            "doing": f"doing {n}",
            "last_action": f"action {n}",
            "checks": [
                {"name": "pytest", "result": "fail", "command": f"pytest {n}", "summary": f"s {n}"}
            ],
        },
    )
    w.post(
        "owner",
        "run.intent",
        {
            "run_id": w.shown,
            "paths": [SHARED],
            "symbols": [SYMBOL],
            "source": "declared",
            "summary": f"plan {n}",
        },
    )
    w.quiet = w.post(
        "owner",
        "run.begin",
        {"agent": "claude", "goal": f"quiet {n}", "repo": remote, "presence": "off"},
    )["run_id"]
    w.post("owner", "run.intent", {"run_id": w.quiet, "paths": [QUIET]})
    w.sealed = w.post(
        "vault",
        "run.begin",
        {"agent": "claude", "goal": f"sealed {n}", "repo": remote, "presence": "on"},
    )["run_id"]
    w.post(
        "vault",
        "run.intent",
        {
            "run_id": w.sealed,
            "paths": [SHARED, SEALED],
            "source": "declared",
            "summary": f"sealed plan {n}",
        },
    )
    for who in ("b", "c", "d"):
        w.runs[who] = w.post(
            who,
            "run.begin",
            {"agent": "codex", "goal": f"{who}'s own work", "repo": remote, "presence": "off"},
        )["run_id"]
    return w


def _clean(w: _World, answer: Any, *, presence: bool = False) -> str:
    """The answer as text, asserted to hold no nonce of the run, nothing of the run of the
    restricted namespace and, unless it may show the run's presence, nothing of the run
    at all."""
    text = json.dumps(answer)
    assert w.nonce not in text, text[:600]
    for named in (w.sealed, w.namespaces["vault"]):
        assert named not in text, f"{named} in {text[:600]}"
    if not presence:
        for named in (w.shown, w.quiet, w.ns, w.branch):
            assert named not in text, f"{named} in {text[:600]}"
    return text


def _intent(w: _World, who: str, *, presence: bool = False, **body: Any) -> list[dict[str, Any]]:
    answer = w.post(who, "run.intent", {"run_id": w.runs[who], **body})
    _clean(w, answer, presence=presence)
    return typing.cast("list[dict[str, Any]]", answer["overlaps"])


def test_a_reader_of_the_namespace_reads_the_whole_run(world: _World) -> None:
    answer = world.post("a", "run.active", {})
    by_id = {r["run_id"]: r for r in answer["runs"]}
    assert set(by_id) == {world.shown, world.quiet}
    assert world.nonce in by_id[world.shown]["goal"] and not by_id[world.shown]["presence_only"]
    # Neither the directory nor who sees it is shown on another person's run.
    assert "cwd" not in by_id[world.shown] and "visible_to" not in by_id[world.shown]
    got = world.post("a", "run.get", {"run_id": world.shown})
    assert got["found"] and got["visible_to"] is None and got["cwd"] is None


def test_the_runs_person_reads_who_sees_it(world: _World) -> None:
    got = world.post("owner", "run.get", {"run_id": world.shown})
    # The owner does not read the repository's code index; it is named all the same.
    assert got["visible_to"] == [
        {"kind": "you", "name": ""},
        {"kind": "namespace_readers", "name": world.ns},
        {"kind": "repo_maintainers", "name": world.name},
    ]
    assert got["cwd"] == f"/home/owner/{world.nonce}"
    (mine,) = [
        r for r in world.post("owner", "run.active", {})["runs"] if r["run_id"] == world.shown
    ]
    assert mine["visible_to"] == got["visible_to"] and mine["cwd"] == got["cwd"]


def test_a_maintainer_reads_only_the_presence_of_the_run(world: _World) -> None:
    for body in ({"repos": [world.name]}, {"my_repos": True}):
        answer = world.post("b", "run.active", body)
        _clean(world, answer, presence=True)
        others = [r for r in answer["runs"] if r["namespace"] == world.ns]
        assert [r["run_id"] for r in others] == [world.shown], body
        (row,) = others
        assert row["presence_only"] is True and set(row) <= ACTIVE_PRESENCE_KEYS
        assert (row["branch"], row["repo_id"]) == (world.branch, world.rid)
        assert row["checks"] == [{"name": "pytest", "latest": "fail", "streak": 1}]
        assert answer["repos_read"] == [
            {"repo": world.name, "repo_id": world.rid, "audience": "maintainer", "cause": ""}
        ]
        assert answer["presence_scope"] == "maintainers"
    overlaps = _intent(world, "b", presence=True, paths=[SHARED, QUIET])
    assert {o["run_id"] for o in overlaps} == {world.shown}
    for overlap in overlaps:
        assert overlap["presence_only"] is True and not overlap["hidden"]
        assert set(overlap) <= PRESENCE_OVERLAP_KEYS and "summary" not in overlap
    # The board: each run's files, and the overlap seen from both sides.
    answer = world.post("b", "run.active", {"repos": [world.name], "with_intents": True})
    _clean(world, answer, presence=True)
    by_id = {r["run_id"]: r for r in answer["runs"]}
    theirs, mine = by_id[world.shown]["intents"], by_id[world.runs["b"]]["intents"]
    assert (theirs["paths"], theirs["sample"]) == (1, [SHARED])
    assert set(theirs) == {"paths", "sample", "overlaps"}
    # Another test of this file may have added b's symbol: the file overlap is there.
    assert {(o["run_id"], o["presence_only"]) for o in theirs["overlaps"]} == {
        (world.runs["b"], False)
    }
    assert ("same_path", SHARED) in {(o["kind"], o["path"]) for o in theirs["overlaps"]}
    assert {(o["run_id"], o["presence_only"]) for o in mine["overlaps"]} == {(world.shown, True)}
    assert ("same_path", SHARED) in {(o["kind"], o["path"]) for o in mine["overlaps"]}
    assert all("summary" not in o for o in mine["overlaps"])


def test_a_reader_of_the_code_index_reads_overlaps_naming_only_its_own_side(
    world: _World,
) -> None:
    answer = world.post("c", "run.active", {"repos": [world.name], "with_intents": True})
    _clean(world, answer)
    assert answer["repos_read"] == [
        {"repo": world.name, "repo_id": world.rid, "audience": "reader", "cause": "not_maintainer"}
    ]
    overlaps = _intent(world, "c", paths=[SHARED, QUIET], symbols=[SYMBOL])
    hidden = [("same_path", SHARED, ""), ("same_symbol", "", SYMBOL)]
    assert sorted((o["kind"], o["path"], o["symbol"]) for o in overlaps) == hidden
    for overlap in overlaps:
        assert set(overlap) == HIDDEN_OVERLAP_KEYS and overlap["hidden"] is True
    # The board answers (c)'s own run the same hidden overlaps, once each, and lists
    # nothing of the run they meet.
    answer = world.post("c", "run.active", {"repos": [world.name], "with_intents": True})
    _clean(world, answer)
    (mine,) = answer["runs"]
    assert mine["run_id"] == world.runs["c"]
    overlaps = mine["intents"]["overlaps"]
    assert sorted((o["kind"], o["path"], o["symbol"]) for o in overlaps) == hidden
    for overlap in overlaps:
        assert set(overlap) == HIDDEN_OVERLAP_KEYS and overlap["hidden"] is True


def test_a_caller_who_reads_neither_reads_nothing(world: _World) -> None:
    answer = world.post("d", "run.active", {"repos": [world.remote], "my_repos": True})
    _clean(world, answer)
    assert [r["run_id"] for r in answer["runs"]] == [world.runs["d"]]
    assert [(r["audience"], r["cause"]) for r in answer["repos_read"]] == [("none", "no_access")]
    assert _intent(world, "d", paths=[SHARED, QUIET], symbols=[SYMBOL]) == []


def test_a_run_of_a_restricted_namespace_is_shown_to_no_one_outside_it(world: _World) -> None:
    """The run of the restricted namespace chose presence in the repository: its person
    reads it whole, and the maintainer and the reader of the code index read neither it
    nor an overlap on its own file."""
    (mine,) = world.post("vault", "run.active", {})["runs"]
    assert (mine["run_id"], mine["presence_only"]) == (world.sealed, False)
    for who in ("b", "c"):
        body = {"repos": [world.name], "my_repos": True, "with_intents": True}
        _clean(world, world.post(who, "run.active", body), presence=who == "b")
        assert _intent(world, who, presence=who == "b", paths=[SEALED]) == []


def test_the_scope_widens_to_readers_and_closes_with_off(
    world: _World, mint_test_token: Callable[..., str]
) -> None:
    _set_scope(world.base, mint_test_token, {"value": "readers"})
    try:
        answer = world.post("c", "run.active", {"repos": [world.name]})
        _clean(world, answer, presence=True)
        (row,) = [r for r in answer["runs"] if r["namespace"] == world.ns]
        assert row["run_id"] == world.shown and row["presence_only"] is True
        assert answer["presence_scope"] == "readers"
        overlaps = _intent(world, "c", presence=True, paths=[SHARED])
        assert [(o["run_id"], o["presence_only"]) for o in overlaps] == [(world.shown, True)]
        got = world.post("owner", "run.get", {"run_id": world.shown})
        assert got["visible_to"][-1] == {"kind": "repo_readers", "name": world.name}
        _set_scope(world.base, mint_test_token, {"value": "off"})
        for who in ("b", "c"):
            answer = world.post(who, "run.active", {"repos": [world.name], "with_intents": True})
            _clean(world, answer)
            assert answer["presence_scope"] == "off"
            assert [r["cause"] for r in answer["repos_read"]] == ["scope_off"]
            assert _intent(world, who, paths=[SHARED, QUIET], symbols=[SYMBOL]) == []
        got = world.post("owner", "run.get", {"run_id": world.shown})
        assert [v["kind"] for v in got["visible_to"]] == ["you", "namespace_readers"]
    finally:
        _set_scope(world.base, mint_test_token, {"clear": True})
