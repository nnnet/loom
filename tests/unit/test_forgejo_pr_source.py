"""Merged-PR history from a Forgejo host.

An entry whose `forge` is `forgejo` reads its pull requests from the host's REST API;
the client maps them onto the GitHub client's `MergedPR`, so the worker writes the same
`code_pr_history` rows from either source. The responses replayed here are recorded ones
(`fixtures/forgejo_pull_requests.json`). CH-free.
"""

from __future__ import annotations

import json
from collections.abc import Callable
from datetime import datetime
from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock, patch

import httpx
import pytest

from server.clients import forgejo
from server.clients.github import GitHubError, RateLimited
from server.code.domain.index import repos as r
from server.code.domain.index.remote import forgejo_api_repo, pr_web_url
from server.settings import settings
from tests.unit.code_fixtures import repo_config

FIXTURE = json.loads(
    (Path(__file__).parent / "fixtures" / "forgejo_pull_requests.json").read_text()
)
API = "https://forgejo.example.org/api/v1/repos/acme/widgets"
REMOTE = "https://forgejo.example.org/acme/widgets.git"


# ---- choosing the source -----------------------------------------------------------


def test_pr_source_is_github_for_github_and_forgejo_only_when_the_entry_says_so() -> None:
    assert repo_config(repo="acme/widgets").pr_source == "github"
    assert repo_config(git_remote="https://github.com/acme/widgets.git").pr_source == "github"
    assert repo_config(git_remote=REMOTE).pr_source == ""
    assert repo_config(git_remote=REMOTE, forge="forgejo").pr_source == "forgejo"


def test_entry_forge_key_is_read(monkeypatch: pytest.MonkeyPatch) -> None:
    entries = [
        {
            "org": "o",
            "namespace": "code-a",
            "repo": "forgejo.example.org/acme/widgets",
            "git_remote": REMOTE,
            "git_branch": "main",
            "forge": " Forgejo ",
        },
        {"org": "o", "namespace": "code-b", "repo": "acme/other", "git_branch": "main"},
    ]
    monkeypatch.setattr(settings, "code_repos_json", json.dumps(entries))
    forge, plain = r.configured_repos()
    assert (forge.forge, forge.pr_source) == ("forgejo", "forgejo")
    assert (plain.forge, plain.pr_source) == ("", "github")


def test_a_forgejo_entry_never_inherits_the_deployment_github_token(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(settings, "code_github_token", "deploy-token")
    host = {"org": "o", "repo": "forgejo.example.org/acme/widgets", "git_remote": REMOTE}
    entries = [
        {**host, "namespace": "code-a", "git_branch": "main", "forge": "forgejo"},
        {**host, "namespace": "code-b", "forge": "forgejo", "github_token": "host-token"},
        {"org": "o", "namespace": "code-c", "repo": "acme/other", "git_branch": "main"},
    ]
    monkeypatch.setattr(settings, "code_repos_json", json.dumps(entries))
    own, named, github = r.configured_repos()
    assert (own.github_token, named.github_token) == ("", "host-token")
    assert github.github_token == "deploy-token"
    plain = {**host, "namespace": "code-d", "forge": "github"}
    monkeypatch.setattr(settings, "code_repos_json", json.dumps([plain]))
    assert r.configured_repos()[0].github_token == "deploy-token"


@pytest.mark.asyncio
async def test_a_forgejo_request_carries_no_github_token(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(settings, "code_github_token", "deploy-token")
    entry = {
        "org": "o",
        "namespace": "code-a",
        "repo": "forgejo.example.org/acme/widgets",
        "git_remote": REMOTE,
        "git_branch": "main",
        "forge": "forgejo",
    }
    monkeypatch.setattr(settings, "code_repos_json", json.dumps([entry]))
    (cfg,) = r.configured_repos()
    calls: list[httpx.Request] = []
    with patch.object(forgejo, "get_client", return_value=_replay({"/pulls": []}, calls)):
        await forgejo.merged_prs_since(forgejo_api_repo(cfg.git_remote), cfg.github_token, None)
    assert calls and all("Authorization" not in c.headers for c in calls)


@pytest.mark.parametrize(
    ("remote", "api"),
    [
        (REMOTE, API),
        ("git@forgejo.example.org:acme/widgets.git", API),
        ("ssh://git@forgejo.example.org:2222/acme/widgets.git", API),
        (
            "https://forgejo.example.org:8443/acme/widgets.git",
            "https://forgejo.example.org:8443/api/v1/repos/acme/widgets",
        ),
    ],
)
def test_api_url_is_https_on_the_remote_host(remote: str, api: str) -> None:
    assert forgejo_api_repo(remote) == api


def test_api_url_needs_an_owner_and_a_repository() -> None:
    with pytest.raises(ValueError, match="owner"):
        forgejo_api_repo("https://forgejo.example.org/widgets")


def test_pr_web_url_per_host() -> None:
    assert pr_web_url("acme/widgets", 7) == "https://github.com/acme/widgets/pull/7"
    assert (
        pr_web_url("forgejo.example.org/acme/widgets", 7)
        == "https://forgejo.example.org/acme/widgets/pulls/7"
    )
    assert pr_web_url("", 7) == "" and pr_web_url("acme/widgets", 0) == ""


# ---- the client over recorded responses --------------------------------------------


def _replay(routes: dict[str, Any], calls: list[httpx.Request]) -> httpx.AsyncClient:
    """A client answering each path from `routes` (a page of a list as `path?page=N`,
    else the bare path): a body (200), or (status, body, headers). A page of the PR list
    that `routes` lacks is empty, as past the end of a list on a server."""

    def handler(request: httpx.Request) -> httpx.Response:
        calls.append(request)
        key = request.url.path.removeprefix("/api/v1/repos/acme/widgets")
        page = request.url.params.get("page", "1")
        answer = routes.get(f"{key}?page={page}", routes.get(key))
        if answer is None and key == "/pulls":
            answer = []
        if answer is None:
            return httpx.Response(404, json={"message": "The target couldn't be found."})
        if isinstance(answer, tuple):
            status, body, headers = answer
            return httpx.Response(status, json=body, headers=headers)
        return httpx.Response(200, json=answer)

    return httpx.AsyncClient(transport=httpx.MockTransport(handler))


def _no_files(pulls: list[dict[str, Any]]) -> dict[str, Any]:
    """An empty file list for every recorded PR (the recording kept one PR's files)."""
    return {f"/pulls/{p['number']}/files": [] for p in pulls}


def _next_link(path: str, page: int) -> dict[str, str]:
    return {"Link": f'<{API}{path}?page={page}>; rel="next"'}


@pytest.mark.asyncio
async def test_merged_prs_since_filters_the_base_branch_and_reads_files_in_utc() -> None:
    pulls = FIXTURE["pulls_closed_recentupdate"]
    calls: list[httpx.Request] = []
    routes: dict[str, Any] = {
        **_no_files(pulls),
        "/pulls?page=1": (200, pulls, _next_link("/pulls", 2)),
        "/pulls?page=2": [],
        "/pulls/2231/files": FIXTURE["pull_files"],
    }
    with patch.object(forgejo, "get_client", return_value=_replay(routes, calls)):
        prs = await forgejo.merged_prs_since(API, "tok", None, max_prs=50, base="next")
    # 2277 was closed without merging; the others merged into `next`.
    expected = {p["number"] for p in pulls if p["merged"] and p["base"]["ref"] == "next"}
    assert 2277 not in expected and {p.number for p in prs} == expected
    pr = next(p for p in prs if p.number == 2231)
    # 14:28:29+01:00 is 13:28:29 UTC, stored naive.
    assert pr.merged_at == datetime(2026, 11, 26, 13, 28, 29)
    assert pr.files == ["docs/contributor/customization.md"]
    assert pr.target_branch == "next" and pr.head_ref == "feature/locale-loading"
    assert pr.author == "bob" and pr.assignees == ["alice"]
    assert [p.updated_at for p in prs] == sorted(p.updated_at for p in prs)
    first = calls[0]
    assert first.headers["Authorization"] == "token tok"
    assert first.url.params["sort"] == "recentupdate" and first.url.params["state"] == "closed"
    assert "base" not in first.url.params, "the API has no base filter: filtered here"
    # One page holds every PR: the walk finds it, reads it, and reads the page below it
    # again to confirm nothing moved across their edge.
    assert [c.url.params.get("page") for c in calls if c.url.path.endswith("/pulls")] == [
        "1",
        "2",
        "1",
        "2",
    ]

    calls.clear()
    with patch.object(forgejo, "get_client", return_value=_replay(routes, calls)):
        other = await forgejo.merged_prs_since(API, "tok", None, max_prs=50, base="main")
    assert other == []


@pytest.mark.asyncio
async def test_merged_prs_since_stops_at_the_cursor() -> None:
    pulls = FIXTURE["pulls_closed_recentupdate"]
    routes = {"/pulls?page=1": pulls, "/pulls/2231/files": FIXTURE["pull_files"]}
    since = datetime(2026, 11, 26, 13, 0, 0)  # after 2277's update, UTC
    with patch.object(forgejo, "get_client", return_value=_replay(routes, [])):
        prs = await forgejo.merged_prs_since(API, "tok", since, max_prs=50, base="next")
    assert [p.number for p in prs] == [2231]


@pytest.mark.asyncio
async def test_merged_prs_back_to_walks_by_close_time_and_resumes_after_a_close_time() -> None:
    pulls = FIXTURE["pulls_closed_recentclose"]
    routes: dict[str, Any] = {
        **_no_files(pulls),
        "/pulls?page=1": (200, pulls, _next_link("/pulls", 2)),
        "/pulls?page=2": [],
    }
    calls: list[httpx.Request] = []
    oldest = datetime(2026, 11, 1)
    with patch.object(forgejo, "get_client", return_value=_replay(routes, calls)):
        prs, nxt, _ = await forgejo.merged_prs_back_to(API, "tok", oldest, base="next")
    # The walk stops at the first PR closed before `oldest`: nothing left to resume.
    expected = [
        p["number"]
        for p in pulls
        if p["merged"]
        and p["base"]["ref"] == "next"
        and (forgejo._parse_dt(p["closed_at"]) or oldest) >= oldest
    ]
    assert len(expected) == 7 and [p.number for p in prs] == expected and nxt == 0
    assert calls[0].url.params["sort"] == "recentclose"

    # The cap is checked between pages, so the page is read whole and a resume at the
    # returned page never repeats a PR.
    calls.clear()
    with patch.object(forgejo, "get_client", return_value=_replay(routes, calls)):
        prs, nxt, before = await forgejo.merged_prs_back_to(
            API, "tok", datetime(2020, 1, 1), base="next", max_prs=2
        )
    assert len(prs) == 8 and nxt == 2
    assert [c.url.params["page"] for c in calls if c.url.path.endswith("/pulls")] == ["1"]
    with patch.object(forgejo, "get_client", return_value=_replay(routes, [])):
        rest, nxt, _ = await forgejo.merged_prs_back_to(
            API,
            "tok",
            datetime(2020, 1, 1),
            base="next",
            max_prs=2,
            start_page=nxt,
            before=before,
        )
    # Page 2 is empty, so the resume steps back to page 1 and reads again only the PRs
    # closed in the same second as `before`.
    assert nxt == 0 and {p.number for p in rest} <= {p.number for p in prs}


@pytest.mark.asyncio
async def test_merged_pr_none_when_not_merged() -> None:
    pulls = FIXTURE["pulls_closed_recentupdate"]
    merged = next(p for p in pulls if p["number"] == 2231)
    closed = next(p for p in pulls if p["number"] == 2277)
    routes = {
        "/pulls/2231": merged,
        "/pulls/2277": closed,
        "/pulls/2231/files": FIXTURE["pull_files"],
    }
    calls: list[httpx.Request] = []
    with patch.object(forgejo, "get_client", return_value=_replay(routes, calls)):
        assert await forgejo.merged_pr(API, "tok", 2277) is None
        pr = await forgejo.merged_pr(API, "tok", 2231)
    assert [c.url.path.removeprefix("/api/v1/repos/acme/widgets") for c in calls] == [
        "/pulls/2277",
        "/pulls/2231",
        "/pulls/2231/files",
    ]
    assert pr is not None and pr.number == 2231
    assert pr.merged_at == datetime(2026, 11, 26, 13, 28, 29)
    assert pr.files == ["docs/contributor/customization.md"]
    assert pr.author_association == "", "Forgejo names no association"
    with (
        patch.object(forgejo, "get_client", return_value=_replay({}, [])),
        pytest.raises(GitHubError),
    ):
        await forgejo.merged_pr(API, "tok", 1)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("status", "limited"),
    [(429, True), (403, False), (404, False)],
)
async def test_errors_are_the_github_client_errors(status: int, limited: bool) -> None:
    routes = {"/pulls": (status, {"message": "refused"}, {"Retry-After": "30"})}
    with (
        patch.object(forgejo, "get_client", return_value=_replay(routes, [])),
        pytest.raises(GitHubError) as exc,
    ):
        await forgejo.merged_prs_since(API, "tok", None)
    assert isinstance(exc.value, RateLimited) is limited


@pytest.mark.asyncio
async def test_a_connection_failure_is_a_github_error() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        raise httpx.ConnectError("refused", request=request)

    client = httpx.AsyncClient(transport=httpx.MockTransport(handler))
    with patch.object(forgejo, "get_client", return_value=client), pytest.raises(GitHubError):
        await forgejo.pr_files(API, "tok", 1)


# ---- the worker writes the same rows from a Forgejo entry --------------------------


def _forgejo_entry() -> Any:
    return repo_config(
        org="o",
        namespace="code-w",
        repo="forgejo.example.org/acme/widgets",
        git_remote=REMOTE,
        git_branch="next",
        github_token="tok",
        forge="forgejo",
    )


@pytest.mark.asyncio
async def test_worker_writes_pr_rows_for_a_forgejo_entry(monkeypatch: pytest.MonkeyPatch) -> None:
    from server.code.workers import pr_history as w

    # Issues, PR heads and reviews are GitHub's: on, they still never reach Forgejo.
    monkeypatch.setattr(settings, "code_gh_items_enabled", True)
    monkeypatch.setattr(settings, "code_pr_reviews_enabled", True)
    repo = AsyncMock()

    async def _state(org: str, ns: str, key: str) -> str:
        return {"git_head": "a" * 40, "pr_cursor": "2026-01-01T00:00:00"}.get(key, "")

    repo.get_state.side_effect = _state
    repo.gh_item_titles.return_value = {}
    pulls = FIXTURE["pulls_closed_recentupdate"]
    routes = {**_no_files(pulls), "/pulls": pulls, "/pulls/2231/files": FIXTURE["pull_files"]}
    calls: list[httpx.Request] = []
    with (
        patch("server.code.store.index.CodeRepo", return_value=repo),
        patch("server.code.domain.index.repos.configured_repos", return_value=[_forgejo_entry()]),
        patch.object(forgejo, "get_client", return_value=_replay(routes, calls)),
        patch.object(w.run_links, "resolve_pending", AsyncMock()),
    ):
        result = await w.run_pass()
    assert result.errors == [] and result.prs_upserted == 4 and result.reviews_upserted == 0
    table, rows = repo.insert_rows.call_args_list[0].args
    assert table == "code_pr_history"
    row = next(x for x in rows if x["pr_number"] == 2231)
    assert row["files"] == ["docs/contributor/customization.md"]
    assert row["target_branch"] == "next" and row["namespace"] == "code-w"
    assert row["head_ref"] == "feature/locale-loading"
    assert {q.url.path.rsplit("/", 1)[-1] for q in calls} <= {"pulls", "files"}
    assert all(str(q.url).startswith(API) for q in calls)
    newest = max(forgejo._parse_dt(p["updated_at"]) or datetime.min for p in pulls if p["merged"])
    assert repo.set_state.call_args.args[2:] == ("pr_cursor", newest.isoformat())


@pytest.mark.asyncio
async def test_worker_skips_a_host_with_no_pr_source() -> None:
    from server.code.workers import pr_history as w

    cfg = repo_config(repo="forgejo.example.org/acme/w", git_remote=REMOTE)
    with (
        patch("server.code.store.index.CodeRepo", return_value=AsyncMock()),
        patch("server.code.domain.index.repos.configured_repos", return_value=[cfg]),
    ):
        result = await w.run_pass()
    assert result.note == "PR history is not available for git remotes"


@pytest.mark.asyncio
async def test_backfill_walks_by_close_time_and_keeps_its_page() -> None:
    from types import SimpleNamespace

    from server.cli import code_prs

    pulls = FIXTURE["pulls_closed_recentclose"]
    routes = {**_no_files(pulls), "/pulls": pulls}
    repo = AsyncMock()
    repo.get_state.return_value = ""
    repo.gh_item_titles.return_value = {}
    args = SimpleNamespace(months=1, max_prs=10)
    with (
        patch.object(forgejo, "get_client", return_value=_replay(routes, [])),
        patch.object(code_prs, "naive_utc_now", return_value=datetime(2026, 11, 27)),
        patch.object(code_prs, "connect_code_plane", AsyncMock()),
        patch("server.code.store.index.CodeRepo", return_value=repo),
    ):
        rc = await code_prs._backfill_prs_forgejo(args, _forgejo_entry())
    assert rc == 0
    table, rows = repo.insert_rows.call_args.args
    # Merged into `next` and closed within the month; the walk stops at the first PR
    # closed before it, so the one closed a month earlier is not read.
    assert table == "code_pr_history"
    assert sorted(x["pr_number"] for x in rows) == [2231, 2281, 2285, 2286, 2287, 2288, 2290]
    assert repo.set_state.call_args.args[2:] == ("pr_backfill_page", "1")


@pytest.mark.asyncio
@pytest.mark.parametrize("command", ["_backfill_reviews", "_backfill_items", "_backfill_assignees"])
async def test_the_github_only_backfills_send_nothing_for_a_forgejo_entry(command: str) -> None:
    from types import SimpleNamespace

    from server.cli import code_prs

    repo = AsyncMock()
    repo._ch.query_all.return_value = [{"pr_number": 2231}]
    repo.get_state.return_value = ""
    calls: list[httpx.Request] = []
    args = SimpleNamespace(prs=5, pages=1, since=None)
    with (
        patch("server.clients.github.get_client", return_value=_replay({}, calls)),
        patch.object(code_prs, "_repo_cfg", return_value=_forgejo_entry()),
        patch.object(code_prs, "connect_code_plane", AsyncMock()),
        patch("server.code.store.index.CodeRepo", return_value=repo),
    ):
        rc = await getattr(code_prs, command)(args)
    assert rc == 2 and calls == []


def _paged(rows: list[dict[str, Any]], size: int) -> dict[str, Any]:
    """`rows` as `/pulls` pages of `size`, each but the last naming the next."""
    pages = [rows[i : i + size] for i in range(0, len(rows), size)]
    return {
        f"/pulls?page={n}": (200, chunk, _next_link("/pulls", n + 1) if n < len(pages) else {})
        for n, chunk in enumerate(pages, 1)
    }


@pytest.mark.asyncio
async def test_a_backfill_resumed_after_a_reopen_reads_the_pr_that_moved_up() -> None:
    from types import SimpleNamespace

    from server.cli import code_prs

    pulls = FIXTURE["pulls_closed_recentclose"]
    state: dict[str, str] = {}
    written: list[int] = []
    repo = AsyncMock()
    repo.get_state.side_effect = lambda org, ns, key: state.get(key, "")
    repo.set_state.side_effect = lambda org, ns, key, value: state.__setitem__(key, value)
    repo.insert_rows.side_effect = lambda table, rows: written.extend(x["pr_number"] for x in rows)
    repo.gh_item_titles.return_value = {}

    async def backfill(rows: list[dict[str, Any]], max_prs: int) -> int:
        routes = {**_no_files(pulls), **_paged(rows, 3)}
        with (
            patch.object(forgejo, "get_client", return_value=_replay(routes, [])),
            patch.object(code_prs, "naive_utc_now", return_value=datetime(2026, 11, 27)),
            patch.object(code_prs, "connect_code_plane", AsyncMock()),
            patch("server.code.store.index.CodeRepo", return_value=repo),
        ):
            return await code_prs._backfill_prs_forgejo(
                SimpleNamespace(months=1, max_prs=max_prs), _forgejo_entry()
            )

    # The first run stops after page 1: 2290, 2231 and 2277 (closed without merging).
    assert await backfill(pulls, 1) == 0 and state["pr_backfill_page"] == "2"
    # 2277 is reopened, so 2285, the first PR of page 2, moves up into page 1.
    reopened = [p for p in pulls if p["number"] != 2277]
    assert await backfill(reopened, 10) == 0
    assert sorted(set(written)) == [2231, 2281, 2285, 2286, 2287, 2288, 2290]
    assert state["pr_backfill_page"] == "1" and state["pr_backfill_closed"] == ""


@pytest.mark.asyncio
async def test_a_resume_page_past_the_end_of_a_shrunk_list_steps_back() -> None:
    # The saved page was the last one; a reopen emptied it. The walk steps back and
    # reads the PR that moved up, where it used to return nothing and end the backfill.
    pulls = FIXTURE["pulls_closed_recentclose"]
    npages = -(-len(pulls) // 3)
    routes = {**_no_files(pulls), **_paged(pulls, 3), f"/pulls?page={npages + 1}": []}
    before = forgejo._parse_dt(pulls[2]["closed_at"])
    oldest = datetime(2026, 10, 27)

    async def walk(start_page: int) -> list[int]:
        with patch.object(forgejo, "get_client", return_value=_replay(routes, [])):
            prs, _nxt, _before = await forgejo.merged_prs_back_to(
                API, "tok", oldest, base="next", start_page=start_page, before=before
            )
        return [p.number for p in prs]

    expected = await walk(1)
    assert expected and await walk(npages + 1) == expected


@pytest.mark.asyncio
async def test_a_resume_steps_back_past_a_page_that_starts_in_the_boundary_second() -> None:
    # Three PRs closed in the same second straddle a page boundary; a PR above them is
    # reopened, so the unread tie member moves up onto the page before the saved one.
    base = FIXTURE["pulls_closed_recentclose"][0]
    stamps = ["11:00:00", "10:30:00", "10:20:00", "10:10:00", "10:05:00"]
    stamps += ["10:00:00", "10:00:00", "10:00:00", "09:00:00"]
    rows = [
        {
            **base,
            "number": n,
            "merged": True,
            "closed_at": f"2026-11-20T{t}Z",
            "merged_at": f"2026-11-20T{t}Z",
            "base": {**base["base"], "ref": "next"},
        }
        for n, t in enumerate(stamps, 1)
    ]
    # Run 1 read pages 1 and 2 (down to 6, closed 10:00:00); 1 is then reopened.
    reopened = rows[1:]
    routes = {**_no_files(rows), **_paged(reopened, 3)}
    before = forgejo._parse_dt("2026-11-20T10:00:00Z")
    with patch.object(forgejo, "get_client", return_value=_replay(routes, [])):
        prs, _nxt, _before = await forgejo.merged_prs_back_to(
            API, "tok", datetime(2026, 10, 27), base="next", start_page=3, before=before
        )
    assert {7, 8} <= {p.number for p in prs}


def _pr(number: int, updated: str, ref: str = "next") -> dict[str, Any]:
    """The recorded PR 2231 as another PR, updated at `updated`, merged into `ref`."""
    pr = FIXTURE["pulls_closed_recentupdate"][0]
    return {**pr, "number": number, "updated_at": updated, "base": {**pr["base"], "ref": ref}}


@pytest.mark.asyncio
async def test_the_worker_reads_past_ten_pages_of_other_branches_to_its_cursor() -> None:
    from server.code.workers import pr_history as w

    # Newest update first, one PR a page: 9001 into `next`, ten PRs into another
    # branch, 9002 into `next`, then 9003, updated before the cursor.
    others = [_pr(9100 + i, f"2026-11-20T11:{59 - i:02d}:00Z", "v17.0") for i in range(10)]
    rows = [
        _pr(9001, "2026-11-20T12:00:00Z"),
        *others,
        _pr(9002, "2026-11-10T00:00:00Z"),
        _pr(9003, "2026-10-20T00:00:00Z"),
    ]
    routes = {**_no_files(rows), **_paged(rows, 1)}
    repo = AsyncMock()

    async def _state(org: str, ns: str, key: str) -> str:
        return {"git_head": "a" * 40, "pr_cursor": "2026-11-01T00:00:00"}.get(key, "")

    repo.get_state.side_effect = _state
    repo.gh_item_titles.return_value = {}
    with (
        patch("server.code.store.index.CodeRepo", return_value=repo),
        patch("server.code.domain.index.repos.configured_repos", return_value=[_forgejo_entry()]),
        patch.object(forgejo, "get_client", return_value=_replay(routes, [])),
        patch.object(w.run_links, "resolve_pending", AsyncMock()),
    ):
        result = await w.run_pass()
    assert result.errors == []
    _table, written = repo.insert_rows.call_args_list[0].args
    assert sorted(x["pr_number"] for x in written) == [9001, 9002]
    assert repo.set_state.call_args.args[2:] == ("pr_cursor", "2026-11-20T12:00:00")

    # A budget keeps the oldest PRs, so the cursor never passes one left unread.
    since = datetime(2026, 11, 1)
    with patch.object(forgejo, "get_client", return_value=_replay(routes, [])):
        prs = await forgejo.merged_prs_since(API, "tok", since, max_prs=1, base="next")
    assert [p.number for p in prs] == [9002]


@pytest.mark.asyncio
async def test_a_tie_at_the_pr_budget_is_read_with_the_rest_of_its_second() -> None:
    # 9002 and 9003 were updated in the same second and the budget is one PR. The
    # worker's cursor is the newest `updated_at` returned, and the next pass skips
    # everything at or before it, so the cut keeps the tie whole.
    rows = [
        _pr(9001, "2026-11-20T12:00:00Z"),
        _pr(9003, "2026-11-10T00:00:00Z"),
        _pr(9002, "2026-11-10T00:00:00Z"),
    ]
    routes = {**_no_files(rows), **_paged(rows, 2)}
    seen: list[int] = []
    cursor: datetime | None = datetime(2026, 11, 1)
    for _ in range(3):
        with patch.object(forgejo, "get_client", return_value=_replay(routes, [])):
            prs = await forgejo.merged_prs_since(API, "tok", cursor, max_prs=1, base="next")
        if not prs:
            break
        seen += [p.number for p in prs]
        cursor = max(p.updated_at for p in prs)
    assert sorted(seen) == [9001, 9002, 9003]


def _live(
    rows: list[dict[str, Any]],
    size: int,
    after: dict[tuple[int, int], Callable[[], None]] | None = None,
    outage_from: int | None = None,
) -> httpx.AsyncClient:
    """`/pulls` as a server whose list changes between two requests: `rows` newest update
    first, `size` to a page. `after[(page, n)]` runs once the n-th request for `page` is
    answered; every list request from the `outage_from`-th on is a 429. Files are empty."""
    asked: dict[int, int] = {}

    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path.endswith("/files"):
            return httpx.Response(200, json=[])
        page = int(request.url.params["page"])
        n = asked[page] = asked.get(page, 0) + 1
        if outage_from is not None and sum(asked.values()) >= outage_from:
            return httpx.Response(429, json={}, headers={"Retry-After": "30"})
        headers = _next_link("/pulls", page + 1) if page * size < len(rows) else {}
        response = httpx.Response(200, json=rows[(page - 1) * size : page * size], headers=headers)
        if (hook := (after or {}).get((page, n))) is not None:
            hook()
        return response

    return httpx.AsyncClient(transport=httpx.MockTransport(handler))


async def _passes(client: httpx.AsyncClient, cursor: datetime, count: int) -> list[list[int]]:
    """`count` passes of the worker's walk, each from the cursor the last one left."""
    out: list[list[int]] = []
    for _ in range(count):
        with patch.object(forgejo, "get_client", return_value=client):
            prs = await forgejo.merged_prs_since(API, "tok", cursor, max_prs=50, base="next")
        out.append([p.number for p in prs])
        cursor = max([p.updated_at for p in prs], default=cursor)
    return out


@pytest.mark.asyncio
async def test_a_reopen_during_a_pass_does_not_hide_a_pr_from_the_next_pass() -> None:
    # Two PRs a page, newest update first: 4, 3 (closed unmerged), 2, 1. Reopening 3
    # right after the first page is read moves 2 up onto that page, so a walk that
    # trusted its pages would return 1 and 4, save 4 as the cursor, and never reach 2.
    rows = [
        _pr(4, "2026-11-20T00:40:00Z"),
        {**_pr(3, "2026-11-20T00:30:00Z"), "merged": False, "merged_at": None},
        _pr(2, "2026-11-20T00:20:00Z"),
        _pr(1, "2026-11-20T00:10:00Z"),
    ]
    client = _live(rows, 2, after={(1, 1): lambda: rows.pop(1)})
    passes = await _passes(client, datetime(2026, 11, 20), 2)
    assert sorted(n for p in passes for n in p) == [1, 2, 4]


@pytest.mark.asyncio
async def test_a_pr_updated_during_a_pass_does_not_hide_the_one_it_pushes_down() -> None:
    # Five PRs, two a page. Once page 3 is read, a newer PR is added at the top: PR 2
    # moves from page 2 onto page 3, which the walk already read. Reading page 3 again
    # after page 2 shows the move, and the walk keeps 2.
    rows = [_pr(n, f"2026-11-20T00:{n}0:00Z") for n in (5, 4, 3, 2, 1)]
    newer = _pr(6, "2026-11-20T01:00:00Z")
    client = _live(rows, 2, after={(3, 2): lambda: rows.insert(0, newer)})
    (numbers,) = await _passes(client, datetime(2026, 11, 20), 1)
    assert sorted(numbers) == [1, 2, 3, 4, 5, 6]


@pytest.mark.asyncio
async def test_a_failure_mid_walk_keeps_what_the_settled_pages_gave() -> None:
    # 64 PRs, two a page, all after the cursor; the server refuses every list request
    # from the 20th on. The walk starts at the oldest PRs, so the pages it settled are
    # returned and the cursor moves up to them; the next pass goes on from there.
    rows = [_pr(n, f"2026-11-20T{n // 60:02d}:{n % 60:02d}:00Z") for n in range(64, 0, -1)]
    cursor = datetime(2026, 11, 19)
    with patch.object(forgejo, "get_client", return_value=_live(rows, 2, outage_from=20)):
        prs = await forgejo.merged_prs_since(API, "tok", cursor, max_prs=50, base="next")
    got = [p.number for p in prs]
    assert got and got == list(range(1, len(got) + 1))
    cursor = max(p.updated_at for p in prs)
    (more,) = await _passes(_live(rows, 2), cursor, 1)
    assert more[0] == len(got) + 1


def _closed(number: int, closed: str, *, merged: bool = True) -> dict[str, Any]:
    """`_pr(number)` closed at `closed`, merged then unless `merged` is False."""
    pr = _pr(number, "2026-11-20T01:00:00Z")
    return {**pr, "closed_at": closed, "merged": merged, "merged_at": closed if merged else None}


@pytest.mark.asyncio
async def test_a_reopen_within_a_backfill_call_does_not_drop_the_pr_that_moved_up() -> None:
    # Two PRs a page, newest close first: 4, 3 (closed unmerged), 2, 1. Reopening 3
    # right after page 1 is read moves 2 up onto page 1, so a walk that trusted its
    # pages would read only 1 on page 2, return 4 and 1, and call the backfill done.
    rows = [
        _closed(4, "2026-11-20T00:40:00Z"),
        _closed(3, "2026-11-20T00:30:00Z", merged=False),
        _closed(2, "2026-11-20T00:20:00Z"),
        _closed(1, "2026-11-20T00:10:00Z"),
    ]
    client = _live(rows, 2, after={(1, 1): lambda: rows.pop(1)})
    with patch.object(forgejo, "get_client", return_value=client):
        prs, nxt, _before = await forgejo.merged_prs_back_to(
            API, "tok", datetime(2026, 11, 1), base="next"
        )
    assert [p.number for p in prs] == [4, 2, 1] and nxt == 0


@pytest.mark.asyncio
async def test_a_pr_closed_during_a_backfill_call_repeats_no_pr() -> None:
    # A PR closed after page 1 is read lands at the top and pushes 2 down onto page 2:
    # the walk reads page 1 again, and returns each PR once.
    rows = [
        _closed(3, "2026-11-20T00:30:00Z"),
        _closed(2, "2026-11-20T00:20:00Z"),
        _closed(1, "2026-11-20T00:10:00Z"),
    ]
    newer = _closed(5, "2026-11-20T00:50:00Z")
    client = _live(rows, 2, after={(1, 1): lambda: rows.insert(0, newer)})
    with patch.object(forgejo, "get_client", return_value=client):
        prs, nxt, _before = await forgejo.merged_prs_back_to(
            API, "tok", datetime(2026, 11, 1), base="next"
        )
    assert [p.number for p in prs] == [3, 2, 1] and nxt == 0


def test_a_pr_link_keeps_the_port_of_the_remote() -> None:
    # A host served on 8443: the API URL and the PR link both keep the port, and the
    # link reaches the evidence the blame op returns.
    from server.code.domain.index import blame_range as br

    cfg = repo_config(
        repo="forgejo.example.org/acme/widgets",
        git_remote="https://forgejo.example.org:8443/acme/widgets.git",
        forge="forgejo",
    )
    link = "https://forgejo.example.org:8443/acme/widgets/pulls/7"
    assert forgejo_api_repo(cfg.git_remote).startswith("https://forgejo.example.org:8443/")
    assert pr_web_url(cfg.repo, 7, git_remote=cfg.git_remote, forge=cfg.forge) == link
    (candidate,) = br.merge_legs(
        br.Attribution(),
        [{"pr_number": 7, "title": "Fix"}],
        range_len=1,
        branch_points=[],
        repo=cfg.repo,
        git_remote=cfg.git_remote,
        forge=cfg.forge,
    )
    assert candidate.url == link
    # An SSH remote's port is its SSH port: the link is the API's, on HTTPS's own.
    ssh = "ssh://git@forgejo.example.org:2222/acme/widgets.git"
    assert pr_web_url(cfg.repo, 7, git_remote=ssh, forge="forgejo") == (
        "https://forgejo.example.org/acme/widgets/pulls/7"
    )
