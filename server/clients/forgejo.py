"""Forgejo REST API client for the code plane's merged-PR history.

The counterpart of `github.merged_prs_since` for a repository on a Forgejo host: merged
PRs with their files and reviewers (`loom.code_pr_history`). It returns `github`'s
`MergedPR` and raises its errors (`GitHubError`, `RateLimited` for a 429), so the worker
keeps one "stop, cursor unmoved" path for both sources.

`repo` is the API URL of the repository (`remote.forgejo_api_repo`). Where the API
differs from GitHub's:

- Pages follow the `Link: rel="next"` header; the server caps a page at its
  `MAX_RESPONSE_ITEMS` (50 by default) whatever `limit` asks for.
- Timestamps carry the server's UTC offset; they are converted to naive UTC.
- `/pulls` has no `base` filter: the target branch is filtered here, on `base.ref`.
- There is no merged-date search: the backfill walks closed PRs by close time
  (`sort=recentclose`, Forgejo 12 or later).
"""

from __future__ import annotations

import logging
from datetime import UTC, datetime
from typing import Any

import httpx

from server.clients._http import get_ca_client
from server.clients.github import (
    GitHubError,
    MergedPR,
    RateLimited,
    pr_assignees,
    pr_base_ref,
    pr_head_ref,
)
from server.settings import settings

logger = logging.getLogger("loom.clients.forgejo")

# Forgejo caps a page at its own MAX_RESPONSE_ITEMS (50 by default), so a larger value
# would change nothing.
_PAGE_SIZE = 50  # not a setting: the server's own cap
_ATTEMPTS = 3  # not a setting: a consistency retry while the list moves under the walk


def get_client() -> httpx.AsyncClient:
    """The client for the Forgejo host: it verifies against `LOOM_CODE_GIT_CA_FILE`, the
    bundle git trusts the same host by, and against the default roots when that is unset."""
    return get_ca_client(settings.code_git_ca_file)


def _headers(token: str) -> dict[str, str]:
    h = {"Accept": "application/json", "User-Agent": "loom-code-intel/1.0"}
    if token:
        h["Authorization"] = f"token {token}"
    return h


def _has_next(resp: httpx.Response) -> bool:
    return 'rel="next"' in resp.headers.get("Link", "")


async def _get_page(
    url: str, token: str, params: dict[str, Any]
) -> tuple[list[dict[str, Any]], bool]:
    """One list page's objects and whether the server names a next page. Every failure
    is a `GitHubError` (a 429 its `RateLimited` subclass)."""
    body, resp = await _get(url, token, params)
    if not isinstance(body, list):
        raise GitHubError(f"GET {url} -> expected a JSON array, got {type(body).__name__}")
    return [item for item in body if isinstance(item, dict)], _has_next(resp)


async def _get(url: str, token: str, params: dict[str, Any]) -> tuple[Any, httpx.Response]:
    """One response's JSON body and the response. Every failure is a `GitHubError` (a 429
    its `RateLimited` subclass)."""
    try:
        resp = await get_client().get(url, headers=_headers(token), params=params)
    except httpx.RequestError as e:
        raise GitHubError(f"GET {url} -> {type(e).__name__}") from e
    except OSError as e:  # the CA bundle cannot be read
        logger.warning("LOOM_CODE_GIT_CA_FILE %s cannot be read: %s", settings.code_git_ca_file, e)
        raise GitHubError("LOOM_CODE_GIT_CA_FILE cannot be read") from e
    if resp.status_code == 429:
        raise RateLimited(f"rate limited; retry after {resp.headers.get('Retry-After', '?')}s")
    if resp.status_code >= 400:
        raise GitHubError(f"GET {url} -> {resp.status_code}: {resp.text[:200]}")
    try:
        return resp.json(), resp
    except ValueError as e:
        raise GitHubError(f"GET {url} -> {resp.status_code}: body is not JSON") from e


def _parse_dt(s: str | None) -> datetime | None:
    """An RFC 3339 timestamp with any offset as naive UTC."""
    if not s:
        return None
    dt = datetime.fromisoformat(s.replace("Z", "+00:00"))
    if dt.tzinfo is not None:
        dt = dt.astimezone(UTC)
    return dt.replace(tzinfo=None)


async def pr_files(repo: str, token: str, number: int, *, max_pages: int = 12) -> list[str]:
    """Changed file paths of one PR (capped at max_pages pages)."""
    files: list[str] = []
    for page in range(1, max_pages + 1):
        rows, more = await _get_page(
            f"{repo}/pulls/{int(number)}/files", token, {"limit": _PAGE_SIZE, "page": page}
        )
        files.extend(str(r.get("filename") or "") for r in rows)
        if not more:
            break
    return [f for f in files if f]


async def _hydrate_pr(
    repo: str, token: str, pr: dict[str, Any], merged: datetime, updated: datetime | None
) -> MergedPR:
    return MergedPR(
        number=int(pr["number"]),
        title=str(pr.get("title") or "")[:500],
        author=str((pr.get("user") or {}).get("login") or ""),
        labels=[str(lb.get("name") or "") for lb in pr.get("labels") or []][:20],
        merge_commit_sha=str(pr.get("merge_commit_sha") or ""),
        merged_at=merged,
        updated_at=updated or merged,
        opened_at=_parse_dt(pr.get("created_at")),
        additions=int(pr.get("additions") or 0),
        deletions=int(pr.get("deletions") or 0),
        files=await pr_files(repo, token, int(pr["number"])),
        assignees=pr_assignees(pr),
        body=str(pr.get("body") or ""),
        target_branch=pr_base_ref(pr),
        head_ref=pr_head_ref(pr),
    )


async def merged_pr(repo: str, token: str, number: int) -> MergedPR | None:
    """One PR of `repo` (the API base `<host>/api/v1/repos/<owner>/<name>`) with its
    files, or None when it is not merged."""
    url = f"{repo}/pulls/{int(number)}"
    pr, _resp = await _get(url, token, {})
    if not isinstance(pr, dict):
        raise GitHubError(f"GET {url} -> expected a JSON object, got {type(pr).__name__}")
    merged = _merged_into(pr, "")
    if merged is None:
        return None
    return await _hydrate_pr(repo, token, pr, merged, _parse_dt(pr.get("updated_at")))


def _merged_into(pr: dict[str, Any], base: str) -> datetime | None:
    """merged_at of a PR merged into `base` ('' = any branch); None otherwise."""
    merged = _parse_dt(pr.get("merged_at")) if pr.get("merged") is not False else None
    if merged is None or (base and pr_base_ref(pr) != base):
        return None
    return merged


async def _closed_page(repo: str, token: str, page: int) -> tuple[list[dict[str, Any]], bool]:
    return await _get_page(
        f"{repo}/pulls",
        token,
        {"state": "closed", "sort": "recentupdate", "limit": _PAGE_SIZE, "page": page},
    )


def _is_past(prs: list[dict[str, Any]], since: datetime | None) -> bool:
    """No PR on this page was updated after `since` (an empty page is past it)."""
    first = _parse_dt(prs[0].get("updated_at")) if prs else None
    return not prs or (since is not None and first is not None and first <= since)


async def _last_page_after(
    repo: str, token: str, since: datetime | None, pages: dict[int, list[dict[str, Any]]]
) -> int:
    """The highest page that holds a PR updated after `since` (0: none), by galloping
    and then bisecting: the list is newest update first, so the pages are in order.
    Leaves every page it read, and the one below the answer, in `pages`."""
    lo, hi = 0, 1
    while True:
        pages[hi], more = await _closed_page(repo, token, hi)
        if _is_past(pages[hi], since):
            break
        if not more:  # the last page still holds PRs after `since`
            lo, hi = hi, hi + 1
            pages[hi] = []
            break
        lo, hi = hi, hi * 2
    while hi - lo > 1:
        mid = (lo + hi) // 2
        pages[mid], _ = await _closed_page(repo, token, mid)
        lo, hi = (lo, mid) if _is_past(pages[mid], since) else (mid, hi)
    return lo


async def _verified_page(
    repo: str, token: str, page: int, below: list[dict[str, Any]]
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]] | None:
    """`page` and the page below it (older), read so that no PR slipped across the edge
    between them: the page below, read again after this one, matches the earlier read
    `below`. A PR updated meanwhile pushes the one at this page's end onto the page
    below, where neither read has it; the second read of that page has it. None when
    the list keeps moving."""
    for _ in range(_ATTEMPTS):
        rows, _ = await _closed_page(repo, token, page)
        again, _ = await _closed_page(repo, token, page + 1)
        if [p.get("number") for p in again] == [p.get("number") for p in below]:
            return rows, again
        below = again
    return None


async def merged_prs_since(
    repo: str,
    token: str,
    since: datetime | None,
    *,
    max_prs: int = 50,
    base: str = "",
) -> list[MergedPR]:
    """PRs merged into `base` and updated after `since`, with files, oldest-updated
    first. The list is closed PRs newest update first (`sort=recentupdate`) with no
    branch filter and no `since`, so this finds the page that holds `since`, then reads
    upward from it, oldest first, until it has `max_prs` PRs (plus any updated in the
    same second as the last of them) or reaches the newest page. A page counts only
    once the page below it, read again, is unchanged, and a PR updated in the newest
    second read waits for the next page. So the newest `updated_at` returned is a
    cursor that no PR reopened, updated or tied at a page edge hides behind, and a
    request that fails after some pages returns the PRs they settled: the next pass
    reads on from there."""
    pages: dict[int, list[dict[str, Any]]] = {}
    found: dict[int, tuple[datetime, dict[str, Any], datetime]] = {}
    edge: datetime | None = None  # PRs updated at or after it may have peers on the next page
    failure: GitHubError | None = None

    def settled() -> list[tuple[datetime, dict[str, Any], datetime]]:
        rows = sorted(found.values(), key=lambda f: (f[0], f[1]["number"]))
        return [f for f in rows if edge is None or f[0] < edge]

    try:
        last = await _last_page_after(repo, token, since, pages)
        below = pages.get(last + 1, [])
        for page in range(last, 0, -1):
            verified = await _verified_page(repo, token, page, below)
            if verified is None:
                break
            rows, below = verified[0], verified[1]
            for pr in [*below, *rows]:
                updated = _parse_dt(pr.get("updated_at"))
                if since is not None and updated is not None and updated <= since:
                    continue
                merged = _merged_into(pr, base)
                if merged is not None:
                    found[int(pr["number"])] = (updated or merged, pr, merged)
            if page == 1:
                edge = None
            elif rows:
                edge = _parse_dt(rows[0].get("updated_at"))
            if len(settled()) >= max_prs:
                break
            below = rows
    except GitHubError as e:  # a rate limit included: keep what the settled pages gave
        failure = e
    out = settled()
    if failure is not None and not out:
        raise failure
    if len(out) > max_prs:
        # Keep the PRs updated in the same second as the last one kept: the cursor is
        # that second, and the next pass skips every PR at or before it.
        out = [f for f in out if f[0] <= out[max_prs - 1][0]]
    return [await _hydrate_pr(repo, token, pr, m, u) for u, pr, m in out]


async def _page_by_close(repo: str, token: str, page: int) -> tuple[list[dict[str, Any]], bool]:
    return await _get_page(
        f"{repo}/pulls",
        token,
        {"state": "closed", "sort": "recentclose", "limit": _PAGE_SIZE, "page": page},
    )


async def merged_prs_back_to(
    repo: str,
    token: str,
    oldest: datetime,
    *,
    max_prs: int = 1000,
    base: str = "",
    start_page: int = 1,
    before: datetime | None = None,
    max_pages: int = 20,
) -> tuple[list[MergedPR], int, datetime | None]:
    """PRs merged into `base` and closed at or after `oldest`, newest close first
    (`sort=recentclose`), resuming after the close time `before`; returns them with the
    page to resume at (0 once the walk reached `oldest` or the last page) and the close
    time of the last PR read. The page is only where to look: a reopened PR leaves the
    list and moves the later ones up, so a resume steps back from `start_page` while the
    page is empty or starts at or past `before`, and skips the PRs closed after it.
    Within one call, the walk reads the page above again after each new page, and goes
    on only when it is unchanged: a PR reopened above moves the first PR of the new page
    onto the page above, and the walk then reads that page again, skipping the PRs it
    has. The check compares the page above with its first read, so a PR reopened above
    it and another closed between the two reads of one step, which put that page back
    as it was, can still hide the PR at the edge, as can a shift of more than a page
    between two requests; a finished walk starts over at page 1 on the next run and
    reads it.
    A page is read whole, so `max_prs` is checked between pages, and should exceed
    the number of PRs closed in one second, or a resume re-reads the boundary second and
    makes no progress. The deep-history backfill: the API has no merged-date search, and
    close time is merge time for a merged PR. `sort=recentclose` needs Forgejo 12 or
    later; older servers ignore it and answer in creation order."""
    out: list[MergedPR] = []
    read: set[int] = set()
    page = max(1, start_page)
    seek = before is not None
    above: list[dict[str, Any]] | None = None  # the page above `page`, as the walk read it
    for _ in range(max_pages):
        prs, more = await _page_by_close(repo, token, page)
        if above is not None:
            again, again_more = await _page_by_close(repo, token, page - 1)
            if [p.get("number") for p in again] != [p.get("number") for p in above]:
                page, prs, more = page - 1, again, again_more
        first = _parse_dt(prs[0].get("closed_at")) if prs else None
        if seek and before is not None and page > 1 and (first is None or first <= before):
            page -= 1
            continue
        seek = False
        for pr in prs:
            closed = _parse_dt(pr.get("closed_at"))
            if closed is not None and before is not None and closed > before:
                continue  # read before the resume
            if int(pr["number"]) in read:
                continue  # read already, before the list moved
            if closed is not None and closed < oldest:
                return out, 0, before
            before = closed or before
            read.add(int(pr["number"]))
            merged = _merged_into(pr, base)
            if merged is None:
                continue
            out.append(await _hydrate_pr(repo, token, pr, merged, _parse_dt(pr.get("updated_at"))))
        if not more:
            return out, 0, before
        above = prs
        page += 1
        if len(out) >= max_prs:
            return out, page, before
    return out, page, before
