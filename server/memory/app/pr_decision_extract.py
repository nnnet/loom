"""Read-back: the decision extractor over a merged pull request's description.

The PR's title and description, without its Loom decisions block, HTML comments,
checkbox lines and CI blocks (`pr_lexemes.strip_for_read_back`), are read as one source
of the extractor (`decision_extract.extract_source`) with the PR profile: the model sees
the text fenced as data, a decision needs an exact quote of its outcome and of a reason,
at most `PR_MAX_CANDIDATES` are kept, and each is written undecided into the
repository's trunk code namespace under the extractor's identity, citing
`pr:<host>/<owner>/<name>#<n>`, with the PR's files it names, `valid_at` the merge time,
and `source_class` `external` unless the forge shows the author as trusted. A candidate
that restates a line of the PR's unedited block, a team decision a run linked to the PR
recorded in the trunk, or a decision a person deleted writes nothing.
"""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Final

from server.auth.context import current_auth
from server.code.domain.index.repos import derived_once
from server.core.background import TaskSet
from server.memory.app import decisions as svc
from server.memory.app.decision_extract import (
    ExtractReport,
    ExtractSource,
    Target,
    _Located,
    _windows,
    extract_source,
    no_model_error,
)
from server.memory.domain import decision_extract as dx
from server.memory.domain.decision_schema import PR_SOURCE_TAG
from server.memory.domain.lineage import pr_citation
from server.memory.store import records
from server.settings import settings

# not a setting: the runs a PR links whose team decisions read-back compares
RUN_LINKS_MAX: Final = 5
# not a setting: the run decisions one support check reads
RUN_STORED_MAX: Final = 50
# not a setting: the decisions one run recorded that read-back reads
RUN_DECISIONS_MAX: Final = 10


@dataclass(frozen=True, slots=True)
class PrText:
    """One merged PR as read-back reads it."""

    repo: str  # host/owner/name (event_coverage.display_repo)
    repo_id: str
    number: int
    title: str
    body: str  # strip_for_read_back(title, description)
    files: tuple[str, ...]
    merged_at: datetime  # naive UTC
    author_association: str
    forge: str  # github | forgejo
    block_claims: tuple[str, ...]


async def extract_pr(
    org: str,
    trunk: str,
    pr: PrText,
    *,
    dry_run: bool,
    may_write: Callable[[], bool] | None = None,
    writes: TaskSet | None = None,
    read_deadline: float | None = None,
) -> ExtractReport:
    """Read one merged PR's description into undecided decisions in `trunk`, the
    repository's trunk code namespace, citing `pr:<repo>#<n>`. Runs as the deployment
    (the read-back worker, the server CLI): it checks no grant, so it refuses inside a
    request."""
    if current_auth() is not None:
        raise RuntimeError("extract_pr runs as the deployment, never for a request")
    uri = pr_citation(pr.repo, pr.number)
    if error := no_model_error():
        return ExtractReport(uri, dry_run, error=error)
    merged = pr.merged_at.replace(tzinfo=UTC)
    source = ExtractSource(
        source_uri=uri,
        # The body opens with the title.
        title="",
        windows=_windows(
            dx.pr_chunks(uri, pr.body), set(), settings.memory_decision_extract_window_chars
        ),
        profile="pr_description",
        metadata={
            "source_kind": "pr",
            "source_item_type": "pr_description",
            "source_modified_at": merged.isoformat(),
        },
        tags=(PR_SOURCE_TAG, f"repo:{pr.repo_id}"),
        owner="-",
        revision=0,
        files=pr.files,
        source_class=dx.pr_source_class(pr.forge, pr.author_association),
        valid_at=pr.merged_at,
        block_claims=pr.block_claims,
        recorded=await _run_decisions(org, trunk, pr),
        max_candidates=dx.PR_MAX_CANDIDATES,
        # Unlocated: the stripped body is no stored text a quote's range could count in.
        located=_Located("", None, "document", merged),
    )
    # The rows go to the trunk, which is the repository's own namespace: no row tag.
    t = Target(trunk, trunk, trunk, f"repo:{pr.repo_id}")
    with derived_once():
        return await extract_source(
            org,
            t,
            source,
            dry_run=dry_run,
            max_per_section=dx.PR_MAX_CANDIDATES,
            read_deadline=read_deadline,
            may_write=may_write,
            writes=writes,
        )


async def _run_decisions(org: str, trunk: str, pr: PrText) -> tuple[str, ...]:
    """Statements of the team decisions the PR's linked runs recorded in the trunk, newest
    first, for the support check: a candidate restating one writes nothing. Any stage: a
    proposed one restated would be a second undecided row of the same decision. A
    decision recorded in a session's namespace, or for one user, is no trunk row the
    team reads, so a row read back beside it is no copy. A failed read raises: going on
    without it could write a copy."""
    from server.code.app import run_links  # code/app imports memory/app

    links = await run_links.for_prs(org, pr.repo_id, [pr.number])
    run_ids = list(dict.fromkeys(str(r["run_id"]) for r in links))[:RUN_LINKS_MAX]
    if not run_ids:
        return ()
    found = await records.decision_keys_for_runs(org, trunk, run_ids, per_run=RUN_DECISIONS_MAX)
    keys = list(dict.fromkeys(k for _run, k in found))
    history = await records.decision_record_history(org, trunk, keys) if keys else {}
    team = [
        h
        for k in keys
        if (h := history.get(k)) is not None
        and h.newest_user_id == "-"
        and h.newest_session_id == "-"
    ]
    team.sort(key=lambda h: h.newest_at, reverse=True)
    return tuple(
        dx.stored_statement(svc.parse_record_json(h.newest_json)) for h in team[:RUN_STORED_MAX]
    )
