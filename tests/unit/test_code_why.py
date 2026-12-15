"""code.why: the merged pull requests that last changed a range, from a blame over the PR
history from its oldest merge, with the runs the caller reads linked to each and the
decisions linked to the file. An unreadable repository answers as an unknown one, and an
unreadable linked run as no link at all."""

from __future__ import annotations

from datetime import datetime
from types import SimpleNamespace
from typing import Any

import pytest

import server.auth.authz as authz
import server.tasks.app.linked_runs as linked_runs_app
from server.code.api.models_history import (
    CodeBlameRangeOutput,
    CodeWhyInput,
    CodeWhyOutput,
    WhyPr,
)
from server.code.app import repo_scope, run_links, why
from server.code.app.at_commit import AtCommit
from server.code.domain.index.remote import repo_tag
from server.code.domain.index.repos import RegistryUnread
from server.core.errors import ValidationError
from server.identity.domain.read_scope import (
    NARROW_REFUSED_OPS,
    NARROW_SAFE_OPS,
    SCOPED_OPS,
    honours_read_scope,
)
from server.memory.app.code_plane_reads import DecisionRows
from server.observability import degradations
from server.operations.base import Role
from server.operations.registry import OPERATIONS_BY_NAME
from server.tasks.api.models_run import LinkedRun
from server.tasks.app.linked_runs import LinkedViews

REAL_LINKED_RUNS = run_links.linked_runs

ORG, TRUNK, RELEASE = "acme", "code-acme", "code-acme-26-3"
REMOTE = "https://github.com/acme/api.git"
REPO_ID = repo_tag(REMOTE).removeprefix("repo:")
PATH = "src/billing/rounding.py"
MERGE, PARENT, HEAD = "a" * 40, "b" * 40, "e" * 40
DIRECT = "d" * 40
REPOSITORY = repo_scope.Repository(REPO_ID, "acme/api", TRUNK)
MERGED = datetime(2025, 11, 3, 9, 30)


def _cfg(namespace: str, branch: str) -> Any:
    return SimpleNamespace(
        org=ORG, namespace=namespace, git_branch=branch, git_remote=REMOTE, repo="acme/api"
    )


CFGS = {TRUNK: _cfg(TRUNK, "main"), RELEASE: _cfg(RELEASE, "26.3")}


class _Repo:
    def __init__(self) -> None:
        self.horizon: dict[str, dict[str, Any] | None] = {
            TRUNK: {"merge_sha": MERGE, "merged_at": MERGED}
        }
        self.reads: list[tuple[str, str]] = []

    async def ledger_horizon_row(self, org: str, ns: str, *, branch: str) -> Any:
        self.reads.append((ns, branch))
        return self.horizon.get(ns)


def _candidate(pr: int, lines: int, **extra: Any) -> dict[str, Any]:
    return {
        "pr_number": pr,
        "title": f"Change {pr}",
        "author": "alice",
        "merged_at": "2026-02-01T00:00:00+00:00",
        "url": f"https://github.com/acme/api/pull/{pr}",
        "lines_blamed": lines,
        "merge_commit_sha": MERGE,
        "evidence": "blame" if lines else "ledger",
        "first_release": "26.2",
        **extra,
    }


def _blame(**kw: Any) -> CodeBlameRangeOutput:
    base: dict[str, Any] = {
        "verdict": "candidates",
        "candidates": [_candidate(812, 3)],
        "range": {"start": 10, "end": 12, "requested_end": 12, "truncated": False},
        "lines": {"total": 3, "attributed": 3, "noise": 0, "outside_window": 0, "unmapped": 0},
        "legs": {"blame": {"status": "ok"}, "ledger": {"status": "ok"}},
    }
    return CodeBlameRangeOutput(**{**base, **kw})


def _run(**kw: Any) -> dict[str, Any]:
    full = {
        "run_id": "run-1",
        "namespace": "team-a",
        "pr_number": 812,
        "agent": "claude-code",
        "client": "claude-code",
        "started_by": "human:bob",
        "started_at": "2026-01-30T10:00:00.000Z",
        "outcome": "completed",
        "link_source": "trailer",
        "goal": "Fix the rounding of totals",
        "summary": {"done": "Rounded half to even", "dropped": ["the currency table"]},
        "requirements": [{"id": "R1", "covered": True, "text": "totals round half to even"}],
        "checks": [{"name": "pytest", "latest": "pass", "streak": 2}],
        "decisions": [
            {
                "memory_key": "decision:rounding",
                "namespace": "team-a",
                "scenario": "how to round",
                "outcome": "half to even",
                "alternatives": ["half up"],
            }
        ],
    }
    return LinkedRun.model_validate({**full, **kw}).model_dump(mode="json")


@pytest.fixture
def wired(monkeypatch: pytest.MonkeyPatch) -> SimpleNamespace:
    repo = _Repo()
    state = SimpleNamespace(
        repo=repo,
        reach={TRUNK: True, RELEASE: True},
        known=True,
        registry_unread=False,
        blame=_blame(),
        blame_inputs=[],
        views=LinkedViews({}, 0, ()),
        link_calls=[],
        links_error=None,
        decisions=DecisionRows([], []),
        decisions_error=None,
        metrics=[],
        traces=[],
        parent=PARENT,
    )

    def resolve_repository(org: str, ref: str) -> Any:
        if state.registry_unread:
            raise RegistryUnread("registry unread")
        return REPOSITORY if state.known and ref else None

    def repositories_by_id(org: str) -> dict[str, Any]:
        if state.registry_unread:
            raise RegistryUnread("registry unread")
        return {REPO_ID: REPOSITORY} if state.known else {}

    def repo_for_namespace(org: str, ns: str) -> Any:
        return CFGS.get(ns)

    async def row_reach(org: str, ns: str, role: Role = Role.VIEWER) -> bool | None:
        return state.reach.get(ns, False)

    async def blame(input: Any, **kw: Any) -> CodeBlameRangeOutput:
        assert kw == {"lines_only": True}  # no tracker facts or release points are read
        state.blame_inputs.append(input)
        return state.blame

    async def linked(org: str, repo_id: str, **kw: Any) -> LinkedViews:
        state.link_calls.append((repo_id, kw))
        if state.links_error:
            raise state.links_error
        return state.views

    async def decisions(org: str, trunk: str, paths: Any, *, limit: int) -> DecisionRows:
        if state.decisions_error:
            raise state.decisions_error
        return state.decisions

    async def history_dir(cfg: Any, **kw: Any) -> tuple[str, str]:
        return "/mirror", ""

    async def resolve_commit(git_dir: str, rev: str) -> str:
        if not state.parent:
            raise ValueError("no parent")
        return state.parent

    monkeypatch.setattr(repo_scope, "resolve_repository", resolve_repository)
    monkeypatch.setattr(repo_scope, "repositories_by_id", repositories_by_id)
    monkeypatch.setattr(repo_scope, "repo_for_namespace", repo_for_namespace)
    monkeypatch.setattr(why, "repo_for_namespace", repo_for_namespace)
    monkeypatch.setattr(authz, "row_reach", row_reach)
    monkeypatch.setattr(why, "CodeRepo", lambda: repo)
    monkeypatch.setattr(why, "require_code_intel", lambda: None)
    monkeypatch.setattr(why, "handle_code_blame_range", blame)
    monkeypatch.setattr(run_links, "linked_runs", linked)
    monkeypatch.setattr(why, "decisions_for_paths", decisions)
    monkeypatch.setattr(why.mirrors, "history_dir", history_dir)
    monkeypatch.setattr(why.gitrepo, "resolve_commit", resolve_commit)
    monkeypatch.setattr(why.settings, "code_pr_history_enabled", True)
    monkeypatch.setattr(why, "record_code_why_verdict", lambda **kw: state.metrics.append(kw))
    monkeypatch.setattr(why, "schedule_code_trace", lambda **kw: state.traces.append(kw))
    return state


def _input(**kw: Any) -> CodeWhyInput:
    base: dict[str, Any] = {
        "org": ORG,
        "repo": "acme/api",
        "path": PATH,
        "start_line": 10,
        "end_line": 12,
    }
    return CodeWhyInput(**{**base, **kw})


def _wire(out: CodeWhyOutput) -> dict[str, Any]:
    return out.model_dump(mode="json", exclude={"trace_run_id"})


def test_the_op_is_an_experimental_handler_gated_viewer_read_refused_to_narrowed_tokens() -> None:
    op = OPERATIONS_BY_NAME["code.why"]
    assert op.maturity == "experimental" and op.required_role == Role.VIEWER
    assert op.idempotent and op.skip_namespace_authz and op.row_scoped
    assert "code.why" not in NARROW_SAFE_OPS and "code.why" not in SCOPED_OPS
    assert "code.why" in NARROW_REFUSED_OPS and not honours_read_scope("code.why")


async def test_a_range_ending_above_its_start_is_refused_in_the_handler(wired) -> None:
    inp = _input(start_line=12, end_line=10)  # the model constructs: the gate runs first
    with pytest.raises(ValidationError):
        await why.handle_code_why(inp)
    assert not wired.blame_inputs


@pytest.mark.parametrize("case", ["unknown", "refused", "unverified", "registry_unread"])
async def test_an_unreadable_repository_answers_as_an_unknown_one(wired, case: str) -> None:
    if case == "unknown":
        wired.known = False
    elif case == "refused":
        wired.reach[TRUNK] = False
    elif case == "unverified":
        wired.reach[TRUNK] = None
    else:
        wired.registry_unread = True
    out = await why.handle_code_why(_input())
    assert out.model_dump(mode="json") == CodeWhyOutput(
        causes=["repo_not_indexed"], path=PATH
    ).model_dump(mode="json")
    assert not wired.blame_inputs and not wired.traces
    assert wired.metrics == [{"verdict": "unknown", "hidden_linked": False}]


async def test_a_code_namespace_names_the_repository_without_repo(wired) -> None:
    out = await why.handle_code_why(_input(repo="", namespace=TRUNK))
    assert (out.repo, out.namespace, out.verdict) == ("acme/api", TRUNK, "no_readable_run")


async def test_pr_history_off_reads_no_blame(wired, monkeypatch) -> None:
    monkeypatch.setattr(why.settings, "code_pr_history_enabled", False)
    out = await why.handle_code_why(_input())
    assert (out.verdict, out.causes, out.repo) == ("unknown", ["pr_history_off"], "acme/api")
    assert not wired.blame_inputs and not wired.repo.reads


async def test_no_ledger_row_answers_no_ledger_and_is_not_kept(wired) -> None:
    wired.repo.horizon = {}
    out = await why.handle_code_why(_input())
    assert (out.verdict, out.causes) == ("unknown", ["no_ledger"]) and not wired.blame_inputs
    await why.handle_code_why(_input())
    assert len(wired.repo.reads) == 2  # None is not cached: the ingest fills the ledger


async def test_blame_reads_from_the_horizon_parent_in_blame_order_once_cached(wired) -> None:
    out = await why.handle_code_why(_input(limit_prs=2, consumer="claude-code"))
    (sent,) = wired.blame_inputs
    assert (sent.from_sha, sent.stage, sent.reviews_per_pr, sent.limit) == (
        PARENT,
        "last_touched",
        0,
        2,
    )
    assert (sent.consumer, sent.namespace, sent.path) == ("code_why", TRUNK, PATH)
    assert (sent.start_line, sent.end_line) == (10, 12)
    assert out.pr_history_from == "2025-11-03"
    assert out.range == {"start": 10, "end": 12, "truncated": False}
    assert wired.repo.reads == [(TRUNK, "main")]
    await why.handle_code_why(_input())
    assert wired.repo.reads == [(TRUNK, "main")]  # the horizon came from the cache


async def test_a_horizon_whose_parent_the_mirror_lacks_is_the_merge_and_not_kept(wired) -> None:
    wired.parent = ""
    await why.handle_code_why(_input())
    assert wired.blame_inputs[0].from_sha == MERGE
    await why.handle_code_why(_input())
    assert len(wired.repo.reads) == 2


async def test_a_release_namespace_horizon_is_the_older_of_its_ledger_and_the_trunks(
    wired,
) -> None:
    wired.repo.horizon[RELEASE] = {"merge_sha": "c" * 40, "merged_at": datetime(2026, 3, 1)}
    degradations.begin()
    out = await why.handle_code_why(_input(namespace=RELEASE))
    assert out.namespace == RELEASE and out.pr_history_from == "2025-11-03"
    assert sorted(wired.repo.reads) == [(TRUNK, "main"), (RELEASE, "26.3")]
    # a caller who cannot read the trunk reads the branch's ledger alone, never the
    # horizon a trunk reader left in the cache
    wired.repo.reads.clear()
    wired.reach[TRUNK] = False
    out = await why.handle_code_why(_input(namespace=RELEASE))
    assert out.pr_history_from == "2026-03-01" and wired.repo.reads == [(RELEASE, "26.3")]
    assert degradations.current() == []  # a refused trunk is no unread one
    # and the trunk reader's horizon is still its own
    wired.repo.reads.clear()
    wired.reach[TRUNK] = True
    out = await why.handle_code_why(_input(namespace=RELEASE))
    assert out.pr_history_from == "2025-11-03" and wired.repo.reads == []


async def test_an_unread_trunk_grant_reads_the_branchs_ledger_and_names_it_in_degraded(
    wired,
) -> None:
    wired.repo.horizon[RELEASE] = {"merge_sha": "c" * 40, "merged_at": datetime(2026, 3, 1)}
    wired.reach[TRUNK] = None
    degradations.begin()
    out = await why.handle_code_why(_input(namespace=RELEASE))
    assert out.pr_history_from == "2026-03-01" and wired.repo.reads == [(RELEASE, "26.3")]
    assert "identity: why_trunk_unverified" in degradations.current()


@pytest.mark.parametrize(
    "blame",
    [
        _blame(legs={"blame": {"status": "blame_failed"}}, causes=["blame_failed"]),
        _blame(verdict="unknown", candidates=[], causes=["window_unresolved"], legs={}),
    ],
)
async def test_a_blame_that_attributed_no_line_names_no_pr(wired, blame) -> None:
    wired.blame = blame
    out = await why.handle_code_why(_input())
    assert out.verdict == "unknown" and out.prs == [] and out.causes == blame.causes
    assert not wired.link_calls


async def test_ledger_only_candidates_are_dropped(wired) -> None:
    wired.blame = _blame(candidates=[_candidate(812, 3), _candidate(900, 0)])
    out = await why.handle_code_why(_input())
    assert [p.pr_number for p in out.prs] == [812]
    assert wired.link_calls[0][1]["prs"] == [812]


async def test_a_readable_linked_run_is_served_whole(wired) -> None:
    wired.views = LinkedViews({812: [_run()]}, 0, ())
    out = await why.handle_code_why(_input())
    assert out.verdict == "found" and out.causes == []
    (run,) = out.runs
    assert run.pr_number == 812 and run.goal == "Fix the rounding of totals"
    assert run.summary and run.summary.dropped == ["the currency table"]
    assert run.decisions and run.decisions[0].alternatives == ["half up"]
    assert run.checks and run.requirements
    repo_id, kw = wired.link_calls[0]
    assert repo_id == REPO_ID and kw["with_checks"] and kw["with_summary"]
    assert (kw["decisions_per_run"], kw["per_pr"], kw["most"]) == (10, 5, 20)
    assert wired.traces[0]["returned_ids"] == ["pr:812"]  # never a run id
    assert wired.metrics == [{"verdict": "found", "hidden_linked": False}]


async def test_an_unreadable_linked_run_answers_as_no_link(wired, monkeypatch) -> None:
    """The real views over one link in a namespace the caller cannot read, against no link
    at all: the same answer, told apart only by the metric."""
    links: list[dict[str, Any]] = []

    async def for_prs(org: str, repo_id: str, prs: Any) -> list[dict[str, Any]]:
        return links

    async def direct(org: str, repo_id: str, shas: Any) -> list[dict[str, Any]]:
        return []

    async def nobody(org: str, ns: str, role: Role = Role.VIEWER, **_kw: Any) -> bool:
        return False

    monkeypatch.setattr(run_links, "linked_runs", REAL_LINKED_RUNS)
    monkeypatch.setattr(run_links, "for_prs", for_prs)
    monkeypatch.setattr(run_links, "direct_for_shas", direct)
    monkeypatch.setattr(linked_runs_app, "row_in_scope", nobody)
    links.append(
        {
            "pr_number": 812,
            "namespace": "team-secret",
            "run_id": "run-hidden",
            "link_source": "trailer",
            "link_actor": "human:eve",
            "link_client": "codex",
        }
    )
    hidden = _wire(await why.handle_code_why(_input()))
    links.clear()
    plain = _wire(await why.handle_code_why(_input()))
    assert hidden == plain and hidden["verdict"] == "no_readable_run"
    assert "run-hidden" not in str(hidden) and "team-secret" not in str(hidden)
    assert wired.metrics == [
        {"verdict": "no_readable_run", "hidden_linked": True},
        {"verdict": "no_readable_run", "hidden_linked": False},
    ]


async def test_a_direct_push_names_its_run_with_pr_number_zero(wired) -> None:
    wired.blame = _blame(
        verdict="no_candidates",
        candidates=[],
        unmapped_commits=[DIRECT],
        lines={"total": 2, "attributed": 0, "noise": 0, "outside_window": 0, "unmapped": 2},
    )
    wired.views = LinkedViews({0: [_run(pr_number=0, link_source="direct")]}, 0, ())
    out = await why.handle_code_why(_input())
    assert out.verdict == "found" and out.prs == []
    assert (out.runs[0].pr_number, out.runs[0].link_source) == (0, "direct")
    assert wired.link_calls[0][1]["direct_shas"] == [DIRECT]


async def test_runs_follow_the_pr_order_then_the_direct_pushes(wired) -> None:
    wired.blame = _blame(candidates=[_candidate(900, 5), _candidate(812, 2)])
    wired.views = LinkedViews(
        {0: [_run(run_id="d", pr_number=0)], 812: [_run(run_id="b")], 900: [_run(run_id="a")]},
        0,
        (),
    )
    out = await why.handle_code_why(_input())
    assert [r.run_id for r in out.runs] == ["a", "b", "d"]


async def test_lines_last_changed_before_the_history_say_so(wired) -> None:
    wired.blame = _blame(
        verdict="no_candidates",
        candidates=[],
        lines={"total": 3, "attributed": 0, "noise": 1, "outside_window": 2, "unmapped": 0},
    )
    out = await why.handle_code_why(_input())
    assert (out.verdict, out.causes) == ("unknown", ["before_pr_history"])
    assert out.pr_history_from == "2025-11-03"


async def test_at_commit_lines_are_placed_at_the_head(wired, monkeypatch) -> None:
    at = AtCommit(sha="c" * 40, head=HEAD, git_dir="/mirror")
    named: list[list[str]] = []

    async def resolve(repo: Any, org: str, ns: str, sha: str, *, op: str) -> Any:
        assert op == "code.why"
        return at if sha else None

    async def names_at_head(at: Any, names: list[str], *, op: str) -> Any:
        named.append(names)
        return [f"src/new.py:{int(n.rpartition(':')[2]) + 5}" for n in names], [
            {"name": names[0], "at_head": "src/new.py:15", "line_changed_since_at": False}
        ]

    monkeypatch.setattr(why.at_commit, "resolve", resolve)
    monkeypatch.setattr(why, "names_at_head", names_at_head)
    out = await why.handle_code_why(_input(at_commit="c" * 40))
    assert named == [[f"{PATH}:10", f"{PATH}:12"]]
    assert out.mapped == {
        "from_commit": "c" * 40,
        "to_commit": HEAD,
        "path": "src/new.py",
        "start_line": 15,
        "end_line": 17,
    }
    sent = wired.blame_inputs[0]
    assert (sent.path, sent.start_line, sent.end_line) == ("src/new.py", 15, 17)
    assert out.path == PATH and out.causes == []


async def test_at_commit_rewritten_and_removed_lines_are_causes(wired, monkeypatch) -> None:
    at = AtCommit(sha="c" * 40, head=HEAD, git_dir="/mirror")
    answer: dict[str, Any] = {}

    async def resolve(repo: Any, org: str, ns: str, sha: str, *, op: str) -> Any:
        return at

    async def names_at_head(at: Any, names: list[str], *, op: str) -> Any:
        return answer["names"], answer["differs"]

    monkeypatch.setattr(why.at_commit, "resolve", resolve)
    monkeypatch.setattr(why, "names_at_head", names_at_head)
    answer["names"] = [f"{PATH}:10", f"{PATH}:11"]
    answer["differs"] = [
        {"name": f"{PATH}:12", "at_head": f"{PATH}:11", "line_changed_since_at": True}
    ]
    out = await why.handle_code_why(_input(at_commit="c" * 40))
    assert out.causes == ["line_changed_since_at"] and out.verdict == "no_readable_run"
    assert out.mapped["end_line"] == 11
    answer["names"] = ["", ""]
    answer["differs"] = [
        {"name": f"{PATH}:10", "at_head": "", "line_changed_since_at": True},
    ]
    wired.blame_inputs.clear()
    out = await why.handle_code_why(_input(at_commit="c" * 40))
    assert (out.verdict, out.causes) == ("unknown", ["path_not_at_head"])
    assert not wired.blame_inputs


async def test_a_refused_at_commit_is_raised_and_reads_no_blame(wired, monkeypatch) -> None:
    async def resolve(repo: Any, org: str, ns: str, sha: str, *, op: str) -> Any:
        raise ValidationError(
            f"code.why: at_commit {sha} is not a commit the indexed head contains"
        )

    monkeypatch.setattr(why.at_commit, "resolve", resolve)
    with pytest.raises(ValidationError, match="is not a commit the indexed head contains"):
        await why.handle_code_why(_input(at_commit="c" * 40))
    assert not wired.blame_inputs and not wired.metrics


async def test_a_failed_ledger_read_answers_ledger_failed(wired, monkeypatch) -> None:
    async def down(org: str, ns: str, *, branch: str) -> Any:
        raise RuntimeError("ledger down")

    monkeypatch.setattr(wired.repo, "ledger_horizon_row", down)
    out = await why.handle_code_why(_input())
    assert (out.verdict, out.causes) == ("unknown", ["ledger_failed"]) and not wired.blame_inputs


async def test_at_commit_at_the_head_maps_nothing(wired, monkeypatch) -> None:
    async def resolve(repo: Any, org: str, ns: str, sha: str, *, op: str) -> Any:
        return AtCommit(sha=HEAD, head=HEAD, git_dir="")

    async def names_at_head(*a: Any, **kw: Any) -> Any:
        raise AssertionError("the head needs no placing")

    monkeypatch.setattr(why.at_commit, "resolve", resolve)
    monkeypatch.setattr(why, "names_at_head", names_at_head)
    out = await why.handle_code_why(_input(at_commit=HEAD))
    assert out.mapped == {} and wired.blame_inputs[0].start_line == 10


async def test_related_decisions_are_optional(wired) -> None:
    row = {"memory_key": "constraint:money", "tags": ["constraint"], "line": "Money is Decimal"}
    wired.decisions = DecisionRows([row], [])
    out = await why.handle_code_why(_input())
    assert [d.model_dump() for d in out.related_decisions] == [
        {
            "memory_key": "constraint:money",
            "namespace": TRUNK,
            "kind": "constraint",
            "line": "Money is Decimal",
            "via": "path",
            "run_id": "",
        }
    ]
    wired.decisions_error = RuntimeError("memory down")
    out = await why.handle_code_why(_input())
    assert out.verdict == "no_readable_run" and out.causes == ["related_decisions_unread"]


async def test_an_unread_link_answers_unknown_with_the_prs_kept(wired) -> None:
    wired.links_error = RuntimeError("links down")
    out = await why.handle_code_why(_input())
    assert (out.verdict, out.causes) == ("unknown", ["links_unread"])
    assert [p.pr_number for p in out.prs] == [812] and out.runs == []


async def test_the_parts_a_view_could_not_read_are_named(wired) -> None:
    wired.views = LinkedViews({812: [_run()]}, 0, ("checks_unread",))
    out = await why.handle_code_why(_input())
    assert (out.verdict, out.causes) == ("found", ["checks_unread"])


def test_a_pr_row_carries_no_link_source() -> None:
    assert set(WhyPr.model_fields) == {
        "pr_number",
        "title",
        "author",
        "merged_at",
        "url",
        "lines_blamed",
        "merge_sha",
    }
