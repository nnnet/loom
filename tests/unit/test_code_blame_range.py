"""code.blame_range: a line range names the merged PRs that
last touched it inside a release window — blame lines fold into PRs through
the window's merge graph under refactoring-aware line rules (blame the lines a
fix deleted), the ledger leg is the file-level floor, the two legs merge into
one ranked list, the verdict names what was missing, and the QA half is
optional."""

from __future__ import annotations

from datetime import UTC, datetime
from typing import Any

import pytest

import server.code.app.blame as h
import server.tracker.app.binding as binding
from server.code.api.models_history import CodeBlameRangeInput
from server.code.app.index.gitrepo import GitError, GitTimedOut
from server.code.domain.index import blame_range as br
from server.observability import degradations
from server.operations.base import Role
from server.operations.registry import OPERATIONS_BY_NAME
from server.tracker.domain.errors import TrackerUnavailable

ORG, NS, QA = "clickhouse", "code-clickhouse", "tracker-clickhouse"
PATH = "src/Storages/MergeTree/MergeTreeData.cpp"
GIT = "var/code_repos/clickhouse.git"

# a window of five commits: TO is the merge of PR #200 (second parent C2 on a
# branch), whose first parent M1 is the merge of PR #100 (second parent C1),
# whose first parent is BASE (outside the range)
BASE, C1, M1, C2, TO = "b" * 40, "1" * 40, "a" * 40, "2" * 40, "e" * 40
OLD = "9" * 40  # a commit older than BASE
REV_LIST = "\n".join(
    [
        f"commit {TO} {M1} {C2}",
        "1771000000\tMerge pull request #200 from ClickHouse/fix-parts",
        f"commit {C2} {M1}",
        "1770900000\tFix parts loading",
        f"commit {M1} {BASE} {C1}",
        "1770000000\tMerge pull request #100 from ClickHouse/refactor",
        f"commit {C1} {BASE}",
        "1769900000\tRefactor loading",
    ]
)


def _porcelain(lines: list[tuple[str, int, str]]) -> str:
    out: list[str] = []
    seen: set[str] = set()
    for sha, n, content in lines:
        out.append(f"{sha} {n} {n} 1")
        if sha not in seen:
            seen.add(sha)
            out += ["author X", f"author-time {1700000000 + n}", f"summary subject of {sha[:4]}"]
        out.append(f"\t{content}")
    return "\n".join(out) + "\n"


# ---- pure helpers -------------------------------------------------------------


def test_refs_classify_and_ranges_clamp() -> None:
    assert br.classify_ref("26.3") == ("minor", "26.3") and br.classify_ref("v26.03") == (
        "minor",
        "26.3",
    )
    assert br.classify_ref("v26.3.4.12-lts") == ("full", "26.3.4.12")
    assert br.classify_ref("ABCDEF1") == ("sha", "abcdef1") and br.classify_ref("26.13") == ("", "")
    assert br.clamp_range(10, 12) == (10, 12, False)
    assert br.clamp_range(1, 1000) == (1, 400, True) and br.clamp_range(0, -5) == (1, 1, False)


def test_branch_points_and_first_release() -> None:
    points = br.parse_branch_points(
        "v26.3.1.1-new " + "3" * 40 + " 1771937490\nv26.2.1.1-new " + "2" * 40 + " 1769452776\n"
        "v26.3.2.1-lts x 1\nbroken line\n"
    )
    assert [p[0] for p in points] == ["26.2", "26.3"]
    # v26.3.1.1-new (Feb 24) cuts branch 26.2: a PR merged before it ships in 26.2
    merged = datetime.fromtimestamp(1770000000, tz=UTC)
    assert br.first_release_of(merged, "Fix x", points) == "26.2"
    # before the oldest known cut: unknown; after the newest: the minor master is on
    assert br.first_release_of(datetime.fromtimestamp(1769000000, tz=UTC), "Fix x", points) == ""
    assert (
        br.first_release_of(datetime.fromtimestamp(1780000000, tz=UTC), "Fix x", points) == "26.3"
    )
    assert br.first_release_of(merged, "Fix x", []) == ""
    assert br.first_release_of(merged, "Backport #99 to 26.1: Fix x", points) == "26.1"
    assert br.first_release_of(None, "Fix", points) == ""


def test_porcelain_parses_and_noise_rules_follow_the_extension() -> None:
    lines = br.parse_porcelain(
        _porcelain([(C1, 10, "int x = 1;"), (C1, 11, "  // note"), (C2, 12, "}")])
    )
    assert [(b.sha, b.line, b.content) for b in lines] == [
        (C1, 10, "int x = 1;"),
        (C1, 11, "  // note"),
        (C2, 12, "}"),
    ]
    assert lines[0].summary == f"subject of {C1[:4]}" and lines[2].author_time == 1700000012
    assert br.is_noise_line("  // note", "a.cpp") and br.is_noise_line("}", "a.cpp")
    assert br.is_noise_line("   ", "a.cpp") and br.is_noise_line("* continued", "a.h")
    assert not br.is_noise_line("# not a comment in C", "a.cpp")
    assert br.is_noise_line("# comment", "a.py") and not br.is_noise_line("x = 1  # c", "a.py")
    assert br.is_noise_line("-- sql comment", "q.sql") and not br.is_noise_line("SELECT 1", "q.sql")


def test_graph_chain_and_merge_mapping() -> None:
    g = br.parse_graph(REV_LIST, TO)
    assert g.chain == [TO, M1] and g.commits == {TO, C2, M1, C1} and not g.truncated
    assert g.times[TO] == 1771000000 and g.subjects[C1] == "Refactor loading"
    bare = br.parse_graph(f"commit {TO} {M1}\nno time here\n", TO)
    assert bare.subjects[TO] == "no time here" and bare.times == {}
    children = br.children_of(g)
    assert br.merge_of(C1, g, children) == M1 and br.merge_of(C2, g, children) == TO
    assert br.merge_of(TO, g, children) == TO and br.merge_of(OLD, g, children) == ""
    assert br.pr_number_of("Merge pull request #200 from x") == 200
    assert br.pr_number_of("Fix parts loading (#300)") == 300 and br.pr_number_of("plain") == 0


def test_attribution_applies_the_deleted_line_rules() -> None:
    g = br.parse_graph(REV_LIST, TO)
    blame = br.parse_porcelain(
        _porcelain(
            [
                (C1, 10, "a();"),
                (C1, 11, "b();"),
                (C2, 12, "c();"),
                (C2, 13, "}"),  # format-only: dropped
                (OLD, 14, "d();"),  # before the window
                (C1, 15, "// comment"),  # comment: dropped
            ]
        )
    )
    att = br.attribute(blame, g, PATH)
    assert att.lines == {100: 2, 200: 1} and att.merge_sha == {100: M1, 200: TO}
    assert att.as_counts() == {
        "total": 6,
        "attributed": 3,
        "noise": 2,
        "outside_window": 1,
        "unmapped": 0,
        "noise_only": False,
    }
    # a range that is all braces and comments still has a "last touched": the
    # noise lines are attributed after all, flagged noise_only
    only = br.attribute(
        br.parse_porcelain(_porcelain([(C2, 13, "}"), (C1, 15, "// c"), (OLD, 16, "")])), g, PATH
    )
    assert only.lines == {200: 1, 100: 1} and only.noise_only and only.noise == 3
    assert only.as_counts()["outside_window"] == 1
    # noise lines that are all older than the window stay outside; nothing is attributed
    older = br.attribute(br.parse_porcelain(_porcelain([(OLD, 13, "}"), (OLD, 14, "")])), g, PATH)
    assert older.lines == {} and not older.noise_only and older.noise == 2
    assert att.subject[200].startswith("Merge pull request #200")
    # a merge whose subject carries no number falls back to the ledger's sha map
    g2 = br.parse_graph(
        REV_LIST.replace("Merge pull request #200 from ClickHouse/fix-parts", "merge"), TO
    )
    att2 = br.attribute(blame, g2, PATH, {TO: 200})
    assert att2.lines[200] == 1
    att3 = br.attribute(blame, g2, PATH, {})
    assert att3.unmapped == 1 and 200 not in att3.lines


def test_in_window_commits_no_pr_claims_are_named_once_each_up_to_the_cap() -> None:
    g = br.parse_graph(
        REV_LIST.replace("Merge pull request #200 from ClickHouse/fix-parts", "merge"), TO
    )
    blame = br.parse_porcelain(
        _porcelain([(C2, 12, "c();"), (C2, 13, "d();"), (C2, 14, "}"), (C1, 15, "e();")])
    )
    att = br.attribute(blame, g, PATH, {})
    assert att.unmapped == 2 and att.unmapped_commits == [C2] and att.lines == {100: 1}
    # pushes straight to the branch, none naming a PR: the first MAX_UNMAPPED_COMMITS
    shas = [f"{i:02d}" * 20 for i in range(1, 26)]
    parents = [*shas[1:], BASE]
    pushes = "\n".join(
        f"commit {sha} {parent}\n{1770000000 + i}\tdirect push {i}"
        for i, (sha, parent) in enumerate(zip(shas, parents, strict=True))
    )
    att = br.attribute(
        br.parse_porcelain(_porcelain([(sha, n + 1, f"x{n}();") for n, sha in enumerate(shas)])),
        br.parse_graph(pushes, shas[0]),
        PATH,
        {},
    )
    assert att.unmapped == 25 and att.unmapped_commits == shas[: br.MAX_UNMAPPED_COMMITS]


def test_merge_legs_ranks_blame_lines_then_recency_then_ledger_only() -> None:
    g = br.parse_graph(REV_LIST, TO)
    blame = br.parse_porcelain(_porcelain([(C1, 10, "a();"), (C1, 11, "b();"), (C2, 12, "c();")]))
    att = br.attribute(blame, g, PATH)
    rows = [
        {
            "pr_number": 100,
            "title": "Refactor loading",
            "author": "a",
            "merged_at": datetime(2026, 2, 1),
            "merge_commit_sha": M1.encode(),
        },
        {
            "pr_number": 300,
            "title": "Touch the file only",
            "author": "c",
            "merged_at": datetime(2026, 2, 20),
            "merge_commit_sha": ("c" * 40).encode(),
        },
    ]
    points = [("26.3", int(datetime(2026, 2, 24, tzinfo=UTC).timestamp()), "3" * 40)]
    out = br.merge_legs(att, rows, range_len=3, branch_points=points, repo="ClickHouse/ClickHouse")
    assert [(c.pr_number, c.lines_blamed, c.evidence) for c in out] == [
        (100, 2, "both"),
        (200, 1, "blame"),
        (300, 0, "ledger"),
    ]
    top = out[0].as_dict()
    assert top["share_of_range"] == 0.667 and top["touches_file"] is True and top["kind"] == "meta"
    assert top["first_release"] == "" and top["url"].endswith("/pull/100")  # one cut known: unknown
    assert top["merge_commit_sha"] == M1 and "has_test" not in top
    assert out[1].title == "Merge pull request #200 from ClickHouse/fix-parts"
    assert out[1].merged_at == "2026-02-13T16:26:40+00:00"  # the merge's committer time
    assert out[2].as_dict()["evidence"] == "ledger" and out[2].share_of_range == 0.0


def test_verdicts_name_what_was_missing() -> None:
    c = [br.Candidate(pr_number=1, lines_blamed=1)]
    assert br.verdict_of(
        candidates=[], window_ok=False, blame_ok=True, ledger_ok=True, path_indexed=True
    ) == ("unknown", ["window_unresolved"])
    assert br.verdict_of(
        candidates=c, window_ok=True, blame_ok=True, ledger_ok=True, path_indexed=True
    ) == ("candidates", [])
    assert br.verdict_of(
        candidates=[], window_ok=True, blame_ok=True, ledger_ok=True, path_indexed=True
    ) == ("no_candidates", [])
    assert br.verdict_of(
        candidates=[], window_ok=True, blame_ok=True, ledger_ok=True, path_indexed=False
    ) == ("unknown", ["path_not_indexed"])
    assert br.verdict_of(
        candidates=[],
        window_ok=True,
        blame_ok=False,
        ledger_ok=True,
        path_indexed=True,
        blame_error="timeout",
    ) == ("unknown", ["blame_timed_out"])
    assert br.verdict_of(
        candidates=[],
        window_ok=True,
        blame_ok=False,
        ledger_ok=True,
        path_indexed=True,
        blame_error="no_such_path",
    ) == ("unknown", ["path_not_indexed"])
    assert br.verdict_of(
        candidates=[],
        window_ok=True,
        blame_ok=False,
        ledger_ok=True,
        path_indexed=True,
        blame_error="range_past_end",
    ) == ("unknown", ["range_past_end"])
    # the ledger answers while blame failed: candidates, lower_bound, cause kept
    assert br.verdict_of(
        candidates=c, window_ok=True, blame_ok=False, ledger_ok=True, path_indexed=True
    ) == ("candidates", ["blame_failed"])
    assert br.epistemic_of(True) == "exact" and br.epistemic_of(False) == "lower_bound"


# ---- handler -----------------------------------------------------------------


class _Cfg:
    def __init__(self, namespace: str, branch: str) -> None:
        self.org, self.namespace, self.git_branch = ORG, namespace, branch
        self.git_dir, self.repo = GIT, "ClickHouse/ClickHouse"
        self.git_remote, self.forge = "https://github.com/ClickHouse/ClickHouse.git", ""
        self.label, self.source = f"{ORG}/{namespace}", "config"


class _Repo:
    def __init__(self) -> None:
        self.state: dict[str, str] = {NS: TO, "code-clickhouse-26-3": TO}
        self.rows: dict[str, list[dict[str, Any]]] = {}
        self.window_calls: list[tuple[str, str, datetime, datetime]] = []
        self.indexed = {PATH}
        self.fail_ledger = False

    async def all_state(self, org: str, ns: str) -> dict[str, dict[str, Any]]:
        head = self.state.get(ns, "")
        return {"git_head": {"value": head}} if head else {}

    async def pr_history_in_window(self, org, ns, path, *, since, until, limit=200, branch=""):
        self.window_calls.append((ns, path, since, until))
        if self.fail_ledger:
            raise RuntimeError("ch down")
        return list(self.rows.get(ns, []))

    async def live_paths_present(self, org, ns, paths):
        return {p for p in paths if p in self.indexed}

    # the introduced-stage reads; the first-stage tests below pin stage="last_touched",
    # so these answer nothing here (tests/unit/test_code_blame_introduced.py
    # exercises them)
    async def functions_for_paths(self, org, ns, paths, *, limit=400, **_kw):
        return []

    async def review_comments_for(self, org, ns, paths, *, limit=30, humans_only=True):
        return []

    async def review_comments_on_prs(self, org, ns, numbers, paths, **_kw):
        return []

    async def items_by_number(self, org, ns, numbers):
        return {}


class _Git:
    """A stubbed git: for-each-ref, rev-parse, merge-base, log --no-walk,
    rev-list --parents, blame --porcelain — recorded, scriptable."""

    def __init__(self) -> None:
        self.calls: list[tuple[str, ...]] = []
        self.blame_text = _porcelain([(C1, 10, "a();"), (C1, 11, "b();"), (C2, 12, "c();")])
        self.blame_error: str | GitError = ""
        self.times = {BASE: 1769000000, TO: 1771000000}
        self.fail: dict[str, GitError] = {}  # git command -> the error it raises
        self.branch_tip = ""  # the mirror's refs/heads/master; '' when it lacks the branch

    async def __call__(self, git_dir: str, *args: str, timeout_s: float = 20.0) -> str:
        self.calls.append(args)
        cmd = args[0]
        if cmd in self.fail:
            raise self.fail[cmd]
        if cmd == "for-each-ref":
            if "refs/heads/master" in args:
                return f"refs/heads/master {self.branch_tip}\n" if self.branch_tip else ""
            if "refs/tags/v*.1.1-new" in args:
                return f"v26.2.1.1-new {BASE} 1769452776\nv26.3.1.1-new {'3' * 40} 1771937490\n"
            if any("26.2" in a for a in args):
                return BASE + "\n"
            return TO + "\n" if any("26.3" in a for a in args) else ""
        if cmd == "rev-parse":
            return args[-1].split("^")[0] + "\n"
        if cmd == "merge-base":
            return BASE + "\n"
        if cmd == "log":
            if "" in args:
                raise GitError("fatal: ambiguous argument ''", 128)  # as git answers
            return "".join(f"{sha} {self.times[sha]}\n" for sha in args[3:] if sha in self.times)
        if cmd == "rev-list":
            return REV_LIST + "\n"
        if cmd == "blame":
            if self.blame_error:
                if isinstance(self.blame_error, GitError):
                    raise self.blame_error
                raise GitError(self.blame_error)
            return self.blame_text
        if cmd == "diff":
            return "@@ -1 +1 @@\n-old();\n+new_thing(1);\n"
        raise AssertionError(f"unexpected git {args}")


def mirror_on_disk(monkeypatch: pytest.MonkeyPatch, tmp_path: Any) -> None:
    """The fake cfgs' mirror is present on this host, so no clone is started, and every
    commit it holds is inside the indexed heads."""
    monkeypatch.chdir(tmp_path)
    (tmp_path / GIT).mkdir(parents=True)

    from server.code.app.index import commit_coverage, gitrepo, mirrors

    async def _holds(cfg: Any, want: str, **_kw: Any) -> bool:
        return True

    async def _is_ancestor(git_dir: str, ancestor: str, descendant: str, **_kw: Any) -> bool:
        return True

    monkeypatch.setattr(mirrors, "holds", _holds)
    monkeypatch.setattr(gitrepo, "is_ancestor", _is_ancestor)
    commit_coverage.reset()  # the ancestry answers are remembered per (mirror, commit, head)


@pytest.fixture
def wired(monkeypatch, tmp_path):
    h.reset_cache_for_tests()
    mirror_on_disk(monkeypatch, tmp_path)
    repo, git = _Repo(), _Git()
    monkeypatch.setattr(h, "CodeRepo", lambda: repo)
    monkeypatch.setattr(h, "require_code_intel", lambda: None)
    monkeypatch.setattr(h, "schedule_code_trace", lambda **kw: None)
    monkeypatch.setattr(h.gitrepo, "_git", git)  # `run` and the module's readers
    cfgs = [_Cfg(NS, "master"), _Cfg("code-clickhouse-26-3", "26.3")]
    import server.code.domain.index.repos as repos

    monkeypatch.setattr(repos, "configured_repos", lambda: cfgs)
    monkeypatch.setattr(h.settings, "code_git_branch", "master")
    state: dict[str, Any] = {"qa": "", "src": None}

    async def _authorized(org, code_ns, *, hides_answer=True):
        return state["qa"]

    monkeypatch.setattr(binding, "authorized_tracker_namespace", _authorized)
    import server.tracker.store.source as qs

    monkeypatch.setattr(qs, "TrackerSource", lambda org, ns: state["src"])
    return repo, git, state


def test_op_is_registered_experimental_viewer_read_and_input_is_checked() -> None:
    op = OPERATIONS_BY_NAME["code.blame_range"]
    assert op.required_role == Role.VIEWER and op.maturity == "experimental" and op.idempotent
    with pytest.raises(ValueError):
        CodeBlameRangeInput(org=ORG, namespace=NS, path=PATH, start_line=10, end_line=5)
    with pytest.raises(ValueError):
        CodeBlameRangeInput(
            org=ORG, namespace=NS, path=PATH, start_line=1, end_line=5, to_version="26.3", to_sha=TO
        )


@pytest.mark.asyncio
async def test_both_legs_merge_into_ranked_candidates(wired) -> None:
    repo, git, _ = wired
    repo.rows[NS] = [
        {
            "pr_number": 100,
            "title": "Refactor loading",
            "author": "a",
            "merged_at": datetime(2026, 2, 1),
            "merge_commit_sha": M1.encode(),
        },
        {
            "pr_number": 300,
            "title": "Touch the file only",
            "author": "c",
            "merged_at": datetime(2026, 2, 20),
            "merge_commit_sha": ("c" * 40).encode(),
        },
        {
            "pr_number": 400,
            "title": "Master-only PR the branch never took",
            "author": "d",
            "merged_at": datetime(2026, 2, 21),
            "merge_commit_sha": ("d" * 40).encode(),
        },
    ]
    out = await h.handle_code_blame_range(
        CodeBlameRangeInput(
            stage="last_touched",
            org=ORG,
            namespace=NS,
            path=PATH,
            start_line=10,
            end_line=12,
            from_version="26.2",
            to_version="26.3",
        )
    )
    assert out.verdict == "candidates" and out.causes == [] and out.epistemic == "exact"
    assert [(c["pr_number"], c["lines_blamed"], c["evidence"]) for c in out.candidates] == [
        (100, 2, "both"),
        (200, 1, "blame"),
    ]  # #300 is outside the graph, #400 too
    assert out.latest_pr == 200 and out.lines["attributed"] == 3 and out.path_indexed
    assert out.window["to_sha"] == TO and out.window["base_sha"] == BASE
    assert out.window["sources"] == {"to": "namespace_head", "from": "mirror_ref"}
    assert out.legs["blame"]["status"] == "ok" and out.legs["blame"]["window_commits"] == 4
    assert out.legs["ledger"]["status"] == "ok" and not out.legs["blame"]["warm"]
    assert "LAST touched" in out.note and out.range == {
        "start": 10,
        "end": 12,
        "requested_end": 12,
        "truncated": False,
    }
    assert out.first_release_basis.startswith("branch-cut tags")
    # the ledger is read from this namespace only (it is the master entry)
    assert [c[0] for c in repo.window_calls] == [NS]
    since, until = repo.window_calls[0][2], repo.window_calls[0][3]
    assert since == datetime.fromtimestamp(1769000000, tz=UTC).replace(tzinfo=None)
    assert until == datetime.fromtimestamp(1771000000, tz=UTC).replace(tzinfo=None)
    blames = [c for c in git.calls if c[0] == "blame"]
    assert blames == [("blame", "-w", "-M", "--porcelain", "-L", "10,12", TO, "--", PATH)]

    # second call: blame and graph served from the cache — one subprocess fewer each
    before = len(git.calls)
    out2 = await h.handle_code_blame_range(
        CodeBlameRangeInput(
            stage="last_touched",
            org=ORG,
            namespace=NS,
            path=PATH,
            start_line=10,
            end_line=12,
            from_version="26.2",
            to_version="26.3",
        )
    )
    assert out2.legs["blame"]["warm"] is True
    assert not [c for c in git.calls[before:] if c[0] in ("blame", "rev-list")]


@pytest.mark.asyncio
async def test_release_namespace_reads_the_master_ledger_too_and_tracker_folds(wired) -> None:
    repo, git, state = wired
    repo.rows[NS] = [
        {
            "pr_number": 100,
            "title": "Refactor loading",
            "author": "a",
            "merged_at": datetime(2026, 2, 1),
            "merge_commit_sha": M1.encode(),
        }
    ]
    repo.rows["code-clickhouse-26-3"] = [
        {
            "pr_number": 200,
            "title": "Backport #199 to 26.3: Fix parts",
            "author": "b",
            "merged_at": datetime(2026, 3, 1),
            "merge_commit_sha": TO.encode(),
        }
    ]

    class _Source:
        async def prs_facts(self, org, ns, numbers, *, names=None):
            return {
                100: {"repo": "ClickHouse/ClickHouse", "has_test": 1, "minor_version": "26.3"},
                200: {"repo": "ClickHouse/ClickHouse", "has_test": -1},
            }

        async def edges_from(self, org, ns, refs, rels=None):
            return [
                {
                    "src_ref": "ClickHouse/ClickHouse#100",
                    "rel_type": "caused_by",
                    "dst_ref": "ClickHouse/ClickHouse#555",
                    "direction": "in",
                },
                {
                    "src_ref": "ClickHouse/ClickHouse#200",
                    "rel_type": "fixes",
                    "dst_ref": "ClickHouse/ClickHouse#444",
                    "direction": "out",
                },
            ]

    state["qa"], state["src"] = QA, _Source()
    out = await h.handle_code_blame_range(
        CodeBlameRangeInput(
            stage="last_touched",
            org=ORG,
            namespace="code-clickhouse-26-3",
            path=PATH,
            start_line=10,
            end_line=12,
            from_sha=BASE,
        )
    )
    assert (
        out.verdict == "candidates" and out.tracker_namespace == QA and not out.tracker_unavailable
    )
    assert sorted(c[0] for c in repo.window_calls) == [NS, "code-clickhouse-26-3"]
    assert out.window["sources"] == {"to": "namespace_head", "from": "sha"}
    top, second = out.candidates
    assert top["pr_number"] == 100 and top["has_test"] is True and top["caused_by"] == [555]
    assert second["pr_number"] == 200 and second["fixes"] == [444] and "has_test" not in second
    assert second["first_release"] == "26.3" and second["evidence"] == "both"


@pytest.mark.asyncio
async def test_lines_only_reads_no_tracker_facts_and_no_release_points(wired, monkeypatch) -> None:
    """code.why's in-process blame keeps the pull requests and their lines alone, and
    writes no trace row: code.why traces its own call."""
    repo, git, state = wired
    traced: list[dict[str, Any]] = []
    monkeypatch.setattr(h, "schedule_code_trace", lambda **kw: traced.append(kw))
    repo.rows[NS] = [
        {
            "pr_number": 100,
            "title": "Refactor loading",
            "author": "a",
            "merged_at": datetime(2026, 2, 1),
            "merge_commit_sha": M1.encode(),
        }
    ]

    class _Unasked:
        def __getattr__(self, name: str) -> Any:
            raise AssertionError(f"the tracker is not read: {name}")

    state["qa"], state["src"] = QA, _Unasked()
    ask = CodeBlameRangeInput(
        stage="last_touched",
        org=ORG,
        namespace=NS,
        path=PATH,
        start_line=10,
        end_line=12,
        from_sha=BASE,
        reviews_per_pr=0,
    )
    out = await h.handle_code_blame_range(ask, lines_only=True)
    assert [(c["pr_number"], c["lines_blamed"]) for c in out.candidates] == [(100, 2), (200, 1)]
    assert out.causes == [] and not out.tracker_unavailable
    assert not [c for c in git.calls if "refs/tags/v*.1.1-new" in c]
    assert traced == []
    state["qa"] = ""  # the op itself traces its call
    await h.handle_code_blame_range(ask)
    assert [t["op"] for t in traced] == ["code.blame_range"]


@pytest.mark.asyncio
async def test_trunk_and_sibling_namespaces_are_read_only_when_the_caller_may_read_them(
    wired, monkeypatch
) -> None:
    """The transport gates the addressed namespace only: the trunk ledger and a sibling
    branch's head that LOOM adds on its own are left out when the caller cannot read them."""
    import server.auth.authz as authz

    repo, _git, _state = wired
    head_reads: list[str] = []
    all_state = repo.all_state

    async def _recorded_state(org: str, ns: str) -> dict[str, dict[str, Any]]:
        head_reads.append(ns)
        return await all_state(org, ns)

    repo.all_state = _recorded_state
    readable = {"code-clickhouse-26-3"}

    async def _only(org: str, ns: str, role: Any) -> bool:
        return ns in readable

    monkeypatch.setattr(authz, "row_reach", _only)
    repo.rows[NS] = [
        {
            "pr_number": 100,
            "title": "Trunk-only title",
            "author": "a",
            "merged_at": datetime(2026, 2, 1),
            "merge_commit_sha": M1.encode(),
        }
    ]
    base = {"stage": "last_touched", "org": ORG, "path": PATH, "start_line": 10, "end_line": 12}
    out = await h.handle_code_blame_range(
        CodeBlameRangeInput(namespace="code-clickhouse-26-3", from_sha=BASE, **base)
    )
    assert [c[0] for c in repo.window_calls] == ["code-clickhouse-26-3"]
    # the shared mirror's blame may still name the PR; the trunk ledger's row does not reach it
    assert "Trunk-only title" not in str(out.candidates)
    assert all(c.get("evidence") == "blame" for c in out.candidates if c["pr_number"] == 100)
    assert out.legs["ledger"]["skipped"] == [{"namespace": NS, "reason": "not_readable"}]

    readable = {NS}
    head_reads.clear()
    out = await h.handle_code_blame_range(
        CodeBlameRangeInput(namespace=NS, from_sha=BASE, to_version="26.3", **base)
    )
    assert "code-clickhouse-26-3" not in head_reads
    assert out.window["sources"]["to"] == "mirror_ref"

    readable = {NS, "code-clickhouse-26-3"}
    repo.window_calls.clear()
    out = await h.handle_code_blame_range(
        CodeBlameRangeInput(namespace="code-clickhouse-26-3", from_sha=BASE, **base)
    )
    assert sorted(c[0] for c in repo.window_calls) == [NS, "code-clickhouse-26-3"]
    assert "skipped" not in out.legs["ledger"]


@pytest.mark.asyncio
async def test_blame_failure_falls_back_to_the_ledger_floor_and_names_the_cause(wired) -> None:
    repo, git, state = wired
    git.blame_error = "git blame rc=128: fatal: no such path 'x' in " + TO
    with degradations.unit():
        out = await h.handle_code_blame_range(
            CodeBlameRangeInput(
                stage="last_touched",
                org=ORG,
                namespace=NS,
                path="src/Nope.cpp",
                start_line=1,
                end_line=3,
                to_version="26.3",
            )
        )
        assert degradations.current() == []  # git's answer: the path is not there
    assert out.verdict == "unknown" and out.causes == ["path_not_indexed"]
    assert out.epistemic == "lower_bound" and not out.path_indexed and out.candidates == []
    assert out.window["from_ref"] == "v26.2.1.1-new" and out.window["sources"]["from"] == "default"

    git.blame_error = GitTimedOut("git blame: past its limit")  # the type, not the words
    repo.rows[NS] = [
        {
            "pr_number": 300,
            "title": "Touch",
            "author": "c",
            "merged_at": datetime(2026, 2, 20),
            "merge_commit_sha": ("c" * 40).encode(),
        }
    ]
    with degradations.unit():
        out = await h.handle_code_blame_range(
            CodeBlameRangeInput(
                stage="last_touched",
                org=ORG,
                namespace=NS,
                path=PATH,
                start_line=1,
                end_line=3,
                to_version="26.3",
            )
        )
        assert degradations.current() == []  # a timeout is a limit, not a failed read
    assert out.verdict == "candidates" and out.causes == ["blame_timed_out"]
    assert out.epistemic == "lower_bound" and out.candidates[0]["evidence"] == "ledger"
    assert out.legs["blame"]["status"] == "timeout" and out.latest_pr == 0

    # QA bound but down: the answer is complete, the cause is named, nothing blocks
    state["qa"] = QA

    class _Down:
        async def prs_facts(self, org, ns, numbers, *, names=None):
            raise TrackerUnavailable("breaker OPEN")

    state["src"] = _Down()
    git.blame_error = ""
    with degradations.unit():
        out = await h.handle_code_blame_range(
            CodeBlameRangeInput(
                stage="last_touched",
                org=ORG,
                namespace=NS,
                path=PATH,
                start_line=10,
                end_line=12,
                to_version="26.3",
            )
        )
        assert degradations.current() == ["tracker: blame_facts_unread (TrackerUnavailable)"]
    assert (
        out.verdict == "candidates"
        and out.causes == ["tracker_unavailable"]
        and out.tracker_unavailable
    )


@pytest.mark.asyncio
async def test_unresolved_window_and_ledger_failure_are_named(wired) -> None:
    repo, git, _ = wired
    out = await h.handle_code_blame_range(
        CodeBlameRangeInput(
            stage="last_touched",
            org=ORG,
            namespace=NS,
            path=PATH,
            start_line=1,
            end_line=3,
            to_version="27.9",
        )
    )
    assert out.verdict == "unknown" and out.causes == ["window_unresolved"]
    assert out.window["error"].startswith("to did not resolve") and out.candidates == []
    assert not [c for c in git.calls if c[0] == "blame"]

    repo.fail_ledger = True
    with degradations.unit():
        out = await h.handle_code_blame_range(
            CodeBlameRangeInput(
                stage="last_touched",
                org=ORG,
                namespace=NS,
                path=PATH,
                start_line=10,
                end_line=12,
                to_version="26.3",
            )
        )
        assert degradations.current() == ["code_index: merge_ledger_unread (RuntimeError)"]
    assert out.verdict == "candidates" and out.causes == ["ledger_failed"]
    assert out.legs["ledger"]["status"] == "failed" and out.epistemic == "exact"
    assert [c["evidence"] for c in out.candidates] == ["blame", "blame"]


_WINDOW_UNREAD = "git_mirror: window_unread (GitError)"
_BAD = GitError("bad pack", 128)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("cmd", "from_sha", "error", "notes", "cause"),
    [
        ("merge-base", "", _BAD, [_WINDOW_UNREAD], "window_unresolved"),
        ("log", "", _BAD, [_WINDOW_UNREAD], "window_unresolved"),  # the window's commit times
        ("for-each-ref", "", _BAD, [_WINDOW_UNREAD], "window_unresolved"),
        ("rev-parse", "a" * 40, _BAD, [_WINDOW_UNREAD], "window_unresolved"),
        # git's own answers: no such commit, unrelated histories
        ("rev-parse", "a" * 40, GitError("", 1), [], "window_unresolved"),
        # rev-parse prints why for an object of another type too: still no such commit
        ("rev-parse", "a" * 40, GitError("", 1, "error: expected commit"), [], "window_unresolved"),
        ("merge-base", "", GitError("", 1), [], "window_unresolved"),
        ("blame", "", _BAD, ["git_mirror: blame_unread (GitError)"], "blame_failed"),
    ],
)
async def test_a_failed_git_read_is_noted_and_an_answer_of_absence_is_not(
    wired, cmd, from_sha, error, notes, cause
) -> None:
    """A window git could not read does not resolve, as one whose ref is absent does, and
    a blame git could not read falls back to the ledger, as a timed-out one does; either
    failure is named in `degraded`."""
    _repo, git, _ = wired
    git.fail[cmd] = error
    with degradations.unit():
        out = await h.handle_code_blame_range(
            CodeBlameRangeInput(
                stage="last_touched",
                org=ORG,
                namespace=NS,
                path=PATH,
                start_line=10,
                end_line=12,
                from_sha=from_sha,
                to_version="26.3",
            )
        )
        assert degradations.current() == notes
    assert out.verdict == "unknown" and out.causes == [cause]


@pytest.mark.asyncio
async def test_a_failed_release_cut_read_after_the_window_resolved_is_not_a_window_note(
    wired,
) -> None:
    """Both ends are shas, so the window reads no release cut; the legs' read of the cuts
    for first-release labels fails and is named as that read, not as the window's."""
    _repo, git, _ = wired
    git.fail["for-each-ref"] = _BAD
    with degradations.unit():
        out = await h.handle_code_blame_range(
            CodeBlameRangeInput(
                stage="last_touched",
                org=ORG,
                namespace=NS,
                path=PATH,
                start_line=10,
                end_line=12,
                from_sha=BASE,
                to_sha=TO,
            )
        )
        assert degradations.current() == ["git_mirror: release_points_unread (GitError)"]
    assert not out.window.get("error") and out.legs["blame"]["status"] == "ok"


@pytest.mark.asyncio
async def test_a_range_past_the_end_of_the_file_is_not_noted(wired) -> None:
    """git's answer that the file is shorter than the range is an absence, not a failure."""
    _repo, git, _ = wired
    git.blame_error = "git blame rc=128: fatal: file src/a.cpp has only 1 line"
    with degradations.unit():
        out = await h.handle_code_blame_range(
            CodeBlameRangeInput(
                stage="last_touched",
                org=ORG,
                namespace=NS,
                path=PATH,
                start_line=10,
                end_line=12,
                to_version="26.3",
            )
        )
        assert degradations.current() == []
    assert out.causes == ["range_past_end"] and out.legs["blame"]["status"] == "range_past_end"


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("error", "notes"),
    [
        (_BAD, ["git_mirror: change_diff_unread (GitError)"]),
        (GitTimedOut("git diff timed out after 5.0s"), []),  # a limit
    ],
)
async def test_a_failed_change_diff_is_noted_unless_it_timed_out(wired, error, notes) -> None:
    _repo, git, _ = wired
    git.fail["diff"] = error
    with degradations.unit():
        got = await h.diff_kind(GIT, C1, PATH, ["f"])
        assert degradations.current() == notes
    assert got == ("", None, True)


@pytest.mark.asyncio
async def test_a_failed_ref_read_of_the_window_end_is_noted(wired) -> None:
    """The end's tag read alone fails: the start is a sha, so no release cut is read."""
    _repo, git, _ = wired
    git.fail["for-each-ref"] = _BAD
    with degradations.unit():
        out = await h.handle_code_blame_range(
            CodeBlameRangeInput(
                stage="last_touched",
                org=ORG,
                namespace=NS,
                path=PATH,
                start_line=10,
                end_line=12,
                from_sha="a" * 40,
                to_version="26.3.1.1",
            )
        )
        assert degradations.current() == [_WINDOW_UNREAD]
    assert out.causes == ["window_unresolved"]
    assert [c[0] for c in git.calls].count("for-each-ref") == 1


@pytest.mark.asyncio
async def test_a_mirror_without_the_branch_and_nothing_indexed_notes_nothing(wired) -> None:
    repo, git, _ = wired
    repo.state.clear()
    with degradations.unit():
        out = await h.handle_code_blame_range(
            CodeBlameRangeInput(
                stage="last_touched",
                org=ORG,
                namespace=NS,
                path=PATH,
                start_line=10,
                end_line=12,
                from_sha="a" * 40,
            )
        )
        assert degradations.current() == []
    assert out.window["error"] == "to did not resolve: (namespace head)"
    assert out.window["sources"]["to"] == "namespace_head"  # no tip, so not `mirror_ref`
    assert [c for c in git.calls if c[0] == "for-each-ref"]  # the tip was read


@pytest.mark.asyncio
async def test_with_nothing_indexed_the_window_ends_at_the_mirror_branch_tip(wired) -> None:
    repo, git, _ = wired
    repo.state.clear()
    git.branch_tip = TO
    with degradations.unit():
        out = await h.handle_code_blame_range(
            CodeBlameRangeInput(
                stage="last_touched",
                org=ORG,
                namespace=NS,
                path=PATH,
                start_line=10,
                end_line=12,
                from_sha=BASE,
            )
        )
        assert degradations.current() == []
    assert out.window["to_sha"] == TO and out.window["sources"]["to"] == "mirror_ref"


@pytest.mark.asyncio
async def test_a_failed_branch_tip_read_with_nothing_indexed_is_noted(wired) -> None:
    """With nothing indexed the window ends at the mirror's branch tip; a read of it that
    fails leaves the end unresolved, and `degraded` names it."""
    repo, git, _ = wired
    repo.state.clear()
    git.fail["for-each-ref"] = _BAD
    with degradations.unit():
        out = await h.handle_code_blame_range(
            CodeBlameRangeInput(
                stage="last_touched",
                org=ORG,
                namespace=NS,
                path=PATH,
                start_line=10,
                end_line=12,
                from_sha="a" * 40,
            )
        )
        assert degradations.current() == [_WINDOW_UNREAD]
    assert out.causes == ["window_unresolved"]
    assert out.window["error"] == "to did not resolve: (namespace head)"
    assert out.window["sources"]["to"] == "namespace_head"  # no end was read off the mirror


@pytest.mark.asyncio
async def test_a_failed_function_or_comment_read_leaves_its_half_empty_and_named() -> None:
    class _Down(_Repo):
        async def functions_for_paths(self, org, ns, paths, *, limit=400, **_kw):
            raise TimeoutError

        async def review_comments_for(self, org, ns, paths, *, limit=30, humans_only=True):
            raise RuntimeError("ch down")

    with degradations.unit():
        got = await h._symbol_and_comments(_Down(), ORG, NS, PATH, 10, 12)  # type: ignore[arg-type]
        assert degradations.current() == [
            "code_index: enclosing_function_unread (TimeoutError)",
            "code_index: review_comments_unread (RuntimeError)",
        ]
    assert got == ({}, [])


@pytest.mark.asyncio
async def test_a_window_end_outside_the_indexed_head_does_not_resolve(wired, monkeypatch) -> None:
    """The mirror holds LATER, a commit of the branch past the one the namespace indexes.
    As a window end it answers as a ref the mirror lacks: nothing is blamed at it and the
    ledger is not read. It resolves for a caller who may read a namespace whose indexed
    head contains it, which would answer the same."""
    import server.auth.authz as authz
    from server.code.app.index import commit_coverage, gitrepo

    repo, git, _ = wired
    later, other_head = "7" * 40, "5" * 40
    repo.state["code-clickhouse-26-3"] = other_head
    readable: set[str] = set()

    async def _is_ancestor(git_dir: str, ancestor: str, descendant: str, **_kw: Any) -> bool:
        return ancestor != later or descendant == other_head

    async def _only(org: str, ns: str, role: Any) -> bool:
        return ns in readable

    monkeypatch.setattr(gitrepo, "is_ancestor", _is_ancestor)
    monkeypatch.setattr(authz, "row_reach", _only)
    commit_coverage.reset()
    base = {"stage": "last_touched", "org": ORG, "namespace": NS, "path": PATH}
    lines = {"start_line": 10, "end_line": 12}
    unknown = await h.handle_code_blame_range(
        CodeBlameRangeInput(from_sha=BASE, to_version="27.9", **base, **lines)
    )
    for end in ({"from_sha": BASE, "to_sha": later}, {"from_sha": later}):
        out = await h.handle_code_blame_range(CodeBlameRangeInput(**end, **base, **lines))
        assert out.verdict == "unknown" and out.causes == ["window_unresolved"]
        side = "to" if "to_sha" in end else "from"
        assert out.window["error"] == f"{side} did not resolve: {later}"
        assert out.window[f"{side}_sha"] == "" and out.candidates == []
    assert out.model_dump(exclude={"window", "trace_run_id"}) == unknown.model_dump(
        exclude={"window", "trace_run_id"}
    )
    assert not [c for c in git.calls if c[0] in ("blame", "merge-base", "rev-list")]
    assert repo.window_calls == []

    readable.add("code-clickhouse-26-3")
    git.times[later] = 1772000000
    commit_coverage.reset()
    out = await h.handle_code_blame_range(
        CodeBlameRangeInput(from_sha=BASE, to_sha=later, **base, **lines)
    )
    assert out.window["to_sha"] == later and out.window["error"] == ""
    assert ("blame", "-w", "-M", "--porcelain", "-L", "10,12", later, "--", PATH) in git.calls


@pytest.mark.asyncio
async def test_the_default_window_start_is_a_cut_this_namespaces_head_contains(
    wired, monkeypatch
) -> None:
    """The oldest release cut is later than the commit this namespace indexes. It is no
    start for a window that ends at the head, though the head of another namespace the
    caller may read contains it."""
    import server.auth.authz as authz
    from server.code.app.index import commit_coverage, gitrepo

    repo, git, _ = wired
    other_head = "5" * 40
    repo.state["code-clickhouse-26-3"] = other_head

    async def _is_ancestor(git_dir: str, ancestor: str, descendant: str, **_kw: Any) -> bool:
        return ancestor != BASE or descendant == other_head

    async def _all(org: str, ns: str, role: Any) -> bool:
        return True

    monkeypatch.setattr(gitrepo, "is_ancestor", _is_ancestor)
    monkeypatch.setattr(authz, "row_reach", _all)
    commit_coverage.reset()
    out = await h.handle_code_blame_range(
        CodeBlameRangeInput(
            stage="last_touched", org=ORG, namespace=NS, path=PATH, start_line=10, end_line=12
        )
    )
    assert out.verdict == "unknown" and out.causes == ["window_unresolved"]
    assert out.window["error"] == "from did not resolve: (no release cut known)"
    assert out.window["from_sha"] == "" and out.window["to_sha"] == TO
    assert not [c for c in git.calls if c[0] in ("blame", "merge-base")]


@pytest.mark.asyncio
async def test_the_default_window_end_is_the_indexed_head_or_no_answer(wired) -> None:
    """A state read that fails is not a namespace with nothing indexed. The window's
    default end is the head a second read returns, never the mirror's branch tip; a
    head that stays unreadable fails the request."""
    repo, git, _ = wired
    all_state, failures = repo.all_state, [1]

    async def _flaky(org: str, ns: str) -> dict[str, dict[str, Any]]:
        if failures and failures.pop():
            raise RuntimeError("state read failed")
        return await all_state(org, ns)

    repo.all_state = _flaky
    args = {"stage": "last_touched", "org": ORG, "namespace": NS, "path": PATH}
    out = await h.handle_code_blame_range(
        CodeBlameRangeInput(from_sha=BASE, start_line=10, end_line=12, **args)
    )
    assert out.window["to_sha"] == TO and out.window["sources"]["to"] == "namespace_head"
    assert not [c for c in git.calls if "refs/heads/master" in c]

    async def _down(org: str, ns: str) -> dict[str, dict[str, Any]]:
        raise RuntimeError("state read failed")

    repo.all_state = _down
    with pytest.raises(RuntimeError, match="state read failed"):
        await h.handle_code_blame_range(
            CodeBlameRangeInput(from_sha=BASE, start_line=10, end_line=12, **args)
        )


@pytest.mark.asyncio
async def test_wide_ranges_are_cut_at_400_lines(wired) -> None:
    _, git, _ = wired
    out = await h.handle_code_blame_range(
        CodeBlameRangeInput(
            stage="last_touched",
            org=ORG,
            namespace=NS,
            path=PATH,
            start_line=1,
            end_line=5000,
            to_version="26.3",
        )
    )
    assert out.range == {"start": 1, "end": 400, "requested_end": 5000, "truncated": True}
    assert ("blame", "-w", "-M", "--porcelain", "-L", "1,400", TO, "--", PATH) in git.calls


@pytest.mark.asyncio
async def test_a_host_without_the_mirror_names_the_clone_and_runs_no_git(
    wired, monkeypatch, tmp_path
) -> None:
    """A configured repo whose mirror is not on this host yet answers no_git_mirror."""
    _, git, _ = wired
    asked: list[Any] = []

    async def _cloning(cfg: Any, **_kw: Any) -> bool:
        asked.append(cfg)
        return False

    from server.code.app.index import mirrors

    monkeypatch.setattr(mirrors, "mirror_ready", _cloning)
    (tmp_path / GIT).rmdir()
    out = await h.handle_code_blame_range(
        CodeBlameRangeInput(
            stage="last_touched",
            org=ORG,
            namespace=NS,
            path=PATH,
            start_line=10,
            end_line=12,
            to_version="26.3",
        )
    )
    assert {c.namespace for c in asked} == {NS}
    # Named by its label: a remote URL can carry credentials.
    assert out.window["error"] == f"no_git_mirror: cloning {asked[0].label}"
    assert "https://" not in out.window["error"]
    assert out.verdict == "unknown" and out.causes == ["window_unresolved"]
    assert out.candidates == [] and git.calls == []


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("org", "ns"), [("other-org", NS), (ORG, "code-unlisted")], ids=["other_org", "same_org"]
)
async def test_a_namespace_no_entry_indexes_reads_no_mirror(wired, monkeypatch, org, ns) -> None:
    """ORG/NS is the scalar entry (`LOOM_CODE_*`). A namespace no entry indexes, in another
    org or in the scalar entry's own, reads no mirror: the window names why and git never
    runs. The scalar entry's own namespace still reads its mirror."""
    _, git, _ = wired
    monkeypatch.setattr(h.settings, "code_org", ORG)
    monkeypatch.setattr(h.settings, "code_namespace", NS)
    dirs: list[str] = []

    async def _recorded(git_dir: str, *args: str, timeout_s: float = 20.0) -> str:
        dirs.append(git_dir)
        return await git(git_dir, *args, timeout_s=timeout_s)

    monkeypatch.setattr(h.gitrepo, "run", _recorded)
    window = {"path": PATH, "start_line": 10, "end_line": 12, "from_sha": BASE, "to_sha": TO}
    out = await h.handle_code_blame_range(
        CodeBlameRangeInput(stage="last_touched", org=org, namespace=ns, **window)
    )
    assert out.window["error"] == "no_git_mirror: the namespace has no repository entry"
    assert out.verdict == "unknown" and out.candidates == [] and dirs == []
    out = await h.handle_code_blame_range(
        CodeBlameRangeInput(stage="last_touched", org=ORG, namespace=NS, **window)
    )
    assert out.window["error"] == "" and out.candidates and set(dirs) == {GIT}
