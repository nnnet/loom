"""A graph answer says whether it is exact or a lower bound and
why; an empty upstream walk that is a lower bound is `unknown`, never low;
code.impact pages its radius per hop and reports the true per-hop counts."""

from __future__ import annotations

import json
from typing import Any
from unittest.mock import patch

import pytest

from server.code.app.symbol import dispatch, gate, graph, impact
from server.code.domain.extract.extractor_stamp import extractor_stamp, stage_stamps
from server.code.domain.index import epistemic as ep
from server.settings import settings

# ---- pure module ---------------------------------------------------------------


def test_exact_needs_every_condition() -> None:
    kind, causes = ep.classify(
        unresolved=0,
        ambiguous=0,
        seed_paths=["src/A.cpp"],
        scip_paths={"src/A.cpp"},
    )
    assert (kind, causes) == ("exact", [])


@pytest.mark.parametrize(
    "kw, expected",
    [
        ({"unresolved": 3}, [ep.CAUSE_UNRESOLVED]),
        ({"ambiguous": 1}, [ep.CAUSE_AMBIGUOUS]),
        ({"dispatch_missing": True}, [ep.CAUSE_DISPATCH]),
        ({"scip_paths": set()}, [ep.CAUSE_TREESITTER]),
        ({"scip_paths": set(), "unindexed_paths": {"src/A.cpp"}}, [ep.CAUSE_EXTERNAL]),
    ],
)
def test_each_gap_is_a_named_cause(kw: dict[str, Any], expected: list[str]) -> None:
    base: dict[str, Any] = {
        "unresolved": 0,
        "ambiguous": 0,
        "seed_paths": ["src/A.cpp"],
        "scip_paths": {"src/A.cpp"},
    }
    kind, causes = ep.classify(**{**base, **kw})
    assert kind == "lower_bound" and causes == expected


def test_causes_keep_enum_order() -> None:
    _, causes = ep.classify(
        unresolved=1,
        ambiguous=1,
        dispatch_missing=True,
        seed_paths=["src/A.cpp", "src/B.cpp"],
        scip_paths={"src/A.cpp"},
    )
    assert causes == [
        ep.CAUSE_UNRESOLVED,
        ep.CAUSE_AMBIGUOUS,
        ep.CAUSE_DISPATCH,
        ep.CAUSE_TREESITTER,
    ]
    assert all(c in ep.CAUSES for c in causes)


def test_envelope_classifies() -> None:
    env = ep.envelope(
        unresolved=2,
        ambiguous=0,
        seed_paths=["src/A.cpp"],
        scip_paths={"src/A.cpp"},
    )
    assert env.epistemic == "lower_bound" and env.causes == [ep.CAUSE_UNRESOLVED]


def test_scip_coverage_from_rows_only_proves() -> None:
    rows = [{"path": "src/A.cpp", "tier": "scip"}, {"path": "src/B.cpp", "tier": "treesitter"}]
    assert ep.scip_coverage_from_rows(rows) == {"src/A.cpp"}


# ---- handlers over a fake graph -----------------------------------------------------


def _sym(name: str, sid: str, path: str, tier: str = "scip") -> dict[str, Any]:
    return {
        "symbol_id": sid,
        "qualified_name": name,
        "name": name.split("::")[-1],
        "kind": "function",
        "path": path,
        "start_line": 10,
        "end_line": 20,
        "tier": tier,
        "signature": "()",
        "doc_comment": "",
    }


def _edge(frm: str, to: str, fq: str, tq: str, path: str = "src/X.cpp") -> dict[str, Any]:
    return {
        "from_symbol_id": frm,
        "to_symbol_id": to,
        "from_qualified_name": fq,
        "to_qualified_name": tq,
        "path": path,
        "line": 5,
        "tier": "scip",
        "edge_kind": "calls",
        "confidence": 1.0,
    }


class _Repo:
    """Seed `DB::A::insert` in a compiler-indexed file with two hop-1 callers,
    one of which has three callers of its own (hop 2)."""

    def __init__(
        self,
        *,
        misses: dict[str, dict[str, int]] | None = None,
        scip_paths: set[str] | None = None,
        seed_tier: str = "scip",
    ) -> None:
        self.seed = _sym("DB::A::insert", "sA", "src/A.cpp", tier=seed_tier)
        self.callers = {
            "sA": [
                _edge("c1", "sA", "DB::C1::run", "DB::A::insert"),
                _edge("c2", "sA", "DB::C2::run", "DB::A::insert", "tests/gtest_a.cpp"),
            ],
            "c1": [_edge(f"d{i}", "c1", f"DB::D{i}::go", "DB::C1::run") for i in range(3)],
        }
        self.misses = misses or {}
        self.scip_paths = {"src/A.cpp"} if scip_paths is None else scip_paths
        self.coverage_asked: list[list[str]] = []
        self.edge_limits: list[int] = []

    async def all_state(self, org: str, ns: str) -> dict[str, Any]:
        # the rows are the running parser's, re-extracted in full
        return {"extractor_stamp_symbol": {"value": stage_stamps()["symbol"]}}

    async def symbols_by_name(self, org, ns, name, *, limit=50):
        return [self.seed] if name == self.seed["qualified_name"] else []

    async def symbols_by_ids(self, org, ns, ids):
        return [self.seed] if self.seed["symbol_id"] in ids else []

    async def edges_for_symbols(
        self,
        org,
        ns,
        ids,
        *,
        direction,
        edge_kinds=None,
        limit=200,
        min_confidence=0.0,
        per_match=None,
    ):
        self.edge_limits.append(limit)
        if direction != "callers":
            return []
        return [e for sid in ids for e in self.callers.get(sid, [])]

    async def call_misses_for_names(self, org, ns, names):
        return {n: self.misses[n] for n in names if n in self.misses}

    async def scip_covered_paths(self, org, ns, paths):
        self.coverage_asked.append(list(paths))
        return {p for p in paths if p in self.scip_paths}

    async def scip_stale_paths(self, org, ns, paths):
        return {p for p in paths if p in getattr(self, "stale_paths", set())}

    async def scip_stale_sample(self, org, ns, tier=None, *, limit=3):
        return set()

    indexed = {"src/A.cpp", "src/Constants.h"}  # in code_files; Constants.h has no symbols

    async def live_paths_present(self, org, ns, paths):
        return {p for p in paths if p in self.indexed}

    async def functions_for_paths(self, org, ns, paths, *, limit=400, **_kw):
        return [self.seed] if self.seed["path"] in paths else []

    async def test_map_for(self, org, ns, paths, *, limit=30, coverage=True):
        return []

    async def test_files_calling(self, org, ns, definitions, *, limit):
        return []

    async def coverage_files_for(self, org, ns, paths):
        return {}

    async def pr_history_for(self, org, ns, *, paths, limit):
        return []

    async def reviewers_by_pr(self, org, ns, pr_numbers):
        return {}

    async def top_reviewers(self, org, ns, *, days=180, limit=6):
        return []


@pytest.fixture
def intel(monkeypatch: pytest.MonkeyPatch):
    monkeypatch.setattr(settings, "code_intel_enabled", True)
    monkeypatch.setattr(settings, "code_org", "o")
    monkeypatch.setattr(settings, "code_namespace", "n")
    for h in (graph, impact, gate):
        monkeypatch.setattr(h, "schedule_code_trace", lambda **kw: None)
    impact._SYMBOL_STAGE_CACHE.clear()

    async def no_dispatch(*a, **k):
        return []

    async def has_overrides(*a, **k):
        return True  # compiler tier carries relationships: no base = the answer

    monkeypatch.setattr(graph, "_dispatch_seeds", no_dispatch)
    monkeypatch.setattr(impact, "_dispatch_seeds", no_dispatch)
    monkeypatch.setattr(dispatch, "_namespace_has_override_edges", has_overrides)
    return graph


async def _impact(h, repo, **fields):
    from server.code.api.models_symbol import CodeImpactInput

    with patch.object(h, "CodeRepo", return_value=repo):
        return await h.handle_code_impact(CodeImpactInput(org="o", namespace="n", **fields))


async def test_impact_symbol_shape_is_exact(intel) -> None:
    repo = _Repo()
    out = await _impact(impact, repo, name="DB::A::insert")
    assert out.epistemic == "exact" and out.causes == []
    assert out.by_hop_counts == {1: 2, 2: 3}
    # the seed's file leads the files its `lessons` are read for
    assert out._paths == ["src/A.cpp"]
    assert out.truncated is False
    # coverage was proven from the seed row itself: no coverage read
    assert repo.coverage_asked == []


@pytest.mark.parametrize(
    "shape",
    [
        {"name": "DB::A::insert"},
        {"files": ["src/A.cpp"]},
        {
            "diff": (
                "diff --git a/src/A.cpp b/src/A.cpp\n"
                "--- a/src/A.cpp\n"
                "+++ b/src/A.cpp\n"
                "@@ -12,1 +11,0 @@\n"
                "-x\n"
            )
        },
    ],
)
async def test_impact_marks_a_stale_seed_file_as_a_lower_bound(intel, shape) -> None:
    repo = _Repo()
    repo.stale_paths = {"src/A.cpp"}
    out = await _impact(impact, repo, **shape)
    assert out.epistemic == "lower_bound"
    assert out.causes == ["scip_stale_files"]


async def test_impact_does_not_mark_a_treesitter_only_seed_as_scip_stale(intel) -> None:
    repo = _Repo(seed_tier="treesitter", scip_paths=set())
    repo.stale_paths = {"src/A.cpp"}
    out = await _impact(impact, repo, name="DB::A::insert")
    assert out.epistemic == "lower_bound"
    assert out.causes == ["treesitter_only_files"]


async def test_impact_declined_sites_make_a_lower_bound(intel) -> None:
    repo = _Repo(misses={"insert": {"unresolved": 4, "ambiguous": 0}})
    out = await _impact(impact, repo, name="DB::A::insert")
    assert out.epistemic == "lower_bound" and out.causes == ["unresolved_calls"]
    assert out.unresolved_calls == 4


async def test_impact_treesitter_only_seed_reads_coverage_once(intel) -> None:
    repo = _Repo(scip_paths=set(), seed_tier="treesitter")
    out = await _impact(impact, repo, name="DB::A::insert")
    assert repo.coverage_asked == [["src/A.cpp"]]
    assert out.epistemic == "lower_bound" and out.causes == ["treesitter_only_files"]


async def test_impact_empty_treesitter_walk_is_a_lower_bound(intel) -> None:
    repo = _Repo(scip_paths=set(), seed_tier="treesitter")
    repo.callers = {}
    out = await _impact(impact, repo, name="DB::A::insert")
    assert out.impacted_symbols == [] and out.epistemic == "lower_bound"


async def test_impact_pages_per_hop_and_reports_true_counts(intel) -> None:
    repo = _Repo()
    out = await _impact(impact, repo, name="DB::A::insert", per_hop_limit=1)
    names = [(s["hop"], s["qualified_name"]) for s in out.impacted_symbols]
    assert names == [(1, "DB::C1::run"), (2, "DB::D0::go")], (
        "one row from EACH hop, not the first N"
    )
    assert out.by_hop_counts == {1: 2, 2: 3} and out.truncated is True
    page2 = await _impact(impact, repo, name="DB::A::insert", per_hop_limit=1, offset=1)
    assert [(s["hop"], s["qualified_name"]) for s in page2.impacted_symbols] == [
        (1, "DB::C2::run"),
        (2, "DB::D1::go"),
    ]
    assert page2.truncated is True


async def test_impact_summary_only_keeps_counts_and_drops_rows(intel) -> None:
    repo = _Repo()
    out = await _impact(impact, repo, name="DB::A::insert", summary_only=True)
    assert out.impacted_symbols == [] and out.by_hop_counts == {1: 2, 2: 3}
    assert out.blast_radius_score > 0


async def test_impact_read_limit_rises_with_per_hop_limit(intel) -> None:
    repo = _Repo()
    await _impact(impact, repo, name="DB::A::insert", per_hop_limit=500)
    assert max(repo.edge_limits) == 500
    repo2 = _Repo()
    await _impact(impact, repo2, name="DB::A::insert")
    assert max(repo2.edge_limits) == 300


async def test_impact_classifies_and_carries_no_risk_band(intel) -> None:
    # the envelope is on the wire, `risk` / `risk_note` are not
    out = await _impact(impact, _Repo(), name="DB::A::insert")
    assert out.epistemic == "exact"
    body = out.model_dump()
    assert "risk" not in body and "risk_note" not in body


async def test_impact_coverage_read_failure_cannot_claim_exact(intel) -> None:
    repo = _Repo(seed_tier="treesitter")

    async def boom(org, ns, paths):
        raise RuntimeError("down")

    repo.scip_covered_paths = boom  # type: ignore[method-assign]
    out = await _impact(impact, repo, name="DB::A::insert")
    assert out.epistemic == "lower_bound" and "treesitter_only_files" in out.causes


async def test_impact_dispatch_missing_without_override_edges(intel, monkeypatch) -> None:
    async def no_overrides(*a, **k):
        return False

    monkeypatch.setattr(dispatch, "_namespace_has_override_edges", no_overrides)
    out = await _impact(impact, _Repo(), name="DB::A::insert")
    assert out.causes == ["dispatch_seeds_missing"] and out.epistemic == "lower_bound"


@pytest.mark.parametrize(
    ("qualified_name", "capped"),
    [
        # a function of a script module is no override: its scope is the module
        ("source.core.ky::ky", False),
        ("pkg.mod::helper", False),
        # the TypeScript tier writes a colliding top-level function with an ordinal, as ky#2
        ("source.core.ky::ky#2", False),
        ("pkg.mod::helper#3", False),
        # a method of a script class may override a base the tier cannot show
        ("source.core.Ky::Ky::request", True),
        ("pkg.mod::Widget::draw", True),
        # a Java or Ruby method is `<module>::<Class>.<method>` or `<Class>#<method>`:
        # the member part names its class, whatever kind the row carries
        ("src.main.Widget::Widget.run", True),
        ("src.main.Widget::Outer.Inner.run", True),
        ("lib.widget::Widget#run", True),
        ("lib.widget::Widget.build", True),
        # native scopes are classes or namespaces and stay capped
        ("DB::A::insert", True),
        ("Foo::bar", True),
        ("parseQuery", False),
    ],
)
async def test_dispatch_cap_applies_to_method_seeds_only(
    monkeypatch, qualified_name: str, capped: bool
) -> None:
    async def no_overrides(*a, **k):
        return False

    monkeypatch.setattr(dispatch, "_namespace_has_override_edges", no_overrides)
    seeds = [{"qualified_name": qualified_name, "kind": "function"}]
    assert await dispatch._dispatch_missing(None, "o", "n", seeds, [], attempted=True) is capped


@pytest.mark.parametrize(
    ("qualified_name", "path", "capped"),
    [
        # a Java or Scala method names its type after its one `::`, so it may override a base
        ("src.main.java.a.Impl::Impl.run", "src/main/java/a/Impl.java", True),
        ("src.main.java.a.Outer::Outer.Inner.run", "src/main/java/a/Outer.java", True),
        ("k.Impl::Impl::run", "k/Impl.kt", True),
        ("scala.b.Folio::Folio.amountDue", "scala/b/Folio.scala", True),
        # a Scala 3 top-level definition is a member of its file, outside every type
        ("scala.b.Billing::hasNoLines", "scala/b/Billing.scala", False),
    ],
)
async def test_dispatch_cap_reads_the_dot_member_spelling(
    monkeypatch, qualified_name: str, path: str, capped: bool
) -> None:
    async def no_overrides(*a, **k):
        return False

    monkeypatch.setattr(dispatch, "_namespace_has_override_edges", no_overrides)
    seeds = [{"qualified_name": qualified_name, "kind": "function", "path": path}]
    assert await dispatch._dispatch_missing(None, "o", "n", seeds, [], attempted=True) is capped


DIFF = """\
diff --git a/src/A.cpp b/src/A.cpp
--- a/src/A.cpp
+++ b/src/A.cpp
@@ -12,3 +12,3 @@ void DB::A::insert()
 x
diff --git a/src/Unindexed.cpp b/src/Unindexed.cpp
--- a/src/Unindexed.cpp
+++ b/src/Unindexed.cpp
@@ -1,3 +1,3 @@
 y
diff --git a/src/Constants.h b/src/Constants.h
--- a/src/Constants.h
+++ b/src/Constants.h
@@ -1,1 +1,1 @@
 c
diff --git a/tests/queries/0_stateless/04000_new.sh b/tests/queries/0_stateless/04000_new.sh
--- /dev/null
+++ b/tests/queries/0_stateless/04000_new.sh
@@ -0,0 +1,2 @@
+t
diff --git a/docs/readme.md b/docs/readme.md
--- a/docs/readme.md
+++ b/docs/readme.md
@@ -1,1 +1,1 @@
 z
"""


async def test_impact_diff_shape_sizes_floor_and_names_external_files(intel) -> None:
    repo = _Repo(misses={"insert": {"unresolved": 0, "ambiguous": 2}})
    out = await _impact(impact, repo, diff=DIFF)
    assert out.ambiguous_calls == 2, "the diff shape sizes its floor too"
    # Unindexed.cpp is a graphed language the index does not hold: external. Constants.h
    # is indexed but defines nothing, so its changed line sits in no function, as
    # Unindexed.cpp's do; the .sh test is a leaf and the .md is not code.
    assert out.causes == ["ambiguous_calls", "external_calls", "unmapped_changes"]
    assert repo.coverage_asked == [], "coverage is proven from the seed row; nothing to read"


async def test_impact_names_a_changed_source_line_no_function_holds(
    intel, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A changed line outside every function, or in a class body, is `unmapped_changes` and
    the answer a floor; a change inside the touched function on both of the diff's sides
    names none. With no new side to read, a line the diff adds is in no function."""
    from server.code.app.symbol.diff import _parse_unified_diff_full, place_lines

    async def parsed_at(org: str, ns: str, sha: str, paths: list[str]) -> Any:
        return {p: [(10, 20, "DB::A::insert", "")] for p in paths}, False

    monkeypatch.setattr(impact, "_parsed_at", parsed_at)
    inside = "diff --git a/src/A.cpp b/src/A.cpp\n--- a/src/A.cpp\n+++ b/src/A.cpp\n"
    inside += "@@ -12,1 +12,1 @@\n-a\n+b\n"
    out = await _impact(impact, _Repo(), diff=inside, new_side_sha="c" * 40)
    assert (out.epistemic, out.causes) == ("exact", [])
    out = await _impact(
        impact, _Repo(), diff=inside + "@@ -40,1 +40,1 @@\n-c\n+d\n", new_side_sha="c" * 40
    )
    assert (out.epistemic, out.causes) == ("lower_bound", ["unmapped_changes"])
    out = await _impact(impact, _Repo(), diff=inside)
    assert (out.epistemic, out.causes) == ("lower_bound", ["unmapped_changes"])
    # line 40 of a class that spans the file is the class body
    seed = _Repo().seed
    cls = {**_sym("DB::A", "cA", "src/A.cpp"), "kind": "class", "start_line": 1, "end_line": 60}
    _, _, changes = _parse_unified_diff_full(inside.replace("-12,1 +12,1", "-40,1 +40,1"))
    assert place_lines([cls, seed], changes).unmapped


class _ClassRepo(_Repo):
    """The index holds class `ui::W` over the first 30 lines of `src/W.h`, a free function
    `area` in `src/W.cpp`, a function over the first 10 lines of each `src/g<k>.cpp`, and
    `filler` more rows of another file, and `structs` parser-tier struct rows of another
    header; its rows come from the symbol extraction `stamp` names, the running one by
    default."""

    def __init__(
        self, filler: int = 0, stamp: str = "", structs: int = 0, detail: str = ""
    ) -> None:
        super().__init__()
        self.filler = filler
        self.structs = structs
        self.detail = detail
        self.stamp = stamp or stage_stamps()["symbol"]

    async def all_state(self, org, ns):
        return {
            "extractor_stamp_symbol": {"value": self.stamp},
            "extractor_stamp": {"value": "x", "detail": self.detail},
        }

    async def functions_for_paths(self, org, ns, paths, *, limit=400, kinds=(), **_kw):
        if "struct" in kinds:  # the parser tier's rows placement reads
            return [
                {**_sym(f"ui::S{k}", f"st{k}", "src/S.h", "treesitter"), "kind": "struct"}
                for k in range(self.structs)
            ]
        if "class" not in kinds:
            return []
        rows = [
            {**_sym(p, p, p), "start_line": 1, "end_line": 10}
            for p in paths
            if p.startswith("src/g")
        ]
        cls = {**_sym("ui::W", "cW", "src/W.h"), "kind": "class", "start_line": 1, "end_line": 30}
        rows += [cls] if "src/W.h" in paths else []
        area = {
            **_sym("area", "fA", "src/W.cpp"),
            "signature": "(int x)",
            "start_line": 1,
            "end_line": 10,
        }
        rows += [area] if "src/W.cpp" in paths else []
        return rows + [_sym(f"ui::f{k}", f"f{k}", "src/F.cpp") for k in range(self.filler)]


async def test_no_line_is_placed_when_the_rows_of_the_diff_were_not_all_read(
    intel, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A member line of a class body is placed on the class, and impact names no
    `unmapped_changes`. Impact reads the rows of the first 200 files a diff names, at most
    2,000 definitions and 2,000 parser-tier struct and function rows: with a read at its
    limit a row it lacks may hold a line, and a header past the 200 has no rows, so a
    prototype of its class body would read as file scope and land on the free function of
    its name in the source read: the line stays a change. So it does while the rows are
    an older parser's, which may lack a nested type or a method that holds it, and when
    the namespace's state cannot be read."""

    async def parsed_at(org: str, ns: str, sha: str, paths: list[str]) -> Any:
        return {p: [] for p in paths}, False

    monkeypatch.setattr(impact, "_parsed_at", parsed_at)
    member = (
        "diff --git a/src/W.h b/src/W.h\n--- a/src/W.h\n+++ b/src/W.h\n"
        "@@ -11,2 +11,2 @@\n     int a;\n-    int w = 0;\n+    int w = 1;\n"
    )

    prototype = (
        "diff --git a/src/W.h b/src/W.h\n--- a/src/W.h\n+++ b/src/W.h\n"
        "@@ -11,2 +11,2 @@\n     int a;\n-    static int area(int x);\n"
        "+    static int area(int x, int y);\n"
    )
    source = "diff --git a/src/W.cpp b/src/W.cpp\n--- a/src/W.cpp\n+++ b/src/W.cpp\n"
    source += "@@ -2,1 +1,0 @@\n-a();\n"

    def functions(n: int) -> str:
        return "".join(
            f"diff --git a/src/g{k}.cpp b/src/g{k}.cpp\n--- a/src/g{k}.cpp\n"
            f"+++ b/src/g{k}.cpp\n@@ -2,1 +1,0 @@\n-a();\n"
            for k in range(n)
        )

    async def unreadable(org: str, ns: str) -> dict[str, Any]:
        raise RuntimeError("state read failed")

    async def causes(
        diff: str,
        filler: int = 0,
        stamp: str = "",
        structs: int = 0,
        unread: bool = False,
        cached: bool = False,
        detail: str = "",
    ) -> list[str]:
        if not cached:
            impact._SYMBOL_STAGE_CACHE.clear()
        repo = _ClassRepo(filler, stamp, structs, detail)
        if unread:
            repo.all_state = unreadable  # type: ignore[method-assign]
        out = await _impact(impact, repo, diff=diff, new_side_sha="c" * 40)
        return [c for c in out.causes if c in ("unmapped_changes", "placement_pending")]

    pending = ["unmapped_changes", "placement_pending"]

    assert await causes(member) == []
    assert await causes(functions(199) + member) == []  # 200 files, all read
    assert await causes(source + functions(199) + prototype) == ["unmapped_changes"]
    assert await causes(member, filler=2000) == ["unmapped_changes"]
    assert await causes(member, structs=1999) == []
    assert await causes(member, structs=2000) == ["unmapped_changes"]
    assert await causes(member, stamp="an older parser") == pending
    assert await causes(member, unread=True) == pending
    # a re-extraction of the symbol stage the state records (an older build's, during an
    # upgrade) rewrites rows under the recorded stamp; one of another stage does not
    migrating = '{"target": "t", "cursor": 3, "stages": ["%s"]}'
    assert await causes(member, detail=migrating % "symbol") == pending
    assert await causes(member, detail=migrating % "chunk") == []
    # one that names no known stage heals them all; a detail that is no JSON object reads
    # as one under way
    for detail in (
        '{"target": "t"}',
        '{"target": "t", "stages": 3}',
        '{"target": "t", "stages": ["x"]}',
    ):
        assert await causes(member, detail=detail) == pending
    for detail in ("not json", "[]", "3"):
        assert await causes(member, detail=detail) == pending
    # an unreadable state's answer is kept `PROBE_ERROR_TTL_S`, the state read again after
    # it; a readable one is kept for the cache's own TTL
    monkeypatch.setattr(impact, "PROBE_ERROR_TTL_S", 0.0)
    assert await causes(member, unread=True) == pending
    assert await causes(member, cached=True) == []
    assert await causes(member, stamp="an older parser") == pending
    assert await causes(member, cached=True) == pending
    # with re-extraction off the rows never change, so no later call places the line
    monkeypatch.setattr(settings, "code_extractor_rechunk_enabled", False)
    assert await causes(member, stamp="an older parser") == ["unmapped_changes"]
    monkeypatch.setattr(settings, "code_extractor_rechunk_enabled", True)
    # the cause rests on the stage read that held placement back, not on a second one that
    # may answer otherwise once the cached answer expires
    answers = iter([impact.SymbolStage(False), impact.SymbolStage(True)])
    reads: list[str] = []

    async def stage(repo: Any, org: str, ns: str) -> Any:
        reads.append(ns)
        return next(answers)

    monkeypatch.setattr(impact, "_symbol_stage", stage)
    assert await causes(member) == pending and len(reads) == 1


async def test_a_re_extraction_places_the_lines_of_the_files_it_healed(
    intel, monkeypatch: pytest.MonkeyPatch
) -> None:
    """While the ingest re-extracts onto the running stamps, a file's rows are the running
    parser's once the heal passed it (`through`, in sorted path order) or when its
    language family is not healed, and its lines are placed; the rest of the namespace's
    files stay held. A detail of another target, or one that names no path or families (an
    older build's), holds every file."""

    async def parsed_at(org: str, ns: str, sha: str, paths: list[str]) -> Any:
        return {p: [] for p in paths}, False

    monkeypatch.setattr(impact, "_parsed_at", parsed_at)
    member = (
        "diff --git a/src/W.h b/src/W.h\n--- a/src/W.h\n+++ b/src/W.h\n"
        "@@ -11,2 +11,2 @@\n     int a;\n-    int w = 0;\n+    int w = 1;\n"
    )
    # a line in function `g0`, which needs no placement
    inside = "diff --git a/src/g0.cpp b/src/g0.cpp\n--- a/src/g0.cpp\n+++ b/src/g0.cpp\n"
    inside += "@@ -2,1 +1,0 @@\n-a();\n"

    def healing(**detail: Any) -> _ClassRepo:
        impact._SYMBOL_STAGE_CACHE.clear()
        heal = {"target": extractor_stamp(), "stages": ["symbol"], **detail}
        return _ClassRepo(stamp="an older parser", detail=json.dumps(heal))

    async def causes(diff: str, files: list[str] | None = None, **detail: Any) -> list[str]:
        repo = healing(**detail)
        kw = {"files": files} if files is not None else {}
        out = await _impact(impact, repo, diff=diff, new_side_sha="c" * 40, **kw)
        return [c for c in out.causes if c in ("unmapped_changes", "placement_pending")]

    pending = ["unmapped_changes", "placement_pending"]
    cpp = {"languages": ["cpp"]}
    assert await causes(member, through="src/W.h", **cpp) == []
    assert await causes(member, through="src/X.cpp", **cpp) == []
    assert await causes(member, through="src/V.h", **cpp) == pending
    assert await causes(member, through="src/V.h", languages=["python"]) == []
    # a heal cut before its first round holds its own families alone
    assert await causes(member, through="", languages=["python"]) == []
    assert await causes(member, through="", **cpp) == pending
    # a list of families this build does not know holds by `through` in every family
    assert await causes(member, through="src/W.h", languages=["bogus"]) == []
    assert await causes(member, through="src/V.h", languages=["bogus"]) == pending
    assert await causes(member, through="src/V.h", languages=["python", "bogus"]) == []
    # with the re-extraction switched off, a progress record written before still places
    # the files it healed, and a held line names no `placement_pending`
    monkeypatch.setattr(settings, "code_extractor_rechunk_enabled", False)
    assert await causes(member, through="src/W.h", **cpp) == []
    assert await causes(member, through="src/V.h", **cpp) == ["unmapped_changes"]
    monkeypatch.setattr(settings, "code_extractor_rechunk_enabled", True)
    # a held file whose lines are all in functions holds nothing back
    assert await causes(member + inside, through="src/W.h", **cpp) == []
    assert await causes(member + inside, through="src/V.h", **cpp) == pending
    loose = "diff --git a/src/W.h b/src/W.h\n--- a/src/W.h\n+++ b/src/W.h\n"
    loose += "@@ -40,1 +40,1 @@\n-int area(int x);\n+int area(int x = 0);\n"

    # a changed file past `through` with no rows holds, and so does one the diff deletes
    # that the request names (as a brief's build does): it is still at the index's head,
    # and the running parser may give it rows
    kept = "diff --git a/src/Z.cpp b/src/Z.cpp\n--- a/src/Z.cpp\n+++ b/src/Z.cpp\n"
    kept += "@@ -1,1 +1,1 @@\n-int z;\n+int z = 1;\n"
    assert await causes(loose + kept, through="src/W.h", **cpp) == pending
    gone = "diff --git a/src/Z.cpp b/src/Z.cpp\ndeleted file mode 100644\n"
    gone += "--- a/src/Z.cpp\n+++ /dev/null\n@@ -1,1 +0,0 @@\n-int z;\n"
    files = ["src/W.h", "src/Z.cpp"]
    assert await causes(loose + gone, files, through="src/W.h", **cpp) == pending
    # a stored brief lists paths, not what the diff did: a listed file it deletes waits
    repo = healing(through="src/W.h", **cpp)
    assert await impact.placement_held(repo, "o", "n", ["src/Z.cpp"])
    assert not await impact.placement_held(repo, "o", "n", ["src/W.h"])

    async def named(files: list[str]) -> list[str]:
        return await causes(loose, files, through="src/W.h", **cpp)

    # a line placed on nothing names the hold of a file the request only reads too, whose
    # rows a prototype may be placed on, or that has no rows yet and may get one, but not
    # of one outside the indexed prefixes
    monkeypatch.setattr(impact, "_indexed_prefixes", lambda org, ns: ("src/",))
    assert await named(["src/W.h"]) == ["unmapped_changes"]
    assert await named(["src/W.h", "src/g0.cpp"]) == pending
    assert await named(["src/W.h", "src/Y.cpp"]) == pending
    assert await named(["src/W.h", "utils/y.cpp"]) == ["unmapped_changes"]
    # a file whose rows are read holds whatever the prefixes say
    monkeypatch.setattr(impact, "_indexed_prefixes", lambda org, ns: ("src/W",))
    assert await named(["src/W.h", "src/g0.cpp"]) == pending
    for detail in (
        {"through": "", **cpp},
        {"through": "src/W.h"},
        {"through": "src/W.h", "languages": []},
        {"through": "src/W.h", "languages": "cpp"},
        {"through": 3, **cpp},
        {"through": "src/W.h", "target": "another build", **cpp},
    ):
        assert await causes(member, **detail) == pending, detail


def test_a_hunk_credited_to_a_row_with_no_body_extent_is_a_change_in_no_function() -> None:
    """A file only the compiler tier holds: `f`'s row has its start line alone. The hunk
    git's header credits to `void f()` touches `f` for its claim, but no line number puts
    the `static` it removes from `f`, so that line is a change in no function. The line
    it adds is `f`'s where the new side's `f` spans it."""
    from server.code.app.symbol.diff import (
        _parse_unified_diff_full,
        _touched_rows_for_diff,
        place_lines,
    )

    f = {**_sym("DB::f", "sf", "src/R.cpp"), "kind": "function", "start_line": 10, "end_line": 10}
    diff = "diff --git a/src/R.cpp b/src/R.cpp\n--- a/src/R.cpp\n+++ b/src/R.cpp\n"
    diff += "@@ -20 +20 @@ void f()\n-static int retries = 3;\n+static int retries = 5;\n"
    _, _, changes = _parse_unified_diff_full(diff)
    touched, _, _ = _touched_rows_for_diff([f], changes)
    assert [(t["qualified_name"], t["via"]) for t in touched] == [("DB::f", "header")]
    side = {"src/R.cpp": [(10, 30, "sf")]}
    assert place_lines([f], changes, new_side=side).unmapped == {"src/R.cpp": [(20, 20, "removed")]}
    assert place_lines([f], changes, new_side={}).unmapped == {
        "src/R.cpp": [(20, 20, "removed"), (20, 20, "added")]
    }


async def test_callers_carries_envelope_and_hop_counts(intel) -> None:
    from server.code.api.models_symbol import CodeCallersInput

    repo = _Repo()
    with patch.object(intel, "CodeRepo", return_value=repo):
        out = await intel.handle_code_callers(
            CodeCallersInput(
                org="o", namespace="n", name="DB::A::insert", depth=2, include_ambiguous=False
            )
        )
    assert out.epistemic == "exact" and out.by_hop_counts == {1: 2, 2: 3}


async def test_a_scip_edge_from_a_file_changed_since_the_compiler_run_is_no_proof(intel) -> None:
    # a compiler-tier edge from an older tree is not served as `exact`
    from server.code.api.models_symbol import CodeCallersInput

    repo = _Repo()
    repo.stale_paths = {"src/X.cpp"}
    with patch.object(intel, "CodeRepo", return_value=repo):
        out = await intel.handle_code_callers(
            CodeCallersInput(org="o", namespace="n", name="DB::A::insert", include_ambiguous=False)
        )
    assert out.epistemic == "lower_bound" and out.causes == ["scip_stale_files"]
    assert "src/X.cpp" in out.note and "stale" in out.note


async def test_a_failed_staleness_read_never_claims_exact(intel) -> None:
    from server.code.api.models_symbol import CodeCallersInput

    repo = _Repo()

    async def boom(org, ns, paths):
        raise RuntimeError("clickhouse down")

    repo.scip_stale_paths = boom  # type: ignore[method-assign]
    with patch.object(intel, "CodeRepo", return_value=repo):
        out = await intel.handle_code_callers(
            CodeCallersInput(org="o", namespace="n", name="DB::A::insert", include_ambiguous=False)
        )
    assert out.epistemic == "lower_bound" and "scip_stale_files" in out.causes


def test_causes_render_in_enum_order() -> None:
    from server.code.domain.index import epistemic as ep

    got = ep.envelope(
        unresolved=1,
        ambiguous=0,
        seed_paths=["a"],
        scip_paths={"a"},
        scip_stale=True,
        truncated=True,
    )
    assert got.epistemic == "lower_bound"
    assert got.causes == ["unresolved_calls", "scip_stale_files", "truncated"]
    assert got.causes == [c for c in ep.CAUSES if c in got.causes]


async def test_callees_carry_the_envelope(intel) -> None:
    from server.code.api.models_symbol import CodeCallersInput

    with patch.object(intel, "CodeRepo", return_value=_Repo()):
        out = await intel.handle_code_callees(
            CodeCallersInput(org="o", namespace="n", name="DB::A::insert", include_ambiguous=False)
        )
    assert out.epistemic == "exact"


class _CalleeRepo(_Repo):
    """`DB::A::insert` calls `DB::B::run` from `src/A.cpp`, and `DB::B::run`, in
    `src/B.cpp`, calls nothing the index holds. With `chain`, `DB::B::run` calls
    `DB::C::go` from `src/B.cpp`, and `DB::C::go`, in `src/C.cpp`, calls nothing."""

    def __init__(
        self,
        *,
        stale: set[str],
        callee_tier: str = "scip",
        covered: frozenset[str] = frozenset({"src/A.cpp", "src/B.cpp", "src/C.cpp"}),
        chain: bool = False,
    ) -> None:
        super().__init__(scip_paths=set(covered))
        self.stale_paths = stale
        self.defs = [
            self.seed,
            _sym("DB::B::run", "sB", "src/B.cpp", tier=callee_tier),
            _sym("DB::C::go", "sC", "src/C.cpp"),
        ]
        self.calls = {"sA": [_edge("sA", "sB", "DB::A::insert", "DB::B::run", "src/A.cpp")]}
        if chain:
            self.calls["sB"] = [_edge("sB", "sC", "DB::B::run", "DB::C::go", "src/B.cpp")]

    async def edges_for_symbols(self, org, ns, ids, *, direction, **_kw):
        return [e for i in ids for e in self.calls.get(i, [])] if direction == "callees" else []

    async def live_call_misses_for_paths(self, org, ns, paths):
        return {}

    async def symbol_spans_by_ids(self, org, ns, ids, *, source_only=False, collapse=True):
        from server.code.store.index.symbol_rank import _prefer_scip

        rows = [dict(r) for r in self.defs if r["symbol_id"] in ids]
        return _prefer_scip(rows) if collapse else rows


async def _callees(h, repo, depth: int):
    from server.code.api.models_symbol import CodeCallersInput

    with patch.object(h, "CodeRepo", return_value=repo):
        return await h.handle_code_callees(
            CodeCallersInput(
                org="o", namespace="n", name="DB::A::insert", depth=depth, include_ambiguous=False
            )
        )


async def test_a_deeper_callees_walk_checks_the_files_of_the_symbols_it_expands(intel) -> None:
    """The only edge is from the seed's file, but a depth-two walk also lists the calls of
    `DB::B::run`: a file of it the compiler tier has not seen since it changed, or whose
    document a delta skipped, may hold a call the answer misses."""
    stale = await _callees(intel, _CalleeRepo(stale={"src/B.cpp"}), depth=2)
    assert [e.to_symbol for e in stale.edges] == ["DB::B::run"]
    assert (stale.epistemic, stale.causes) == ("lower_bound", ["scip_stale_files"])
    assert "src/B.cpp" in stale.note
    # one hop lists no call of `DB::B::run`, and a fresh file holds none the index lacks
    for repo, depth in ((_CalleeRepo(stale={"src/B.cpp"}), 1), (_CalleeRepo(stale=set()), 2)):
        out = await _callees(intel, repo, depth)
        assert (out.epistemic, out.causes) == ("exact", [])


async def test_a_walk_checks_only_the_symbols_it_expanded(intel) -> None:
    # depth two lists the calls of `DB::B::run`, not those of `DB::C::go`; depth three does
    shallow = await _callees(intel, _CalleeRepo(stale={"src/C.cpp"}, chain=True), depth=2)
    assert [e.to_symbol for e in shallow.edges] == ["DB::B::run", "DB::C::go"]
    assert (shallow.epistemic, shallow.causes) == ("exact", [])
    deep = await _callees(intel, _CalleeRepo(stale={"src/C.cpp"}, chain=True), depth=3)
    assert (deep.epistemic, deep.causes) == ("lower_bound", ["scip_stale_files"])
    assert "src/C.cpp" in deep.note


@pytest.mark.parametrize(
    "rows",
    [
        # the compiler's row, and the parser's in the file it moved to, above that line
        [("src/B.cpp", "scip", 30, 30), ("src/Moved.cpp", "treesitter", 1, 5)],
        # the parser's declaration in a header, listed first, and its definition
        [("src/B.h", "treesitter", 3, 3), ("src/B.cpp", "treesitter", 10, 20)],
    ],
)
async def test_a_symbol_defined_in_two_files_is_checked_in_both(intel, rows) -> None:
    """One row per symbol keeps the fresh file's; the stale `src/B.cpp` is the file whose
    calls the compiler tier may not have seen."""
    stale = {"src/B.cpp", "src/Moved.cpp"}
    repo = _CalleeRepo(stale=stale, covered=frozenset({"src/A.cpp", "src/B.cpp"}))
    repo.defs[1:2] = [
        {**_sym("DB::B::run", "sB", path, tier=tier), "start_line": start, "end_line": end}
        for path, tier, start, end in rows
    ]
    out = await _callees(intel, repo, depth=2)
    assert (out.epistemic, out.causes) == ("lower_bound", ["scip_stale_files"])
    assert "src/B.cpp" in out.note and "src/Moved.cpp" not in out.note


async def test_a_stale_parser_row_counts_unless_a_read_finds_no_compiler_tier_there(
    intel,
) -> None:
    """A parser row proves no compiler coverage: the file counts when the coverage read
    finds the tier there (its line moved since the run) or fails, and not when the read
    says only the parser tier indexes it."""
    from server.observability import degradations

    parser = {"stale": {"src/B.cpp"}, "callee_tier": "treesitter"}
    moved = await _callees(intel, _CalleeRepo(**parser), depth=2)
    assert (moved.epistemic, moved.causes) == ("lower_bound", ["scip_stale_files"])
    only = await _callees(intel, _CalleeRepo(**parser, covered=frozenset({"src/A.cpp"})), 2)
    assert "scip_stale_files" not in only.causes

    repo = _CalleeRepo(**parser, covered=frozenset({"src/A.cpp"}))

    async def boom(org, ns, paths):
        raise RuntimeError("clickhouse down")

    repo.scip_covered_paths = boom  # type: ignore[method-assign]
    degradations.begin()
    unread = await _callees(intel, repo, depth=2)
    assert (unread.epistemic, unread.causes) == ("lower_bound", ["scip_stale_files"])
    assert "code_index: compiler_coverage_unread (RuntimeError)" in degradations.current()


async def test_a_failed_read_of_the_expanded_symbols_files_never_claims_exact(intel) -> None:
    from server.observability import degradations

    repo = _CalleeRepo(stale=set())

    async def boom(org, ns, ids, **_kw):
        raise RuntimeError("clickhouse down")

    repo.symbol_spans_by_ids = boom  # type: ignore[method-assign]
    degradations.begin()
    out = await _callees(intel, repo, depth=2)
    assert (out.epistemic, out.causes) == ("lower_bound", ["scip_stale_files"])
    assert out.note.endswith("the files of the symbols the walk expanded could not be read")
    assert "code_index: compiler_freshness_unread (RuntimeError)" in degradations.current()


async def test_test_gate_carries_envelope(intel) -> None:
    from server.code.api.models_testing import CodeTestGateInput

    repo = _Repo(misses={"insert": {"unresolved": 1, "ambiguous": 0}})
    with patch.object(gate, "CodeRepo", return_value=repo):
        out = await gate.handle_code_test_gate(
            CodeTestGateInput(org="o", namespace="n", files=["src/A.cpp"])
        )
    # the graph's own cause, then the gate's: no coverage run measured the touched function
    assert out.epistemic == "lower_bound"
    assert out.causes == ["unresolved_calls", "no_coverage"]
    assert out.by_hop_counts == {1: 2, 2: 3}


def test_input_bounds() -> None:
    from pydantic import ValidationError

    from server.code.api.models_symbol import CodeImpactInput

    with pytest.raises(ValidationError):
        CodeImpactInput(name="x", per_hop_limit=501)
    with pytest.raises(ValidationError):
        CodeImpactInput(name="x", offset=-1)


async def test_stale_paths_are_every_asked_path_the_read_does_not_prove_fresh() -> None:
    # a file the fast tier deleted (memory_search.py after its package split) or holds
    # no row for is as stale as one it rewrote: the read returns only the fresh paths
    from server.code.store.index import CodeRepo

    class _Ch:
        def __init__(self) -> None:
            self.params: dict[str, Any] = {}

        async def query_all(self, sql, params=None):
            self.params = dict(params or {})
            assert "tombstoned_at IS NULL" in sql and "created_at <=" in sql
            return [{"path": "src/fresh.py"}]

    ch = _Ch()
    stale = await CodeRepo(ch).scip_stale_paths(  # type: ignore[arg-type]
        "o", "n", ["src/fresh.py", "src/deleted.py", "src/fresh.py", "src/newer.cpp"]
    )
    assert stale == {"src/deleted.py", "src/newer.cpp"}
    assert ch.params["paths"] == ["src/fresh.py", "src/deleted.py", "src/newer.cpp"]
    assert await CodeRepo(ch).scip_stale_paths("o", "n", []) == set()  # type: ignore[arg-type]


async def test_callees_count_the_seeds_own_declined_sites(intel) -> None:
    """A call inside the seed the resolver declined is a callee the walk cannot list: the
    answer is a lower bound with the count, not `exact`."""
    from server.code.api.models_symbol import CodeCallersInput

    class _WithOutgoingMiss(_Repo):
        async def live_call_misses_for_paths(self, org, ns, paths):
            return {
                "src/A.cpp": [
                    {"line": 5, "disposition": "unresolved", "from_symbol_id": "sA"},
                    {"line": 6, "disposition": "ambiguous", "from_symbol_id": "sA"},
                    {"line": 500, "disposition": "unresolved", "from_symbol_id": "other"},
                ]
            }

    with patch.object(intel, "CodeRepo", return_value=_WithOutgoingMiss()):
        out = await intel.handle_code_callees(
            CodeCallersInput(org="o", namespace="n", name="DB::A::insert", include_ambiguous=False)
        )
    assert (out.unresolved_calls, out.ambiguous_calls) == (1, 1)
    assert out.epistemic == "lower_bound"
    assert out.causes[:2] == ["unresolved_calls", "ambiguous_calls"]
