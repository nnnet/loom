"""A test is a unit that reaches the symbol. The coverage
claim reads the tests a call chain links to the subject (the links
code.test_gate lists), the test functions named for the subject and the test
file the language's convention ties to the source — on any repository, not
only the ClickHouse trees — and a reaching unit is the positive control where
the ClickHouse probe finds nothing."""

from __future__ import annotations

import pytest

import server.code.app.coverage as h
from server.code.api.models_testing import CodeCoverageClaimInput
from server.code.domain.index import coverage_claim as cc
from server.code.domain.index import test_conventions as tcv

# The scalar code repository these tests model (none is configured by default).
pytestmark = pytest.mark.usefixtures("scalar_code_repo")

ORG, NS = "clickhouse", "code-go-repo"


# ---- conventions ---------------------------------------------------------------


@pytest.mark.parametrize(
    "path",
    [
        "store/store_test.go",
        "pkg/a/b_test.go",
        "tests/unit/test_x.py",
        "server/foo_test.py",
        "tests/conftest.py",
        "test/helpers.py",
        "src/Grid.test.tsx",
        "src/__tests__/Grid.tsx",
        "src/api.spec.ts",
        "cypress/e2e/login.cy.ts",
        "src/test/java/com/x/FooTest.java",
        "core/FooTests.java",
        "core/TestFoo.java",
        "core/FooIT.java",
        "app/src/test/kotlin/FooTest.kt",
        "app/src/test/scala/com/x/Helpers.scala",
        "core/FolioSpec.scala",
        "core/FolioSuite.scala",
        "core/FolioIT.scala",
        "tests/Ledger.Tests/InvoiceTests.cs",
        "src/Billing/InvoiceTest.cs",
        "test/UnitTests/Helpers.cs",
        "Tests/NotesTests/StoreTests.swift",
        "Tests/NotesTests/Helpers.swift",
        "NotesTests/StoreSpec.swift",
        "App/NoteTest.swift",
        "tests/integration.rs",
        "src/lib_test.rs",
        "src/Storages/tests/gtest_foo.cpp",
        "src/a/foo_test.cc",
        "src/a/foo_unittest.cc",
        "spec/models/user_spec.rb",
        "tests/Unit/OrderTest.php",
        "tests/Feature/checkout.php",
        "app/OrderTest.php",
        "test/test_user.rb",
        "tests/cli.bats",
        "tests/queries/0_stateless/02994_x.sql",
        "tests/integration/test_quota/test.py",
    ],
)
def test_is_test_unit_path_positive(path: str) -> None:
    assert tcv.is_test_unit_path(path), path


@pytest.mark.parametrize(
    "path",
    [
        "store/store.go",
        "store/Testing.go",
        "store/testdata/store_test.go",
        "api/v1/foo.pb.go",
        "tests/fixtures/sample_test.go",
        "src/Grid.tsx",
        "src/Core/Settings.cpp",
        "tests/queries/0_stateless/02994_x.reference",
        "src/main/java/com/x/Foo.java",
        "src/main/scala/com/x/Folio.scala",
        "scripts/report.sc",
        "src/Billing/Invoice.cs",
        "src/Contest.cs",
        "tests/Helpers.cs",
        "Sources/Notes/Store.swift",
        "src/lib.rs",
        "app/Models/Order.php",
        "src/Testing.php",
        "README.md",
        "",
    ],
)
def test_is_test_unit_path_negative(path: str) -> None:
    assert not tcv.is_test_unit_path(path), path


def test_test_unit_names_by_language() -> None:
    names = tcv.test_unit_names("Get", "Store")
    assert names[:3] == ["TestGet", "TestStore_Get", "TestStoreGet"]
    assert "BenchmarkGet" in names and "ExampleStore_Get" in names and "FuzzGet" in names
    assert "test_get" in names and "test_store_get" in names
    assert len(names) <= 12
    py = tcv.test_unit_names("parseQuotaKey")
    assert (
        "TestParseQuotaKey" in py and "test_parse_quota_key" in py and "shouldParseQuotaKey" in py
    )
    assert tcv.test_unit_names("") == []
    assert tcv.snake("HTTPServerV2") == "http_server_v2"


def test_sibling_test_paths_by_language() -> None:
    assert tcv.sibling_test_paths("store/store.go") == ["store/store_test.go"]
    py = tcv.sibling_test_paths("src/pkg/mod.py")
    assert "src/pkg/test_mod.py" in py and "tests/pkg/test_mod.py" in py
    ts = tcv.sibling_test_paths("src/components/Grid.tsx")
    assert "src/components/Grid.test.tsx" in ts and "src/components/__tests__/Grid.test.ts" in ts
    assert len(ts) <= 8
    assert tcv.sibling_test_paths("svc/src/main/java/com/x/Foo.java") == [
        "svc/src/test/java/com/x/FooTest.java"
    ]
    assert tcv.sibling_test_paths("svc/src/main/scala/com/x/Foo.scala") == [
        "svc/src/test/scala/com/x/FooSpec.scala",
        "svc/src/test/scala/com/x/FooTest.scala",
        "svc/src/test/scala/com/x/FooSuite.scala",
    ]
    assert "tests/parser.rs" in tcv.sibling_test_paths("src/parser.rs")
    assert "src/Access/tests/gtest_QuotaCache.cpp" in tcv.sibling_test_paths(
        "src/Access/QuotaCache.cpp"
    )
    assert tcv.sibling_test_paths("") == []


@pytest.mark.parametrize(
    "src, stem",
    [
        ("src/flask/app.py", "app"),
        ("src/flask/__init__.py", "flask"),
        ("src/_pytest/_code/__init__.py", "code"),
        ("src/attr/_make.py", "make"),
        ("django/db/models/Query.py", "query"),
        ("pkg/io.py", ""),  # under three characters: inside too many names
        ("__init__.py", ""),
        ("store/store.go", ""),  # the rule is Python's
        ("", ""),
    ],
)
def test_mirror_stem_is_the_name_a_modules_tests_carry(src: str, stem: str) -> None:
    assert tcv.mirror_stem(src) == stem


def test_mirror_test_paths_finds_the_modules_named_after_a_source_module() -> None:
    tests = [
        "tests/test_appctx.py",  # holds the stem, is not named after it
        "tests/test_apps/cliapp/app.py",  # a fixture application with the bare name
        "tests/test_app.py",
        "tests/app_test.py",
        "tests/unit/app_tests.py",
        "tests/test__app.py",
        "tests/app/test_routes.py",  # a directory named after the module
        "tests/app_tests/test_views.py",
        "tests/test_app/helpers.py",
        "tests/application/test_x.py",
        "tests/testapp.py",  # an affix needs its underscore
        "tests/app/data.json",  # not Python
    ]
    found = tcv.mirror_test_paths("src/flask/app.py", tests, limit=None)
    # the files a test affix names after the module, then the directories named after it,
    # then a file with the bare name; by path within each
    assert found == [
        "tests/app_test.py",
        "tests/test__app.py",
        "tests/test_app.py",
        "tests/unit/app_tests.py",
        "tests/app/test_routes.py",
        "tests/app_tests/test_views.py",
        "tests/test_app/helpers.py",
        "tests/test_apps/cliapp/app.py",
    ]
    assert tcv.mirror_test_paths("src/flask/app.py", tests) == found[: tcv.MIRROR_ROWS]
    assert tcv.mirror_test_paths("src/flask/app.py", ["src/flask/app.py"]) == []
    assert tcv.mirror_test_paths("src/pkg/io.py", ["tests/test_io.py"]) == []


def test_named_test_path_is_the_one_file_that_carries_the_modules_name() -> None:
    tests = [
        "tests/migrations/test_state.py",
        "tests/model_regress/test_state.py",
        "tests/state/test_views.py",  # a directory named after the module names no file
        "tests/support/state.py",  # nor does the bare name
    ]
    # of two files with the name, the one that shares more directories with the module
    assert tcv.named_test_path("django/db/migrations/state.py", tests) == (
        "tests/migrations/test_state.py"
    )
    # neither shares more with this module: the name alone does not say which tests it
    assert tcv.named_test_path("django/contrib/sessions/state.py", tests) == ""
    assert tcv.named_test_path("src/_pytest/capture.py", ["testing/test_capture.py"]) == (
        "testing/test_capture.py"
    )
    assert tcv.named_test_path("pkg/state.py", tests[2:]) == ""
    # `test_fields.py` is the test of a `fields.py`, not of the package `fields/`
    assert tcv.named_test_path("pkg/fields/__init__.py", ["tests/test_fields.py"]) == ""
    assert tcv.named_test_path("pkg/io.py", ["tests/test_io.py"]) == ""


def test_a_module_named_like_a_test_keeps_its_name() -> None:
    # one affix is read: `test_unittest` carries `unittest`, not `unit`
    tests = ["testing/test_unittest.py", "testing/test_unit.py", "testing/test_doctest.py"]
    assert tcv.mirror_test_paths("src/_pytest/unittest.py", tests) == ["testing/test_unittest.py"]
    assert tcv.mirror_test_paths("src/_pytest/doctest.py", tests) == ["testing/test_doctest.py"]
    assert tcv.mirror_test_paths("src/pkg/unit.py", tests) == ["testing/test_unit.py"]


def test_mirror_test_paths_prefers_the_file_that_shares_the_modules_directories() -> None:
    tests = [
        "tests/backends/base/test_operations.py",
        "tests/backends/mysql/test_operations.py",
        "tests/migrations/test_operations.py",
    ]
    assert tcv.mirror_test_paths("django/db/backends/mysql/operations.py", tests)[0] == (
        "tests/backends/mysql/test_operations.py"
    )
    # a package is named by its directory
    assert tcv.mirror_test_paths("src/_pytest/logging/__init__.py", ["testing/logging/test_a.py"])


def test_a_directory_that_holds_the_module_names_no_test_after_it() -> None:
    # every test of the package sits under the package's own directory
    inside = ["sklearn/cluster/tests/test_k_means.py", "sklearn/tests/test_base.py"]
    assert tcv.mirror_test_paths("sklearn/__init__.py", inside) == []
    assert (
        tcv.mirror_test_paths("astropy/table/table.py", ["astropy/table/tests/test_row.py"]) == []
    )
    # the same name elsewhere is a directory named after it
    assert tcv.mirror_rule("sklearn/__init__.py", "tests/sklearn/test_base.py") == "directory"
    assert tcv.mirror_rule("astropy/table/table.py", "astropy/table/tests/test_table.py") == "file"
    assert tcv.mirror_rule("src/flask/app.py", "tests/test_apps/cliapp/app.py") == "bare_name"
    assert tcv.mirror_rule("src/flask/app.py", "tests/test_appctx.py") == ""


def test_a_file_under_a_payload_directory_is_named_after_no_module() -> None:
    # data under testdata/ or fixtures/ is no test, whatever its name or its directory's
    tests = [
        "tests/fixtures/test_app.py",
        "tests/testdata/app/test_x.py",
        "tests/app/__fixtures__/app.py",
        "tests/test_app.py",
    ]
    assert tcv.mirror_test_paths("src/flask/app.py", tests) == ["tests/test_app.py"]
    assert tcv.mirror_rule("src/flask/app.py", "tests/fixtures/test_app.py") == ""


# ---- the legs over a stub repository ------------------------------------------

STORE = "store/store.go"
STORE_T = "store/store_test.go"
CACHE = "store/cache.go"


class _Repo:
    """A Go tree: `Store.Get` is called by `TestStore_Get` (a test unit) and
    by `Cache.Load` (not a test), which `TestCache_Load` calls."""

    def __init__(
        self,
        *,
        edges: bool = True,
        names: bool = True,
        sibling: bool = True,
        extra_test_callers: int = 0,
    ) -> None:
        self.edges, self.names, self.sibling = edges, names, sibling
        self.extra = extra_test_callers
        self.calls: list[tuple] = []

    async def grep_files(
        self, org, ns, pattern, *, regex, case_sensitive, path_prefix, limit, scope=None
    ):
        self.calls.append(("grep", pattern, path_prefix))
        return [], 0  # no ClickHouse trees: the control probe finds nothing

    async def symbols_by_name(self, org, ns, name, *, limit=50):
        if name == "store.store::Store::Get":
            return [
                {
                    "symbol_id": "get",
                    "qualified_name": name,
                    "kind": "function",
                    "path": STORE,
                    "name": "Get",
                }
            ]
        return []

    async def functions_for_paths(
        self, org, ns, paths, *, limit=400, kinds=(), with_revision=False
    ):
        self.calls.append(("functions", tuple(paths)))
        row = {
            "symbol_id": "get",
            "qualified_name": "store.store::Store::Get",
            "kind": "function",
            "path": STORE,
            "start_line": 10,
            "end_line": 20,
            "tier": "treesitter",
        }
        # the store's read with revisions carries each row's indexed commit
        return [{**row, "extent_commit": "head"} if with_revision else row]

    async def test_files_calling(self, org, ns, definitions, *, limit):
        return []

    async def coverage_rows_for(self, org, ns, paths, *, limit=2000):
        return [], False

    async def coverage_files_for(self, org, ns, paths):
        return {}

    async def test_map_detail(self, org, ns, paths, *, limit=60):
        return []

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
        self.calls.append(("edges", tuple(ids), direction))
        if not self.edges:
            return []
        if ids == ["get"]:
            rows = [
                {
                    "from_symbol_id": "t-get",
                    "to_symbol_id": "get",
                    "path": STORE_T,
                    "line": 12,
                    "from_qualified_name": "store.store::TestStore_Get",
                    "to_qualified_name": "store.store::Store::Get",
                    "edge_kind": "calls",
                    "confidence": 1.0,
                    "tier": "treesitter",
                },
                {
                    "from_symbol_id": "load",
                    "to_symbol_id": "get",
                    "path": CACHE,
                    "line": 40,
                    "from_qualified_name": "store.store::Cache::Load",
                    "to_qualified_name": "store.store::Store::Get",
                    "edge_kind": "calls",
                    "confidence": 0.9,
                    "tier": "treesitter",
                },
            ]
            for i in range(self.extra):
                rows.append(
                    {
                        "from_symbol_id": f"t{i}",
                        "to_symbol_id": "get",
                        "path": STORE_T,
                        "line": 100 + i,
                        "from_qualified_name": f"store.store::TestGet{i}",
                        "to_qualified_name": "store.store::Store::Get",
                        "edge_kind": "calls",
                        "confidence": 1.0,
                        "tier": "treesitter",
                    }
                )
            return rows
        if "load" in ids:  # the second hop's frontier holds every first-hop caller
            return [
                {
                    "from_symbol_id": "t-load",
                    "to_symbol_id": "load",
                    "path": "store/cache_test.go",
                    "line": 7,
                    "from_qualified_name": "store.store::TestCache_Load",
                    "to_qualified_name": "store.store::Cache::Load",
                    "edge_kind": "calls",
                    "confidence": 1.0,
                    "tier": "treesitter",
                }
            ]
        return []

    async def name_candidates(self, org, ns, names):
        self.calls.append(("names", tuple(names)))
        if self.names and "TestStore_Get" in names:
            return {
                "TestStore_Get": [("t-get", "store.store::TestStore_Get", "function")],
                "TestGet": [("data-get", "store.store::TestGet", "var")],
            }
        return {}

    async def symbols_by_ids(self, org, ns, ids):
        self.calls.append(("by_ids", tuple(ids)))
        return [
            {
                "symbol_id": "t-get",
                "qualified_name": "store.store::TestStore_Get",
                "kind": "function",
                "path": STORE_T,
                "name": "TestStore_Get",
            }
            for i in ids
            if i == "t-get"
        ]

    async def live_paths_present(self, org, ns, paths):
        self.calls.append(("present", tuple(sorted(paths))))
        return {STORE_T} if self.sibling and STORE_T in paths else set()


@pytest.fixture
def plane(monkeypatch):
    h.reset_control_cache()
    monkeypatch.setattr(h, "require_code_intel", lambda: None)
    monkeypatch.setattr(h, "resolve_code_identity", lambda o, n: (ORG, NS))
    monkeypatch.setattr(h, "schedule_code_trace", lambda **kw: None)

    def use(repo):
        monkeypatch.setattr(h, "CodeRepo", lambda: repo)
        return repo

    return use


async def _claim(symbol: str = "store.store::Store::Get", **kw):
    return await h.handle_code_coverage_claim(
        CodeCoverageClaimInput(org=ORG, namespace=NS, symbol=symbol, **kw)
    )


@pytest.mark.asyncio
async def test_a_test_unit_calling_the_symbol_covers_it(plane) -> None:
    repo = plane(_Repo())
    out = await _claim()
    assert out.verdict == cc.COVERED_BY
    assert out.control == {"symbol": "arrayJoin", "ok": True, "via": "unit_tests"}
    row = out.tests[0]
    assert row["test_path"] == STORE_T and row["tier"] == cc.EXACT_SCOPED
    # all three legs agree on the one file; the edge's evidence leads
    assert set(row["methods"]) == {h.METHOD_CALLS_EDGE, h.METHOD_TEST_NAME, h.METHOD_SIBLING}
    assert row["evidence"] == "store.store::TestStore_Get reaches it in 1 hop(s)"
    assert row["confidence"] == 1.0
    # the walk's second hop found the test of the intermediate caller
    hop2 = next(r for r in out.tests if r["test_path"] == "store/cache_test.go")
    assert hop2["methods"] == [h.METHOD_CALLS_EDGE_2] and hop2["tier"] == cc.SHORT_NAME_GREP
    assert hop2["evidence"] == "store.store::TestCache_Load reaches it in 2 hop(s)"
    assert hop2["confidence"] == 0.8
    assert out.epistemic == "exact" and out.strongest_tier == cc.EXACT_SCOPED
    assert out.tests_total == 2
    # the ClickHouse control grep still ran, in every tree
    assert [c for c in repo.calls if c[0] == "grep" and c[1] == "arrayJoin"]


@pytest.mark.asyncio
async def test_the_claim_reads_the_links_the_test_gate_reads(plane) -> None:
    repo = plane(_Repo(extra_test_callers=3))
    out = await _claim()
    assert out.verdict == cc.COVERED_BY
    # the subject is touched as its file's definition row, and both hops are walked
    # however many tests the first found: the same walk as code.test_gate's
    assert ("functions", (STORE,)) in repo.calls
    hops = [c[1] for c in repo.calls if c[0] == "edges"]
    assert hops[0] == ("get",) and "load" in hops[1]
    assert [r["test_path"] for r in out.tests] == [STORE_T, "store/cache_test.go"]


@pytest.mark.asyncio
async def test_a_test_that_only_overrides_the_subject_is_no_evidence_it_runs(plane) -> None:
    repo = plane(_Repo(names=False, sibling=False))

    async def edges(org, ns, ids, *, direction, edge_kinds=None, limit=200, **_):
        if ids != ["get"]:
            return []
        return [
            {
                "from_symbol_id": "t-fake",
                "to_symbol_id": "get",
                "path": STORE_T,
                "line": 30,
                "from_qualified_name": "store.store::fakeStore::Get",
                "to_qualified_name": "store.store::Store::Get",
                "edge_kind": "overrides",
                "confidence": 1.0,
                "tier": "treesitter",
            }
        ]

    repo.edges_for_symbols = edges  # type: ignore[method-assign]
    out = await _claim()
    # code.test_gate lists the file as a test to run; the claim does not call it coverage
    assert out.tests == [] and out.verdict == cc.UNKNOWN


W = "pkg/w.py"
W_T = "tests/test_w.py"
# A Python module: class `Widget` with `__init__` and `render`, and `helper` with a
# nested `inner`.
W_DEFS = [
    {
        "symbol_id": sid,
        "qualified_name": f"pkg.w::{name}",
        "name": name.rsplit("::", 1)[-1],
        "kind": kind,
        "path": W,
        "start_line": start,
        "end_line": end,
        "tier": "treesitter",
    }
    for sid, name, kind, start, end in [
        ("widget", "Widget", "class", 10, 40),
        ("init", "Widget::__init__", "function", 14, 20),
        ("render", "Widget::render", "function", 22, 40),
        ("helper", "helper", "function", 44, 50),
        ("inner", "helper::inner", "function", 46, 48),
    ]
]


class _PyRepo(_Repo):
    """`W_DEFS` and the reverse edges `callers`: target id -> (source id, its qualified
    name, edge kind); a name under `tests.` is in the test file."""

    def __init__(self, callers: dict[str, list[tuple[str, str, str]]]) -> None:
        super().__init__(names=False, sibling=False)
        self.callers = callers

    async def symbols_by_name(self, org, ns, name, *, limit=50):
        return [dict(d) for d in W_DEFS if d["qualified_name"] == name]

    async def functions_for_paths(
        self, org, ns, paths, *, limit=400, kinds=(), with_revision=False
    ):
        # the store's read with revisions carries each row's indexed commit
        return [{**d, "extent_commit": "head"} if with_revision else dict(d) for d in W_DEFS]

    async def test_paths_named(self, org, ns, stems, *, limit=2000):
        return []

    async def edges_for_symbols(self, org, ns, ids, *, direction, **_):
        return [
            {
                "from_symbol_id": frm,
                "to_symbol_id": to,
                "path": W_T if name.startswith("tests.") else W,
                "line": 5,
                "from_qualified_name": name,
                "to_qualified_name": "",
                "edge_kind": kind,
                "confidence": 1.0,
                "tier": "treesitter",
            }
            for to in ids
            for frm, name, kind in self.callers.get(to, [])
        ]


@pytest.mark.asyncio
async def test_a_test_that_builds_the_class_is_exact_evidence_for_its_constructor(plane) -> None:
    plane(_PyRepo({"widget": [("t1", "tests.test_w::test_builds", "calls")]}))
    out = await _claim("pkg.w::Widget::__init__")
    assert out.verdict == cc.COVERED_BY and out.control["via"] == "unit_tests"
    [row] = out.tests
    assert row["methods"] == [h.METHOD_CALLS_EDGE] and row["tier"] == cc.EXACT_SCOPED
    assert row["evidence"] == (
        "tests.test_w::test_builds reaches it in 1 hop(s), by building its class"
    )


@pytest.mark.asyncio
async def test_the_call_chain_leg_reads_the_walk_alone(plane) -> None:
    """The claim takes the call chains of the links code.test_gate reads and none of the
    gate's other reads: no file neighbours and no test file named after the module."""

    class Repo(_PyRepo):
        async def test_files_calling(self, org, ns, definitions, *, limit):
            raise AssertionError("the claim reads no file neighbours")

        async def test_paths_named(self, org, ns, stems, *, limit=2000):
            raise AssertionError("the claim's call-chain leg reads no file names")

    plane(Repo({"render": [("t1", "tests.test_w::test_render", "calls")]}))
    [row] = (await _claim("pkg.w::Widget::render")).tests
    assert row["methods"] == [h.METHOD_CALLS_EDGE] and row["test_path"] == W_T


@pytest.mark.asyncio
async def test_a_caller_of_the_enclosing_function_is_weak_evidence_for_a_nested_one(plane) -> None:
    plane(_PyRepo({"helper": [("t1", "tests.test_w::test_helper", "calls")]}))
    out = await _claim("pkg.w::helper::inner")
    # the test calls `helper`; whether `inner` runs is the branch it takes
    [row] = out.tests
    assert row["methods"] == [h.METHOD_CALLS_EDGE_2] and row["tier"] == cc.SHORT_NAME_GREP
    assert row["confidence"] == 0.8
    assert row["evidence"] == (
        "tests.test_w::test_helper reaches it in 1 hop(s), by calling the function it is nested in"
    )
    assert out.verdict == cc.UNKNOWN and out.control["ok"] is False
    assert out.epistemic == "lower_bound"


@pytest.mark.asyncio
async def test_a_caller_of_an_override_is_no_evidence_and_a_later_chain_of_calls_is(plane) -> None:
    repo = plane(
        _PyRepo(
            {
                "render": [("t-fake", "tests.test_w::Fake::render", "overrides")],
                "t-fake": [("t1", "tests.test_w::test_fake", "calls")],
            }
        )
    )
    # a test class overrides the subject and a test calls the override: that test runs
    # the override
    assert (await _claim("pkg.w::Widget::render")).tests == []
    # a test an override reached first is listed by the chain of calls the next hop finds
    repo.callers = {
        "render": [
            ("t-both", "tests.test_w::Both::render", "overrides"),
            ("page", "pkg.w::page", "calls"),
        ],
        "page": [("t-both", "tests.test_w::Both::render", "calls")],
    }
    [row] = (await _claim("pkg.w::Widget::render")).tests
    assert row["methods"] == [h.METHOD_CALLS_EDGE_2] and row["tier"] == cc.SHORT_NAME_GREP
    assert row["evidence"] == "tests.test_w::Both::render reaches it in 2 hop(s)"


@pytest.mark.asyncio
async def test_a_python_modules_sibling_is_the_test_module_named_after_it() -> None:
    class Repo:
        async def test_paths_named(self, org, ns, stems, *, limit=2000):
            assert stems == ["app"]
            return ["tests/test_app.py", "tests/test_appctx.py", "tests/app/test_views.py"]

        async def live_paths_present(self, org, ns, paths):
            # the conventional places beside the source are still asked for
            assert "src/flask/tests/test_app.py" in paths and "tests/flask/test_app.py" in paths
            return {"src/flask/tests/test_app.py", "tests/test_app.py"} & set(paths)

    rows = await h._sibling_tests(Repo(), ORG, NS, ["src/flask/app.py"])  # type: ignore[arg-type]
    assert [(r["test_path"], r["evidence"]) for r in rows] == [
        ("tests/app/test_views.py", "in a directory named after src/flask/app.py"),
        ("tests/test_app.py", "named after src/flask/app.py"),
        ("src/flask/tests/test_app.py", "sits beside src/flask/app.py"),
    ]
    assert {(r["tier"], r["confidence"]) for r in rows} == {(cc.PATH_CONVENTION, 0.6)}
    assert all(r["methods"] == [h.METHOD_SIBLING] for r in rows)


@pytest.mark.asyncio
async def test_a_test_named_for_the_symbol_is_exact_evidence_without_edges(plane) -> None:
    repo = plane(_Repo(edges=False, sibling=False))
    out = await _claim()
    assert out.verdict == cc.COVERED_BY and out.control["via"] == "unit_tests"
    [row] = out.tests
    assert row["methods"] == [h.METHOD_TEST_NAME] and row["tier"] == cc.EXACT_SCOPED
    assert row["evidence"] == "defines TestStore_Get" and row["confidence"] == 0.9
    # the name read asked the conventional names, function rows only
    names = next(c for c in repo.calls if c[0] == "names")[1]
    assert names[:3] == ("TestGet", "TestStore_Get", "TestStoreGet")
    assert ("by_ids", ("t-get",)) in repo.calls


@pytest.mark.asyncio
async def test_a_sibling_file_alone_is_weak_evidence_and_no_control(plane) -> None:
    plane(_Repo(edges=False, names=False))
    out = await _claim()
    # the sibling leg is path_convention: no control passes on it alone, so
    # the verdict stays unknown (a claim needs a passing positive control)
    assert out.verdict == cc.UNKNOWN
    assert out.control == {"symbol": "arrayJoin", "ok": False}
    [row] = out.tests
    assert row["methods"] == [h.METHOD_SIBLING] and row["tier"] == cc.PATH_CONVENTION
    assert row["evidence"] == f"sits beside {STORE}"


@pytest.mark.asyncio
async def test_a_path_subject_takes_only_the_sibling_leg(plane) -> None:
    repo = plane(_Repo())
    out = await h.handle_code_coverage_claim(
        CodeCoverageClaimInput(org=ORG, namespace=NS, path=STORE)
    )
    assert [r["test_path"] for r in out.tests] == [STORE_T]
    assert out.tests[0]["methods"] == [h.METHOD_SIBLING]
    assert not any(c[0] in ("edges", "names") for c in repo.calls)


def test_merge_keeps_the_strongest_tier_and_claim_tests_order() -> None:
    base = [
        {
            "test_path": "a_test.go",
            "methods": ["grep"],
            "tier": cc.SHORT_NAME_GREP,
            "confidence": 0.8,
            "evidence": "names Get at line 3",
        }
    ]
    extra = [
        {
            "test_path": "a_test.go",
            "methods": [h.METHOD_CALLS_EDGE],
            "tier": cc.EXACT_SCOPED,
            "confidence": 1.0,
            "evidence": "x calls it at line 3",
        },
        {
            "test_path": "b_test.go",
            "methods": [h.METHOD_SIBLING],
            "tier": cc.PATH_CONVENTION,
            "confidence": 0.6,
            "evidence": "sits beside a.go",
        },
    ]
    merged = h.merge_test_rows(base, extra)
    assert [r["test_path"] for r in merged] == ["a_test.go", "b_test.go"]
    assert merged[0]["methods"] == ["grep", h.METHOD_CALLS_EDGE]
    assert merged[0]["tier"] == cc.EXACT_SCOPED and merged[0]["confidence"] == 1.0
    assert merged[0]["evidence"] == "x calls it at line 3"  # the strongest tier's evidence leads
    assert cc.epistemic_of([{"method": h.METHOD_CALLS_EDGE}]) == "exact"
    assert cc.epistemic_of([{"method": h.METHOD_SIBLING}]) == "lower_bound"


def test_merge_keeps_linked_files_in_the_order_the_links_rank_them() -> None:
    def linked(path: str) -> dict:
        return {
            "test_path": path,
            "methods": [h.METHOD_CALLS_EDGE],
            "tier": cc.EXACT_SCOPED,
            "confidence": 1.0,
            "evidence": "t reaches it in 1 hop(s)",
        }

    # equal tier and confidence: the order of arrival, not the path
    merged = h.merge_test_rows([], [linked("tests/z_test.go"), linked("tests/a_test.go")])
    assert [r["test_path"] for r in merged] == ["tests/z_test.go", "tests/a_test.go"]
