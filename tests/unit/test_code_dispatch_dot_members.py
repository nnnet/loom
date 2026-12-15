"""The dispatch readers learn the member spelling Java and Scala write
(`<scope>::Outer.Inner.run`): such a seed's type is the text before its last `.`, read by
qualified name in both tiers, a JVM base method is read under both member spellings, and a
folded member's owner is named in its row's own spelling. Other paths read as before."""

from __future__ import annotations

import asyncio
from typing import Any

import pytest

from server.code.app.symbol import dispatch
from server.code.store.index import CodeRepo
from tests.unit.clickhouse_local import CLICKHOUSE, LocalCH, ddl

JAVA = "src/main/java/com/acme/Impl.java"


class _Repo:
    """The reads the dispatch walk makes, over fixed rows; records what it asked."""

    def __init__(
        self,
        *,
        ids: dict[str, list[str]] | None = None,
        inherits: dict[str, list[tuple[str, str]]] | None = None,
        definitions: list[dict[str, Any]] | None = None,
        by_name: dict[str, list[dict[str, Any]]] | None = None,
    ) -> None:
        self.ids = ids or {}
        self.inherits = inherits or {}
        self.definitions = definitions or []
        self.by_name = by_name or {}
        self.calls: list[tuple[str, Any]] = []

    async def symbol_ids_for_names(
        self, org: str, ns: str, names: list[str]
    ) -> dict[str, list[str]]:
        self.calls.append(("symbol_ids_for_names", list(names)))
        return {n: self.ids[n] for n in names if n in self.ids}

    async def symbols_by_name(self, org: str, ns: str, name: str, *, limit: int = 50) -> list[Any]:
        self.calls.append(("symbols_by_name", name))
        return self.by_name.get(name, [])[:limit]

    async def parser_definitions(
        self,
        org: str,
        ns: str,
        *,
        names: list[str] | None = None,
        qualified_names: list[str] | None = None,
    ) -> list[dict[str, Any]]:
        self.calls.append(("parser_definitions", list(qualified_names or ())))
        want = set(qualified_names or ())
        return [r for r in self.definitions if r["qualified_name"] in want]

    async def edges_for_symbols(
        self,
        org: str,
        ns: str,
        ids: list[str],
        *,
        direction: str,
        edge_kinds: list[str] | None = None,
        limit: int = 200,
    ) -> list[dict[str, Any]]:
        if edge_kinds != ["inherits"]:
            return []
        return [
            {"to_qualified_name": qn, "to_symbol_id": sid}
            for i in ids
            for qn, sid in self.inherits.get(i, [])
        ]

    async def members_of(
        self, org: str, ns: str, qualified_names: list[str], limit: int = 64
    ) -> list[dict[str, Any]]:
        return [
            {"symbol_id": f"id:{q}.run", "qualified_name": f"{q}.run", "path": JAVA}
            for q in qualified_names
        ]


@pytest.fixture(autouse=True)
def _no_compiler_overrides(monkeypatch: pytest.MonkeyPatch) -> None:
    async def no(*a: Any, **k: Any) -> bool:
        return False

    monkeypatch.setattr(dispatch, "_namespace_has_override_edges", no)


def _seed(qn: str, path: str, kind: str = "function") -> dict[str, Any]:
    return {"symbol_id": f"id:{qn}", "qualified_name": qn, "kind": kind, "path": path}


def _def(qn: str, path: str, line: int = 3) -> dict[str, Any]:
    return {"symbol_id": f"id:{qn}", "qualified_name": qn, "path": path, "start_line": line}


def test_type_and_member_split() -> None:
    split = dispatch._type_and_member
    assert split("m::Outer.Inner.run", "a/B.java") == ("m::Outer.Inner", "run")
    assert split("m::Impl", "a/Impl.java") is None  # a type, outside every type
    assert split("m::A::b", "a/b.kt") == ("m::A", "b")
    assert split("m::Folio.blank", "a/Folio.scala") == ("m::Folio", "blank")
    assert split("m::helper", "a/B.scala") is None  # a Scala 3 top-level definition
    assert split("root.report::Q.run", "report.sc") == ("root.report::Q", "run")
    # a `.` in another language's member is never Java's spelling
    assert split("pkg.mod::test.table", "pkg/mod.py") == ("pkg.mod", "test.table")
    assert split("helper", "a/b.py") is None


def test_java_override_reaches_the_base_method() -> None:
    base_run = _def("m1::Base.run", "src/main/java/com/acme/Base.java")
    repo = _Repo(
        ids={"m2::Impl": ["ts-impl"]},
        inherits={"ts-impl": [("m1::Base", "ts-base")]},
        definitions=[base_run, _def("m1::Base.other", base_run["path"])],
    )
    out = asyncio.run(dispatch._dispatch_seeds(repo, "o", "n", [_seed("m2::Impl.run", JAVA)]))  # type: ignore[arg-type]
    assert out == [{**base_run, "via": "inherits"}]
    assert ("symbol_ids_for_names", ["m2::Impl"]) in repo.calls
    assert ("parser_definitions", ["m1::Base.run", "m1::Base::run"]) in repo.calls
    assert not [c for c in repo.calls if c[0] == "symbols_by_name"]


def test_the_class_read_follows_both_tiers() -> None:
    base_run = _def("m1::Base.run", "src/main/java/com/acme/Base.java")
    # only the compiler tier's row of the type carries the `inherits` edge
    repo = _Repo(
        ids={"m2::Impl": ["ts-impl", "scip-impl"]},
        inherits={"scip-impl": [("m1::Base", "scip-base")]},
        definitions=[base_run],
    )
    out = asyncio.run(dispatch._dispatch_seeds(repo, "o", "n", [_seed("m2::Impl.run", JAVA)]))  # type: ignore[arg-type]
    assert out == [{**base_run, "via": "inherits"}]


def test_kotlin_override_of_a_java_base() -> None:
    java_run = _def("j::Base.run", "src/main/java/j/Base.java")
    repo = _Repo(
        by_name={
            "k::Impl": [{"symbol_id": "kt-impl", "qualified_name": "k::Impl", "kind": "class"}]
        },
        inherits={"kt-impl": [("j::Base", "ts-base")]},
        definitions=[java_run],
    )
    seed = _seed("k::Impl::run", "src/main/kotlin/k/Impl.kt")
    out = asyncio.run(dispatch._dispatch_seeds(repo, "o", "n", [seed]))  # type: ignore[arg-type]
    assert out == [{**java_run, "via": "inherits"}]
    asked = [c for c in repo.calls if c[0] == "parser_definitions"]
    assert asked == [("parser_definitions", ["j::Base.run", "j::Base::run"])]


def test_scala_override_of_a_java_base() -> None:
    java_run = _def("j::Base.run", "src/main/java/j/Base.java")
    repo = _Repo(
        ids={"s::Impl": ["ts-impl"]},
        inherits={"ts-impl": [("j::Base", "ts-base")]},
        definitions=[java_run],
    )
    seed = _seed("s::Impl.run", "src/main/scala/s/Impl.scala")
    out = asyncio.run(dispatch._dispatch_seeds(repo, "o", "n", [seed]))  # type: ignore[arg-type]
    assert out == [{**java_run, "via": "inherits"}]
    assert ("symbol_ids_for_names", ["s::Impl"]) in repo.calls
    assert ("parser_definitions", ["j::Base.run", "j::Base::run"]) in repo.calls
    assert not [c for c in repo.calls if c[0] == "symbols_by_name"]


def test_non_jvm_seed_reads_as_before() -> None:
    base = {"symbol_id": "py-base-run", "qualified_name": "app.models::Base::run", "path": "a.py"}
    repo = _Repo(
        by_name={
            "app.models::Impl": [
                {"symbol_id": "py-impl", "qualified_name": "app.models::Impl", "kind": "class"}
            ],
            "app.models::Base::run": [base],
        },
        inherits={"py-impl": [("app.models::Base", "py-base")]},
    )
    seed = _seed("app.models::Impl::run", "app/models.py")
    out = asyncio.run(dispatch._dispatch_seeds(repo, "o", "n", [seed]))  # type: ignore[arg-type]
    assert out == [{**base, "via": "inherits"}]
    assert not [c for c in repo.calls if c[0] in ("parser_definitions", "symbol_ids_for_names")]


def test_fold_members_names_the_dot_owner() -> None:
    assert dispatch._member_owner({"qualified_name": "m::A.run", "path": "a/A.java"}) == "m::A"
    assert dispatch._member_owner({"qualified_name": "m::A::run", "path": "a/A.kt"}) == "m::A"
    assert dispatch._member_owner({"qualified_name": "m::A.run", "path": "a/A.scala"}) == "m::A"
    assert dispatch._member_owner({"qualified_name": "r::A.run", "path": "r.sc"}) == "r::A"
    seed = _seed("m::A", "a/A.java", kind="class")
    via, ids, note = asyncio.run(
        dispatch._fold_members(_Repo(), "o", "n", [seed], [seed["symbol_id"]], "")  # type: ignore[arg-type]
    )
    assert via == {"id:m::A.run": "m::A"} and ids == ["id:m::A", "id:m::A.run"]
    assert "1 member(s)" in note


def test_record_folds_and_walks() -> None:
    record = _seed("m::R", JAVA, kind="record")
    via, _, _ = asyncio.run(
        dispatch._fold_members(_Repo(), "o", "n", [record], [record["symbol_id"]], "")  # type: ignore[arg-type]
    )
    assert via == {"id:m::R.run": "m::R"}
    # a record class row enters the hierarchy frontier
    base = {"symbol_id": "b", "qualified_name": "pkg.mod::Base::run", "path": "pkg/mod.py"}
    repo = _Repo(
        by_name={
            "pkg.mod::R": [{"symbol_id": "rec", "qualified_name": "pkg.mod::R", "kind": "record"}],
            "pkg.mod::Base::run": [base],
        },
        inherits={"rec": [("pkg.mod::Base", "base")]},
    )
    out = asyncio.run(
        dispatch._dispatch_seeds(repo, "o", "n", [_seed("pkg.mod::R::run", "pkg/mod.py")])  # type: ignore[arg-type]
    )
    assert out == [{**base, "via": "inherits"}]


# (tier, qualified name, kind, signature) of rows of one `.java` file: its class, the
# Java lane's members, a compiler-tier method and field, and what the SQL the file runs
# writes under the same scope (`CREATE TABLE Analytics.events`, `CREATE FUNCTION
# Analytics.refresh`, `CREATE TABLE Analytics (id …)`)
_ANALYTICS = [
    ("treesitter", "m::Analytics", "class", "class Analytics"),
    ("treesitter", "m::Analytics.run", "function", "(Statement stmt)"),
    ("treesitter", "m::Analytics.Inner", "class", "class Inner"),
    ("treesitter", "m::Analytics.Inner.go", "function", "()"),
    ("scip", "m::Analytics.main", "function", "com/acme/Analytics#main()."),
    ("scip", "m::Analytics.count", "field", "com/acme/Analytics#count."),
    ("treesitter", "m::Analytics.events", "table", "table Analytics.events"),
    ("treesitter", "m::Analytics.events.id", "column", "column Analytics.events.id UInt64"),
    ("treesitter", "m::Analytics.refresh", "function", "function Analytics.refresh"),
    ("treesitter", "m::Analytics.id", "column", "column Analytics.id UInt64"),
]


def _one_file(path: str, rows: list[tuple[str, str, str, str]]) -> LocalCH:
    """A ClickHouse holding the (tier, qualified name, kind, signature) rows of one file."""
    values = ", ".join(
        f"('o', 'ns', '{tier}', '{qn}', 'id:{tier}:{qn}', '{qn.rpartition('.')[2]}', "
        f"'{kind}', '{sig}', '{path}', {line})"
        for line, (tier, qn, kind, sig) in enumerate(rows, start=3)
    )
    return LocalCH(
        ddl("code_symbols"),
        "INSERT INTO loom.code_symbols (org, namespace, tier, qualified_name, symbol_id, name,"
        f" kind, signature, path, start_line) VALUES {values}",
    )


@pytest.mark.skipif(CLICKHOUSE is None, reason="needs the clickhouse binary")
@pytest.mark.asyncio
async def test_a_java_files_sql_is_no_member_of_its_class() -> None:
    """Fails when the `.` arm of `members_of` takes a table, a column or a SQL function the
    file's SQL creates for a member of the same-named class, or drops a Java type or
    method of either tier."""
    ch = _one_file("src/main/java/com/acme/Analytics.java", _ANALYTICS)
    rows = await CodeRepo(ch).members_of("o", "ns", ["m::Analytics"])  # type: ignore[arg-type]
    assert sorted(r["qualified_name"] for r in rows) == [
        "m::Analytics.Inner",
        "m::Analytics.main",
        "m::Analytics.run",
    ]


@pytest.mark.skipif(CLICKHOUSE is None, reason="needs the clickhouse binary")
@pytest.mark.asyncio
async def test_a_scala_method_is_a_member_whatever_its_parameter_lists() -> None:
    """Fails when the `.` arm of `members_of` drops a Scala method whose signature does not
    open with `(`: one with no parameter list, or with type parameters first."""
    ch = _one_file(
        "src/main/scala/com/acme/Folio.scala",
        [
            ("treesitter", "m::Folio", "class", "case class Folio"),
            ("treesitter", "m::Folio.amountDue", "function", ""),
            ("treesitter", "m::Folio.mapLines", "function", "[B](f: FolioLine => B)"),
            ("treesitter", "m::Folio.postTo", "function", "(book: Daybook)"),
            ("treesitter", "m::Folio.Status", "enum", "enum Status"),
        ],
    )
    rows = await CodeRepo(ch).members_of("o", "ns", ["m::Folio"])  # type: ignore[arg-type]
    assert sorted(r["qualified_name"] for r in rows) == [
        "m::Folio.Status",
        "m::Folio.amountDue",
        "m::Folio.mapLines",
        "m::Folio.postTo",
    ]


@pytest.mark.skipif(CLICKHOUSE is None, reason="needs the clickhouse binary")
@pytest.mark.asyncio
async def test_members_of_reads_every_seeds_members_inside_its_key_bounds() -> None:
    """Fails when the key bounds `members_of` adds drop a member of a seed: here one seed is
    a prefix of another, and rows sort just outside each seed's members."""
    java, py = "src/main/java/m/A.java", "m.py"
    rows = [
        ("m::A", "class", "class A", java),
        ("m::A.B", "class", "class B", java),
        ("m::A.B.go", "function", "()", java),
        ("m::A::f", "function", "(self)", py),
        ("m::A;", "class", "class A;", py),
        ("m::9::f", "function", "(self)", py),
        ("x::Z", "class", "class Z", py),
        ("x::Z::g", "function", "(self)", py),
        ("x::Z::g::h", "function", "(self)", py),
    ]
    values = ", ".join(
        f"('o', 'ns', 'treesitter', '{qn}', 'id:{qn}', 'n', '{kind}', '{sig}', '{path}', 1)"
        for qn, kind, sig, path in rows
    )
    ch = LocalCH(
        ddl("code_symbols"),
        "INSERT INTO loom.code_symbols (org, namespace, tier, qualified_name, symbol_id, name,"
        f" kind, signature, path, start_line) VALUES {values}",
    )
    found = await CodeRepo(ch).members_of("o", "ns", ["m::A.B", "m::A"])  # type: ignore[arg-type]
    assert sorted(r["qualified_name"] for r in found) == ["m::A.B", "m::A.B.go", "m::A::f"]
    found = await CodeRepo(ch).members_of("o", "ns", ["x::Z", "m::A.B"])  # type: ignore[arg-type]
    assert sorted(r["qualified_name"] for r in found) == ["m::A.B.go", "x::Z::g"]
