"""Scala fast-tier parsing: types, objects, named givens and functions as symbols under the
JVM's member spelling (`<scope>::Type.member`), call sites bound by `lane_units`, top-level
code calling from the file's own unit, and chunks cut on the function spans."""

from __future__ import annotations

import asyncio
from pathlib import Path

import pytest

pytest.importorskip("tree_sitter_scala")

from server.code.app.index.ingest_chunks import _chunks_for
from server.code.app.index.ingest_edges import _lane_site_edges
from server.code.app.index.ingest_parse import parse_for_ingest
from server.code.domain.extract import lang_scala
from server.code.domain.extract.lang_detect import detect_by_extension
from server.code.domain.extract.lang_scala import parse_scala, reference_sites
from server.code.domain.extract.name_scope import SCRIPT, qualified_name_class
from server.code.domain.extract.treesitter import ParsedFile, file_symbol_id
from tests.unit.lane_walks import NameRepo, edge_rows, lane_edges, name_table

FIXTURE = Path(__file__).parents[1] / "fixtures" / "code_lanes" / "scala" / "billing"
PKG = "src/main/scala/com/acme/billing"
FOLIO = f"{PKG}/Folio.scala"
BILLING = f"{PKG}/Billing.scala"
DAYBOOK = "src/main/java/com/acme/billing/legacy/Daybook.java"
SPEC = "src/test/scala/com/acme/billing/FolioSpec.scala"
REPORT = "scripts/report.sc"


def _fixture(rel: str) -> ParsedFile:
    pf, err = parse_for_ingest(rel, (FIXTURE / rel).read_bytes())
    assert err == "" and pf is not None and not pf.tree.root_node.has_error
    return pf


def _qn(name: str, path: str = FOLIO) -> str:
    return f"{path.rsplit('.', 1)[0].replace('/', '.')}::{name}"


def _rows(pf: ParsedFile) -> list[tuple[str, str, str]]:
    return [(s.kind, s.qualified_name, s.signature) for s in pf.symbols]


def _site_edges(pf: ParsedFile, *others: ParsedFile) -> tuple[set, NameRepo]:
    repo = NameRepo(name_table(pf, *others))
    edges = asyncio.run(_lane_site_edges(repo, "o", "n", pf))  # type: ignore[arg-type]
    return edge_rows(edges), repo


def test_detects_scala_and_sc() -> None:
    assert detect_by_extension("a/B.scala") == detect_by_extension("x.sc") == "scala"
    assert _fixture(FOLIO).lang == _fixture(REPORT).lang == "scala"


def test_kinds_names_and_signatures() -> None:
    folio = _fixture(FOLIO)
    assert _rows(folio) == [
        ("class", _qn("FolioLine"), "case class FolioLine"),
        # a case class and its companion object: one name, two symbols
        ("class", _qn("Folio"), "case class Folio"),
        ("function", _qn("Folio.amountDue"), ""),
        ("function", _qn("Folio.postTo"), "(book: Daybook)"),
        ("class", _qn("Folio"), "object Folio"),
        ("function", _qn("Folio.blank"), "(id: Long)"),
        ("function", _qn("Folio.folioOf"), "(id: Long, lines: FolioLine*)"),
    ]
    assert folio.symbols[0].doc_comment == "/** One line of a folio. */"
    assert folio.symbols[2].return_type == "Long"
    billing = _fixture(BILLING)
    assert _rows(billing) == [
        ("interface", _qn("Chargeable", BILLING), "trait Chargeable"),
        ("function", _qn("Chargeable.amountDue", BILLING), ""),
        ("enum", _qn("FolioState", BILLING), "enum FolioState"),
        ("type", _qn("Pence", BILLING), "opaque type Pence"),
        ("class", _qn("Cashier", BILLING), "class Cashier"),
        # `def this()`, named after its class as Java names a constructor
        ("function", _qn("Cashier.Cashier", BILLING), "()"),
        ("function", _qn("Cashier.chargeFolio", BILLING), "(f: Folio)"),
        ("function", _qn("Cashier.settleFolio", BILLING), "(f: Folio)"),
        # an extension's `def` is a member of the definition around it: here the file
        ("function", _qn("hasNoLines", BILLING), ""),
    ]
    assert [s.has_body for s in billing.symbols[:2]] == [True, False]
    assert (billing.symbols[6].start_line, billing.symbols[6].end_line) == (13, 16)


def test_package_object_members() -> None:
    pf = _fixture(f"{PKG}/package.scala")
    assert _rows(pf) == [
        ("class", _qn("package", f"{PKG}/package.scala"), "package object billing"),
        ("function", _qn("package.toPence", f"{PKG}/package.scala"), "(amount: BigDecimal)"),
    ]


def test_root_script_scope_is_dotted() -> None:
    pf = parse_scala("report.sc", b"def run() = 1\n")
    assert [s.qualified_name for s in pf.symbols] == ["root.report::run"]
    assert qualified_name_class("root.report::run") == SCRIPT


def test_member_call_binds_repo_unique_at_0_6() -> None:
    rows, repo = _site_edges(_fixture(FOLIO), _fixture(DAYBOOK))
    recorded = "src.main.java.com.acme.billing.legacy.Daybook::Daybook.recordEntry"
    assert rows == {("calls", _qn("Folio.postTo"), recorded, 0.6)}
    assert repo.asked == ["recordEntry"]


def test_noise_paramless_and_symbolic_give_no_site() -> None:
    src = b"""class N {
  def f(lines: List[Int], a: Int, b: Int, x: Int, xs: List[Int], n: Int) = {
    lines.map(_ + 1).sum
    a + b
    x :: xs
    1 to n
    x shouldBe 1
    this.map(x)
  }
  def this(s: String) = this()
  def +(o: N): N = o
  def `<*>`(o: N): N = o
  def map(x: Int): Int = x
}
"""
    pf = parse_scala("src/N.scala", src)
    assert reference_sites(pf) == [(8, "map", "call", 1)]
    assert [s.name for s in pf.symbols] == ["N", "f", "N", "map"]


def test_test_framework_words_bind_nothing() -> None:
    src = b"""class FolioSuite extends AnyFunSuite {
  test("blank") { assertEquals(1, 1) }
  beforeEach { reset() }
  forAll { (n: Int) => n > 0 }
}
"""
    pf = parse_scala("src/test/scala/FolioSuite.scala", src)
    table = {
        # an invoke task and a Kotlin test hook, each the one of its name in the repository
        "test": [("py", "tasks::test", "function")],
        "beforeEach": [("kt", "src.test.kotlin.a.BaseTest::BaseTest::beforeEach", "function")],
        "assertEquals": [("kt2", "src.test.kotlin.a.Asserts::assertEquals", "function")],
        "forAll": [("kt3", "src.test.kotlin.a.Props::forAll", "function")],
    }
    repo = NameRepo(table)
    assert asyncio.run(_lane_site_edges(repo, "o", "n", pf)) == []  # type: ignore[arg-type]
    assert repo.asked == ["reset"]
    # the fixture's suite keeps its one call into the code it tests
    rows, _repo = _site_edges(_fixture(SPEC), _fixture(FOLIO))
    assert rows == {("calls", _qn("FolioSpec", SPEC), _qn("Folio.blank"), 0.6)}


def test_scala3_comment_between_indented_definitions() -> None:
    src = b"""object S:
  def first: Int =
    1 + 2

  /** The second. */
  def second: Int = 3
"""
    first, second = parse_scala("src/S.scala", src).symbols[1:]
    # the comment parses inside the first one's indented body
    assert (first.start_line, first.end_line, first.doc_comment) == (2, 3, "")
    assert (second.start_line, second.doc_comment) == (6, "/** The second. */")


def test_backticks_and_dotted_names() -> None:
    src = b"class B {\n  def `type`(): Int = 1\n  def `a.b`(): Int = 2\n}\n"
    assert [s.qualified_name for s in parse_scala("src/B.scala", src).symbols] == [
        "src.B::B",
        "src.B::B.type",
    ]


def test_given_and_extension() -> None:
    src = b"""given folioOrd: Ordering[Folio] with {
  def compare(a: Folio, b: Folio) = 0
}
given Ordering[Int] with {
  def compare(a: Int, b: Int) = 0
}
given ec: ExecutionContext = make()
extension (fmt: Folio => String) def show(f: Folio): String = fmt(f) + label(f)
"""
    pf = parse_scala("src/G.scala", src)
    assert _rows(pf) == [
        ("class", "src.G::folioOrd", "given folioOrd"),
        ("function", "src.G::folioOrd.compare", "(a: Folio, b: Folio)"),
        ("function", "src.G::show", "(f: Folio)"),
    ]
    sites = [(name, kind, owner) for _line, name, kind, owner in reference_sites(pf)]
    # the alias's expression reads from the file; an extension's parameter is a local of
    # its `def`s
    assert sites == [("Ordering", "heritage", 0), ("make", "bare", -1), ("label", "bare", 2)]


def test_top_level_script_calls_bind_from_the_file_unit() -> None:
    report = _fixture(REPORT)
    edges = lane_edges(lang_scala, report, _fixture(FOLIO))
    assert {(e.from_symbol_id, e.from_qualified_name, e.to_qualified_name) for e in edges} == {
        (file_symbol_id(REPORT), REPORT, _qn("Folio.folioOf"))
    }


def test_truncated_and_one_line_bodies() -> None:
    source = (FIXTURE / BILLING).read_bytes()
    cut = source.index(b"    val due")
    pf = parse_scala(BILLING, source[:cut])
    assert pf.tree.root_node.has_error
    # the definitions before the cut; the class it leaves open loses its members' owner,
    # and a `def this` outside every type names nothing
    assert [s.name for s in pf.symbols] == [
        "Chargeable",
        "amountDue",
        "FolioState",
        "Pence",
        "Cashier",
    ]
    for end in range(0, len(source) + 1, 37):
        part = parse_scala(BILLING, source[:end])
        reference_sites(part)
        _chunks_for(part, part.path, part.source, 6000)
    one_line = parse_scala("src/A.scala", b"object A { def f = 1; def g = 2 }\n")
    assert [s.qualified_name for s in one_line.symbols] == ["src.A::A", "src.A::A.f", "src.A::A.g"]


def test_walk_is_iterative_on_deep_nesting() -> None:
    depth = 5000
    body = "{" * depth + "deep()" + "}" * depth
    src = f"class A {{\n  def m() = {body}\n  def after() = 1\n}}\n".encode()
    pf = parse_scala("src/A.scala", src)
    assert [s.qualified_name for s in pf.symbols] == ["src.A::A", "src.A::A.m", "src.A::A.after"]
    assert [(name, pf.symbols[owner].name) for _l, name, _k, owner in reference_sites(pf)] == [
        ("deep", "m")
    ]


def test_chunks() -> None:
    pf = _fixture(BILLING)
    chunks, _prefixes, facets = _chunks_for(pf, pf.path, pf.source, 6000)
    assert facets == []
    units = [(c.scope.split("::", 1)[1], c.start_line) for c in chunks if c.kind == "function"]
    assert units == [
        # a trait of abstract members, an enum and a type alias hold no bodied `def`
        ("Chargeable", 3),
        ("FolioState", 6),
        ("Pence", 9),
        # the class holds functions: it is no unit
        ("Cashier.Cashier", 12),
        ("Cashier.chargeFolio", 13),
        ("Cashier.settleFolio", 17),
        ("hasNoLines", 20),
    ]
    folio = _fixture(FOLIO)
    folio_chunks, _p, _f = _chunks_for(folio, folio.path, folio.source, 6000)
    header = next(c for c in folio_chunks if c.kind == "file_header")
    assert (header.start_line, header.end_line) == (1, 4)
    assert "package com.acme.billing" in header.content and "import " in header.content
    for p, cs in ((pf, chunks), (folio, folio_chunks)):
        lines = p.source.decode().splitlines()
        covered = {i for c in cs for i in range(c.start_line, c.end_line + 1)}
        assert {i + 1 for i, line in enumerate(lines) if line.strip()} <= covered
