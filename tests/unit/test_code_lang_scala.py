"""Scala fast-tier parsing: types, objects, named givens and functions as symbols under the
JVM's member spelling (`<scope>::Type.member`), call, construction and supertype sites bound
by `lane_units`, a type name bound only to a type in a file it can come from (F1), top-level
code calling from the file's own unit, and chunks cut on the function spans."""

from __future__ import annotations

import asyncio
from pathlib import Path

import pytest

pytest.importorskip("tree_sitter_scala")

from server.code.app.index.ingest_chunks import _chunks_for
from server.code.app.index.ingest_edges import _lane_site_edges
from server.code.app.index.ingest_parse import parse_for_ingest
from server.code.app.index.ingest_resolve import _LIVE_PATHS_CACHE
from server.code.domain.extract import jvm_imports, lang_scala
from server.code.domain.extract.lane_units import bind_lane_sites
from server.code.domain.extract.lang_detect import detect_by_extension
from server.code.domain.extract.lang_scala import import_list, parse_scala, reference_sites
from server.code.domain.extract.name_scope import SCRIPT, gate_name_table, qualified_name_class
from server.code.domain.extract.treesitter import ParsedFile, file_symbol_id
from tests.unit.lane_walks import NameRepo, edge_rows, lane_edges, name_table

FIXTURE = Path(__file__).parents[1] / "fixtures" / "code_lanes" / "scala" / "billing"
PKG = "src/main/scala/com/acme/billing"
FOLIO = f"{PKG}/Folio.scala"
BILLING = f"{PKG}/Billing.scala"
DAYBOOK = "src/main/java/com/acme/billing/legacy/Daybook.java"
SPEC = "src/test/scala/com/acme/billing/FolioSpec.scala"
REPORT = "scripts/report.sc"
USE = f"{PKG}/Use.scala"
# an `IO` of the file's own package, declared in a file of its directory
OWN_IO = ("own-io", "src.main.scala.com.acme.billing.IO::IO", "class")
OWN_IO_FILE = f"{PKG}/IO.scala"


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


def _bound(
    pf: ParsedFile, table: dict[str, list[tuple[str, str, str]]], present: set[str]
) -> set[tuple[str, str, str, float]]:
    """The file's edges over the gated `table`, F1 reading the live path set `present`."""
    gated = gate_name_table(table, pf.lang)
    return edge_rows(bind_lane_sites(pf, lang_scala, reference_sites(pf), gated, present))


def _use(body: str, *, head: str = "") -> ParsedFile:
    """`Use.scala` of the fixture's package, its imports `head` and its code `body`."""
    return parse_scala(USE, f"package com.acme.billing\n{head}\n{body}\n".encode())


class _LiveRepo(NameRepo):
    """`NameRepo` with the namespace's live path set."""

    def __init__(self, table: dict[str, list[tuple[str, str, str]]], live: set[str]) -> None:
        super().__init__(table)
        self.live = live

    async def live_path_set(self, org: str, ns: str) -> list[str]:
        return sorted(self.live)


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


def test_same_file_new_binds_the_class_at_1() -> None:
    folio = _fixture(FOLIO)
    rows = [
        (e.from_qualified_name, e.to_symbol_id, e.confidence, e.line)
        for e in lane_edges(lang_scala, folio)
        if e.to_qualified_name == _qn("Folio")
    ]
    # `Folio(id, Nil)` and `Folio(id, lines.toList)`: the case class, not its companion
    case_class = folio.symbols[1].id
    assert rows == [
        (_qn("Folio.blank"), case_class, 1.0, 13),
        (_qn("Folio.folioOf"), case_class, 1.0, 14),
    ]


def test_member_call_binds_repo_unique_at_0_6() -> None:
    rows, repo = _site_edges(_fixture(FOLIO), _fixture(DAYBOOK))
    recorded = "src.main.java.com.acme.billing.legacy.Daybook::Daybook.recordEntry"
    assert {r for r in rows if r[2] == recorded} == {("calls", _qn("Folio.postTo"), recorded, 0.6)}
    assert "recordEntry" in repo.asked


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


def test_parameters_and_top_level_values_are_no_site() -> None:
    src = b"""class Retry(op: () => Int, val label: String)(implicit ec: Ec) {
  def run(): Int = op() + render()
  def nested(): Int = { def inner() = op(); inner() }
}
val fmt = (x: Int) => x
fmt(1)
List(1).foreach { g => g() }
build()
"""
    # a class parameter is in scope in the class's methods, and a value or a lambda
    # parameter of the top-level code in the code after it
    assert reference_sites(parse_scala("src/R.scala", src)) == [
        (2, "render", "bare", 1),
        (3, "inner", "bare", 2),
        (7, "List", "new", -1),
        (8, "build", "bare", -1),
    ]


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
    assert repo.asked == ["AnyFunSuite", "reset"]
    # the fixture's suite keeps its one call into the code it tests
    rows, _repo = _site_edges(_fixture(SPEC), _fixture(FOLIO))
    assert rows == {("calls", _qn("FolioSpec", SPEC), _qn("Folio.blank"), 0.6)}


def test_heritage_and_f1_implicit_types() -> None:
    folio, billing = _fixture(FOLIO), _fixture(BILLING)
    library_name = ("ser", "src.main.scala.com.acme.billing.Serializable::Serializable", "class")
    table = {**name_table(folio, billing), "Serializable": [library_name]}
    present = {FOLIO, BILLING, f"{PKG}/Serializable.scala"}
    chargeable = ("inherits", _qn("Folio"), _qn("Chargeable", BILLING), 0.6)
    # `extends Chargeable with Serializable`: the own package's trait; `Serializable` is
    # Scala's own, whatever the repository declares
    assert {r for r in _bound(folio, table, present) if r[0] == "inherits"} == {chargeable}
    # the ingest reads the live path set for it
    _LIVE_PATHS_CACHE.clear()
    repo = _LiveRepo(table, present)
    edges = asyncio.run(_lane_site_edges(repo, "o", "scala-heritage", folio))  # type: ignore[arg-type]
    assert chargeable in edge_rows(edges)
    own = parse_scala(
        f"{PKG}/Own.scala",
        b"package com.acme.billing\n\nclass Serializable\nclass Own extends Serializable\n",
    )
    assert _bound(own, table, present) == {
        ("inherits", _qn("Own", f"{PKG}/Own.scala"), _qn("Serializable", f"{PKG}/Own.scala"), 1.0)
    }


def test_f1_a_single_import_binds_nothing_until_s2() -> None:
    item = ("item", "src.main.scala.com.acme.model.Item::Item", "class")
    pf = _use("object Use { val i = Item(1) }", head="import com.acme.model.Item")
    assert _bound(pf, {"Item": [item]}, {"src/main/scala/com/acme/model/Item.scala"}) == set()


def test_f1_a_library_wildcard_shadows_the_package() -> None:
    table = {
        "IO": [OWN_IO],
        "Promise": [("p", "src.main.scala.com.acme.billing.Promise::Promise", "class")],
    }
    present = {OWN_IO_FILE, f"{PKG}/Promise.scala"}
    body = "object Use { val io = IO(1) }"
    assert _bound(_use(body, head="import cats.effect._"), table, present) == set()
    promise = _use("object Use { val p = new Promise[Int] }", head="import scala.concurrent._")
    assert _bound(promise, table, present) == set()
    assert _bound(_use(body), table, present) == {("calls", _qn("Use", USE), OWN_IO[1], 0.6)}


def test_f1_a_repository_wildcard_is_read_through_its_directory() -> None:
    model = ("model", "src.main.scala.com.acme.model.Item::Item", "class")
    other = ("other", "src.main.scala.com.acme.other.Item::Item", "class")
    table = {"Item": [model, other]}
    present = {
        "src/main/scala/com/acme/model/Item.scala",
        "src/main/scala/com/acme/other/Item.scala",
    }
    body = "object Use { val i = Item(1) }"
    assert _bound(_use(body, head="import com.acme.model._"), table, present) == {
        ("calls", _qn("Use", USE), model[1], 0.6)
    }
    # a `given` import brings instances, never a type: the own package alone, which holds
    # no `Item`
    assert _bound(_use(body, head="import com.acme.model.given"), table, present) == set()


def test_f1_another_language_of_the_same_name_binds_nothing() -> None:
    table = {
        "Widget": [
            ("ts", "packages.web.src.Widget::Widget", "class"),
            ("py", "app.models::Widget", "class"),
        ]
    }
    present = {"packages/web/src/Widget.ts", "app/models.py"}
    assert _bound(_use("object Use { val w = new Widget() }"), table, present) == set()


def test_f1_reads_type_sites_only() -> None:
    pf = _use("object Use { def run(x: Int) = IO.delay(x) }", head="import cats.effect.IO")
    # `IO` is the receiver: no site; the method binds by its own name
    assert [(name, kind) for _l, name, kind, _o in reference_sites(pf)] == [("delay", "call")]
    table = {"delay": [("d", "src.main.scala.com.acme.Effects::Effects.delay", "function")]}
    assert _bound(pf, table, set()) == {
        ("calls", _qn("Use.run", USE), "src.main.scala.com.acme.Effects::Effects.delay", 0.6)
    }


def test_f1_local_rooted_wildcard() -> None:
    table = {"Table": [("t", "src.main.scala.com.acme.billing.Table::Table", "class")]}
    pf = _use(
        "class Use(profile: Profile) {\n  import profile.api._\n  val t = Table(1)\n}",
    )
    (record,) = import_list(pf)[1]
    assert (record.name, record.dotted, record.specs) == ("", "profile.api", ())
    assert _bound(pf, table, {f"{PKG}/Table.scala"}) == set()


def test_qualified_types_give_no_site() -> None:
    src = (
        "class A extends cats.Monad[F]\n"
        "class B extends Base[F]\n"
        "object C { val a = new p.Foo(); val b = new Outer.Inner() }\n"
    )
    sites = [(name, kind) for _l, name, kind, _o in reference_sites(_use(src))]
    assert sites == [("Base", "heritage")]


def test_f1_a_repository_object_wildcard_is_foreign_until_s2() -> None:
    item = ("item", "src.main.scala.com.acme.billing.Item::Item", "class")
    present = {f"{PKG}/Item.scala", "src/main/scala/com/acme/syntax.scala"}
    body = "object Use { val i = Item(1) }"
    # `object syntax` of extension methods declares no `Item`: its wildcard is foreign
    assert _bound(_use(body, head="import com.acme.syntax._"), {"Item": [item]}, present) == set()
    assert _bound(_use(body), {"Item": [item]}, present) == {
        ("calls", _qn("Use", USE), item[1], 0.6)
    }


def test_f1_allows_no_file_on_a_tree_with_an_error() -> None:
    table, present = {"IO": [OWN_IO]}, {OWN_IO_FILE}
    # a template directive around the import: recovery leaves no `import_declaration`
    lost = parse_scala(
        USE,
        b"package com.acme.billing\n<#if x>import cats.effect._</#if>\n\n"
        b"object Boot { val io = IO(1) }\n",
    )
    assert lost.tree.root_node.has_error
    assert [r for r in import_list(lost)[1] if not r.name] == []
    assert _bound(lost, table, present) == set()
    clean = b"package com.acme.billing\n\nobject Boot { val io = IO(1) }\n"
    boot = ("calls", _qn("Boot", USE), OWN_IO[1], 0.6)
    assert _bound(parse_scala(USE, clean), table, present) == {boot}
    broken = parse_scala(USE, clean + b"\ndef broken( = \n")
    assert broken.tree.root_node.has_error
    assert _bound(broken, table, present) == set()
    # a type the file declares still binds in the file
    declared = parse_scala(USE, clean + b"case class IO(n: Int)\n\ndef broken( = \n")
    assert declared.tree.root_node.has_error
    assert _bound(declared, table, present) == {("calls", _qn("Boot", USE), _qn("IO", USE), 1.0)}


def test_import_records() -> None:
    pf = parse_scala(
        USE,
        b"""package com.acme
package billing

import com.acme.model.Item, cats.effect._
import a.b.{C, D => E, F as G, H => _, given, *}
import a.b.given
import _root_.p.Q
import $ivy.`cats`
import model.Line
import scala.concurrent._
""",
    )
    packages, records = import_list(pf)
    # the chained clauses put both packages in force
    assert packages == ["com.acme.billing", "com.acme"]
    assert [(r.name, r.dotted, bool(r.specs)) for r in records] == [
        ("Item", "com.acme.model.Item", True),
        ("", "cats.effect", True),
        ("C", "a.b.C", True),
        ("E", "a.b.D", True),
        ("G", "a.b.F", True),
        ("", "a.b", True),
        ("Q", "p.Q", True),
        ("Line", "model.Line", True),
        ("", "scala.concurrent", False),
    ]
    root = "src/main/scala"
    # the path's own specifiers, then the package-relative ones; `_root_` takes none of
    # those
    assert records[7].specs[:4] == (
        f"{root}/model/Line",
        "src/main/java/model/Line",
        "src/main/kotlin/model/Line",
        f"{root}/com/acme/billing/model/Line",
    )
    assert records[6].specs == tuple(jvm_imports.import_specs(USE, "com.acme.billing", "p.Q"))
    assert records[1].specs[0] == f"{root}/cats/effect/*"
    # a file with no package clause reads the empty package
    assert import_list(parse_scala("Use.scala", b"object A\n")) == ([""], [])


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
