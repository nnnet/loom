"""Kotlin fast-tier parsing: types, functions and bodied properties as symbols under
file-scoped names, call and supertype sites bound by `lane_units`, imports resolved to Kotlin,
Java and Scala files, and chunks cut on the function spans."""

from __future__ import annotations

import asyncio
from typing import Any

import pytest

pytest.importorskip("tree_sitter_kotlin")

from server.code.app.index.ingest_chunks import _chunks_for
from server.code.app.index.ingest_edges import _lane_site_edges
from server.code.app.index.ingest_parse import parse_for_ingest
from server.code.app.index.ingest_resolve import _LIVE_PATHS_CACHE, _resolve_lane_includes
from server.code.domain.extract import bounded_parse, lang_kotlin
from server.code.domain.extract.edges_treesitter import Edge, extract_edges_and_misses
from server.code.domain.extract.lane_units import bind_lane_sites
from server.code.domain.extract.lang_detect import detect_by_extension
from server.code.domain.extract.lang_kotlin import (
    parse_kotlin,
    reference_sites,
    resolve_imports,
    wanted_paths,
)
from server.code.domain.extract.lang_text import text_lang_for_path
from server.code.domain.extract.name_scope import gate_name_table, qualified_name_class
from server.code.domain.extract.treesitter import ParsedFile

ROOT = "app/src/main/kotlin"
ITEM = b"""package com.acme.inventory

import com.acme.inventory.model.Sku
import com.acme.inventory.legacy.Ledger
import kotlinx.coroutines.flow.Flow

/** A line of stock. */
data class Item(val sku: Sku, val count: Int) : Base(), Countable by counter {
    val label: String
        get() = "$sku x$count"

    var note: String = ""

    constructor(sku: Sku) : this(sku, 0)
    constructor(line: String) : this(Sku(line)) {
        log(this)
    }

    // Adds to the count.
    fun restock(by: Int): Item {
        val next = Item(sku, count + by)
        log(next)
        return next
    }

    private fun log(item: Item) {
        this.toString()
        item.toString()
    }

    companion object {
        fun of(line: String): Item = Item(Sku(line))
    }
}

sealed class Shelf
enum class Level { LOW, HIGH }
interface Countable {
    fun count(): Int
}
fun interface Listener {
    fun onChange(item: Item)
}
object Registry {
    fun register(item: Item) {}
}
annotation class Audited
typealias Items = List<Item>

fun String.slug(): String = lowercase()
fun <T> List<T>.second(): T = this[1]
"""


# tree-sitter-kotlin leaves the lines after the first class unread
DROPPED_TAIL = (
    b"class A { companion object { fun of() = A() } }\n"
    b"object R { fun r() {} }\n"
    b"class Q\n"
    b"fun z() { r() }\n"
)


def _parse(path: str, source: bytes) -> ParsedFile:
    pf, err = parse_for_ingest(path, source)
    assert err == "" and pf is not None
    return pf


def _qn(name: str, path: str = f"{ROOT}/com/acme/inventory/Item.kt") -> str:
    return f"{path.removesuffix('.kt').replace('/', '.')}::{name}"


def _table(*files: ParsedFile) -> dict[str, list[tuple[str, str, str]]]:
    table: dict[str, list[tuple[str, str, str]]] = {}
    for pf in files:
        for s in pf.symbols:
            table.setdefault(s.name, []).append((s.id, s.qualified_name, s.kind))
    return table


def _edges(pf: ParsedFile, *others: ParsedFile) -> list[Edge]:
    table = gate_name_table(_table(pf, *others), pf.lang)
    return bind_lane_sites(pf, lang_kotlin, reference_sites(pf), table)


def _calls(edges: list[Edge]) -> set[tuple[str, str, str, float]]:
    return {(e.edge_kind, e.from_qualified_name, e.to_qualified_name, e.confidence) for e in edges}


class _Repo:
    """The reads the ingest makes of the index for a Kotlin file, over a fixed namespace."""

    def __init__(self, paths: set[str], table: dict[str, list[tuple[str, str, str]]]) -> None:
        self.paths, self.table = paths, table
        self.asked: list[str] = []

    async def live_paths_present(self, org: str, ns: str, paths: list[str]) -> list[str]:
        return [p for p in paths if p in self.paths]

    async def name_candidates(
        self, org: str, ns: str, names: list[str]
    ) -> dict[str, list[tuple[str, str, str]]]:
        self.asked.extend(names)
        return {n: self.table[n] for n in names if n in self.table}


def test_detects_kt_and_kts_as_kotlin() -> None:
    for path in ("a/B.kt", "a/B.KT", "build.gradle.kts", "scripts/release.main.kts"):
        assert detect_by_extension(path) == "kotlin", path
        assert text_lang_for_path(path, b"fun a() {}\n") == "", path
    pf = _parse(f"{ROOT}/com/acme/inventory/Item.kt", ITEM)
    assert pf.lang == "kotlin" and pf.tree is not None
    # a dotted scope: the name gate reads the symbols as a script language's
    assert {qualified_name_class(s.qualified_name) for s in pf.symbols} == {"script"}
    root = parse_kotlin("Main.kt", b"fun main() {}\n").symbols
    assert [s.qualified_name for s in root] == ["root.Main::main"]


def test_class_kinds_and_signatures() -> None:
    types = {
        (s.name, s.kind, s.signature)
        for s in _parse(f"{ROOT}/com/acme/inventory/Item.kt", ITEM).symbols
        if s.kind != "function"
    }
    assert types == {
        ("Item", "class", "data class Item"),
        ("Shelf", "class", "sealed class Shelf"),
        ("Level", "enum", "enum class Level"),
        ("Countable", "interface", "interface Countable"),
        ("Listener", "interface", "fun interface Listener"),
        ("Registry", "class", "object Registry"),
        ("Audited", "class", "annotation class Audited"),
        ("Items", "type", "typealias Items"),
    }


def test_members_companion_constructor_and_extensions() -> None:
    pf = _parse(f"{ROOT}/com/acme/inventory/Item.kt", ITEM)
    functions = [
        (s.qualified_name.split("::", 1)[1], s.signature, s.has_body)
        for s in pf.symbols
        if s.kind == "function"
    ]
    assert functions == [
        ("Item::label", "property", True),  # a getter body; `note` with no accessor is none
        ("Item::Item", "(sku: Sku)", False),  # a secondary constructor, named after its class
        ("Item::Item", "(line: String)", True),
        ("Item::restock", "(by: Int)", True),
        ("Item::log", "(item: Item)", True),
        ("Item::of", "(line: String)", True),  # a companion's member is its class's
        ("Countable::count", "()", False),
        ("Listener::onChange", "(item: Item)", False),
        ("Registry::register", "(item: Item)", True),
        ("String::slug", "()", True),  # an extension under its receiver's name
        ("List::second", "<T>()", True),
    ]
    # a constructor's body reads in the constructor
    ctor = next(i for i, s in enumerate(pf.symbols) if s.signature == "(line: String)")
    assert (16, "log", "bare", ctor) in reference_sites(pf)


def test_a_setter_body_makes_a_property_a_symbol() -> None:
    source = (
        b"class P {\n"
        b"    var n: Int = 0\n"
        b"        set(v) { field = v }\n"
        b"    var m: Int = 0\n"
        b"        private set\n"
        b"}\n"
    )
    assert [
        (s.qualified_name, s.kind, s.signature) for s in parse_kotlin("src/P.kt", source).symbols
    ] == [
        ("src.P::P", "class", "class P"),
        ("src.P::P::n", "function", "property"),  # `m`'s setter has no body: no symbol
    ]


def test_doc_comment_return_type_and_span() -> None:
    pf = _parse(f"{ROOT}/com/acme/inventory/Item.kt", ITEM)
    by_name = {s.qualified_name.split("::", 1)[1]: s for s in pf.symbols}
    assert by_name["Item"].doc_comment == "/** A line of stock. */"
    assert (by_name["Item::restock"].doc_comment, by_name["Item::restock"].return_type) == (
        "// Adds to the count.",
        "Item",
    )
    assert by_name["Item::label"].return_type == "String"
    assert by_name["List::second"].return_type == "T"
    (alias,) = parse_kotlin(
        "src/Shelf.kt", b"/** Items on a shelf. */\ntypealias Items = List<Int>\n"
    ).symbols
    assert (alias.kind, alias.doc_comment) == ("type", "/** Items on a shelf. */")
    annotated = b'class C {\n    @Test\n    @Tag("x")\n    fun go() {}\n}\n'
    go = next(s for s in parse_kotlin("C.kt", annotated).symbols if s.name == "go")
    assert (go.start_line, go.end_line) == (2, 4)


def test_one_line_interface_error_tree_still_yields_its_members() -> None:
    pf = parse_kotlin("src/X.kt", b"interface X { fun a() }\n")
    assert pf.tree.root_node.has_error
    assert [(s.qualified_name, s.kind, s.has_body) for s in pf.symbols] == [
        ("src.X::X", "interface", True),
        ("src.X::X::a", "function", False),
    ]


def test_lines_after_one_line_bodies_the_grammar_drops_are_read() -> None:
    # tree-sitter-kotlin ends this file in an ERROR that holds none of the lines after the
    # first class; the lane reads them from a second parse of the same bytes
    pf = parse_kotlin("src/A.kt", DROPPED_TAIL)
    assert pf.source == DROPPED_TAIL
    assert [(s.name, s.start_line) for s in pf.symbols] == [
        ("A", 1),
        ("of", 1),
        ("R", 2),
        ("r", 2),
        ("Q", 3),
        ("z", 4),
    ]
    assert ("calls", "src.A::z", "src.A::R::r", 1.0) in _calls(_edges(pf))
    # a file the second parse cannot read to the end either keeps what the first read
    template = b'class A { fun s() = "${ x }" }\nobject R { fun r() {} }\nclass Q\n'
    assert [s.qualified_name for s in parse_kotlin("src/T.kt", template).symbols] == ["src.T::s"]


def test_a_second_parse_past_its_limits_keeps_the_first_tree(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    parse = bounded_parse.parse
    sources: list[bytes] = []

    def first_only(parser: Any, source: bytes) -> Any:
        sources.append(source)
        if len(sources) == 2:
            raise bounded_parse.ParseTimeout("parse stopped")
        return parse(parser, source)

    monkeypatch.setattr(bounded_parse, "parse", first_only)
    pf = parse_kotlin("src/A.kt", DROPPED_TAIL)
    assert len(sources) == 2
    # what the first tree reads before its ERROR
    assert [s.qualified_name for s in pf.symbols] == ["src.A::of"]


def test_multi_line_code_after_a_dropped_one_line_body_reads_as_written() -> None:
    # the second parse rewrites only a blank between code and `}` on one line: an indented
    # brace and an empty `{ }` stay, and the multi-line class reads whole
    source = (
        b"class A { companion object { fun of() = A() } }\n"
        b"class B {\n"
        b"    fun save() { }\n"
        b"    fun go() {\n"
        b"        try {\n"
        b"            save()\n"
        b"        } catch (e: Exception) {\n"
        b"        }\n"
        b"    }\n"
        b"}\n"
    )
    pf = parse_kotlin("src/A.kt", source)
    assert [(s.qualified_name, s.start_line, s.end_line) for s in pf.symbols] == [
        ("src.A::A", 1, 1),
        ("src.A::A::of", 1, 1),
        ("src.A::B", 2, 10),
        ("src.A::B::save", 3, 3),
        ("src.A::B::go", 4, 9),
    ]
    assert ("calls", "src.A::B::go", "src.A::B::save", 1.0) in _calls(_edges(pf))


def test_bare_call_binds_in_the_file_at_1() -> None:
    pf = _parse(f"{ROOT}/com/acme/inventory/Item.kt", ITEM)
    assert ("calls", _qn("Item::restock"), _qn("Item::log"), 1.0) in _calls(_edges(pf))


def test_upper_case_call_binds_a_class_or_a_function_named_like_one() -> None:
    pf = _parse(f"{ROOT}/com/acme/inventory/Item.kt", ITEM)
    calls = _calls(_edges(pf))
    # the class, not its secondary constructors, which are named after it
    assert ("calls", _qn("Item::restock"), _qn("Item"), 1.0) in calls
    assert ("calls", _qn("Item::of"), _qn("Item"), 1.0) in calls
    ui = parse_kotlin(
        "ui/Screen.kt",
        b"@Composable\nfun Greeting(name: String) {}\n"
        b'@Composable\nfun Screen() {\n    Greeting("a")\n    Outer.Inner()\n}\n',
    )
    outer = parse_kotlin("ui/Outer.kt", b"class Outer {\n    class Inner\n}\n")
    assert _calls(_edges(ui, outer)) == {
        ("calls", "ui.Screen::Screen", "ui.Screen::Greeting", 1.0),
        ("calls", "ui.Screen::Screen", "ui.Outer::Outer::Inner", 0.6),
    }


def test_constructing_a_java_class_binds_the_class_not_its_constructor() -> None:
    # Java names a constructor after its class, under another qualified name
    ledger = _parse(
        "app/src/main/java/com/acme/legacy/LegacyLedger.java",
        b"package com.acme.legacy;\n\npublic class LegacyLedger {\n"
        b"    public LegacyLedger(Clock clock) {}\n}\n",
    )
    assert {s.kind for s in ledger.symbols if s.name == "LegacyLedger"} == {"class", "function"}
    shop = parse_kotlin(
        f"{ROOT}/com/acme/Shop.kt",
        b"package com.acme\n\nclass Shop {\n    fun open(clock: Clock) = LegacyLedger(clock)\n}\n",
    )
    assert _calls(_edges(shop, ledger)) == {
        (
            "calls",
            _qn("Shop::open", shop.path),
            "app.src.main.java.com.acme.legacy.LegacyLedger::LegacyLedger",
            0.6,
        )
    }


def test_navigation_call_binds_across_files_at_0_6() -> None:
    item = _parse(f"{ROOT}/com/acme/inventory/Item.kt", ITEM)
    store = _parse(
        f"{ROOT}/com/acme/inventory/Store.kt",
        b"package com.acme.inventory\n\nclass Store {\n"
        b"    fun fill(item: Item) = item.restock(1)\n}\n",
    )
    repo = _Repo(set(), _table(item))
    edges = asyncio.run(_lane_site_edges(repo, "o", "n", store))  # type: ignore[arg-type]
    assert [(e.to_qualified_name, e.confidence, e.line) for e in edges] == [
        (_qn("Item::restock"), 0.6, 4)
    ]
    assert repo.asked == ["restock"]


def test_ambiguous_names_bind_nothing() -> None:
    a = parse_kotlin("src/A.kt", b"class A {\n    fun save() {}\n}\n")
    b = parse_kotlin("src/B.kt", b"class B {\n    fun save() {}\n}\n")
    caller = parse_kotlin(
        "src/C.kt", b"class C {\n    fun run(a: A) {\n        a.save()\n    }\n}\n"
    )
    assert _edges(caller, a, b) == []


def test_a_parameter_or_local_called_is_no_site() -> None:
    src = b"""class View {
    fun bind(onClick: () -> Unit, items: List<Int>, handlers: List<() -> Unit>) {
        onClick()
        val format = { n: Int -> n.toString() }
        format(1)
        items.forEach { each -> each.inc() }
        handlers.forEach { handler -> handler() }
        try { render() } catch (failure: Exception) { failure() }
        render()
    }
    fun render() {}
}
"""
    sites = reference_sites(parse_kotlin("src/View.kt", src))
    # `handler()` calls a lambda parameter: no site
    assert [(name, kind) for _line, name, kind, _owner in sites] == [
        ("inc", "call"),
        ("render", "bare"),
        ("render", "bare"),
    ]


def test_a_top_level_property_is_no_local_of_the_functions_after_it() -> None:
    pf = parse_kotlin("src/L.kt", b'val log = 1\nfun log(m: String) {}\nfun start() { log("x") }\n')
    assert reference_sites(pf) == [(3, "log", "bare", 1)]
    assert _calls(_edges(pf)) == {("calls", "src.L::start", "src.L::log", 1.0)}


def test_noise_names_only_on_this_or_super() -> None:
    sites = reference_sites(_parse(f"{ROOT}/com/acme/inventory/Item.kt", ITEM))
    noise = [(line, name) for line, name, _kind, _owner in sites if name == "toString"]
    assert noise == [(27, "toString")]  # `this.toString()`, not `item.toString()`
    src = b"fun f(xs: List<Int>) = xs.map { it }.let { println(it) }\n"
    assert reference_sites(parse_kotlin("src/F.kt", src)) == []


def test_supertypes_inherit_and_set_no_pf_inherits() -> None:
    base = parse_kotlin("src/Base.kt", b"open class Base\n")
    pf = _parse(f"{ROOT}/com/acme/inventory/Item.kt", ITEM)
    assert pf.inherits == []
    inherits = {
        (e.from_qualified_name, e.to_qualified_name, e.confidence)
        for e in _edges(pf, base)
        if e.edge_kind == "inherits"
    }
    assert inherits == {
        (_qn("Item"), "src.Base::Base", 0.6),  # `Base()`, the superclass
        (_qn("Item"), _qn("Countable"), 1.0),  # `Countable by counter`, delegated
    }
    # an object's supertypes too; a companion's are not its class's
    more = parse_kotlin(
        "src/More.kt",
        b"object Default : Base()\n"
        b"class Holder {\n    companion object : Base()\n}\n"
        b"val anon = object : Base() {}\n",
    )
    assert {(e.from_qualified_name, e.to_qualified_name) for e in _edges(more, base)} == {
        ("src.More::Default", "src.Base::Base")
    }


def test_kotlin_binding_is_unchanged() -> None:
    # Kotlin has no `type_origins`: the live path set the Scala lane's F1 reads changes none
    # of its edges
    base = parse_kotlin("src/Base.kt", b"open class Base\n")
    pf = _parse(f"{ROOT}/com/acme/inventory/Item.kt", ITEM)
    table = gate_name_table(_table(pf, base), pf.lang)
    edges = bind_lane_sites(pf, lang_kotlin, reference_sites(pf), table)
    assert ("inherits", _qn("Item"), "src.Base::Base", 0.6) in _calls(edges)
    present = {pf.path}
    assert bind_lane_sites(pf, lang_kotlin, reference_sites(pf), table, present) == edges


def test_imports_are_specifiers_under_the_source_root_and_the_jvm_ones_beside_it() -> None:
    pf = _parse(f"{ROOT}/com/acme/inventory/Item.kt", ITEM)
    assert pf.includes == [
        f"{ROOT}/com/acme/inventory/model/Sku",
        "app/src/main/java/com/acme/inventory/model/Sku",
        "app/src/main/scala/com/acme/inventory/model/Sku",
        f"{ROOT}/com/acme/inventory/legacy/Ledger",
        "app/src/main/java/com/acme/inventory/legacy/Ledger",
        "app/src/main/scala/com/acme/inventory/legacy/Ledger",
    ]  # `kotlinx.*` names a library
    star = parse_kotlin(f"{ROOT}/a/B.kt", b"package a\nimport a.util.*\nimport java.io.File\n")
    assert star.includes == []
    # a file outside its package's directories: the stem is tried under each ancestor
    loose = parse_kotlin(f"{ROOT}/Report.kt", b"package com.acme.report\nimport com.acme.Item\n")
    assert loose.includes == ["?com/acme/Item"]
    # the repository root as the source root
    top = parse_kotlin("com/acme/A.kt", b"package com.acme\nimport com.acme.model.Item\n")
    assert top.includes == ["com/acme/model/Item"]


def test_imports_where_the_directories_leave_out_the_root_package() -> None:
    # Kotlin's layout for a pure Kotlin project: `com.acme.inventory` has no directories
    warehouse = parse_kotlin(
        f"{ROOT}/Warehouse.kt",
        b"package com.acme.inventory\n"
        b"import com.acme.inventory.model.Item\nimport com.acme.billing.Invoice\n",
    )
    assert warehouse.includes == [
        f"{ROOT}/model/Item",
        "app/src/main/java/model/Item",
        "app/src/main/scala/model/Item",
        "?com/acme/inventory/model/Item",
        "?com/acme/billing/Invoice",  # outside the left-out package: the ladder only
    ]
    item = parse_kotlin(
        f"{ROOT}/model/Item.kt",
        b"package com.acme.inventory.model\nimport com.acme.inventory.Warehouse\n",
    )
    assert item.includes == [
        f"{ROOT}/Warehouse",
        "app/src/main/java/Warehouse",
        "app/src/main/scala/Warehouse",
        "?com/acme/inventory/Warehouse",
    ]
    present = {f"{ROOT}/Warehouse.kt", f"{ROOT}/model/Item.kt"}
    assert resolve_imports(warehouse.path, warehouse.includes, present) == [f"{ROOT}/model/Item.kt"]
    assert resolve_imports(item.path, item.includes, present) == [f"{ROOT}/Warehouse.kt"]
    # a class whose file keeps the whole package path, beside a file that does not
    full = {f"{ROOT}/com/acme/inventory/model/Item.kt"}
    assert resolve_imports(warehouse.path, warehouse.includes, full) == [
        f"{ROOT}/com/acme/inventory/model/Item.kt"
    ]


def test_imports_resolve_to_kotlin_java_and_scala_files() -> None:
    from_path = f"{ROOT}/com/acme/inventory/Item.kt"
    present = {
        "app/src/main/scala/com/acme/inventory/model/Sku.scala",
        "app/src/main/java/com/acme/inventory/legacy/Ledger.java",
        f"{ROOT}/com/acme/Outer.kt",
        f"{ROOT}/Report.kt",
        f"{ROOT}/com/acme/Item.kt",
        f"{ROOT}/com/acme/util.kt",
    }
    specs = _parse(from_path, ITEM).includes
    assert resolve_imports(from_path, specs, present) == [
        "app/src/main/scala/com/acme/inventory/model/Sku.scala",  # the Scala root beside it
        "app/src/main/java/com/acme/inventory/legacy/Ledger.java",  # the Java root beside it
    ]
    # `import com.acme.Outer.Inner` names the file of the class before the nested one
    assert resolve_imports(from_path, [f"{ROOT}/com/acme/Outer/Inner"], present) == [
        f"{ROOT}/com/acme/Outer.kt"
    ]
    assert wanted_paths(from_path, [f"{ROOT}/com/acme/Outer/Inner"]) == [
        f"{ROOT}/com/acme/Outer/Inner.kt",
        f"{ROOT}/com/acme/Outer/Inner.java",
        f"{ROOT}/com/acme/Outer/Inner.scala",
        f"{ROOT}/com/acme/Outer.kt",
        f"{ROOT}/com/acme/Outer.java",
        f"{ROOT}/com/acme/Outer.scala",
    ]
    # a lower-case name before the last is a package, never a file: `import com.acme.util.slug`
    # of a top-level function names `slug.kt` only
    assert wanted_paths(from_path, [f"{ROOT}/com/acme/util/slug"]) == [
        f"{ROOT}/com/acme/util/slug.kt",
        f"{ROOT}/com/acme/util/slug.java",
        f"{ROOT}/com/acme/util/slug.scala",
    ]
    assert resolve_imports(from_path, [f"{ROOT}/com/acme/util/slug"], present) == []
    # an unknown root climbs from the file's directory, nearest first
    assert wanted_paths(f"{ROOT}/Report.kt", ["?com/acme/Item"])[:3] == [
        f"{ROOT}/com/acme/Item.kt",
        "app/src/main/com/acme/Item.kt",
        "app/src/com/acme/Item.kt",
    ]
    assert resolve_imports(f"{ROOT}/Report.kt", ["?com/acme/Item"], present) == [
        f"{ROOT}/com/acme/Item.kt"
    ]
    # a file is no include of itself
    assert resolve_imports(f"{ROOT}/com/acme/Item.kt", ["?com/acme/Item"], present) == []


def test_the_ingest_resolves_includes_and_the_stamped_walker_adds_only_them() -> None:
    pf = _parse(f"{ROOT}/com/acme/inventory/Item.kt", ITEM)
    repo: Any = _Repo(
        {
            f"{ROOT}/com/acme/inventory/model/Sku.kt",
            "app/src/main/java/com/acme/inventory/legacy/Ledger.java",
        },
        {},
    )
    asyncio.run(_resolve_lane_includes(repo, "o", "n", pf))
    assert pf.includes == [
        f"{ROOT}/com/acme/inventory/model/Sku.kt",
        "app/src/main/java/com/acme/inventory/legacy/Ledger.java",
    ]
    edges, misses = extract_edges_and_misses(pf, {})
    assert misses == [] and [(e.edge_kind, e.to_qualified_name) for e in edges] == [
        ("includes", f"{ROOT}/com/acme/inventory/model/Sku.kt"),
        ("includes", "app/src/main/java/com/acme/inventory/legacy/Ledger.java"),
    ]


def test_a_java_file_indexed_after_the_live_set_was_read_joins_it() -> None:
    class _LiveRepo:
        async def live_path_set(self, org: str, ns: str) -> set[str]:
            return set()  # a fresh namespace: nothing written yet

    _LIVE_PATHS_CACHE.clear()
    try:
        repo: Any = _LiveRepo()
        first = _parse("app/src/main/kotlin/com/acme/First.kt", b"package com.acme\n")
        asyncio.run(_resolve_lane_includes(repo, "o", "n", first))  # the set is read here
        java = _parse(
            "app/src/main/java/com/acme/legacy/Ledger.java",
            b"package com.acme.legacy;\npublic class Ledger {}\n",
        )
        asyncio.run(_resolve_lane_includes(repo, "o", "n", java))
        pf = _parse(
            f"{ROOT}/com/acme/Item.kt", b"package com.acme\nimport com.acme.legacy.Ledger\n"
        )
        asyncio.run(_resolve_lane_includes(repo, "o", "n", pf))
        assert pf.includes == ["app/src/main/java/com/acme/legacy/Ledger.java"]
    finally:
        _LIVE_PATHS_CACHE.clear()


def test_gradle_script_calls_are_no_edges() -> None:
    src = b"""plugins {
    kotlin("jvm") version "2.0.21"
}

dependencies {
    implementation(project(":core"))
}
"""
    pf = _parse("build.gradle.kts", src)
    assert pf.lang == "kotlin" and pf.symbols == [] and reference_sites(pf) == []
    repo = _Repo(set(), {"project": [("x", "src.Project::project", "function")]})
    assert asyncio.run(_lane_site_edges(repo, "o", "n", pf)) == []  # type: ignore[arg-type]
    assert repo.asked == []
    # a top-level property's initializer calls from no unit either
    top = parse_kotlin("src/Config.kt", b"val config = load()\nfun load(): Int = 1\n")
    assert _edges(top) == []


def test_span_chunks_one_per_function_and_leaf_types() -> None:
    pf = _parse(f"{ROOT}/com/acme/inventory/Item.kt", ITEM)
    chunks, _prefixes, facets = _chunks_for(pf, pf.path, pf.source, 6000)
    assert facets == []
    units = [(c.scope.split("::", 1)[1], c.start_line) for c in chunks if c.kind == "function"]
    assert units == [
        ("Item::label", 9),
        ("Item::Item", 15),  # the constructor with a body; the one without is none
        ("Item::restock", 19),  # its comment line rides it
        ("Item::log", 26),
        ("Item::of", 32),
        # the classes that hold functions are no units; the types after them hold none
        ("Shelf", 36),
        ("Level", 37),
        ("Countable", 38),
        ("Listener", 41),
        ("Registry::register", 45),
        ("Audited", 47),
        ("Items", 48),
        ("String::slug", 50),
        ("List::second", 51),
    ]
    # the header runs to the class's doc comment: the class is no unit to take it
    header = next(c for c in chunks if c.kind == "file_header")
    assert (header.start_line, header.end_line) == (1, 7)
    lines = pf.source.decode().splitlines()
    covered = {i for c in chunks for i in range(c.start_line, c.end_line + 1)}
    assert {i + 1 for i, line in enumerate(lines) if line.strip()} <= covered


def test_truncated_file_does_not_raise() -> None:
    other = parse_kotlin("src/Base.kt", b"open class Base {\n    fun log(x: Any) {}\n}\n")
    for end in range(0, len(ITEM) + 1, 97):
        pf = parse_kotlin(f"{ROOT}/com/acme/inventory/Item.kt", ITEM[:end])
        _edges(pf, other)
        _chunks_for(pf, pf.path, pf.source, 6000)
        resolve_imports(pf.path, pf.includes, set())
