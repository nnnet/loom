"""The maven-scheme branch of the delta converter: scip-java's `scip-java maven` and
`semanticdb maven` symbols and the Scala converter's `scip maven` symbols resolve to
qualified names spelled like the fast tier's Java lane (the document's path dotted,
extension dropped, then the type/member chain), signatures are the descriptor chain on
rows and edge endpoints alike (the full symbol string rides in scip_symbol), definitions
keep their own module's scope while a cross-spelling reference falls back to the chain's
first definer, and only chains the index itself defines become edges."""

from __future__ import annotations

import importlib.util
import json
import subprocess
import sys
from pathlib import Path

import pytest

_PATH = Path(__file__).resolve().parents[2] / "scripts/scip_harness/scip_to_delta.py"
_SPEC = importlib.util.spec_from_file_location("scip_jvm_test_converter", _PATH)
assert _SPEC and _SPEC.loader
c = importlib.util.module_from_spec(_SPEC)
sys.modules[_SPEC.name] = c
_SPEC.loader.exec_module(c)

pb = c._ensure_scip_pb2()

_JAVA = "semanticdb maven maven/com.example/demo 1.0 "  # older scip-java releases' scheme
_SCALA = "scip maven com.example:mini 0.1.0 "  # the SemanticDB converter's scheme

# the definitions the prepass found: descriptor chain → (qualified name, kind),
# each scoped by the document that defines it — either producer's spelling of
# a chain resolves to one entry
_DEFS = {
    "example/App#": ("src.main.java.example.App::App", "class"),
    "example/App#main().": ("src.main.java.example.App::App.main", "function"),
    # a constructor is named for its class — the fast tier's Java lane names
    # constructor_declaration by the class, and the tiers fold by qualified name
    "example/App#`<init>`().": ("src.main.java.example.App::App.App", "function"),
    "example/Greeter#greet().": (
        "src.main.java.example.Greeter::Greeter.greet",
        "function",
    ),
    "example/Greeter#prefix.": ("src.main.java.example.Greeter::Greeter.prefix", "field"),
    "example/Greeter#greet(+2).": (
        "src.main.java.example.Greeter::Greeter.greet",
        "function",
    ),
    "example/User#greet().": ("src.main.scala.example.User::User.greet", "function"),
}


@pytest.fixture
def jvm_map():
    # the exact map carries the same entries keyed by a full symbol string
    # for one spelling of each chain
    c._JVM = dict(_DEFS)
    c._JVM_DEFS = {_JAVA + k: v for k, v in _DEFS.items()}
    yield c._JVM
    c._JVM = None
    c._JVM_DEFS = None


@pytest.mark.parametrize(
    ("symbol", "want"),
    [
        (
            _JAVA + "example/App#",
            ("src.main.java.example.App::App", "class", "example/App#"),
        ),
        (
            _JAVA + "example/App#main().",
            ("src.main.java.example.App::App.main", "function", "example/App#main()."),
        ),
        (
            _JAVA + "example/App#`<init>`().",
            (
                "src.main.java.example.App::App.App",
                "function",
                "example/App#`<init>`().",
            ),
        ),
        (
            _JAVA + "example/Greeter#greet().",
            (
                "src.main.java.example.Greeter::Greeter.greet",
                "function",
                "example/Greeter#greet().",
            ),
        ),
        (
            _JAVA + "example/Greeter#greet(+2).",
            (
                "src.main.java.example.Greeter::Greeter.greet",
                "function",
                "example/Greeter#greet(+2).",
            ),
        ),
        (
            _JAVA + "example/Greeter#prefix.",
            (
                "src.main.java.example.Greeter::Greeter.prefix",
                "field",
                "example/Greeter#prefix.",
            ),
        ),
        (
            _SCALA + "example/User#greet().",
            (
                "src.main.scala.example.User::User.greet",
                "function",
                "example/User#greet().",
            ),
        ),
    ],
)
def test_definitions_resolve_to_the_fast_tier_spelling(jvm_map, symbol, want):
    assert c._parse_symbol(symbol) == want


@pytest.mark.parametrize(
    "symbol",
    [
        _JAVA + "example/Greeter#greet().(name)",  # a parameter's own definition
        _JAVA + "example/AttributeMap#[A]",  # a type parameter
        _JAVA + "java/io/PrintStream#println(+8).",  # a JDK target: defined nowhere here
        _JAVA + "java/util/Arrays#",  # same, a type
        "semanticdb maven . . example/",  # an unbound package chain
        "semanticdb maven . . java/util/",  # ditto, from an import
        "local 0",  # scip-java's local spelling
        "local0",  # the Scala converter's
    ],
)
def test_skipworthy_symbols_resolve_to_none(jvm_map, symbol):
    assert c._parse_symbol(symbol) is None


def test_a_maven_symbol_without_a_definition_map_is_none():
    c._JVM = None
    assert c._parse_symbol(_JAVA + "example/App#") is None


def _occ(symbol: str, line: int, start: int, end: int, roles: int):
    o = pb.Occurrence()
    o.symbol = symbol
    o.symbol_roles = roles
    o.range.extend([line, start, end])
    return o


def _document(rel: str, occurrences, symbols=()):
    d = pb.Document()
    d.relative_path = rel
    d.occurrences.extend(occurrences)
    for symbol, kind in symbols:
        si = d.symbols.add()
        si.symbol = symbol
        si.kind = kind
    return d


def _index(*documents) -> bytes:
    index = pb.Index()
    index.documents.extend(documents)
    return index.SerializeToString()


# The Java module the `app` and `greeter` occurrences were read from: the source a
# JVM call edge's fallback bounds the caller's body by.
_JAVA_MOD = str(Path(__file__).resolve().parents[1] / "fixtures/scip_jvm/reactor/java-mod")


def _source(root: Path, rel: str, text: str) -> str:
    """`text` written as `rel` under `root`, the source root a conversion reads."""
    (root / rel).parent.mkdir(parents=True, exist_ok=True)
    (root / rel).write_text(text, encoding="utf-8")
    return str(root)


def _at(text: str, token: str, nth: int = 0) -> list[int]:
    """The SCIP range ([line, start, end], 0-based) of the `nth` `token` in `text`."""
    start = -1
    for _ in range(nth + 1):
        start = text.index(token, start + 1)
    line = text.count("\n", 0, start)
    col = start - (text.rfind("\n", 0, start) + 1)
    return [line, col, col + len(token)]


def _edges(rel: str, occurrences, root: str | None) -> list[dict]:
    """The call edges one JVM document converts to, its source read under `root`."""
    doc = _document(rel, occurrences)
    run = c._prepare(
        _index(doc), pb, source_root=root, exclude_generated=False, path_prefix="", skips=c._Skips()
    )
    return c._convert_document(doc, run)["edges"]


app = [
    _occ(_JAVA + "example/", 0, 8, 15, 0),
    _occ(_JAVA + "example/App#", 4, 13, 16, 1),
    _occ(_JAVA + "example/App#`<init>`().", 4, 13, 16, 1),
    _occ(_JAVA + "example/App#main().", 6, 23, 27, 1),
    _occ(_JAVA + "example/Greeter#", 7, 8, 15, 0),
    _occ(_JAVA + "example/Greeter#greet().", 8, 29, 34, 0),
    _occ("semanticdb maven jdk 17 java/lang/System#", 9, 8, 14, 0),
    _occ("semanticdb maven jdk 17 java/io/PrintStream#println(+8).", 9, 19, 26, 0),
]
greeter = [
    _occ(_JAVA + "example/Greeter#", 5, 13, 20, 1),
    _occ(_JAVA + "example/Greeter#prefix.", 7, 25, 31, 1),
    _occ(_JAVA + "example/Greeter#greet().", 13, 18, 23, 1),
    _occ(_JAVA + "example/Greeter#greet().(name)", 13, 31, 35, 1),
]


_GREETER_TABLE = [(_JAVA + "example/Greeter#", pb.SymbolInformation.Kind.Interface)]


def test_a_maven_index_prepares_as_jvm_and_converts():
    data = _index(
        _document("src/main/java/example/App.java", app),
        _document("src/main/java/example/Greeter.java", greeter, _GREETER_TABLE),
    )
    run = c._prepare(
        data, pb, source_root=_JAVA_MOD, exclude_generated=False, path_prefix="", skips=c._Skips()
    )
    assert run.is_jvm
    # the map is keyed by descriptor chain — either producer's spelling of a
    # symbol lands on one entry
    assert set(c._JVM) == {
        "example/App#",
        "example/App#`<init>`().",
        "example/App#main().",
        "example/Greeter#",
        "example/Greeter#prefix.",
        "example/Greeter#greet().",
    }
    # the indexer's own kind beats the descriptor's shape: an interface is an
    # interface, not the class its `#` suggests
    assert c._JVM["example/Greeter#"] == (
        "src.main.java.example.Greeter::Greeter",
        "interface",
    )

    out = c._convert_document(_document("src/main/java/example/App.java", app), run)
    rows = {s["qualified_name"]: s for s in out["symbols"]}
    assert "src.main.java.example.App::App" in rows
    assert rows["src.main.java.example.App::App"]["kind"] == "class"
    main = rows["src.main.java.example.App::App.main"]
    assert main["kind"] == "function"
    # the signature is the descriptor chain; the full symbol string rides
    # along as scip_symbol
    assert main["signature"] == "example/App#main()."
    assert main["scip_symbol"] == _JAVA + "example/App#main()."
    assert main["name"] == "main"

    # one edge: main calls Greeter#greet(), with both signatures the same
    # chain source the rows carry, so the ids match
    (edge,) = out["edges"]
    assert edge["edge_kind"] == "calls"
    assert edge["from_qualified_name"] == "src.main.java.example.App::App.main"
    assert edge["from_signature"] == "example/App#main()."
    assert edge["to_qualified_name"] == "src.main.java.example.Greeter::Greeter.greet"
    assert edge["to_signature"] == "example/Greeter#greet()."
    assert edge["line"] == 9

    other = c._convert_document(
        _document("src/main/java/example/Greeter.java", greeter, _GREETER_TABLE), run
    )
    rows = {s["qualified_name"]: s for s in other["symbols"]}
    assert set(rows) == {
        "src.main.java.example.Greeter::Greeter",
        "src.main.java.example.Greeter::Greeter.prefix",
        "src.main.java.example.Greeter::Greeter.greet",
    }
    assert rows["src.main.java.example.Greeter::Greeter"]["kind"] == "interface"
    assert rows["src.main.java.example.Greeter::Greeter.prefix"]["kind"] == "field"


def test_the_converter_output_scheme_prepares_as_jvm_too():
    scala = [
        _occ(_SCALA + "example/User#", 2, 6, 10, 1),
        _occ(_SCALA + "example/User#greet().", 3, 6, 11, 1),
        _occ("local0", 4, 4, 8, 1),
    ]
    data = _index(_document("src/main/scala/example/User.scala", scala))
    run = c._prepare(
        data, pb, source_root=None, exclude_generated=False, path_prefix="", skips=c._Skips()
    )
    assert run.is_jvm
    out = c._convert_document(_document("src/main/scala/example/User.scala", scala), run)
    rows = {s["qualified_name"]: s for s in out["symbols"]}
    assert set(rows) == {
        "src.main.scala.example.User::User",
        "src.main.scala.example.User::User.greet",
    }
    assert out["edges"] == []


def test_a_non_maven_index_leaves_no_jvm_map_behind():
    data = _index(
        _document(
            "pkg/app.py",
            [_occ("scip-python python project version `pkg.app`/helper().", 0, 0, 6, 1)],
        )
    )
    run = c._prepare(
        data, pb, source_root=None, exclude_generated=False, path_prefix="", skips=c._Skips()
    )
    assert not run.is_jvm
    assert c._JVM is None


def test_a_prefixed_index_scopes_qualified_names_under_the_module_dir():
    """A module converted with --path-prefix (scip-java runs inside the module
    dir, so its paths are module-relative) carries the prefix in its scope —
    the fast tier spells the file `java-mod/src/...`, and a qname without the
    prefix would never meet the fast tier's row."""
    data = _index(
        _document("src/main/java/example/App.java", app),
        _document("src/main/java/example/Greeter.java", greeter),
    )
    run = c._prepare(
        data,
        pb,
        source_root=_JAVA_MOD,
        exclude_generated=False,
        path_prefix="java-mod",
        skips=c._Skips(),
    )
    assert run.is_jvm
    assert c._JVM["example/App#"] == ("java-mod.src.main.java.example.App::App", "class")
    assert c._JVM["example/Greeter#greet()."] == (
        "java-mod.src.main.java.example.Greeter::Greeter.greet",
        "function",
    )
    out = c._convert_document(_document("src/main/java/example/App.java", app), run)
    (edge,) = out["edges"]
    assert edge["to_qualified_name"] == "java-mod.src.main.java.example.Greeter::Greeter.greet"


def test_a_coordinate_or_version_change_keeps_the_symbol_id():
    """The map is keyed by descriptor chain and the signature IS the chain:
    a pom bump changes the symbol string but not the key or the signature, so
    the rows re-key onto the same ids and the edges survive — an id embedding
    the version would tombstone every unchanged file's row on a bump and drop
    its edges from callers."""
    c._JVM = {"example/App#main().": ("src.main.java.example.App::App.main", "function")}
    c._JVM_DEFS = {}
    try:
        one = c._parse_symbol(_JAVA + "example/App#main().")
        two = c._parse_symbol("semanticdb maven maven/com.example/demo 2.0.0 example/App#main().")
        assert one == two
    finally:
        c._JVM = None
        c._JVM_DEFS = None


def test_a_scala_reference_resolves_a_java_definition_across_spellings(tmp_path: Path):
    """The two JVM producers spell one symbol differently — scip-java
    `semanticdb maven <coordinate> example/Greeter#greet().`, the Scala
    converter `scip maven <coordinate> example/Greeter#greet().` — and a
    Scala reference to a Java definition carries the converter's spelling
    while the definition carries scip-java's. The map resolves by descriptor
    chain, so the edge lands either way."""
    src = "package example\n\nclass User(g: Greeter) {\n  def greet(): String =\n    g.greet()\n}\n"
    root = _source(tmp_path, "src/main/scala/example/User.scala", src)
    scala = [
        _occ(_SCALA + "example/User#greet().", *_at(src, "greet"), 1),
        _occ(_SCALA + "example/Greeter#greet().", *_at(src, "greet", 1), 0),
    ]
    java = [
        _occ(_JAVA + "example/Greeter#greet().", 4, 18, 23, 1),
    ]
    data = _index(
        _document("src/main/scala/example/User.scala", scala),
        _document("src/main/java/example/Greeter.java", java),
    )
    run = c._prepare(
        data, pb, source_root=root, exclude_generated=False, path_prefix="", skips=c._Skips()
    )
    assert run.is_jvm
    out = c._convert_document(_document("src/main/scala/example/User.scala", scala), run)
    (edge,) = out["edges"]
    assert edge["from_qualified_name"] == "src.main.scala.example.User::User.greet"
    assert edge["to_qualified_name"] == "src.main.java.example.Greeter::Greeter.greet"
    assert edge["to_signature"] == "example/Greeter#greet()."


def test_definitions_keep_their_own_module_scope_on_a_chain_collision(tmp_path: Path):
    """Two modules may define the same package/type/member chain (a split
    package, a duplicated name): each definition's row carries its OWN
    document's scope — the exact map resolves the full symbol string — while
    a bare cross-module reference falls back to the chain map's first
    definer, the documented ambiguity."""
    m1 = [
        _occ("semanticdb maven maven/com.example/one 0.1.0 example/App#main().", 3, 6, 11, 1),
    ]
    m2_app = [
        _occ("semanticdb maven maven/com.example/two 0.1.0 example/App#main().", 4, 6, 11, 1),
    ]
    # a caller in module two and its reference to the same chain, spelled
    # with module two's coordinate: the exact map resolves both to module
    # two — the edge lands on module two's own row
    driver = "package example;\n\nclass Driver {\n    void run() {\n        App.main();\n    }\n}\n"
    root = _source(tmp_path, "two/src/main/java/example/Driver.java", driver)
    m2_driver = [
        _occ(
            "semanticdb maven maven/com.example/two 0.1.0 example/Driver#run().",
            *_at(driver, "run"),
            1,
        ),
        _occ(
            "semanticdb maven maven/com.example/two 0.1.0 example/App#main().",
            *_at(driver, "main"),
            0,
        ),
    ]
    data = _index(
        _document("one/src/main/java/example/App.java", m1),
        _document("two/src/main/java/example/App.java", m2_app),
        _document("two/src/main/java/example/Driver.java", m2_driver),
    )
    run = c._prepare(
        data, pb, source_root=root, exclude_generated=False, path_prefix="", skips=c._Skips()
    )
    assert c._JVM["example/App#main()."][0] == "one.src.main.java.example.App::App.main"
    out = c._convert_document(_document("two/src/main/java/example/Driver.java", m2_driver), run)
    rows = {s["qualified_name"]: s for s in out["symbols"]}
    assert (
        rows["two.src.main.java.example.Driver::Driver.run"]["signature"] == "example/Driver#run()."
    )
    (edge,) = out["edges"]  # module two's caller reaches module two's row
    assert edge["from_qualified_name"] == "two.src.main.java.example.Driver::Driver.run"
    assert edge["to_qualified_name"] == "two.src.main.java.example.App::App.main"


# A definition as scip-java 0.14 spells it, in each package form it writes.
_SCIP_JAVA_GREET = "com/acme/Greeter#greet()."
_GREETER = "src/main/java/com/acme/Greeter.java"


def _converted(tmp_path: Path, *documents, root: str = "") -> list[dict]:
    """The delta's file entries for `documents`, converted as the command line converts
    them: the index written, then read back record by record."""
    index = tmp_path / "index.scip"
    index.write_bytes(_index(*documents))
    return c.convert(str(index), None, [], "c" * 40, "", source_root=root, delta_version=3)["files"]


def _greet_rows(tmp_path: Path, symbol: str) -> list[tuple[str, str]]:
    """(qualified name, signature) of each row `symbol`'s definition in `_GREETER` converts to."""
    (entry,) = _converted(tmp_path, _document(_GREETER, [_occ(symbol, 3, 11, 16, 1)]))
    return [(s["qualified_name"], s["signature"]) for s in entry["symbols"]]


def test_scip_java_scheme_names_a_maven_package_symbol(tmp_path: Path):
    """scip-java's own scheme, `scip-java maven maven/<group>/<artifact> <version>`, is a
    JVM index: the name is the fast tier's Java spelling, never the generic chain a
    scheme outside `JVM_SCHEMES` gets (`com::acme::Greeter::greet`)."""
    symbol = "scip-java maven maven/com.acme/lib 1.0 " + _SCIP_JAVA_GREET
    assert _greet_rows(tmp_path, symbol) == [
        ("src.main.java.com.acme.Greeter::Greeter.greet", _SCIP_JAVA_GREET)
    ]


def test_scip_java_unknown_package_symbol(tmp_path: Path):
    """scip-java writes `.` for a package and version it does not know: the name comes
    from the defining document and the descriptor alone."""
    assert _greet_rows(tmp_path, "scip-java maven . . " + _SCIP_JAVA_GREET) == [
        ("src.main.java.com.acme.Greeter::Greeter.greet", _SCIP_JAVA_GREET)
    ]


def test_scip_java_jdk_reference_is_no_edge_target(tmp_path: Path):
    """A reference to the JDK (`scip-java maven jdk 21 …`), which no document of the
    index defines, is no edge target; the call beside it in the same body is one."""
    src = (
        "package com.acme;\n\npublic class Greeter {\n    int greet() {\n"
        '        return helper() + "hi".length();\n    }\n    int helper() { return 0; }\n}\n'
    )
    root = _source(tmp_path, _GREETER, src)
    lib = "scip-java maven maven/com.acme/lib 1.0 "
    jdk = "scip-java maven jdk 21 java/lang/String#length()."
    occs = [
        _occ(lib + _SCIP_JAVA_GREET, *_at(src, "greet"), 1),
        _occ(lib + "com/acme/Greeter#helper().", *_at(src, "helper"), 0),
        _occ(jdk, *_at(src, "length"), 0),
        _occ(lib + "com/acme/Greeter#helper().", *_at(src, "helper", 1), 1),
    ]
    (entry,) = _converted(tmp_path, _document(_GREETER, occs), root=root)
    assert c._parse_symbol(jdk) is None
    assert [(e["from_qualified_name"], e["to_qualified_name"]) for e in entry["edges"]] == [
        (
            "src.main.java.com.acme.Greeter::Greeter.greet",
            "src.main.java.com.acme.Greeter::Greeter.helper",
        )
    ]


def test_scip_java_version_is_not_in_the_identity(tmp_path: Path):
    """A version bump changes the symbol string, not the row: the same name and
    signature, so the same symbol id and the edges into it."""
    one = _greet_rows(tmp_path, "scip-java maven maven/com.acme/lib 1.0 " + _SCIP_JAVA_GREET)
    two = _greet_rows(tmp_path, "scip-java maven maven/com.acme/lib 1.1 " + _SCIP_JAVA_GREET)
    assert one == two == [("src.main.java.com.acme.Greeter::Greeter.greet", _SCIP_JAVA_GREET)]


def _typed(symbol: str, rng: list[int], roles: int, span: list[int] | None = None):
    """An occurrence with typed ranges only, as scip-java writes it: a three-element
    `rng` is a single-line range, a four-element one a multi-line range; `span` is a
    single-line enclosing range."""
    o = pb.Occurrence()
    o.symbol, o.symbol_roles = symbol, roles
    if len(rng) == 3:
        r = o.single_line_range
        r.line, r.start_character, r.end_character = rng
    else:
        m = o.multi_line_range
        m.start_line, m.start_character, m.end_line, m.end_character = rng
    if span is not None:
        e = o.single_line_enclosing_range
        e.line, e.start_character, e.end_character = span
    return o


def test_a_typed_range_is_read_and_a_typed_enclosing_range_is_not(tmp_path: Path):
    """scip-java writes typed ranges only: they give the rows their lines and the
    fallback its columns. Its typed enclosing ranges are not read: each of the two
    one-line methods' spans covers the whole line, so by line alone both calls would
    bind to the last method, where the fallback binds each to the body holding it."""
    rel = "src/main/java/example/A.java"
    src = (
        "package example;\n\nclass A {\n"
        "    void first() { target(); } void second() { other(); }\n"
        "    void target() {}\n    void other() {}\n}\n"
    )
    whole = [3, 4, len(src.splitlines()[3])]
    occs = [
        _typed(_JAVA + "example/A#", [2, 6, 2, 7], 1),
        _typed(_JAVA + "example/A#first().", _at(src, "first"), 1, whole),
        _typed(_JAVA + "example/A#target().", _at(src, "target"), 0),
        _typed(_JAVA + "example/A#second().", _at(src, "second"), 1, whole),
        _typed(_JAVA + "example/A#other().", _at(src, "other"), 0),
        _typed(_JAVA + "example/A#target().", _at(src, "target", 1), 1),
        _typed(_JAVA + "example/A#other().", _at(src, "other", 1), 1),
    ]
    (entry,) = _converted(tmp_path, _document(rel, occs), root=_source(tmp_path, rel, src))
    lines = {s["qualified_name"].rsplit(".", 1)[-1]: s["line_start"] for s in entry["symbols"]}
    assert lines == {"A::A": 3, "first": 4, "second": 4, "target": 5, "other": 6}
    edges = [(e["from_qualified_name"], e["to_qualified_name"]) for e in entry["edges"]]
    assert [(f.rsplit(".", 1)[-1], t.rsplit(".", 1)[-1]) for f, t in edges] == [
        ("first", "target"),
        ("second", "other"),
    ]


def test_the_jvm_batch_carries_version_three():
    """Version 3 keeps JVM batches out of the reach of an apply worker that applies
    versions 1 and 2 only during a rolling upgrade: it refuses the batch instead of
    advancing the C++ watermark on a producer it does not know. Other producers stay
    on version 1, or 2 for a delta that lists skipped files."""
    delta = c.convert("/dev/null", set(), [], "c" * 40, "", delta_version=3)
    assert delta["delta_version"] == 3
    assert c.convert("/dev/null", set(), [], "c" * 40, "")["delta_version"] == 1


@pytest.mark.parametrize(
    ("producer", "version"),
    [
        ("scip-jvm", 3),
        ("scip-java", 3),
        ("jvm", 3),
        ("scip-java 0.10.3", 3),
        ("SCIP-Java@0.10", 3),
        ("scip-javascript", 1),
        ("scip-python", 1),
        ("scip_harness", 1),
    ],
)
def test_a_jvm_producer_s_delta_is_version_three_whoever_converts_it(
    tmp_path: Path, producer: str, version: int
) -> None:
    """The converter run under a JVM producer writes version 3 without any other flag,
    even from an empty index, whose scheme names no tier: at version 1 a server that
    applies versions 1 and 2 only would take a `scip-java` upload as C++ rows and move
    the C++ watermark. The producers it raises are the ones the server applies as the
    JVM tier."""
    from server.code.workers.scip_apply import watermark_key_for

    index, out = tmp_path / "index.scip", tmp_path / "delta.json"
    index.write_bytes(b"")
    argv = [sys.executable, str(_PATH), "--index", str(index), "--commit", "c" * 40]
    argv += ["--producer", producer, "--dry-run", str(out)]
    subprocess.run(argv, check=True, capture_output=True, timeout=60)
    assert json.loads(out.read_text())["delta_version"] == version
    assert (watermark_key_for(producer) == "scip_commit_jvm") == (version == 3)


@pytest.mark.parametrize("indexed_at", [[], ["--indexed-at", "0"], ["--indexed-at", "-5"]])
def test_a_jvm_upload_without_indexed_at_is_refused(tmp_path: Path, indexed_at: list) -> None:
    """The server fails a JVM batch without indexed_at, so the converter refuses to
    upload one: a CI job's `--producer scip-java` run must say when the fast tier
    reached its commit. Offline output (`--dry-run`) needs none."""
    index = tmp_path / "index.scip"
    index.write_bytes(b"")
    argv = [sys.executable, str(_PATH), "--index", str(index), "--commit", "c" * 40]
    argv += ["--producer", "scip-java", "--loom-url", "http://127.0.0.1:9", "--token", "t"]
    done = subprocess.run([*argv, *indexed_at], capture_output=True, text=True, timeout=60)
    assert done.returncode == 2
    assert "--indexed-at required to upload under a JVM producer" in done.stderr


def test_a_field_initializer_between_methods_does_not_emit_a_call_edge():
    """A reference in a field initializer has no enclosing callable. The
    nearest-preceding-definition fallback must not attribute it to the method
    defined above — a JVM call edge is compiler-exact only when the enclosing
    callable is known."""
    occs = [
        _occ(_JAVA + "example/A#before().", 1, 6, 12, 1),
        _occ(_JAVA + "example/A#prefix.", 4, 6, 12, 1),
        _occ(_JAVA + "example/A#target().", 4, 20, 26, 0),
        _occ(_JAVA + "example/A#target().", 8, 6, 12, 1),
    ]
    doc = _document("src/main/java/example/A.java", occs)
    data = _index(doc)
    run = c._prepare(
        data, pb, source_root=None, exclude_generated=False, path_prefix="", skips=c._Skips()
    )
    out = c._convert_document(doc, run)
    assert out["edges"] == []  # no enclosing callable for the initializer call


def test_same_line_methods_attribute_calls_by_column(tmp_path: Path):
    """`class A { void first() { target(); } void zed() {} void target() {} }` puts
    every definition on one line. The fallback must attribute the call to
    `first` (the callable whose body contains it) — by column, not by picking the
    last callable on the line."""
    rel = "src/main/java/example/A.java"
    src = "package example;\n\nclass A { void first() { target(); } void zed() {} void target() {} }\n"
    occs = [
        _occ(_JAVA + "example/A#first().", *_at(src, "first"), 1),
        _occ(_JAVA + "example/A#target().", *_at(src, "target"), 0),  # the call inside first()
        _occ(_JAVA + "example/A#zed().", *_at(src, "zed"), 1),
        _occ(_JAVA + "example/A#target().", *_at(src, "target", 1), 1),
    ]
    (edge,) = _edges(rel, occs, _source(tmp_path, rel, src))
    assert edge["from_qualified_name"].endswith("::A.first")
    assert edge["to_qualified_name"].endswith("::A.target")


def test_a_field_after_a_method_on_its_line_is_a_barrier_by_column(tmp_path: Path):
    """`class P { int size() { return count(); } private final java.util.List<X> xs =
    build(); }` on one line: `count()` is inside `size`, `build()` is in the field's
    initializer. The field defined between `size` and `build()` declines that edge,
    though it sits on `size`'s line."""
    rel = "src/main/java/example/P.java"
    src = (
        "package example;\n\n"
        "class P { int size() { return count(); } private final java.util.List<X> xs = build(); }\n"
        "  int count() { return 0; }\n"
        "  java.util.List<X> build() { return null; }\n"
    )
    occs = [
        _occ(_JAVA + "example/P#", *_at(src, "P"), 1),
        _occ(_JAVA + "example/P#size().", *_at(src, "size"), 1),
        _occ(_JAVA + "example/P#count().", *_at(src, "count"), 0),
        _occ(_JAVA + "example/P#xs.", *_at(src, "xs"), 1),
        _occ(_JAVA + "example/P#build().", *_at(src, "build"), 0),
        _occ(_JAVA + "example/P#count().", *_at(src, "count", 1), 1),
        _occ(_JAVA + "example/P#build().", *_at(src, "build", 1), 1),
    ]
    (edge,) = _edges(rel, occs, _source(tmp_path, rel, src))
    assert edge["from_qualified_name"].endswith("::P.size")
    assert edge["to_qualified_name"].endswith("::P.count")


def test_call_attribution_does_not_depend_on_the_producers_occurrence_order(tmp_path: Path):
    """The SemanticDB format promises no occurrence order, and the Scala converter
    keeps the payload's. A call inside `beta` binds to `beta`, and a call in a field
    initializer after it binds to nothing, however the occurrences are ordered."""
    rel = "src/main/scala/example/A.scala"
    src = (
        "class A {\n"
        "  def alpha(): Unit = ()\n"
        "\n"
        "  def beta(): Unit = {\n"
        "    target()\n"
        "  }\n"
        "\n"
        "  val prefix = target()\n"
        "\n"
        "  def target(): Int = 1\n"
        "}\n"
    )
    root = _source(tmp_path, rel, src)
    occs = [
        _occ(_SCALA + "example/A#alpha().", *_at(src, "alpha"), 1),
        _occ(_SCALA + "example/A#beta().", *_at(src, "beta"), 1),
        _occ(_SCALA + "example/A#target().", *_at(src, "target"), 0),  # inside beta
        _occ(_SCALA + "example/A#prefix.", *_at(src, "prefix"), 1),
        _occ(_SCALA + "example/A#target().", *_at(src, "target", 1), 0),  # the initializer
        _occ(_SCALA + "example/A#target().", *_at(src, "target", 2), 1),
    ]
    for order in (occs, occs[::-1], [occs[i] for i in (4, 0, 5, 2, 3, 1)]):
        (edge,) = _edges(rel, order, root)
        assert edge["from_qualified_name"].endswith("::A.beta")
        assert edge["to_qualified_name"].endswith("::A.target")
        assert edge["line"] == _at(src, "target")[0] + 1  # 1-based


# A statement after a callable that is not in its body: the fallback binds no edge.
_OUTSIDE_A_BODY = {
    "scala-object-body": (
        "src/main/scala/example/Main.scala",
        _SCALA,
        "object Main {\n  def helper(): Int = 1\n  run()\n  def run(): Unit = ()\n}\n",
    ),
    "java-static-block": (
        "src/main/java/example/Main.java",
        _JAVA,
        "class Main {\n    void helper() {\n    }\n    static {\n        run();\n    }\n"
        "    static void run() {}\n}\n",
    ),
    "java-instance-initializer": (
        "src/main/java/example/Main.java",
        _JAVA,
        "class Main {\n    void helper() {}\n    {\n        run();\n    }\n    void run() {}\n}\n",
    ),
    "scala-one-line": (
        "src/main/scala/example/Main.scala",
        _SCALA,
        "object Main { def helper(): Int = 1; run(); def run(): Unit = () }\n",
    ),
    "java-one-line": (
        "src/main/java/example/Main.java",
        _JAVA,
        "class Main { void helper() {} static { run(); } static void run() {} }\n",
    ),
    "scala-def-after-brace": (
        "src/main/scala/example/Main.scala",
        _SCALA,
        "object Main { def helper(): Int = 1\n  run()\n  def run(): Unit = ()\n}\n",
    ),
    "java-method-after-brace": (
        "src/main/java/example/Main.java",
        _JAVA,
        "class Main { void helper() {\n    }\n    static {\n        run();\n    }\n"
        "    static void run() {}\n}\n",
    ),
}


@pytest.mark.parametrize("case", sorted(_OUTSIDE_A_BODY))
def test_a_statement_after_a_callable_s_body_emits_no_call_edge(tmp_path: Path, case: str):
    """`object Main { def helper(): Int = 1; run(); … }` laid out one statement a
    line, a Java `static { run(); }` or instance initializer after a method, either
    on one line, or `helper` defined after the `{` that opens the class or object:
    the call is in the class or object body, not in `helper`. The source ends
    `helper`'s body at the next line indented no deeper than its definition, or at
    a `;` or `}` after it on its line, and at the end of its line when a `{`, `}` or
    `;` comes before it there, so the call binds nothing."""
    rel, scheme, src = _OUTSIDE_A_BODY[case]
    occs = [
        _occ(scheme + "example/Main#helper().", *_at(src, "helper"), 1),
        _occ(scheme + "example/Main#run().", *_at(src, "run"), 0),
        _occ(scheme + "example/Main#run().", *_at(src, "run", 1), 1),
    ]
    assert _edges(rel, occs, _source(tmp_path, rel, src)) == []


_INSIDE_A_BODY = "class Main {\n    void helper() {\n        run();\n    }\n    void run() {}\n}\n"


def test_without_the_source_a_jvm_reference_binds_no_call_edge(tmp_path: Path):
    """The source bounds a JVM callable's body: with none to read (`--source-root ''`,
    or a file the root does not hold) the fallback cannot tell a statement in the body
    from one after it, and binds nothing. The same document with its source keeps
    the edge."""
    rel = "src/main/java/example/Main.java"
    src = _INSIDE_A_BODY
    occs = [
        _occ(_JAVA + "example/Main#helper().", *_at(src, "helper"), 1),
        _occ(_JAVA + "example/Main#run().", *_at(src, "run"), 0),
        _occ(_JAVA + "example/Main#run().", *_at(src, "run", 1), 1),
    ]
    assert _edges(rel, occs, "") == []
    assert _edges(rel, occs, str(tmp_path)) == []  # the root holds no such file
    (edge,) = _edges(rel, occs, _source(tmp_path, rel, src))
    assert edge["from_qualified_name"].endswith("::Main.helper")


def test_a_jvm_conversion_counts_its_documents_without_source_in_one_warning(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
):
    """A JVM document whose source the root does not hold carries no fallback call
    edge, so a conversion that read any says so once on stderr, with their count and
    the root. The root may exist and hold none of them: one module's index converted
    with `--path-prefix core` against the repository checkout reads
    `<checkout>/src/...`, not `<checkout>/core/src/...`. No readable root (`''`, an
    index whose project_root the host does not hold) warns the same way. The module
    directory, named or as the index's project_root, holds them: edges, no warning."""
    rels = {name: f"src/main/java/example/{name}.java" for name in ("Main", "Other")}
    checkout = tmp_path / "checkout"
    module = checkout / "core"
    documents = []
    for name, rel in rels.items():
        src = _INSIDE_A_BODY.replace("Main", name)
        _source(module, rel, src)
        occs = [
            _occ(_JAVA + f"example/{name}#helper().", *_at(src, "helper"), 1),
            _occ(_JAVA + f"example/{name}#run().", *_at(src, "run"), 0),
            _occ(_JAVA + f"example/{name}#run().", *_at(src, "run", 1), 1),
        ]
        documents.append(_document(rel, occs))

    def converted(project_root: Path, root: str | None) -> tuple[int, list[str]]:
        index = pb.Index()
        index.metadata.project_root = project_root.as_uri()
        index.documents.extend(documents)
        path = tmp_path / "index.scip"
        path.write_bytes(index.SerializeToString())
        delta = c.convert(str(path), None, [], "c" * 40, "", source_root=root, path_prefix="core")
        err = capsys.readouterr().err.splitlines()
        return sum(len(f["edges"]) for f in delta["files"]), [
            line for line in err if c.NO_SOURCE_WARNING in line
        ]

    elsewhere = tmp_path / "elsewhere"
    for project_root, root, where in (
        (module, str(checkout), str(checkout)),
        (module, "", "no readable root"),
        (elsewhere, None, "no readable root"),
    ):
        edges, (warning,) = converted(project_root, root)
        assert edges == 0 and f": 2 with no source under {where} (" in warning
    assert converted(elsewhere, str(module)) == (2, [])
    assert converted(module, None) == (2, [])


@pytest.mark.parametrize("brk", ["\f", "\v", "\x1c", "\x1d", "\x1e", "\x85", "\u2028", "\u2029"])
def test_a_document_holding_a_break_javac_does_not_count_binds_no_call_edge(
    tmp_path: Path, brk: str
):
    """`str.splitlines` also breaks at FF, VT, U+001C to U+001E, U+0085, U+2028 and
    U+2029, which javac counts as no line end: a split list numbers every line below
    one apart from the producer, and the body check reads the wrong lines. The
    FF after `class Main {` would make `helper`'s line an empty one, and the static
    block's `run()` would bind to `helper`. Such a document binds no fallback edge."""
    rel = "src/main/java/example/Main.java"
    src = (
        f"class Main {{{brk}\n    void helper() {{\n    }}\n    static {{\n        run();\n    }}\n"
        "    static void run() {}\n}\n"
    )
    occs = [
        _occ(_JAVA + "example/Main#helper().", *_at(src, "helper"), 1),
        _occ(_JAVA + "example/Main#run().", *_at(src, "run"), 0),
        _occ(_JAVA + "example/Main#run().", *_at(src, "run", 1), 1),
    ]
    assert _edges(rel, occs, _source(tmp_path, rel, src)) == []
    # the same break inside a body this document's lines bound: still no edge
    inside = _INSIDE_A_BODY.replace("run();", f"run();{brk}")
    occs = [
        _occ(_JAVA + "example/Main#helper().", *_at(inside, "helper"), 1),
        _occ(_JAVA + "example/Main#run().", *_at(inside, "run"), 0),
        _occ(_JAVA + "example/Main#run().", *_at(inside, "run", 1), 1),
    ]
    assert _edges(rel, occs, _source(tmp_path, rel, inside)) == []


def _stray(brk: str) -> str:
    """A Scala document with `brk` in a comment above `helper`."""
    return (
        f"object Main {{\n  // a stray{brk} here\n  def helper(): Int = 1; run()\n"
        "  def run(): Unit = ()\n}\n"
    )


# Scala documents holding a line end some producer numbers lines by and `splitlines`
# does not, or the reverse, each with the text the producer's line numbers count LF in
_SCALA_BREAKS = {
    # semanticdb-scalac before scalameta 4.9 ends a line at LF alone
    "lone-cr": (_stray("\r"), lambda text: text),
    "cr-only": (_stray("").replace("\n", "\r"), lambda text: text),
    # Scala 3 also ends one at SU (U+001A)
    "su": (_stray("\x1a"), lambda text: text.replace("\x1a", "\n")),
}


@pytest.mark.parametrize("case", sorted(_SCALA_BREAKS))
def test_a_scala_document_holding_a_line_end_producers_disagree_on_binds_no_call_edge(
    tmp_path: Path, case: str
):
    """semanticdb-scalac numbers lines by scalameta's line index, which ends a line at a
    lone CR only from 4.9, and Scala 3 also ends one at SU, which `splitlines` does not.
    A stray one in a comment numbers every line below it apart from the producer's, so
    the body check reads another line than `helper`'s, finds no `;` before `run()`,
    and binds the call in the object body to `helper`; a CR-only file puts the whole
    document on the producer's line 0. Such a document binds no fallback edge."""
    rel = "src/main/scala/example/Main.scala"
    src, producer_text = _SCALA_BREAKS[case]
    at = producer_text(src)
    occs = [
        _occ(_SCALA + "example/Main#helper().", *_at(at, "helper"), 1),
        _occ(_SCALA + "example/Main#run().", *_at(at, "run"), 0),
        _occ(_SCALA + "example/Main#run().", *_at(at, "run", 1), 1),
    ]
    assert _edges(rel, occs, _source(tmp_path, rel, src)) == []


def _utf16(prefix: str) -> int:
    """The UTF-16 code units in `prefix`: the columns SemanticDB and scip-java write."""
    return len(prefix.encode("utf-16-le")) // 2


def _latin1(prefix: str) -> int:
    """The characters a compiler reading `prefix`'s UTF-8 bytes as ISO-8859-1 counts."""
    return len(prefix.encode("utf-8"))


def _at_cols(text: str, token: str, nth: int = 0, width=_utf16) -> list[int]:
    """`_at` in the columns a producer whose compiler counts a line's characters by
    `width` writes."""
    line, col, end = _at(text, token, nth)
    head = text.splitlines()[line]
    return [line, width(head[:col]), width(head[:end])]


# Scala documents whose code points before a definition count apart from the producer's
# columns, each with the encoding its bytes are in on disk and the producer's width
_SCALA_COLUMNS = {
    # a character above U+FFFF is two UTF-16 units and one code point
    "outside-bmp": ('object Main { val s = "🚀🚀🚀🚀🚀🚀"; def a = 1; run()\n', "utf-8", _utf16),
    # scalac `-encoding GBK` reads each 中 as one char; Python reads its two bytes as
    # two U+FFFD
    "undecodable": ('object Main { val s = "中中中"; def a = 1; run()\n', "gbk", _utf16),
    # a module whose `project.build.sourceEncoding` is ISO-8859-1 compiles UTF-8 bytes,
    # which Python decodes without a U+FFFD, as two chars for each é
    "misdeclared": ('object Main { val s = "éééééé"; def a = 1; run()\n', "utf-8", _latin1),
    # scalac `-encoding UTF-16LE` reads one char from two bytes, and Python an ASCII
    # line of characters and NULs twice as long
    "utf-16": ('object Main { val s = "xxxxxx"; def a = 1; run()\n', "utf-16-le", _utf16),
    # scalac `-encoding ISO-2022-JP` reads each kana from two ASCII bytes between two
    # three-byte escapes, which Python reads as nine ASCII characters
    "iso-2022-jp": ("object Main { /* テスト */ def a = 1; run()\n", "iso-2022-jp", _utf16),
}


@pytest.mark.parametrize("case", sorted(_SCALA_COLUMNS))
def test_a_scala_document_whose_columns_count_apart_from_its_code_points_binds_no_call_edge(
    tmp_path: Path, case: str
):
    """The producer counts a line's columns in UTF-16 units of the text its compiler
    decoded in the source's declared encoding, and the body check slices the line read
    as UTF-8 by code point. Six emoji, or six é the compiler reads as ISO-8859-1, move
    `a`'s window right by six, past the `;` that ends `a`'s body; six U+FFFD for three
    GBK characters move it left by three, short of that `;`; a UTF-16 line or an
    ISO-2022-JP one reads as ASCII and still counts apart. Either way `run()` in the
    object body would bind to `a`. Such a line, and a document holding a NUL or an ESC,
    binds no fallback edge."""
    rel = "src/main/scala/example/Main.scala"
    head, encoding, width = _SCALA_COLUMNS[case]
    src = head + "  def run(): Unit = ()\n}\n"
    (tmp_path / rel).parent.mkdir(parents=True)
    (tmp_path / rel).write_bytes(src.encode(encoding))
    line, col, _ = _at_cols(src, "a =", width=width)
    occs = [
        _occ(_SCALA + "example/Main#a().", line, col, col + 1, 1),
        _occ(_SCALA + "example/Main#run().", *_at_cols(src, "run", width=width), 0),
        _occ(_SCALA + "example/Main#run().", *_at_cols(src, "run", 1, width=width), 1),
    ]
    assert _edges(rel, occs, str(tmp_path)) == []


@pytest.mark.parametrize(("comment", "encoding"), [("\U0001f680", "utf-8"), ("中中中", "gbk")])
def test_a_character_other_than_ascii_on_another_line_keeps_the_call_edge(
    tmp_path: Path, comment: str, encoding: str
):
    """Only the definition's line is sliced by the producer's columns, and an
    ASCII-compatible encoding reads an ASCII line one character a byte: an emoji, or
    GBK characters Python reads as U+FFFD, in a comment above `helper` leave its call
    edge bound."""
    rel = "src/main/scala/example/Main.scala"
    src = f"object Main {{\n  // {comment}\n  def helper(): Int = run()\n  def run(): Int = 1\n}}\n"
    (tmp_path / rel).parent.mkdir(parents=True)
    (tmp_path / rel).write_bytes(src.encode(encoding))
    occs = [
        _occ(_SCALA + "example/Main#helper().", *_at(src, "helper"), 1),
        _occ(_SCALA + "example/Main#run().", *_at(src, "run"), 0),
        _occ(_SCALA + "example/Main#run().", *_at(src, "run", 1), 1),
    ]
    (edge,) = _edges(rel, occs, str(tmp_path))
    assert edge["from_qualified_name"].endswith("::Main.helper")
    assert edge["to_qualified_name"].endswith("::Main.run")


class _ReadCount(list):
    """A document's lines that count how many lines its readers take."""

    taken = 0

    def __getitem__(self, i):
        got = super().__getitem__(i)
        self.taken += len(got) if isinstance(i, slice) else 1
        return got


def test_a_body_s_lines_are_read_once_however_many_references_it_holds():
    """The bound below a definition depends on its line alone, so a document finds it
    once: 400 references in one body read each of its lines once, not once a
    reference below it."""
    lines = _ReadCount(["    void run() {", *["        step();"] * 400, "    }"])
    ends: dict[int, int] = {}
    assert all(c._jvm_in_body(lines, 1, 9, n, 8, ends) for n in range(2, 402))
    assert not c._jvm_in_body(lines, 1, 9, 402, 4, ends)
    assert lines.taken < 3 * len(lines)


def test_a_document_with_body_spans_binds_no_jvm_reference_outside_them(tmp_path: Path):
    """A JVM producer that writes enclosing ranges bounds every body it knows: a
    reference outside every span binds nothing, even where the source would place
    it in the preceding callable."""
    rel = "src/main/java/example/Main.java"
    src = (
        "class Main {\n    void helper() {\n        run();\n    }\n"
        "    void other() {\n        run();\n    }\n    void run() {}\n}\n"
    )
    helper = _occ(_JAVA + "example/Main#helper().", *_at(src, "helper"), 1)
    helper.enclosing_range.extend([1, 4, 3, 5])  # `void helper() { … }`
    occs = [
        helper,
        _occ(_JAVA + "example/Main#run().", *_at(src, "run"), 0),
        _occ(_JAVA + "example/Main#other().", *_at(src, "other"), 1),
        _occ(_JAVA + "example/Main#run().", *_at(src, "run", 1), 0),
        _occ(_JAVA + "example/Main#run().", *_at(src, "run", 2), 1),
    ]
    (edge,) = _edges(rel, occs, _source(tmp_path, rel, src))
    assert edge["from_qualified_name"].endswith("::Main.helper")
    assert edge["line"] == 3


def test_a_constructor_defined_at_its_class_s_name_binds_no_call_edge(tmp_path: Path):
    """scip-java defines a class's implicit constructor at the class's name: it has
    no body in the source, so a `static { init(); }` block before any method binds
    to no constructor."""
    rel = "src/main/java/example/Boot.java"
    src = (
        "public class Boot {\n    static {\n        init();\n    }\n    static void init() {}\n}\n"
    )
    occs = [
        _occ(_JAVA + "example/Boot#", *_at(src, "Boot"), 1),
        _occ(_JAVA + "example/Boot#`<init>`().", *_at(src, "Boot"), 1),
        _occ(_JAVA + "example/Boot#init().", *_at(src, "init"), 0),
        _occ(_JAVA + "example/Boot#init().", *_at(src, "init", 1), 1),
    ]
    assert _edges(rel, occs, _source(tmp_path, rel, src)) == []


def test_a_retired_java_path_loses_its_compiler_rows_and_keeps_the_fast_tier_s():
    """The harness retires a changed Java source the pass index holds no document for
    by listing it in the delta's deleted paths. The apply tombstones that path's
    compiler-tier symbols and edges and leaves the fast tier's rows of the path live."""
    import asyncio
    from unittest.mock import patch

    from server.code.app.index import scip_delta as sd

    path = "a/b/src/main/java/X.java"

    def symbol(tier: str) -> dict:
        return {"qualified_name": "a.b.X::X.run", "symbol_id": f"{tier}-run", "tier": tier}

    def edge(tier: str) -> dict:
        return {
            "edge_kind": "calls",
            "from_symbol_id": f"{tier}-run",
            "to_symbol_id": f"{tier}-sink",
            "path": path,
            "line": 3,
            "tier": tier,
        }

    class Repo:
        def __init__(self) -> None:
            self.inserted: list[tuple[str, dict]] = []

        async def live_symbols_for_path(self, org, ns, p, tier):
            return [{**symbol(tier), "path": p}]

        async def live_edges_for_path(self, org, ns, p, tier):
            return [edge(tier)]

        async def chunk_spans_for_path(self, org, ns, p):
            return []

        async def insert_rows(self, table, rows):
            self.inserted += [(table, row) for row in rows]

        async def scip_stale_marks(self, org, ns, tier):
            return set()

    repo = Repo()
    delta = sd.ScipDelta(delta_version=3, commit="c" * 40, files=[], deleted_files=[path])
    with patch("server.code.domain.index.repos.repo_for_namespace", return_value=None):
        asyncio.run(sd.apply_delta(repo, "o", "n", delta, tier="jvm"))  # type: ignore[arg-type]
    assert sorted((table, row["tier"]) for table, row in repo.inserted) == [
        ("code_edges", "scip"),
        ("code_symbols", "scip"),
    ]
    assert all(row["tombstoned_at"] is not None for _, row in repo.inserted)
