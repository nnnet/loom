"""The walk the grammar lanes outside the stamp share (`lane_tree.LaneWalk`), read through
the C# lane: iterative over any depth, into ERROR nodes, with file-scoped `::` names, the
comment run above a declaration as its doc, and a bare word that names a local as no site.
And the route facets the C# and PHP route modules collect (`lane_tree.RouteFacets`)."""

from __future__ import annotations

import pytest

pytest.importorskip("tree_sitter_c_sharp")

from server.code.domain.extract.lane_tree import (
    MAX_DOC,
    MAX_ROUTE_FACETS,
    MAX_ROUTE_NAME,
    MAX_ROUTE_STEPS,
    MAX_SIGNATURE,
    LaneWalk,
    RouteFacets,
    route_join,
    squash,
)
from server.code.domain.extract.lang_csharp import parse_csharp, reference_sites


def test_walk_is_iterative_on_deep_nesting() -> None:
    depth = 5000
    body = "{" * depth + "Deep();" + "}" * depth
    src = f"class A\n{{\n    void M()\n    {body}\n    void After() {{ }}\n}}\n".encode()
    pf = parse_csharp("src/A.cs", src)
    assert [s.qualified_name for s in pf.symbols] == ["src.A::A", "src.A::A::M", "src.A::A::After"]
    assert [(name, pf.symbols[owner].name) for _l, name, _k, owner in reference_sites(pf)] == [
        ("Deep", "M")
    ]


def test_error_nodes_are_descended() -> None:
    # the broken member leaves the class an ERROR node: its members are still read
    src = b"class A {\n  void Broken( { x.\n  void After() { Go(); }\n}\nclass B { void Fine() { } }\n"
    pf = parse_csharp("src/A.cs", src)
    root = pf.tree.root_node
    assert root.has_error and any(c.type == "ERROR" for c in root.named_children)
    names = {s.name for s in pf.symbols}
    assert {"Broken", "After", "B", "Fine"} <= names
    assert "Go" in {name for _l, name, _k, _o in reference_sites(pf)}


def test_doc_above_reads_the_contiguous_comment_run() -> None:
    src = b"""// a file comment

/// <summary>
/// The first run.
/// </summary>
class A
{
    int x; // a trailing comment is not the next member's doc
    void M() { }

    // apart

    void N() { }
    /* a block */
    // and a line
    void O() { }
}
"""
    docs = {s.name: s.doc_comment for s in parse_csharp("src/A.cs", src).symbols}
    assert docs == {
        "A": "/// <summary>\n/// The first run.\n/// </summary>",
        "M": "",
        "N": "",  # a blank line breaks the run
        "O": "/* a block */\n// and a line",
    }
    # a comment after an opening brace is not the doc of the member below it
    braces = b"namespace X { // note\nclass C { // note\n    void M() { }\n}\n}\n"
    docs = {s.name: s.doc_comment for s in parse_csharp("src/C.cs", braces).symbols}
    assert docs == {"C": "", "M": ""}
    # the UTF-8 BOM that opens a file is no code before its first comment
    (bom,) = parse_csharp("src/D.cs", b"\xef\xbb\xbf// first\nclass D { }\n").symbols
    assert bom.doc_comment == "// first"
    long = b"".join(b"/// line %d of a long comment\n" % i for i in range(200))
    (sym,) = parse_csharp("src/B.cs", long + b"class B { }\n").symbols
    assert len(sym.doc_comment) == MAX_DOC and sym.doc_comment.startswith("/// line 0 ")


def test_declare_builds_file_scoped_double_colon_names() -> None:
    src = b"namespace Acme.Billing;\nclass Ledger { class Entry { void Post() { } } }\n"
    pf = parse_csharp("src/Billing/Ledger.cs", src)
    assert [(s.qualified_name, s.start_line, s.end_line) for s in pf.symbols] == [
        ("src.Billing.Ledger::Ledger", 2, 2),
        ("src.Billing.Ledger::Ledger::Entry", 2, 2),
        ("src.Billing.Ledger::Ledger::Entry::Post", 2, 2),
    ]
    # the same namespace and class in another file is another symbol
    other = parse_csharp("src/Billing/Ledger.Partial.cs", src).symbols[0]
    assert other.qualified_name == "src.Billing.Ledger.Partial::Ledger"
    assert other.id != pf.symbols[0].id
    params = ", ".join(f"int p{i}" for i in range(100))
    (_, method) = parse_csharp(
        "src/C.cs", f"class C {{ void M({params}) {{ }} }}\n".encode()
    ).symbols
    assert method.signature == squash(f"({params})")[:MAX_SIGNATURE]


def test_member_separator_joins_the_enclosing_names() -> None:
    from server.code.domain.extract import lang_csharp

    assert LaneWalk.MEMBER_SEPARATOR == "::"
    src = b"class Ledger { class Entry { void Post() { } } }\n"
    pf = parse_csharp("src/Ledger.cs", src)

    class _DotWalk(lang_csharp._CsWalk):
        MEMBER_SEPARATOR = "."

    assert [s.qualified_name for s in _DotWalk(pf).run().symbols] == [
        "src.Ledger::Ledger",
        "src.Ledger::Ledger.Entry",
        "src.Ledger::Ledger.Entry.Post",
    ]


def test_bare_site_named_after_a_parameter_or_local_is_dropped() -> None:
    src = b"""class Pipeline
{
    Func<int> field = () => Step();
    void Step() { }
    void Run(Action step, Func<int> make)
    {
        var next = make;
        step();
        next();
        foreach (var each in Hooks()) each();
        Step();
        void Inner(Action own) { next(); }
        own();
    }
}
var local = 1;
local();
"""
    sites = [(name, kind) for _l, name, kind, _o in reference_sites(parse_csharp("src/P.cs", src))]
    # a field is a member, not a local; a local function captures the locals declared before
    # it, and its own parameters are not locals of the method around it
    assert sites == [("Step", "bare"), ("Hooks", "bare"), ("Step", "bare"), ("own", "bare")]


def test_route_facets_normalise_and_dedupe() -> None:
    routes = RouteFacets()
    routes.add("get", "api//invoices/{id:int}/", 4, 1.0)
    routes.add("get", "api/invoices/{id:int}", 4, 1.0)  # the same name on the same line
    routes.add("GET", "/api/invoices/{id}", 9, 1.0)  # on another line: another facet
    routes.add("post", "~/health", 5, 1.0)
    routes.add("delete", "/files/{**rest}/{name?}/{page=1}", 6, 1.0)
    routes.add("put", "/orders/{id<\\d{3}>}/{code:regex(^[a-z]{{2}}$)}", 7, 0.9)
    routes.add("any", "", 8, 1.0)
    routes.add("get", "/open/{unclosed", 10, 1.0)
    assert [(f.kind, f.name, f.ordinal, f.line, f.confidence) for f in routes.facets] == [
        ("http_route", "GET /api/invoices/{id}", 1, 4, 1.0),
        ("http_route", "GET /api/invoices/{id}", 2, 9, 1.0),
        ("http_route", "POST /health", 3, 5, 1.0),
        ("http_route", "DELETE /files/{rest}/{name}/{page}", 4, 6, 1.0),
        ("http_route", "PUT /orders/{id}/{code}", 5, 7, 0.9),
        ("http_route", "ANY /", 6, 8, 1.0),
        ("http_route", "GET /open/{unclosed", 7, 10, 1.0),
    ]
    # a prefix and a path join with one slash, and a long path's name is cut
    routes.add("get", route_join("/api/", "/v1"), 11, 1.0)
    assert routes.facets[-1].name == "GET /api/v1"
    routes.add("get", "/" + "a" * 1000, 12, 1.0)
    assert len(routes.facets[-1].name) == MAX_ROUTE_NAME


def test_route_facets_stop_when_the_file_is_full() -> None:
    routes = RouteFacets()
    for i in range(MAX_ROUTE_FACETS + 5):
        routes.add("get", f"/r{i}", 1, 1.0)
    assert routes.full and [f.name for f in routes.facets] == [
        f"GET /r{i}" for i in range(MAX_ROUTE_FACETS)
    ]
    # loops that add no route stop at the file's steps
    idle = RouteFacets()
    assert sum(1 for _ in idle.each(range(2 * MAX_ROUTE_STEPS))) == MAX_ROUTE_STEPS
    assert idle.full and not idle.facets
