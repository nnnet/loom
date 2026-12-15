"""A text file no parser claims is still chunked and
searchable; binaries, oversized and empty files stay out; `.c` parses with
the C++ grammar. An entry without prefixes covers its tree
and the backfill's coverage line says nothing."""

from __future__ import annotations

import pytest

from server.cli.code_backfill import prefix_coverage_note
from server.code.app.index.ingest_parse import detect_lang, parse_for_ingest
from server.code.domain.extract.lang_detect import LANG_BY_EXTENSION
from server.code.domain.extract.lang_text import (
    _CODE_TEXT_EXTENSIONS,
    LANE_EXTENSIONS,
    TEXT_LANG,
    TEXT_MAX_BYTES,
    TEXT_SOURCE_LANGUAGES,
    lane_for_path,
    text_lang_for_path,
)


@pytest.fixture(autouse=True)
def _intel_on(monkeypatch):
    monkeypatch.setattr("server.settings.settings.code_intel_enabled", True)


def test_code_without_a_parser_and_plain_text_are_kept_as_text() -> None:
    for path, src in {
        "lib/b.dart": b"void main() {}",
        "lib/a.ex": b"defmodule A do\nend",
        "src/z.zig": b"pub fn main() void {}",
        "bin/x.pl": b"print 1;",
        "conf/app.conf": b"a 1",
        "notes.txt": b"hello",
        "setup.cfg": b"[flake8]\nmax-line-length = 100\n",
        "gradle/build.gradle": b"plugins {}",
        "LICENSE": b"MIT",
        "Justfile": b"build:\n  cargo build",
    }.items():
        assert text_lang_for_path(path, src) == TEXT_LANG, path
        pf, err = parse_for_ingest(path, src)
        assert pf is not None and pf.lang == TEXT_LANG and pf.symbols == [] and err == "", path


def test_text_source_languages_are_text_extensions() -> None:
    """Each language `code.coverage` names text-only is read as text: its extension is
    lower-case (the reader lower-cases a path) and no parser claims it."""
    assert set(TEXT_SOURCE_LANGUAGES) <= _CODE_TEXT_EXTENSIONS
    assert all(ext == ext.lower() and ext.startswith(".") for ext in TEXT_SOURCE_LANGUAGES)
    assert not set(TEXT_SOURCE_LANGUAGES) & set(LANG_BY_EXTENSION)
    detected = {ext: detect_lang(f"src/a{ext}", b"x = 1\n") for ext in TEXT_SOURCE_LANGUAGES}
    assert detected == dict.fromkeys(TEXT_SOURCE_LANGUAGES, TEXT_LANG)
    assert all(name for name in TEXT_SOURCE_LANGUAGES.values())
    # plain text is no language
    assert not {".txt", ".cfg", ".conf", ".csv", ".tex"} & set(TEXT_SOURCE_LANGUAGES)


def test_declined_languages_stay_text_search_only() -> None:
    for ext in (".dart", ".ex", ".zig", ".clj", ".pl"):
        assert ext in TEXT_SOURCE_LANGUAGES, ext
        assert ext not in LANE_EXTENSIONS, ext


def test_a_lane_extension_names_its_lane_whatever_the_case() -> None:
    assert {lane for lane, _name in LANE_EXTENSIONS.values()} == {
        "csharp",
        "php",
        "kotlin",
        "swift",
        "scala",
    }
    assert lane_for_path("src/Billing/Invoice.CS") == "csharp"
    assert lane_for_path("build.gradle.kts") == "kotlin"
    assert lane_for_path("lib/cache.ex") == lane_for_path("Makefile") == ""


def test_scala_is_a_lane_not_text() -> None:
    assert not {".scala", ".sc"} & set(TEXT_SOURCE_LANGUAGES)
    assert LANE_EXTENSIONS[".scala"] == LANE_EXTENSIONS[".sc"] == ("scala", "Scala")
    assert text_lang_for_path("core/B.scala", b"object B") == ""
    assert text_lang_for_path("scripts/report.sc", b"println(1)") == ""


def test_thrift_goes_to_its_lane_not_to_text() -> None:
    src = b"service Q { i32 a() }"
    assert text_lang_for_path("api/service.thrift", src) == ""
    pf, err = parse_for_ingest("api/service.thrift", src)
    assert pf is not None and pf.lang == "thrift" and err == ""
    assert {(s.kind, s.name) for s in pf.symbols} >= {("interface", "Q"), ("function", "a")}


def test_binaries_oversized_and_empty_stay_out_and_claimed_types_are_untouched() -> None:
    assert text_lang_for_path("img/a.png", b"\x89PNG") == ""
    assert text_lang_for_path("dist/app.min.js", b"x") == ""
    assert text_lang_for_path("Cargo.lock", b"[[package]]") == ""
    assert text_lang_for_path("a.txt", b"\x00\x01binary") == ""
    assert text_lang_for_path("a.txt", b"x" * (TEXT_MAX_BYTES + 1)) == ""
    assert text_lang_for_path("a.txt", b"   \n") == ""
    assert parse_for_ingest("img/a.png", b"\x89PNG")[0] is None
    # the detectors that ran before still own their files
    assert parse_for_ingest("a.py", b"def a(): pass")[0].lang == "python"
    assert parse_for_ingest("a.yaml", b"a: 1")[0].lang == "config"
    assert parse_for_ingest("a.md", b"# T")[0].lang == "doc"


def test_c_parses_with_the_cpp_grammar() -> None:
    pf, err = parse_for_ingest(
        "src/util.c", b'#include "x.h"\nint add(int a, int b) { return a + b; }\n'
    )
    assert pf is not None and pf.lang == "cpp" and err == ""
    assert [s.name for s in pf.symbols] == ["add"]


def test_whole_tree_prefix_keeps_everything_and_reports_nothing() -> None:
    from server.code.domain.index.repos import WHOLE_TREE

    paths = ["src/a.cpp", "docs/b.md", "CMakeLists.txt", "tla/C.tla"]
    assert all(p.startswith(WHOLE_TREE) for p in paths)
    assert prefix_coverage_note(paths, WHOLE_TREE) == ""
