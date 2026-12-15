"""Test conventions of the languages the index reads.

A test is a unit that reaches the symbol: the coverage claim's strongest
evidence outside the ClickHouse trees is a `calls` edge from a test unit,
then a test function named for the symbol, then a test file that sits
beside the source by the language's convention. This module holds the
conventions themselves — which paths are test units, which function
names a test of `Bare` (or `Owner::Bare`) conventionally carries, where
a source file's sibling test would live, and which test modules are
named after a Python module — as pure functions with no I/O, so the
handler's legs and the tests share one vocabulary.

Data under `testdata/` or `fixtures/` is a payload, not a unit; a
generated `.pb.go` is never a test.
"""

from __future__ import annotations

import posixpath
import re
from collections.abc import Iterable

from server.code.domain.index import coverage_claim as cc

_PAYLOAD_SEGMENTS: frozenset[str] = frozenset(
    {"testdata", "fixtures", "__fixtures__", "__snapshots__"}
)
TEST_PAYLOAD_PATH_PATTERN = rf"(?:^|/)(?:{'|'.join(sorted(_PAYLOAD_SEGMENTS))})/"
_TEST_DIR_SEGMENTS: frozenset[str] = frozenset({"tests", "test"})
_JS_EXTS = (".ts", ".tsx", ".js", ".jsx", ".mjs", ".cjs")
_TS_TEST_RE = re.compile(r"\.(test|spec)\.(ts|tsx|js|jsx|mjs|cjs)$")
_JAVA_TEST_RE = re.compile(r"(^Test[A-Z]\w*|Tests?|IT)\.java$")
_SCALA_TEST_RE = re.compile(r"(Spec|Suite|Tests?|IT)\.scala$")
_CAMEL_RE = re.compile(r"(?<=[a-z0-9])(?=[A-Z])|(?<=[A-Z])(?=[A-Z][a-z])")
_MAX_NAMES = 12
_MAX_SIBLINGS = 8
# What a test module's name carries around the name of the module it tests, one of them.
_MIRROR_PREFIX = "test_"
_MIRROR_SUFFIXES = ("_tests", "_test")
# A shorter module name is inside too many others: `io`, `db`.
_MIRROR_MIN_STEM = 3
# Test modules named after one source module that a consumer lists.
# not a setting: the length of one module's list, the same on every deployment
MIRROR_ROWS = 5


def _segments(path: str) -> list[str]:
    return [s for s in path.split("/") if s]


def is_test_unit_path(path: str) -> bool:
    """Whether `path` holds test units under the conventions of Go, Python,
    TypeScript / JavaScript, Java / Kotlin, C#, Swift, PHP, Rust, C / C++, Ruby, bats, or
    the ClickHouse test trees (`coverage_claim.is_test_file`)."""
    p = path.strip().lstrip("./")
    if not p or p.endswith(".pb.go"):
        return False
    segs = _segments(p)
    dirs, base = segs[:-1], segs[-1]
    if any(d in _PAYLOAD_SEGMENTS for d in dirs):
        return False
    if cc.is_test_file(p):
        return True
    in_test_dir = any(d in _TEST_DIR_SEGMENTS or d == "__tests__" for d in dirs)
    if base.endswith("_test.go"):
        return True
    if base.endswith(".py"):
        return (
            base.startswith("test_")
            or base.endswith("_test.py")
            or base == "conftest.py"
            or in_test_dir
        )
    if base.endswith(_JS_EXTS):
        return (
            bool(_TS_TEST_RE.search(base))
            or "__tests__" in dirs
            or any(d in ("cypress", "e2e") for d in dirs)
        )
    if base.endswith((".java", ".kt")):
        return (
            "test" in dirs
            and "src" in dirs
            or bool(_JAVA_TEST_RE.search(base))
            or (base.endswith("Test.kt"))
        )
    if base.endswith(".scala"):
        # ScalaTest's `FolioSpec.scala`, MUnit's `FolioSuite.scala`, or the test source set
        return "test" in dirs and "src" in dirs or bool(_SCALA_TEST_RE.search(base))
    if base.endswith((".cs", ".swift")):
        # `InvoiceTests.cs`, `StoreTests.swift`, or a test project's or target's directory:
        # `Billing.Tests`, `UnitTests`, a Swift package's `Tests/NotesTests/…`, an Xcode
        # project's `NotesTests/…`
        stem = base.rpartition(".")[0]
        return stem.endswith(("Test", "Tests")) or any(d.endswith("Tests") for d in dirs)
    if base.endswith(".php"):
        return base.endswith("Test.php") or "tests" in dirs  # PHPUnit's `tests/…Test.php`
    if base.endswith(".rs"):
        return base.endswith("_test.rs") or "tests" in dirs
    if base.endswith((".cc", ".cpp", ".cxx", ".c")):
        return (
            base.startswith("gtest_")
            or base.endswith(("_test.cc", "_test.cpp", "_unittest.cc"))
            or in_test_dir
        )
    if base.endswith(".rb"):
        return base.endswith("_spec.rb") or base.startswith("test_")
    return base.endswith(".bats")


def snake(name: str) -> str:
    """`CamelCase` → `camel_case`; an already-snake name is unchanged."""
    return _CAMEL_RE.sub("_", name).lower()


def test_unit_names(bare: str, owner: str = "") -> list[str]:
    """The function names a test of `bare` (a method of `owner`) carries by
    convention — Go's `Test<Name>` / `Test<Owner>_<Name>` (also Benchmark,
    Example, Fuzz), Python's `test_<snake>`, Java's `test<Name>` /
    `<name>Test` / `should<Name>`. TypeScript's `describe` blocks are
    strings, not names: nothing to add. Deduplicated, capped at twelve."""
    bare = bare.strip()
    if not bare:
        return []
    cap = bare[:1].upper() + bare[1:]
    own = owner.strip()
    own_cap = (own[:1].upper() + own[1:]) if own else ""
    names = [f"Test{cap}"]
    if own_cap:
        names += [f"Test{own_cap}_{cap}", f"Test{own_cap}{cap}"]
    names += [f"Benchmark{cap}"]
    if own_cap:
        names.append(f"Benchmark{own_cap}_{cap}")
    names += [f"Example{cap}"]
    if own_cap:
        names.append(f"Example{own_cap}_{cap}")
    names += [f"Fuzz{cap}", f"test_{snake(bare)}"]
    if own:
        names.append(f"test_{snake(own)}_{snake(bare)}")
    names += [f"test{cap}", f"{bare[:1].lower()}{bare[1:]}Test", f"should{cap}"]
    return list(dict.fromkeys(n for n in names if n))[:_MAX_NAMES]


def _py_siblings(directory: str, stem: str, segs: list[str]) -> list[str]:
    out = [
        posixpath.join(directory, f"test_{stem}.py"),
        posixpath.join(directory, f"{stem}_test.py"),
        posixpath.join(directory, "tests", f"test_{stem}.py"),
    ]
    if len(segs) > 1 and segs[0] in ("src", "lib", "app"):
        out.append(posixpath.join("tests", *segs[1:-1], f"test_{stem}.py"))
    return out


def sibling_test_paths(path: str) -> list[str]:
    """Where the test file of `path` would sit by convention: Go's
    `<stem>_test.go` beside it, Python's `test_<stem>.py` beside it or under
    `tests/`, TypeScript's `<stem>.test.ts` / `.spec.ts` / `__tests__/`,
    Java's `src/test/java/…/<Stem>Test.java`, Rust's `tests/<stem>.rs`,
    C++'s `tests/gtest_<stem>.cpp` / `<stem>_test.cpp`. Capped at eight.
    A Python package that keeps its tests elsewhere (a top-level `tests/`
    tree, a directory per module) is `mirror_test_paths`' to find, over the
    test paths the index holds."""
    p = path.strip().lstrip("./")
    segs = _segments(p)
    if not segs:
        return []
    directory = "/".join(segs[:-1])
    base = segs[-1]
    stem, ext = posixpath.splitext(base)
    out: list[str] = []
    if ext == ".go":
        out.append(posixpath.join(directory, f"{stem}_test.go"))
    elif ext == ".py":
        out.extend(_py_siblings(directory, stem, segs))
    elif ext in _JS_EXTS:
        for e in ("ts", "tsx", "js"):
            out += [
                posixpath.join(directory, f"{stem}.test.{e}"),
                posixpath.join(directory, f"{stem}.spec.{e}"),
                posixpath.join(directory, "__tests__", f"{stem}.test.{e}"),
            ]
    elif ext in (".java", ".kt", ".scala"):
        if "src/main/" in p:
            head, _, tail = p.partition("src/main/")
            rel = tail.split("/", 1)[1] if "/" in tail else tail
            lang_dir = tail.split("/", 1)[0]
            rel_dir = posixpath.dirname(rel)
            # a Scala test is named a spec or a suite as often as a test
            suffixes = ("Spec", "Test", "Suite") if ext == ".scala" else ("Test",)
            out.extend(
                posixpath.join(head, "src/test", lang_dir, rel_dir, f"{stem}{suffix}{ext}")
                for suffix in suffixes
            )
    elif ext == ".rs":
        out += [posixpath.join("tests", f"{stem}.rs"), posixpath.join(directory, f"{stem}_test.rs")]
    elif ext in (".cc", ".cpp", ".cxx", ".c", ".h", ".hpp"):
        out += [
            posixpath.join(directory, "tests", f"gtest_{stem}.cpp"),
            posixpath.join(directory, f"{stem}_test.cpp"),
        ]
    return [x for x in dict.fromkeys(out) if x != p][:_MAX_SIBLINGS]


def mirror_stem(src_path: str) -> str:
    """The name the tests of a Python module are named after: the file's stem, or the
    package directory for an `__init__.py`, lowercased and without leading underscores.
    '' for another language and for a name under three characters."""
    segs = _segments(src_path.strip().lstrip("./"))
    if not segs or not segs[-1].endswith(".py"):
        return ""
    stem = segs[-1][:-3]
    if stem == "__init__":
        stem = segs[-2] if len(segs) > 1 else ""
    stem = stem.lstrip("_").lower()
    return stem if len(stem) >= _MIRROR_MIN_STEM else ""


def _mirrored_name(stem: str) -> tuple[str, bool]:
    """(the module name a lowercase file stem carries, whether a test affix carried it):
    `test_app`, `app_test` and `app_tests` carry `app`; `app` carries itself. One affix
    is read, with its underscore, so `test_unittest` carries `unittest` and not `unit`."""
    if stem.startswith(_MIRROR_PREFIX):
        return stem[len(_MIRROR_PREFIX) :].lstrip("_"), True
    for suffix in _MIRROR_SUFFIXES:
        if stem.endswith(suffix):
            return stem[: -len(suffix)].lstrip("_"), True
    return stem.lstrip("_"), False


# How a test file is named after a module, the surest first.
MIRROR_FILE = "file"
MIRROR_DIRECTORY = "directory"
MIRROR_BARE_NAME = "bare_name"
_MIRROR_RULES = (MIRROR_FILE, MIRROR_DIRECTORY, MIRROR_BARE_NAME)


def mirror_rule(src_path: str, test_path: str) -> str:
    """How the Python file `test_path` is named after the module `src_path`, '' when it
    is not: `file` when its name carries the module's (`test_app.py`, `app_test.py`,
    `app_tests.py` for `app.py`), `directory` when a directory of its path is named
    `<stem>`, `<stem>_tests` or `test_<stem>`, `bare_name` when it has the module's own
    name (`tests/apps/app.py`). A directory that holds the module itself names nothing:
    `pkg/__init__.py` is in `pkg/`, as is every test under it. A file under a payload
    directory (`testdata/`, `fixtures/`) is data and not a test, whatever its name."""
    stem = mirror_stem(src_path)
    src = src_path.strip().lstrip("./")
    if not stem or test_path == src or not test_path.endswith(".py"):
        return ""
    segs = _segments(test_path)
    dirs, src_dirs = segs[:-1], _segments(src)[:-1]
    if any(d in _PAYLOAD_SEGMENTS for d in dirs):
        return ""
    name, affixed = _mirrored_name(segs[-1][:-3].lower())
    if name == stem and affixed:
        return MIRROR_FILE
    named = {stem, f"{stem}_tests", f"test_{stem}"}
    for i, d in enumerate(dirs):
        if d.lower() in named and dirs[: i + 1] != src_dirs[: i + 1]:
            return MIRROR_DIRECTORY
    return MIRROR_BARE_NAME if name == stem else ""


def mirror_test_paths(
    src_path: str, test_paths: Iterable[str], *, limit: int | None = MIRROR_ROWS
) -> list[str]:
    """The Python files among `test_paths` named after the module `src_path`
    (`mirror_rule`), at most `limit` (None: all): the files whose name carries the
    module's, then the ones in a directory named after it, then the ones with its bare
    name, since a file with the bare name under a test directory is support code more
    often than the module's tests. Within one, the file that shares more directories with
    the module comes first, then by path."""
    return [tp for _, _, tp in _mirror_ranked(src_path, test_paths)][:limit]


def _mirror_ranked(src_path: str, test_paths: Iterable[str]) -> list[tuple[int, int, str]]:
    """(index of its rule in `_MIRROR_RULES`, minus the directories it shares with the
    module, path) of each file among `test_paths` named after `src_path`, the best first."""
    src_dirs = set(_segments(src_path.strip().lstrip("./"))[:-1])
    ranked: list[tuple[int, int, str]] = []
    for tp in dict.fromkeys(test_paths):
        rule = mirror_rule(src_path, tp)
        if rule:
            shared = len(src_dirs & set(_segments(tp)[:-1]))
            ranked.append((_MIRROR_RULES.index(rule), -shared, tp))
    return sorted(ranked)


def named_test_path(src_path: str, test_paths: Iterable[str]) -> str:
    """The one file among `test_paths` whose name carries the name of the Python module
    file `src_path` (`mirror_rule` `file`: `test_app.py` for `app.py`), '' when there is
    none. Of several, the one that shares more directories with the module than every
    other; a tie names none, since `tests/a/test_base.py` and `tests/b/test_base.py` say
    nothing of which one tests `pkg/models/base.py`. A package's `__init__.py` has none:
    `test_fields.py` is named after a `fields.py` more often than after `fields/`."""
    if _segments(src_path)[-1:] == ["__init__.py"]:
        return ""
    file_rule = _MIRROR_RULES.index(MIRROR_FILE)
    by_name = [r for r in _mirror_ranked(src_path, test_paths) if r[0] == file_rule]
    if not by_name or (len(by_name) > 1 and by_name[1][1] == by_name[0][1]):
        return ""
    return by_name[0][2]


__all__ = [
    "MIRROR_BARE_NAME",
    "MIRROR_DIRECTORY",
    "MIRROR_FILE",
    "MIRROR_ROWS",
    "TEST_PAYLOAD_PATH_PATTERN",
    "is_test_unit_path",
    "mirror_rule",
    "mirror_stem",
    "mirror_test_paths",
    "named_test_path",
    "sibling_test_paths",
    "snake",
    "test_unit_names",
]
