"""A text file with no parser is still indexed.

A file whose language the ingest does not recognise — Zig, Dart, Elixir
sources; `.txt`, `.cfg`, `.conf`, `.properties` — would otherwise be
invisible to `code.grep` and `code.search` although the tree holds it. Such
a file is chunked line-wise without symbols, the way config and doc files
are: searchable, greppable, citable; no symbols, no edges, nothing the
extractor stamp sees (this module sits outside `treesitter.py`).

`.c` is C++'s grammar for the index's purposes (a `.c` file parses to the
same functions and calls); it is mapped here, not in `treesitter.py`, so
the mapping moves no extractor stamp.
"""

from __future__ import annotations

TEXT_LANG = "text"

# Bounded: a lock file or a generated data dump is not what an agent greps
# for, and a multi-megabyte text file would be thousands of chunks.
TEXT_MAX_BYTES = 512 * 1024

# Source languages without a symbol parser, by extension: read as text so their functions
# are at least findable by name and by sentence, and named "text search only" by
# `code.coverage`. A lane that starts parsing one takes its extension out of this table and
# has it in `LANE_EXTENSIONS`, so `code.coverage` names its old text rows and
# `loom code backfill --languages` re-reads them.
TEXT_SOURCE_LANGUAGES: dict[str, str] = {
    ".zig": "Zig",
    ".dart": "Dart",
    ".ex": "Elixir",
    ".exs": "Elixir",
    ".erl": "Erlang",
    ".hrl": "Erlang",
    ".hs": "Haskell",
    ".ml": "OCaml",
    ".mli": "OCaml",
    ".r": "R",
    ".jl": "Julia",
    ".pl": "Perl",
    ".pm": "Perl",
    ".m": "Objective-C",
    ".mm": "Objective-C",
    ".groovy": "Groovy",
    ".gradle": "Groovy",
    ".ps1": "PowerShell",
    ".psm1": "PowerShell",
    ".bat": "Batch",
    ".cmd": "Batch",
    ".nim": "Nim",
    ".v": "Verilog",
    ".sv": "Verilog",
    ".vhd": "VHDL",
    ".sol": "Solidity",
    ".clj": "Clojure",
    ".cljs": "Clojure",
    ".fs": "F#",
    ".fsx": "F#",
    ".vb": "Visual Basic",
    ".pas": "Pascal",
    ".d": "D",
    ".cr": "Crystal",
    ".elm": "Elm",
    ".purs": "PureScript",
    ".re": "Reason",
    ".hx": "Haxe",
    ".capnp": "Cap'n Proto",
    ".asm": "Assembly",
    ".s": "Assembly",
    ".cu": "CUDA",
    ".cuh": "CUDA",
    ".cl": "OpenCL",
    ".glsl": "GLSL",
    ".hlsl": "HLSL",
    ".wgsl": "WGSL",
    ".metal": "Metal",
    ".pyx": "Cython",
    ".pxd": "Cython",
    ".pxi": "Cython",
}

# The lanes that replace a text reading, by extension: the lane id (`ingest_parse._PARSERS`)
# and its display name. Once the lane is in `ingest_parse.FAST_TIER_LANGS`, `code.coverage`
# names the extension's rows indexed as text "<name> (not re-read yet)", and
# `loom code backfill --languages <lane id>` re-reads them.
LANE_EXTENSIONS: dict[str, tuple[str, str]] = {
    ".cs": ("csharp", "C#"),
    ".php": ("php", "PHP"),
    ".kt": ("kotlin", "Kotlin"),
    ".kts": ("kotlin", "Kotlin"),
    ".swift": ("swift", "Swift"),
    ".scala": ("scala", "Scala"),
    ".sc": ("scala", "Scala"),
}

# Text that is no programming language: schemas, documents, configuration, data.
_PLAIN_TEXT_EXTENSIONS: frozenset[str] = frozenset(
    {
        ".avsc",
        ".tex",
        ".bib",
        ".adoc",
        ".org",
        ".txt",
        ".text",
        ".cfg",
        ".conf",
        ".properties",
        ".env",
        ".editorconfig",
        ".gitattributes",
        ".gitignore",
        ".dockerignore",
        ".npmrc",
        ".yarnrc",
        ".flake8",
        ".pylintrc",
        ".csv",
        ".tsv",
    }
)
_CODE_TEXT_EXTENSIONS: frozenset[str] = frozenset(TEXT_SOURCE_LANGUAGES) | _PLAIN_TEXT_EXTENSIONS
_TEXT_BASENAMES: frozenset[str] = frozenset(
    {
        "dockerfile",
        "makefile",
        "gnumakefile",
        "jenkinsfile",
        "vagrantfile",
        "procfile",
        "brewfile",
        "justfile",
        "license",
        "licence",
        "copying",
        "notice",
        "authors",
        "contributors",
        "changelog",
        "changes",
        "todo",
        "readme",
        "codeowners",
        ".mailmap",
        ".clang-format",
        ".clang-tidy",
        ".clangd",
        ".gitmodules",
    }
)
# Not text an agent reads: images, archives, fonts, compiled artefacts.
_NEVER_TEXT: frozenset[str] = frozenset(
    {
        ".png",
        ".jpg",
        ".jpeg",
        ".gif",
        ".webp",
        ".ico",
        ".bmp",
        ".tiff",
        ".svg",
        ".pdf",
        ".zip",
        ".gz",
        ".tgz",
        ".bz2",
        ".xz",
        ".zst",
        ".7z",
        ".rar",
        ".jar",
        ".war",
        ".class",
        ".o",
        ".a",
        ".so",
        ".dylib",
        ".dll",
        ".exe",
        ".bin",
        ".dat",
        ".db",
        ".sqlite",
        ".parquet",
        ".orc",
        ".avro",
        ".woff",
        ".woff2",
        ".ttf",
        ".otf",
        ".eot",
        ".mp3",
        ".mp4",
        ".mov",
        ".wav",
        ".lock",
        ".min.js",
        ".map",
        ".pyc",
        ".pyo",
        ".wasm",
    }
)


def _ext(lower: str) -> str:
    base = lower.rsplit("/", 1)[-1]
    dot = base.rfind(".")
    return base[dot:] if dot >= 0 else ""


def lane_for_path(path: str) -> str:
    """The `LANE_EXTENSIONS` lane id of the file at `path`, '' when its extension names
    none."""
    lane_id, _name = LANE_EXTENSIONS.get(_ext(path.lower()), ("", ""))
    return lane_id


def text_lang_for_path(path: str, source: bytes) -> str:
    """`text` for a file the index would otherwise drop and an agent may
    still grep for; '' for binaries, oversized files and everything the
    other detectors already claim (they run first)."""
    lower = path.lower()
    base = lower.rsplit("/", 1)[-1]
    ext = _ext(lower)
    if ext in _NEVER_TEXT or lower.endswith(".min.js"):
        return ""
    if len(source) > TEXT_MAX_BYTES or not source.strip():
        return ""
    if b"\x00" in source[:8192]:
        return ""
    if ext in _CODE_TEXT_EXTENSIONS or base in _TEXT_BASENAMES:
        return TEXT_LANG
    return ""
