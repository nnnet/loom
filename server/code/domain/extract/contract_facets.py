"""The contract facts of one file as facet rows for `loom.code_contract_facets`.

Dispatch by the parse's language and the file's name:

| Input | Facts |
|---|---|
| TypeScript / JavaScript | HTTP calls, IDL references, GraphQL literals, package imports |
| Python | HTTP calls, IDL references, GraphQL literals, package imports |
| Go | HTTP calls, IDL references, package imports |
| Java | HTTP calls on RestTemplate, WebClient and RestClient receivers; declarative clients |
| `.proto`, `.thrift` | IDL definitions |
| GraphQL | schema definitions and the operations' root fields |
| `package.json`, `pyproject.toml`, `go.mod` | the published package |

A file over 512 KiB, a generated stub (`_pb2.py`, `.pb.go`, `_connect.ts`, …) and a file
under `node_modules/`, `vendor/` or `dist/` state nothing: a stub repeats the IDL file it
is generated from, and a vendored copy is another repository's code.

Rows are numbered 1..n per kind in source order, at most `MAX_FACETS_PER_FILE` per file
and `MAX_IMPORTS_PER_FILE` of them imports, each name at most `MAX_NAME` characters (a
longer one is dropped: a cut name would be a key nothing states).

Outside the extractor stamp: an index gains these rows through
`loom code backfill --contract-facets`, never through a heal.
"""

from __future__ import annotations

import dataclasses
import posixpath
from collections import Counter

from server.code.domain.contracts import (
    MANIFESTS,
    MAX_FACETS_PER_FILE,
    MAX_IMPORTS_PER_FILE,
    MAX_NAME,
    PKG_IMPORT,
    TS_LANGS,
)
from server.code.domain.extract import http_calls, idl_keys, java_clients, package_keys
from server.code.domain.extract.lang_sql_model import Facet
from server.code.domain.extract.text_lines import newline_offsets
from server.code.domain.extract.treesitter import ParsedFile

MAX_SOURCE_BYTES = 512 * 1024  # not a setting: a larger file states no contract fact
# also `_grpc_pb.js` and `_grpc.pb.go`, which end in `_pb.js` and `.pb.go`
_GENERATED = ("_pb2.py", "_pb2_grpc.py", "_pb.ts", "_pb.js", "_pb.d.ts", "_connect.ts", ".pb.go")
_VENDORED = frozenset({"node_modules", "vendor", "dist"})


def _skipped(path: str, size: int) -> bool:
    return (
        size > MAX_SOURCE_BYTES
        or path.endswith(_GENERATED)
        or posixpath.basename(path) == "ttypes.py"  # Thrift's module, not `eventtypes.py`
        or not _VENDORED.isdisjoint(path.split("/")[:-1])
    )


def _found(pf: ParsedFile, path: str, text: str) -> list[Facet]:
    if posixpath.basename(path) in MANIFESTS:
        return package_keys.manifest_export(path, text)
    if pf.lang in TS_LANGS:
        newlines = newline_offsets(text)
        ts = package_keys.ts_import_bindings(text, newlines)
        return [
            *http_calls.ts_calls(text, newlines, ts),
            *idl_keys.ts_refs(text, newlines, ts),
            *idl_keys.graphql_literals(text, newlines),
            *package_keys.ts_imports(text, newlines, ts),
        ]
    if pf.lang == "python":
        newlines = newline_offsets(text)
        py = package_keys.py_import_bindings(text, newlines)
        return [
            *http_calls.py_calls(text, newlines),
            *idl_keys.py_refs(text, newlines, py),
            *idl_keys.graphql_literals(text, newlines),
            *package_keys.py_imports(text, newlines, py),
        ]
    if pf.lang == "go":
        newlines = newline_offsets(text)
        go = package_keys.go_import_bindings(text)
        return [
            *http_calls.go_calls(text, newlines),
            *idl_keys.go_refs(text, newlines, go),
            *package_keys.go_imports(text, newlines, go),
        ]
    if pf.lang == "java":
        newlines = newline_offsets(text)
        return [*http_calls.java_calls(text, newlines), *java_clients.client_calls(pf)]
    if pf.lang == "proto":
        return idl_keys.proto_defs(pf)
    if pf.lang == "thrift":
        return idl_keys.thrift_defs(pf, text)
    if pf.lang == "graphql":
        return [*idl_keys.graphql_defs(pf, text), *idl_keys.graphql_ops(text)]
    return []


def contract_facets(pf: ParsedFile, path: str) -> list[Facet]:
    """The contract facts of one file, ordinals 1..n per kind in source order, capped."""
    if _skipped(path, len(pf.source)):
        return []
    found = _found(pf, path, pf.source.decode("utf-8", "replace"))
    seen: set[tuple[str, str, int]] = set()
    ordinals: Counter[str] = Counter()
    out: list[Facet] = []
    for f in sorted(found, key=lambda f: f.line):  # stable: same-line facts keep their order
        key = (f.kind, f.name, f.line)
        if len(f.name) > MAX_NAME or key in seen:
            continue
        if f.kind == PKG_IMPORT and ordinals[PKG_IMPORT] >= MAX_IMPORTS_PER_FILE:
            continue
        seen.add(key)
        ordinals[f.kind] += 1
        out.append(dataclasses.replace(f, ordinal=ordinals[f.kind]))
        if len(out) == MAX_FACETS_PER_FILE:
            break
    return out
