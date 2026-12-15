"""The filter an erasure's document statements carry for legal holds, as values: each
mode's fragment and parameters per table kind, which documents and originals each mode
keeps, and the fallback to `outside` when the held lists do not fit HELD_PARAMS bound
parameters."""

from __future__ import annotations

from collections.abc import Iterable, Sequence
from typing import Any

from server.core import ch_params
from server.erasure.domain.held_scope import (
    HELD_PARAMS,
    DocFilter,
    HeldScope,
    include,
)


def _one_each(values: Sequence[Any]) -> Iterable[Sequence[Any]]:
    """A chunker that binds one value per parameter."""
    return [[v] for v in values]


SCOPE = HeldScope(
    namespaces=("legal",),
    docs=(("legal", "doc://a", "planning"), ("legal", "doc://b", "")),
    doc_keys=(11, 12),
    version_ids=(21,),
    blobs=(("legal", "sha-held"),),
    erasable_blobs=(("legal", "sha-free"),),
)


def test_exclude_skips_each_held_list_by_its_column() -> None:
    f = SCOPE.exclusion(ch_params.chunks)
    assert f is not None and f.mode == "exclude"
    sql, params = f.predicate("doc")
    assert sql == " AND cityHash64(namespace, source_uri) NOT IN {f_d0:Array(UInt64)}"
    assert params == {"f_d0": [11, 12]}
    sql, params = f.predicate("version")
    assert sql == " AND version_id NOT IN {f_v0:Array(UInt64)}" and params == {"f_v0": [21]}
    # An original goes outside the held namespaces, and inside only when erasable.
    sql, params = f.predicate("blob", sha="sha")
    assert sql == (
        " AND (namespace NOT IN {f_ns:Array(String)}"
        " OR (namespace, sha) IN {f_b0:Array(Tuple(String, String))})"
    )
    assert params == {"f_ns": ["legal"], "f_b0": [("legal", "sha-free")]}
    assert f.predicate("pending") == ("", {})


def test_exclude_with_nothing_held_binds_nothing_but_the_namespaces() -> None:
    f = HeldScope(namespaces=("legal",)).exclusion(ch_params.chunks)
    assert f is not None
    assert f.predicate("doc") == ("", {})
    sql, params = f.predicate("blob")
    assert sql == " AND (namespace NOT IN {f_ns:Array(String)})"
    assert params == {"f_ns": ["legal"]}


def test_lists_past_held_params_fall_back_to_outside() -> None:
    many = HeldScope(namespaces=("legal",), doc_keys=tuple(range(HELD_PARAMS + 1)))
    assert many.exclusion(_one_each) is None
    fits = HeldScope(namespaces=("legal",), doc_keys=tuple(range(HELD_PARAMS)))
    f = fits.exclusion(_one_each)
    assert f is not None and len(f.doc_keys) == HELD_PARAMS
    sql, _ = f.predicate("doc")
    assert sql.count("NOT IN") == HELD_PARAMS
    out = many.outside()
    assert out.predicate("doc") == (
        " AND namespace NOT IN {f_ns:Array(String)}",
        {"f_ns": ["legal"]},
    )
    assert out.predicate("version")[0] == out.predicate("blob")[0]
    assert out.predicate("pending") == ("", {})


def test_include_keeps_to_what_it_names() -> None:
    f = include(ch_params.chunks, [("legal", "doc://a")], [11], [21, 22], [("legal", "s")])
    assert f is not None and f.mode == "include"
    sql, params = f.predicate("doc")
    assert sql == " AND (cityHash64(namespace, source_uri) IN {f_d0:Array(UInt64)})"
    assert params == {"f_d0": [11]}
    assert f.predicate("version") == (
        " AND (version_id IN {f_v0:Array(UInt64)})",
        {"f_v0": [21, 22]},
    )
    assert f.predicate("blob")[0] == (
        " AND ((namespace, toString(sha256)) IN {f_b0:Array(Tuple(String, String))})"
    )
    # A table holding no document of its own is left alone.
    assert f.predicate("pending") == (" AND 0", {})
    # An empty list names nothing.
    empty = include(ch_params.chunks, [("legal", "doc://a")], [11], [], [])
    assert empty is not None and empty.predicate("version") == (" AND 0", {})
    assert include(_one_each, [], list(range(HELD_PARAMS + 1)), [], []) is None


def test_which_documents_and_objects_each_mode_keeps() -> None:
    exclude = SCOPE.exclusion(ch_params.chunks)
    assert exclude is not None
    assert exclude.keeps_document("legal", "doc://a")
    assert not exclude.keeps_document("legal", "doc://free")
    assert not exclude.keeps_document("other", "doc://a")
    assert exclude.keeps_object("legal", "sha-held")
    assert not exclude.keeps_object("legal", "sha-free")
    assert not exclude.keeps_object("other", "sha-held")

    outside = SCOPE.outside()
    assert outside.keeps_document("legal", "doc://free")
    assert outside.keeps_object("legal", "sha-free")
    assert not outside.keeps_object("other", "sha-held")

    page = DocFilter(
        mode="include", blobs=((("legal", "sha-free"),),), docs=(("legal", "doc://free"),)
    )
    assert not page.keeps_document("legal", "doc://free")
    assert page.keeps_document("legal", "doc://a")
    assert not page.keeps_object("legal", "sha-free")
    assert page.keeps_object("legal", "sha-held")


def test_the_scope_keeps_every_original_of_a_held_namespace_but_the_erasable() -> None:
    assert SCOPE.keeps_object("legal", "sha-held")
    assert SCOPE.keeps_object("legal", "sha-unnamed")
    assert not SCOPE.keeps_object("legal", "sha-free")
    assert not SCOPE.keeps_object("other", "sha-held")
    assert HeldScope(namespaces=()).empty() and not SCOPE.empty()
