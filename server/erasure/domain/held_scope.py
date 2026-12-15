"""What an erasure keeps for legal holds, as values: the held documents of its scope, and
the filter a document table's statements carry so they skip them.

A mutation binds no subquery, so the held documents reach a statement as bound lists of
hashes: a document by `cityHash64(namespace, source_uri)`, a chunk version by its
`version_id`, an original by `(namespace, sha)`. A filter is one of three modes:
`exclude` skips the held documents (a saga step whose held lists fit `HELD_PARAMS`
parameters), `outside` skips every held namespace (the first run of a step whose held
lists do not fit), and `include` keeps to the documents it names (a page of a held
namespace's erasable documents after the `outside` run, or the release runner's
documents once their holds are released). docs/architecture/legal-holds.md,
"Erasures and legal holds", has the design.
"""

from __future__ import annotations

from collections.abc import Callable, Iterable, Sequence
from dataclasses import dataclass, field
from typing import Any, Literal

HELD_PARAMS = 4  # not a setting: a mutation binds at most four 64 KiB lists of a kind
ERASABLE_PAGE = 10_000  # not a setting: addresses of one held-namespace page

Kind = Literal["doc", "version", "blob", "pending"]
Mode = Literal["exclude", "include", "outside"]

_DOC = "cityHash64(namespace, source_uri)"
# Cuts a list into lists that each fit one bound parameter (`ch_params.chunks`).
Chunker = Callable[[Sequence[Any]], Iterable[Sequence[Any]]]


class FilterOverflow(Exception):
    """A document list needs more than HELD_PARAMS parameters of a kind: the caller
    halves it and builds a filter for each half."""


def _fitting[T](chunk: Chunker, values: Sequence[T]) -> tuple[tuple[T, ...], ...] | None:
    """`values` cut into bound parameters; None past HELD_PARAMS of them."""
    parts = tuple(tuple(p) for p in chunk(list(values)))
    return parts if len(parts) <= HELD_PARAMS else None


def _ors(terms: Sequence[str]) -> str:
    """` AND (a OR b ...)`, or ` AND 0` with no term: an include filter keeps to what it
    names, and an empty one names nothing."""
    return f" AND ({' OR '.join(terms)})" if terms else " AND 0"


@dataclass(frozen=True, slots=True)
class DocFilter:
    """What a document table's statements skip (`exclude`), keep to (`include`) or leave
    out by namespace (`outside`)."""

    mode: Mode
    doc_keys: tuple[tuple[int, ...], ...] = ()  # chunks of cityHash64(namespace, source_uri)
    # Chunks of loom.chunk_terms version ids, sipHash64(namespace, source_uri, doc_version).
    version_ids: tuple[tuple[int, ...], ...] = ()
    # Chunks of (namespace, sha): under `exclude` the erasable originals of held
    # namespaces, under `include` exactly the filter's documents' originals.
    blobs: tuple[tuple[tuple[str, str], ...], ...] = ()
    # (namespace, source_uri): Postgres, bucket keys and anchor cursors; every include
    # filter carries its documents.
    docs: tuple[tuple[str, str], ...] = ()
    namespaces: tuple[str, ...] = ()  # exclude and outside: the held namespaces
    # `blobs` as one set: a bucket listing asks `keeps_object` once per key.
    _blob_set: frozenset[tuple[str, str]] = field(init=False, repr=False, compare=False)

    def __post_init__(self) -> None:
        object.__setattr__(self, "_blob_set", frozenset(b for part in self.blobs for b in part))

    def predicate(self, kind: Kind, *, sha: str = "toString(sha256)") -> tuple[str, dict[str, Any]]:
        """The fragment (leading ` AND`) and its parameters for a table of `kind`. `sha`
        names an original's hash in the statement (`blob` only): a read over a union that
        aliases the column passes the alias."""
        params: dict[str, Any] = {}
        if kind == "pending":
            return (" AND 0", params) if self.mode == "include" else ("", params)
        if self.mode == "outside":
            params["f_ns"] = list(self.namespaces)
            return " AND namespace NOT IN {f_ns:Array(String)}", params
        lists, column, typ = {
            "doc": (self.doc_keys, _DOC, "Array(UInt64)"),
            "version": (self.version_ids, "version_id", "Array(UInt64)"),
            "blob": (self.blobs, f"(namespace, {sha})", "Array(Tuple(String, String))"),
        }[kind]
        prefix = {"doc": "f_d", "version": "f_v", "blob": "f_b"}[kind]
        names = [f"{prefix}{i}" for i in range(len(lists))]
        params.update({n: list(part) for n, part in zip(names, lists, strict=True)})
        if self.mode == "include":
            return _ors([f"{column} IN {{{n}:{typ}}}" for n in names]), params
        if kind == "blob":
            # Outside the held namespaces every original goes; inside, the erasable ones.
            params["f_ns"] = list(self.namespaces)
            inside = [f"{column} IN {{{n}:{typ}}}" for n in names]
            return (
                f" AND (namespace NOT IN {{f_ns:Array(String)}}"
                f"{''.join(' OR ' + t for t in inside)})",
                params,
            )
        return "".join(f" AND {column} NOT IN {{{n}:{typ}}}" for n in names), params

    def keeps_object(self, namespace: str, sha: str) -> bool:
        """Whether a bucket object of the original (namespace, sha) stays."""
        if self.mode == "outside":
            return namespace in self.namespaces
        named = (namespace, sha) in self._blob_set
        if self.mode == "include":
            return not named
        return namespace in self.namespaces and not named


@dataclass(frozen=True, slots=True)
class HeldScope:
    """The held documents of an erasure's scope, read once per step."""

    namespaces: tuple[str, ...]  # namespaces of the scope with an active hold
    docs: tuple[tuple[str, str, str], ...] = ()  # (namespace, source_uri, source_name)
    doc_keys: tuple[int, ...] = ()  # cityHash64(namespace, source_uri) of `docs`, read with them
    version_ids: tuple[int, ...] = ()  # chunk versions of the held documents
    blobs: tuple[tuple[str, str], ...] = ()  # originals the held heads name
    # Originals in held namespaces an erasable head names and no held head does: the only
    # originals of a held namespace the erasure deletes.
    erasable_blobs: tuple[tuple[str, str], ...] = ()
    _erasable_set: frozenset[tuple[str, str]] = field(init=False, repr=False, compare=False)

    def __post_init__(self) -> None:
        object.__setattr__(self, "_erasable_set", frozenset(self.erasable_blobs))

    def empty(self) -> bool:
        return not self.namespaces

    def keeps_object(self, namespace: str, sha: str) -> bool:
        """Whether the erasure keeps a bucket object of the original (namespace, sha):
        in a held namespace, every original but those only erasable documents name."""
        return namespace in self.namespaces and (namespace, sha) not in self._erasable_set

    def exclusion(self, chunk: Chunker) -> DocFilter | None:
        """The `exclude` filter of the held documents, each list cut into bound parameters
        by `chunk` (`ch_params.chunks`); None when a list needs more than HELD_PARAMS of
        them (about 10,000 held documents or 2,800 erasable originals): the step then runs
        `outside` and a page at a time."""
        keys = _fitting(chunk, sorted(set(self.doc_keys)))
        versions = _fitting(chunk, sorted(set(self.version_ids)))
        blobs = _fitting(chunk, sorted(set(self.erasable_blobs)))
        if keys is None or versions is None or blobs is None:
            return None
        return DocFilter(
            mode="exclude",
            doc_keys=keys,
            version_ids=versions,
            blobs=blobs,
            docs=tuple((ns, uri) for ns, uri, _ in self.docs),
            namespaces=self.namespaces,
        )

    def outside(self) -> DocFilter:
        return DocFilter(mode="outside", namespaces=self.namespaces)


def include(
    chunk: Chunker,
    docs: Sequence[tuple[str, str]],
    doc_keys: Sequence[int],
    version_ids: Sequence[int],
    blobs: Sequence[tuple[str, str]],
) -> DocFilter | None:
    """The `include` filter of exactly `docs`, with their keys, chunk versions and the
    originals only they name; None when a list needs more than HELD_PARAMS parameters."""
    keys = _fitting(chunk, sorted(set(doc_keys)))
    versions = _fitting(chunk, sorted(set(version_ids)))
    parts = _fitting(chunk, sorted(set(blobs)))
    if keys is None or versions is None or parts is None:
        return None
    return DocFilter(
        mode="include", doc_keys=keys, version_ids=versions, blobs=parts, docs=tuple(docs)
    )
