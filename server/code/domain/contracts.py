"""Contract facts: the keys that tie a call in one repository to what another repository
defines or publishes. They are stored in `loom.code_contract_facets`, never in
`loom.code_test_facets`, whose readers (`code.tests_for`, the closest-test scoring)
must not see them.

The names are spelled so that a match is one `name IN keys` probe:

- `http_call`: a client call's `M /p` (an absolute path), `~M /p` (that path with its
  leading segments dropped) and `^M /p` (a path whose base URL is unknown, so the
  visible part is a tail of the real one). A route's `route_query_keys` meet a `~` row
  only with the route's full path and a `^` row only with the route's tails, so no
  derived spelling meets another derived one.
- `idl_def` / `idl_ref`: `<scheme>:<package>.<Tail>` and `~<scheme>:<last k
  components>.<Tail>` (`idl_names`).
- `pkg_export`: `<eco>:<package>` at the manifest; `pkg_import`:
  `<eco>:<package>#<Name>` at the import. A target's own keys are composed from its
  path and name at query time (`package_keys`).

At query time a target definition's keys (`target_keys_at`) are matched against the
other repositories' calls, references and imports, and a group's providers and
consumers fold into the edges between its members (`edge_owners`, `fold_edges`).
"""

from __future__ import annotations

import posixpath
import re
from collections import Counter
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass
from typing import Any, Final, Literal

from server.code.domain.index.test_gate import is_test_path

HTTP_CALL = "http_call"
IDL_DEF = "idl_def"
IDL_REF = "idl_ref"
PKG_EXPORT = "pkg_export"
PKG_IMPORT = "pkg_import"
# The server side of an HTTP contract, a test facet (`loom.code_test_facets`).
HTTP_ROUTE = "http_route"

# The facet kinds `loom.code_contract_facets` holds: an HTTP client call, an IDL definition
# and a reference to it, a published package and an import from one. The server side of an
# HTTP contract is the `http_route` test facet, which stays in `loom.code_test_facets`.
CONTRACT_FACET_KINDS: frozenset[str] = frozenset(
    {HTTP_CALL, IDL_DEF, IDL_REF, PKG_EXPORT, PKG_IMPORT}
)

# The bounds of a file's contract rows. Changing one renames or drops stored rows.
MAX_FACETS_PER_FILE = 200  # not a setting: the rows stored per file
MAX_IMPORTS_PER_FILE = 100  # not a setting: the `pkg_import` rows among them
MAX_NAME = 200  # not a setting: a longer name stores no row
MAX_IDL_SUFFIX_DEPTH = 4  # not a setting: package components a `~` IDL row keeps
MAX_CALL_SUFFIXES = 3  # not a setting: `~` rows per absolute call path
MAX_PATH_SEGMENTS = 16  # not a setting: a call path of more segments stores no row

# not a setting: the cross-repository leg's request holds at most this many keys
MAX_TARGET_KEYS = 400
# not a setting: the sites the `cross_repo` block shows per member, which the repository
# groups page states; the match reads one more to know when it cut some
PER_MEMBER = 10
# not a setting: the edges of a group are folded over at most this many provider keys
MAX_EDGE_KEYS = 20_000
# not a setting: the edge read's prefix terms, one key range each
MAX_EDGE_PACKAGES = 50

# The contract a consumer row matched: a route (`http_call`), an IDL type or method
# (`idl_ref`) or a published package's symbol (`pkg_import`).
Match = Literal["http_route", "idl", "package_export"]
MATCH_ROUTE: Final = "http_route"
MATCH_IDL: Final = "idl"
MATCH_PACKAGE: Final = "package_export"
CONSUMER_KINDS: tuple[str, ...] = (HTTP_CALL, IDL_REF, PKG_IMPORT)

METHODS = ("GET", "POST", "PUT", "PATCH", "DELETE", "HEAD", "OPTIONS")
ANY_METHOD = "ANY"

# The languages whose files carry contract facts, and the manifests that publish a
# package. `TS_LANGS` mirrors `ingest_parse.TS_LANGS`, written out because a domain
# module imports no app module. `vue`, `svelte`, `astro` and `angular_template` are the
# languages a file parsed as TypeScript has by its path alone, which the backfill
# selects by.
TS_LANGS: frozenset[str] = frozenset({"typescript", "javascript"})
CONTRACT_LANGS: frozenset[str] = TS_LANGS | frozenset(
    {"python", "go", "proto", "thrift", "graphql"} | {"vue", "svelte", "astro", "angular_template"}
)
MANIFESTS: frozenset[str] = frozenset({"package.json", "pyproject.toml", "go.mod"})

HOLE = "{}"
_PLACEHOLDER_RE = re.compile(
    r"\$\{[^{}]*\}|\{[^{}/]*\}|<[^<>]+>|:[A-Za-z_]\w*|\*[A-Za-z_]\w*|%[sdvq]"
)
_SCHEME_HOST_RE = re.compile(r"^(?:https?:)?//[^/?#]*")
_LEADING_HOLES_RE = re.compile(r"^(?:\{\})+(?=/)")
_SLASHES_RE = re.compile(r"/{2,}")
_QUERY_RE = re.compile(r"[?#]")
_ASSET_EXTS = (".png", ".jpg", ".svg", ".css", ".js", ".ico", ".html", ".map")

# ecosystem -> (manifest basename, source extensions)
_ECOSYSTEMS: dict[str, tuple[str, tuple[str, ...]]] = {
    "npm": ("package.json", (".ts", ".tsx", ".js", ".jsx", ".mjs", ".cjs")),
    "pypi": ("pyproject.toml", (".py",)),
    "go": ("go.mod", (".go",)),
}


def is_contract_path(path: str, lang: str) -> bool:
    """Whether a file can state a contract fact: a file of a contract language or a
    package manifest. Every such file is key-diffed on ingest, so one that loses its
    last fact loses its rows."""
    return lang in CONTRACT_LANGS or posixpath.basename(path) in MANIFESTS


def _clean(path: str) -> str:
    """Query and fragment dropped, `//` collapsed, the trailing `/` stripped (root
    stays `/`)."""
    path = _SLASHES_RE.sub("/", _QUERY_RE.split(path, maxsplit=1)[0])
    return path.rstrip("/") or "/"


def _segments(path: str) -> list[str]:
    return [s for s in path.split("/") if s]


def _has_literal(segments: Sequence[str]) -> bool:
    return any(s.replace(HOLE, "") for s in segments)


def normalise_route(path: str) -> str:
    """A route path in the shape calls are stored in: scheme, host, query and fragment
    dropped; `{x}`, `:x`, `<t:x>`, `${…}`, `*x` and printf verbs become `{}`; `//`
    collapsed; a leading `/` and no trailing one (root stays `/`)."""
    path = _SCHEME_HOST_RE.sub("", _PLACEHOLDER_RE.sub(HOLE, path.strip()))
    return _clean(path if path.startswith("/") else "/" + path)


def _method(method: str) -> str:
    upper = method.upper()
    return upper if upper in METHODS else ANY_METHOD


def call_names(method: str, raw: str) -> list[tuple[str, float]]:
    """The stored spellings, with their confidence, of a client call of `method` on the
    URL `raw` as written (placeholders for what is not literal): `M /p` at 1.0 and up to
    three `~M /tail` at 0.6 for an absolute path, `^M /p` at 0.8 for a path after an
    unknown base; none for a URL with no usable path."""
    text = _PLACEHOLDER_RE.sub(HOLE, raw.strip())
    absolute = True
    if host := _SCHEME_HOST_RE.match(text):
        text = text[host.end() :] or "/"
    elif not text.startswith("/"):
        absolute = False
        if holes := _LEADING_HOLES_RE.match(text):
            text = text[holes.end() :]
        elif "/" in text:
            text = "/" + text
        else:
            return []
    path = _clean(text)
    segments = _segments(path)
    if (
        not segments
        or not _has_literal(segments)
        or len(segments) > MAX_PATH_SEGMENTS
        or len(path) > MAX_NAME
        or segments[-1].lower().endswith(_ASSET_EXTS)
    ):
        return []
    verb = _method(method)
    if not absolute:
        return [(f"^{verb} {path}", 0.8)]
    out = [(f"{verb} {path}", 1.0)]
    for k in range(1, MAX_CALL_SUFFIXES + 1):
        tail = segments[k:]
        if len(tail) < 2 or not _has_literal(tail):
            break
        out.append((f"~{verb} /{'/'.join(tail)}", 0.6))
    return out


def route_query_keys(route_name: str) -> list[str]:
    """The `http_call` names that call the route `route_name` (`<METHOD> <path>`, as the
    route facets store it): the exact and `~` spellings of its full path, and the `^`
    spellings of the path and of each tail with two segments and a literal one. `ANY`
    on either side meets every method; `PAGE` and `WS` routes take no HTTP call."""
    verb, _, raw = route_name.partition(" ")
    verb = verb.upper()
    if verb in ("PAGE", "WS") or not raw.strip():
        return []
    path = normalise_route(raw)
    segments = _segments(path)
    tails = [path] + [
        "/" + "/".join(segments[k:])
        for k in range(1, len(segments) - 1)
        if _has_literal(segments[k:])
    ]
    methods = [*METHODS, ANY_METHOD] if verb == ANY_METHOD else [verb, ANY_METHOD]
    keys: list[str] = []
    for m in methods:
        keys += [f"{m} {path}", f"~{m} {path}", *(f"^{m} {t}" for t in tails)]
    return keys


def idl_names(
    scheme: str, comps: Sequence[str], tail: str, *, every_suffix: bool
) -> list[tuple[str, float]]:
    """`<scheme>:<comps…>.<tail>` (`<scheme>:<tail>` with no comps) at 1.0 and the
    suffix rows `~<scheme>:<last k comps>.<tail>` at 0.7, from k = min(len(comps), 4):
    down to 2 for a reference (`every_suffix`), that one alone for a definition. A
    reference under a longer path meets a definition through the definition's suffix
    row; a one-component package matches exactly only."""
    parts = [c for c in comps if c]
    out = [(f"{scheme}:{'.'.join([*parts, tail])}", 1.0)]
    deepest = min(len(parts), MAX_IDL_SUFFIX_DEPTH)
    lowest = 2 if every_suffix else max(deepest, 2)
    out += [
        (f"~{scheme}:{'.'.join([*parts[-k:], tail])}", 0.7) for k in range(deepest, lowest - 1, -1)
    ]
    return out


def package_keys(
    path: str, symbol: str, owner: str, exports: Sequence[tuple[str, str]]
) -> list[str]:
    """The `pkg_import` names that import the symbol `symbol` (or, for a method, its
    class `owner`; '' otherwise) defined at `path`. `exports` are the (manifest path,
    `pkg_export` name) pairs of the symbol's namespace; the nearest manifest whose
    directory holds `path` and whose ecosystem fits the file decides. A Python module
    is also keyed under each parent package (a re-export); a Go name only when it is
    exported."""
    eco = next((e for e, (_m, exts) in _ECOSYSTEMS.items() if path.endswith(exts)), "")
    if not eco:
        return []
    manifest = _ECOSYSTEMS[eco][0]
    found: tuple[str, str] | None = None
    for mpath, export in exports:
        mdir = posixpath.dirname(mpath)
        if (
            posixpath.basename(mpath) == manifest
            and export.startswith(f"{eco}:")
            and (not mdir or path.startswith(mdir + "/"))
            and (found is None or len(mdir) > len(found[0]))
        ):
            found = (mdir, export.removeprefix(f"{eco}:"))
    if found is None:
        return []
    mdir, package = found
    name = owner or symbol
    rel = path[len(mdir) + 1 :] if mdir else path
    if eco == "npm":
        return [f"npm:{package}#{name}"]
    if eco == "go":
        sub = posixpath.dirname(rel)
        return (
            [f"go:{package}/{sub}#{name}" if sub else f"go:{package}#{name}"]
            if name[:1].isupper()
            else []
        )
    parts = rel.removeprefix("src/").removesuffix(".py").split("/")
    if parts[-1] == "__init__":
        parts.pop()
    return [f"pypi:{'.'.join(parts[:k])}#{name}" for k in range(len(parts), 0, -1)]


def symbol_and_owner(row: Mapping[str, Any]) -> tuple[str, str]:
    """A definition row's simple name and, for a member, its class: the last and the
    second-to-last `::` component of its qualified name. A `method` row is a member, and
    so is a parser row with an enclosing scope (`mod::Class::method`), which the fast
    tier stores as a `function`. A Java row spells its members after a `.`
    (`scope::Outer.Inner.run`): its class is the innermost type of that chain, `Inner`."""
    parts = str(row.get("qualified_name") or "").split("::")
    if str(row.get("path") or "").endswith(".java"):
        chain = parts[-1].split(".") if len(parts) > 1 else [""]
        owner = chain[-2] if len(chain) > 1 else ""
        return str(row.get("name") or "") or chain[-1], owner
    name = str(row.get("name") or "") or parts[-1]
    member = len(parts) > 2 or (str(row.get("kind") or "") == "method" and len(parts) > 1)
    return name, parts[-2] if member else ""


def target_keys_at(
    targets: Sequence[Mapping[str, Any]],
    facets: Sequence[Mapping[str, Any]],
    exports: Sequence[tuple[str, str]],
) -> tuple[list[str], list[str], list[str]]:
    """The consumer keys of `targets` (definition rows: path, qualified_name, kind,
    start_line, end_line), each list in first-seen order: the `route_query_keys` of every
    `http_route` facet inside a target's span, the `idl_def` names stored at a target's
    first line (the exact and `~` rows are the provider's keys), and the `package_keys`
    of each target under `exports` outside a test file, which no repository imports."""
    by_path: dict[str, list[Mapping[str, Any]]] = {}
    for f in facets:
        by_path.setdefault(str(f["path"]), []).append(f)
    routes: list[str] = []
    idl: list[str] = []
    packages: list[str] = []
    for t in targets:
        path = str(t.get("path") or "")
        start = int(t.get("start_line") or 0)
        end = max(start, int(t.get("end_line") or 0))
        for f in by_path.get(path, ()):
            line, name = int(f["line"]), str(f["name"])
            if f["facet_kind"] == HTTP_ROUTE and start <= line <= end:
                routes += route_query_keys(name)
            elif f["facet_kind"] == IDL_DEF and line == start:
                idl.append(name)
        if not is_test_path(path):
            packages += package_keys(path, *symbol_and_owner(t), exports)
    return routes, idl, packages


def capped_keys(
    routes: Iterable[str], idl: Iterable[str], packages: Iterable[str]
) -> tuple[dict[str, Match], bool]:
    """Consumer key -> match, IDL first, then routes, then packages, a key keeping its
    first match, at most `MAX_TARGET_KEYS`; and whether the cap left a key out. A
    definition has a few IDL names, and a route its path's spellings for each of 2
    methods (8 for `ANY`), tens of keys, so the cap cuts routes first."""
    keys: dict[str, Match] = {}
    ordered: tuple[tuple[Match, Iterable[str]], ...] = (
        (MATCH_IDL, idl),
        (MATCH_ROUTE, routes),
        (MATCH_PACKAGE, packages),
    )
    for match, names in ordered:
        for name in names:
            if name in keys:
                continue
            if len(keys) >= MAX_TARGET_KEYS:
                return keys, True
            keys[name] = match
    return keys, False


@dataclass(frozen=True)
class ContractEdge:
    """Consumer sites in one member of a contract another member provides."""

    src_ns: str  # the consumer: holds the call, reference or import
    dst_ns: str  # the provider: holds the route, definition or export
    kind: Match
    # The provider's key as shown: a route `GET /v1/orders/{}`, an exact IDL name, or a
    # package `npm:@acme/sdk`.
    key: str
    count: int  # consumer sites, a site one (path, line) however many of its names match


# A provider key's owners: (provider namespace, match, display key), each once
Owners = dict[str, list[tuple[str, Match, str]]]


def _display_rank(name: str) -> tuple[bool, int, str]:
    """How an exact IDL name ranks as the name its definition is shown by: a Go import
    path (`option go_package`) last, then the shortest, then by name. A proto message
    shows its package form, a Thrift definition its shortest scope."""
    return "/" in name, len(name), name


def edge_owners(provider: Sequence[Mapping[str, Any]]) -> tuple[Owners, dict[str, list[str]], bool]:
    """(consumer key -> its providers, package -> the namespaces publishing it, capped)
    from provider rows (namespace, facet_kind, name, path, line): each route's
    `route_query_keys` shown as its normalised route, each `idl_def` name, exact or `~`,
    shown as the one exact name (`_display_rank`) of the definition at its path and line,
    each `pkg_export` name. Two members providing one key both own it. Past
    `MAX_EDGE_KEYS` keys the rest are dropped and `capped` is set."""
    exact: dict[tuple[str, str, int], str] = {}
    for r in provider:
        name = str(r["name"])
        if r["facet_kind"] == IDL_DEF and not name.startswith("~"):
            at = (str(r["namespace"]), str(r["path"]), int(r["line"]))
            exact[at] = min(exact.get(at, name), name, key=_display_rank)
    owners: Owners = {}
    packages: dict[str, list[str]] = {}
    capped = False
    for r in provider:
        ns, kind, name = str(r["namespace"]), str(r["facet_kind"]), str(r["name"])
        if kind == PKG_EXPORT:
            packages.setdefault(name, []).append(ns)
            continue
        owner: tuple[str, Match, str]
        if kind == HTTP_ROUTE:
            verb, _, raw = name.partition(" ")
            owner = (ns, MATCH_ROUTE, f"{verb.upper()} {normalise_route(raw)}")
            keys = route_query_keys(name)
        else:
            owner = (ns, MATCH_IDL, exact.get((ns, str(r["path"]), int(r["line"])), name))
            keys = [name]
        for key in keys:
            held = owners.get(key)
            if held is None:
                if len(owners) >= MAX_EDGE_KEYS:
                    capped = True
                    continue
                held = owners[key] = []
            if owner not in held:
                held.append(owner)
    return owners, packages, capped


def edge_packages(packages: Mapping[str, list[str]]) -> tuple[list[str], bool]:
    """The packages the edge read asks for: the `MAX_EDGE_PACKAGES` published by the
    most members, then by name; and whether the rest were cut."""
    ranked = sorted(packages, key=lambda p: (-len(packages[p]), p))
    return ranked[:MAX_EDGE_PACKAGES], len(ranked) > MAX_EDGE_PACKAGES


def _publisher(imported: str, packages: Mapping[str, list[str]]) -> str | None:
    """The longest of `packages` that `imported` (`<eco>:<module>`, a `pkg_import` name
    before its `#`) is in: itself, or one it extends at a module boundary, `.` for pypi
    and `/` otherwise, so `pypi:acme_sdk.client` is in `pypi:acme_sdk` and
    `go:github.com/acme/apis/gen/v1` in `go:github.com/acme/apis`; None when none holds it."""
    sep = "." if imported.startswith("pypi:") else "/"
    while imported not in packages:
        imported, cut, _ = imported.rpartition(sep)
        if not cut:
            return None
    return imported


def fold_edges(
    consumer: Iterable[Mapping[str, Any]],
    owners: Owners,
    packages: Mapping[str, list[str]],
    repo_keys: Mapping[str, str],
    *,
    limit: int,
) -> list[ContractEdge]:
    """The edges from consumer site counts (namespace, facet_kind, names, sites), `names`
    the matched names its sites hold: a call or a reference goes to each owner of any of
    its names, an import to each member publishing the package its module is in
    (`_publisher`), and a site counts once on an edge however many of its names lead there.
    A member's edge to itself, or to a member indexing the same repository (`repo_keys`),
    is dropped. Sorted by sites, then (src, dst, key); the first `limit`."""
    sites: Counter[tuple[str, str, Match, str]] = Counter()
    for r in consumer:
        src, names, n = str(r["namespace"]), [str(x) for x in r["names"]], int(r["sites"])
        to: set[tuple[str, Match, str]]
        if r["facet_kind"] == PKG_IMPORT:
            held = {_publisher(x.split("#", 1)[0], packages) for x in names}
            to = {
                (dst, MATCH_PACKAGE, package)
                for package in held
                if package is not None
                for dst in packages[package]
            }
        else:
            to = {owner for x in names for owner in owners.get(x, ())}
        for dst, kind, key in to:
            if dst != src and repo_keys.get(dst, dst) != repo_keys.get(src, src):
                sites[(src, dst, kind, key)] += n
    ranked = sorted(sites.items(), key=lambda kv: (-kv[1], kv[0][0], kv[0][1], kv[0][3]))
    return [ContractEdge(src, dst, kind, key, n) for (src, dst, kind, key), n in ranked[:limit]]
