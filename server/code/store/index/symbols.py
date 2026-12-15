"""Reads over loom.code_symbols and its name / id projections: symbol
lookup by name, id, signature or path, outlines, and the defining chunk
hash of a symbol.
"""

from __future__ import annotations

from collections.abc import Iterator
from itertools import zip_longest
from typing import Any

from clickhouse_connect.driver.binding import format_bind_value

from server.code.domain.index.compiler_tiers import TIERS
from server.code.domain.index.state import SCIP_STALE_PREFIX
from server.code.domain.index.test_gate import TEST_PATH_PATTERN
from server.code.store.index.base import CodeRepoBase
from server.code.store.index.sql import _batched, _hex, like_contains
from server.code.store.index.symbol_rank import (
    SYMBOL_GENERATED_PATH_RE,
    SYMBOL_NOISE_PATH_RE,
    _prefer_scip,
    collapse_outline_rows,
    demote_generated_paths,
    demote_member_rows,
    demote_noise_paths,
    return_type_from_signature,
)
from server.core.ch_params import FIELD_BYTES, chunks, chunks_multi, rendered_width

NameCandidates = dict[str, list[tuple[str, str, str]]]
# The kinds `functions_for_paths` reads unless asked for others.
FUNCTION_KINDS: tuple[str, ...] = ("function", "method", "fixture")

# The callers note names three marked paths; a bounded read returns one more, so the
# note can tell whether there are others.
STALE_SHOWN = 3
STALE_SAMPLE = STALE_SHOWN + 1
# Paths whose rows spell a member after a `.` (Java's and Scala's `<scope>::Type.member`)
_DOT_MEMBER_PATH = r"\.(java|scala|sc)$"
# The kinds of a `.` member there, the JVM lanes': the objects and columns a Java file's
# SQL creates are named under the file's scope too (`<scope>::Analytics.events`), so a
# Scala type alias (`type`) is left out with SQL's `CREATE TYPE`; it has no callers to
# fold. A SQL `CREATE FUNCTION` is a `function` too, but its signature is
# `function <name>`, where a Java method's is its parameter list, a Scala method's its
# type and parameter lists (empty for `def total: Long`), and the compiler tier's a JVM
# descriptor
_DOT_MEMBER_KINDS = ("class", "interface", "enum", "record", "function")


def _marks_in_force(keys: str) -> str:
    """The paths of the non-empty `SCIP_STALE_PREFIX` rows whose `state_key` matches
    `keys`. Only a build that writes marks empties one, when its apply of the file has
    landed every round (`_mark_stale`): a build that predates the marks leaves the mark
    counting, and it ends when this build applies the file."""
    return f"""
        -- `scip_stale:<tier>:<path>`; a path may hold ':' itself
        SELECT arrayStringConcat(arraySlice(splitByChar(':', state_key), 3), ':') AS path
        FROM loom.code_index_state FINAL
        WHERE org = {{org:String}} AND namespace = {{ns:String}}
          AND {keys} AND state_value != ''
    """


def _stale_read_groups(paths: list[str]) -> Iterator[list[str]]:
    """`paths` grouped so one statement's two list parameters each render within
    `FIELD_BYTES`: the paths, and every path's mark under each tier. The marks list is
    the larger — a mark a path for each tier, each prefixed — and it is the one a round
    of long paths pushes past the field's bound. Both are cut together because a mark
    answers for its own path: a mark bound in another statement reads that path fresh
    here."""
    return chunks_multi(
        paths,
        widths=lambda p: (
            rendered_width(p),
            sum(rendered_width(f"{SCIP_STALE_PREFIX}{t.producer}:{p}") for t in TIERS),
        ),
    )


def _concat_key_parts(refs: list[str]) -> str:
    """Keep each concatenation small even for a name spanning thousands of fields."""
    while len(refs) > 1:
        groups = [refs[i : i + 64] for i in range(0, len(refs), 64)]
        refs = [f"concat({', '.join(group)})" if len(group) > 1 else group[0] for group in groups]
    return refs[0]


def _reconcile_key_match(keys: list[tuple[str, str]]) -> tuple[str, dict[str, Any]]:
    """Keep a large single key exact without putting it in one HTTP form field."""
    if len(keys) != 1 or len(format_bind_value(keys).encode()) <= FIELD_BYTES:
        return "(qualified_name, symbol_id) IN {keys:Array(Tuple(String, String))}", {"keys": keys}
    params: dict[str, Any] = {}
    columns: list[str] = []
    # Hex parts can split a UTF-8 sequence: concat restores its exact bytes before
    # the String comparison. Quotes still fit inside the field budget.
    part_bytes = FIELD_BYTES // 2 - 1
    for column, value in enumerate(keys[0]):
        raw = value.encode()
        refs: list[str] = []
        for i in range(0, max(1, len(raw)), part_bytes):
            name = f"rk{column}_{i // part_bytes}"
            params[name] = raw[i : i + part_bytes].hex()
            refs.append(f"unhex({{{name}:String}})")
        columns.append(_concat_key_parts(refs))
    return f"(qualified_name, symbol_id) = ({', '.join(columns)})", params


class SymbolsMixin(CodeRepoBase):
    """Symbol definitions, both tiers."""

    async def return_types_for_qualified(
        self, org: str, ns: str, qualified_names: list[str]
    ) -> dict[str, str]:
        """qualified_name -> the type the function returns: the
        `return_type` column when the parser wrote one, else the return
        annotation carried in `signature` (`(o: Opts): ClickHouseClient`,
        `Promise<T>` → T). One keyed read on the sort prefix
        `(org, namespace, tier, qualified_name)`; newest version decides,
        tombstoned rows are out."""
        if not qualified_names:
            return {}
        rows = await self._ch.query_all(
            """
            SELECT qualified_name,
                   argMax(return_type, version) AS rt,
                   argMax(signature, version) AS sig,
                   argMax(tombstoned_at IS NULL, version) AS is_live
            FROM loom.code_symbols
            WHERE org = {org:String} AND namespace = {ns:String}
              AND tier = 'treesitter'
              AND qualified_name IN {qns:Array(String)}
            GROUP BY qualified_name
            HAVING is_live = 1
            """,
            {"org": org, "ns": ns, "qns": sorted(set(qualified_names))},
        )
        out: dict[str, str] = {}
        for r in rows:
            rt = str(r["rt"] or "") or return_type_from_signature(str(r["sig"] or ""))
            if rt:
                out[str(r["qualified_name"])] = rt
        return out

    async def declared_types_for_symbols(
        self, org: str, ns: str, keys: list[tuple[str, str]]
    ) -> dict[tuple[str, str], tuple[str, str]]:
        """Declared types of the exact live parser-tier definitions selected by a binding."""
        out: dict[tuple[str, str], tuple[str, str]] = {}
        for batch in _batched(keys, 500):
            key_match, key_params = _reconcile_key_match(batch)
            rows = await self._ch.query_all(
                f"""
                SELECT qualified_name, symbol_id, path, return_type
                FROM loom.code_symbols FINAL
                WHERE org = {{org:String}} AND namespace = {{ns:String}}
                  AND tier = 'treesitter' AND {key_match}
                  AND tombstoned_at IS NULL AND return_type != ''
                """,
                {"org": org, "ns": ns, **key_params},
            )
            out.update(
                {
                    (str(r["qualified_name"]), str(r["symbol_id"])): (
                        str(r["path"]),
                        str(r["return_type"]),
                    )
                    for r in rows
                }
            )
        return out

    async def live_symbols_for_path(
        self, org: str, ns: str, path: str, tier: str
    ) -> list[dict[str, Any]]:
        """The reconcile columns of one path's live symbols: key, span, kind,
        signature — what ingest compares a parse against.

        `path` is not in the sort key (org, namespace, tier, qualified_name,
        symbol_id). Under FINAL the path skip index selects its granules and
        ClickHouse then re-expands the selection to every granule that
        shares their key range (PrimaryKeyExpand), so a `SELECT * FINAL`
        reads 229k rows / 72 MB per file. Two reads instead: key
        discovery WITHOUT FINAL, where the skip index prunes for real (41k
        rows / 4 MB), then the authoritative FINAL read restricted to those
        keys, which the primary index serves from their granules (12.9 MB
        with every column; the pruning, not the column list, is the saving
        here). A key whose newest version is tombstoned or lives at
        another path drops out in the second read. Full rows: the ingest
        mirrors them into tombstones and moved versions."""
        cand = await self._ch.query_all(
            """
            SELECT DISTINCT qualified_name, symbol_id
            FROM loom.code_symbols
            WHERE org = {org:String} AND namespace = {ns:String}
              AND tier = {tier:String} AND path = {path:String}
            """,
            {"org": org, "ns": ns, "path": path, "tier": tier},
        )
        keys = [(str(r["qualified_name"]), str(r["symbol_id"])) for r in cand]
        out: list[dict[str, Any]] = []
        for batch in _batched(keys, 1000):
            key_match, key_params = _reconcile_key_match(batch)
            out.extend(
                await self._ch.query_all(
                    f"""
                SELECT * FROM loom.code_symbols FINAL
                WHERE org = {{org:String}} AND namespace = {{ns:String}}
                  AND tier = {{tier:String}}
                  AND {key_match}
                  AND path = {{path:String}} AND tombstoned_at IS NULL
                """,
                    {"org": org, "ns": ns, "path": path, "tier": tier, **key_params},
                )
            )
        return out

    async def symbol_names_for_paths(
        self,
        org: str,
        ns: str,
        paths: list[str],
        *,
        limit: int = 200,
    ) -> list[dict[str, Any]]:
        """The names and kinds of the live symbols defined in `paths` — the
        repository's own vocabulary for the files the nearest cards point
        at. One read of two small columns, keyed by path; no bodies, no
        signatures. At most `limit` rows, in name order: the same rows on
        every read, and a name the cut keeps has its row from each file."""
        if not paths:
            return []
        # No FINAL — on SharedReplacingMergeTree a FINAL read keyed by a
        # non-key column (path; the key leads with tier and qualified_name)
        # scans the namespace's rows: 975k rows and 184 MB per call on the
        # ClickHouse repository against 9.5 MB for this shape, which picks
        # the latest version per symbol row itself with the null-safe
        # liveness idiom `argMax(tombstoned_at IS NULL, version)`.
        return await self._ch.query_all(
            """
            SELECT name, kind, path
            FROM (
                SELECT tier, qualified_name, symbol_id, name, kind, path,
                       argMax(tombstoned_at IS NULL, version) AS is_live
                FROM loom.code_symbols
                WHERE org = {org:String} AND namespace = {ns:String}
                  AND path IN {paths:Array(String)} AND name != ''
                GROUP BY tier, qualified_name, symbol_id, name, kind, path
            )
            WHERE is_live = 1
            ORDER BY name, kind, path
            LIMIT {lim:UInt32}
            """,
            {"org": org, "ns": ns, "paths": sorted(set(paths)), "lim": int(limit)},
        )

    async def live_symbols_for_paths(
        self, org: str, ns: str, paths: list[str], tier: str
    ) -> dict[str, list[dict[str, Any]]]:
        """`live_symbols_for_path` for a round of paths: the same two reads —
        key discovery without FINAL over the path skip index,
        then the authoritative FINAL read of those keys — with the round's
        paths in both predicates, routed back by the row's live path. A key
        whose newest version lives at a path outside the round drops out, as
        it does per path; every requested path is present."""
        out: dict[str, list[dict[str, Any]]] = {str(p): [] for p in paths}
        for batch in _batched(sorted(out), 100):
            cand = await self._ch.query_all(
                """
                SELECT DISTINCT qualified_name, symbol_id
                FROM loom.code_symbols
                WHERE org = {org:String} AND namespace = {ns:String}
                  AND tier = {tier:String} AND path IN {paths:Array(String)}
                """,
                {"org": org, "ns": ns, "paths": batch, "tier": tier},
            )
            keys = [(str(r["qualified_name"]), str(r["symbol_id"])) for r in cand]
            for kb in _batched(keys, 1000):
                key_match, key_params = _reconcile_key_match(kb)
                rows = await self._ch.query_all(
                    f"""
                    SELECT * FROM loom.code_symbols FINAL
                    WHERE org = {{org:String}} AND namespace = {{ns:String}}
                      AND tier = {{tier:String}}
                      AND {key_match}
                      AND path IN {{paths:Array(String)}} AND tombstoned_at IS NULL
                    """,
                    {"org": org, "ns": ns, "paths": batch, "tier": tier, **key_params},
                )
                for r in rows:
                    out.setdefault(str(r["path"]), []).append(r)
        return out

    async def scip_kinds_for_keys(
        self, org: str, ns: str, keys: list[tuple[str, str]]
    ) -> dict[tuple[str, str], str]:
        """The compiler tier's live kind of each (qualified_name, symbol_id) key that has
        a row. The key is the table's sort key under the tier, so the primary index serves
        the read; a key with no live compiler-tier row is absent."""
        out: dict[tuple[str, str], str] = {}
        for batch in _batched(keys, 1000):
            key_match, key_params = _reconcile_key_match(batch)
            rows = await self._ch.query_all(
                f"""
                SELECT qualified_name, symbol_id, kind FROM loom.code_symbols FINAL
                WHERE org = {{org:String}} AND namespace = {{ns:String}}
                  AND tier = 'scip' AND {key_match} AND tombstoned_at IS NULL
                """,
                {"org": org, "ns": ns, **key_params},
            )
            for r in rows:
                out[(str(r["qualified_name"]), str(r["symbol_id"]))] = str(r["kind"])
        return out

    async def name_candidates(self, org: str, ns: str, names: list[str]) -> NameCandidates:
        """Live name candidates across both tiers, including kind for fixture resolution."""
        merged, _ = await self.name_candidate_views(org, ns, names)
        return merged

    async def name_candidate_views(
        self, org: str, ns: str, names: list[str]
    ) -> tuple[NameCandidates, NameCandidates]:
        """Return merged and parser-preferred candidates from one name-keyed read."""
        if not names:
            return {}, {}
        # One statement over `code_symbol_names`. The key (name, tier,
        # qualified_name, symbol_id) mirrors every version the main table ever
        # wrote for it, so the newest version decides: kind by argMax, liveness
        # by `argMax(tombstoned_at IS NULL, version)` (a NULL-skipping argMax
        # over tombstoned_at would read a tombstoned-then-re-inserted key as
        # dead). No FINAL: the ReplacingMergeTree collapse is an optimization
        # here, never what the answer depends on. The two tiers are folded
        # app-side.
        rows = await self._ch.query_all(
            """
            SELECT name, tier, qualified_name, symbol_id,
                   argMax(kind, version) AS kind,
                   argMax(tombstoned_at IS NULL, version) AS is_live
            FROM loom.code_symbol_names
            WHERE org = {org:String} AND namespace = {ns:String}
              AND name IN {names:Array(String)}
            GROUP BY name, tier, qualified_name, symbol_id
            HAVING is_live = 1
            """,
            {"org": org, "ns": ns, "names": names},
        )
        merged: dict[str, set[tuple[str, str, str]]] = {}
        parser: dict[str, set[tuple[str, str, str]]] = {}
        for r in rows:
            name = str(r["name"])
            cand = (str(r["symbol_id"]), str(r["qualified_name"]), str(r["kind"]))
            merged.setdefault(name, set()).add(cand)
            if r["tier"] == "treesitter":
                parser.setdefault(name, set()).add(cand)
        calls = {name: sorted(candidates) for name, candidates in merged.items()}
        reads: NameCandidates = {}
        for name, candidates in calls.items():
            preferred = parser.get(name, set())
            exact_parser_names = {candidate[1] for candidate in preferred}
            reads[name] = [
                candidate
                for candidate in candidates
                if candidate in preferred or candidate[1] not in exact_parser_names
            ]
        return calls, reads

    async def symbols_by_name(
        self, org: str, ns: str, name: str, *, limit: int = 50, path: str = ""
    ) -> list[dict[str, Any]]:
        """Exact/suffix symbol lookup, both tiers. `name` may be bare
        (`insert`), qualified (`DB::IColumn::insert`), or partially
        qualified (`IColumn::insert`). The bare-name equality predicate is
        index-served (ngrambf on name); qualification filters app-visible
        rows. An explicit `path` binds both candidate and live reads before ranking.
        Callers prefer tier='scip' per (qualified_name, symbol_id)."""
        # Python surface form: agents write Cls.method / module.fn with
        # dots, the index stores :: — normalize before matching. Module
        # scopes contain dots INSIDE one component
        # (tests.integration.x.test::f), so this is a query-side
        # convenience only and never applied to stored names.
        candidate_table = "loom.code_symbols" if path else "loom.code_symbol_names"
        path_filter = "AND path = {path:String}\n" if path else ""
        written = name
        if "." in name and "::" not in name:
            name = name.replace(".", "::")
        bare = name.split("::")[-1]
        # The bare-equality disjunct only applies to BARE queries: a
        # qualified lookup (IColumn::insert) must not also match unscoped
        # symbols that happen to share the method name (found on the real
        # ClickHouse corpus: example binaries' free insert() functions).
        bare_clause = "OR qualified_name = {bare:String}" if "::" not in name else ""
        # A SQL object is stored schema-qualified with a DOT inside its last
        # component (`mod::test.xml_dictionary_table`), so a bare
        # `xml_dictionary_table` matches on `.bare` and the written
        # `test.xml_dictionary_table` on `::test.xml_dictionary_table` — the
        # dotted form the caller typed, before the Python normalisation above.
        sql_clause = "OR endsWith(qualified_name, {dot_suffix:String})" if "::" not in name else ""
        # Source before test/example/fuzzer paths, then compiler tier, then
        # types over functions, then span. A Markdown section whose heading
        # is a bare symbol name is not a definition of it (a doc section
        # titled `Ballots` must not outrank the TLA operator
        # Recovery::Ballots), so sections sort with suites and statements,
        # after every definition. Test paths sort last because the compiler
        # tier records a class as a one-line span: on the ClickHouse index a
        # bare `Field` would otherwise return the 48-line Python helper
        # tests/integration/helpers/dictionary.py::Field above DB::Field on
        # size. The regex is bound as a parameter, never interpolated
        # (ClickHouse string literals eat backslashes). The path, the line
        # and the id close the order: overloads share a qualified name and a
        # span, and the caller serves the first rows.
        # Key discovery from the name-keyed side table (code_symbol_names,
        # a point read by (org, namespace, name)), or the main table
        # when a filename constrains discovery, then the live read by full key.
        cand = await self._ch.query_all(
            f"""
            SELECT DISTINCT tier, qualified_name, symbol_id
            FROM {candidate_table}
            WHERE org = {{org:String}} AND namespace = {{ns:String}}
              AND name IN {{names:Array(String)}}
              {path_filter}
              AND (qualified_name = {{full:String}}
                   OR endsWith(qualified_name, {{suffix:String}})
                   OR endsWith(qualified_name, {{sql_suffix:String}})
                   {bare_clause} {sql_clause})
            """,
            # `names`: the bare name after the dot normalisation AND the
            # written last component — a symbol whose OWN name carries dots
            # (a Helm define `chart.fullname`; a dbt model
            # `schema.model`) is stored under that dotted name, and the
            # normalisation above would otherwise look it up as `fullname`
            {
                "org": org,
                "ns": ns,
                "names": sorted({bare, written.split("::")[-1]}),
                "bare": bare,
                "full": name,
                "suffix": "::" + name,
                "sql_suffix": "::" + written,
                "dot_suffix": "." + bare,
                "path": path,
            },
        )
        # The candidates come in no order and the read takes 4,000 keys. Sorted, the cut
        # keeps the compiler tier's keys first, the tier the ranking prefers, then the
        # parser tier's, each in qualified-name order: a name with more keys than that
        # loses its last parser-tier definitions on every request.
        keys = sorted((str(r["tier"]), str(r["qualified_name"]), str(r["symbol_id"])) for r in cand)
        if not keys:
            return []
        rows = await self._ch.query_all(
            """
            SELECT * FROM loom.code_symbols FINAL
            WHERE org = {org:String} AND namespace = {ns:String}
              AND (tier, qualified_name, symbol_id)
                  IN {keys:Array(Tuple(String, String, String))}
              AND tombstoned_at IS NULL
            """
            + path_filter
            + """
            ORDER BY match(path, {noise:String}) ASC,
                     match(path, {generated:String}) ASC,
                     kind IN ('suite', 'statement', 'section') ASC,
                     kind IN ('field', 'method') ASC,
                     tier DESC,
                     kind IN ('class', 'struct', 'enum') DESC,
                     end_line - start_line DESC, qualified_name, path, start_line, symbol_id
            LIMIT {limit:UInt32}
            """,
            {
                "org": org,
                "ns": ns,
                "keys": keys[:4000],
                "limit": limit,
                "path": path,
                "noise": SYMBOL_NOISE_PATH_RE,
                "generated": SYMBOL_GENERATED_PATH_RE,
            },
        )
        if "::" not in name:  # a bare name answers its top-level declaration first
            rows = demote_member_rows(rows)
        return _prefer_scip(demote_generated_paths(demote_noise_paths(rows)))

    async def functions_for_paths(
        self,
        org: str,
        ns: str,
        paths: list[str],
        *,
        limit: int = 400,
        kinds: tuple[str, ...] = FUNCTION_KINDS,
        with_extent_only: bool = False,
        per_statement: int = 20,
        with_revision: bool = False,
        source_only: bool = False,
    ) -> list[dict[str, Any]]:
        """Live function/method symbols defined in the given paths, both
        tiers (scip preferred), or the parser tier's rows alone, uncollapsed
        (`source_only`, named as a parse of the file names them). Powers
        code.ask mechanism expansion: match question terms against the
        symbol table of the retrieved files to find the implementing
        function whose chunk retrieval ranked below the context cutoff.
        `per_statement` paths share one statement (the read is a skip-index
        scan that costs the same whatever the IN list holds; the weekly
        builder passes a whole round).
        The ORDER BY closes with (path, start_line, symbol_id): two
        single-line compiler rows tie on (tier, extent), and the row order
        decides which symbol's callees fill a chunk's risk hop first, so
        without the tie-break the same file read alone and read in a batch
        could give different callee lists."""
        if not paths:
            return []
        # Batched by path so a diff touching many files drops none of them and
        # one huge file cannot starve the rest of a shared LIMIT (Settings.cpp
        # alone has hundreds of methods).
        rows: list[dict[str, Any]] = []
        step = max(1, int(per_statement))
        revision_col = ", toString(indexed_commit) AS extent_commit" if with_revision else ""
        for i in range(0, len(paths[:200]), step):
            batch = paths[i : i + step]
            rows.extend(
                await self._ch.query_all(
                    f"""
                SELECT symbol_id, qualified_name, name, signature, path,
                       start_line, end_line, tier, kind{revision_col}
                FROM loom.code_symbols FINAL
                WHERE org = {{org:String}} AND namespace = {{ns:String}}
                  AND path IN {{paths:Array(String)}}
                  AND kind IN {{kinds:Array(String)}}
                  AND tombstoned_at IS NULL
                """
                    + ("  AND end_line > start_line\n" if with_extent_only else "")
                    + ("  AND tier = 'treesitter'\n" if source_only else "")
                    + """
                ORDER BY tier DESC, end_line - start_line DESC, path, start_line, symbol_id
                LIMIT {limit:UInt32}
                """,
                    {
                        "org": org,
                        "ns": ns,
                        "paths": batch,
                        "kinds": list(kinds),
                        "limit": max(limit, 300 * len(batch)),
                    },
                )
            )
        return rows if source_only else _prefer_scip(rows)

    async def outline_for_path(
        self,
        org: str,
        ns: str,
        path: str,
        *,
        kinds: tuple[str, ...] = ("function", "method", "class", "struct", "fixture"),
        limit: int = 3000,
    ) -> list[dict[str, Any]]:
        """Every live declaration of the requested kinds in ONE file, in
        source order — the read behind code.outline ("what is in this
        file?"). One statement: `code_symbols` is keyed (org, namespace,
        tier, qualified_name, symbol_id), so the path predicate is served by
        `idx_code_symbols_path` (bloom_filter, GRANULARITY 4) exactly as
        `functions_for_paths` pays for it; plain WHERE, as everywhere in the
        code plane.

        Two-tier collapse, per declaration (qualified_name, start_line): the
        compiler tier records a one-line span for classes and for functions
        it saw only declared, the parser tier carries the body extent — an
        outline is line spans, so the row WITH an extent survives and the
        entry's `tier` says 'scip' when the compiler confirmed the
        declaration at that line. Class/struct rows without an extent
        (forward declarations, aliases) are dropped after the collapse.
        Tombstones are excluded; the caller budgets rows whole."""
        if not path:
            return []
        rows = await self._ch.query_all(
            """
            SELECT symbol_id, qualified_name, name, signature, path,
                   start_line, end_line, tier, kind
            FROM loom.code_symbols FINAL
            WHERE org = {org:String} AND namespace = {ns:String}
              AND path = {path:String}
              AND kind IN {kinds:Array(String)}
              AND tombstoned_at IS NULL
            ORDER BY start_line ASC, end_line - start_line DESC, tier DESC
            LIMIT {limit:UInt32}
            """,
            {"org": org, "ns": ns, "path": path, "kinds": list(kinds), "limit": limit},
        )
        return collapse_outline_rows(rows)

    async def scip_covered_paths(self, org: str, ns: str, paths: list[str]) -> set[str]:
        """Paths the compiler tier has at least one live symbol in — the
        per-file coverage fact behind `epistemic: exact`. Read from the live
        symbol table, not from code_scip_parts: the parts are upload blobs
        keyed by batch with no path column and a seven-day TTL, so they
        cannot say which files the tier covers now. `tier` leads the sort key
        after the identity and the path
        bloom filter prunes the rest; plain WHERE. The paths travel in lists that each
        fit one HTTP form field (`chunks`), so a round of long paths is read in parts
        rather than refused whole."""
        if not paths:
            return set()
        covered: set[str] = set()
        for part in chunks(list(dict.fromkeys(paths))):
            rows = await self._ch.query_all(
                """
                SELECT DISTINCT path
                FROM loom.code_symbols FINAL
                WHERE org = {org:String} AND namespace = {ns:String}
                  AND tier = 'scip' AND path IN {paths:Array(String)}
                  AND tombstoned_at IS NULL
                """,
                {"org": org, "ns": ns, "paths": part},
            )
            covered |= {str(r["path"]) for r in rows}
        return covered

    async def scip_stale_paths(self, org: str, ns: str, paths: list[str]) -> set[str]:
        """Paths a compiler-tier edge may not be read from as current: the fast tier
        wrote the file's row after the compiler tier last ran (the `.py` watermark,
        `scip_commit_py`, for a Python file when there is one, `scip_commit_jvm` for
        `.java` / `.scala` when there is one, `scip_commit` otherwise), deleted the
        file, or holds no row for it, or the compiler tier's last delta for it skipped
        its document (a `SCIP_STALE_PREFIX` row). The fast tier writes a file row when
        the file's bytes change, so a row newer than the watermark is content the
        compiler tier has not seen; a deleted or unknown file is a tree the compiler
        tier's rows no longer describe; a skipped document left the rows of its earlier
        state, until this build applies the file again (`_marks_in_force`). Both lists
        travel in statements that each fit one HTTP form field, `paths` and its marks
        under every tier cut together (`_stale_read_groups`).

        The JVM watermark's time is when the fast tier reached the commit the build
        indexed (the delta's `indexed_at`), not when its delta applied, and a Java or
        Scala row is current for it when written before that second or at that commit
        (`indexed_commit`): a row the fast tier wrote for a later commit while the
        build ran, in that same second too, is stale."""
        if not paths:
            return set()
        asked = list(dict.fromkeys(paths))
        fresh: set[str] = set()
        for group in _stale_read_groups(asked):
            # the group's marks under every tier: point keys, never the whole prefix
            marks = [f"{SCIP_STALE_PREFIX}{t.producer}:{p}" for t in TIERS for p in group]
            rows = await self._ch.query_all(
                """
                WITH
                    (SELECT maxIf(updated_at, state_key = 'scip_commit')
                     FROM loom.code_index_state FINAL
                     WHERE org = {org:String} AND namespace = {ns:String}) AS t_scip,
                    (SELECT maxIf(updated_at, state_key = 'scip_commit_py')
                     FROM loom.code_index_state FINAL
                     WHERE org = {org:String} AND namespace = {ns:String}) AS t_py,
                    (SELECT max(updated_at) FROM loom.code_index_state FINAL
                     WHERE org = {org:String} AND namespace = {ns:String}
                       AND state_key = 'scip_commit_jvm') AS t_jvm,
                    (SELECT any(state_value) FROM loom.code_index_state FINAL
                     WHERE org = {org:String} AND namespace = {ns:String}
                       AND state_key = 'scip_commit_jvm') AS c_jvm
                SELECT path
                FROM loom.code_files FINAL
                WHERE org = {org:String} AND namespace = {ns:String}
                  AND path IN {paths:Array(String)} AND tombstoned_at IS NULL
                  AND if((endsWith(path, '.java') OR endsWith(path, '.scala'))
                         AND t_jvm > toDateTime(0),
                         created_at < t_jvm OR (c_jvm != '' AND indexed_commit = c_jvm),
                         created_at <= if(endsWith(path, '.py') AND t_py > toDateTime(0),
                                          t_py, t_scip))
                  AND path NOT IN ("""
                + _marks_in_force("state_key IN {marks:Array(String)}")
                + """)
                """,
                {"org": org, "ns": ns, "paths": group, "marks": marks},
            )
            fresh |= {str(r["path"]) for r in rows}
        # the query names the FRESH paths; every other asked path is stale
        return set(asked) - fresh

    async def scip_stale_marks(self, org: str, ns: str, tier: str | None = None) -> set[str]:
        """The paths `tier` (every tier when None) holds marked stale
        (`SCIP_STALE_PREFIX`): its last delta for each skipped the file's document, and this
        build has not completed an apply of the file since (`_marks_in_force`)."""
        prefix = f"{SCIP_STALE_PREFIX}{tier}:" if tier else SCIP_STALE_PREFIX
        rows = await self._ch.query_all(
            _marks_in_force("startsWith(state_key, {mark:String})"),
            {"org": org, "ns": ns, "mark": prefix},
        )
        return {str(r["path"]) for r in rows}

    async def scip_stale_sample(
        self, org: str, ns: str, tier: str | None = None, *, limit: int = STALE_SAMPLE
    ) -> set[str]:
        """Up to `limit` of the paths `scip_stale_marks` would return, in one read the
        store stops at `limit`: the answer to "is any file marked stale" (a non-empty set)
        and the files a note can name, without fetching every mark of a namespace a full
        pass marked whole. An emptied mark is no row here either (`_marks_in_force`)."""
        prefix = f"{SCIP_STALE_PREFIX}{tier}:" if tier else SCIP_STALE_PREFIX
        rows = await self._ch.query_all(
            _marks_in_force("startsWith(state_key, {mark:String})") + " LIMIT {limit:UInt32}",
            {"org": org, "ns": ns, "mark": prefix, "limit": limit},
        )
        return {str(r["path"]) for r in rows}

    async def live_scip_paths(self, org: str, ns: str) -> set[str]:
        """Every path holding a live compiler-tier symbol row:
        one namespace-wide distinct read, taken once per full compiler run so
        the documents the new index no longer has can be retired."""
        rows = await self._ch.query_all(
            """
            SELECT DISTINCT path
            FROM loom.code_symbols FINAL
            WHERE org = {org:String} AND namespace = {ns:String}
              AND tier = 'scip' AND tombstoned_at IS NULL
            """,
            {"org": org, "ns": ns},
        )
        return {str(r["path"]) for r in rows}

    async def types_for_paths(
        self,
        org: str,
        ns: str,
        paths: list[str],
        *,
        limit: int = 400,
        with_revision: bool = False,
    ) -> list[dict[str, Any]]:
        """Class / struct / enum rows WITH a body extent in the given paths —
        the fallback scope for a line that sits in no function (a member
        declaration in a header). Single-line rows (forward declarations,
        compiler-only sightings) are excluded at the query: they cannot
        enclose anything but themselves."""
        return await self.functions_for_paths(
            org,
            ns,
            paths,
            limit=limit,
            # The lane languages' containers enclose lines too
            kinds=(
                "class",
                "struct",
                "enum",
                "interface",
                "type",
                "const",
                "suite",
                "module",
                "trait",
                "impl",
                "type_extension",
                "model",
                "macro",
            ),
            with_extent_only=True,
            with_revision=with_revision,
        )

    async def chunk_hashes_for_symbols(
        self,
        org: str,
        ns: str,
        symbol_ids: list[str],
        *,
        rows: list[dict[str, Any]] | None = None,
    ) -> dict[str, str]:
        """symbol_id -> content_hash of its defining retrieval chunk.

        Large declarations can span several chunks; classes have skeleton chunks.
        Memory links use complete normalized declaration fingerprints from
        `server.code.app.memory_links.parsed`.

        Two passes. (1) The lowest-start live chunk TAGGED with the id — but
        chunk symbol_ids come from the tree-sitter ingest, and the compiler
        tier hashes the same definition to a different id (parameter text vs
        scip overload hash), so a scip row matches nothing here. (2) For ids
        still unresolved, the tightest live chunk at the row's path that
        CONTAINS its start_line — the same fallback `symbol_body` uses.
        Pass `rows` (symbol rows with symbol_id/path/start_line) to enable
        pass 2. Ids resolved by neither are absent (unknown, not stale)."""
        ids = [s for s in symbol_ids if s][:200]
        if not ids:
            return {}
        out: dict[str, str] = {}
        tagged = await self._ch.query_all(
            """
            SELECT sid, argMin(content_hash, start_line) AS h
            FROM (
                SELECT arrayJoin(symbol_ids) AS sid, content_hash, start_line
                FROM loom.code_chunks FINAL
                WHERE org = {org:String} AND namespace = {ns:String}
                  AND tombstoned_at IS NULL
                  AND hasAny(symbol_ids, {ids:Array(String)})
            )
            WHERE sid IN {ids:Array(String)}
            GROUP BY sid
            """,
            {"org": org, "ns": ns, "ids": ids},
        )
        for r in tagged:
            if r.get("h"):
                out[str(r["sid"])] = _hex(r["h"])
        pending = [
            r
            for r in (rows or [])
            if str(r.get("symbol_id") or "") in ids
            and str(r["symbol_id"]) not in out
            and r.get("path")
            and int(r.get("start_line") or 0) > 0
        ]
        pending = pending[:20]
        if not pending:
            return out
        # One read of the pending rows' files, then the tightest chunk that
        # contains each row's line (ties: the earlier start), in Python.
        chunks = await self._ch.query_all(
            """
            SELECT path, start_line, end_line, content_hash FROM loom.code_chunks FINAL
            WHERE org = {org:String} AND namespace = {ns:String}
              AND path IN {paths:Array(String)} AND tombstoned_at IS NULL
              AND start_line <= {max_line:UInt32}
            """,
            {
                "org": org,
                "ns": ns,
                "paths": sorted({str(r["path"]) for r in pending}),
                "max_line": max(int(r.get("start_line") or 0) for r in pending),
            },
        )
        by_path: dict[str, list[dict[str, Any]]] = {}
        for c in chunks:
            if c.get("content_hash"):
                by_path.setdefault(str(c["path"]), []).append(c)
        for r in pending:
            line = int(r.get("start_line") or 0)
            around = [
                c
                for c in by_path.get(str(r["path"]), [])
                if int(c["start_line"]) <= line <= int(c["end_line"])
            ]
            if around:
                best = min(
                    around,
                    key=lambda c: (int(c["end_line"]) - int(c["start_line"]), int(c["start_line"])),
                )
                out[str(r["symbol_id"])] = _hex(best["content_hash"])
        return out

    async def symbol_ids_for_names(
        self, org: str, ns: str, names: list[str]
    ) -> dict[str, list[str]]:
        """qualified_name -> live symbol ids across BOTH tiers. The one join
        key the chunk table (scope), the parser tier and the compiler tier
        share — ids differ per tier for the same definition."""
        want = [n for n in names if n][:100]
        if not want:
            return {}
        rows = await self._ch.query_all(
            """
            SELECT qualified_name, symbol_id
            FROM loom.code_symbols FINAL
            WHERE org = {org:String} AND namespace = {ns:String}
              AND qualified_name IN {names:Array(String)} AND tombstoned_at IS NULL
            LIMIT 2000
            """,
            {"org": org, "ns": ns, "names": want},
        )
        out: dict[str, list[str]] = {}
        for r in rows:
            out.setdefault(str(r["qualified_name"]), []).append(str(r["symbol_id"]))
        return out

    async def symbols_named(
        self, org: str, ns: str, names: list[str], *, qualified: list[str], per_name: int
    ) -> list[dict[str, Any]]:
        """Live `(name, qualified_name, path, kind)` rows whose bare name is one of
        `names`, at most `per_name` live keys per name: a name with that many says
        nothing about where it is defined. `qualified` holds the dotted spellings a
        caller reads some of those names by (`Model.save`): the keys whose qualified
        name ends with one are bounded apart, so the one `save` a spelling names is not
        lost among the others. Keys come from the name-keyed side table (a point read
        per name) and the live rows from the full key, as in `symbols_by_name`. The side
        table keeps every version of a key and its dead keys, so the bound is taken
        after the newest version decides liveness, as in `name_candidate_views`: a
        caller that gets `per_name` rows for a name, or for a spelling, knows the read
        stopped there. Tree-sitter rows only: a chunk's scope is their qualified name
        (the compiler tier names some differently)."""
        if not names:
            return []
        rows: list[dict[str, Any]] = await self._ch.query_all(
            """
            SELECT name, qualified_name, path, kind
            FROM loom.code_symbols FINAL
            WHERE org = {org:String} AND namespace = {ns:String} AND tier = 'treesitter'
              AND (qualified_name, symbol_id) IN (
                  SELECT qualified_name, symbol_id
                  FROM (
                      SELECT name, qualified_name, symbol_id,
                             argMax(tombstoned_at IS NULL, version) AS is_live
                      FROM loom.code_symbol_names
                      WHERE org = {org:String} AND namespace = {ns:String}
                        AND name IN {names:Array(String)} AND tier = 'treesitter'
                      GROUP BY name, qualified_name, symbol_id
                      HAVING is_live = 1
                      LIMIT {per_name:UInt32} BY name, arrayMap(
                          spelling -> endsWith(
                              concat('.', replaceAll(qualified_name, '::', '.')),
                              concat('.', spelling)
                          ),
                          {qualified:Array(String)}
                      )
                  )
              )
              AND tombstoned_at IS NULL
            """,
            {"org": org, "ns": ns, "names": names, "qualified": qualified, "per_name": per_name},
        )
        return rows

    async def symbols_fuzzy(
        self,
        org: str,
        ns: str,
        needle: str,
        *,
        limit: int = 25,
        path: str = "",
        tests_only: bool = False,
    ) -> list[dict[str, Any]]:
        """Symbols whose name contains `needle`, case-insensitively.

        The `lower(name) LIKE` gate is what the n-gram index
        on `lower(name)` answers per granule — the
        `positionCaseInsensitive` predicate alone is a namespace-wide scan
        under FINAL (855k rows, 119 MB per call on the ClickHouse repository)
        because the index on `name` is case-sensitive and
        `position` is not an indexed function. The position predicate stays
        for its exact semantics; the gate never excludes a row it accepts."""
        rows = await self._ch.query_all(
            """
            SELECT * FROM loom.code_symbols FINAL
            WHERE org = {org:String} AND namespace = {ns:String}
              AND lower(name) LIKE {like:String}
              AND positionCaseInsensitive(name, {needle:String}) > 0
              AND tombstoned_at IS NULL
            """
            + ("AND path = {path:String}\n" if path else "")
            + ("AND match(path, {test_path_pattern:String})\n" if tests_only else "")
            + """
            ORDER BY tier DESC, length(name), qualified_name
            LIMIT {limit:UInt32}
            """,
            {
                "org": org,
                "ns": ns,
                "needle": needle,
                "like": like_contains(needle.lower()),
                "limit": limit,
                "path": path,
                **({"test_path_pattern": TEST_PATH_PATTERN} if tests_only else {}),
            },
        )
        return _prefer_scip(rows)

    async def members_of(
        self, org: str, ns: str, qualified_names: list[str], limit: int = 64
    ) -> list[dict[str, Any]]:
        """Direct members of container symbols: rows whose qualified name extends a
        seed's by exactly one `::` segment, or for a Java or Scala row one `.` member (a
        nested type `m::Outer.Inner` is a member of `m::Outer`, its method
        `m::Outer.Inner.run` is not). A `.` member is a type or a method a JVM lane or the
        compiler tier wrote, never an object or a column of the file's SQL
        (`_DOT_MEMBER_KINDS`). The key starts `(org, namespace, tier, qualified_name)`,
        and the key analysis reads no bound inside `arrayExists`: `lo` and `hi` hold every
        seed's members (`q::…` and `q.…` sort from `q` to below `q;`), so the read is one
        range per tier, from the least seed to the greatest. Each arm tests the prefix
        first and the path pattern last. The pattern is bound, never interpolated
        (ClickHouse string literals eat backslashes)."""
        if not qualified_names:
            return []
        seeds = qualified_names[:8]
        rows = await self._ch.query_all(
            """
            SELECT symbol_id, qualified_name, name, kind, path, tier, start_line
            FROM loom.code_symbols FINAL
            WHERE org = {org:String} AND namespace = {ns:String} AND tombstoned_at IS NULL
              AND qualified_name >= {lo:String} AND qualified_name < {hi:String}
              AND arrayExists(
                    q -> (startsWith(qualified_name, concat(q, '::'))
                          AND position(substring(qualified_name, length(q) + 3), '::') = 0)
                         OR (startsWith(qualified_name, concat(q, '.'))
                             AND position(substring(qualified_name, length(q) + 2), '.') = 0
                             AND has({dot_member_kinds:Array(String)}, kind)
                             AND NOT (kind = 'function' AND startsWith(signature, 'function '))
                             AND match(path, {dot_member_path:String})),
                    {qns:Array(String)})
            ORDER BY qualified_name
            LIMIT {limit:UInt32}
            """,
            {
                "org": org,
                "ns": ns,
                "qns": seeds,
                "lo": min(seeds),
                # `;` sorts after both `:` and `.`, in bytes as in code points
                "hi": max(f"{q};" for q in seeds),
                "limit": int(limit),
                "dot_member_path": _DOT_MEMBER_PATH,
                "dot_member_kinds": list(_DOT_MEMBER_KINDS),
            },
        )
        return _prefer_scip(rows)

    async def parser_definitions(
        self,
        org: str,
        ns: str,
        *,
        names: list[str] | None = None,
        qualified_names: list[str] | None = None,
    ) -> list[dict[str, Any]]:
        """Live tree-sitter definitions with a bare name in `names` or a qualified name in
        `qualified_names`. Tree-sitter rows only: their qualified name is the identity a
        memory's code link keys on (the compiler tier names some differently)."""
        if not names and not qualified_names:
            return []
        # a long list is read a slice at a time, names and qualified names apart
        found = []
        for part in chunks(sorted(set(names or ()))):
            found += await self._parser_definitions(org, ns, part, [])
        for part in chunks(sorted(set(qualified_names or ()))):
            found += await self._parser_definitions(org, ns, [], part)
        return list({(r["qualified_name"], r["symbol_id"], r["path"]): r for r in found}.values())

    async def _parser_definitions(
        self, org: str, ns: str, names: list[str], qualified_names: list[str]
    ) -> list[dict[str, Any]]:
        return await self._ch.query_all(
            """
            SELECT qualified_name, symbol_id, name, kind, path, start_line, end_line, signature
            FROM loom.code_symbols FINAL
            WHERE org = {org:String} AND namespace = {ns:String} AND tier = 'treesitter'
              AND (qualified_name IN {qns:Array(String)}
                   OR (qualified_name, symbol_id) IN (
                       SELECT qualified_name, symbol_id FROM loom.code_symbol_names
                       WHERE org = {org:String} AND namespace = {ns:String}
                         AND tier = 'treesitter' AND name IN {names:Array(String)}))
              AND tombstoned_at IS NULL
            """,
            {
                "org": org,
                "ns": ns,
                "names": names,
                "qns": qualified_names,
            },
        )

    async def symbol_definitions(
        self, org: str, ns: str, mention: str, *, file: str, limit: int
    ) -> tuple[list[dict[str, Any]], bool]:
        """The live tree-sitter definitions `mention` names, of `file` unless it is '': the
        first `limit` rows in (path, qualified_name) order, and whether the read held more.
        Both filters run before the `LIMIT`, so it counts only those definitions, never
        every definition of the bare name: `anchor.names_symbol` (the qualified name, or
        its package's spelling in an `__init__.py`, is `mention` or ends in `.` + it, `::`
        read as `.`) and `anchor.path_matches`. Rows are counted as read, before the rows
        that name one definition twice (overloads, a property and its setter) collapse."""
        dotted = mention.replace("::", ".")
        rows = await self._ch.query_all(
            """
            SELECT qualified_name, symbol_id, name, kind, path, start_line, end_line, signature
            FROM loom.code_symbols FINAL
            WHERE org = {org:String} AND namespace = {ns:String} AND tier = 'treesitter'
              AND (qualified_name = {qn:String}
                   OR (qualified_name, symbol_id) IN (
                       SELECT qualified_name, symbol_id FROM loom.code_symbol_names
                       WHERE org = {org:String} AND namespace = {ns:String}
                         AND tier = 'treesitter' AND name = {name:String}))
              AND (endsWith(concat('.', replaceAll(qualified_name, '::', '.')), {suffix:String})
                   OR (endsWith(path, '/__init__.py')
                       AND endsWith(concat('.', replaceAll(
                           replaceOne(qualified_name, '.__init__::', '::'), '::', '.')),
                           {suffix:String})))
              AND ({file:String} = '' OR path = {file:String}
                   OR endsWith(path, concat('/', {file:String}))
                   OR endsWith({file:String}, concat('/', path)))
              AND tombstoned_at IS NULL
            ORDER BY path, qualified_name
            LIMIT {limit:UInt32}
            """,
            {
                "org": org,
                "ns": ns,
                "qn": mention,
                "name": dotted.rsplit(".", 1)[-1],
                "suffix": "." + dotted,
                "file": file,
                "limit": limit + 1,  # one row past the bound says whether it cut
            },
        )
        return rows[:limit], len(rows) > limit

    async def file_parser_definitions(
        self, org: str, ns: str, path: str, *, names: list[str], qualified_names: list[str]
    ) -> list[dict[str, Any]]:
        """`parser_definitions` of the one file `path`. The keys are found without FINAL,
        where the path skip index prunes granules, then read under FINAL by key, so a bare
        name the whole repository defines (`get`, `run`) reads its rows in this file, not
        in every file that defines it. A key whose newest version is tombstoned or lives
        at another path drops out in the FINAL read."""
        found: list[dict[str, Any]] = []
        empty: list[str] = []
        # one statement unless a list outgrows its form field
        for by_name, by_qualified_name in zip_longest(
            chunks(sorted(set(names))), chunks(sorted(set(qualified_names))), fillvalue=empty
        ):
            found += await self._ch.query_all(
                """
                SELECT qualified_name, symbol_id, name, kind, path, start_line, end_line
                FROM loom.code_symbols FINAL
                WHERE org = {org:String} AND namespace = {ns:String} AND tier = 'treesitter'
                  AND (qualified_name, symbol_id) IN (
                      SELECT qualified_name, symbol_id FROM loom.code_symbols
                      WHERE org = {org:String} AND namespace = {ns:String}
                        AND tier = 'treesitter' AND path = {path:String}
                        AND (name IN {names:Array(String)}
                             OR qualified_name IN {qns:Array(String)}))
                  AND path = {path:String} AND tombstoned_at IS NULL
                """,
                {
                    "org": org,
                    "ns": ns,
                    "path": path,
                    "names": by_name,
                    "qns": by_qualified_name,
                },
            )
        return found

    async def symbols_by_ids(
        self, org: str, ns: str, symbol_ids: list[str]
    ) -> list[dict[str, Any]]:
        """Rows by symbol id, both tiers. The id is the last component of the
        sort key, so a direct read scans the namespace (498k rows / 207 MB
        per call). Key discovery goes through the id-keyed side table
        `code_symbol_ids` (the same pattern as `symbols_by_name`, fed by a
        materialized view on every `code_symbols` insert) and the FINAL read
        then takes the main table by full key."""
        if not symbol_ids:
            return []
        ids = symbol_ids[:500]
        keys = await self._ch.query_all(
            """
            SELECT DISTINCT tier, qualified_name, symbol_id
            FROM loom.code_symbol_ids
            WHERE org = {org:String} AND namespace = {ns:String}
              AND symbol_id IN {ids:Array(String)}
            """,
            {"org": org, "ns": ns, "ids": ids},
        )
        if not keys:
            return []
        rows = await self._ch.query_all(
            """
            SELECT * FROM loom.code_symbols FINAL
            WHERE org = {org:String} AND namespace = {ns:String}
              AND (tier, qualified_name, symbol_id)
                  IN {keys:Array(Tuple(String, String, String))}
              AND tombstoned_at IS NULL
            """,
            {
                "org": org,
                "ns": ns,
                "keys": [
                    (str(k["tier"]), str(k["qualified_name"]), str(k["symbol_id"])) for k in keys
                ],
            },
        )
        return _prefer_scip(rows)

    async def symbol_spans_by_ids(
        self,
        org: str,
        ns: str,
        symbol_ids: list[str],
        *,
        source_only: bool = False,
        collapse: bool = True,
    ) -> list[dict[str, Any]]:
        """`symbols_by_ids` for a caller that needs only where each symbol
        is (code.grep's unit spans): the columns
        `_prefer_scip` reads and nothing else, and the side-table key
        discovery folded into the main read as an IN subquery on the sort
        key — one round trip where `symbols_by_ids` makes two. Same rows,
        same collapse. Source-only readers get parser extents with their revisions.
        `collapse=False` keeps every row: each file either tier defines a symbol in, where
        the collapse keeps one row per symbol whatever files its rows are in."""
        if not symbol_ids:
            return []
        cols = "tier, qualified_name, symbol_id, name, path, start_line, end_line"
        tier_filter = "AND tier = 'treesitter'" if source_only else ""
        if source_only:
            cols += ", toString(indexed_commit) AS extent_commit"
        params = {"org": org, "ns": ns, "ids": symbol_ids[:500]}
        rows = await self._ch.query_all(
            f"""
            SELECT {cols} FROM loom.code_symbols FINAL
            WHERE org = {{org:String}} AND namespace = {{ns:String}}
              {tier_filter}
              AND (tier, qualified_name, symbol_id) IN (
                  SELECT tier, qualified_name, symbol_id
                  FROM loom.code_symbol_ids
                  WHERE org = {{org:String}} AND namespace = {{ns:String}}
                    AND symbol_id IN {{ids:Array(String)}}
                    {tier_filter}
              )
              AND tombstoned_at IS NULL
            """,
            params,
        )
        return rows if source_only or not collapse else _prefer_scip(rows)

    async def symbol_paths_for_ids(
        self, org: str, ns: str, symbol_ids: list[str]
    ) -> dict[str, str]:
        """{symbol_id: one live defining path} — dialect narrowing needs to
        know WHICH file defines each candidate table; the
        set-valued `symbol_paths_by_ids` cannot say. The first path in sort
        order wins for an id two files share (a header and its source)."""
        out: dict[str, str] = {}
        for batch in _batched(list(dict.fromkeys(s for s in symbol_ids if s)), 500):
            rows = await self._ch.query_all(
                """
                SELECT symbol_id, min(path) AS path FROM loom.code_symbols FINAL
                WHERE org = {org:String} AND namespace = {ns:String}
                  AND symbol_id IN {ids:Array(String)} AND tombstoned_at IS NULL
                GROUP BY symbol_id
                """,
                {"org": org, "ns": ns, "ids": batch},
            )
            out.update({str(r["symbol_id"]): str(r["path"]) for r in rows if r.get("path")})
        return out

    async def symbol_paths_by_ids(self, org: str, ns: str, symbol_ids: list[str]) -> set[str]:
        """Every live path defining any of `symbol_ids` — the files a
        commit's calls reach. One column where
        `symbols_by_ids` reads them all: `symbol_id` is the sort key's last
        column, so the IN is a scan of the namespace's rows, and the bytes
        are the columns read (signature, doc_comment, decl_paths ... on
        `SELECT *`). A symbol id is (qualified name, signature), not path: a
        header's declaration and its source's definition share one, and both
        files' units carry the id — DISTINCT path names both, where the
        two-tier collapse kept one row per id. 500 ids a statement."""
        out: set[str] = set()
        for batch in _batched(list(dict.fromkeys(s for s in symbol_ids if s)), 500):
            rows = await self._ch.query_all(
                """
                SELECT DISTINCT path FROM loom.code_symbols FINAL
                WHERE org = {org:String} AND namespace = {ns:String}
                  AND symbol_id IN {ids:Array(String)} AND tombstoned_at IS NULL
                """,
                {"org": org, "ns": ns, "ids": batch},
            )
            out |= {str(r["path"]) for r in rows if r.get("path")}
        return out

    async def symbols_by_signatures(
        self,
        org: str,
        ns: str,
        signatures: list[str],
    ) -> list[dict[str, Any]]:
        """Live symbols whose signature is one of `signatures` (an Angular
        selector is `selector:<name>` on its component class).
        Signature is not in the sort key: one namespace-range read, bounded
        by the small IN list; a namespace holds tens of thousands of rows."""
        if not signatures:
            return []
        return await self._ch.query_all(
            """
            SELECT symbol_id, qualified_name, signature, path FROM loom.code_symbols FINAL
            WHERE org = {org:String} AND namespace = {ns:String}
              AND signature IN {sigs:Array(String)} AND tombstoned_at IS NULL
            """,
            {"org": org, "ns": ns, "sigs": sorted(set(signatures))[:200]},
        )

    async def symbol_names_present(
        self, org: str, ns: str, names: list[str]
    ) -> dict[str, list[str]]:
        """Which of `names` (bare or `Cls::method`) this namespace defines —
        name → the qualified names that match, from the name-keyed side
        table (a point read by (org, namespace, name)) with suffix matching:
        a qualified name equals or is a suffix of
        the stored qualified name, a bare name matches any definition of it.
        One read per namespace for every name; no bodies."""
        wanted = [str(n).strip() for n in names if str(n).strip()][:64]
        if not wanted:
            return {}
        bares = sorted({n.split("::")[-1] for n in wanted})
        rows = await self._ch.query_all(
            """
            SELECT DISTINCT name, qualified_name
            FROM loom.code_symbol_names FINAL
            WHERE org = {org:String} AND namespace = {ns:String}
              AND name IN {bares:Array(String)} AND tombstoned_at IS NULL
            LIMIT 4000
            """,
            {"org": org, "ns": ns, "bares": bares},
        )
        by_bare: dict[str, set[str]] = {}
        for r in rows:
            bare_name = str(r.get("name") or "")
            by_bare.setdefault(bare_name, set()).add(str(r.get("qualified_name") or ""))
        out: dict[str, list[str]] = {}
        for n in wanted:
            bare = n.split("::")[-1]
            quals = by_bare.get(bare, set())
            if "::" in n:
                hits = sorted(q for q in quals if q == n or q.endswith("::" + n))
            else:
                hits = sorted(quals)
            if hits:
                out[n] = hits[:8]
        return out
