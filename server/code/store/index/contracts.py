"""Contract facts (loom.code_contract_facets): each file's live rows, which the per-file
key-diff compares a parse with and `tombstone_file` retires with a deleted file, and the
paths whose live rows outlived their file, which `loom code backfill --contract-facets`
retires.

The cross-repository reads of code.callers and code.impact are here too: a target's
route facets (`http_route`, in `loom.code_test_facets`), definitions and published
packages, the match of their keys against other members' calls, references and imports,
and the line text of the sites matched, read from `loom.code_chunks`.

Every FINAL read of `loom.code_contract_facets` runs with exact mode off (`_EXACT_OFF`):
`facet_kind`, `name` and `path` are sort-key columns, so every version of a key, the
tombstone included, carries the same values, and a granule a skip index passes over
holds no version of a key the read returns (the argument `GREP_FINAL_SETTINGS` makes for
`code_chunks`). `consumer_kinds_present` reads existence alone, without FINAL."""

from __future__ import annotations

import asyncio
from collections.abc import Sequence
from typing import Any

from server.code.domain.contracts import (
    CONSUMER_KINDS,
    HTTP_ROUTE,
    IDL_DEF,
    PER_MEMBER,
    PKG_EXPORT,
    PKG_IMPORT,
)
from server.code.domain.index.grep_plan import GREP_FINAL_SETTINGS, content_predicate
from server.code.store.index.base import CodeRepoBase
from server.code.store.index.sql import _batched
from server.core.ch_params import chunks

_EXACT_OFF = "SETTINGS use_skip_indexes_if_final_exact_mode = 0"
# not a setting: one read of a target's facets past this many rows is cut
FACET_ROWS_LIMIT = 2001
# the sites one match statement returns per member: one past those shown, so a cut shows
MATCH_PER_MEMBER = PER_MEMBER + 1
# not a setting: provider rows per member that contract_edges folds
_PROVIDER_ROWS_LIMIT = 3000
# not a setting: consumer counts that contract_edges folds
_CONSUMER_ROWS_LIMIT = 5000


class ContractsMixin(CodeRepoBase):
    """Contract facts."""

    async def live_contracts_for_path(self, org: str, ns: str, path: str) -> list[dict[str, Any]]:
        """One path's live contract rows (`live_contracts_for_paths` for one path)."""
        return (await self.live_contracts_for_paths(org, ns, [path]))[path]

    async def live_contracts_for_paths(
        self, org: str, ns: str, paths: list[str]
    ) -> dict[str, list[dict[str, Any]]]:
        """The live contract rows of each path, every column (so a key-diff can mirror a
        vanished row into its tombstone), one statement per 100 paths; every requested
        path is present, with an empty list for one with no live row.

        The table is sorted by (facet_kind, name) under the namespace, so a read by path
        rides the path bloom filter. Exact mode is off: `path` is a sort-key column, so
        every version of a key carries the same path and a granule the filter skips holds
        no version of a key this read returns (the argument `GREP_FINAL_SETTINGS` makes
        for `code_chunks`)."""
        out: dict[str, list[dict[str, Any]]] = {str(p): [] for p in paths}
        for batch in _batched(sorted(out), 100):
            rows = await self._ch.query_all(
                f"""
                SELECT org, namespace, facet_kind, name, path, ordinal, line, confidence,
                       indexed_commit, tombstoned_at, created_at, version
                FROM loom.code_contract_facets FINAL
                WHERE org = {{org:String}} AND namespace = {{ns:String}}
                  AND path IN {{paths:Array(String)}} AND tombstoned_at IS NULL
                {_EXACT_OFF}
                """,
                {"org": org, "ns": ns, "paths": batch},
            )
            for r in rows:
                out.setdefault(str(r["path"]), []).append(r)
        return out

    async def orphan_contract_paths(self, org: str, ns: str, grace_s: int) -> list[str]:
        """The paths with live contract rows and no live `code_files` row whose newest
        row is older than `grace_s` seconds, in path order: the rows of a file deleted or
        renamed while a build that did not retire them served. A file being ingested
        writes its contract rows before its file row, so its young rows are kept. One
        statement for the namespace; the live paths are one key range of `code_files`."""
        rows = await self._ch.query_all(
            f"""
            SELECT path
            FROM loom.code_contract_facets FINAL
            WHERE org = {{org:String}} AND namespace = {{ns:String}}
              AND tombstoned_at IS NULL
              AND path NOT IN (
                  SELECT path FROM loom.code_files FINAL
                  WHERE org = {{org:String}} AND namespace = {{ns:String}}
                    AND tombstoned_at IS NULL
              )
            GROUP BY path
            HAVING max(created_at) < now() - toIntervalSecond({{grace_s:UInt32}})
            ORDER BY path
            {_EXACT_OFF}
            """,
            {"org": org, "ns": ns, "grace_s": grace_s},
        )
        return [str(r["path"]) for r in rows]

    async def target_facets(self, org: str, ns: str, paths: Sequence[str]) -> list[dict[str, Any]]:
        """The facets that make a definition at `paths` a contract provider: `http_route`
        test facets and `idl_def` contract facets (path, facet_kind, name, line), each
        read on its table's key, the two side by side."""
        params = {"org": org, "ns": ns, "paths": list(paths), "limit": FACET_ROWS_LIMIT}
        routes, defs = await asyncio.gather(
            self._ch.query_all(
                f"""
                SELECT path, facet_kind, name, line
                FROM loom.code_test_facets FINAL
                WHERE org = {{org:String}} AND namespace = {{ns:String}}
                  AND path IN {{paths:Array(String)}}
                  AND facet_kind = '{HTTP_ROUTE}'
                  AND tombstoned_at IS NULL
                ORDER BY path, line
                LIMIT {{limit:UInt32}}
                """,
                params,
            ),
            self._ch.query_all(
                f"""
                SELECT path, facet_kind, name, line
                FROM loom.code_contract_facets FINAL
                WHERE org = {{org:String}} AND namespace = {{ns:String}}
                  AND facet_kind = '{IDL_DEF}'
                  AND path IN {{paths:Array(String)}}
                  AND tombstoned_at IS NULL
                ORDER BY path, line
                LIMIT {{limit:UInt32}}
                {_EXACT_OFF}
                """,
                params,
            ),
        )
        return [*routes, *defs]

    async def package_exports(self, org: str, ns: str) -> list[tuple[str, str]]:
        """The namespace's published packages: (manifest path, `pkg_export` name), at
        most 200, one key range."""
        rows = await self._ch.query_all(
            f"""
            SELECT path, name
            FROM loom.code_contract_facets FINAL
            WHERE org = {{org:String}} AND namespace = {{ns:String}}
              AND facet_kind = '{PKG_EXPORT}' AND tombstoned_at IS NULL
            ORDER BY path
            LIMIT 200
            {_EXACT_OFF}
            """,
            {"org": org, "ns": ns},
        )
        return [(str(r["path"]), str(r["name"])) for r in rows]

    async def route_sites(self, org: str, ns: str) -> list[dict[str, Any]]:
        """The namespace's HTTP routes (path, line, name), page and websocket routes and
        Java annotation routes left out, at most 2,001: where a handler registered away from
        its definition is named. A Java annotation route, the only `.java` route written at
        confidence 1, keys its handler through the handler's span, so its line names none,
        and leaving it out here keeps it from filling the limit. A Spring functional route
        names its handler by a method reference on its line."""
        return await self._ch.query_all(
            f"""
            SELECT path, line, name
            FROM loom.code_test_facets FINAL
            WHERE org = {{org:String}} AND namespace = {{ns:String}}
              AND facet_kind = '{HTTP_ROUTE}' AND tombstoned_at IS NULL
              AND NOT startsWith(name, 'PAGE ') AND NOT startsWith(name, 'WS ')
              AND NOT (endsWith(path, '.java') AND confidence = 1)
            ORDER BY path, line
            LIMIT {{limit:UInt32}}
            """,
            {"org": org, "ns": ns, "limit": FACET_ROWS_LIMIT},
        )

    async def lines_naming(
        self, org: str, ns: str, model: str, sites: Sequence[tuple[str, int]], name: str
    ) -> list[dict[str, Any]]:
        """The chunks (path, start_line, end_line, content, kind) that cover one of
        `sites` (path, line) and contain `name`, case-sensitive, smallest first per path,
        at most 200. The name's `lower(content) LIKE` term lets the n-gram index skip the
        chunks without it; the caller passes a name of at least `MIN_LITERAL_BYTES`."""
        guard, params = content_predicate(name, regex=False, case_sensitive=True, param="name")
        return await self._ch.query_all(
            f"""
            SELECT path, start_line, end_line, content, kind
            FROM loom.code_chunks FINAL
            WHERE org = {{org:String}} AND namespace = {{ns:String}}
              AND embedding_model = {{model:String}}
              AND path IN {{paths:Array(String)}}
              AND tombstoned_at IS NULL AND kind != 'class_skeleton'
              AND {guard}
              AND arrayExists((p, l) -> p = path AND l >= start_line AND l <= end_line,
                              {{site_paths:Array(String)}}, {{site_lines:Array(UInt32)}})
            ORDER BY path, end_line - start_line
            LIMIT 1 BY path, start_line, end_line
            LIMIT 200
            {GREP_FINAL_SETTINGS}
            """,
            {
                **params,
                "org": org,
                "ns": ns,
                "model": model,
                "paths": sorted({p for p, _ in sites}),
                "site_paths": [p for p, _ in sites],
                "site_lines": [line for _, line in sites],
            },
        )

    async def match_contract_keys(
        self, org: str, members: Sequence[str], keys: Sequence[str]
    ) -> list[dict[str, Any]]:
        """The calls, references and imports in `members` whose name is one of `keys`
        (namespace, path, line, facet_kind, name, confidence): one row per site, its most
        confident key, and at most `MATCH_PER_MEMBER` sites per member, most confident
        first. A primary-key read: (namespace, facet_kind, name) lead the sort key."""
        return await self._ch.query_all(
            f"""
            SELECT namespace, path, line, facet_kind, name, confidence
            FROM
            (
                SELECT namespace, path, line, facet_kind, name, confidence
                FROM loom.code_contract_facets FINAL
                WHERE org = {{org:String}}
                  AND namespace IN {{members:Array(String)}}
                  AND facet_kind IN {{kinds:Array(String)}}
                  AND name IN {{keys:Array(String)}}
                  AND tombstoned_at IS NULL
                ORDER BY namespace, confidence DESC, path, line, name
                LIMIT 1 BY namespace, path, line
            )
            ORDER BY namespace, confidence DESC, path, line
            LIMIT {{per_member:UInt32}} BY namespace
            {_EXACT_OFF}
            """,
            {
                "org": org,
                "members": list(members),
                "kinds": list(CONSUMER_KINDS),
                "keys": list(keys),
                "per_member": MATCH_PER_MEMBER,
            },
        )

    async def consumer_kinds_present(self, org: str, members: Sequence[str]) -> set[str]:
        """The members holding any call, reference or import row: those whose contract
        facts were extracted. Existence only, so no FINAL; a key prefix per member."""
        rows = await self._ch.query_all(
            """
            SELECT namespace
            FROM loom.code_contract_facets
            WHERE org = {org:String} AND namespace IN {members:Array(String)}
              AND facet_kind IN {kinds:Array(String)}
            LIMIT 1 BY namespace
            """,
            {"org": org, "members": list(members), "kinds": list(CONSUMER_KINDS)},
        )
        return {str(r["namespace"]) for r in rows}

    async def site_lines(
        self, org: str, model: str, sites: Sequence[tuple[str, str, int]]
    ) -> list[dict[str, Any]]:
        """The chunks (namespace, path, start_line, end_line, content, kind) that cover
        one of `sites` (namespace, path, line), smallest first per path, at most 300: one
        read for the line text of every site shown."""
        return await self._ch.query_all(
            """
            SELECT namespace, path, start_line, end_line, content, kind
            FROM loom.code_chunks FINAL
            WHERE org = {org:String}
              AND namespace IN {nss:Array(String)}
              AND embedding_model = {model:String}
              AND path IN {paths:Array(String)}
              AND tombstoned_at IS NULL AND kind != 'class_skeleton'
              AND arrayExists(
                  (n, p, l) -> n = namespace AND p = path AND l >= start_line AND l <= end_line,
                  {site_ns:Array(String)}, {site_paths:Array(String)}, {site_lines:Array(UInt32)}
              )
            ORDER BY namespace, path, end_line - start_line
            LIMIT 1 BY namespace, path, start_line, end_line
            LIMIT 300
            """,
            {
                "org": org,
                "model": model,
                "nss": sorted({n for n, _, _ in sites}),
                "paths": sorted({p for _, p, _ in sites}),
                "site_ns": [n for n, _, _ in sites],
                "site_paths": [p for _, p, _ in sites],
                "site_lines": [line for _, _, line in sites],
            },
        )

    async def provider_facets(self, org: str, members: Sequence[str]) -> list[dict[str, Any]]:
        """What each member provides (namespace, facet_kind, name, path, line): its
        `http_route` test facets and its `idl_def` and `pkg_export` contract facets, one
        row per name, at most 3,000 per member and table."""
        params = {"org": org, "members": list(members), "limit": _PROVIDER_ROWS_LIMIT}
        routes, defs = await asyncio.gather(
            self._ch.query_all(
                f"""
                SELECT namespace, facet_kind, name, any(path) AS path, any(line) AS line
                FROM loom.code_test_facets FINAL
                WHERE org = {{org:String}} AND namespace IN {{members:Array(String)}}
                  AND facet_kind = '{HTTP_ROUTE}'
                  AND tombstoned_at IS NULL
                GROUP BY namespace, facet_kind, name
                ORDER BY namespace, facet_kind, name
                LIMIT {{limit:UInt32}} BY namespace
                """,
                params,
            ),
            self._ch.query_all(
                f"""
                SELECT namespace, facet_kind, name, any(path) AS path, any(line) AS line
                FROM loom.code_contract_facets FINAL
                WHERE org = {{org:String}} AND namespace IN {{members:Array(String)}}
                  AND facet_kind IN ('{IDL_DEF}', '{PKG_EXPORT}')
                  AND tombstoned_at IS NULL
                GROUP BY namespace, facet_kind, name
                ORDER BY namespace, facet_kind, name
                LIMIT {{limit:UInt32}} BY namespace
                {_EXACT_OFF}
                """,
                params,
            ),
        )
        return [*routes, *defs]

    async def consumer_counts(
        self, org: str, members: Sequence[str], keys: Sequence[str], packages: Sequence[str]
    ) -> list[dict[str, Any]]:
        """The consumer sites in `members`, a site one (path, line), counted per
        (namespace, facet_kind, names), `names` the sorted names a site holds of those
        asked for: calls and references whose name is one of `keys`, and imports whose
        name starts with one of `packages` (`<eco>:<package>`, each a key range of the
        `pkg_import` names), so a submodule's import is read too and a longer package
        name sharing the prefix is dropped by the fold (`contracts.fold_edges`). A site
        holding several of them (an IDL reference's exact and `~` spellings, an import of
        two symbols) counts once. At most 5,000 counts each, the two reads side by side.
        The keys are bound a form field's worth at a time (`ch_params.chunks`), every
        part in the one statement, so a site whose names fall in two parts still counts
        once."""
        params: dict[str, Any] = {
            "org": org,
            "members": list(members),
            "limit": _CONSUMER_ROWS_LIMIT,
        }
        reads = []
        if keys:
            parts = list(chunks(keys))
            terms = " OR ".join(f"name IN {{k{i}:Array(String)}}" for i in range(len(parts)))
            reads.append(
                self._ch.query_all(
                    _site_counts(f"facet_kind IN {{kinds:Array(String)}} AND ({terms})"),
                    {
                        **params,
                        "kinds": [k for k in CONSUMER_KINDS if k != PKG_IMPORT],
                        **{f"k{i}": part for i, part in enumerate(parts)},
                    },
                )
            )
        if packages:
            terms = " OR ".join(f"startsWith(name, {{p{i}:String}})" for i in range(len(packages)))
            reads.append(
                self._ch.query_all(
                    _site_counts(f"facet_kind = '{PKG_IMPORT}' AND ({terms})"),
                    {**params, **{f"p{i}": p for i, p in enumerate(packages)}},
                )
            )
        return [r for rows in await asyncio.gather(*reads) for r in rows]


def _site_counts(match: str) -> str:
    """`consumer_counts`' statement over the consumer rows `match` selects: each site's
    names, then the sites per (namespace, facet_kind, names)."""
    return f"""
        SELECT namespace, facet_kind, names, count() AS sites
        FROM
        (
            SELECT namespace, facet_kind, arraySort(groupUniqArray(name)) AS names
            FROM loom.code_contract_facets FINAL
            WHERE org = {{org:String}} AND namespace IN {{members:Array(String)}}
              AND {match}
              AND tombstoned_at IS NULL
            GROUP BY namespace, facet_kind, path, line
        )
        GROUP BY namespace, facet_kind, names
        ORDER BY sites DESC, namespace, names
        LIMIT {{limit:UInt32}}
        {_EXACT_OFF}
        """
