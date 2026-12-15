"""The base every code-plane reader mixin builds on: the injected client,
the generic insert, the per-namespace index state (watermarks) and the
tombstone / move mirrors of a live row.
"""

from __future__ import annotations

import contextlib
from collections.abc import Callable, Iterator
from contextvars import ContextVar
from datetime import datetime
from typing import Any

from server.code.domain.index.state import (
    SCIP_STALE_PREFIX,
    IndexState,
    StateEntry,
)
from server.code.store.index.repair_evidence import capture_written_rows
from server.code.store.index.rows import (
    _TABLE_COLS,
    VERSION_INVARIANT_COLS,
    _mirror_row,
)
from server.core.ch import checked_attempts, own_write_reads
from server.core.ch_params import chunks
from server.core.datetimes import naive_utc_now as _now
from server.core.repo_base import _CHClient, _default_client
from server.core.versions import next_version

# The check every write below makes first while a pass holds an entry's lease
# (`entry_lock.fenced`): once the lease is lost, the pass writes no more rows or state.
write_fence: ContextVar[Callable[[], None] | None] = ContextVar("code_write_fence", default=None)


@contextlib.contextmanager
def _fenced() -> Iterator[None]:
    """The block's write checked by the fence: once here, before the reads the client
    makes for it, then before each attempt the client sends, a retry's included."""
    check = write_fence.get()
    if check is None:
        yield
        return
    check()
    with checked_attempts(check):
        yield


class CodeRepoBase:
    """The injected ClickHouse client plus the operations every domain uses:
    `insert_rows`, the `code_index_state` rows, and row mirroring."""

    def __init__(self, ch: _CHClient | None = None) -> None:
        self._ch = ch or _default_client()

    async def _fenced_insert(self, table: str, rows: list[dict[str, Any]]) -> None:
        with _fenced():
            await self._ch.insert(table, rows)

    async def insert_rows(self, table: str, rows: list[dict[str, Any]]) -> None:
        if not rows:
            return
        cols = _TABLE_COLS.get(table)
        if cols is not None:
            for r in rows:
                missing = set(cols) - set(r)
                if missing:
                    raise ValueError(
                        f"{table}: row missing columns {sorted(missing)} — use build_row()"
                    )
        if table == "code_chunks":
            # A label mapped to its own table (another vector width) is
            # written there; everything else keeps the one insert.
            from server.core.vectors.code_tables import code_vector_table

            by_table: dict[str, list[dict[str, Any]]] = {}
            for r in rows:
                label = str(r.get("embedding_model") or "")
                by_table.setdefault(code_vector_table(label), []).append(r)
            for target, part in by_table.items():
                await self._fenced_insert(target, part)
            # A served-label row is mirrored, cut to its prefix, into every
            # configured twin table — tombstones and
            # placeholders too, so the twin follows the served rows' lifecycle.
            from server.code.domain.index.prefix_twin import twin_rows

            for target, part in twin_rows(rows).items():
                await self._fenced_insert(target, part)
            capture_written_rows(table, rows)
            return
        await self._fenced_insert(f"loom.{table}", rows)
        capture_written_rows(table, rows)

    async def get_state(self, org: str, ns: str, key: str) -> str:
        return await self.get_state_or_none(org, ns, key) or ""

    async def get_state_or_none(self, org: str, ns: str, key: str) -> str | None:
        """The `key` row's value, None when the namespace has no such row ("" is a
        row that holds an empty value)."""
        row = await self._ch.query_one(
            """
            SELECT state_value FROM loom.code_index_state FINAL
            WHERE org = {org:String} AND namespace = {ns:String}
              AND state_key = {key:String}
            """,
            {"org": org, "ns": ns, "key": key},
        )
        return str(row["state_value"] or "") if row else None

    async def state_generation(self, org: str, ns: str) -> int:
        """The sum of the versions of the namespace's live state rows, one per key, 0
        when it has none. Each `set_state` writes past its key's newest row
        (`set_state`), so the sum moves on every write that FINAL reads, whatever another
        key's clock, and every writer of the name table records state after its write: the
        stream's `git_head`, a bootstrap's or backfill's cursor and `git_head`, every heal and a
        `--paths-file` repair (`name_table`, so the server's reconcile and re-chunk and
        `loom code reconcile --heal`), the dependents drain (`dependents_pending`), and
        the compiler tier's watermarks. So the value moves when the name table does,
        also at a fixed indexed commit. Routine rows written on every ingest pass
        (`clone_head`) move it too: name answers live about one ingest interval. A point
        read on the namespace's few rows."""
        row = await self._ch.query_one(
            """
            SELECT sum(toUInt128(version)) AS generation FROM loom.code_index_state FINAL
            WHERE org = {org:String} AND namespace = {ns:String}
            """,
            {"org": org, "ns": ns},
        )
        return int(row["generation"] or 0) if row else 0

    async def state_values_for_keys(self, keys: list[str]) -> dict[str, dict[tuple[str, str], str]]:
        """key -> (org, namespace) -> value of the `keys` state rows in every namespace
        that has one, across orgs, in one read; the org stays in the key because two orgs
        can hold the same namespace name. A key with no rows maps to {}."""
        rows = await self._ch.query_all(
            """
            SELECT org, namespace, state_key, state_value FROM loom.code_index_state FINAL
            WHERE state_key IN {keys:Array(String)}
            """,
            {"keys": keys},
        )
        out: dict[str, dict[tuple[str, str], str]] = {k: {} for k in keys}
        for r in rows:
            key = (str(r["org"]), str(r["namespace"]))
            out[str(r["state_key"])][key] = str(r.get("state_value") or "")
        return out

    async def get_states(self, org: str, ns: str, keys: list[str]) -> dict[str, str]:
        """The values of the namespace's `keys` rows, one statement; a key with no row is
        left out."""
        rows = await self._ch.query_all(
            """
            SELECT state_key, state_value FROM loom.code_index_state FINAL
            WHERE org = {org:String} AND namespace = {ns:String}
              AND state_key IN {keys:Array(String)}
            """,
            {"org": org, "ns": ns, "keys": keys},
        )
        return {str(r["state_key"]): str(r["state_value"] or "") for r in rows}

    async def tier_records(self, prefix: str) -> list[dict[str, Any]]:
        """Every `prefix` record (the tier-health family) as (org, namespace, tier) and,
        for a failing one, its value ('' for the rest). A record `forget` emptied is not
        read. The prefix prunes no granule (state_key is the key's third column): one
        FINAL pass over the table; the caller keeps the entries it configures, since a
        list of thousands of entries is longer than one parameter carries."""
        return await self._ch.query_all(
            """
            SELECT org, namespace,
                   substring(state_key, length({p:String}) + 1) AS tier,
                   if(JSONExtractString(state_value, 'state') = 'failing', state_value, '')
                       AS failing
            FROM loom.code_index_state FINAL
            WHERE startsWith(state_key, {p:String}) AND state_value != ''
            """,
            {"p": prefix},
        )

    async def all_state(self, org: str, ns: str) -> IndexState:
        rows = await self._ch.query_all(
            """
            SELECT state_key, state_value, detail, updated_at
            FROM loom.code_index_state FINAL
            WHERE org = {org:String} AND namespace = {ns:String}
              AND NOT startsWith(state_key, {stale:String})
            ORDER BY state_key
            """,
            {"org": org, "ns": ns, "stale": SCIP_STALE_PREFIX},
        )
        return {
            str(r["state_key"]): StateEntry(
                value=r["state_value"], detail=r["detail"], updated_at=r["updated_at"]
            )
            for r in rows
        }

    async def all_state_many(
        self, pairs: list[tuple[str, str]]
    ) -> dict[tuple[str, str], IndexState]:
        """Every namespace's state in one statement: one `IN` over the (org,
        namespace) pairs instead of one `code_index_state` read per
        configured namespace. A namespace with no rows maps to {}."""
        if not pairs:
            return {}
        rows = await self._ch.query_all(
            """
            SELECT org, namespace, state_key, state_value, detail, updated_at
            FROM loom.code_index_state FINAL
            WHERE (org, namespace) IN {pairs:Array(Tuple(String, String))}
              AND NOT startsWith(state_key, {stale:String})
            ORDER BY org, namespace, state_key
            """,
            {"pairs": [(str(o), str(n)) for o, n in pairs], "stale": SCIP_STALE_PREFIX},
        )
        out: dict[tuple[str, str], IndexState] = {(str(o), str(n)): {} for o, n in pairs}
        for r in rows:
            out.setdefault((str(r["org"]), str(r["namespace"])), {})[str(r["state_key"])] = (
                StateEntry(value=r["state_value"], detail=r["detail"], updated_at=r["updated_at"])
            )
        return out

    async def set_state(
        self, org: str, ns: str, key: str, value: str, detail: str = "", at: datetime | None = None
    ) -> None:
        """Write the `key` row at a version past that key's newest row, on ClickHouse's
        clock (`next_version`). Workers on several hosts write one namespace's state, and
        a row written on a clock behind its key's newest would neither move
        `state_generation` nor, under FINAL, replace that row. The floor is the key's
        alone: a previous build still writes on its own clock, and another key's row
        ahead of it must not put this build's rows past that build's next write. `at` is
        the row's `updated_at`, naive UTC (a watermark's time from `watermark_time`),
        default now; the version is still `next_version`."""
        version = await next_version(
            self._ch, "loom.code_index_state", {"org": org, "namespace": ns, "state_key": key}
        )
        await self._fenced_insert(
            "loom.code_index_state",
            [
                {
                    "org": org,
                    "namespace": ns,
                    "state_key": key,
                    "state_value": value,
                    "detail": detail,
                    "updated_at": at or _now(),
                    "version": version,
                }
            ],
        )

    async def set_states(self, org: str, ns: str, values: dict[str, str]) -> None:
        """Several state rows of one namespace, one version read and one insert for each
        group of keys one bound parameter carries (`chunks`), at a version past every
        key's newest row in the group, on ClickHouse's clock. The floor is the newest
        version among the group's keys, which `set_state` avoids for keys a previous
        build writes on its own clock; this is for the stale marks, which no other build
        writes, so a full tree of them costs a few reads instead of one a key."""
        for keys in chunks(sorted(values)):
            with own_write_reads():  # the newest row may have landed a moment ago elsewhere
                row = await self._ch.query_one(
                    """
                    SELECT greatest(toUInt64(toUnixTimestamp64Nano(now64(9))), max(version) + 1)
                        AS v
                    FROM loom.code_index_state
                    WHERE org = {org:String} AND namespace = {ns:String}
                      AND state_key IN {keys:Array(String)}
                    """,
                    {"org": org, "ns": ns, "keys": keys},
                )
            assert row is not None  # an aggregate with no GROUP BY answers one row
            version, now = int(row["v"]), _now()
            await self._fenced_insert(
                "loom.code_index_state",
                [
                    {
                        "org": org,
                        "namespace": ns,
                        "state_key": key,
                        "state_value": values[key],
                        "detail": "",
                        "updated_at": now,
                        "version": version,
                    }
                    for key in keys
                ],
            )

    async def state_rows_for_keys(
        self, keys: list[str], pairs: list[tuple[str, str]] | None = None
    ) -> tuple[dict[str, dict[tuple[str, str], StateEntry]], int]:
        """key -> (org, namespace) -> the `keys` rows (value, detail, version) in every
        namespace that has one (only the (org, namespace) `pairs`, when given), and
        ClickHouse's clock in ns, in one read."""
        sql = """
            SELECT org, namespace, state_key, state_value, detail, updated_at, version,
                   toUInt64(toUnixTimestamp64Nano(now64(9))) AS now_ns
            FROM loom.code_index_state FINAL
            WHERE state_key IN {keys:Array(String)}
            """
        params: dict[str, Any] = {"keys": keys}
        if pairs is not None:
            sql += "AND (org, namespace) IN {pairs:Array(Tuple(String, String))}"
            params["pairs"] = pairs
        rows = await self._ch.query_all(sql, params)
        out: dict[str, dict[tuple[str, str], StateEntry]] = {k: {} for k in keys}
        now_ns = 0
        for r in rows:
            out[str(r["state_key"])][(str(r["org"]), str(r["namespace"]))] = StateEntry(
                value=str(r["state_value"] or ""),
                detail=str(r["detail"] or ""),
                updated_at=r["updated_at"],
                version=int(r["version"]),
            )
            now_ns = int(r["now_ns"])
        if not rows:
            row = await self._ch.query_one(
                "SELECT toUInt64(toUnixTimestamp64Nano(now64(9))) AS now_ns", {}
            )
            now_ns = int((row or {}).get("now_ns") or 0)
        return out, now_ns

    async def write_key_rows(self, key: str, rows: dict[tuple[str, str], tuple[str, str]]) -> None:
        """The `key` row of many namespaces ((org, namespace) -> (value, detail)) in one
        insert, at a version past the newest row of the key among them, on ClickHouse's
        clock: for keys no previous build writes (the anchor worker's pass details and
        write stamps). The namespaces are read a slice at a time: a pass's details name
        every repository it followed."""
        if not rows:
            return
        pairs = sorted(rows)
        version = 0
        with own_write_reads():
            for part in chunks(pairs):
                got = await self._ch.query_one(
                    """
                    SELECT greatest(toUInt64(toUnixTimestamp64Nano(now64(9))), max(version) + 1)
                           AS v
                    FROM loom.code_index_state
                    WHERE state_key = {key:String}
                      AND (org, namespace) IN {pairs:Array(Tuple(String, String))}
                    """,
                    {"key": key, "pairs": part},
                )
                assert got is not None  # an aggregate with no GROUP BY answers one row
                version = max(version, int(got["v"]))
        now = _now()
        await self._fenced_insert(
            "loom.code_index_state",
            [
                {
                    "org": org,
                    "namespace": ns,
                    "state_key": key,
                    "state_value": rows[(org, ns)][0],
                    "detail": rows[(org, ns)][1],
                    "updated_at": now,
                    "version": version,
                }
                for org, ns in pairs
            ],
        )

    async def state_with_prefix(self, org: str, ns: str, prefix: str) -> dict[str, str]:
        """key -> value of the namespace's non-empty state rows whose key starts with
        `prefix`: a worker's cursors, the (org, namespace) prefix of the key."""
        rows = await self._ch.query_all(
            """
            SELECT state_key, state_value FROM loom.code_index_state FINAL
            WHERE org = {org:String} AND namespace = {ns:String}
              AND startsWith(state_key, {p:String}) AND state_value != ''
            """,
            {"org": org, "ns": ns, "p": prefix},
        )
        return {str(r["state_key"]): str(r["state_value"]) for r in rows}

    async def state_of_keys(self, org: str, ns: str, keys: list[str]) -> dict[str, str]:
        """key -> value of the namespace's non-empty state rows among `keys`."""
        rows = await self._ch.query_all(
            """
            SELECT state_key, state_value FROM loom.code_index_state FINAL
            WHERE org = {org:String} AND namespace = {ns:String}
              AND state_key IN {keys:Array(String)} AND state_value != ''
            """,
            {"org": org, "ns": ns, "keys": sorted(keys)},
        )
        return {str(r["state_key"]): str(r["state_value"]) for r in rows}

    async def delete_state_keys(self, org: str, ns: str, keys: list[str]) -> None:
        """Every version of those state rows: a cursor that named an address leaves no
        older version behind."""
        for part in chunks(sorted(keys)):
            with _fenced():
                await self._ch.execute(
                    "DELETE FROM loom.code_index_state WHERE org = {org:String}"
                    " AND namespace = {ns:String} AND state_key IN {keys:Array(String)}"
                    " SETTINGS lightweight_deletes_sync = 2",
                    params={"org": org, "ns": ns, "keys": part},
                )

    async def rewrite_state(
        self, org: str, ns: str, key: str, value: str, detail: str = ""
    ) -> None:
        """`set_state` for a key that processes on several hosts rewrite in turn under a
        claim (the dependents record): the row's version is past the key's newest row, on
        ClickHouse's clock (`next_version`), so the writer that holds the claim replaces
        that row under FINAL whatever its own clock."""
        version = await next_version(
            self._ch, "loom.code_index_state", {"org": org, "namespace": ns, "state_key": key}
        )
        await self._fenced_insert(
            "loom.code_index_state",
            [
                {
                    "org": org,
                    "namespace": ns,
                    "state_key": key,
                    "state_value": value,
                    "detail": detail,
                    "updated_at": _now(),
                    "version": version,
                }
            ],
        )

    @staticmethod
    def tombstone_of(table: str, live_row: dict[str, Any]) -> dict[str, Any]:
        """Mirror a live row into its tombstone version row."""
        row = _mirror_row(table, live_row)
        row["tombstoned_at"] = _now()
        if table == "code_answers":
            # A tombstone only hides the entry. Written after an erasure or a redact deleted
            # the row it was read from, a copy of the text would bring back what they deleted.
            row["answer"] = row["citations"] = ""
        return row

    @staticmethod
    def moved_of(table: str, live_row: dict[str, Any], **updates: Any) -> dict[str, Any]:
        """Mirror a live row into a newer version with `updates` applied —
        how a content-identical chunk or symbol that MOVED in its file gets
        its span refreshed without re-embedding or re-deriving anything
        else. Same ReplacingMergeTree key, higher version: FINAL keeps this
        one. Unknown columns are a loud failure (schema drift)."""
        unknown = set(updates) - set(_TABLE_COLS[table])
        if unknown:
            raise ValueError(f"{table}: unknown columns {sorted(unknown)}")
        frozen = set(updates) & VERSION_INVARIANT_COLS.get(table, frozenset())
        if frozen:
            raise ValueError(
                f"{table}: {sorted(frozen)} may not change across versions of one key "
                "(the grep statements skip FINAL's exact-mode widening on that invariant)"
            )
        row = _mirror_row(table, live_row)
        row.update(updates)
        return row
