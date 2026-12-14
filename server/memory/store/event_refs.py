"""Statements over loom.memory_event_refs: the PRs and issues a memory's text names, which
the link worker writes (`server.memory.app.event_refs`) and reads join to the PR-history
mirror. Every read selects `memory_id` as stored and turns it into text here: an alias of
that name would be what WHERE reads, a String against the UUID the key holds."""

from __future__ import annotations

import time
from collections.abc import Mapping, Sequence
from datetime import datetime
from typing import Any

from server.core.ch_params import chunks
from server.core.datetimes import naive_utc_now
from server.core.hashing import hash_text
from server.core.repo_base import _CHClient, _default_client, query_all_sliced
from server.memory.domain.event_refs import CUE_CLASSES, MAX_REFS
from server.memory.domain.trust import hash_is_set
from server.memory.store.code_links import drop_rows_of_erased

TABLE = "loom.memory_event_refs"

# Every column, with the value a row that does not set it holds.
COLS: dict[str, Any] = {
    "org": "",
    "namespace": "",
    "memory_id": "",
    "code_namespace": "",
    "ref": "",
    "agent": "",
    "user_id": "-",
    "session_id": "-",
    "memory_key": "",
    "cue": "",
    "cue_version": 0,
    "inputs_hash": "",
    "written_at": None,
    "tombstoned_at": None,
    "version": 0,
}

_COLUMNS = ", ".join(COLS)
_LIVE = f"SELECT {_COLUMNS} FROM {TABLE} FINAL WHERE org = {{org:String}}"
# a ref with in-flight wording, of a repository indexed here: the only kind that can mark
_CUED = "cue != '' AND NOT startsWith(code_namespace, 'repo:')"


def ref_row(
    base: Mapping[str, Any] | None = None, *, follows: int | None = None, **fields: Any
) -> dict[str, Any]:
    """A full ref row: `base` (a row read back) with `fields` over it, a fresh version;
    with `follows`, the version right after that one, so the write beats the row it read
    even on a host whose clock is behind."""
    if unknown := fields.keys() - COLS.keys():
        raise TypeError(f"no such ref column: {', '.join(sorted(unknown))}")
    read: Mapping[str, Any] = base or {}
    row = {k: read.get(k, default) for k, default in COLS.items()} | fields
    row["version"] = time.time_ns() if follows is None else follows + 1
    return row


def ref_tombstones(rows: Sequence[Mapping[str, Any]]) -> list[dict[str, Any]]:
    """`rows` deleted, each one version above the row read."""
    now = naive_utc_now()
    return [ref_row(r, follows=int(r["version"]), tombstoned_at=now) for r in rows]


async def insert(rows: list[dict[str, Any]], *, ch: _CHClient | None = None) -> None:
    """Write `rows`; where an org had a recent erasure, delete those of gone memories
    again, as the link store does."""
    if not rows:
        return
    ch = ch or _default_client()
    await ch.insert(TABLE, rows)
    await drop_rows_of_erased(ch, TABLE, rows)


def _refs(rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Ref rows read back, `memory_id` (a UUID) as text."""
    for r in rows:
        r["memory_id"] = str(r["memory_id"])
    return rows


async def refs_for_memories(
    org: str, keys: Sequence[tuple[str, str]], *, ch: _CHClient | None = None
) -> list[dict[str, Any]]:
    """The live refs of these (namespace, memory_id) memories."""
    return await _for_memories(org, keys, "", ch=ch)


async def refs_for_memories_in(
    keys: Sequence[tuple[str, str, str]], *, ch: _CHClient | None = None
) -> list[dict[str, Any]]:
    """`refs_for_memories` for (org, namespace, memory_id) memories of any number of orgs,
    in one read on the sort key's prefix."""
    if not keys:
        return []
    rows = await query_all_sliced(
        ch or _default_client(),
        f"SELECT {_COLUMNS} FROM {TABLE} FINAL "
        "WHERE (org, namespace, memory_id) IN {keys:Array(Tuple(String, String, UUID))} "
        "AND tombstoned_at IS NULL LIMIT {lim:UInt32}",
        {"keys": sorted(set(keys)), "lim": len(keys) * MAX_REFS},
        "keys",
    )
    return _refs(rows)


async def cued_for_memories(
    org: str, keys: Sequence[tuple[str, str]], *, ch: _CHClient | None = None
) -> list[dict[str, Any]]:
    """The live refs of these (namespace, memory_id) memories that can mark: cued, and
    of a repository indexed here."""
    return await _for_memories(org, keys, f" AND {_CUED}", ch=ch)


async def _for_memories(
    org: str, keys: Sequence[tuple[str, str]], narrow: str, *, ch: _CHClient | None
) -> list[dict[str, Any]]:
    if not keys:
        return []
    rows = await query_all_sliced(
        ch or _default_client(),
        f"{_LIVE} AND (namespace, memory_id) IN {{keys:Array(Tuple(String, UUID))}} "
        f"AND tombstoned_at IS NULL{narrow} LIMIT {{lim:UInt32}}",
        {"org": org, "keys": sorted(set(keys)), "lim": len(keys) * MAX_REFS},
        "keys",
    )
    return _refs(rows)


async def cued_in_namespace(
    org: str,
    ns: str,
    *,
    cns: str = "",
    keys: Sequence[str] = (),
    limit: int = 10_000,
    ch: _CHClient | None = None,
) -> list[dict[str, Any]]:
    """Up to `limit` of the namespace's live refs that can mark: of the code namespace
    `cns` and the memories under `keys`, when given. In key order; with `keys`, in key
    order within each slice of them, the first slices first. A full read means there may
    be more."""
    sql = f"{_LIVE} AND namespace = {{ns:String}} AND tombstoned_at IS NULL AND {_CUED}"
    if cns:
        sql += " AND code_namespace = {cns:String}"
    params: dict[str, Any] = {"org": org, "ns": ns, "cns": cns, "lim": int(limit)}
    order = " ORDER BY memory_id, code_namespace, ref LIMIT {lim:UInt32}"
    ch = ch or _default_client()
    if not keys:
        return _refs(await ch.query_all(sql + order, params=params))
    # a long key list is read a slice at a time, each slice up to the limit
    rows = await query_all_sliced(
        ch,
        sql + " AND memory_key IN {keys:Array(String)}" + order,
        params | {"keys": sorted(set(keys))},
        "keys",
    )
    return _refs(rows[: int(limit)])


async def code_namespaces_of(
    org: str, ns: str, *, limit: int = 20, ch: _CHClient | None = None
) -> list[str]:
    """The code namespaces (a `repo:` tag for a repository not indexed here) the
    namespace's refs name, up to `limit`. Read without FINAL: a repository whose refs
    were all tombstoned since may be among them."""
    rows = await (ch or _default_client()).query_all(
        f"SELECT DISTINCT code_namespace FROM {TABLE} WHERE org = {{org:String}} "
        "AND namespace = {ns:String} AND tombstoned_at IS NULL LIMIT {lim:UInt32}",
        params={"org": org, "ns": ns, "lim": int(limit)},
    )
    return [str(r["code_namespace"]) for r in rows]


async def has_cued_refs(
    org: str, ns: str, code_namespaces: Sequence[str], *, ch: _CHClient | None = None
) -> bool:
    """Whether a memory of the namespace names a PR or issue of these code namespaces (a
    trunk, or the `repo:` tag of a repository not indexed here) in wording a read
    honours: one read on the sort key's (org, namespace) prefix that stops at the first
    row. Read without FINAL, as `code_namespaces_of`: a ref tombstoned since may still
    answer, which at worst shows the startup gap line one more week."""
    if not code_namespaces:
        return False
    rows = await (ch or _default_client()).query_all(
        f"SELECT 1 AS found FROM {TABLE} WHERE org = {{org:String}} AND namespace = {{ns:String}} "
        "AND code_namespace IN {cns:Array(String)} AND cue IN {cues:Array(String)} "
        "AND tombstoned_at IS NULL LIMIT 1",
        params={
            "org": org,
            "ns": ns,
            "cns": sorted(set(code_namespaces)),
            "cues": sorted(CUE_CLASSES),
        },
    )
    return bool(rows)


async def ref_repos(limit: int = 10_000, *, ch: _CHClient | None = None) -> list[tuple[str, str]]:
    """Every (org, code namespace) whose memories name a PR or issue, up to `limit`;
    repositories not indexed here left out. Read without FINAL, as `code_namespaces_of`."""
    rows = await (ch or _default_client()).query_all(
        f"SELECT DISTINCT org, code_namespace FROM {TABLE} WHERE tombstoned_at IS NULL "
        "AND NOT startsWith(code_namespace, 'repo:') LIMIT {lim:UInt32}",
        params={"lim": int(limit)},
    )
    return [(str(r["org"]), str(r["code_namespace"])) for r in rows]


_FIRST_WRITTEN = """
SELECT toString(memory_id) AS mid, toString(content_sha256) AS sha, min(updated_at) AS at
FROM loom.memory_versions
WHERE org = {org:String}
  AND (namespace, agent, user_id, session_id, memory_key)
      IN {idents:Array(Tuple(String, String, String, String, String))}
  AND content_sha256 IN {shas:Array(String)}
GROUP BY memory_id, content_sha256
"""


def _wanted(heads: Sequence[Mapping[str, Any]], columns: Sequence[str]) -> list[tuple[str, ...]]:
    """The `columns` of each head whose hash is set, then that hash."""
    return sorted(
        {
            (*(str(h[c]) for c in columns), sha)
            for h in heads
            if hash_is_set(sha := hash_text(h["sha"]))
        }
    )


async def first_written(
    org: str, heads: Sequence[Mapping[str, Any]], *, ch: _CHClient | None = None
) -> dict[tuple[str, str], datetime]:
    """(mid, sha) -> when that text of the memory was first written: the earliest
    version of its key with that hash. A pin, lock, tag or verify writes the text again
    and moves `updated_at`, never this. A head whose hash is unset, or whose text is
    older than the history, has no entry."""
    wanted = _wanted(heads, ("namespace", "agent", "user_id", "session_id", "memory_key"))
    ch = ch or _default_client()
    out: dict[tuple[str, str], datetime] = {}
    # each slice binds its identities and their hashes, each list no longer than the slice
    for part in chunks(wanted):
        rows = await ch.query_all(
            _FIRST_WRITTEN,
            params={
                "org": org,
                "idents": [w[:5] for w in part],
                "shas": sorted({w[5] for w in part}),
            },
        )
        for r in rows:
            out[(str(r["mid"]), hash_text(r["sha"]))] = r["at"]
    return out


_FIRST_WRITTEN_IN = """
SELECT org, toString(memory_id) AS mid, toString(content_sha256) AS sha, min(updated_at) AS at
FROM loom.memory_versions
WHERE (org, namespace, agent, user_id, session_id, memory_key)
      IN {idents:Array(Tuple(String, String, String, String, String, String))}
  AND content_sha256 IN {shas:Array(String)}
GROUP BY org, memory_id, content_sha256
"""


async def first_written_in(
    heads: Sequence[Mapping[str, Any]], *, ch: _CHClient | None = None
) -> dict[str, dict[tuple[str, str], datetime]]:
    """`first_written` for the heads of any number of orgs, in one read: org -> (mid,
    sha) -> when that text was first written."""
    wanted = _wanted(heads, ("org", "namespace", "agent", "user_id", "session_id", "memory_key"))
    ch = ch or _default_client()
    out: dict[str, dict[tuple[str, str], datetime]] = {}
    for part in chunks(wanted):
        rows = await ch.query_all(
            _FIRST_WRITTEN_IN,
            params={"idents": [w[:6] for w in part], "shas": sorted({w[6] for w in part})},
        )
        for r in rows:
            out.setdefault(str(r["org"]), {})[(str(r["mid"]), hash_text(r["sha"]))] = r["at"]
    return out
