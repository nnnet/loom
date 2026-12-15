"""Erasure statements of `loom.discussion_turns`, the turn maps of meeting and chat
documents: speaker labels, participants and their emails per document revision.

A namespace's rows go with it. A user's rows go by whole key: every version of a key
holds the same writer's map, so a key holding a row of the user loses every version. A
repair after a completed erasure (`before`) deletes only the versions written before its
census, so a key written since keeps its newer versions.
"""

from __future__ import annotations

from collections.abc import Sequence
from datetime import datetime
from typing import Any

from server.core.ch import sequential_reads
from server.core.ch_params import chunks
from server.core.repo_base import _CHClient, _default_client, query_all_sliced
from server.erasure.store import steps_held
from server.erasure.store.census import _count_deadline
from server.erasure.store.mutations import (
    delete_scoped,
    doc_filter_sql,
    ns_list_predicate,
    run_lightweight_delete,
)
from server.erasure.store.predicates import NS_EQ

TABLE = "loom.discussion_turns"
# `uids`: the user's spellings, lower-cased (`folded_spellings`); `user_id` keeps the case
# the token gave it
_USER_IN = "lowerUTF8(user_id) IN {uids:Array(String)}"
_BEFORE = "version < toUnixTimestamp64Nano({cut:DateTime64(3)})"
_KEY = ("namespace", "source_uri", "revision")  # the ORDER BY after `org`
_KEYS_WHERE = (
    "org = {org:String} AND (namespace, source_uri, revision)"
    " IN {keys:Array(Tuple(String, String, UInt64))}"
)


async def delete_by_namespace(
    org: str,
    namespace: str | Sequence[str],
    *,
    before: datetime | None = None,
    ch: _CHClient | None = None,
) -> int:
    """Delete every map of the namespace (or namespaces), or with `before` only the
    versions written before that time. The rows deleted."""
    params: dict[str, Any] = {"ns": namespace}
    where = NS_EQ
    if before is not None:
        params["cut"] = before
        where += f" AND {_BEFORE}"
    return await delete_scoped(TABLE, org=org, scope_where=where, params=params, ch=ch)


async def delete_by_user(
    org: str,
    spellings: Sequence[str],
    *,
    before: datetime | None = None,
    ch: _CHClient | None = None,
) -> int:
    """Delete every key that holds a row of the user (`spellings`: every spelling of its
    user id, lower-cased), whole; with `before`, only the versions written before that
    time. The rows deleted."""
    ch = ch or _default_client()
    # A held document's maps are never read, so their keys are never bound.
    kept, keyed = doc_filter_sql(TABLE)
    keyed = {**keyed, "org": org}
    cut = kept
    if before is not None:
        keyed["cut"] = before
        cut = f" AND {_BEFORE}{kept}"
    user = f"org = {{org:String}} AND {_USER_IN}{cut}"
    keys = await _user_keys(ch, user, keyed | {"uids": list(spellings)})
    n = 0
    for part in chunks(keys):
        n += await _delete_rows(ch, _KEYS_WHERE + cut, keyed | {"keys": part})
    return n


async def _user_keys(
    ch: _CHClient, where: str, params: dict[str, Any]
) -> list[tuple[str, str, int]]:
    """The keys with a version matching `where`, the spellings bound a slice at a time."""
    with sequential_reads():
        found = await query_all_sliced(
            ch, f"SELECT DISTINCT {', '.join(_KEY)} FROM {TABLE} WHERE {where}", params, "uids"
        )
    return sorted({(str(r["namespace"]), str(r["source_uri"]), int(r["revision"])) for r in found})


async def _delete_rows(ch: _CHClient, where: str, params: dict[str, Any]) -> int:
    row = await ch.query_one(f"SELECT count() AS n FROM {TABLE} WHERE {where}", params)
    n = int((row or {}).get("n") or 0)
    if n:
        await run_lightweight_delete(TABLE, where=where, params=params, ch=ch)
    return n


async def count_before(
    org: str,
    scope_type: str,
    scope: str | Sequence[str],
    *,
    spellings: Sequence[str],
    verified_at: datetime,
    ch: _CHClient | None = None,
) -> int:
    """The maps in a completed erasure's scope written before its census (`verified_at`):
    a namespace's, or a user's under any of `spellings`."""
    if scope_type == "namespace":
        where = NS_EQ if isinstance(scope, str) else ns_list_predicate(NS_EQ)
        params: dict[str, Any] = {"ns": scope if isinstance(scope, str) else list(scope)}
    else:
        where, params = _USER_IN, {"uids": list(spellings)}
    params |= {"org": org, "cut": verified_at}
    # The maps a legal hold keeps are not the erasure's to have deleted.
    await steps_held.bind_held(params, org, scope_type, scope, ch=ch)
    with _count_deadline(scope_type):
        row = await (ch or _default_client()).query_one(
            f"SELECT count() AS n FROM {TABLE}"
            f" WHERE org = {{org:String}} AND {where} AND {_BEFORE}"
            + steps_held.held_exclusion(TABLE, scope_type, params.get("held_ns")),
            params,
        )
    return int((row or {}).get("n") or 0)


__all__ = ["TABLE", "count_before", "delete_by_namespace", "delete_by_user"]
