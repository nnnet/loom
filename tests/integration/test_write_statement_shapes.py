"""The ClickHouse statements of a write, and of a read sent with no time field, are the
ones its snapshot file holds: `tests/snapshots/mode_shapes/<authority>/<op>.txt`, one
line a statement with its tables, written rows, fired views, settings and shape. The
authority is the server's (`/v1/health`), so each mode's CI job checks its own files.

A change that adds a statement, a view, a row or a setting to one of these ops changes
its file, so the diff shows it. `make write-shapes` (`LOOM_UPDATE_WRITE_SHAPES=1`)
rewrites the files of the server's authority. Against a server that lists no code
repository, each case and the rewrite fail with one message and write no file
(`_require_code_repository`): `memory.search` reads a hit's code links only where a
repository is configured.

Under the Postgres authority the rules of `tests/mode_shapes.py` then run over every
request the test sent, each judged as the op it sent: each KeeperMap statement, FINAL
read and sequential read must match an entry of `P_ALLOWED` or `P_KEPT`, and each entry
of the case's op must still match a statement and not have expired. Once every case has
run, each entry not held to every request, unless a race decides its step, must have
matched a request of one of them (`run_targets`). The server runs with
`LOOM_CH_LOG_COMMENT_SEQ_SITE`, so a sequential read names its site. A registry's
refresh read is not flagged, except the blacklist's watermark (`_WATERMARK`), and
neither is a scan a process caches (`mode_shapes.CACHED_SCANS`). Under the ClickHouse
authority `memory.set` must show its insert fences, the control that the rules see a
KeeperMap statement. A ClickHouse-authority server has no `LOOM_PG_DSN` in CI, so a
Postgres statement on one of these paths fails its request, and every request must
answer 200.

A queued insert is one line, its own; the flush ClickHouse runs later for the queue,
and the views that flush fires, belong to no single request and are not in a file.
Neither is the read of a registry that a process refreshes by time (`_REFRESH_READS`):
it is left out by the shape of its statement, so another read of the same table is a
line. So is a delete a request sends only while ClickHouse has not merged a row away
(`_UNMERGED_PURGES`): the count before it is a line of every request. A read an erasure
repeats until ClickHouse has finished its mutation (`_POLL`) is one line, whatever its
count: the count is the mutation's time.

A request that retires an orphan row, reads a shared row's consent or captures an
erasure's refusals replaces its query tag (`_SWITCHED_TAGS`), and its later statements
carry no request id; the schema guard's ledger read, a refresh read, has a tag of its
own. They are read by the tag and by the time between the send and the answer, so
`memory.demote`'s file holds its writes. The statements read that started before the
answer must be at least as many as the request's `Server-Timing` header counts, so a tag
missing from `_SWITCHED_TAGS` fails the case. The header is built before the statements
the request sends after its handler (its audit row, its tail), so a missing tag of no
more statements than those still passes.

An op is sent in a fresh org: once to fill the per-process caches (a table's column
types are read once per process), then again with a request id of its own. A cache
that expires by time is read again in some requests and not in others, so the op is
sent again in another fresh org, with the same content, and a file holds the
statements every such request issued.
"""

from __future__ import annotations

import asyncio
import difflib
import os
import re
import secrets
import time
from collections import Counter
from collections.abc import AsyncIterator, Awaitable, Callable, Iterator
from pathlib import Path
from typing import Any

import httpx
import pytest

from bench.scale_load import WORDS
from bench.write_parity import shape_counts, shape_lines
from server.core.ch_statement_text import statement_shape
from tests import mode_shapes
from tests.integration._resources import unique_org

pytestmark = pytest.mark.lite_differs(
    "the snapshots are the statements a ClickHouse server takes over HTTP: Lite's in-process "
    "chDB transport sends other settings (its own loom_query_id per statement, none of the "
    "HTTP interface's) and keeps no system.query_views_log"
)

SNAPSHOTS = Path(__file__).resolve().parents[1] / "snapshots" / "mode_shapes"
WRITES = [
    "memory.set",
    "memory.set.if_match",
    "memory.set.proposed",
    "memory.pin",
    "memory.update",
    "memory.update_by_id",
    "memory.amend",
    "memory.delete",
    "memory.delete_version",
    "memory.apply.delete",
    "memory.bulk_set",
    "memory.promote",
    "memory.demote",
    "memory.redact",
    "memory.redact.promoted",
    "erasure.request.user_id",
    "knowledge.add",
    "knowledge.delete",
    "knowledge.restore",
    "run.begin",
    "inbox.register",
    "task.create",
    "task.claim",
    "task.pull",
    "task.heartbeat",
    "task.complete",
]
# A snapshot named for one case of an op, and the op it sends.
_WIRE_OP = {
    "memory.apply.delete": "memory.apply",
    "memory.redact.promoted": "memory.redact",
    "memory.set.if_match": "memory.set",
    "memory.set.proposed": "memory.set",
    "erasure.request.user_id": "erasure.request",
}
READS = ["memory.get", "memory.list", "memory.search", "knowledge.get", "knowledge.search"]
_NS = "shapes"
_KEYS = ["first", "second"]
_BULK_ITEMS = 20
_PASSAGES = 20
# The most fresh orgs an op is sent in before its statements are judged, and when the
# files are rewritten: a statement of a cache that expired drops out of the common set.
_REPEATS = 4
_UPDATE_REPEATS = 6
# How long the statements a request leaves running after its answer may take to end.
_SETTLE_S = 30.0
# How long a request's statements must stay the same, with none running, before they
# are taken: a statement the request sends in the background (the served-reads insert
# of a search) starts after its answer, up to most of a second later on a busy host.
_QUIET_S = 2.0
# Under the Postgres authority a search right after a write runs again under sequential
# reads, while the write's publisher holds a mark for the namespace (flushed every
# `namespace_write_marks_flush_interval_s`, 5 s). The search waits for the flush, so each
# of its requests reads under the barrier instead.
_MARKED_READS = {"memory.search"}
_MARKS_FLUSHED_S = 8.0
# Under the Postgres authority a write reaches ClickHouse after its answer, and an
# erasure's statements hold the keys of the user it finds there, so the erasure case
# waits until ClickHouse holds every row its setup wrote.
_ERASED_USERS = ["erased-0", "erased-1"]
_UNPUBLISHED = """
SELECT countIf(n < {rows:UInt64}) FROM (
    SELECT uniqExact(user_id, memory_key) AS n FROM loom.memory WHERE org = {org:String}
    UNION ALL
    SELECT uniqExact(user_id, memory_key) FROM loom.memory_versions WHERE org = {org:String}
    UNION ALL
    SELECT uniqExact(user_id, memory_key) FROM loom.memory_embeddings WHERE org = {org:String}
)
"""

Call = Callable[[str, dict[str, Any]], Awaitable[dict[str, Any]]]
Bodies = Callable[[Call, dict[str, str]], Awaitable[list[dict[str, Any]]]]


def _text(n: int, words: int = 8) -> str:
    """A text of its own for each `n`, the same in every run."""
    return " ".join(WORDS[(n * 7 + j * (n % 11 + 3)) % len(WORDS)] for j in range(words))


def _document(n: int) -> str:
    return "\n\n".join(
        f"Passage {p} of document {n}. " + " ".join(_text(n * _PASSAGES + p, 12) for _ in range(40))
        for p in range(_PASSAGES)
    )


async def _stored(call: Call, ident: dict[str, str], keys: list[str]) -> list[dict[str, Any]]:
    """Each key set once, with a text of its own; the answers, in order."""
    out = []
    for i, key in enumerate(keys):
        body = {**ident, "memory_key": key, "memory_type": "semantic", "value": _text(100 + i)}
        out.append(await call("memory.set", body))
    return out


async def _set(call: Call, ident: dict[str, str]) -> list[dict[str, Any]]:
    await _stored(call, ident, ["seed"])
    return [
        {**ident, "memory_key": f"new-{i}", "memory_type": "semantic", "value": _text(i)}
        for i in range(2)
    ]


async def _set_if_match(call: Call, ident: dict[str, str]) -> list[dict[str, Any]]:
    """A set of each stored key that names the text it replaces."""
    rows = await _stored(call, ident, _KEYS)
    return [
        {
            **ident,
            "memory_key": key,
            "memory_type": "semantic",
            "value": _text(i),
            "if_match_sha256": r["content_sha256"],
        }
        for i, (key, r) in enumerate(zip(_KEYS, rows, strict=True))
    ]


async def _set_proposed(call: Call, ident: dict[str, str]) -> list[dict[str, Any]]:
    """A proposal of each new key that quotes the namespace's own document."""
    document = {
        "org": ident["org"],
        "namespace": ident["namespace"],
        "source_uri": "doc://shapes/0",
    }
    await call("knowledge.add", {**document, "content": _document(0)})
    quote = {"ref": {"key": document["source_uri"]}, "quote": _text(0, 12)}
    return [
        {
            **ident,
            "memory_key": f"proposed-{i}",
            "memory_type": "semantic",
            "value": _text(i),
            "proposed": True,
            "citations": [quote],
        }
        for i in range(2)
    ]


async def _pin(call: Call, ident: dict[str, str]) -> list[dict[str, Any]]:
    await _stored(call, ident, _KEYS)
    return [
        {**ident, "memory_key": key, "memory_type": "semantic", "value": _text(i)}
        for i, key in enumerate(_KEYS)
    ]


async def _update(call: Call, ident: dict[str, str]) -> list[dict[str, Any]]:
    await _stored(call, ident, _KEYS)
    return [{**ident, "memory_key": key, "value": _text(i)} for i, key in enumerate(_KEYS)]


async def _update_by_id(call: Call, ident: dict[str, str]) -> list[dict[str, Any]]:
    rows = await _stored(call, ident, _KEYS)
    return [{**ident, "memory_id": r["memory_id"], "value": _text(i)} for i, r in enumerate(rows)]


async def _amend(call: Call, ident: dict[str, str]) -> list[dict[str, Any]]:
    """A span that ends before the head's start: the two version rows, and no re-emit of
    the search document."""
    await _stored(call, ident, _KEYS)
    span = {"valid_from": "2020-01-05T00:00:00Z", "valid_to": "2020-01-15T00:00:00Z"}
    return [{**ident, "memory_key": key, "value": _text(i), **span} for i, key in enumerate(_KEYS)]


async def _by_key(call: Call, ident: dict[str, str]) -> list[dict[str, Any]]:
    await _stored(call, ident, _KEYS)
    return [{**ident, "memory_key": key} for key in _KEYS]


async def _delete_version(call: Call, ident: dict[str, str]) -> list[dict[str, Any]]:
    """The first version of each key, which a second set made history."""
    first = await _stored(call, ident, _KEYS)
    for i, key in enumerate(_KEYS):
        again = {**ident, "memory_key": key, "memory_type": "semantic", "value": _text(200 + i)}
        await call("memory.set", again)
    return [
        {**ident, "memory_key": key, "version": str(r["version"])}
        for key, r in zip(_KEYS, first, strict=True)
    ]


async def _apply_delete(call: Call, ident: dict[str, str]) -> list[dict[str, Any]]:
    """A delete of one stored key, then of three: each named at the version its set
    answered, so a line a row sends shows three times."""
    keys = ["warm", *_KEYS, "third"]
    rows = await _stored(call, ident, keys)
    named = [
        {"memory_key": key, "version": str(r["version"])} for key, r in zip(keys, rows, strict=True)
    ]
    body = {**ident, "action": "delete", "reason": "shapes", "dry_run": False}
    return [{**body, "target": {"rows": part}} for part in (named[:1], named[1:])]


async def _erase_user(call: Call, ident: dict[str, str]) -> list[dict[str, Any]]:
    """Two users who hold the same keys: each body erases one."""
    for user in _ERASED_USERS:
        await _stored(call, {**ident, "user_id": user}, _KEYS)
    return [
        {
            "org": ident["org"],
            "scope_type": "user_id",
            "scope_value": user,
            "requester": "ops@example.com",
        }
        for user in _ERASED_USERS
    ]


async def _erased_rows_published(ch_client: Any, org: str) -> None:
    """Wait until ClickHouse holds each row `_erase_user` wrote in `org`."""
    params = {"org": org, "rows": len(_ERASED_USERS) * len(_KEYS)}
    deadline = time.monotonic() + _SETTLE_S
    while ch_client.query(_UNPUBLISHED, parameters=params).first_row[0]:
        assert time.monotonic() < deadline, f"{org}: the setup's rows are not in ClickHouse"
        await asyncio.sleep(0.5)


def _bulk_entries(c: int) -> list[dict[str, str]]:
    return [
        {
            "memory_key": f"bulk-{c}-{i}",
            "memory_type": "semantic",
            "value": _text(c * _BULK_ITEMS + i),
        }
        for i in range(_BULK_ITEMS)
    ]


async def _bulk_set(call: Call, ident: dict[str, str]) -> list[dict[str, Any]]:
    fills_caches, read = _bulk_entries(0), _bulk_entries(1)
    await _stored(call, ident, ["seed"])
    return [{**ident, "entries": entries} for entries in (fills_caches, read)]


async def _demote(call: Call, ident: dict[str, str]) -> list[dict[str, Any]]:
    bodies = await _by_key(call, ident)
    for body in bodies:
        await call("memory.promote", body)
    return bodies


def _redact(promoted: bool) -> Bodies:
    """A redaction of the first version of each key, which a second set made history:
    of a key never promoted, or with `promoted` of one whose first version was."""

    async def bodies(call: Call, ident: dict[str, str]) -> list[dict[str, Any]]:
        first = await _stored(call, ident, _KEYS)
        for i, key in enumerate(_KEYS):
            if promoted:
                await call("memory.promote", {**ident, "memory_key": key})
            again = {**ident, "memory_key": key, "memory_type": "semantic", "value": _text(200 + i)}
            await call("memory.set", again)
        return [
            {"org": ident["org"], "memory_id": r["memory_id"], "version": str(r["version"])}
            for r in first
        ]

    return bodies


async def _knowledge_add(call: Call, ident: dict[str, str]) -> list[dict[str, Any]]:
    scope = {"org": ident["org"], "namespace": ident["namespace"]}
    return [{**scope, "source_uri": f"doc://shapes/{n}", "content": _document(n)} for n in range(2)]


async def _knowledge_restore(call: Call, ident: dict[str, str]) -> list[dict[str, Any]]:
    """Two documents added and deleted: each body restores one."""
    scope = {"org": ident["org"], "namespace": ident["namespace"]}
    bodies = []
    for n in range(2):
        body = {**scope, "source_uri": f"doc://shapes/{n}"}
        await call("knowledge.add", {**body, "content": _document(n)})
        await call("knowledge.delete", body)
        bodies.append(body)
    return bodies


async def _knowledge_delete(call: Call, ident: dict[str, str]) -> list[dict[str, Any]]:
    """Two documents added: each body deletes one."""
    scope = {"org": ident["org"], "namespace": ident["namespace"]}
    bodies = []
    for n in range(2):
        body = {**scope, "source_uri": f"doc://shapes/{n}"}
        await call("knowledge.add", {**body, "content": _document(n)})
        bodies.append(body)
    return bodies


async def _knowledge_get(call: Call, ident: dict[str, str]) -> list[dict[str, Any]]:
    body = {"org": ident["org"], "namespace": ident["namespace"], "source_uri": "doc://shapes/0"}
    await call("knowledge.add", {**body, "content": _document(0)})
    return [body] * 2


def _same_read(body: dict[str, Any]) -> Bodies:
    async def bodies(call: Call, ident: dict[str, str]) -> list[dict[str, Any]]:
        await _stored(call, ident, [*_KEYS, "third"])
        return [{**ident, **body}] * 2

    return bodies


async def _knowledge_search(call: Call, ident: dict[str, str]) -> list[dict[str, Any]]:
    scope = {"org": ident["org"], "namespace": ident["namespace"]}
    await call("knowledge.add", {**scope, "source_uri": "doc://shapes/0", "content": _document(0)})
    return [{**scope, "query": _text(3, 4)}] * 2


async def _run_begin(call: Call, ident: dict[str, str]) -> list[dict[str, Any]]:
    """Each body begins a run under an id it supplies, which no run holds yet: the
    begin claims the id, writes the run row and releases the claim."""
    return [{**ident, "run_id": f"shapes-run-{n}", "goal": _text(n, 4)} for n in range(2)]


async def _inbox(call: Call, ident: dict[str, str]) -> None:
    """The inbox `shapes`, worked by the caller's agent."""
    await call("inbox.register", {**ident, "inbox": _NS, "owner_agent": ident["agent"]})


async def _tasks(call: Call, ident: dict[str, str], n: int) -> list[str]:
    """`n` tasks the caller posts to its inbox from the inbox's own namespace, each in
    todo; their ids."""
    await _inbox(call, ident)
    ids = []
    for i in range(n):
        body = {**ident, "inbox": _NS, "kind": "fix", "title": _text(200 + i, 4)}
        ids.append(str((await call("task.create", body))["task"]["task_id"]))
    return ids


async def _inbox_register(call: Call, ident: dict[str, str]) -> list[dict[str, Any]]:
    return [{**ident, "inbox": f"{_NS}-{n}", "owner_agent": ident["agent"]} for n in range(2)]


async def _task_create(call: Call, ident: dict[str, str]) -> list[dict[str, Any]]:
    await _inbox(call, ident)
    return [{**ident, "inbox": _NS, "kind": "fix", "title": _text(n, 4)} for n in range(2)]


async def _task_claim(call: Call, ident: dict[str, str]) -> list[dict[str, Any]]:
    return [{**ident, "task_id": task_id} for task_id in await _tasks(call, ident, 2)]


async def _task_pull(call: Call, ident: dict[str, str]) -> list[dict[str, Any]]:
    await _tasks(call, ident, 2)
    return [{**ident, "inbox": _NS}] * 2


async def _claimed(call: Call, ident: dict[str, str]) -> list[str]:
    """Two tasks the caller's agent holds at fence 1."""
    ids = await _tasks(call, ident, 2)
    for task_id in ids:
        await call("task.claim", {**ident, "task_id": task_id})
    return ids


async def _task_heartbeat(call: Call, ident: dict[str, str]) -> list[dict[str, Any]]:
    return [{**ident, "task_id": task_id, "fence": 1} for task_id in await _claimed(call, ident)]


async def _task_complete(call: Call, ident: dict[str, str]) -> list[dict[str, Any]]:
    return [
        {**ident, "task_id": task_id, "fence": 1, "outcome": {"n": n}}
        for n, task_id in enumerate(await _claimed(call, ident))
    ]


# What each op needs stored, then its two request bodies: the one that fills the
# caches and the one whose statements are read.
_BODIES: dict[str, Bodies] = {
    "memory.set": _set,
    "memory.set.if_match": _set_if_match,
    "memory.set.proposed": _set_proposed,
    "memory.pin": _pin,
    "memory.update": _update,
    "memory.update_by_id": _update_by_id,
    "memory.amend": _amend,
    "memory.delete": _by_key,
    "memory.delete_version": _delete_version,
    "memory.apply.delete": _apply_delete,
    "memory.bulk_set": _bulk_set,
    "memory.promote": _by_key,
    "memory.demote": _demote,
    "memory.redact": _redact(promoted=False),
    "memory.redact.promoted": _redact(promoted=True),
    "erasure.request.user_id": _erase_user,
    "knowledge.add": _knowledge_add,
    "knowledge.delete": _knowledge_delete,
    "knowledge.restore": _knowledge_restore,
    "run.begin": _run_begin,
    "inbox.register": _inbox_register,
    "task.create": _task_create,
    "task.claim": _task_claim,
    "task.pull": _task_pull,
    "task.heartbeat": _task_heartbeat,
    "task.complete": _task_complete,
    "memory.get": _same_read({"memory_key": _KEYS[0]}),
    "memory.list": _same_read({}),
    "memory.search": _same_read({"query": _text(100, 4)}),
    "knowledge.get": _knowledge_get,
    "knowledge.search": _knowledge_search,
}

# Registries a process reads again once its copy is older than a period: the read is
# made by whichever request comes first after it, so it is no statement of the op.
# Named by statement, not by table: another read of one of these tables is a line.
_REFRESH_READS = frozenset(
    statement_shape(f"{sql} FORMAT Native")
    for sql in (
        "SELECT filename FROM loom._migrations FINAL",
        "SELECT count() AS n, sum(version) AS s FROM loom.blacklist_version",
        "SELECT pattern_id, org, namespace, pattern, pattern_type, scope, reason"
        " FROM loom.blacklist FINAL WHERE tombstoned_at IS NULL"
        " ORDER BY created_at ASC, pattern_id ASC",
        "SELECT org, namespace, webhook_id, url, secret_ref, events, created_at, is_deleted,"
        " version FROM loom.memory_webhooks FINAL WHERE is_deleted = 0"
        " LIMIT _CAST(100000, 'UInt32')",
        "SELECT org FROM loom.org_model_calls FINAL WHERE enabled = 0",
    )
)
# The blacklist's version watermark, read at most once a check interval
# (`blacklist_version_check_interval_seconds`, 2 s), is a ClickHouse-only step under the
# Postgres authority, so it is flagged: a write there learns of a change from its policy
# generations, and the test waits out the interval before the request it reads, so a
# write that read the watermark again would send it.
_WATERMARK = statement_shape(
    "SELECT count() AS n, sum(version) AS s FROM loom.blacklist_version FORMAT Native"
)
_WATERMARK_WAIT_S = 2.5
# A redaction deletes the vector rows of the key's older texts. One stays beside the
# head's row until a merge folds it, so the delete is sent by the requests that come
# before that merge and not by the others; the count before it is sent by all.
_UNMERGED_PURGES = frozenset(
    statement_shape(sql)
    for sql in (
        "DELETE FROM loom.memory_embeddings WHERE (org = 'o') AND (namespace = 'n')"
        " AND (agent = 'a') AND (user_id = '-') AND (session_id = '-') AND (memory_key = 'k')"
        " AND (((if(match(content_sha256, '^[0-9a-f]{64}$'), content_sha256 != 'live',"
        " (content_excerpt NOT IN _CAST(['excerpt'], 'Array(String)'))))"
        " AND ((version <= _CAST(1, 'UInt64')) OR (NOT (match(content_sha256, '^[0-9a-f]{64}$')))))"
        " OR (content_sha256 = 'redacted')) AND (NOT ((content_excerpt = '') AND (embedding_dim = 0)"
        " AND empty(entities) AND empty(concepts))) SETTINGS lightweight_deletes_sync = 2",
    )
)
# An erasure step reads system.mutations until ClickHouse has finished the mutation it
# started, so how many times depends on how long the mutation takes.
_POLL = statement_shape(
    "SELECT mutation_id, is_done, parts_to_do, latest_fail_reason, create_time"
    " FROM system.mutations WHERE (database = 'loom') AND (`table` = 'memory')"
    " AND (command LIKE '%erasure:1:2%') ORDER BY create_time DESC LIMIT 1 FORMAT Native"
)
# Tags a request replaces its own with (`set_query_tag` in server/memory/store/refusals.py
# and server/erasure/store/refusals.py): its statements from there on hold no request id.
# The schema guard's ledger read has a tag of its own (server/core/ch_schema_guard.py),
# and the request that found the guard's copy stale counts it.
_SWITCHED_TAGS = [
    "memory.retire_orphan_vector",
    "memory.shared_consent",
    "memory.retire_orphan_shared",
    "erasure.memory_refusals",
    "erasure.memory_refusals_delivered",
    "ch.schema_guard",
]
# The ClickHouse-authority control: a set takes its insert fences in Keeper, a step the
# Postgres authority does not run.
_CONTROL_OP = "memory.set"
_CONTROL_TARGET = "keeper:memory_insert/"


def _tagged(q: str = "") -> str:
    """The statements of a request: the ones under its tag, and the ones under a tag
    it switched to that started between its send and its answer. A flush ClickHouse
    runs for queued inserts is not one: it holds the rows of whichever requests
    queued before it ran, under the tag of one of them."""
    word, started = f"splitByChar(' ', {q}log_comment)[1]", f"{q}query_start_time_microseconds"
    return (
        f"({q}log_comment = {{tag:String}} OR startsWith({q}log_comment, {{tag_sp:String}}) "
        f"OR (has({{switched:Array(String)}}, {word}) "
        f"AND {started} >= fromUnixTimestamp64Micro({{sent:Int64}}) "
        f"AND {started} <= fromUnixTimestamp64Micro({{answered:Int64}}))) "
        f"AND {q}query_kind != 'AsyncInsertFlush'"
    )


_LOGGED = f"""
SELECT q.type AS type, q.query_kind AS query_kind, q.tables AS tables,
       q.written_rows AS written_rows, q.Settings AS settings, q.query AS query,
       q.log_comment AS log_comment, q.exception AS exception,
       toUnixTimestamp64Micro(q.query_start_time_microseconds) AS started_us,
       groupArrayIf(concat(v.view_name, ':', toString(v.written_rows)), v.view_name != '')
           AS views
FROM system.query_log AS q
LEFT JOIN system.query_views_log AS v ON v.initial_query_id = q.query_id
WHERE q.type != 'QueryStart' AND {_tagged("q.")}
GROUP BY q.query_id, q.type, q.query_kind, q.tables, q.written_rows, q.Settings, q.query,
         q.log_comment, q.exception, q.query_start_time_microseconds
"""
# A statement that failed before it started has no `QueryStart` row.
_RUNNING = f"""
SELECT countIf(type = 'QueryStart')
     - countIf(type IN ('QueryFinish', 'ExceptionWhileProcessing'))
FROM system.query_log
WHERE {_tagged()}
"""
# The statements of the sends before the one read, under their own tags: long ended by
# the time it is read.
_EARLIER = """
SELECT splitByChar(' ', log_comment)[2] AS request_id, query_kind, tables,
       Settings AS settings, query, log_comment
FROM system.query_log
WHERE type != 'QueryStart' AND query_kind != 'AsyncInsertFlush'
  AND splitByChar(' ', log_comment)[2] IN {ids:Array(String)}
"""
# `ch;dur=…;desc="<n> statements, <size>"`: the statements the request ran.
_COUNTED = re.compile(r'\bch;[^,]*desc="(\d+) statements?')


def _lost_claim(row: dict[str, Any]) -> bool:
    """A graph mark's strict KeeperMap insert that found its slot taken: the mark tries a
    random slot first, and another projection of the namespace may hold it. Its caller
    takes another slot, so the request sends other lines and is sent again."""
    return "loom.graph_projections" in row["tables"] and "Node exists" in row["exception"]


def _micros(seconds: float) -> int:
    return int(seconds * 1_000_000)


async def _logged(ch_client: Any, tag: str, sent: float, answered: float) -> list[dict[str, Any]]:
    """Every ended statement of the request tagged `tag`, sent at `sent` and answered
    at `answered`, once none is running and none was added for `_QUIET_S`: a request
    may leave statements running after its answer, and start others."""
    # A statement digest may follow the tag.
    params: dict[str, Any] = {"tag": tag, "tag_sp": f"{tag} ", "switched": _SWITCHED_TAGS}
    params.update(sent=_micros(sent), answered=_micros(answered))
    deadline = time.monotonic() + _SETTLE_S
    seen, quiet_since = -1, time.monotonic()
    while True:
        ch_client.command("SYSTEM FLUSH LOGS query_log, query_views_log")
        running = int(ch_client.query(_RUNNING, parameters=params).first_row[0])
        ended = list(ch_client.query(_LOGGED, parameters=params).named_results())
        now = time.monotonic()
        if running != 0 or len(ended) != seen:
            seen, quiet_since = len(ended), now
        elif now - quiet_since >= _QUIET_S:
            return ended
        assert now < deadline, f"{tag}: {running} statements still run"
        await asyncio.sleep(0.2)


@pytest.fixture
async def http(control_plane_url: str) -> AsyncIterator[httpx.AsyncClient]:
    # A Postgres-authority user erasure waits out the insert bound of each delivery it
    # removes that is still owed, 80 s with CI's write timeout, and the read erasure after
    # it can wait as long again.
    async with httpx.AsyncClient(base_url=control_plane_url, timeout=180.0) as client:
        yield client


Earlier = list[tuple[str, list[dict[str, Any]]]]
Targets = dict[str, set[str]]


@pytest.fixture(scope="module")
def run_targets() -> Iterator[dict[str, Targets]]:
    """What each Postgres-authority case sent, by op, filled as the cases end. Once every
    case has, `mode_shapes.unmatched` judges the entries held to some request of the run;
    a run of some cases judges none."""
    by_case: dict[str, Targets] = {}
    yield by_case
    if set(by_case) != {*WRITES, *READS}:
        return
    sent: Targets = {}
    for targets in by_case.values():
        for op, flagged in targets.items():
            sent.setdefault(op, set()).update(flagged)
    dead = mode_shapes.unmatched(sent)
    assert not dead, "an entry of tests/mode_shapes.py matched no request:\n" + "\n".join(dead)


async def _sent_once(
    op: str, http: httpx.AsyncClient, ch_client: Any, authority: str
) -> tuple[list[dict[str, Any]], Counter[str], Earlier]:
    """The statements of the op's second send in a fresh org, their counted lines, and
    the statements of each send before it with the op it is judged as."""
    ident = {"org": unique_org("shapes"), "namespace": _NS, "agent": "bot"}
    judged_as: dict[str, str] = {}

    async def post(name: str, body: dict[str, Any], request_id: str) -> httpx.Response:
        r = await http.post(f"/v1/{name}", json=body, headers={"X-Request-Id": request_id})
        assert r.status_code == 200, f"{name}: {r.status_code} {r.text[:400]}"
        return r

    async def call(name: str, body: dict[str, Any], case: str = "") -> dict[str, Any]:
        request_id = secrets.token_hex(8)
        judged_as[request_id] = case or name
        return dict((await post(name, body, request_id)).json())

    fills_caches, read = await _BODIES[op](call, ident)
    if authority == "postgres" and op in _MARKED_READS:
        await asyncio.sleep(_MARKS_FLUSHED_S)
    if authority == "postgres" and op == "erasure.request.user_id":
        await _erased_rows_published(ch_client, ident["org"])
    wire_op = _WIRE_OP.get(op, op)
    await call(wire_op, fills_caches, op)
    if authority == "postgres":
        await asyncio.sleep(_WATERMARK_WAIT_S)
    request_id = secrets.token_hex(8)
    sent = time.time()
    answer = await post(wire_op, read, request_id)
    answered = time.time()
    rows = await _logged(ch_client, f"{wire_op} {request_id}", sent, answered)
    counted = _COUNTED.search(answer.headers.get("Server-Timing", ""))
    ran = int(counted[1]) if counted else 0
    before = sum(1 for r in rows if r["started_us"] <= _micros(answered))
    assert before >= ran, (
        f"{op}: Server-Timing counts {ran} statements and {before} that started before the "
        "answer were read; a tag the request switched to is missing from _SWITCHED_TAGS"
    )
    failed = [r["query"][:200] for r in rows if r["type"] != "QueryFinish" and not _lost_claim(r)]
    assert not failed, f"{op}: a statement of the request failed: {failed}"
    by_request: dict[str, list[dict[str, Any]]] = {rid: [] for rid in judged_as}
    for row in ch_client.query(_EARLIER, parameters={"ids": list(judged_as)}).named_results():
        by_request[row["request_id"]].append(row)
    earlier = [(judged_as[rid], statements) for rid, statements in by_request.items()]
    return rows, _counted(rows), earlier


def _counted(rows: list[dict[str, Any]]) -> Counter[str]:
    """The lines of a request's statements, each poll's once."""
    counts = shape_counts(rows, _REFRESH_READS | _UNMERGED_PURGES)
    for line in counts:
        if line.rpartition(" shape=")[2] == _POLL:
            counts[line] = 1
    return counts


def _keepermap_tables(ch_client: Any) -> set[str]:
    rows = ch_client.query(
        "SELECT concat(database, '.', name) FROM system.tables WHERE engine = 'KeeperMap'"
    ).result_rows
    return {str(r[0]) for r in rows}


def _flag(
    sent: Targets,
    op: str,
    rows: list[dict[str, Any]],
    earlier: Earlier,
    keepermap: set[str],
) -> None:
    """Add the targets of the read send, as `op`, and of each send before it to `sent`."""
    unflagged = (_REFRESH_READS - {_WATERMARK}) | mode_shapes.CACHED_SCANS
    sent.setdefault(op, set()).update(mode_shapes.flagged(rows, keepermap, unflagged))
    for name, statements in earlier:
        sent.setdefault(name, set()).update(mode_shapes.flagged(statements, keepermap, unflagged))


def _check_targets(
    op: str, health: dict[str, Any], sent: Targets, run_targets: dict[str, Targets]
) -> None:
    """The no-impact rules for a Postgres-authority server, the control for the other.
    Every entry of `op` is judged; of the other ops its setup sent, a target no entry
    names."""
    if health["storage_authority"] == "postgres":
        run_targets[op] = sent
        build = mode_shapes.build_offset(str(health["version"]))
        broken = mode_shapes.problems(op, sent[op], build)
        for other, targets in sorted(sent.items()):
            if other != op:
                broken += mode_shapes.unlisted(other, targets)
        assert not broken, f"{op} breaks the Postgres-mode rules (tests/mode_shapes.py):\n" + (
            "\n".join(broken)
        )
    elif op == _CONTROL_OP:
        assert _CONTROL_TARGET in sent[op], (
            f"{op} sent no {_CONTROL_TARGET}: the rules would miss one"
        )


async def _require_code_repository(http: httpx.AsyncClient) -> None:
    """Fail unless the server lists a code repository: `code.repos` lists the entries
    `memory.search` asks for before it reads a hit's code links, and this process's
    environment says nothing about the server's. Never a skip: every CI job that runs
    these cases configures one, so a skip would turn the check off unseen."""
    r = await http.post("/v1/code.repos", json={"fields": ["namespace"]})
    if r.status_code == 200 and r.json().get("repos"):
        return
    answered = "" if r.status_code == 200 else f" (code.repos: {r.status_code} {r.text[:200]})"
    pytest.fail(
        f"the server at LOOM_BASE_URL lists no code repository{answered}, so memory.search "
        "sends no read of loom.memory_code_links and the snapshot files are not this "
        "server's statements; start it with LOOM_CODE_ORG, LOOM_CODE_NAMESPACE and "
        "LOOM_CODE_REPO as .github/workflows/ci.yml sets them",
        pytrace=False,
    )


async def _check(
    op: str, http: httpx.AsyncClient, ch_client: Any, run_targets: dict[str, Targets]
) -> None:
    health = (await http.get("/v1/health")).json()
    authority = str(health["storage_authority"])
    await _require_code_repository(http)
    update = bool(os.environ.get("LOOM_UPDATE_WRITE_SHAPES"))
    folder, name = SNAPSHOTS / authority, f"{op}.txt"
    path = folder / name
    assert update or path.is_file(), (
        f"tests/snapshots/mode_shapes/{authority}/{name} is missing: "
        "run `make write-shapes` and commit it"
    )
    stored = None if update else path.read_text(encoding="utf-8")
    keepermap = _keepermap_tables(ch_client)
    sent: Targets = {}
    rows, common, earlier = await _sent_once(op, http, ch_client, authority)
    _flag(sent, op, rows, earlier, keepermap)
    text = "\n".join(shape_lines(common)) + "\n"
    for _ in range((_UPDATE_REPEATS if update else _REPEATS) - 1):
        if text == stored:
            break
        rows, counts, earlier = await _sent_once(op, http, ch_client, authority)
        common &= counts
        _flag(sent, op, rows, earlier, keepermap)
        text = "\n".join(shape_lines(common)) + "\n"
    if update:
        folder.mkdir(parents=True, exist_ok=True)
        path.write_text(text, encoding="utf-8")
        _check_targets(op, health, sent, run_targets)
        return
    assert stored is not None
    diff = "".join(
        difflib.unified_diff(
            stored.splitlines(keepends=True),
            text.splitlines(keepends=True),
            f"{authority}/{name}",
            "this server",
        )
    )
    assert text == stored, (
        f"{op} sends other statements than its snapshot holds; if the change is meant, "
        f"run `make write-shapes` and commit the file:\n{diff}"
    )
    _check_targets(op, health, sent, run_targets)


@pytest.mark.parametrize("op", WRITES)
async def test_shape_matches_snapshot(
    op: str, http: httpx.AsyncClient, ch_client: Any, run_targets: dict[str, Targets]
) -> None:
    # Fails when the write issues another statement, fires another view, writes another
    # row or sends another setting than its file holds.
    await _check(op, http, ch_client, run_targets)


@pytest.mark.parametrize("op", READS)
async def test_read_shape_without_time_field(
    op: str, http: httpx.AsyncClient, ch_client: Any, run_targets: dict[str, Targets]
) -> None:
    # Fails when a read sent with no time field issues another statement or sends
    # another setting than its file holds.
    await _check(op, http, ch_client, run_targets)


async def test_a_statement_that_failed_before_it_started_is_reported(ch_client: Any) -> None:
    # Fails when a statement ClickHouse refused before running it is waited for as one
    # that still runs: it has no `QueryStart` row, and the request's rows must hold it
    # as a failed statement.
    tag = f"shapes.refused {secrets.token_hex(8)}"
    sent = time.time()
    with pytest.raises(Exception, match="UNKNOWN_FUNCTION"):
        ch_client.command("SELECT no_such_function_of_loom()", settings={"log_comment": tag})
    rows = await _logged(ch_client, tag, sent, time.time())
    assert [r["type"] for r in rows] == ["ExceptionBeforeStart"]


@pytest.mark.parametrize(
    ("status", "body"),
    [
        pytest.param(200, {"repos": []}, id="no repository listed"),
        pytest.param(503, {"error": "the listing is unavailable"}, id="listing unanswered"),
    ],
)
async def test_a_server_that_lists_no_code_repository_is_refused(
    status: int, body: dict[str, Any], tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    # Fails when a rewrite against a server that lists no code repository, or whose
    # listing does not answer, sends the op and writes a file without the read of
    # `loom.memory_code_links`.
    paths: list[str] = []

    def answer(request: httpx.Request) -> httpx.Response:
        paths.append(request.url.path)
        if request.url.path == "/v1/health":
            return httpx.Response(200, json={"storage_authority": "clickhouse"})
        if request.url.path == "/v1/code.repos":
            return httpx.Response(status, json=body)
        return httpx.Response(404)

    monkeypatch.setenv("LOOM_UPDATE_WRITE_SHAPES", "1")
    monkeypatch.setitem(globals(), "SNAPSHOTS", tmp_path)
    transport = httpx.MockTransport(answer)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        with pytest.raises(pytest.fail.Exception, match="LOOM_CODE_REPO"):
            await _check("memory.search", client, None, {})
    assert paths == ["/v1/health", "/v1/code.repos"]
    assert os.listdir(tmp_path) == []
