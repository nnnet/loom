"""The mark tables: `loom.document_open_marks` (the open mark of each section and cause
now), `loom.document_marks` (every version of every episode: history) and
`loom.document_mark_events` (a repository entering or leaving an episode, a part closed).

This module builds their rows and holds their statements. `mark_writes.write_wave` is
the one caller of the inserts, so every mark version lands in one wave under the claims
of its documents. The erasure statements live in
`server/erasure/store/steps_living_documents.py`.
"""

from __future__ import annotations

from collections import defaultdict
from collections.abc import AsyncIterator, Callable, Mapping, Sequence
from datetime import UTC, date, datetime
from typing import Any, NamedTuple, TypedDict, cast

from server.code.domain.index.repo_documents import address_prefix
from server.core.background import gather_or_cancel
from server.core.repo_base import _CHClient, _default_client, query_all_sliced
from server.knowledge.domain import marks
from server.knowledge.domain.marks import BodyMarks, Mark, Part
from server.knowledge.store.documents import excluded_sql, prefixes_sql

EPISODES = "loom.document_marks"
OPEN = "loom.document_open_marks"
EVENTS = "loom.document_mark_events"
OPEN_KEY = ("org", "namespace", "source_uri", "section_key", "cause")
# not a setting: bounds one read; a document holds at most a few open marks a section
_OPEN_PER_DOCUMENT = 512
# a prefix of the episode key: one document's episodes
_DOCUMENT_EPISODES = (
    f"SELECT * FROM {EPISODES} FINAL WHERE org = {{org:String}} AND namespace = {{ns:String}}"
    " AND source_uri = {uri:String}"
)
_OPEN_READ_MAX = 10_000  # not a setting: the open marks of one page of hits
NAMESPACES_PAGE = 1_000  # not a setting: namespaces one candidate read pages
_REPO_OPEN_PAGE = 10_000  # not a setting: documents one page of a repository's open marks names


class DocIdentity(NamedTuple):
    """The document's identity beyond its address: every mark row carries it."""

    agent: str
    user_id: str
    session_id: str


class _MarkCols(TypedDict):
    org: str
    namespace: str
    source_uri: str
    section_key: str
    cause: str
    mark_id: str
    agent: str
    user_id: str
    session_id: str
    actor: str
    section_path: list[str]
    repo_ids: list[str]
    code_namespaces: list[str]
    worst_state: str
    demotes: int
    sorts_last: int
    first_commit: str
    latest_commit: str
    latest_commit_author: str
    section_sha256: str
    parts: str
    opened_at: datetime
    changed_at: datetime
    version: int


class MarkRow(_MarkCols):
    """A row of `loom.document_marks`."""

    open: int
    closed_at: datetime | None
    closed_how: str
    closed_by: str
    closed_channel: str


class OpenMarkRow(_MarkCols):
    """A row of `loom.document_open_marks`."""

    returned_only: int
    oldest_alarm_at: datetime | None
    tombstoned_at: datetime | None


class EventRow(TypedDict):
    """A row of `loom.document_mark_events`."""

    org: str
    repo_id: str
    day: date
    namespace: str
    source_uri: str
    mark_id: str
    agent: str
    user_id: str
    session_id: str
    actor: str
    at: datetime
    cause: str
    event: str
    code_namespace: str
    opened_at: datetime
    channel: str
    kind: str
    def_kind: str
    state: str
    change_kind: str
    how: str
    closer: str
    format_only: int


def _naive(at: datetime) -> datetime:
    return at.astimezone(UTC).replace(tzinfo=None) if at.tzinfo is not None else at


class DocRow(NamedTuple):
    """What a mark row carries beyond the mark: its document's org and identity, who
    wrote the version, the options its flags follow and its version."""

    org: str
    identity: DocIdentity
    actor: str
    body_marks: BodyMarks
    version: int


def _cols(mark: Mark, w: DocRow) -> _MarkCols:
    return _MarkCols(
        org=w.org,
        namespace=mark.namespace,
        source_uri=mark.source_uri,
        section_key=mark.section_key,
        cause=mark.cause,
        mark_id=mark.mark_id,
        agent=w.identity.agent,
        user_id=w.identity.user_id,
        session_id=w.identity.session_id,
        actor=w.actor,
        section_path=list(mark.section_path),
        repo_ids=list(mark.repo_ids),
        code_namespaces=list(mark.code_namespaces),
        worst_state=marks.worst_state(mark),
        demotes=int(marks.demotes(mark, body_marks=w.body_marks)),
        sorts_last=int(marks.sorts_last(mark, body_marks=w.body_marks)),
        first_commit=mark.first_commit,
        latest_commit=mark.latest_commit,
        latest_commit_author=mark.latest_commit_author,
        section_sha256=mark.section_sha256,
        parts=marks.encode_parts(mark.parts),
        opened_at=_naive(mark.opened_at),
        changed_at=_naive(mark.changed_at),
        version=w.version,
    )


def mark_row(mark: Mark, w: DocRow) -> MarkRow:
    """One episode version of `mark`."""
    return MarkRow(
        **_cols(mark, w),
        open=int(mark.open),
        closed_at=_naive(mark.closed_at) if mark.closed_at is not None else None,
        closed_how=mark.closed_how,
        closed_by=mark.closed_by,
        closed_channel=mark.closed_channel,
    )


def open_row(mark: Mark, w: DocRow, *, tombstoned_at: datetime | None = None) -> OpenMarkRow:
    """The open state of `mark`'s section and cause; a closed mark (or an explicit
    `tombstoned_at`: a relocated mark's old key) writes the tombstone version."""
    gone = tombstoned_at or (mark.closed_at if not mark.open else None)
    return OpenMarkRow(
        **_cols(mark, w),
        returned_only=int(marks.returned_only(mark)),
        oldest_alarm_at=marks.oldest_alarm_at(mark),
        tombstoned_at=_naive(gone) if gone is not None else None,
    )


def _part_id(p: Part) -> tuple[str, str]:
    return (p["key"], p["opened_at"])


def _repos(mark: Mark) -> dict[str, str]:
    """repo_id -> code namespace of the repositories a mark's events name: those of its
    open parts, and '' alone for a source or decision mark, which names none."""
    if mark.cause != "code":
        return {"": ""}
    return dict(zip(mark.repo_ids, mark.code_namespaces, strict=True))


def event_rows(
    before: Mark | None, after: Mark, *, org: str, identity: DocIdentity, actor: str
) -> list[EventRow]:
    """`opened` for each repository that entered the open repositories (every one when
    the episode is new; '' for a source mark), one `part_closed` per part this version
    closed, `closed` for each repository that left them (every remaining one when the
    episode closed)."""
    at = _naive(after.changed_at)
    was = before if before is not None and before.open and before.mark_id == after.mark_id else None
    open_before = _repos(was) if was is not None else {}
    open_after = _repos(after) if after.open else {}

    def row(event: str, repo: str, cns: str, opened: datetime, **part: Any) -> EventRow:
        base: dict[str, Any] = {
            "channel": "",
            "kind": "",
            "def_kind": "",
            "state": "",
            "change_kind": "",
            "how": "",
            "closer": "",
            "format_only": 0,
        }
        return cast(
            EventRow,
            {
                "org": org,
                "repo_id": repo,
                "day": at.date(),
                "namespace": after.namespace,
                "source_uri": after.source_uri,
                "mark_id": after.mark_id,
                "agent": identity.agent,
                "user_id": identity.user_id,
                "session_id": identity.session_id,
                "actor": actor,
                "at": at,
                "cause": after.cause,
                "event": event,
                "code_namespace": cns,
                "opened_at": opened,
                **base,
                **part,
            },
        )

    out = [
        row("opened", r, c, _naive(after.opened_at))
        for r, c in sorted(open_after.items())
        if r not in open_before
    ]
    still = {_part_id(p) for p in (was.parts if was is not None else ()) if p["closed_at"] is None}
    for p in after.parts:
        if p["closed_at"] is not None and _part_id(p) in still:
            out.append(
                row(
                    "part_closed",
                    p["repo_id"],
                    p["code_namespace"],
                    marks.parsed_at(p["opened_at"]),
                    channel=p["channel"],
                    kind=p["kind"],
                    def_kind=p["def_kind"],
                    state=p["state"],
                    change_kind=p["change_kind"],
                    how=p["how"],
                    closer=marks.closer_of(p["by"], p["by_channel"]),
                    format_only=int(p["format_only"]),
                )
            )
    out += [
        row("closed", r, c, _naive(after.opened_at))
        for r, c in sorted(open_before.items())
        if r not in open_after
    ]
    return out


def mark_of(row: Mapping[str, Any]) -> Mark:
    """The mark a row of either table holds."""
    is_open = bool(row["open"]) if "open" in row else row.get("tombstoned_at") is None
    return Mark(
        mark_id=str(row["mark_id"]),
        namespace=str(row["namespace"]),
        source_uri=str(row["source_uri"]),
        section_key=str(row["section_key"]),
        section_path=tuple(row["section_path"]),
        cause=row["cause"],
        repo_ids=tuple(row["repo_ids"]),
        code_namespaces=tuple(row["code_namespaces"]),
        open=is_open,
        parts=marks.decode_parts(str(row["parts"])),
        first_commit=str(row["first_commit"]),
        latest_commit=str(row["latest_commit"]),
        latest_commit_author=str(row["latest_commit_author"]),
        section_sha256=str(row["section_sha256"]),
        opened_at=row["opened_at"],
        changed_at=row["changed_at"],
        closed_at=row.get("closed_at"),
        closed_how=str(row.get("closed_how") or ""),
        closed_by=str(row.get("closed_by") or ""),
        closed_channel=str(row.get("closed_channel") or ""),
        version=int(row["version"]),
    )


def identity_of(row: Mapping[str, Any]) -> DocIdentity:
    return DocIdentity(str(row["agent"]), str(row["user_id"]), str(row["session_id"]))


async def open_rows_of_documents(
    org: str, docs: Sequence[tuple[str, str]], *, ch: _CHClient | None = None
) -> list[OpenMarkRow]:
    """The open rows of `docs`: point ranges of the open table's key, which holds only
    open marks and young tombstones, the documents bound a slice at a time."""
    wanted = sorted(set(docs))
    rows = await query_all_sliced(
        ch or _default_client(),
        f"SELECT * FROM {OPEN} FINAL WHERE org = {{org:String}}"
        " AND (namespace, source_uri) IN {docs:Array(Tuple(String, String))}"
        " AND tombstoned_at IS NULL LIMIT {limit:UInt32}",
        {"org": org, "docs": wanted, "limit": _OPEN_PER_DOCUMENT * len(wanted)},
        "docs",
    )
    return [cast(OpenMarkRow, r) for r in rows]


async def open_of_documents(
    org: str, docs: Sequence[tuple[str, str]], *, ch: _CHClient | None = None
) -> dict[tuple[str, str], list[Mark]]:
    """(namespace, source_uri) -> the open marks of each of `docs`."""
    out: dict[tuple[str, str], list[Mark]] = defaultdict(list)
    for r in await open_rows_of_documents(org, docs, ch=ch):
        out[(r["namespace"], r["source_uri"])].append(mark_of(r))
    return dict(out)


async def open_key_versions(
    org: str, keys: Sequence[tuple[str, ...]], *, ch: _CHClient | None = None
) -> dict[tuple[str, ...], int]:
    """(namespace, source_uri, section_key, cause) -> the newest version of each of `keys`
    in the open table, tombstones included; a key with no row is absent. Point ranges of
    the open table's key, the keys bound a slice at a time."""
    wanted = sorted(set(keys))
    rows = await query_all_sliced(
        ch or _default_client(),
        f"SELECT namespace, source_uri, section_key, cause, max(version) AS version FROM {OPEN}"
        " WHERE org = {org:String} AND (namespace, source_uri, section_key, cause)"
        " IN {keys:Array(Tuple(String, String, String, String))}"
        " GROUP BY namespace, source_uri, section_key, cause LIMIT {n:UInt32}",
        {"org": org, "keys": wanted, "n": len(wanted)},
        "keys",
    )
    return {tuple(str(r[c]) for c in OPEN_KEY[1:]): int(r["version"]) for r in rows}


class OpenRead(NamedTuple):
    """An open mark as a read serves it: the mark, and the flags its row stores (the worst
    open part, whether it demotes its section, whether it sorts after the others)."""

    mark: Mark
    worst_state: str
    demotes: bool
    sorts_last: bool


async def open_reads(
    org: str, docs: Sequence[tuple[str, str]], *, ch: _CHClient | None = None
) -> dict[tuple[str, str], list[OpenRead]]:
    """(namespace, source_uri) -> the open marks of each of `docs` with their stored flags,
    over point ranges of the open table's key, a form field's worth of documents a
    statement; no identity column is read."""
    wanted = sorted(set(docs))
    if not wanted:
        return {}
    rows = await query_all_sliced(
        ch or _default_client(),
        f"""
        SELECT namespace, source_uri, section_key, toString(cause) AS cause,
               toString(mark_id) AS mark_id, section_path, repo_ids, code_namespaces,
               toString(worst_state) AS worst_state, demotes, sorts_last, first_commit,
               latest_commit, latest_commit_author, section_sha256, parts, opened_at,
               changed_at, tombstoned_at, version
        FROM {OPEN} FINAL
        WHERE org = {{org:String}}
          AND (namespace, source_uri) IN {{docs:Array(Tuple(String, String))}}
          AND tombstoned_at IS NULL
        LIMIT {{limit:UInt32}}
        """,
        {"org": org, "docs": wanted, "limit": _OPEN_READ_MAX},
        "docs",
    )
    out: dict[tuple[str, str], list[OpenRead]] = defaultdict(list)
    for r in rows:
        read = OpenRead(
            mark_of(r), str(r["worst_state"]), bool(r["demotes"]), bool(r["sorts_last"])
        )
        out[(str(r["namespace"]), str(r["source_uri"]))].append(read)
    return dict(out)


async def repo_namespaces_page(
    org: str,
    repo_id: str,
    *,
    after: str,
    limit: int = NAMESPACES_PAGE,
    ch: _CHClient | None = None,
) -> list[str]:
    """The namespaces after `after`, in order, that may hold an open mark in `repo_id`, at
    most `limit`: read without FINAL, so a namespace whose mark closed since may be among
    them (a read under FINAL checks again)."""
    rows = await (ch or _default_client()).query_all(
        f"SELECT DISTINCT namespace FROM {OPEN} WHERE org = {{org:String}}"
        " AND has(repo_ids, {repo:String}) AND tombstoned_at IS NULL"
        " AND namespace > {after:String} ORDER BY namespace LIMIT {n:UInt32}",
        {"org": org, "repo": repo_id, "after": after, "n": int(limit)},
    )
    return [str(r["namespace"]) for r in rows]


async def event_namespaces_page(
    org: str,
    repo_id: str,
    *,
    first: date,
    last: date,
    after: str,
    limit: int = NAMESPACES_PAGE,
    ch: _CHClient | None = None,
) -> list[str]:
    """The namespaces after `after`, in order, with a code mark opened or closed in
    `repo_id` from `first` to `last` (UTC days), at most `limit`: one key range of the
    events' sort key."""
    rows = await (ch or _default_client()).query_all(
        f"SELECT DISTINCT namespace FROM {EVENTS} WHERE org = {{org:String}}"
        " AND repo_id = {repo:String} AND day >= {first:Date} AND day <= {last:Date}"
        " AND cause = 'code' AND namespace > {after:String} ORDER BY namespace LIMIT {n:UInt32}",
        {
            "org": org,
            "repo": repo_id,
            "first": first,
            "last": last,
            "after": after,
            "n": int(limit),
        },
    )
    return [str(r["namespace"]) for r in rows]


async def namespace_open_counts(
    org: str, namespaces: Sequence[str], *, ch: _CHClient | None = None
) -> dict[str, int]:
    """namespace -> its open marks a person can act on (no tombstone, not of returned
    parts alone), for those of `namespaces` that hold one: one grouped read over
    prefixes of the open table's key."""
    wanted = sorted(set(namespaces))
    if not wanted:
        return {}
    rows = await (ch or _default_client()).query_all(
        f"SELECT namespace, count() AS marks FROM {OPEN} FINAL WHERE org = {{org:String}}"
        " AND namespace IN {nss:Array(String)} AND tombstoned_at IS NULL"
        " AND returned_only = 0 GROUP BY namespace LIMIT {n:UInt32}",
        {"org": org, "nss": wanted, "n": len(wanted)},
    )
    return {str(r["namespace"]): int(r["marks"]) for r in rows}


async def open_key_pages(
    org: str, repo_id: str, *, ch: _CHClient | None = None
) -> AsyncIterator[list[tuple[str, str]]]:
    """The documents with an open mark in `repo_id`, in key order, at most
    _REPO_OPEN_PAGE a page: the namespaces that may hold one, then the keys of their open
    marks in it."""
    client = ch or _default_client()
    namespaces = await _repo_namespaces(client, org, repo_id)
    if not namespaces:
        return
    after = ("", "")
    while True:
        rows = await client.query_all(
            f"SELECT DISTINCT namespace, source_uri FROM {OPEN} FINAL WHERE org = {{org:String}}"
            " AND namespace IN {nss:Array(String)} AND tombstoned_at IS NULL"
            " AND has(repo_ids, {repo:String})"
            " AND (namespace, source_uri) > ({ns:String}, {uri:String})"
            " ORDER BY namespace, source_uri LIMIT {n:UInt32}",
            {
                "org": org,
                "nss": namespaces,
                "repo": repo_id,
                "ns": after[0],
                "uri": after[1],
                "n": _REPO_OPEN_PAGE,
            },
        )
        page = [(str(r["namespace"]), str(r["source_uri"])) for r in rows]
        if page:
            yield page
        if len(page) < _REPO_OPEN_PAGE:
            return
        after = page[-1]


async def _repo_namespaces(client: _CHClient, org: str, repo_id: str) -> list[str]:
    """The namespaces that may hold an open mark in `repo_id`: a superset read without
    FINAL, a page of NAMESPACES_PAGE at a time (`repo_namespaces_page`)."""
    namespaces: list[str] = []
    while True:
        after = namespaces[-1] if namespaces else ""
        page = await repo_namespaces_page(org, repo_id, after=after, ch=client)
        namespaces += page
        if len(page) < NAMESPACES_PAGE:
            return namespaces


async def closed_by_delete(
    org: str, namespace: str, source_uri: str, since: datetime, *, ch: _CHClient | None = None
) -> list[Mark]:
    """The document's episodes closed `document_deleted` at or after `since`: those its
    newest delete closed when `since` is not after that delete's instant (a deleted
    document is not deleted again). A prefix of the episode key, at most one episode per
    section and cause, however many older ones the document holds."""
    rows = await (ch or _default_client()).query_all(
        f"{_DOCUMENT_EPISODES} AND closed_how = 'document_deleted'"
        " AND closed_at >= {since:DateTime64(3)} LIMIT {limit:UInt32}",
        {
            "org": org,
            "ns": namespace,
            "uri": source_uri,
            "since": since,
            "limit": _OPEN_PER_DOCUMENT,
        },
    )
    return [mark_of(r) for r in rows]


async def history_reads(
    org: str, namespace: str, source_uri: str, *, limit: int, ch: _CHClient | None = None
) -> list[OpenRead]:
    """The document's episodes with the flags each version stores, newest first, ties by
    id: a prefix of the episode key, one key per episode, so a relocated episode reads
    once."""
    rows = await (ch or _default_client()).query_all(
        f"{_DOCUMENT_EPISODES} ORDER BY opened_at DESC, mark_id LIMIT {{limit:UInt32}}",
        {"org": org, "ns": namespace, "uri": source_uri, "limit": int(limit)},
    )
    return [
        OpenRead(mark_of(r), str(r["worst_state"]), bool(r["demotes"]), bool(r["sorts_last"]))
        for r in rows
    ]


def _repo_term(params: dict[str, Any], repo_id: str, *, prefix: str = "") -> str:
    """' AND …' for a repository filter, which a read under FINAL evaluates on each key's
    newest version (a section open in two repositories is under both): a mark with an
    open part in the repository, or a decision mark of one of the repository's own
    documents, since a decision part names no repository; '' for none. `prefix` names
    the parameters apart from those of the statement the term is nested in."""
    if not repo_id:
        return ""
    params[f"{prefix}repo"], params[f"{prefix}repo_doc"] = repo_id, address_prefix(repo_id)
    return (
        f" AND (has(repo_ids, {{{prefix}repo:String}}) OR (cause = 'decision'"
        f" AND startsWith(source_uri, {{{prefix}repo_doc:String}})))"
    )


def _cause_term(params: dict[str, Any], cause: str, *, prefix: str = "") -> str:
    """' AND …' keeping the marks of one cause; '' for every cause."""
    if not cause:
        return ""
    params[f"{prefix}cause"] = cause
    return f" AND toString(cause) = {{{prefix}cause:String}}"


class StaleKey(NamedTuple):
    """A document of a stale list: its oldest open alarm (or opening), whether every open
    mark sorts last, whether one demotes, and how many are open."""

    namespace: str
    source_uri: str
    since: datetime
    sorts_last: bool
    demotes: bool
    marks: int


# Where a stale list's first page starts: before every document.
STALE_START: tuple[bool, datetime, str, str] = (False, datetime(1970, 1, 1), "", "")


async def stale_page(
    org: str,
    namespaces: Sequence[str],
    *,
    repo_id: str,
    after: tuple[bool, datetime, str, str],
    limit: int,
    uri_prefixes: Sequence[str] = (),
    documents_term: Callable[[dict[str, Any]], str] | None = None,
    cause: str = "",
    ch: _CHClient | None = None,
) -> list[StaleKey]:
    """The documents of `namespaces` with an open mark (in `repo_id` when set, of `cause`
    when set), after the keyset `after` (sorts last, since, namespace, source_uri), in
    that order, at most `limit`. `uri_prefixes` and `documents_term` (a term over the two
    key columns, its values set in the parameters) narrow the documents."""
    params: dict[str, Any] = {
        "org": org,
        "ns": list(namespaces),
        "c_last": int(after[0]),
        "c_since": _naive(after[1]),
        "c_ns": after[2],
        "c_uri": after[3],
        "lim": int(limit),
    }
    where = _repo_term(params, repo_id) + _cause_term(params, cause)
    where += prefixes_sql(params, uri_prefixes) + excluded_sql(params, documents_term)
    rows = await (ch or _default_client()).query_all(
        f"""
        SELECT namespace, source_uri, min(ifNull(oldest_alarm_at, opened_at)) AS since,
               max(demotes) AS demotes, min(sorts_last) AS sorts_last, count() AS marks
        FROM {OPEN} FINAL
        WHERE org = {{org:String}} AND namespace IN {{ns:Array(String)}}
          AND tombstoned_at IS NULL{where}
        GROUP BY namespace, source_uri
        HAVING (sorts_last, since, namespace, source_uri)
               > ({{c_last:UInt8}}, {{c_since:DateTime64(3)}}, {{c_ns:String}}, {{c_uri:String}})
        ORDER BY sorts_last, since, namespace, source_uri
        LIMIT {{lim:UInt32}}
        """,
        params,
    )
    return [
        StaleKey(
            str(r["namespace"]),
            str(r["source_uri"]),
            r["since"],
            bool(r["sorts_last"]),
            bool(r["demotes"]),
            int(r["marks"]),
        )
        for r in rows
    ]


def open_documents_term(
    org: str, namespaces: Sequence[str], repo_id: str, cause: str = ""
) -> Callable[[dict[str, Any]], str]:
    """A term over `namespace` and `source_uri` (a list's `exclude`) that keeps the
    documents of `namespaces` with an open mark, in `repo_id` when set, of `cause` when
    set."""

    def term(params: dict[str, Any]) -> str:
        params["om_org"], params["om_ns"] = org, list(namespaces)
        narrowed = _repo_term(params, repo_id, prefix="om_")
        narrowed += _cause_term(params, cause, prefix="om_")
        return (
            f"(namespace, source_uri) IN (SELECT namespace, source_uri FROM {OPEN} FINAL"
            " WHERE org = {om_org:String} AND namespace IN {om_ns:Array(String)}"
            f" AND tombstoned_at IS NULL{narrowed})"
        )

    return term


async def open_counts(
    org: str, namespace: str, uris: Sequence[str], *, ch: _CHClient | None = None
) -> dict[str, int]:
    """source_uri -> how many marks are open on each of `uris` that has one."""
    wanted = sorted(set(uris))
    if not wanted:
        return {}
    rows = await (ch or _default_client()).query_all(
        f"SELECT source_uri, count() AS marks FROM {OPEN} FINAL"
        " WHERE org = {org:String} AND namespace = {ns:String}"
        " AND source_uri IN {uris:Array(String)} AND tombstoned_at IS NULL"
        " GROUP BY source_uri LIMIT {n:UInt32}",
        {"org": org, "ns": namespace, "uris": wanted, "n": len(wanted)},
    )
    return {str(r["source_uri"]): int(r["marks"]) for r in rows}


async def open_summary(
    org: str, namespace: str, *, ch: _CHClient | None = None
) -> tuple[int, datetime | None]:
    """How many marks are open in the namespace, and the earliest opening of an open part
    that is not back to the text (None when no open mark alarms)."""
    rows = await (ch or _default_client()).query_all(
        f"SELECT count() AS marks, min(oldest_alarm_at) AS oldest FROM {OPEN} FINAL"
        " WHERE org = {org:String} AND namespace = {ns:String} AND tombstoned_at IS NULL",
        {"org": org, "ns": namespace},
    )
    if not rows:
        return 0, None
    oldest: datetime | None = rows[0]["oldest"]
    return int(rows[0]["marks"]), oldest


_ALARMING = (
    "org = {org:String} AND namespace = {ns:String} AND tombstoned_at IS NULL AND returned_only = 0"
)


async def open_count(
    org: str,
    namespace: str,
    cap: int,
    *,
    exclude: Callable[[dict[str, Any]], str] | None = None,
    ch: _CHClient | None = None,
) -> int:
    """How many open marks of the namespace alarm (some open part is not back to the
    text), counted up to `cap`, on the documents `exclude` keeps (`excluded_sql`)."""
    params: dict[str, Any] = {"org": org, "ns": namespace, "cap": int(cap)}
    where = _ALARMING + excluded_sql(params, exclude)
    rows = await (ch or _default_client()).query_all(
        f"SELECT count() AS n FROM (SELECT 1 FROM {OPEN} FINAL WHERE {where} LIMIT {{cap:UInt32}})",
        params,
    )
    return int(rows[0]["n"]) if rows else 0


async def open_oldest(
    org: str,
    namespace: str,
    limit: int,
    *,
    exclude: Callable[[dict[str, Any]], str] | None = None,
    ch: _CHClient | None = None,
) -> list[dict[str, Any]]:
    """The open marks of the namespace that alarm, the oldest alarm first, at most
    `limit`, on the documents `exclude` keeps (`excluded_sql`), which the statement
    leaves out before its LIMIT: `source_uri`, `section_key`, `section_path`, `mark_id`,
    `worst_state` and `since`."""
    params: dict[str, Any] = {"org": org, "ns": namespace, "limit": int(limit)}
    where = _ALARMING + excluded_sql(params, exclude)
    return await (ch or _default_client()).query_all(
        f"""
        SELECT source_uri, section_key, section_path, toString(mark_id) AS mark_id,
               toString(worst_state) AS worst_state, ifNull(oldest_alarm_at, opened_at) AS since
        FROM {OPEN} FINAL
        WHERE {where}
        ORDER BY since, source_uri, section_key
        LIMIT {{limit:UInt32}}
        """,
        params,
    )


async def namespace_states(
    org: str, namespace: str, *, ch: _CHClient | None = None
) -> dict[str, int]:
    """ "<cause>.<worst state>" -> the open marks of the namespace."""
    rows = await (ch or _default_client()).query_all(
        "SELECT toString(cause) AS cause, toString(worst_state) AS state, count() AS marks"
        f" FROM {OPEN} FINAL WHERE org = {{org:String}} AND namespace = {{ns:String}}"
        " AND tombstoned_at IS NULL GROUP BY cause, state LIMIT 100",
        {"org": org, "ns": namespace},
    )
    return {f"{r['cause']}.{r['state']}": int(r["marks"]) for r in rows}


async def repo_open_count(
    org: str, namespaces: Sequence[str], repo_id: str, *, ch: _CHClient | None = None
) -> int:
    """How many code marks of `namespaces` are open in `repo_id`. No namespace, no read."""
    if not namespaces:
        return 0
    rows = await (ch or _default_client()).query_all(
        f"SELECT count() AS open FROM {OPEN} FINAL WHERE org = {{org:String}}"
        " AND namespace IN {ns:Array(String)} AND tombstoned_at IS NULL AND cause = 'code'"
        " AND has(repo_ids, {repo:String})",
        {"org": org, "ns": list(namespaces), "repo": repo_id},
    )
    return int(rows[0]["open"]) if rows else 0


async def daily_events(
    org: str,
    namespaces: Sequence[str],
    repo_id: str,
    *,
    first: date,
    last: date,
    ch: _CHClient | None = None,
) -> dict[date, tuple[int, int]]:
    """day -> (code marks opened, closed) in `repo_id` and `namespaces`, from `first` to
    `last` (UTC days): one key range of the events' sort key. A day with neither is
    absent. No namespace, no read."""
    if not namespaces:
        return {}
    rows = await (ch or _default_client()).query_all(
        "SELECT day, countIf(event = 'opened') AS raised, countIf(event = 'closed') AS cleared"
        f" FROM {EVENTS} WHERE org = {{org:String}} AND repo_id = {{repo:String}}"
        " AND day >= {first:Date} AND day <= {last:Date} AND cause = 'code'"
        " AND namespace IN {ns:Array(String)} GROUP BY day ORDER BY day LIMIT {n:UInt32}",
        {
            "org": org,
            "repo": repo_id,
            "first": first,
            "last": last,
            "ns": list(namespaces),
            "n": (last - first).days + 1,
        },
    )
    return {date.fromisoformat(str(r["day"])): (int(r["raised"]), int(r["cleared"])) for r in rows}


async def repository_counts(
    pairs: Sequence[tuple[str, str]], *, since_s: int = 86_400, ch: _CHClient | None = None
) -> dict[tuple[str, str], tuple[int, int]]:
    """(org, repo_id) -> (episodes opened, episodes closed) in the last `since_s` seconds,
    for code marks: point ranges of the events' key over the last days."""
    if not pairs:
        return {}
    rows = await (ch or _default_client()).query_all(
        "SELECT org, repo_id,"
        " countIf(event = 'opened' AND at >= now64(3) - INTERVAL {s:UInt32} SECOND) AS raised,"
        " countIf(event = 'closed' AND at >= now64(3) - INTERVAL {s:UInt32} SECOND) AS cleared"
        f" FROM {EVENTS} WHERE (org, repo_id) IN {{pairs:Array(Tuple(String, String))}}"
        " AND day >= toDate(now64(3) - INTERVAL {s:UInt32} SECOND) AND cause = 'code'"
        " GROUP BY org, repo_id LIMIT 1000",
        {"pairs": sorted(set(pairs)), "s": int(since_s)},
    )
    return {(str(r["org"]), str(r["repo_id"])): (int(r["raised"]), int(r["cleared"])) for r in rows}


async def precision_counts(
    org: str,
    repo_id: str,
    namespaces: Sequence[str],
    *,
    since: datetime,
    ch: _CHClient | None = None,
) -> tuple[list[dict[str, Any]], int]:
    """The code parts of `repo_id` in `namespaces` closed since `since`, counted by channel,
    state at close, change kind, definition kind, close, closer and format_only: 30 days of
    one repository's events, one key range. And the open code marks of `namespaces` in the
    repository whose oldest alarm was raised before `since`, or, when every part is
    returned (no alarm), that were opened before `since`. No namespace, no read."""
    if not namespaces:
        return [], 0
    client = ch or _default_client()
    params = {"org": org, "repo": repo_id, "ns": sorted(set(namespaces)), "since": _naive(since)}
    rows, old = await gather_or_cancel(
        client.query_all(
            "SELECT channel, state, change_kind, def_kind, how, closer, format_only,"
            f" count() AS closed FROM {EVENTS} WHERE org = {{org:String}}"
            " AND repo_id = {repo:String}"
            " AND day >= toDate({since:DateTime64(3)}) AND at >= {since:DateTime64(3)}"
            " AND event = 'part_closed' AND cause = 'code' AND namespace IN {ns:Array(String)}"
            " GROUP BY channel, state, change_kind, def_kind, how, closer, format_only"
            " ORDER BY channel, state, change_kind, def_kind, how, closer, format_only"
            " LIMIT 10000",
            params,
        ),
        client.query_all(
            f"SELECT count() AS open_old FROM {OPEN} FINAL WHERE org = {{org:String}}"
            " AND namespace IN {ns:Array(String)} AND tombstoned_at IS NULL AND cause = 'code'"
            " AND has(repo_ids, {repo:String})"
            " AND ifNull(oldest_alarm_at, opened_at) < {since:DateTime64(3)}",
            params,
        ),
    )
    return rows, int(old[0]["open_old"]) if old else 0


async def insert(
    table: str, rows: Sequence[Mapping[str, Any]], *, ch: _CHClient | None = None
) -> None:
    """Write `rows` into one of the mark tables in one synchronous insert, visible to the
    next FINAL read; nothing for no rows."""
    if not rows:
        return
    assert table in (EPISODES, OPEN, EVENTS), table
    await (ch or _default_client()).insert(
        table, [dict(r) for r in rows], settings={"async_insert": 0}
    )
