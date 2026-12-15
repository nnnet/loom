"""Knowledge document heads under the Postgres authority (`loom.knowledge_heads`) and the
loom.documents rows each commit still owes ClickHouse (`loom.knowledge_deliveries`).

A commit replaces a source's head only over the version its writer read: two writes of
one source cannot both publish, so revisions stay one per version. ClickHouse's
loom.documents is a projection published from the committed rows; the chunks a commit
names were inserted before it, and the retirement of the source's older chunk versions
is a delivery target of its own. docs/architecture/storage-authority.md, "Knowledge
documents", describes the tables and the order.
"""

from __future__ import annotations

import base64
import time
from collections.abc import Mapping, Sequence, Set
from datetime import datetime
from typing import Any, Literal, NamedTuple

from server.core import org_quota, org_registry, pg, pg_lease, usage_counts
from server.core.datetimes import as_aware_utc, to_naive_utc_second
from server.core.errors import NotFoundError, PreconditionFailedError, ValidationError
from server.knowledge.domain.owed_originals import NEEDS_ORIGINAL, OPEN_JOB, OWED_SHAS
from server.knowledge.domain.serving import Serving
from server.observability import pg_pipeline
from server.settings import settings

# Delivery targets (bits of `targets`).
DOCUMENT_ROW = 1  # the loom.documents row
RETIRE_OLDER = 2  # the source's chunk versions older than this one, superseded
COMMIT_TOKEN = 1  # the lease token a commit's own publication holds

# loom.documents' DateTime columns, kept as ISO text: what ClickHouse stores and reads.
_DATETIME_COLS = frozenset(
    {"superseded_at", "ingested_at", "blob_erased_at", "hidden_visible_at", "protected_at"}
)
# The order every locker of heads takes them in.
_KEY_ORDER = "ORDER BY org, namespace, source_uri"


class HeadMoved(PreconditionFailedError):
    """409 — the source's head is no longer the version this write read: another write
    of the source committed first. The write starts over from a fresh read."""

    def __init__(self, source_uri: str) -> None:
        super().__init__(f"{source_uri!r} was written by another request after this one read it")
        self.source_uri = source_uri


class DocumentErased(NotFoundError):
    """404 — an erasure removed the document this write was built from after it was
    read: the write is not committed, and the document stays erased."""

    def __init__(self) -> None:
        super().__init__("the document was erased while this write ran")


class Delivery(NamedTuple):
    """A committed row still owed to ClickHouse, as a claim holds it."""

    org: str
    namespace: str
    source_uri: str
    version: int
    row: dict[str, Any]
    targets: int
    token: int
    attempts: int


# The columns the heads and deliveries also keep as Postgres text (the keys a lock, an
# erasure and the census read): one holding text Postgres cannot store is refused.
_KEY_COLUMNS = ("org", "namespace", "source_uri", "user_id")
# A value the jsonb row holds in place of text Postgres cannot store (a NUL character, a
# lone surrogate): the text's UTF-8 bytes, surrogates kept, in base64.
_ENCODED = "$loom_base64"


def refuse_unstorable_keys(row: Mapping[str, Any]) -> None:
    """ValidationError (422) when a key column of `row` holds text Postgres cannot store."""
    for col in _KEY_COLUMNS:
        if pg.unstorable(row.get(col)):
            raise ValidationError(
                f"{col} holds a NUL character or a lone surrogate, which Postgres cannot store"
            )


def encode_row(row: Mapping[str, Any]) -> dict[str, Any]:
    """A loom.documents row as JSON values (the pool's jsonb codec encodes them), every
    value kept exactly: text Postgres cannot store goes in base64 (`_ENCODED`), so any row
    ClickHouse holds can be written again. A key column holding such text is refused."""
    refuse_unstorable_keys(row)
    out: dict[str, Any] = {}
    for col, val in row.items():
        # Whole seconds, as ClickHouse's DateTime keeps them: the head serves what a read
        # of the published row would.
        out[col] = (
            to_naive_utc_second(val).isoformat() if isinstance(val, datetime) else keep_text(val)
        )
    return out


def decode_row(stored: Mapping[str, Any]) -> dict[str, Any]:
    """The insertable loom.documents row back from its JSON."""
    out = {col: restore_text(val) for col, val in stored.items()}
    for col in _DATETIME_COLS:
        if isinstance(out.get(col), str):
            out[col] = datetime.fromisoformat(out[col])
    return out


def keep_text(val: Any) -> Any:
    """`val` as JSON Postgres can store: text it cannot goes in base64 (`_ENCODED`)."""
    if isinstance(val, str) and pg.unstorable(val):
        return {_ENCODED: base64.b64encode(val.encode("utf-8", "surrogatepass")).decode()}
    if isinstance(val, list):
        return [keep_text(v) for v in val]
    return val


def restore_text(val: Any) -> Any:
    """`keep_text`'s value back."""
    if isinstance(val, dict) and set(val) == {_ENCODED}:
        return base64.b64decode(val[_ENCODED]).decode("utf-8", "surrogatepass")
    if isinstance(val, list):
        return [restore_text(v) for v in val]
    return val


_LOCK_HEADS = (
    "SELECT source_uri, version, deleted FROM loom.knowledge_heads "
    "WHERE org = $1 AND namespace = $2 AND source_uri = ANY($3::text[]) "
    f"{_KEY_ORDER} FOR UPDATE"
)
# A row keeps the `doc_id` of the document its writer read (`build_document_row`), and a
# write carrying columns of a live one names it (`built_from`): one an erasure removed
# since, at any version, is refused. Evidence expires by age; the sweep only reclaims it.
ERASED = (
    "SELECT EXISTS (SELECT 1 FROM loom.erased_documents WHERE org = $1 AND namespace = $2 "
    "AND doc_id = ANY($3::text[]) AND erased_at > now() - make_interval(hours => $4))"
)
# A source's first head: refused (no row back) when a concurrent commit inserted one, as a
# lock taken on a row that does not exist yet holds nothing.
_INSERT_HEAD = (
    "INSERT INTO loom.knowledge_heads "
    "(org, namespace, source_uri, version, revision, deleted, user_id, row, "
    "chunks_revision, chunks_version) "
    "VALUES ($1, $2, $3, $4, $5, $6, $7, $8::jsonb, $9, $10) "
    "ON CONFLICT (org, namespace, source_uri) DO NOTHING RETURNING 1"
)
# A commit that inserted no chunks ($9 and $10 NULL) keeps the ones the head serves.
_UPDATE_HEAD = (
    "UPDATE loom.knowledge_heads SET version = $4, revision = $5, deleted = $6, "
    "user_id = $7, row = $8::jsonb, committed_at = now(), "
    "chunks_revision = COALESCE($9::integer, chunks_revision), "
    "chunks_version = COALESCE($10::bigint, chunks_version) "
    "WHERE org = $1 AND namespace = $2 AND source_uri = $3"
)
_INSERT_DELIVERY = (
    "INSERT INTO loom.knowledge_deliveries "
    "(org, namespace, source_uri, version, user_id, row, targets, lease_until) "
    "VALUES ($1, $2, $3, $4, $5, $6::jsonb, $7, now() + make_interval(secs => $8))"
)


async def commit(
    rows: Sequence[Mapping[str, Any]],
    *,
    over: Mapping[str, int],
    targets: Mapping[str, int],
    built_from: Sequence[str] = (),
    chunked: Set[str] = frozenset(),
) -> float:
    """Commit `rows` (loom.documents rows of one namespace) as their sources' heads, each
    only over the version `over[source_uri]` its writer read (0: none), and record what
    each owes ClickHouse (`targets[source_uri]`, bits of DOCUMENT_ROW and RETIRE_OLDER) under
    COMMIT_TOKEN for LOOM_PG_PUBLISH_LEASE_SECONDS. HeadMoved when a head moved. For the
    sources in `chunked`, whose write inserted chunks at the row's version, the head
    serves those chunks from now on (`serves`); another commit keeps the ones it serves.

    A source with no head yet (a document written before its namespace had heads, or by
    a build that writes none) takes its first head from this commit, whatever its writer
    read from ClickHouse; two first commits of one source race, and the second is
    refused. A head older than the version the writer read is replaced the same way:
    the writer read a newer row such a build wrote. Returns the `time.monotonic()` past
    which the commit's own publication must send nothing more (`pg_lease.leased`)."""
    if not rows:
        return 0.0
    org, namespace = str(rows[0]["org"]), str(rows[0]["namespace"])
    if any((r["org"], r["namespace"]) != (org, namespace) for r in rows):
        raise ValueError("one commit holds one namespace's rows")
    by_uri = {str(r["source_uri"]): r for r in rows}
    if len(by_uri) != len(rows):  # every row is published, so each must be its source's head
        raise ValueError("one commit holds one row per source")
    uris = sorted(by_uri)
    encoded = [(by_uri[u], encode_row(by_uri[u])) for u in uris]  # refused before any lock
    lease_s = float(settings.pg_publish_lease_seconds)
    started = time.monotonic()  # before the commit: the lease runs from its start
    async with pg.transaction() as conn:
        await pg.bound_lock_waits(conn)
        # Shared with every commit of the namespace; an erasure of it holds it alone.
        await conn.execute(
            f"SELECT pg_advisory_xact_lock_shared({pg.KNOWLEDGE_LOCK_KEY})", org, namespace
        )
        locked = await conn.fetch(_LOCK_HEADS, org, namespace, uris)
        held = {r["source_uri"]: int(r["version"]) for r in locked}
        was_live = {r["source_uri"] for r in locked if not r["deleted"]}
        # Read after the heads' locks, which an erasure holds until it commits.
        if await conn.fetchval(
            ERASED,
            org,
            namespace,
            [*(str(r["doc_id"]) for r, _ in encoded), *built_from],
            settings.pg_erasure_evidence_hours,
        ):
            raise DocumentErased()
        for uri in uris:
            # A head past what the writer read moved since; one behind it is older than
            # a row the writer read from ClickHouse (a build that commits no heads
            # wrote it), which this commit adopts.
            if uri in held and held[uri] > int(over.get(uri, 0)):
                raise HeadMoved(uri)
            # A row not above what it replaces would move the head back (a host whose
            # clock runs behind, a version taken before its read).
            if int(by_uri[uri]["version"]) <= max(held.get(uri, 0), int(over.get(uri, 0))):
                raise HeadMoved(uri)
        for row, stored in encoded:
            uri = str(row["source_uri"])
            revision, version = int(row.get("revision") or 0), int(row["version"])
            head = (
                org,
                namespace,
                uri,
                version,
                revision,
                row.get("superseded_at") is not None,
                str(row.get("user_id") or "-"),
                stored,
                *((revision, version) if uri in chunked else (None, None)),
            )
            if uri in held:
                await conn.execute(_UPDATE_HEAD, *head)
            elif await conn.fetchval(_INSERT_HEAD, *head) is None:
                raise HeadMoved(uri)
            await conn.execute(
                _INSERT_DELIVERY,
                org,
                namespace,
                uri,
                int(row["version"]),
                str(row.get("user_id") or "-"),
                stored,
                int(targets[uri]),
                lease_s,
            )
        # Last, so the counter row is the last lock taken and held only to the commit.
        live = {u for u in uris if by_uri[u].get("superseded_at") is None}
        delta = len(live - was_live) - len(was_live - live)
        await usage_counts.apply(conn, org, org_quota.DOCUMENTS, delta, key=uris[0])
    return pg_lease.lease_deadline(lease_s, started)


async def complete(org: str, namespace: str, source_uri: str, version: int, *, token: int) -> None:
    """A delivery the worker took over is published, under the token that holds it: kept
    settled with its lease ending now. The request it replaced may still land an insert,
    which an erasure of its scope waits out from that lease (`sweep_settled` deletes it
    once no such insert can land). A commit's own publication deletes its deliveries
    instead (`complete_own`)."""
    await pg.execute(
        "UPDATE loom.knowledge_deliveries SET settled = true, lease_until = now() "
        "WHERE org = $1 AND namespace = $2 AND source_uri = $3 AND version = $4 "
        "AND lease_token = $5",
        org,
        namespace,
        source_uri,
        version,
        token,
    )


async def complete_own(rows: Sequence[Mapping[str, Any]]) -> None:
    """The deliveries a commit's own publication finished (under COMMIT_TOKEN), for each
    of one namespace's committed rows: deleted, in one statement. A delivery another
    holder took over is left to it, which settles it (`complete`)."""
    await pg.execute(
        "DELETE FROM loom.knowledge_deliveries d USING unnest($3::text[], $4::bigint[]) "
        "AS k(source_uri, version) WHERE d.org = $1 AND d.namespace = $2 "
        "AND (d.source_uri, d.version) = (k.source_uri, k.version) AND d.lease_token = $5",
        rows[0]["org"],
        rows[0]["namespace"],
        [str(r["source_uri"]) for r in rows],
        [int(r["version"]) for r in rows],
        COMMIT_TOKEN,
    )


class Head(NamedTuple):
    """A source's head as a read finds it: the loom.documents row, and whether a delivery
    of that version is still owed to ClickHouse."""

    row: dict[str, Any]
    owed: bool


# The columns of loom.knowledge_heads that are also keys of the row it stores.
_HEAD_KEYS = frozenset({"source_uri", "version"})


async def heads(
    org: str, namespace: str, uris: Sequence[str], *, columns: tuple[str, ...] = ()
) -> dict[str, Head]:
    """The heads of these sources (deleted ones included). A key Postgres cannot store
    holds no head (`encode_row` refuses one), and is not sent. With `columns` each head's
    row holds those columns alone. `source_uri` and `version` alone come from the head's
    own columns: the stored row, and with it the document's text, is not read."""
    uris = [u for u in uris if not pg.unstorable(u)]
    if not uris or pg.unstorable([org, namespace]):
        return {}
    args: list[Any] = [org, namespace, sorted(set(uris))]
    if not columns:
        projection = "h.row"
    elif _HEAD_KEYS.issuperset(columns):
        projection = "jsonb_build_object(" + ", ".join(f"'{c}', h.{c}" for c in columns) + ")"
    else:
        projection = (
            "(SELECT jsonb_object_agg(k, h.row->k) FROM unnest($4::text[]) AS f(k) WHERE h.row ? k)"
        )
        args.append(list(columns))
    # The delivery of a head's version is one row by its primary key, and `settled` is
    # read from it, never a condition of its scan: the owed queue's partial index cannot
    # serve it. The organization is bound through a scalar subquery (`_owed_heads`), which
    # prices it as the average organization. Each address is looked up on its own, so the
    # length of the list never enters that price: read as one scan, a list longer than
    # the average organization costs less through `knowledge_heads_by_user`, which reads
    # every head of the caller's organization.
    got = await pg.fetch(
        f"SELECT h.source_uri, {projection} AS row, "
        "COALESCE((SELECT NOT d.settled FROM loom.knowledge_deliveries d "
        "WHERE (d.org, d.namespace, d.source_uri, d.version) = "
        "(h.org, h.namespace, h.source_uri, h.version)), false) AS owed "
        "FROM unnest($3::text[]) AS a(source_uri) CROSS JOIN LATERAL "
        "(SELECT * FROM loom.knowledge_heads h WHERE h.org = (SELECT $1::text) "
        "AND h.namespace = $2 AND h.source_uri = a.source_uri LIMIT 1) h",
        *args,
    )
    return {str(r["source_uri"]): Head(decode_row(r["row"]), bool(r["owed"])) for r in got}


async def head_lists(org: str, namespace: str, uris: Sequence[str]) -> dict[str, str]:
    """The permission list (`access_json`) of each live head among these sources, read
    without the rest of the row."""
    uris = [u for u in uris if not pg.unstorable(u)]
    if not uris or pg.unstorable([org, namespace]):
        return {}
    got = await pg.fetch(
        "SELECT source_uri, row->'access_json' AS access_json "
        "FROM loom.knowledge_heads "
        "WHERE org = $1 AND namespace = $2 AND source_uri = ANY($3::text[]) AND NOT deleted",
        org,
        namespace,
        sorted(set(uris)),
    )
    return {str(r["source_uri"]): str(restore_text(r["access_json"]) or "") for r in got}


class HeadRevision(NamedTuple):
    """A head's identifiers, and the bytes of its text when it was measured."""

    version: int
    revision: int
    deleted: bool
    text_bytes: int


async def head_revisions(
    org: str, namespace: str, held: Mapping[str, int]
) -> dict[str, HeadRevision]:
    """The identifiers of each head among the sources of `held` (deleted ones included),
    read without the rest of the row. `held` gives the version ClickHouse holds of each
    source (0 for none): the text is measured, in UTF-8 bytes as Postgres stores it,
    only for a head newer than that, and is 0 otherwise. Text kept in base64
    (`keep_text`) is measured in that form, so larger than it is."""
    uris = sorted(u for u in held if not pg.unstorable(u))
    if not uris or pg.unstorable([org, namespace]):
        return {}
    got = await pg.fetch(
        "SELECT h.source_uri, h.version, h.revision, h.deleted, "
        "CASE WHEN h.version > s.version THEN octet_length(h.row->>'content') ELSE 0 END "
        "AS text_bytes FROM loom.knowledge_heads h "
        "JOIN unnest($3::text[], $4::bigint[]) AS s(source_uri, version) "
        "ON h.source_uri = s.source_uri WHERE h.org = $1 AND h.namespace = $2",
        org,
        namespace,
        uris,
        [int(held[u]) for u in uris],
    )
    return {
        str(r["source_uri"]): HeadRevision(
            int(r["version"]), int(r["revision"]), bool(r["deleted"]), int(r["text_bytes"] or 0)
        )
        for r in got
    }


class HeadHash(NamedTuple):
    """A head's version, the user it belongs to, the revision its text was last
    written as and, when it was read, the `content_sha256` its row stores."""

    version: int
    deleted: bool
    content_sha256: str
    user_id: str
    revision: int


async def head_hashes(org: str, namespace: str, held: Mapping[str, int]) -> dict[str, HeadHash]:
    """The version, the user and the revision of each head among the sources of `held`
    (deleted ones included). `held` gives the version ClickHouse holds of each source (0
    for none):
    the stored content hash is read only for a head newer than that, and is '' otherwise.
    Postgres reads a head's whole row, title and text included, to answer one key of it."""
    uris = sorted(u for u in held if not pg.unstorable(u))
    if not uris or pg.unstorable([org, namespace]):
        return {}
    got = await pg.fetch(
        "SELECT h.source_uri, h.version, h.deleted, h.user_id, h.revision, "
        "CASE WHEN h.version > s.version THEN h.row->>'content_sha256' END "
        "AS content_sha256 FROM loom.knowledge_heads h "
        "JOIN unnest($3::text[], $4::bigint[]) AS s(source_uri, version) "
        "ON h.source_uri = s.source_uri WHERE h.org = $1 AND h.namespace = $2",
        org,
        namespace,
        uris,
        [int(held[u]) for u in uris],
    )
    return {
        str(r["source_uri"]): HeadHash(
            int(r["version"]),
            bool(r["deleted"]),
            str(r["content_sha256"] or ""),
            str(r["user_id"]),
            int(r["revision"]),
        )
        for r in got
    }


async def serving(org: str, sources: Sequence[tuple[str, str]]) -> dict[tuple[str, str], Serving]:
    """What the heads of these (namespace, source_uri) pairs serve, in one read; a pair
    with no head (or a key Postgres cannot store, which holds none) is absent."""
    pairs = sorted({s for s in sources if not pg.unstorable(s)})
    if not pairs or pg.unstorable(org):
        return {}
    got = await pg.fetch(
        "SELECT h.namespace, h.source_uri, h.deleted, h.revision, h.chunks_revision, "
        "h.chunks_version FROM loom.knowledge_heads h "
        "JOIN unnest($2::text[], $3::text[]) AS s(namespace, source_uri) "
        "ON (h.namespace, h.source_uri) = (s.namespace, s.source_uri) WHERE h.org = $1",
        org,
        [ns for ns, _ in pairs],
        [uri for _, uri in pairs],
    )
    return {
        (str(r["namespace"]), str(r["source_uri"])): Serving(
            bool(r["deleted"]),
            int(r["revision"]),
            None if r["chunks_revision"] is None else int(r["chunks_revision"]),
            None if r["chunks_version"] is None else int(r["chunks_version"]),
        )
        for r in got
    }


async def drop_unbacked(org: str, namespace: str, source_uri: str, version: int) -> None:
    """Delete the source's head at `version` when it owes ClickHouse nothing: a head
    whose published row ClickHouse no longer holds was erased by a build that keeps no
    heads, and must neither serve nor hold back the source's next write."""
    async with pg.transaction() as conn:
        # `settled` is read from the source's deliveries, never a condition of their scan,
        # and the organization is bound through a scalar subquery, as in `heads`.
        live = await conn.fetchval(
            "DELETE FROM loom.knowledge_heads h WHERE h.org = (SELECT $1::text) "
            "AND h.namespace = $2 AND h.source_uri = $3 AND h.version = $4 AND NOT COALESCE("
            "(SELECT bool_or(NOT d.settled) FROM loom.knowledge_deliveries d "
            "WHERE (d.org, d.namespace, d.source_uri) = (h.org, h.namespace, h.source_uri)), "
            "false) RETURNING NOT h.deleted",
            org,
            namespace,
            source_uri,
            version,
        )
        if live:
            await usage_counts.apply(conn, org, org_quota.DOCUMENTS, -1, key=source_uri)


async def committed_revision(
    org: str, namespace: str, source_uri: str, ingestion_id: str
) -> int | None:
    """The revision an ingestion job committed for the source, from its head or a
    delivery still owed: a commit the worker publishes counts as published."""
    if pg.unstorable([org, namespace, source_uri, ingestion_id]):
        return None  # no head or delivery holds what Postgres cannot store
    got = await pg.fetchval(
        "SELECT max((row->>'revision')::int) FROM ("
        "  SELECT row FROM loom.knowledge_heads "
        "  WHERE org = $1 AND namespace = $2 AND source_uri = $3 "
        "  UNION ALL SELECT row FROM loom.knowledge_deliveries "
        "  WHERE org = $1 AND namespace = $2 AND source_uri = $3) AS r "
        "WHERE row->>'ingestion_id' = $4",
        org,
        namespace,
        source_uri,
        ingestion_id,
    )
    return None if got is None else int(got)


async def claim_due(limit: int, *, refused: Sequence[str]) -> tuple[list[Delivery], float]:
    """Deliveries whose lease ran out, taken under the next token for another lease:
    publications a request did not finish, and the `time.monotonic()` past which their
    publication must send nothing more (`pg_lease.leased`). `attempts` counts the
    publishes ClickHouse refused before (`failed`). Those of the `refused` orgs and of
    deleted ones are left out (`org_registry.work_refused`)."""
    lease_s = float(settings.pg_delivery_lease_seconds)  # the worker's, as memory's
    started = time.monotonic()  # before the claim: the lease runs from its start
    got = await pg.fetch(
        "UPDATE loom.knowledge_deliveries d SET lease_token = d.lease_token + 1, "
        "lease_until = now() + make_interval(secs => $2) "
        "FROM (SELECT org, namespace, source_uri, version FROM loom.knowledge_deliveries "
        "WHERE lease_until < now() AND NOT settled "
        f"AND {org_registry.pg_refused_sql('knowledge_deliveries.org', 3)} "
        "ORDER BY lease_until LIMIT $1 FOR UPDATE SKIP LOCKED) due "
        "WHERE (d.org, d.namespace, d.source_uri, d.version) = "
        "(due.org, due.namespace, due.source_uri, due.version) "
        "RETURNING d.org, d.namespace, d.source_uri, d.version, d.row, d.targets, "
        "d.lease_token, d.attempts",
        limit,
        lease_s,
        list(refused),
    )
    claims = [
        Delivery(
            str(r["org"]),
            str(r["namespace"]),
            str(r["source_uri"]),
            int(r["version"]),
            decode_row(r["row"]),
            int(r["targets"]),
            int(r["lease_token"]),
            int(r["attempts"]),
        )
        for r in got
    ]
    return claims, pg_lease.lease_deadline(lease_s, started)


async def failed(delivery: Delivery, error: str, *, park: bool) -> None:
    """ClickHouse refused a publish of `delivery`: one more attempt counted and its error
    kept; `park`: past the attempts allowed, its lease made endless so no claim takes it
    again until an operator acts, and the failure's time kept in `fenced_until`."""
    await pg.execute(
        "UPDATE loom.knowledge_deliveries SET attempts = attempts + 1, last_error = $6, "
        # Parked: the send that failed started before now, so the insert bound from now
        # covers it (`pg.LEASE_LEFT_S`).
        "fenced_until = CASE WHEN $7 THEN LEAST(lease_until, now()) ELSE fenced_until END, "
        "lease_until = CASE WHEN $7 THEN 'infinity'::timestamptz ELSE lease_until END "
        "WHERE org = $1 AND namespace = $2 AND source_uri = $3 AND version = $4 "
        "AND lease_token = $5",
        delivery.org,
        delivery.namespace,
        delivery.source_uri,
        delivery.version,
        delivery.token,
        error[:2000],
        park,
    )


async def release(deliveries: Sequence[Delivery]) -> None:
    """Claims a pass did not publish, ClickHouse refusing nothing: due again at once,
    with no attempt counted."""
    if not deliveries:
        return
    await pg.execute(
        "UPDATE loom.knowledge_deliveries d SET lease_until = now() "
        "FROM unnest($1::text[], $2::text[], $3::text[], $4::bigint[], $5::bigint[]) "
        "AS k(org, namespace, source_uri, version, token) "
        "WHERE (d.org, d.namespace, d.source_uri, d.version, d.lease_token) "
        "= (k.org, k.namespace, k.source_uri, k.version, k.token)",
        [d.org for d in deliveries],
        [d.namespace for d in deliveries],
        [d.source_uri for d in deliveries],
        [d.version for d in deliveries],
        [d.token for d in deliveries],
    )


async def owed_originals(org: str, namespace: str) -> set[str]:
    """The originals and extraction artifacts the live documents of the namespace's
    unpublished commits name (owed or parked deliveries; a tombstone or an erased
    original needs none), and the originals its open ingestion jobs read: their
    ClickHouse rows may not have landed, so the originals sweep, which reads ClickHouse,
    may not see them named."""
    if pg.unstorable([org, namespace]):
        return set()  # no delivery or job holds what Postgres cannot store
    rows = await pg.fetch(
        f"SELECT sha FROM loom.knowledge_deliveries, {OWED_SHAS} AS sha "
        f"WHERE org = $1 AND namespace = $2 AND {NEEDS_ORIGINAL} "
        "UNION SELECT row->>'sha256' FROM loom.knowledge_jobs "
        f"WHERE org = $1 AND namespace = $2 AND {OPEN_JOB}",
        org,
        namespace,
    )
    return {str(r["sha"]) for r in rows}


async def unpublished(org: str, namespace: str) -> tuple[int, int]:
    """The namespace's commits whose publication has not finished: (owed, parked), owed
    ones still within a publisher's lease or due for the delivery worker, parked ones past
    LOOM_PG_DELIVERY_MAX_ATTEMPTS refusals. A delivery whose row landed but whose older
    chunk versions are not retired yet counts too."""
    if pg.unstorable([org, namespace]):
        return 0, 0  # no delivery holds what Postgres cannot store
    row = await pg.fetchrow(
        "SELECT count(*) FILTER (WHERE lease_until <> 'infinity') AS owed, "
        "count(*) FILTER (WHERE lease_until = 'infinity') AS parked "
        "FROM loom.knowledge_deliveries WHERE org = $1 AND namespace = $2 AND NOT settled",
        org,
        namespace,
    )
    return int(row["owed"]), int(row["parked"])


async def owed_ending(org: str, namespace: str, suffix: str) -> Literal["parked", "owed", ""]:
    """`parked` when a delivery of a source whose address ends in `suffix` is parked
    past LOOM_PG_DELIVERY_MAX_ATTEMPTS, else `owed` when one is still owed, else ""."""
    if pg.unstorable([org, namespace, suffix]):
        return ""  # no delivery holds what Postgres cannot store
    row = await pg.fetchrow(
        "SELECT bool_or(lease_until = 'infinity') AS parked, count(*) > 0 AS owed "
        "FROM loom.knowledge_deliveries WHERE org = $1 AND namespace = $2 "
        "AND NOT settled AND right(source_uri, length($3)) = $3",
        org,
        namespace,
        suffix,
    )
    return "parked" if row["parked"] else "owed" if row["owed"] else ""


# The newest commits `actor` ($3) wrote whose own delivery is owed or parked. The head
# decides, so an older delivery under a newer head is not named. Each match reads its
# head's whole row for the actor, so a caller's bound also bounds the text read.
#
# The statement's shape, not the planner's row estimates, sets the order of the read and
# keeps it off the owed queue's index: the deliveries of one range of addresses (`span`),
# then the head at each one's address. Which index that leads with `org` serves each scan
# is still priced.
# - The head is a LATERAL subquery that its LIMIT keeps apart from the join, so no plan
#   walks the namespace's heads and looks for a delivery of each.
# - `settled` is tested in that subquery and never on the delivery scan, so the owed
#   queue's partial index cannot serve the scan: it holds every tenant's owed deliveries,
#   and statistics taken while nothing was owed price it as empty.
# - The organization is bound through a scalar subquery, so the planner prices it as the
#   average organization. Priced as one its statistics never saw, every index of the
#   table costs one row, and `knowledge_deliveries_by_user` reads the organization's
#   deliveries.
def _owed_heads(span: str, *, tombstones: bool) -> str:
    live = "" if tombstones else "AND NOT h.deleted "
    return (
        "SELECT d.source_uri FROM loom.knowledge_deliveries d CROSS JOIN LATERAL "
        f"(SELECT FROM loom.knowledge_heads h WHERE NOT d.settled {live}"
        "AND h.org = d.org AND h.namespace = d.namespace AND h.source_uri = d.source_uri "
        "AND h.version = d.version AND h.row->>'actor' = $3 LIMIT 1) h "
        f"WHERE d.org = (SELECT $1::text) AND d.namespace = $2 AND {span} ORDER BY d.source_uri"
    )


async def owed_heads(
    org: str,
    namespace: str,
    prefix: str,
    actor: str,
    after: str,
    limit: int,
    *,
    tombstones: bool,
) -> list[str]:
    """The addresses under `prefix` and past `after`, in order and at most `limit`, whose
    head `actor` wrote and whose head's own delivery is owed or parked: live heads only,
    or tombstones too. Reads the deliveries of that range of addresses, in order until
    the limit, and for each the head at its address (`_owed_heads`)."""
    if pg.unstorable([org, namespace, prefix, after]):
        return []  # no delivery holds what Postgres cannot store
    # The columns compare bytewise (COLLATE "C"), so the prefix's range ends where its
    # last character, always ':', is raised by one.
    end = prefix[:-1] + chr(ord(prefix[-1]) + 1)
    span = "d.source_uri >= $4 AND d.source_uri < $5 AND d.source_uri > $6"
    rows = await pg.fetch(
        f"{_owed_heads(span, tombstones=tombstones)} LIMIT $7",
        org,
        namespace,
        actor,
        prefix,
        end,
        after,
        limit,
    )
    return [str(r["source_uri"]) for r in rows]


async def owed_heads_at(org: str, namespace: str, uris: list[str], actor: str) -> list[str]:
    """Which of `uris`, in address order, have a live head `actor` wrote whose own
    delivery is owed or parked (`owed_heads`). Reads deliveries from the first of the
    addresses to the last at most, and for each the head at its address."""
    if pg.unstorable([org, namespace]):
        return []
    # No delivery holds an address Postgres cannot store. Python orders text by code
    # point, which is the columns' bytewise order, so the list's ends bound the scan.
    uris = sorted({uri for uri in uris if not pg.unstorable(uri)})
    if not uris:
        return []
    span = "d.source_uri = ANY($4::text[]) AND d.source_uri >= $5 AND d.source_uri <= $6"
    rows = await pg.fetch(
        _owed_heads(span, tombstones=False),
        org,
        namespace,
        actor,
        uris,
        uris[0],
        uris[-1],
    )
    return [str(r["source_uri"]) for r in rows]


async def backlog(cap: int) -> pg_pipeline.Backlog:
    """The knowledge deliveries owed, for the pipeline gauges: not parked (up to `cap`),
    parked, and the age of the oldest owed one by its head's commit."""
    row = await pg.fetchrow(
        "SELECT (SELECT count(*) FROM (SELECT 1 FROM loom.knowledge_deliveries "
        "  WHERE NOT settled AND lease_until < 'infinity' LIMIT $1) p) AS pending, "
        "(SELECT count(*) FROM (SELECT 1 FROM loom.knowledge_deliveries "
        "  WHERE lease_until = 'infinity' AND NOT settled LIMIT $1) k) AS parked, "
        "(SELECT extract(epoch FROM clock_timestamp() - min(h.committed_at)) "
        "  FROM (SELECT org, namespace, source_uri FROM loom.knowledge_deliveries "
        "    WHERE NOT settled AND lease_until < 'infinity' ORDER BY lease_until LIMIT $1) d "
        "  JOIN loom.knowledge_heads h USING (org, namespace, source_uri)) AS oldest",
        cap + 1,  # one past the cap says the count stopped
    )
    return pg_pipeline.backlog_from(row, cap)


async def parked_count() -> int:
    """Deliveries past LOOM_PG_DELIVERY_MAX_ATTEMPTS: documents committed in Postgres
    that ClickHouse keeps refusing; an operator reads `last_error`."""
    return int(
        await pg.fetchval(
            "SELECT count(*) FROM loom.knowledge_deliveries "
            "WHERE lease_until = 'infinity' AND NOT settled"  # the queue's index
        )
    )


async def sweep_erasure_evidence(
    limit: int, after: datetime | None = None
) -> tuple[int, datetime | None]:
    """Delete up to `limit` erased documents' ids older than LOOM_PG_ERASURE_EVIDENCE_HOURS,
    oldest first from `after` (the retention worker's cursor). Returns how many, and the
    latest erasure time deleted."""
    row = await pg.fetchrow(
        "WITH gone AS (DELETE FROM loom.erased_documents WHERE ctid IN ("
        "  SELECT ctid FROM loom.erased_documents "
        "  WHERE erased_at < now() - make_interval(hours => $1) "
        "  AND erased_at >= coalesce($3::timestamptz, '-infinity') "
        "  ORDER BY erased_at LIMIT $2 FOR UPDATE SKIP LOCKED) RETURNING erased_at) "
        "SELECT count(*), max(erased_at) FROM gone",
        settings.pg_erasure_evidence_hours,
        limit,
        after,
    )
    return int(row[0]), row[1]


async def erasure_evidence_age(after: datetime | None = None) -> float:
    """Seconds since the first id `sweep_erasure_evidence` would delete from `after`
    passed its hours; 0 for none."""
    age = await pg.fetchval(
        "SELECT extract(epoch FROM now() - erased_at - make_interval(hours => $1)) "
        "FROM loom.erased_documents WHERE erased_at < now() - make_interval(hours => $1) "
        "AND erased_at >= coalesce($2::timestamptz, '-infinity') ORDER BY erased_at LIMIT 1",
        settings.pg_erasure_evidence_hours,
        after,
    )
    return float(age or 0)


# A settled delivery whose lease is older than the insert bound ($1): no request it
# replaced can still land a row. From the cursor ($2) on.
_SETTLED = (
    "settled AND lease_until < now() - make_interval(secs => $1) "
    "AND lease_until >= coalesce($2::timestamptz, '-infinity')"
)


async def sweep_settled(limit: int, after: datetime | None = None) -> tuple[int, datetime | None]:
    """Delete up to `limit` settled deliveries (`complete`) past the insert bound, oldest
    lease first from `after` (the retention worker's cursor). Returns how many, and the
    latest lease deleted."""
    row = await pg.fetchrow(
        "WITH gone AS (DELETE FROM loom.knowledge_deliveries WHERE ctid IN ("
        f"  SELECT ctid FROM loom.knowledge_deliveries WHERE {_SETTLED} "
        "  ORDER BY lease_until LIMIT $3 FOR UPDATE SKIP LOCKED) RETURNING lease_until) "
        "SELECT count(*), max(lease_until) FROM gone",
        pg.insert_bound_s(),
        after,
        limit,
    )
    return int(row[0]), row[1]


async def settled_age(after: datetime | None = None) -> float:
    """Seconds since the first delivery `sweep_settled` would delete from `after` passed
    the insert bound; 0 for none."""
    age = await pg.fetchval(
        "SELECT extract(epoch FROM now() - lease_until - make_interval(secs => $1)) "
        f"FROM loom.knowledge_deliveries WHERE {_SETTLED} ORDER BY lease_until LIMIT 1",
        pg.insert_bound_s(),
        after,
    )
    return float(age or 0)


async def drop_version(org: str, namespace: str, source_uri: str, version: int) -> list[float]:
    """Delete the source's head while it is `version`, and that version's delivery: a
    commit its writer takes back. Returns the seconds left on the deleted delivery's
    lease (`pg.LEASE_LEFT_S`), which the writer waits out before it cleans ClickHouse:
    a holder of it may still land the row."""
    async with pg.transaction() as conn:
        live = await conn.fetchval(
            "DELETE FROM loom.knowledge_heads WHERE org = $1 AND namespace = $2 "
            "AND source_uri = $3 AND version = $4 RETURNING NOT deleted",
            org,
            namespace,
            source_uri,
            version,
        )
        left = await conn.fetch(
            "DELETE FROM loom.knowledge_deliveries d WHERE org = $1 AND namespace = $2 "
            f"AND source_uri = $3 AND version = $4 RETURNING {pg.LEASE_LEFT_S} AS left_s",
            org,
            namespace,
            source_uri,
            version,
        )
        if live:
            await usage_counts.apply(conn, org, org_quota.DOCUMENTS, -1, key=source_uri)
    return [float(r["left_s"]) for r in left]


async def publication_may_land(org: str, namespace: str, source_uri: str) -> bool:
    """Whether a publication of the source may still land in ClickHouse: a delivery is
    owed, or one the worker took over and settled is within the insert bound of its
    lease, so the request it replaced may still be sending."""
    return bool(
        await pg.fetchval(
            "SELECT EXISTS (SELECT 1 FROM loom.knowledge_deliveries WHERE org = $1 "
            "AND namespace = $2 AND source_uri = $3 AND (NOT settled "
            "OR lease_until > now() - make_interval(secs => $4)))",
            org,
            namespace,
            source_uri,
            pg.insert_bound_s(),
        )
    )


async def hold_for_republish(after: datetime) -> int:
    """Owe again every head committed after `after` (its row, and the retirement of the
    older versions a restored ClickHouse may serve), as deliveries held parked and marked
    `pg_lease.HELD_BY_RECONCILE`, merged into one the head still owes. Returns how many."""
    done = await pg.execute(
        "INSERT INTO loom.knowledge_deliveries AS d (org, namespace, source_uri, version, "
        "user_id, row, targets, lease_until, fenced_until, last_error) "
        f"SELECT org, namespace, source_uri, version, user_id, row, {DOCUMENT_ROW | RETIRE_OLDER}, "
        "'infinity', now(), $2 FROM loom.knowledge_heads WHERE committed_at > $1 "
        "ON CONFLICT (org, namespace, source_uri, version) DO UPDATE SET "
        "targets = d.targets | EXCLUDED.targets, lease_until = 'infinity', "
        "fenced_until = GREATEST(d.fenced_until, now()), last_error = EXCLUDED.last_error, "
        "settled = false, attempts = 0",
        after,
        pg_lease.HELD_BY_RECONCILE,
    )
    return int(done.split()[-1])


async def head_page(after: tuple[str, str, str] | None, limit: int) -> list[dict[str, Any]]:
    """Up to `limit` heads, deleted ones included, in key order after `after` (org,
    namespace, source_uri): each one's key and version."""
    args: list[Any] = [limit]
    where = ""
    if after is not None:
        args += list(after)
        where = "WHERE (org, namespace, source_uri) > ($2, $3, $4)"
    rows = await pg.fetch(
        f"SELECT org, namespace, source_uri, version FROM loom.knowledge_heads {where} "
        "ORDER BY org, namespace, source_uri LIMIT $1",
        *args,
    )
    return [dict(r) for r in rows]


async def hold_heads(keys: Sequence[tuple[str, str, str]]) -> int:
    """Owe these heads again, as `hold_for_republish` does for a window."""
    if not keys:
        return 0
    done = await pg.execute(
        "INSERT INTO loom.knowledge_deliveries AS d (org, namespace, source_uri, version, "
        "user_id, row, targets, lease_until, fenced_until, last_error) "
        f"SELECT h.org, h.namespace, h.source_uri, h.version, h.user_id, h.row, "
        f"{DOCUMENT_ROW | RETIRE_OLDER}, 'infinity', now(), $4 FROM loom.knowledge_heads h "
        "JOIN unnest($1::text[], $2::text[], $3::text[]) AS k(org, namespace, source_uri) "
        "USING (org, namespace, source_uri) "
        "ON CONFLICT (org, namespace, source_uri, version) DO UPDATE SET "
        "targets = d.targets | EXCLUDED.targets, lease_until = 'infinity', "
        "fenced_until = GREATEST(d.fenced_until, now()), last_error = EXCLUDED.last_error, "
        "settled = false, attempts = 0",
        [k[0] for k in keys],
        [k[1] for k in keys],
        [k[2] for k in keys],
        pg_lease.HELD_BY_RECONCILE,
    )
    return int(done.split()[-1])


async def held_sources() -> list[dict[str, Any]]:
    """(org, namespace, source_uri) of each live head `hold_for_republish` and
    `hold_heads` hold: a deleted one has no chunks to build again."""
    rows = await pg.fetch(
        "SELECT DISTINCT d.org, d.namespace, d.source_uri FROM loom.knowledge_deliveries d "
        "JOIN loom.knowledge_heads h USING (org, namespace, source_uri) "
        "WHERE d.lease_until = 'infinity' AND d.last_error = $1 AND NOT h.deleted "
        "ORDER BY d.org, d.namespace, d.source_uri",
        pg_lease.HELD_BY_RECONCILE,
    )
    return [dict(r) for r in rows]


async def release_held() -> int:
    """Make every delivery marked `HELD_BY_RECONCILE` due now (`hold_for_republish`'s and
    the heads-behind hold's); returns how many."""
    done = await pg.execute(
        "UPDATE loom.knowledge_deliveries SET lease_until = now(), last_error = '' "
        "WHERE lease_until = 'infinity' AND last_error = $1",
        pg_lease.HELD_BY_RECONCILE,
    )
    return int(done.split()[-1])


# A purge's addresses with their floors: every revision below `floor` goes, every
# dataset catalog row below `vfloor` (`loom.documents` versions), and with `whole` the
# finished jobs created before `removed_at`.
_FLOORS = (
    "unnest($3::text[], $4::bigint[], $5::bigint[], $6::bool[], $7::timestamptz[])"
    " AS f(source_uri, floor, vfloor, whole, removed_at)"
)
# The floor of a whole purge of an address step 0 found nothing of (`document_purge.FULL`).
WHOLE = 2**63 - 1
_PURGE_STEPS = (
    # deliveries below the floor, with what their publishers may still send
    "DELETE FROM loom.knowledge_deliveries d USING "
    + _FLOORS
    + " WHERE d.org = $1 AND d.namespace = $2 AND d.source_uri = f.source_uri"
    " AND COALESCE((d.row->>'revision')::bigint, 0) < f.floor"
    f" RETURNING d.row->>'doc_id' AS doc_id, {pg.LEASE_LEFT_S} AS left_s",
    # deleted heads below the floor; a live head never goes
    "DELETE FROM loom.knowledge_heads h USING "
    + _FLOORS
    + " WHERE h.org = $1 AND h.namespace = $2 AND h.source_uri = f.source_uri AND h.deleted"
    " AND h.revision < f.floor RETURNING h.row->>'doc_id' AS doc_id, NULL::float8 AS left_s",
    # finished ingestion jobs of whole purges, created before the removal; an open one
    # stays until a later pass, and one created since is a new write's
    "DELETE FROM loom.knowledge_jobs j USING "
    + _FLOORS
    + " WHERE j.org = $1 AND j.namespace = $2 AND j.source_uri = f.source_uri"
    " AND f.whole AND j.created_at < f.removed_at AND j.state NOT IN ('pending', 'processing')"
    " RETURNING NULL AS doc_id, NULL::float8 AS left_s",
    "DELETE FROM loom.knowledge_datasets k USING "
    + _FLOORS
    + " WHERE k.org = $1 AND k.namespace = $2 AND k.source_uri = f.source_uri"
    " AND k.doc_version < f.vfloor RETURNING NULL AS doc_id, NULL::float8 AS left_s",
)


async def delete_pg_knowledge_by_uris(
    org: str,
    namespace: str,
    uris: Sequence[str],
    *,
    doc_ids: Sequence[str],
    floors: Sequence[int],
    floor_versions: Sequence[int],
    whole: Sequence[bool],
    removed_at: Sequence[datetime | None],
) -> set[str]:
    """Below each address's floor (`floors`, `floor_versions`, `whole` and `removed_at`
    aligned with `uris`), in one transaction under the namespace's document lock: deleted
    heads (never a live one), deliveries, finished jobs created before the removal (whole
    purges only) and dataset catalog rows; every removed `doc_id` and each of `doc_ids`
    kept as deletion evidence, a live head's aside, so no write built from a purged
    revision commits. A head the lock finds that the floors did not account for
    (`locked_floors`) keeps its revision and what is newer. Then the wait for the removed
    deliveries' publishers. Answers the addresses of a whole purge such a head ended: a
    write since step 0, maybe not yet in ClickHouse. A deadlock with a concurrent erasure
    runs the transaction again, three times in all."""
    import asyncpg

    if not uris:
        return set()
    flags = list(whole)
    for attempt in range(3):
        try:
            leases, kept = await _purge_by_uris(
                org,
                namespace,
                list(uris),
                list(doc_ids),
                (list(floors), list(floor_versions), flags),
                [as_aware_utc(t) for t in removed_at],
            )
            break
        except asyncpg.exceptions.DeadlockDetectedError:
            if attempt == 2:
                raise
    await pg.wait_out(leases)
    return {u for u, was, now in zip(uris, flags, kept, strict=True) if was and not now}


def locked_floors(
    uris: Sequence[str],
    floors: tuple[list[int], list[int], list[bool]],
    heads: Sequence[Mapping[str, Any]],
) -> tuple[list[int], list[int], list[bool]]:
    """The floors as the heads locked now leave them. A live head keeps its revision and
    its version's dataset rows (a restore or a write since step 0); a deleted head at or
    above the floor was written since and keeps its own; a head where step 0 found none
    (`WHOLE`) keeps everything. Each ends a whole purge of its address."""
    revs, vers, whole = list(floors[0]), list(floors[1]), list(floors[2])
    at = {u: i for i, u in enumerate(uris)}
    for h in heads:
        i, rev = at[str(h["source_uri"])], int(h["revision"])
        if revs[i] == WHOLE:
            revs[i] = vers[i] = 0
        elif not h["deleted"] or rev >= revs[i]:
            revs[i], vers[i] = min(revs[i], rev), min(vers[i], int(h["version"]))
        else:
            continue
        whole[i] = False
    return revs, vers, whole


async def _purge_by_uris(
    org: str,
    namespace: str,
    uris: list[str],
    doc_ids: list[str],
    floors: tuple[list[int], list[int], list[bool]],
    removed_at: list[datetime | None],
) -> tuple[list[float], list[bool]]:
    """The purge's transaction: the leases of the deliveries it removed, and each
    address's `whole` as the locked heads left it."""
    async with pg.dedicated(session_class="long") as conn, conn.transaction():
        await conn.execute(
            f"SET LOCAL idle_in_transaction_session_timeout = {pg.idle_across_ch_read_ms()}"
        )
        await conn.execute(f"SELECT pg_advisory_xact_lock({pg.KNOWLEDGE_LOCK_KEY})", org, namespace)
        heads = await conn.fetch(
            "SELECT source_uri, revision, version, deleted, row->>'doc_id' AS doc_id "
            "FROM loom.knowledge_heads "
            "WHERE org = $1 AND namespace = $2 AND source_uri = ANY($3::text[]) "
            f"{_KEY_ORDER} FOR UPDATE",
            org,
            namespace,
            uris,
        )
        revs, vers, whole = locked_floors(uris, floors, heads)
        args = (org, namespace, uris, revs, vers, whole, removed_at)
        removed = [r for sql in _PURGE_STEPS for r in await conn.fetch(sql, *args)]
        left = [float(r["left_s"]) for r in removed if r["left_s"] is not None]
        live = {r["doc_id"] for r in heads if not r["deleted"]}
        fenced = sorted({*doc_ids, *(r["doc_id"] for r in removed if r["doc_id"])} - live)
        if fenced:
            await conn.execute(
                "INSERT INTO loom.erased_documents AS e (org, namespace, doc_id, quiet_at) "
                "SELECT $1, $2, id, now() + make_interval(secs => $3) "
                "FROM unnest($4::text[]) AS g(id) "
                "ON CONFLICT (org, namespace, doc_id) DO UPDATE SET erased_at = now(), "
                "quiet_at = GREATEST(e.quiet_at, EXCLUDED.quiet_at)",
                org,
                namespace,
                max(left) + pg.insert_bound_s() if left else 0.0,
                fenced,
            )
    return left, whole


_RESIDUE_FLOORS = (
    "unnest($3::text[], $4::bigint[], $5::bool[], $6::timestamptz[])"
    " AS f(source_uri, floor, whole, removed_at)"
)
_RESIDUE = (
    "SELECT h.source_uri, 'pg:loom.knowledge_heads' AS tbl, count(*) AS n"
    f" FROM loom.knowledge_heads h JOIN {_RESIDUE_FLOORS} ON h.source_uri = f.source_uri"
    " WHERE h.org = $1 AND h.namespace = $2 AND h.deleted AND h.revision < f.floor"
    " GROUP BY h.source_uri"
    " UNION ALL SELECT d.source_uri, 'pg:loom.knowledge_deliveries', count(*)"
    f" FROM loom.knowledge_deliveries d JOIN {_RESIDUE_FLOORS} ON d.source_uri = f.source_uri"
    " WHERE d.org = $1 AND d.namespace = $2"
    " AND COALESCE((d.row->>'revision')::bigint, 0) < f.floor GROUP BY d.source_uri"
    " UNION ALL SELECT j.source_uri, 'pg:loom.knowledge_jobs', count(*)"
    f" FROM loom.knowledge_jobs j JOIN {_RESIDUE_FLOORS} ON j.source_uri = f.source_uri"
    " WHERE j.org = $1 AND j.namespace = $2 AND f.whole AND j.created_at < f.removed_at"
    " GROUP BY j.source_uri"
)


async def purge_residue(
    org: str,
    namespace: str,
    uris: Sequence[str],
    floors: Sequence[int],
    whole: Sequence[bool],
    removed_at: Sequence[datetime | None],
) -> list[tuple[str, str, int]]:
    """What a purge by `delete_pg_knowledge_by_uris` leaves of these addresses: deleted
    heads and deliveries below each floor, and every job of a whole purge created before
    the removal, open ones included. (source_uri, table, rows) for each table with a row
    left."""
    if not uris:
        return []
    rows = await pg.fetch(
        _RESIDUE,
        org,
        namespace,
        list(uris),
        [int(f) for f in floors],
        list(whole),
        [as_aware_utc(t) for t in removed_at],
    )
    return [(str(r["source_uri"]), str(r["tbl"]), int(r["n"])) for r in rows]
