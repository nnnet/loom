"""`loom authority migrate`'s pre-copy and its abort: the preconditions, the scope
fingerprint, the copy of a deployment's memory from ClickHouse into Postgres, and the
`--abort` that undoes the copy (docs/architecture/authority-migration.md).

A scope, one `(org, namespace)`, is the copy unit of the memory heads and revisions, the
document heads and the dataset catalog. Copying it deletes its Postgres rows and inserts
them again from ClickHouse, in one Postgres transaction. An org is the unit of the refusals,
which are keyed by org and only ever added: only the org's deletion removes one, and it
removes the org from the copy too (`authority_copy.forget_org`). A pass copies only the
units whose ClickHouse fingerprint changed since their last copy. The fingerprint recorded
for a unit is the one computed before its copy read, so a write landing between them shows
on the next pass."""

from __future__ import annotations

import asyncio
import hashlib
import json
import logging
import math
import re
import time
from collections import Counter
from collections.abc import AsyncIterator, Awaitable, Callable, Iterator, Mapping, Sequence, Set
from contextlib import asynccontextmanager, contextmanager
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from typing import Any
from uuid import UUID, uuid4

from clickhouse_connect.driver.exceptions import DatabaseError

from server.core import authority_copy, cell_ch, ch_names, ch_params, pg, usage_counters
from server.core.cell_ch import WHOLE_SETTINGS
from server.core.ch import as_analyst, current_query_tag, set_query_tag, statement_timeout
from server.core.ch_errors import error_line
from server.core.errors import (
    BackendTimeoutError,
    BackendUnavailableError,
    OverloadedError,
    ValidationError,
)
from server.erasure.app.ledger_reads import LEDGER_CLOCK_MARGIN_S
from server.erasure.domain.scopes import may_cover
from server.knowledge.store import datasets, pg_datasets, pg_documents
from server.knowledge.store.documents import DOCUMENT_COLUMNS
from server.memory.store import pg_memory, refusals
from server.memory.store.rows import MEMORY_PERSISTED_COLS, parse_memory_value
from server.settings import settings

log = logging.getLogger(__name__)

# The ClickHouse tables whose content must never expire: a TTL there would delete
# ClickHouse's rows alone once Postgres holds them.
CONTENT_TABLES = ("memory", "memory_versions", "documents")


@dataclass(frozen=True)
class Fingerprinted:
    """How the pre-copy fingerprints a ClickHouse table: the columns that identify a row
    within its unit (counted with `uniqExact`; none for a table whose duplicates fold into
    one Postgres row), and the small columns its hash covers, no content bytes. `org_unit`:
    the unit is an org, recorded with namespace ''."""

    key: str
    hashed: str
    final: bool = True
    org_unit: bool = False


# A redaction's rewrite sets `redacted_at` and changes `value_len`.
_IDENTITY = "agent, user_id, session_id, memory_key"
_SMALL = (
    "memory_id, version, content_sha256, tombstoned_at, redacted_at, redaction_reason, "
    "status, expires_at, updated_at, pinned, memory_type, actor, source_class, value_len"
)
# Every column of a refusal: duplicates of one Postgres key count apart.
REFUSAL_COLUMNS = (
    "org",
    "namespace",
    "agent",
    "user_id",
    "session_id",
    "scope_kind",
    "scope_value",
    "actor",
    "source_class",
    "kind",
    "units",
    "digest",
    "created_at",
)
# The fingerprint's form, which prefixes each recorded one: a partition holding one in
# another form is read again even when its part set did not change.
FORM = "f1"
FINGERPRINTED: Mapping[str, Fingerprinted] = {
    "memory": Fingerprinted(_IDENTITY, f"{_IDENTITY}, {_SMALL}"),
    "memory_versions": Fingerprinted(f"{_IDENTITY}, version", f"{_IDENTITY}, {_SMALL}"),
    # An erasure stamps `superseded_at` and `blob_erased_at` in place.
    "documents": Fingerprinted(
        "source_uri",
        "source_uri, version, revision, doc_id, content_sha256, superseded_at, "
        "blob_erased_at, user_id, agent, session_id, actor, source_class, ingestion_id",
    ),
    "datasets": Fingerprinted(
        "source_uri, dataset_id, doc_version",
        "source_uri, dataset_id, doc_version, version, snapshot_id, user_id",
    ),
    "memory_refusals": Fingerprinted("", ", ".join(REFUSAL_COLUMNS), final=False, org_unit=True),
}
# The tables a scope's copy reads, and those of an org's.
SCOPE_SOURCES = tuple(t for t, f in FINGERPRINTED.items() if not f.org_unit)
ORG_SOURCES = tuple(t for t, f in FINGERPRINTED.items() if f.org_unit)
# The tables whose mutations the copy waits for: an erasure rewrites these, and the chunks
# say which deleted document heads it reached.
WATCHED = (*FINGERPRINTED, "chunks")

# Rows per ClickHouse page and Postgres batch, which bounds the mover's memory.
# not a setting: a bound on one command-line run, not on serving
PAGE_ROWS = 1000
# A page of documents also stops at this many bytes of text: one holds up to tens of MB.
# not a setting: a bound on one command-line run, not on serving
PAGE_BYTES = 64 * 2**20
# A scope, or an org's refusals, failing verification this many times in a row stops the
# run.
VERIFY_TRIES = 3
# Between tries of a torn read or a short refusal read: a replica's fetch of a part (a
# revision's, or a refusal's).
# not a setting: a pause of one command-line run, not of serving
TORN_WAIT_S = 30.0
HEADROOM = 1.3  # the sizing estimate's margin over the bytes ClickHouse reports

# A migrated revision's commit record: it was not committed through Postgres.
MIGRATED_AUDIT = {"migrated": True}


class Refused(Exception):
    """A precondition does not hold: the mover writes nothing more and says why."""


Scope = tuple[str, str]


# ---- preconditions ----------------------------------------------------------------------


async def ch_record(ch: Any, *, migrating: bool = False) -> dict[str, Any]:
    """ClickHouse's recorded authority, which must be `clickhouse` for a pre-copy and its
    status, and may be `migrating` too with `migrating` (`--abort`, which undoes the freeze)."""
    from server.core import pg_profile

    ch_authority = await pg_profile.ch_record_if_migrated(ch, warn=False)
    if ch_authority is None:
        raise Refused(
            "this ClickHouse records no authority: boot the deployment once with "
            "LOOM_BOOT_MIGRATE on before moving it"
        )
    if ch_authority["authority"] == "migrating" and not migrating:
        raise Refused(
            "ClickHouse records `migrating`: the switch has begun; finish it with "
            "`loom authority migrate --apply`, or undo it with `--abort`"
        )
    if ch_authority["authority"] not in ("clickhouse", "migrating"):
        raise Refused(f"this deployment's memory authority is already {ch_authority['authority']}")
    return ch_authority


def check_postgres_settings() -> None:
    """What every mover command needs: the ClickHouse authority's settings, and the Postgres
    it moves to."""
    if pg.enabled():
        raise Refused("run the mover with the deployment's LOOM_STORAGE_AUTHORITY=clickhouse")
    if not settings.pg_dsn:
        raise Refused("LOOM_PG_DSN must name the Postgres that will hold the memory")


def check_settings() -> None:
    """What a pass needs too: bounded reads, and no ClickHouse TTL."""
    check_postgres_settings()
    if not 0 < settings.ch_timeout_read_s < math.inf:
        raise Refused(
            "LOOM_CH_TIMEOUT_READ_S must bound ClickHouse reads: it bounds how long a copy "
            "that stopped holds the org lock removals from the copy wait on"
        )
    if (
        settings.retention_memory_days
        or settings.retention_memory_embeddings_days
        or settings.retention_documents_days
    ):
        raise Refused(
            "LOOM_RETENTION_MEMORY_DAYS, LOOM_RETENTION_MEMORY_EMBEDDINGS_DAYS and "
            "LOOM_RETENTION_DOCUMENTS_DAYS are ClickHouse TTLs, which the Postgres "
            "authority refuses: unset them first"
        )


async def check_no_ttl(ch: Any) -> None:
    rows = await ch.query_all(
        "SELECT name, create_table_query FROM system.tables "
        "WHERE database = currentDatabase() AND name IN {names:Array(String)} "
        f"SETTINGS {WHOLE_SETTINGS}",
        params={"names": list(CONTENT_TABLES)},
    )
    held = [r["name"] for r in rows if deleting_ttl(str(r["create_table_query"]))]
    if held:
        raise Refused(f"these tables carry a TTL, which would delete memory: {', '.join(held)}")


def deleting_ttl(create_table_query: str) -> bool:
    """Whether a table's TTLs delete or rewrite content: a column TTL (in the column list,
    before ENGINE), which clears its values in place, or a table TTL element that does
    not only move parts (`TO VOLUME`, `TO DISK`, as tiering sets) or recompress them.
    Read with quoted text removed, so a name or a literal cannot pass for a clause."""
    columns, _engine, clauses = _unquoted(create_table_query).partition(" ENGINE = ")
    if " TTL " in columns:
        return True
    if " TTL " not in clauses:
        return False
    ttl = clauses.partition(" TTL ")[2].partition(" SETTINGS ")[0]
    return any(
        not re.search(r" (TO (VOLUME|DISK) '|RECOMPRESS )", element)
        for element in _top_level_items(ttl)
    )


def _unquoted(text: str) -> str:
    """`text` without its quoted strings and quoted names (a comment, a default)."""
    return re.sub(r"'(?:[^'\\]|\\.)*'|`(?:[^`\\]|\\.)*`", "''", text)


def _top_level_items(text: str) -> list[str]:
    """`text`, with its quoted strings removed, split at the commas outside parentheses."""
    items, depth, start = [], 0, 0
    for i, c in enumerate(text):
        if c == "(":
            depth += 1
        elif c == ")":
            depth -= 1
        elif c == "," and depth == 0:
            items.append(text[start:i])
            start = i + 1
    items.append(text[start:])
    return items


# What lets a user change a user, its own host list included, or run as another user.
_CHANGES_USERS = (
    "ALL",
    "ACCESS MANAGEMENT",
    "ROLE ADMIN",
    "ALTER USER",
    "CREATE USER",
    "DROP USER",
    "IMPERSONATE",
)
# The storages whose users ALTER USER changes: an LDAP or a read-only one it cannot.
_LOCKABLE = ("local_directory", "replicated")
# Each server's view of a user, one row a server: whether it has the user and where it
# stores it; whether it may write memory (INSERT, or ALL, on Loom's database `d` or every
# database, held directly, and no partial revoke of either there) and change users; its
# roles.
_FENCEABLE = (
    "SELECT hostName() AS h, count() AS users, any(storage) AS storage "
    "FROM system.users WHERE name = {u:String}",
    "SELECT hostName() AS h, countIf(NOT is_partial_revoke AND table IS NULL "
    "AND access_type IN ('INSERT', 'ALL') AND (database IS NULL OR database = {d:String})) "
    "AS writes, countIf(is_partial_revoke AND access_type IN ('INSERT', 'ALL') "
    "AND (database IS NULL OR database = {d:String})) AS revoked, "
    f"countIf(NOT is_partial_revoke AND database IS NULL AND access_type IN {_CHANGES_USERS!r}) "
    "AS changes FROM system.grants WHERE user_name = {u:String}",
    "SELECT hostName() AS h, count() AS roles FROM system.role_grants WHERE user_name = {u:String}",
)


async def _every_server(ch: Any, cluster: str, sql: str, params: dict[str, str]) -> list[Any]:
    """`sql`'s rows from every server of `cluster` (`replica_cluster`), else from the
    connected server."""
    if cluster:
        return list(
            await ch.query_all(
                f"SELECT * FROM clusterAllReplicas({{c:String}}, view({sql})) "
                + cell_ch.CLUSTER_SQL,
                {**params, "c": cluster},
            )
        )
    return list(await ch.query_all(f"{sql} SETTINGS {WHOLE_SETTINGS}", params))


def _one_host_name_each(cluster: str, names: list[str]) -> None:
    """Refuse two servers that answer under one host name. A check that folded them would
    pass a server it never read, and the fence cannot record one host list for both."""
    if len(set(names)) == len(names):
        return
    shown = ", ".join(sorted(names))
    raise Refused(
        f"two servers of cluster {cluster} answer under one host name ({shown}):"
        " give each server its own"
    )


async def check_fenceable(ch: Any, loom_user: str) -> None:
    """Loom's ClickHouse user can be locked (`ALTER USER … HOST NONE`) on every server: a
    user ALTER USER can change, which may write memory and holds no privilege that changes a
    user and no role, which could carry one, so nothing it runs gives it its hosts back; not
    the mover's own user; and not the one the cluster the mover reads every replica through
    logs in as. A `Shared` database whose servers no configured cluster lists is refused:
    the mover could check the user on the connected server alone. A configured cluster that
    lists one server is that server."""
    with _answered(f"what {loom_user} may do"):
        mover = await ch.query_one(f"SELECT currentUser() AS u SETTINGS {WHOLE_SETTINGS}")
        if mover["u"] == loom_user:
            raise Refused(
                f"the mover runs as {loom_user}, the user it locks: give it a ClickHouse user "
                "of its own"
            )
        cluster = await replica_cluster(ch)
        if not cluster and await _shared(ch) and not await _one_server(ch):
            raise Refused(
                "a `Shared` database whose servers no configured cluster lists lets the mover "
                f"check {loom_user} on the connected server alone: set LOOM_CH_CLUSTER to the "
                "cluster that lists them, so it reads every replica"
            )
        if cluster:
            await _check_mover_grants(ch, [_REMOTE_GRANT], "--precopy")
        await _check_cluster_login(ch, cluster, loom_user)
        params = {"u": loom_user, "d": ch_names.database()}
        servers: dict[str, dict[str, Any]] = {}
        for sql in _FENCEABLE:
            rows = await _every_server(ch, cluster, sql, params)
            # Each of the three reads, before they fold onto one row per host: two servers
            # under one name would hide whichever row landed second.
            _one_host_name_each(cluster, [str(r["h"]) for r in rows])
            for r in rows:
                servers.setdefault(str(r["h"]), {}).update(r)
    for host, row in sorted(servers.items()):
        on = f" on {host}"
        if not int(row["users"]):
            raise Refused(f"ClickHouse has no user {loom_user}{on}")
        if row["storage"] not in _LOCKABLE:
            raise Refused(
                f"{loom_user} is stored in {row['storage']}{on}, where ALTER USER cannot "
                "lock it: create it with SQL"
            )
        if int(row["roles"]):
            raise Refused(
                f"{loom_user} holds roles{on}, which could give it the right to change users"
            )
        if not int(row["writes"]) or int(row["revoked"]):
            raise Refused(
                f"{loom_user} may not insert into {ch_names.database()}{on}: name the user "
                "the deployment writes memory as"
            )
        if int(row["changes"]):
            raise Refused(
                f"{loom_user} can change users{on}, so it could give itself its hosts back"
            )


async def _one_server(ch: Any) -> bool:
    """Whether the configured cluster lists one server, which is then every replica."""
    topology = await cell_ch.read_topology(ch, tag=current_query_tag())
    return len(topology.entries) == 1


async def _shared(ch: Any) -> bool:
    row = await ch.query_one(
        "SELECT engine FROM system.databases WHERE name = currentDatabase() "
        f"SETTINGS {WHOLE_SETTINGS}"
    )
    return bool(row) and row["engine"] == "Shared"


async def _check_cluster_login(ch: Any, cluster: str, loom_user: str) -> None:
    """Refuse a cluster whose servers log in to each other as `loom_user`: once the fence
    locks it, the reads of every replica that check and undo the lock fail."""
    if not cluster:
        return
    row = await ch.query_one(
        "SELECT count() AS n FROM system.clusters WHERE cluster = {c:String} "
        f"AND user = {{u:String}} SETTINGS {WHOLE_SETTINGS}",
        params={"c": cluster, "u": loom_user},
    )
    if row and int(row["n"]):
        raise Refused(
            f"the cluster {cluster} logs in to its servers as {loom_user}, the user the fence "
            "locks, so no read of every replica could undo it: give the cluster an "
            "interserver secret or a user of its own"
        )


async def check_next_user(ch: Any, loom_user: str, next_user: str, password: str) -> None:
    """The ClickHouse user the deployment starts on after the switch: SQL-managed, neither
    the user `--apply` fences nor the mover's own, and it connects and can write memory."""
    mover = await ch.query_one(f"SELECT currentUser() AS u SETTINGS {WHOLE_SETTINGS}")
    if next_user in (loom_user, mover["u"]):
        raise Refused(
            f"the next user, {next_user}, must be a user of its own: --apply fences "
            f"{loom_user} and the mover runs as {mover['u']}"
        )
    user = await ch.query_one(
        f"SELECT storage FROM system.users WHERE name = {{u:String}} SETTINGS {WHOLE_SETTINGS}",
        params={"u": next_user},
    )
    if user is None:
        raise Refused(f"ClickHouse has no user {next_user}")
    if user["storage"] == "users_xml":
        raise Refused(
            f"{next_user} is defined in XML: create it as an SQL user (CREATE USER) and give it "
            "Loom's grants (`loom ch-setup --print-sql` with LOOM_CH_USER set to it prints them)"
        )
    try:
        with as_analyst(next_user, password, {}):
            # Its one result column has no name, so it is read as text.
            granted = (await ch.raw_bytes("CHECK GRANT INSERT ON loom.memory")).strip()
    except Exception as e:  # noqa: BLE001 — any failure is the refusal, named
        raise Refused(f"cannot connect as {next_user}: {e}") from None
    if granted != b"1":
        raise Refused(f"{next_user} lacks INSERT on loom.memory")


# The ClickHouse migration whose marker an erasure, a redaction and an org's deletion read
# to reach the copy.
COPY_MIGRATION = 162


async def check_live_builds(ch: Any) -> None:
    """Every live process sharing this ClickHouse runs a build that reaches the copy from
    its erasures, redactions and org deletions: one before the marker's migration leaves
    erased content, or a deleted org, in the copy (docs/architecture/rolling-upgrades.md,
    rule 140)."""
    from server.core import instances

    live = await instances.read_live(ch, all_deployments=True)
    old = sorted(
        str(r["label"] or r["instance_id"])
        for r in live
        if int(r["schema_version"] or 0) < COPY_MIGRATION
    )
    if old:
        raise Refused(
            f"these live processes run a build before migration {COPY_MIGRATION}, whose "
            f"erasures, redactions and org deletions do not reach the copy: {', '.join(old)}; "
            "roll this build out first"
        )


# What a source table's uncompressed ClickHouse byte, once merged, grows to in Postgres,
# with its indexes and TOAST. Measured on random words at 1.47 to 1.60 for memory
# (`memory_current` keeps a fifth of each page free), 1.26 to 1.31 for documents from a
# sentence to several kilobytes, 4.0 for catalog rows (a jsonb row repeats each of its 30
# column names, which ClickHouse stores once per part) and 5.8 to 7.8 for refusals (a
# seven-column primary key, two more indexes over its columns, and the 'unmarked' hint
# beside each long literal a build before the mark wrote alone), the higher figures with
# other orgs' rows already in both stores, by
# `test_postgres_grows_by_at_most_the_estimates_factor`. Each factor is a fifth or more
# above its highest measure, room for text Postgres cannot store, which a memory or document
# row keeps in base64, a third larger than the text alone.
GROWTH = {
    "memory": 2.0,
    "memory_versions": 2.0,
    "documents": 1.75,
    "datasets": 5.5,
    "memory_refusals": 9.5,
}


async def check_capacity(ch: Any, capacity_gb: float) -> int:
    """The bytes Postgres will hold, estimated from ClickHouse's uncompressed bytes of each
    copied table grown as Postgres stores it (`GROWTH`), refused past the operator's
    capacity with headroom."""
    rows = await ch.query_all(
        "SELECT table, sum(data_uncompressed_bytes) AS b FROM system.parts "
        "WHERE database = currentDatabase() AND active AND table IN {t:Array(String)} "
        f"GROUP BY table SETTINGS {WHOLE_SETTINGS}",
        params={"t": list(FINGERPRINTED)},
    )
    estimate = int(sum(int(r["b"]) * GROWTH[r["table"]] for r in rows))
    if estimate * HEADROOM > capacity_gb * 1e9:
        raise Refused(
            f"the estimate, {estimate / 1e9:.1f} GB, with {HEADROOM - 1:.0%} headroom exceeds "
            f"--pg-capacity-gb {capacity_gb:g}: one Postgres primary cannot hold this deployment"
        )
    return estimate


_HELD = "SELECT authority, deployment_id FROM loom.authority"


# The tables a pass fills: a copy can hold revisions whose head it left out, and documents
# or refusals with no memory at all.
_COPIED = tuple(
    t
    for t, c in authority_copy.TABLE_CLASSES.items()
    if c in ("copied, scope unit", "copied, org unit")
)


async def _holds_copied(fetchval: Callable[..., Awaitable[Any]]) -> bool:
    """Whether Postgres holds a row of a table a pass fills. Read before the Postgres
    migrations run, so only the tables its schema has yet."""
    for table in _COPIED:
        if await fetchval("SELECT to_regclass($1) IS NOT NULL", f"loom.{table}") and (
            await fetchval(f"SELECT 1 FROM loom.{table} LIMIT 1")
        ):
            return True
    return False


async def _check_binding(
    held: Mapping[str, Any] | None, deployment: str, fetchval: Callable[..., Awaitable[Any]]
) -> None:
    """Refuse a Postgres bound to anything but this mover's copy of `deployment`, and one
    holding copied rows with no record."""
    if held is None:
        if await _holds_copied(fetchval):
            raise Refused(
                "this Postgres holds copied rows and records no authority: name an empty one"
            )
        return
    if held["authority"] != "migrating" or held["deployment_id"] != deployment:
        raise Refused(
            f"this Postgres records {held['authority']} for deployment {held['deployment_id']}, "
            f"not this mover's copy of {deployment}"
        )


def _check_copy(held: str | None, marked: authority_copy.Marker | None) -> None:
    """Refuse a Postgres that is not the copy ClickHouse marks: erasures, redactions and org
    deletions reach only that one."""
    if marked is not None and held != marked.copy_id:
        raise Refused(
            f"ClickHouse marks the pre-copy {marked.copy_id}, and this Postgres holds "
            f"{held or 'none'}: point LOOM_PG_DSN at the Postgres that holds it, or, if that "
            f"Postgres is gone, delete its row of {ch_names.qualify(authority_copy.MARKER)} by "
            "its copy_id"
        )


def _check_aborting(held: Mapping[str, Any] | None, copy_id: str | None) -> None:
    """Refuse a Postgres whose `--abort` has not finished: it records `aborting`, and the
    abort's run again finishes it."""
    if held is not None and held["authority"] == authority_copy.ABORTING:
        raise Refused(
            f"an `--abort` of the pre-copy {copy_id} on this Postgres has not finished; run "
            "`loom authority migrate --abort` again"
        )


async def _check_unmarked(held: str | None, marked: authority_copy.Marker | None) -> None:
    """Refuse a Postgres holding a copy with copied rows that ClickHouse marks no more: an
    erasure, a redaction or an org's deletion since the marker went did not reach it. A copy
    with no rows yet is the one a pass bound before it could mark it."""
    if marked is None and held is not None and await _holds_copied(pg.fetchval):
        raise Refused(
            f"this Postgres holds the pre-copy {held} with copied rows, and ClickHouse marks no "
            "pre-copy: erasures, redactions and org deletions since the marker went did not "
            "reach it; run `loom authority migrate --abort` on it, then `--precopy`"
        )


async def bind_postgres(
    ch_authority: Mapping[str, Any], marked: authority_copy.Marker | None
) -> authority_copy.Marker:
    """Bind this Postgres to the deployment and return the copy it holds: absent and empty,
    it records `migrating` with the deployment's id and draws a copy id; holding a record,
    that record must be this mover's own, and its copy the one ClickHouse marks (`marked`).
    A record, copied rows or a copy already there is checked before the Postgres migrations
    run, so a wrong LOOM_PG_DSN changes nothing. The caller holds `pass_lock`: two first
    passes would both find no record to lock."""
    from server.core.schema import pg_migrate

    deployment = str(ch_authority["deployment_id"])
    if marked is not None and marked.deployment_id != deployment:
        raise Refused(f"ClickHouse marks a pre-copy of deployment {marked.deployment_id}")
    record = None
    async with pg.connection() as conn:
        held_copy = await authority_copy.copy_id(conn)
    if await pg.fetchval("SELECT to_regclass('loom.authority') IS NOT NULL"):
        record = await pg.fetchrow(_HELD)
        _check_aborting(record, held_copy)
        await _check_binding(record, deployment, pg.fetchval)
    _check_copy(held_copy, marked)
    await _check_unmarked(held_copy, marked)
    # On a short place: the pass lock holds the process's long one.
    await pg_migrate.migrate(connect=pg.dedicated)
    async with pg.transaction() as conn:
        held = await conn.fetchrow(_HELD + " FOR UPDATE")
        copy_id = await authority_copy.copy_id(conn)
        _check_aborting(held, copy_id)
        await _check_binding(held, deployment, conn.fetchval)
        _check_copy(copy_id, marked)
        if held is None:
            await conn.execute(
                "INSERT INTO loom.authority (authority, epoch, deployment_id) "
                "VALUES ('migrating', $1, $2)",
                int(ch_authority["epoch"]),
                deployment,
            )
        if copy_id is None:
            copy_id = str(uuid4())
            await conn.execute(
                "INSERT INTO loom.authority_mover_copy (copy_id) VALUES ($1)", copy_id
            )
    return authority_copy.Marker(deployment, copy_id)


# ---- reading ClickHouse ------------------------------------------------------------------


class ServerPin:
    """The ClickHouse server a pass reads from. Each read names its server
    (`hostName()`), and a pass whose reads land on two servers refuses: a fingerprint
    read on one replica and a copy read on another that lags it would record a write the
    copy never read."""

    def __init__(self) -> None:
        self.host: str | None = None

    def check(self, host: Any) -> None:
        host = str(host)
        if self.host is None:
            self.host = host
        elif host != self.host:
            raise Refused(
                f"the mover's reads reached two ClickHouse servers ({self.host}, {host}): "
                "point LOOM_CH_HOST at one server of the cluster"
            )


# The keyset columns' parameter types, for `_after`.
_KEY_TYPES = {
    "agent": "String",
    "user_id": "String",
    "session_id": "String",
    "memory_key": "String",
    "version": "UInt64",
    "source_uri": "String",
    "dataset_id": "String",
    "doc_version": "UInt64",
    "scope_kind": "String",
    "scope_value": "String",
    "kind": "String",
    "units": "UInt32",
    # Padded by ClickHouse as the column is, so a shorter hash compares as stored.
    "digest": "FixedString(64)",
}
# Each copied table's sort key within a scope.
HEAD_ORDER = ("agent", "user_id", "session_id", "memory_key")
REVISION_ORDER = (*HEAD_ORDER, "version")
# A pass's reads: its thread cap; on a replicated table, the inserts written with a
# quorum (on SharedMergeTree, every committed insert); and FINAL folding a key's rows
# across partitions, as a delete and a later write of the key put its heads in two
# months. The server pin keeps every read of a pass on one server.
_READ_SETTINGS = (
    "max_threads = {threads:UInt32}, select_sequential_consistency = 1, "
    f"do_not_merge_across_partitions_select_final = 0, {WHOLE_SETTINGS}"
)


# Each row a pass read selects, 0 on the row naming the server when there is none (`_read`);
# not a constant ClickHouse could carry through the outer join.
_MOVER_ROW = "materialize(1) AS mover_row"


async def _read(
    ch: Any,
    pin: ServerPin,
    sql: str,
    order: str,
    params: Mapping[str, Any],
    settings: str = _READ_SETTINGS,
) -> list[dict[str, Any]]:
    """The rows of `sql`, a read selecting `_MOVER_ROW`, in `order`, on the pass's server.
    Joined to a row naming the server, the read answers that row alone when `sql` finds none
    (`mover_row` 0), so an empty answer names its server too: a lagging replica lacking a
    unit's rows answers that way. The join holds the server's row in memory, not the page,
    and is `ALL` whatever the session's `join_default_strictness` (`ANY` would keep one row
    of the page)."""
    answer = await ch.query_all(
        f"SELECT * FROM ({sql}) AS mover_read ALL RIGHT JOIN "
        "(SELECT hostName() AS mover_host) AS mover_server ON true "
        f"ORDER BY {order} SETTINGS {settings}",
        params=params,
    )
    pin.check(answer[0]["mover_host"])
    return [r for r in answer if r["mover_row"]]


async def _pages(
    ch: Any,
    table: str,
    scope: Scope,
    order: tuple[str, ...],
    threads: int,
    pin: ServerPin,
    *,
    select: str = "*",
    size: str = "",
) -> AsyncIterator[list[dict[str, Any]]]:
    """A scope's rows of `table` FINAL in `order`, a unique key of the table, a page at a
    time, keyset-paginated on it. With `size`, an expression of a row's bytes, a page also
    stops at `PAGE_BYTES`: the keys and sizes are read first, then the rows up to the last
    key that fits (at least one), unless rows land in that range between the two reads. A
    probe reads at most twice the rows the last one fitted, and one more, so a scope of
    large rows does not size `PAGE_ROWS` of them for each page. Under `FINAL` a length reads
    the text itself, not its size stream, so a probe reads the text it sizes: it bounds the
    mover's memory, not its reads."""
    params: dict[str, Any] = {
        "org": scope[0],
        "ns": scope[1],
        "limit": PAGE_ROWS,
        "probe": PAGE_ROWS,
        "threads": threads,
    }
    columns = ", ".join(order)
    where = f"FROM loom.{table} FINAL WHERE org = {{org:String}} AND namespace = {{ns:String}}"
    after = ""
    while True:
        upto = ""
        if size:
            sizes = await _read(
                ch,
                pin,
                f"SELECT {columns}, {size} AS mover_bytes, {_MOVER_ROW} "
                f"{where}{after} ORDER BY {columns} LIMIT {{probe:UInt32}}",
                columns,
                params,
            )
            if not sizes:
                return
            probed, fit = len(sizes) == params["probe"], _fitting(sizes)
            last = sizes[fit - 1]
            params["probe"] = min(PAGE_ROWS, 2 * fit + 1)
            for i, k in enumerate(order):
                params[f"u{i}"] = last[k]
            upto = f" AND {_bound(order, 'u', '<=')}"
        page = await _read(
            ch,
            pin,
            f"SELECT {select}, {_MOVER_ROW} {where}{after}{upto} "
            f"ORDER BY {columns} LIMIT {{limit:UInt32}}",
            columns,
            params,
        )
        if page:
            yield page
        if size:
            # The rows up to the probed key are read (or were deleted since the probe): the
            # next page starts after it. A full page means rows landed before the probed key
            # since the probe, so the read goes on after the page; such a page is bounded by
            # `PAGE_ROWS` alone.
            if not probed and last is sizes[-1] and len(page) < PAGE_ROWS:
                return
            for i, k in enumerate(order):
                params[f"k{i}"] = page[-1][k] if len(page) == PAGE_ROWS else last[k]
        else:
            if len(page) < PAGE_ROWS:
                return
            for i, k in enumerate(order):
                params[f"k{i}"] = page[-1][k]
        after = f" AND {_after(order)}"


async def _scope_totals(ch: Any, scope: Scope, threads: int) -> dict[str, dict[str, Any]]:
    """The scope's usage totals by memory_id, read once: a read by the ids of each page
    of heads would read most of the namespace's totals for every page, as one page's ids
    spread over all of them. The totals may be read on another server than the pass's:
    no fingerprint or verification covers the counters."""
    totals = await ch.query_all(
        f"{usage_counters.SCOPE_TOTALS} "
        f"SETTINGS max_threads = {{threads:UInt32}}, {WHOLE_SETTINGS}",
        params={"org": scope[0], "ns": scope[1], "threads": threads},
    )
    return {str(t["memory_id"]): t for t in totals}


def _counted(page: list[dict[str, Any]], totals: Mapping[str, Any]) -> list[dict[str, Any]]:
    """A page of heads with their usage counters as a read serves them, raised to the
    usage totals (`usage_counters`): the usage fold does not write them to `loom.memory`."""
    return [{**r, **usage_counters.raised(r, totals.get(str(r["memory_id"])))} for r in page]


def _fitting(sizes: Sequence[Mapping[str, Any]]) -> int:
    """How many of `sizes` (each with `mover_bytes`) a running total keeps within
    `PAGE_BYTES`; one when the first alone exceeds it."""
    total = 0
    for i, r in enumerate(sizes):
        total += int(r["mover_bytes"])
        if total > PAGE_BYTES:
            return max(i, 1)
    return len(sizes)


def _after(order: tuple[str, ...]) -> str:
    """`order` past the last page's key `k0, k1, ...`, spelled as nested comparisons:
    ClickHouse's primary index narrows on these, and reads the whole scope for a tuple
    comparison."""
    return _bound(order, "k", ">")


def _bound(order: tuple[str, ...], prefix: str, op: str) -> str:
    """`order` compared with the key `<prefix>0, <prefix>1, ...` by `op` (`>` or `<=`),
    spelled as nested comparisons."""
    strict = op.rstrip("=")
    i = len(order) - 1
    pred = f"{order[i]} {op} {{{prefix}{i}:{_KEY_TYPES[order[i]]}}}"
    for i in range(len(order) - 2, -1, -1):
        k = f"{{{prefix}{i}:{_KEY_TYPES[order[i]]}}}"
        pred = f"({order[i]} {strict} {k} OR ({order[i]} = {k} AND {pred}))"
    return pred


# ---- the fingerprint --------------------------------------------------------------------


# A recorded fingerprint not yet verified: written with the copy, made the fingerprint
# once the copy verifies. Its partitions are read again and its scope counts as changed
# until then, so a copy cut short or failing verification is copied again.
PENDING = "pending:"


@dataclass
class Pass:
    """One table's fingerprint pass: the partitions it read again, each with its part
    set and every scope's fingerprint there, and the scopes that changed."""

    parts: dict[str, str] = field(default_factory=dict)
    scopes: dict[str, dict[Scope, str]] = field(default_factory=dict)
    changed: set[Scope] = field(default_factory=set)
    # Each scope's rows across every partition: counted now where recomputed, as
    # recorded where skipped.
    rows: dict[Scope, int] = field(default_factory=dict)
    # The scopes holding a mover row in each recomputed partition.
    held_by: dict[str, set[Scope]] = field(default_factory=dict)


def row_count(fingerprint: str) -> int:
    """The rows a fingerprint (`<form>:<count>:<keys>:<hash>`) counted."""
    return int(fingerprint.split(":")[1])


async def _part_sets(ch: Any, table: str, pin: ServerPin) -> dict[str, str]:
    """Each partition's active part set. A lightweight update writes its patch parts
    under a partition of their own, `patch-<hash>-<partition>`; they count in the data
    partition's set, whose own parts it does not rename."""
    rows = await _read(
        ch,
        pin,
        "SELECT replaceRegexpOne(partition_id, '^patch-[0-9a-f]+-', '') AS partition, "
        f"toString(cityHash64(arraySort(groupArray(name)))) AS parts, {_MOVER_ROW} "
        "FROM system.parts WHERE database = currentDatabase() AND table = {t:String} AND active "
        "GROUP BY partition",
        "partition",
        {"t": table},
        settings=WHOLE_SETTINGS,
    )
    return {str(r["partition"]): str(r["parts"]) for r in rows}


async def _partition_fingerprints(
    ch: Any, table: str, partition: str, threads: int, pin: ServerPin
) -> dict[Scope, str]:
    spec = FINGERPRINTED[table]
    # An org's unit groups by org alone; its scope's namespace is ''.
    unit = "org" if spec.org_unit else "org, namespace"
    rows = await _read(
        ch,
        pin,
        f"SELECT {unit}, count() AS n, "
        f"{f'uniqExact({spec.key})' if spec.key else '0'} AS u, "
        # Hashed as one tuple: cityHash64 of a NULL argument is NULL, which `sum` skips.
        f"toString(sum(cityHash64(tuple({spec.hashed})))) AS h, {_MOVER_ROW} "
        f"FROM loom.{table}{' FINAL' if spec.final else ''} WHERE _partition_id = {{p:String}} "
        f"GROUP BY {unit}",
        unit,
        {"p": partition, "threads": threads},
    )
    return {(r["org"], r.get("namespace", "")): f"{FORM}:{r['n']}:{r['u']}:{r['h']}" for r in rows}


async def fingerprint_pass(ch: Any, table: str, threads: int, pin: ServerPin) -> Pass:
    """The scopes of `table` whose fingerprint differs from the one recorded at their
    last verified copy. A partition is skipped only when every row recorded there holds
    a verified fingerprint in the current form at its current part set; one that left
    ClickHouse changes every scope recorded in it."""
    set_query_tag("authority.migrate.fingerprint")
    mover_rows: dict[str, dict[Scope, tuple[str, str]]] = {}
    # Every scope's rows of the table: past the pool's statement timeout at scale.
    async with pg.dedicated() as conn:
        rows = await conn.fetch(
            "SELECT org, namespace, partition_id, fingerprint, parts "
            "FROM loom.authority_mover_scopes WHERE source_table = $1",
            table,
        )
    for r in rows:
        mover_rows.setdefault(r["partition_id"], {})[(r["org"], r["namespace"])] = (
            r["fingerprint"],
            r["parts"],
        )
    out = Pass()
    current = await _part_sets(ch, table, pin)
    for partition in sorted(set(current) | set(mover_rows)):
        before = mover_rows.get(partition, {})
        parts = current.get(partition)
        if (
            parts is not None
            and before
            and all(p == parts and f.startswith(f"{FORM}:") for f, p in before.values())
        ):
            for scope, (fingerprint, _parts) in before.items():
                out.rows[scope] = out.rows.get(scope, 0) + row_count(fingerprint)
            continue
        now = await _partition_fingerprints(ch, table, partition, threads, pin) if parts else {}
        out.parts[partition] = parts or ""
        out.scopes[partition] = now
        out.held_by[partition] = set(before)
        for scope, fingerprint in now.items():
            out.rows[scope] = out.rows.get(scope, 0) + row_count(fingerprint)
        for scope in set(now) | set(before):
            if now.get(scope) != before.get(scope, (None, None))[0]:
                out.changed.add(scope)
    return out


# ---- the copy ---------------------------------------------------------------------------


def _sha_text(raw: Any) -> str:
    """A `FixedString(64)` hash as text, without the NUL padding of a shorter value."""
    text = raw.decode("ascii", "replace") if isinstance(raw, bytes) else str(raw or "")
    return text.rstrip("\x00")


def stored_row(ch_row: Mapping[str, Any]) -> dict[str, Any]:
    """A `loom.memory` or `loom.memory_versions` row as the Postgres authority stores it:
    the columns a writer sets, in their insert forms, encoded and sparse as a commit
    stores them (`pg_memory.encode_row`, `sparse_row`)."""
    missing = set(MEMORY_PERSISTED_COLS) - set(ch_row)
    if missing:
        raise RuntimeError(f"the ClickHouse row lacks {sorted(missing)}")
    row = {c: ch_row[c] for c in MEMORY_PERSISTED_COLS}
    row["content_sha256"] = _sha_text(row["content_sha256"])
    # ClickHouse reads `Array(UUID)` as UUIDs; a writer's row holds their text.
    row["conflict_with"] = [str(i) for i in row["conflict_with"] or []]
    # A writer stores the value's own JSON text there for a dict value, else "{}".
    value = str(row.get("value") or "")
    row["value_json"] = value if isinstance(parse_memory_value(value), dict) else "{}"
    return pg_memory.sparse_row(pg_memory.encode_row(row))


def digest(record: Mapping[str, Any]) -> int:
    """One copied row's hash in the canonical form the copy and the read-back share:
    sorted-key JSON, a time as its UTC instant, a UUID as text."""

    def plain(v: Any) -> Any:
        if isinstance(v, datetime):
            return (v if v.tzinfo else v.replace(tzinfo=UTC)).astimezone(UTC).isoformat()
        return str(v) if isinstance(v, UUID) else v

    text = json.dumps({k: plain(v) for k, v in record.items()}, sort_keys=True, default=str)
    return int.from_bytes(hashlib.sha256(text.encode()).digest()[:16], "big")


_EPOCH = datetime(1970, 1, 1, tzinfo=UTC)


def committed_at(stored: Mapping[str, Any]) -> datetime:
    """A migrated revision's commit time: its version, nanoseconds since the epoch."""
    return _EPOCH + timedelta(microseconds=int(stored["version"]) // 1000)


def revision(stored: Mapping[str, Any]) -> dict[str, Any]:
    """The `loom.memory_revisions` row a migrated version becomes. The payload is kept
    only where the payload clearing pass keeps it (`pg_memory.CLEARABLE` excludes a
    user's profile versions); ClickHouse's history holds every other one. The typed
    metadata columns are what the table's trigger derives from the payload, so a
    cleared revision has them too. Its `seq` is assigned in Postgres, in the scope's
    `SEQ_ORDER`."""
    profile = stored["agent"] == "-" and stored.get("memory_type") == "profile"
    return {
        "user_id": stored["user_id"],
        "memory_id": str(stored["memory_id"]),
        "version": int(stored["version"]),
        "content_sha256": stored["content_sha256"],
        "actor": stored["actor"],
        "source_class": stored["source_class"],
        "committed_at": committed_at(stored),
        "row": dict(stored) if profile else None,
        "audit": MIGRATED_AUDIT,
        "agent": stored["agent"],
        "session_id": stored["session_id"],
        "memory_key": stored["memory_key"],
        "status": stored.get("status") or "active",
        "redacted_at": stored.get("redacted_at"),
        "redaction_reason": stored.get("redaction_reason") or "",
    }


def head(stored: Mapping[str, Any]) -> dict[str, Any]:
    """The `loom.memory_current` row a merged head becomes, without its `seq`, which the
    insert takes from the head's revision."""
    return {
        **{c: stored[c] for c in ("agent", "user_id", "session_id", "memory_key")},
        "memory_id": str(stored["memory_id"]),
        "version": int(stored["version"]),
        "content_sha256": stored["content_sha256"],
        "row": dict(stored),
    }


REVISION_COLUMNS = (
    "user_id",
    "memory_id",
    "version",
    "content_sha256",
    "actor",
    "source_class",
    "committed_at",
    "row",
    "audit",
    "agent",
    "session_id",
    "memory_key",
    "status",
    "redacted_at",
    "redaction_reason",
)
HEAD_COLUMNS = (
    "agent",
    "user_id",
    "session_id",
    "memory_key",
    "memory_id",
    "version",
    "content_sha256",
    "row",
)
_TYPES = {
    "memory_id": "uuid",
    "version": "bigint",
    "committed_at": "timestamptz",
    "row": "jsonb",
    "audit": "jsonb",
}


def _staging(name: str, columns: tuple[str, ...]) -> tuple[str, str]:
    """A temporary table for a copy's rows read from ClickHouse, each with its `digest`,
    dropped at the copy's commit, and the insert of a page into it. Its text sorts as
    `loom.memory_revisions` does (`COLLATE "C"`), so `SEQ_ORDER` numbers a recopy the same
    whatever the database's default collation."""
    types = [_TYPES.get(c, "text") for c in columns]
    collated = [f'{t} COLLATE "C"' if t == "text" else t for t in types]
    create = (
        f"CREATE TEMPORARY TABLE {name} ("
        + ", ".join(f"{c} {t}" for c, t in zip(columns, collated, strict=True))
        + ", digest numeric) ON COMMIT DROP"
    )
    insert = (
        f"INSERT INTO {name} SELECT * FROM unnest("
        + ", ".join(f"${i}::{t}[]" for i, t in enumerate([*types, "numeric"], 1))
        + ")"
    )
    return create, insert


_STAGE_REVISIONS = _staging("mover_revisions", REVISION_COLUMNS)
_STAGE_HEADS = _staging("mover_heads", HEAD_COLUMNS)
# A scope's revisions, numbered 1..n in `SEQ_ORDER`: by version, then by the columns
# that tell two revisions of one version apart, so a recopy numbers them the same.
SEQ_ORDER = "version, memory_id, agent, user_id, session_id, memory_key"
_INSERT_REVISIONS = (
    f"INSERT INTO loom.memory_revisions (org, namespace, seq, {', '.join(REVISION_COLUMNS)}) "
    "SELECT $1, $2, row_number() OVER (ORDER BY " + SEQ_ORDER + "), "
    f"{', '.join(REVISION_COLUMNS)} FROM mover_revisions"
)
# A head's revision: the one of its memory, version and identity.
_HEAD_REVISION = (
    "r.org = $1 AND r.memory_id = h.memory_id AND r.namespace = $2 "
    "AND r.version = h.version AND r.agent = h.agent AND r.user_id = h.user_id "
    "AND r.session_id = h.session_id AND r.memory_key = h.memory_key"
)
# An erased memory: the erasure tombstoned its head in place and deleted the head's
# version (a summary quoting the user may keep older ones). A Postgres-authority erasure
# deletes such a head, so the copy leaves it out; a live head without its revision is a
# torn read.
_ERASED = "h.row ? 'tombstoned_at'"
_TORN_HEADS = (
    "SELECT h.memory_key FROM mover_heads h WHERE NOT EXISTS "
    f"(SELECT 1 FROM loom.memory_revisions r WHERE {_HEAD_REVISION}) AND NOT ({_ERASED}) "
    "ORDER BY h.memory_key LIMIT 3"
)
_INSERT_HEADS = (
    "WITH copied AS (INSERT INTO loom.memory_current (org, namespace, agent, user_id, "
    "session_id, memory_key, memory_id, version, seq, content_sha256, row) "
    "SELECT $1, $2, h.agent, h.user_id, h.session_id, h.memory_key, h.memory_id, h.version, "
    f"r.seq, h.content_sha256, h.row FROM mover_heads h JOIN loom.memory_revisions r "
    f"ON {_HEAD_REVISION} RETURNING agent, user_id, session_id, memory_key) "
    "SELECT count(*) AS n, coalesce(sum(h.digest), 0) AS digest FROM mover_heads h "
    "JOIN copied c USING (agent, user_id, session_id, memory_key)"
)


# How long a copy waits for a mutation to finish on its server.
# not a setting: a wait of one command-line run, not of serving; a pass that gave up is rerun
MUTATION_WAIT_S = 600.0
# The usage fold's ALTER UPDATE where lightweight updates are off, as
# `system.mutations.command` spells it: it sets only the recall counters, which no
# fingerprint covers and no erasure removes content through, so it holds no pass back.
# Any other mutation does. A span that carries values holds no `=`, so no further
# assignment hides in one (a value holding `=` only holds a pass back).
_PICK = (
    r"transform\(\(org, namespace, toString\(memory_id\)\), _CAST\([^=]*, "
    r"'Array\(Tuple\(String, String, String\)\)'\), _CAST\([^=]*, 'Array\({t}\)'\), "
    r"to{t}\(0\)\)"
)
_COUNT, _WHEN = _PICK.format(t="UInt32"), _PICK.format(t="DateTime")
COUNTERS_ONLY = (
    rf"^\(?UPDATE evidence_count = greatest\(evidence_count, {_COUNT}\), "
    rf"recall_count = greatest\(recall_count, {_COUNT}\), "
    rf"last_recalled_at = multiIf\({_WHEN} = toDateTime\(0\), last_recalled_at, "
    rf"last_recalled_at IS NULL, {_WHEN}, greatest\(last_recalled_at, {_WHEN}\)\) WHERE "
)
# not a setting: one run's pause between two reads of the pending mutations
_MUTATION_POLL_S = 2.0


async def pending_mutations(ch: Any, pin: ServerPin) -> dict[str, Any]:
    """The mutations of a `WATCHED` table the server a pass reads has not applied (`n`,
    one's `id` and last failure; not the usage fold's, `COUNTERS_ONLY`), and its replicas of
    one that are read-only or lost their Keeper session (`degraded`): such a replica never
    loads a mutation an erasure, a redaction or an org deletion applied on another, so its
    rows may be ones that mutation removed."""
    row = await ch.query_one(
        "SELECT count() AS n, any(mutation_id) AS id, any(latest_fail_reason) AS failed, "
        "(SELECT count() FROM system.replicas WHERE database = currentDatabase() "
        "AND table IN {t:Array(String)} AND (is_readonly OR is_session_expired)) AS degraded, "
        "hostName() AS mover_host FROM system.mutations WHERE database = currentDatabase() "
        "AND table IN {t:Array(String)} AND NOT is_done "
        f"AND NOT match(command, {{c:String}}) SETTINGS {WHOLE_SETTINGS}",
        params={"t": list(WATCHED), "c": COUNTERS_ONLY},
    )
    pin.check(row["mover_host"])
    return dict(row)


def _held_back(pending: Mapping[str, Any]) -> str:
    """Why the server a pass reads may hold rows an erasure, a redaction or an org deletion
    removed, or '' if it holds none."""
    if int(pending["degraded"]):
        return f"its replica of {', '.join(WATCHED)} is read-only or lost its Keeper session"
    if int(pending["n"]):
        failed = f", failing with: {pending['failed']}" if pending["failed"] else ""
        return f"mutation {pending['id']} of {', '.join(WATCHED)} is applying{failed}"
    return ""


async def wait_for_mutations(ch: Any, pin: ServerPin) -> None:
    """Wait, before a pass copies, until the server it reads has applied every mutation
    of a copied table and none of its replicas of them is degraded (`_held_back`), so its
    copies are rarely `Deferred`."""
    deadline = time.monotonic() + MUTATION_WAIT_S
    while why := _held_back(await pending_mutations(ch, pin)):
        if time.monotonic() > deadline:
            raise Refused(
                f"after {MUTATION_WAIT_S:.0f} s, the ClickHouse server this pass reads still "
                f"waits: {why}; run the pass again once it is done (a stuck mutation can be "
                "killed: KILL MUTATION)"
            )
        await asyncio.sleep(_MUTATION_POLL_S)


class Torn(Exception):
    """A scope's copy read a head whose revision it did not read: copied again."""


class Deferred(Exception):
    """A mutation of a copied table is applying on the server a scope's copy, or an org's
    refusal copy, reads. An erasure or an org's deletion on another replica waits for its
    own mutation, then removes the rows from the copy, so the copy must not read rows this
    server has not rewritten yet: the unit is left for the next pass. `added` counts the
    refusals an org's earlier tries added."""

    def __init__(self, why: str, added: int = 0) -> None:
        super().__init__(why)
        self.added = added


@dataclass
class Copied:
    """What a unit's copy stored from its ClickHouse read: each table's row count and the
    sum of their `digest`s (`refusals` counts every key read and sent, `added` those
    Postgres did not hold yet); the rows it read and did not store: per ClickHouse table,
    those holding text Postgres cannot store (`skipped`), and the deleted document heads an
    erasure reached (`left_out`); and the refusals it read with such text in a column no
    match reads, which it stored with that column as '-' where Postgres did not hold the key
    yet (`replaced`)."""

    heads: int = 0
    revisions: int = 0
    head_digest: int = 0
    revision_digest: int = 0
    documents: int = 0
    document_digest: int = 0
    datasets: int = 0
    dataset_digest: int = 0
    refusals: int = 0
    refusal_digest: int = 0
    added: int = 0
    skipped: Counter[str] = field(default_factory=Counter)
    left_out: int = 0
    replaced: int = 0

    @property
    def rows(self) -> int:
        """The rows sent to Postgres, which a pass's copy time is spent on: an org's
        refusals are all sent again, those Postgres holds included."""
        return self.heads + self.revisions + self.documents + self.datasets + self.refusals


def _convert(scope: Scope, raw: Mapping[str, Any]) -> dict[str, Any]:
    """`stored_row`, refused naming the scope and key for a value Postgres cannot store."""
    try:
        return stored_row(raw)
    except ValidationError as e:
        raise Refused(
            f"scope {scope[0]}/{scope[1]}, key {raw.get('memory_key')!r} version "
            f"{raw.get('version')}: {e}; correct or delete it under the ClickHouse authority"
        ) from None


async def _stage(
    conn: Any,
    insert: str,
    rows: list[dict[str, Any]],
    columns: tuple[str, ...],
) -> int:
    digests = [digest(r) for r in rows]
    await conn.execute(insert, *[[r[c] for r in rows] for c in columns], digests)
    return sum(digests)


# ---- documents, datasets and refusals ---------------------------------------------------

_INT4 = 2**31 - 1  # a Postgres `integer`


def _aware(value: Any) -> datetime:
    """A ClickHouse time as an aware UTC datetime."""
    at: datetime = value
    return at if at.tzinfo else at.replace(tzinfo=UTC)


def _naive(value: Any) -> datetime | None:
    """A ClickHouse time as naive UTC, as a writer's row holds it."""
    return None if value is None else _aware(value).astimezone(UTC).replace(tzinfo=None)


def document_row(raw: Mapping[str, Any]) -> dict[str, Any]:
    """A `loom.documents` row read from ClickHouse as a writer builds it
    (`build_document_row`): the id as text, the numbers as ints, times naive UTC."""
    missing = set(DOCUMENT_COLUMNS) - set(raw)
    if missing:
        raise RuntimeError(f"the ClickHouse row lacks {sorted(missing)}")
    row = {c: raw[c] for c in DOCUMENT_COLUMNS}
    row["doc_id"] = str(row["doc_id"])
    for c in ("version", "blob_size", "revision"):
        row[c] = int(row[c] or 0)
    for c in ("superseded_at", "ingested_at", "blob_erased_at"):
        row[c] = _naive(row[c])
    return row


def storable_document(row: Mapping[str, Any]) -> bool:
    """Whether Postgres can hold the document's head: its keys hold text it can store (the
    Postgres authority keeps such a document headless) and its revision fits."""
    try:
        pg_documents.refuse_unstorable_keys(row)
    except ValidationError:
        return False
    return int(row["revision"]) <= _INT4


def knowledge_head(row: Mapping[str, Any]) -> dict[str, Any]:
    """The `loom.knowledge_heads` row a document becomes: the columns a commit writes
    (`pg_documents.commit`), its commit time from its version, and no chunks recorded, so it
    serves every chunk of its revision until its next write that inserts chunks
    (`server/knowledge/domain/serving.py`)."""
    return {
        "source_uri": row["source_uri"],
        "version": int(row["version"]),
        "revision": int(row["revision"] or 0),
        "deleted": row["superseded_at"] is not None,
        "user_id": str(row["user_id"] or "-"),
        "row": pg_documents.encode_row(row),
        "committed_at": committed_at(row),
        "chunks_revision": None,
        "chunks_version": None,
    }


def erased_head(
    row: Mapping[str, Any], erased_chunks: Set[str], ledger: Sequence[Mapping[str, Any]]
) -> bool:
    """Whether an erasure reached this deleted document head, which a Postgres-authority
    erasure deletes: a chunk of its source was erased (`doc_superseded_at`), its original
    was, it was stamped deleted after its version was written (a writer's tombstone takes
    its time first), or an erasure in `ledger` covers it."""
    if row["source_uri"] in erased_chunks or row["blob_erased_at"] is not None:
        return True
    if _aware(row["superseded_at"]) > _EPOCH + timedelta(seconds=int(row["version"]) // 10**9):
        return True
    return any(_covers(r, row) for r in ledger)


def _covers(request: Mapping[str, Any], row: Mapping[str, Any]) -> bool:
    """Whether the erasure `request` may have reached the document `row`: written before the
    request finished, give or take the ledger's clock margin, and in its scope (a user's:
    the user's own documents; another writer's version a purge stamps is stamped after its
    version was written)."""
    finished = request["completed_at"]
    margin = timedelta(seconds=LEDGER_CLOCK_MARGIN_S)
    if finished is not None and _aware(row["ingested_at"]) >= _aware(finished) + margin:
        return False
    if request["scope_type"] == "user_id":
        return str(request["scope_value"]) == str(row["user_id"])
    return may_cover(str(request["scope_type"]), str(request["scope_value"]), row["namespace"])


# Each answers one row, even when nothing matches (`WHOLE_SETTINGS`), so an empty answer
# names its server.
_LEDGER = (
    "SELECT groupArray(tuple(toString(scope_type), scope_value, completed_at)) AS requests, "
    "hostName() AS mover_host FROM loom.erasure_requests FINAL WHERE org = {org:String} "
    f"SETTINGS {_READ_SETTINGS}"
)
_ERASED_CHUNKS = (
    "SELECT groupUniqArray(source_uri) AS uris, hostName() AS mover_host FROM loom.chunks "
    "WHERE org = {org:String} AND namespace = {ns:String} AND source_uri IN {uris:Array(String)} "
    f"AND doc_superseded_at IS NOT NULL SETTINGS {_READ_SETTINGS}"
)
# A document's bytes, for a page's bound: the length of every text column and list of texts
# the page reads, which a test holds to the table's columns.
_DOCUMENT_TEXT = (
    "org",
    "namespace",
    "source_uri",
    "title",
    "content",
    "metadata",
    "content_sha256",
    "blob_path",
    "blob_content_type",
    "original_filename",
    "description",
    "agent",
    "user_id",
    "session_id",
    "actor",
    "source_class",
    "format",
    "artifact_sha256",
    "parser",
    "coverage",
    "ingestion_id",
    "access_json",
    "hidden_json",
    "hidden_visible_by",
    "protected_by",
    "protected_channel",
    "change_note",
    "published_by",
)
_DOCUMENT_LISTS = ("tags", "hidden_visible", "hidden_reviewed")
_DOCUMENT_BYTES = " + ".join(
    [f"length({c})" for c in _DOCUMENT_TEXT]
    + [f"arraySum(arrayMap(t -> length(t), {c}))" for c in _DOCUMENT_LISTS]
)

KNOWLEDGE_HEAD_COLUMNS = (
    "source_uri",
    "version",
    "revision",
    "deleted",
    "user_id",
    "row",
    "committed_at",
    "chunks_revision",
    "chunks_version",
)
# Each column's Postgres type, text when unnamed.
_KNOWLEDGE_HEAD_TYPES = {
    "version": "bigint",
    "revision": "integer",
    "deleted": "boolean",
    "row": "jsonb",
    "committed_at": "timestamptz",
    "chunks_revision": "integer",
    "chunks_version": "bigint",
}
DATASET_ORDER = ("source_uri", "dataset_id", "doc_version")
KNOWLEDGE_DATASET_COLUMNS = (
    "source_uri",
    "doc_version",
    "dataset_id",
    "snapshot_id",
    "version",
    "user_id",
    "row",
)
_KNOWLEDGE_DATASET_TYPES = {
    "doc_version": "bigint",
    "snapshot_id": "bigint",
    "version": "bigint",
    "row": "jsonb",
}


def _scope_insert(table: str, columns: tuple[str, ...], types: Mapping[str, str]) -> str:
    """The insert of a page of a scope's rows, one array per column after the scope."""
    arrays = ", ".join(f"${i}::{types.get(c, 'text')}[]" for i, c in enumerate(columns, 3))
    return (
        f"INSERT INTO loom.{table} (org, namespace, {', '.join(columns)}) "
        f"SELECT $1, $2, * FROM unnest({arrays})"
    )


_INSERT_KNOWLEDGE_HEADS = _scope_insert(
    "knowledge_heads", KNOWLEDGE_HEAD_COLUMNS, _KNOWLEDGE_HEAD_TYPES
)
_INSERT_KNOWLEDGE_DATASETS = _scope_insert(
    "knowledge_datasets", KNOWLEDGE_DATASET_COLUMNS, _KNOWLEDGE_DATASET_TYPES
)


async def _insert(
    conn: Any, sql: str, scope: Scope, rows: list[dict[str, Any]], columns: tuple[str, ...]
) -> int:
    """Insert a page of the scope's rows; the sum of their `digest`s."""
    await conn.execute(sql, *scope, *[[r[c] for r in rows] for c in columns])
    return sum(digest(r) for r in rows)


async def _erased_chunks(
    ch: Any, scope: Scope, uris: list[str], threads: int, pin: ServerPin
) -> set[str]:
    """Which of `uris` have a stamped chunk, read in lists that fit a parameter's field: a
    page's deleted addresses have no bound on their length."""
    reached: set[str] = set()
    for part in ch_params.chunks(uris):
        (row,) = await ch.query_all(
            _ERASED_CHUNKS,
            params={"org": scope[0], "ns": scope[1], "uris": part, "threads": threads},
        )
        pin.check(row["mover_host"])
        reached.update(str(u) for u in row["uris"])
    return reached


async def _ledger(ch: Any, org: str, threads: int, pin: ServerPin) -> list[dict[str, Any]]:
    """The org's erasures ClickHouse still lists, finished or not."""
    (row,) = await ch.query_all(_LEDGER, params={"org": org, "threads": threads})
    pin.check(row["mover_host"])
    return [
        {"scope_type": t, "scope_value": v, "completed_at": done} for t, v, done in row["requests"]
    ]


async def _copy_documents(
    ch: Any, conn: Any, scope: Scope, threads: int, pin: ServerPin, out: Copied
) -> None:
    """The scope's document heads, from `loom.documents FINAL`, into the transaction."""
    ledger: list[dict[str, Any]] | None = None
    async for page in _pages(
        ch,
        "documents",
        scope,
        ("source_uri",),
        threads,
        pin,
        select=", ".join(DOCUMENT_COLUMNS),
        size=_DOCUMENT_BYTES,
    ):
        rows = [r for r in map(document_row, page) if storable_document(r)]
        out.skipped["documents"] += len(page) - len(rows)
        deleted = [str(r["source_uri"]) for r in rows if r["superseded_at"] is not None]
        reached: set[str] = set()
        if deleted:
            if ledger is None:
                ledger = await _ledger(ch, scope[0], threads, pin)
            reached = await _erased_chunks(ch, scope, deleted, threads, pin)
        heads = []
        for r in rows:
            if r["superseded_at"] is not None and erased_head(r, reached, ledger or []):
                out.left_out += 1
            else:
                heads.append(knowledge_head(r))
        if heads:
            out.document_digest += await _insert(
                conn, _INSERT_KNOWLEDGE_HEADS, scope, heads, KNOWLEDGE_HEAD_COLUMNS
            )
            out.documents += len(heads)


# The catalog's numeric columns, as a writer's row holds them.
_DATASET_INTS = (
    "doc_version",
    "snapshot_id",
    "revision",
    "position",
    "row_start",
    "row_end",
    "row_count",
    "rejected_rows",
    "version",
)


def dataset_row(raw: Mapping[str, Any]) -> dict[str, Any]:
    """A `loom.datasets` row read from ClickHouse as a writer builds it
    (`datasets.dataset_row`): numbers as ints, times naive UTC."""
    missing = set(datasets.DATASET_COLUMNS) - set(raw)
    if missing:
        raise RuntimeError(f"the ClickHouse row lacks {sorted(missing)}")
    row = {c: raw[c] for c in datasets.DATASET_COLUMNS}
    for c in _DATASET_INTS:
        row[c] = int(row[c])
    for c in pg_datasets.TIME_COLUMNS:
        row[c] = _naive(row[c])
    return row


def knowledge_dataset(row: Mapping[str, Any]) -> dict[str, Any]:
    """The `loom.knowledge_datasets` row a catalog row becomes, as `pg_datasets.upsert`
    writes it."""
    return {
        **{c: row[c] for c in KNOWLEDGE_DATASET_COLUMNS if c != "row"},
        "row": pg_datasets.encode_row(dict(row)),
    }


async def _copy_datasets(
    ch: Any, conn: Any, scope: Scope, threads: int, pin: ServerPin, out: Copied
) -> None:
    """The scope's catalog rows, from `loom.datasets FINAL`, into the transaction."""
    async for page in _pages(
        ch, "datasets", scope, DATASET_ORDER, threads, pin, select=datasets.PROJECTION
    ):
        rows = [knowledge_dataset(r) for r in map(dataset_row, page) if pg_datasets.storable(r)]
        out.skipped["datasets"] += len(page) - len(rows)
        if rows:
            out.dataset_digest += await _insert(
                conn, _INSERT_KNOWLEDGE_DATASETS, scope, rows, KNOWLEDGE_DATASET_COLUMNS
            )
            out.datasets += len(rows)


# A refusal's Postgres key after its org, ClickHouse's sort key too.
REFUSAL_KEY = ("scope_kind", "scope_value", "user_id", "kind", "units", "digest")
# Its text columns outside the key, which a match never reads.
_REFUSAL_TEXT = ("namespace", "agent", "session_id", "actor", "source_class")
_REFUSAL_TYPES = {"units": "integer", "created_at": "timestamptz"}
# One row per key: the earliest, ties broken by the other columns, so a copy taken again
# picks the same one.
_REFUSAL_ORDER = ", ".join(
    (*REFUSAL_KEY, "created_at", "namespace", "agent", "session_id", "actor", "source_class")
)
# Insert-only: a key the copy holds keeps its row, as a Postgres-authority write does.
_INSERT_REFUSALS = (
    f"INSERT INTO loom.memory_refusals ({', '.join(REFUSAL_COLUMNS)}) SELECT * FROM unnest("
    + ", ".join(
        f"${i}::{_REFUSAL_TYPES.get(c, 'text')}[]" for i, c in enumerate(REFUSAL_COLUMNS, 1)
    )
    + ") ON CONFLICT DO NOTHING"
)


def refusal(raw: Mapping[str, Any]) -> tuple[dict[str, Any] | None, bool]:
    """The `loom.memory_refusals` row a ClickHouse refusal becomes, and whether a text
    column outside its key was stored as '-' (Postgres cannot store it, and no match reads
    it); None for a key Postgres cannot store, which no write it accepts can match."""
    row = {c: raw[c] for c in REFUSAL_COLUMNS}
    row["digest"] = _sha_text(row["digest"])
    row["units"] = int(row["units"])
    if pg.unstorable([str(row[c]) for c in REFUSAL_KEY if c != "units"]) or row["units"] > _INT4:
        return None, False
    replaced = False
    for c in _REFUSAL_TEXT:
        if pg.unstorable(row[c]):
            row[c], replaced = "-", True
    row["created_at"] = _aware(row["created_at"])
    return row, replaced


def refusal_key(row: Mapping[str, Any]) -> dict[str, Any]:
    return {c: row[c] for c in ("org", *REFUSAL_KEY)}


async def _refusal_pages(
    ch: Any, org: str, threads: int, pin: ServerPin
) -> AsyncIterator[list[dict[str, Any]]]:
    """The org's refusals, one per Postgres key in key order, a page at a time."""
    params: dict[str, Any] = {"org": org, "limit": PAGE_ROWS, "threads": threads}
    after = ""
    while True:
        sql = (
            f"SELECT {', '.join(REFUSAL_COLUMNS)}, {_MOVER_ROW} FROM loom.memory_refusals "
            f"WHERE org = {{org:String}}{after} ORDER BY {_REFUSAL_ORDER} "
            f"LIMIT 1 BY {', '.join(REFUSAL_KEY)} LIMIT {{limit:UInt32}}"
        )
        page = await _read(ch, pin, sql, _REFUSAL_ORDER, params)
        if not page:
            return
        yield page
        if len(page) < PAGE_ROWS:
            return
        for i, k in enumerate(REFUSAL_KEY):
            params[f"k{i}"] = _sha_text(page[-1][k]) if k == "digest" else page[-1][k]
        after = f" AND {_after(REFUSAL_KEY)}"


# A copy's idle-in-transaction bound: twice one ClickHouse read with its retries
# (`pg.idle_across_ch_read_ms`), the margin covering the conversion of a page.
_IDLE_BOUND = "SET LOCAL idle_in_transaction_session_timeout = {ms}"


class _Touching:
    """The ClickHouse client of a copy whose Postgres transaction stays open across its
    reads: a statement on `conn` follows each read, so the transaction is never idle across
    more than one, however many pages store nothing."""

    def __init__(self, ch: Any, conn: Any) -> None:
        self._ch, self._conn = ch, conn

    async def query_all(self, sql: str, **kwargs: Any) -> Any:
        rows = await self._ch.query_all(sql, **kwargs)
        await self._conn.execute("SELECT 1")
        return rows

    async def query_one(self, sql: str, **kwargs: Any) -> Any:
        row = await self._ch.query_one(sql, **kwargs)
        await self._conn.execute("SELECT 1")
        return row


async def _record_pending(conn: Any, scope: Scope, recorded: Mapping[tuple[str, str], str]) -> None:
    """The unit's mover rows of the recomputed partitions, pending its verification."""
    await conn.execute(
        "DELETE FROM loom.authority_mover_scopes WHERE org = $1 AND namespace = $2 "
        "AND (source_table, partition_id) IN (SELECT * FROM unnest($3::text[], $4::text[]))",
        *scope,
        [t for t, _p in recorded],
        [p for _t, p in recorded],
    )
    await conn.execute(
        "INSERT INTO loom.authority_mover_scopes "
        "(org, namespace, source_table, partition_id, fingerprint, parts) "
        "SELECT $1, $2, t, p, $5 || f, '' FROM unnest($3::text[], $4::text[], $6::text[]) "
        "AS k(t, p, f)",
        *scope,
        [t for t, _p in recorded],
        [p for _t, p in recorded],
        PENDING,
        list(recorded.values()),
    )


async def copy_scope(
    ch: Any,
    copy: authority_copy.Marker,
    scope: Scope,
    fingerprints_read: Mapping[tuple[str, str], str],
    threads: int,
    pin: ServerPin,
) -> Copied:
    """Replace the scope's memory heads and revisions, document heads and catalog rows in
    Postgres with ClickHouse's, in one transaction, with its mover rows pending:
    `fingerprints_read` maps each recomputed (table, partition) to this scope's fingerprint
    there, read before this copy (empty where the scope has no rows there now). Heads are
    read before revisions; raises `Torn`, having written nothing, when a head's revision was
    not among those read, and `Deferred` when the server could hold rows an erasure removed
    (`_held_back`)."""
    org, namespace = scope
    out = Copied()
    set_query_tag("authority.migrate.copy")
    # A connection without the pool's statement timeout: one statement covers the scope. The
    # transaction stays open across the ClickHouse reads (`_Touching`); a mover that stops
    # mid-copy releases the org's lock, which removals from the copy wait on, once its idle
    # timeout has passed.
    async with pg.dedicated() as conn, conn.transaction():
        await conn.execute(_IDLE_BOUND.format(ms=2 * pg.idle_across_ch_read_ms()))
        await _check_held(conn, copy)
        # Held to the commit: a removal from the copy waits for this copy, which may have
        # read ClickHouse before the erasure or the org's deletion did (`authority_copy`).
        await authority_copy.lock_org(conn, org)
        # Under the lock: a removal that ran before it found the copy's rows gone or not yet
        # copied, and one after it waits for this copy's commit.
        if why := _held_back(await pending_mutations(ch, pin)):
            raise Deferred(why)
        ch = _Touching(ch, conn)
        for table in authority_copy.SCOPE_TABLES:
            await conn.execute(
                f"DELETE FROM loom.{table} WHERE org = $1 AND namespace = $2", org, namespace
            )
        for create, _insert_stage in (_STAGE_HEADS, _STAGE_REVISIONS):
            await conn.execute(create)
        totals = await _scope_totals(ch, scope, threads)
        async for page in _pages(ch, "memory", scope, HEAD_ORDER, threads, pin):
            batch = [head(_convert(scope, raw)) for raw in _counted(page, totals)]
            await _stage(conn, _STAGE_HEADS[1], batch, HEAD_COLUMNS)
        async for page in _pages(ch, "memory_versions", scope, REVISION_ORDER, threads, pin):
            batch = [revision(_convert(scope, raw)) for raw in page]
            out.revision_digest += await _stage(conn, _STAGE_REVISIONS[1], batch, REVISION_COLUMNS)
            out.revisions += len(batch)
        await conn.execute(_INSERT_REVISIONS, org, namespace)
        torn = [r["memory_key"] for r in await conn.fetch(_TORN_HEADS, org, namespace)]
        if torn:
            raise Torn(f"heads read without their revision, keys {torn}")
        copied = await conn.fetchrow(_INSERT_HEADS, org, namespace)
        out.heads, out.head_digest = int(copied["n"]), int(copied["digest"])
        await _copy_documents(ch, conn, scope, threads, pin, out)
        await _copy_datasets(ch, conn, scope, threads, pin, out)
        await _record_pending(conn, scope, fingerprints_read)
    return out


async def copy_refusals(
    ch: Any,
    copy: authority_copy.Marker,
    org: str,
    recorded: Mapping[tuple[str, str], str],
    threads: int,
    pin: ServerPin,
) -> Copied:
    """Add the org's refusals Postgres does not hold yet, one per key, in one transaction,
    with its mover rows (namespace '') pending. Only the org's deletion deletes a refusal,
    and it deletes the org's from the copy too, so a key the copy holds keeps its row. Under
    the org's lock, as that deletion's removal takes it: a copy that read the refusals
    before the deletion commits before the removal, and one after it is `Deferred` while its
    server still applies the deletion."""
    out = Copied()
    set_query_tag("authority.migrate.copy")
    async with pg.dedicated() as conn, conn.transaction():
        # As in `copy_scope`: the bound ends the transaction when a mover stops mid-copy.
        await conn.execute(_IDLE_BOUND.format(ms=2 * pg.idle_across_ch_read_ms()))
        await _check_held(conn, copy)
        await authority_copy.lock_org(conn, org)
        ch = _Touching(ch, conn)
        if why := _held_back(await pending_mutations(ch, pin)):
            raise Deferred(why)
        async for page in _refusal_pages(ch, org, threads, pin):
            rows = []
            for raw in page:
                row, replaced = refusal(raw)
                if row is not None:
                    rows.append(row)
                    out.replaced += replaced
            out.skipped["memory_refusals"] += len(page) - len(rows)
            if rows:
                status = await conn.execute(
                    _INSERT_REFUSALS, *[[r[c] for r in rows] for c in REFUSAL_COLUMNS]
                )
                out.added += int(status.split()[-1])  # "INSERT 0 <rows>"
                # Within a scope and user, `kind` sorts 'anchored' before 'literal', so a
                # literal's mark is in its page or already in the table.
                await refusals.hint_unmarked(conn, rows)
                out.refusals += len(rows)
                out.refusal_digest += sum(digest(refusal_key(r)) for r in rows)
        await _record_pending(conn, (org, ""), recorded)
    return out


async def _read_back_digest(conn: Any, sql: str, scope: Sequence[str]) -> tuple[int, int]:
    n = total = 0
    async for r in conn.cursor(sql, *scope, prefetch=PAGE_ROWS):
        n += 1
        total += digest(dict(r))
    return n, total


async def verify_scope(copy: authority_copy.Marker, scope: Scope, copied: Copied) -> list[str]:
    """What the Postgres copy of `scope` gets wrong, read back after its commit a page at a
    time: the rows hash as the ones the copy stored, the revisions are numbered in
    `SEQ_ORDER`, each head's seq is a revision of its memory and version, and no delivery is
    owed."""
    org, namespace = scope
    problems: list[str] = []
    where = "WHERE org = $1 AND namespace = $2"
    async with pg.dedicated() as conn, conn.transaction():
        await _check_held(conn, copy)
        revisions = await _read_back_digest(
            conn, f"SELECT {', '.join(REVISION_COLUMNS)} FROM loom.memory_revisions {where}", scope
        )
        heads = await _read_back_digest(
            conn, f"SELECT {', '.join(HEAD_COLUMNS)} FROM loom.memory_current {where}", scope
        )
        documents = await _read_back_digest(
            conn,
            f"SELECT {', '.join(KNOWLEDGE_HEAD_COLUMNS)} FROM loom.knowledge_heads {where}",
            scope,
        )
        catalog = await _read_back_digest(
            conn,
            f"SELECT {', '.join(KNOWLEDGE_DATASET_COLUMNS)} FROM loom.knowledge_datasets {where}",
            scope,
        )
        misnumbered = await conn.fetchval(
            f"SELECT count(*) FROM (SELECT seq, row_number() OVER (ORDER BY {SEQ_ORDER}) "
            f"AS n FROM loom.memory_revisions {where}) s WHERE seq <> n",
            org,
            namespace,
        )
        orphans = await conn.fetchval(
            "SELECT count(*) FROM loom.memory_current c WHERE c.org = $1 AND c.namespace = $2 "
            "AND NOT EXISTS (SELECT 1 FROM loom.memory_revisions r WHERE r.org = c.org "
            "AND r.namespace = c.namespace AND r.seq = c.seq AND r.memory_id = c.memory_id "
            "AND r.version = c.version)",
            org,
            namespace,
        )
        owed = await conn.fetchval(
            f"SELECT 1 FROM loom.memory_deliveries {where} UNION ALL "
            f"SELECT 1 FROM loom.knowledge_deliveries {where} LIMIT 1",
            org,
            namespace,
        )
    for name, got, want in (
        ("revisions", revisions, (copied.revisions, copied.revision_digest)),
        ("heads", heads, (copied.heads, copied.head_digest)),
        ("document heads", documents, (copied.documents, copied.document_digest)),
        ("catalog rows", catalog, (copied.datasets, copied.dataset_digest)),
    ):
        if got != want:
            problems.append(f"{got[0]} {name} read back, {want[0]} copied, or their hashes differ")
    if misnumbered:
        problems.append(f"{misnumbered} revisions are numbered out of seq order")
    if orphans:
        problems.append(f"{orphans} heads point at no revision of their memory and version")
    if owed:
        problems.append("a delivery is owed")
    return problems


async def verify_refusals(copy: authority_copy.Marker, org: str, copied: Copied) -> list[str]:
    """What the copy of the org's refusals gets wrong: the keys Postgres holds are the ones
    the copy read. The copy only adds, so a key Postgres holds that the read lacks is one
    the server this pass read has not fetched yet, or one of a deleted org whose removal
    from the copy has not run yet."""
    async with pg.dedicated() as conn, conn.transaction():
        await _check_held(conn, copy)
        held = await _read_back_digest(
            conn,
            f"SELECT {', '.join(('org', *REFUSAL_KEY))} FROM loom.memory_refusals "
            "WHERE org = $1 AND kind <> 'unmarked'",
            (org,),
        )
    if held != (copied.refusals, copied.refusal_digest):
        return [
            f"the copy holds {held[0]} refusal keys and ClickHouse {copied.refusals} storable "
            "ones, or their hashes differ"
        ]
    return []


async def _verified(copy: authority_copy.Marker, scope: Scope) -> None:
    """The unit's pending mover rows become its fingerprints, and a pending empty one, a
    partition the unit left, goes. Under the org's lock, as a removal from the copy marks
    the same rows (an erasure's a scope's, the org's deletion every one): without it the two
    can deadlock."""
    async with pg.dedicated() as conn, conn.transaction():
        await _check_held(conn, copy)
        await authority_copy.lock_org(conn, scope[0])
        await conn.execute(
            "DELETE FROM loom.authority_mover_scopes WHERE org = $1 AND namespace = $2 "
            "AND fingerprint = $3",
            *scope,
            PENDING,
        )
        await conn.execute(
            "UPDATE loom.authority_mover_scopes SET fingerprint = substr(fingerprint, $4), "
            "verified_at = now() WHERE org = $1 AND namespace = $2 AND fingerprint LIKE $3",
            *scope,
            PENDING + "%",
            len(PENDING) + 1,
        )


# ---- a pass -----------------------------------------------------------------------------


@dataclass
class Report:
    """One pass: the units that changed in each table, the scopes and orgs copied, the rows
    they sent and the refusals Postgres did not hold yet, the scopes and orgs left for the
    next pass, the orgs whose name Postgres cannot store, what the copies read and did not
    store (`Copied`), how long the pass took and how long its copies and verifications took.
    """

    changed: dict[str, int] = field(default_factory=dict)
    scopes: int = 0
    orgs: int = 0
    deferred: int = 0
    unstorable_orgs: int = 0
    rows: int = 0
    added: int = 0
    skipped: Counter[str] = field(default_factory=Counter)
    left_out: int = 0
    replaced: int = 0
    seconds: float = 0.0
    copy_seconds: float = 0.0

    @property
    def rate(self) -> float:
        """Rows sent and verified per second of copying."""
        return self.rows / self.copy_seconds if self.copy_seconds else 0.0

    def add(self, copied: Copied) -> None:
        self.rows += copied.rows
        self.added += copied.added
        self.skipped.update(copied.skipped)
        self.left_out += copied.left_out
        self.replaced += copied.replaced


# The default deadline of a pass's fingerprint reads (`--fingerprint-timeout`). One read
# covers a whole partition: 20 million rows take about 6 s at 4 threads.
# not a setting: the default of the deadline `--fingerprint-timeout` sets
FINGERPRINT_TIMEOUT_S = 3600.0


async def fingerprints(
    ch: Any, threads: int, pin: ServerPin, timeout_s: float = FINGERPRINT_TIMEOUT_S
) -> dict[str, Pass]:
    """Every table's `fingerprint_pass`, each read under `timeout_s` instead of the read
    class's deadline. No Postgres transaction is open while they run."""
    with statement_timeout(timeout_s):
        return {table: await fingerprint_pass(ch, table, threads, pin) for table in FINGERPRINTED}


def _fingerprints_for(
    unit: Scope, passes: Mapping[str, Pass], tables: Sequence[str] = SCOPE_SOURCES
) -> dict[tuple[str, str], str]:
    """The unit's fingerprint in each recomputed partition of its `tables` it holds rows or
    a mover row in: empty where it has no rows there now."""
    return {
        (table, partition): now.get(unit, "")
        for table, p in passes.items()
        if table in tables
        for partition, now in p.scopes.items()
        if unit in now or unit in p.held_by.get(partition, set())
    }


def _changed(passes: Mapping[str, Pass], tables: Sequence[str]) -> set[Scope]:
    return set().union(*(p.changed for t, p in passes.items() if t in tables))


def _units(passes: Mapping[str, Pass]) -> tuple[set[Scope], set[Scope], set[Scope]]:
    """The changed scopes, the changed orgs a pass copies the refusals of, and the changed
    orgs whose name Postgres cannot store. Such an org has no refusal under the Postgres
    authority either, as a refusal key holding such text, and gets no mover row: it reads
    changed whenever a pass reads its refusals again, and is never copied."""
    orgs = _changed(passes, ORG_SOURCES)
    unstorable = {u for u in orgs if pg.unstorable(u)}
    return _changed(passes, SCOPE_SOURCES), orgs - unstorable, unstorable


def _changed_counts(passes: Mapping[str, Pass], unstorable: set[Scope]) -> dict[str, int]:
    """Each table's changed units, but the orgs whose name Postgres cannot store."""
    return {t: len(p.changed - unstorable) for t, p in passes.items()}


async def _settle_parts(copy: authority_copy.Marker, passes: Mapping[str, Pass]) -> None:
    """Record the part set each recomputed partition was read at, once every changed unit of
    the pass verified, so the next pass skips the partitions nothing changed in since. One
    org at a time, under its lock, as a removal from the copy (an erasure's, a redaction's
    or an org deletion's) marks the same rows: without it the two can deadlock."""
    read = [
        (t, partition, parts) for t, p in passes.items() for partition, parts in p.parts.items()
    ]
    if not read:
        return
    tables, partitions, part_sets = (list(c) for c in zip(*read, strict=True))
    async with pg.dedicated() as conn:
        orgs = await conn.fetch(
            "SELECT DISTINCT org FROM loom.authority_mover_scopes "
            "WHERE (source_table, partition_id) IN "
            "(SELECT * FROM unnest($1::text[], $2::text[]))",
            tables,
            partitions,
        )
        for org in sorted(r["org"] for r in orgs):
            async with conn.transaction():
                await _check_held(conn, copy)
                await authority_copy.lock_org(conn, org)
                await conn.execute(
                    "UPDATE loom.authority_mover_scopes s SET parts = v.parts "
                    "FROM unnest($2::text[], $3::text[], $4::text[]) AS v(t, p, parts) "
                    "WHERE s.org = $1 AND s.source_table = v.t AND s.partition_id = v.p "
                    "AND s.parts <> v.parts",
                    org,
                    tables,
                    partitions,
                    part_sets,
                )


async def _copy_verified(
    ch: Any,
    copy: authority_copy.Marker,
    scope: Scope,
    passes: Mapping[str, Pass],
    threads: int,
    pin: ServerPin,
) -> Copied:
    """Copy and verify the scope, again after a failure; `VERIFY_TRIES` failures in a
    row stop the run, the scope's mover rows pending, or as they were when no copy
    committed. A torn read waits `TORN_WAIT_S` before the next try: on a replica that
    did not take the insert, a head's part can arrive before its revision's."""
    problems: list[str] = []
    for attempt in range(VERIFY_TRIES):
        try:
            copied = await copy_scope(
                ch, copy, scope, _fingerprints_for(scope, passes), threads, pin
            )
            problems = await verify_scope(copy, scope, copied)
        except Torn as e:
            problems = [str(e)]
            torn = True
        else:
            torn = False
        if not problems:
            await _verified(copy, scope)
            return copied
        log.warning("scope %s/%s failed verification (%s)", *scope, "; ".join(problems))
        if torn and attempt < VERIFY_TRIES - 1:
            await asyncio.sleep(TORN_WAIT_S)
    raise Refused(
        f"scope {scope[0]}/{scope[1]} failed verification {VERIFY_TRIES} times: "
        + "; ".join(problems)
    )


async def _refusals_verified(
    ch: Any,
    copy: authority_copy.Marker,
    org: str,
    passes: Mapping[str, Pass],
    threads: int,
    pin: ServerPin,
) -> Copied:
    """Copy and verify the org's refusals, again after `TORN_WAIT_S` when Postgres holds a
    key the read lacked: a replica that has not fetched a refusal's part yet (an earlier
    pass may have read another server) catches up. `VERIFY_TRIES` failures in a row stop the
    run, the org's rows left pending. Each try commits what it adds, so the copy returned,
    or the `Deferred` a later try raises, counts the refusals every try added; its rows are
    the last try's, so a retry lowers the copy rate, as it does for a scope."""
    unit = (org, "")
    added = 0
    for attempt in range(VERIFY_TRIES):
        try:
            copied = await copy_refusals(
                ch, copy, org, _fingerprints_for(unit, passes, ORG_SOURCES), threads, pin
            )
        except Deferred as e:
            raise Deferred(str(e), added) from None
        added += copied.added
        if not (problems := await verify_refusals(copy, org, copied)):
            await _verified(copy, unit)
            copied.added = added
            return copied
        log.warning("org %s's refusals failed verification (%s)", org, "; ".join(problems))
        if attempt < VERIFY_TRIES - 1:
            await asyncio.sleep(TORN_WAIT_S)
    raise Refused(
        f"org {org}'s refusals failed verification {VERIFY_TRIES} times: "
        + "; ".join(problems)
        + ". A refusal is deleted only with its org, whose deletion removes it from the copy "
        "too, so a key Postgres holds is missing from the server this pass read, or the org "
        "was deleted and its deletion has not removed it from the copy yet: run the pass "
        "again once every replica has caught up, or once the deletion has run (the org_delete "
        f"worker needs LOOM_PG_DSN set to this Postgres; `loom org erase --org {org}` runs a "
        "stuck one again); if neither is the cause, run `loom authority migrate --abort` on "
        "it, then `--precopy`"
    )


# One command at a time: two interleaved passes could record one's older copy over the
# other's newer one, and a pass beside `--abort` could bind and mark a copy it empties.
_PASS_LOCK = 0x6C6F6F6D_6D6F7665  # "loommove"
_PASS_HELD = "another `loom authority migrate` command holds this Postgres"


@asynccontextmanager
async def pass_lock() -> AsyncIterator[None]:
    """Hold this Postgres for one `--precopy` or `--abort`, from its first check of the copy
    to its last write to the copy: a session lock, which takes no table. Held through the
    whole ClickHouse copy, so on a connection of its own, whose closing frees it: no unlock,
    which on a connection that went would replace the command's refusal with the
    connection's error. A long place, so the command's own short sessions, its migrations
    included, still open under a cap of 1. A pass whose connection went (an idle timeout, a
    failover) holds the lock no more, so each of its writes to the copy and its marker also
    checks `_check_held`."""
    async with pg.dedicated(session_class="long") as lock:
        if not await lock.fetchval("SELECT pg_try_advisory_lock($1)", _PASS_LOCK):
            raise Refused(_PASS_HELD)
        yield


# The pass's copy, read with the record held FOR SHARE, as an erasure's removal from the
# copy takes it before the org's lock.
_STILL_HELD = (
    "SELECT c.copy_id FROM loom.authority a, loom.authority_mover_copy c "
    "WHERE a.authority = 'migrating' AND a.deployment_id = $1 FOR SHARE OF a"
)


async def mark(ch: Any, copy: authority_copy.Marker) -> None:
    """Set the marker of `copy` while this Postgres still holds it bound, with the record
    held `FOR SHARE` until the marker is written: an `--abort` that took the record first
    leaves nothing to mark, and one that waits for it deletes the marker after. Idle while
    the insert waits for its quorum, every try of it included, without Postgres ending the
    transaction and freeing the record first."""
    async with pg.dedicated() as conn, conn.transaction():
        # Before the insert, the client reads the schema guard's ledger and the table's
        # columns (`DESCRIBE TABLE`), each read with its own tries; an insert that fails
        # after that read runs once more, the driver describing the table inside it.
        await conn.execute(_IDLE_BOUND.format(ms=pg.idle_across_ch_ms(reads=2, writes=2)))
        await _check_held(conn, copy)
        await authority_copy.mark(ch, copy)


async def _check_held(conn: Any, copy: authority_copy.Marker) -> None:
    """Refuse, first in each of a pass's transactions, when this Postgres no longer holds
    the pass's copy: `--abort` takes the record FOR UPDATE, empties the copy and records
    `aborting`, so a pass that lost its lock with its connection writes nothing after it."""
    if await conn.fetchval(_STILL_HELD, copy.deployment_id) != copy.copy_id:
        raise Refused(
            f"this Postgres no longer holds the pre-copy {copy.copy_id} this pass bound: "
            "an `--abort` ran after the pass's lock went with its connection; run "
            "`--precopy` again"
        )


async def _check_still_held(copy: authority_copy.Marker) -> None:
    """`_check_held` outside the pass's transactions, as its last step: with no statement
    timeout, as an `--abort` may hold the record longer than the pool's allows."""
    async with pg.dedicated() as conn:
        await _check_held(conn, copy)


def check_storable(scopes: set[Scope]) -> None:
    """Refuse, before any copy, scopes whose org or namespace holds text Postgres cannot
    store (a NUL character, a lone surrogate): the ClickHouse authority accepted their
    memory, and the Postgres authority could not serve it."""
    if bad := sorted(s for s in scopes if pg.unstorable(s)):
        raise Refused(
            f"these scopes' org or namespace hold text Postgres cannot store: {bad!r}; erase "
            "or move their memory before the move"
        )


async def precopy(
    ch: Any,
    copy: authority_copy.Marker,
    threads: int,
    fingerprint_timeout_s: float = FINGERPRINT_TIMEOUT_S,
) -> Report:
    """One pre-copy pass into `copy`: fingerprint every table, then copy and verify each
    scope that changed and each org whose refusals changed, then record the part sets read.
    The caller holds `pass_lock`."""
    started = time.monotonic()
    pin = ServerPin()
    await wait_for_mutations(ch, pin)
    passes = await fingerprints(ch, threads, pin, fingerprint_timeout_s)
    scopes, orgs, unstorable = _units(passes)
    check_storable(scopes)
    report = Report(changed=_changed_counts(passes, unstorable), unstorable_orgs=len(unstorable))
    copying = time.monotonic()
    for scope in sorted(scopes):
        try:
            copied = await _copy_verified(ch, copy, scope, passes, threads, pin)
        except Deferred as e:
            log.info("scope %s/%s left for the next pass (%s)", *scope, e)
            report.deferred += 1
            continue
        report.scopes += 1
        report.add(copied)
    for org, _none in sorted(orgs):
        try:
            copied = await _refusals_verified(ch, copy, org, passes, threads, pin)
        except Deferred as e:
            log.info("org %s's refusals left for the next pass (%s)", org, e)
            report.deferred += 1
            report.added += e.added
            continue
        report.add(copied)
        report.orgs += 1
    report.copy_seconds = time.monotonic() - copying
    # A deferred unit may hold the fingerprints of an older copy, verified: its partitions
    # must be read again.
    if not report.deferred:
        await _settle_parts(copy, passes)
    # A pass with nothing to write read the record nowhere: an `--abort` may have emptied
    # its copy once its lock went.
    await _check_still_held(copy)
    report.seconds = time.monotonic() - started
    return report


PASS_EVENT = "authority.migrate.precopy"


async def record_pass(ch: Any, report: Report) -> None:
    """The pass's `authority.migrate.precopy` event in `loom.agent_events`, whose copy
    rate `--status` predicts the window from."""
    from server.core.ch_writes import batched_insert_settings
    from server.observability.events import AgentEvent

    event = AgentEvent(
        ts=datetime.now(UTC).replace(tzinfo=None),
        org="-",
        namespace="-",
        agent="authority_mover",
        user_id="-",
        session_id="-",
        operation=PASS_EVENT,
        request_id="",
        latency_ms=int(report.seconds * 1000),
        success=True,
        kind="worker",
        args={
            "scopes": str(report.scopes),
            "orgs": str(report.orgs),
            "rows": str(report.rows),
            "added": str(report.added),
            "unstorable_orgs": str(report.unstorable_orgs),
            "left_out": str(report.left_out),
            "deferred": str(report.deferred),
            "replaced": str(report.replaced),
            **{f"skipped_{t}": str(n) for t, n in report.skipped.items()},
            "copy_ms": str(int(report.copy_seconds * 1000)),
            **{f"changed_{t}": str(n) for t, n in report.changed.items()},
        },
    )
    await ch.insert("loom.agent_events", [event.to_row()], settings=batched_insert_settings())


@dataclass
class Status:
    """What a pass would copy now, and how long the last pass's copy rate predicts it
    takes."""

    changed: dict[str, int]
    rows: int
    fingerprint_seconds: float
    last_rate: float | None
    # Changed scopes a pass refuses (`check_storable`).
    unstorable: list[Scope] = field(default_factory=list)
    # Orgs whose name Postgres cannot store, whose refusals a pass skips.
    unstorable_orgs: list[str] = field(default_factory=list)

    @property
    def predicted_seconds(self) -> float | None:
        if not self.last_rate:
            return None
        return self.fingerprint_seconds + self.rows / self.last_rate


async def last_rate(ch: Any) -> float | None:
    """Rows per second of copying in the last pass that copied rows."""
    last = await ch.query_one(
        "SELECT args['rows'] AS rows, args['copy_ms'] AS copy_ms FROM loom.agent_events "
        "WHERE org = '-' AND namespace = '-' AND agent = 'authority_mover' "
        "AND operation = {op:String} AND toUInt64OrZero(args['rows']) > 0 "
        "AND toUInt64OrZero(args['copy_ms']) > 0 ORDER BY ts DESC LIMIT 1 "
        f"SETTINGS {WHOLE_SETTINGS}",
        params={"op": PASS_EVENT},
    )
    if not last:
        return None
    return int(last["rows"]) / (int(last["copy_ms"]) / 1000)


async def status(
    ch: Any, threads: int, deployment: str, fingerprint_timeout_s: float = FINGERPRINT_TIMEOUT_S
) -> Status:
    """A read-only fingerprint pass: the units (scopes, and orgs for the refusals) changed
    since their last copy, the rows they hold now, and the window the last pass's copy rate
    predicts. Only over this mover's copy of `deployment`."""
    held = None
    if await pg.fetchval("SELECT to_regclass('loom.authority') IS NOT NULL"):
        held = await pg.fetchrow(_HELD)
    async with pg.connection() as conn:
        held_copy = await authority_copy.copy_id(conn)
    _check_aborting(held, held_copy)
    if held is None:
        raise Refused("no pre-copy pass has run: start with `loom authority migrate --precopy`")
    await _check_binding(held, deployment, pg.fetchval)
    marked = await one_marker(ch)
    _check_copy(held_copy, marked)
    await _check_unmarked(held_copy, marked)
    started = time.monotonic()
    passes = await fingerprints(ch, threads, ServerPin(), fingerprint_timeout_s)
    elapsed = time.monotonic() - started
    scopes, orgs, unstorable = _units(passes)
    changed = scopes | orgs
    # A changed scope is copied whole: every row it holds in every partition.
    rows = sum(n for p in passes.values() for scope, n in p.rows.items() if scope in changed)
    return Status(
        changed=_changed_counts(passes, unstorable),
        rows=rows,
        fingerprint_seconds=elapsed,
        last_rate=await last_rate(ch),
        unstorable=sorted(s for s in scopes if pg.unstorable(s)),
        unstorable_orgs=sorted(org for org, _none in unstorable),
    )


# ---- --apply: the freeze and the fence --------------------------------------------------


@contextmanager
def _answered(what: str) -> Iterator[None]:
    """Refuse, saying to run the command again, when ClickHouse does not answer `what`
    (`_UNANSWERED`): each step of the freeze, the fence and their undoing repeats."""
    try:
        yield
    except _UNANSWERED as e:
        raise Refused(
            f"ClickHouse refused or did not answer {what} ({error_line(e)}): fix what the "
            "error names, or wait until it answers, then run the command again"
        ) from e


async def freeze(ch: Any, copy: authority_copy.Marker) -> dict[str, Any]:
    """`--apply` step 1 (the model's `freeze`): record `migrating` in ClickHouse at the
    epoch after the record it reads, so no process of either build boots, and no CLI runs,
    on the ClickHouse authority. The epoch goes on the copy's row first, so `--abort` thaws
    only a freeze of this copy, and the write runs while the record is held `FOR SHARE`, as
    `mark`'s does: an `--abort` that took it first leaves no copy to freeze for, and one
    that waits for it refuses, as its first read saw no freeze, and thaws when run again. A
    record of `migrating` at the copy's epoch is kept, so a run after a stop freezes once.
    The fence's grants are checked first, so a mover that could not lock Loom's user freezes
    nothing. Answers the record."""
    from server.core import pg_profile

    deployment = copy.deployment_id
    with _answered("what the mover may do"):
        cluster = await replica_cluster(ch)
        await _check_mover_grants(ch, _user_grants(cluster) + [_RECORD_GRANT], "--apply")
    with _answered("the read of its authority record"):
        recorded = await pg_profile.ch_record_if_migrated(ch, warn=False)
    if recorded is None:
        raise Refused("this ClickHouse records no authority")
    if str(recorded["deployment_id"]) != deployment:
        raise Refused(
            f"ClickHouse records deployment {recorded['deployment_id']}, not {deployment}"
        )
    if recorded["authority"] == "migrating":
        async with pg.dedicated() as conn:
            await _check_held(conn, copy)
            _check_own_freeze((await _copy_row(conn, copy.copy_id)).get("frozen_epoch"), recorded)
        return dict(recorded)
    if recorded["authority"] != "clickhouse":
        raise Refused(f"this deployment's memory authority is already {recorded['authority']}")
    epoch = int(recorded["epoch"]) + 1
    async with pg.dedicated() as conn, conn.transaction():
        await _check_held(conn, copy)
        await conn.execute(
            "UPDATE loom.authority_mover_copy SET frozen_epoch = $2 WHERE copy_id = $1",
            copy.copy_id,
            epoch,
        )
    async with pg.dedicated() as conn, conn.transaction():
        # The insert's two reads first and its one retry, as for the marker (`mark`).
        await conn.execute(_IDLE_BOUND.format(ms=pg.idle_across_ch_ms(reads=2, writes=2)))
        await _check_held(conn, copy)
        with _answered("the write of `migrating`"):
            await pg_profile.write_ch_record(ch, "migrating", epoch, deployment, quorum=True)
    with _answered("the read of `migrating`"):
        frozen = await pg_profile.ch_record_if_migrated(ch, warn=False)
    if (
        frozen is None
        or frozen["authority"] != "migrating"
        or int(frozen["epoch"]) != epoch
        or str(frozen["deployment_id"]) != deployment
    ):
        raise Refused(
            "ClickHouse does not read back the `migrating` record just written: run the "
            "command again"
        )
    return dict(frozen)


# The columns of `system.users` that say where a user may connect from, each a set
# ClickHouse lists in an order of its own, and the `HOST` keyword that sets each.
HOST_LISTS = {
    "host_ip": "IP",
    "host_names": "NAME",
    "host_names_regexp": "REGEXP",
    "host_names_like": "LIKE",
}
Hosts = Mapping[str, tuple[str, ...]]
NO_HOSTS: Hosts = dict.fromkeys(HOST_LISTS, ())


@dataclass(frozen=True)
class Fence:
    """Loom's ClickHouse user and where it could connect from before the fence locked it,
    recorded on the copy's row before the lock: lifting the fence gives back these."""

    user: str
    hosts: Hosts


_USERS = (
    "SELECT hostName() AS h, count() AS n, "
    + ", ".join(f"any({c}) AS {c}" for c in HOST_LISTS)
    + " FROM system.users WHERE name = {u:String}"
)


async def _host_lists(ch: Any, cluster: str, user: str) -> dict[str, Hosts | None]:
    """Where `user` may connect from on every server, by host name, None on a server without
    it: through `clusterAllReplicas` on `cluster`, where every server must answer under its
    own host name, else on the connected server."""
    with _answered(f"where {user} may connect from"):
        rows = await _every_server(ch, cluster, _USERS, {"u": user})
    _one_host_name_each(cluster, [str(r["h"]) for r in rows])
    return {
        str(r["h"]): {c: tuple(sorted(r[c])) for c in HOST_LISTS} if int(r["n"]) else None
        for r in rows
    }


def _literal(text: str) -> str:
    return "'" + text.replace("\\", "\\\\").replace("'", "\\'") + "'"


def hosts_statement(user: str, hosts: Hosts, cluster: str) -> str:
    """`ALTER USER … HOST …` giving `user` exactly the host lists `hosts`, on every server
    of `cluster`: none at all when every list is empty."""
    on = f" ON CLUSTER {cell_ch.quote(cluster)}" if cluster else ""
    return f"ALTER USER {cell_ch.quote(user)}{on} HOST {_host_clause(hosts)}"


def _host_clause(hosts: Hosts) -> str:
    """The `HOST` clause that sets exactly the host lists `hosts`."""
    allowed = [f"{kw} {_literal(h)}" for c, kw in HOST_LISTS.items() for h in hosts[c]]
    return ", ".join(allowed) or "NONE"


async def _set_hosts(ch: Any, cluster: str, user: str, hosts: Hosts) -> None:
    """Give `user` the host lists `hosts` on every server, which must each take it."""
    sql = hosts_statement(user, hosts, cluster)
    with _answered(f"`{sql}`"):
        await ch.execute(
            sql, settings={"distributed_ddl_output_mode": "throw"} if cluster else None
        )


# The whole row: a copy that a pass of an earlier build bound has no fence columns yet, and
# no fence or freeze, until a pass or `--apply` of this build runs the Postgres migrations.
_COPY_ROW = "SELECT to_jsonb(c) AS r FROM loom.authority_mover_copy c WHERE c.copy_id = $1"


async def _copy_row(conn: Any, copy_id: str) -> dict[str, Any]:
    """The row of the copy `copy_id`, {} when there is none."""
    row = await conn.fetchrow(_COPY_ROW, copy_id)
    return dict(row["r"]) if row is not None else {}


def _fence_of(row: Mapping[str, Any]) -> Fence | None:
    """The fence recorded on the copy's row `row`, if any."""
    if row.get("fenced_user") is None:
        return None
    return Fence(str(row["fenced_user"]), {c: tuple(row["fenced_hosts"][c]) for c in HOST_LISTS})


async def fence_record(conn: Any, copy_id: str) -> Fence | None:
    """The fence recorded on the row of the copy `copy_id`, if any."""
    return _fence_of(await _copy_row(conn, copy_id))


def _check_own_freeze(frozen_epoch: int | None, recorded: Mapping[str, Any]) -> None:
    """Refuse a `migrating` record `recorded` at another epoch than the copy's freeze,
    `frozen_epoch`: another Postgres's `--apply` wrote it, and only that Postgres undoes it.
    """
    if frozen_epoch != int(recorded["epoch"]):
        raise Refused(
            f"ClickHouse records `migrating` at epoch {recorded['epoch']}, which this "
            "Postgres's copy did not write: point LOOM_PG_DSN at the Postgres whose "
            "`--apply` froze the deployment"
        )


async def fence(ch: Any, copy: authority_copy.Marker, loom_user: str) -> Fence:
    """`--apply` step 2 (the model's `fence_lock` and `fence_verify`): record on the copy's
    row where Loom's ClickHouse user can connect from, in a transaction of its own, then
    lock it (`HOST NONE`) on every server, check as the mover that no server lets it
    connect, then record ClickHouse's time once the lock held. Its grants stay: a locked
    user cannot log in, and every Loom client logs in again for each statement over HTTP. A
    statement already running, or a native-protocol session already open, is for the fence
    wait and the switch to rule out. The record commits before the lock and is never
    overwritten, so whatever stops the lock (a timeout, a lost commit, an interrupt),
    `--abort` gives back the lists the user had before it, and a run again locks with those.
    The freeze checked the mover's grants. The caller holds `pass_lock`."""
    with _answered("which servers it runs on"):
        cluster = await replica_cluster(ch)
        await _check_cluster_login(ch, cluster, loom_user)
    recorded = await _record_fence(ch, copy, loom_user, cluster)
    async with pg.dedicated() as conn, conn.transaction():
        # The record held `FOR SHARE` until the lock is set, as `mark` holds it for the
        # marker: an `--abort` that took it first leaves no copy to fence, and one that
        # waits for it refuses, as its first read saw no fence, and lifts it when run again.
        # The client reads the schema guard's ledger before the statement.
        await conn.execute(_IDLE_BOUND.format(ms=pg.idle_across_ch_ms(reads=1, ddls=1)))
        await _check_held(conn, copy)
        await _set_hosts(ch, cluster, loom_user, NO_HOSTS)
    if unlocked := [
        h for h, hosts in (await _host_lists(ch, cluster, loom_user)).items() if hosts != NO_HOSTS
    ]:
        raise Refused(
            f"the fence on {loom_user} does not hold: {', '.join(unlocked)} still let it "
            "connect, or have no such user"
        )
    with _answered("the time the lock held from"):
        row = await ch.query_one(
            f"SELECT toUnixTimestamp64Micro(now64(6)) AS us SETTINGS {WHOLE_SETTINGS}"
        )
    assert row is not None  # a constant answers one row
    async with pg.dedicated() as conn, conn.transaction():
        await _check_held(conn, copy)
        await conn.execute(
            "UPDATE loom.authority_mover_copy SET fenced_at = $2 "
            "WHERE copy_id = $1 AND fenced_at IS NULL",
            copy.copy_id,
            datetime.fromtimestamp(int(row["us"]) / 1e6, UTC),
        )
    return recorded


async def _record_fence(
    ch: Any, copy: authority_copy.Marker, loom_user: str, cluster: str
) -> Fence:
    """The fence recorded on the copy's row, recording it first when there is none: where
    `loom_user` can connect from, the same on every server. A record already there, from a
    run that stopped, is kept."""
    async with pg.dedicated() as conn, conn.transaction():
        await _check_held(conn, copy)
        recorded = await fence_record(conn, copy.copy_id)
    if recorded is None:
        hosts = await _lockable_hosts(ch, cluster, loom_user)
        async with pg.dedicated() as conn, conn.transaction():
            await _check_held(conn, copy)
            # Only where none is recorded: the first record stays.
            await conn.execute(
                "UPDATE loom.authority_mover_copy SET fenced_user = $2, fenced_hosts = $3 "
                "WHERE copy_id = $1 AND fenced_user IS NULL",
                copy.copy_id,
                loom_user,
                {c: list(hosts[c]) for c in HOST_LISTS},
            )
            recorded = await fence_record(conn, copy.copy_id)
    assert recorded is not None  # recorded above, and only `--abort` deletes it
    if recorded.user != loom_user:
        raise Refused(f"this Postgres records the fence of {recorded.user}, not of {loom_user}")
    return recorded


async def _lockable_hosts(ch: Any, cluster: str, user: str) -> Hosts:
    """Where `user` can connect from, the same on every server, once ClickHouse took the
    statement that gives those lists back and left them as they were: a list it prints in a
    form it does not parse back refuses here, before the lock, not in `--abort`."""
    servers = await _host_lists(ch, cluster, user)
    found = {h: hosts for h, hosts in servers.items() if hosts is not None}
    if missing := sorted(servers.keys() - found.keys()):
        raise Refused(f"ClickHouse has no user {user} on {', '.join(missing)}")
    if len({tuple(sorted(hosts.items())) for hosts in found.values()}) > 1:
        raise Refused(f"{user}'s host list differs between {', '.join(found)}: make them equal")
    hosts = next(iter(found.values()))
    if hosts == NO_HOSTS:
        raise Refused(
            f"{user} may connect from no host, as the fence leaves it: give it back the host "
            "lists it had before"
        )
    await _set_hosts(ch, cluster, user, hosts)
    if (again := await _host_lists(ch, cluster, user)) != servers:
        changed = sorted(h for h in servers if again.get(h) != servers[h])
        raise Refused(
            f"giving {user} its own host lists again changed them on {', '.join(changed)}, so "
            f"the fence could not give them back; ClickHouse listed them as HOST "
            f"{_host_clause(hosts)}: set them so that ClickHouse lists them as they were set"
        )
    return hosts


async def lift(ch: Any, fence: Fence, cluster: str) -> None:
    """Give Loom's ClickHouse user back the host lists `fence` recorded, on every server of
    `cluster` (`replica_cluster`; the model's `abort_grant_back`), then check them on every
    server. The record stays; the caller deletes it with the copy's row."""
    await _set_hosts(ch, cluster, fence.user, fence.hosts)
    wanted = {c: tuple(sorted(fence.hosts[c])) for c in HOST_LISTS}
    if wrong := [
        h for h, hosts in (await _host_lists(ch, cluster, fence.user)).items() if hosts != wanted
    ]:
        raise Refused(
            f"{fence.user}'s host list on {', '.join(wrong)} is not the one the fence "
            "recorded: run --abort again"
        )


# ---- --abort ----------------------------------------------------------------------------


# What `--abort` empties: every table a pass, the window or the switch fills, and
# `memory_deliveries`, empty before the switch, which a TRUNCATE of the revisions its rows
# reference must name too. The copy's id (`authority_mover_copy`) goes last, so a run that
# stopped knows its Postgres again.
ABORT_TABLES = tuple(
    t
    for t, c in authority_copy.TABLE_CLASSES.items()
    if c.startswith("copied") or c == "derived at the switch"
) + ("authority_mover_scopes", "memory_deliveries")

# Which of the tables `$1` names exist in `loom`, in its order.
_EXISTING = (
    "SELECT coalesce(array_agg(t ORDER BY o), '{}') "
    "FROM unnest($1::text[]) WITH ORDINALITY AS u(t, o) "
    "WHERE to_regclass('loom.' || t) IS NOT NULL"
)

# How long `--abort` waits for every replica to stop reading the marker it deleted.
# not a setting: a bound on one command-line run, not on serving
UNMARK_WAIT_S = 60.0
# How long `--abort`'s TRUNCATE waits for a session outside Loom that holds a table of the
# copy (a dump, an open query), while every erasure step, redaction and org deletion waits
# on the record it holds.
# not a setting: a bound on one command-line run, not on serving
EMPTY_LOCK_WAIT_S = 5

# What a ClickHouse statement of the mover that is not answered raises: ClickHouse's error,
# or the client's own when the statement runs past its deadline, the server is gone, or the
# pool or the server's memory stays busy.
_UNANSWERED = (DatabaseError, BackendTimeoutError, BackendUnavailableError, OverloadedError)


def _check_abortable(held: Mapping[str, Any] | None, deployment: str) -> None:
    if held is not None and (
        held["authority"] not in ("migrating", authority_copy.ABORTING)
        or held["deployment_id"] != deployment
    ):
        raise Refused(
            f"this Postgres records {held['authority']} for deployment "
            f"{held['deployment_id']}: there is no pre-copy of {deployment} to undo"
        )


@dataclass(frozen=True)
class Aborted:
    """What an `--abort` undid: the copy, the user whose fence it lifted, and the epoch at
    which ClickHouse records `clickhouse` again after `--apply`'s freeze."""

    copy_id: str
    lifted: str | None = None
    thawed_at: int | None = None


async def abort(ch: Any, ch_authority: Mapping[str, Any]) -> Aborted | None:
    """Undo the pre-copy this Postgres holds, None when it holds none: empty the copy and
    record `aborting` in one transaction, then delete the copy's marker and wait until no
    replica reads it, then give Loom's ClickHouse user back the host lists the fence
    recorded, then record `clickhouse` again if `--apply` froze it, then drop the copy's
    row, its id and fence with it, and the record. The copy goes before the marker, so no
    erasure, redaction or org deletion skips a copy that holds memory; between the two their
    steps fail and retry. Each step can run again: a run that stopped resumes from what it
    finds, and the record still names the deployment. Once it reads `aborting`, what is left
    in ClickHouse is the marker rows naming the copy's id, a random one, which only the copy
    this Postgres held can have written; the run again deletes those whatever else
    ClickHouse marks by then. The caller holds `pass_lock`."""
    set_query_tag("authority.migrate.abort")
    deployment = str(ch_authority["deployment_id"])
    held = None
    async with pg.connection() as conn:
        if await conn.fetchval("SELECT to_regclass('loom.authority') IS NOT NULL"):
            held = await conn.fetchrow(_HELD)
            _check_abortable(held, deployment)
        held_copy = await authority_copy.copy_id(conn)
        row = await _copy_row(conn, held_copy) if held_copy else {}
    # Not for a run that stopped after the copy emptied: a first pass on another Postgres
    # may have marked its own copy since, and this run deletes only its own.
    try:
        if held is None or held["authority"] != authority_copy.ABORTING:
            marked = await one_marker(ch, own=held_copy)
            if marked is not None and marked.deployment_id != deployment:
                raise Refused(f"ClickHouse marks a pre-copy of deployment {marked.deployment_id}")
            _check_copy(held_copy, marked)
        if held_copy is None:
            if ch_authority["authority"] == "migrating":
                raise Refused(
                    "ClickHouse records `migrating`, and this Postgres holds no pre-copy: "
                    "point LOOM_PG_DSN at the Postgres `--apply` froze the deployment for"
                )
            return None
        if ch_authority["authority"] == "migrating":
            _check_own_freeze(row.get("frozen_epoch"), ch_authority)
        # Before the copy empties: the wait reads every replica through it.
        cluster = await replica_cluster(ch)
        grants = [_DELETE_GRANT] + ([_REMOTE_GRANT] if cluster else [])
        if _fence_of(row):
            grants += _user_grants(cluster)
        if row.get("frozen_epoch") is not None:
            grants.append(_RECORD_GRANT)
        await _check_mover_grants(ch, grants, "--abort")
        # The wait's own read, once: a replica down, or a login the replicas refuse (a
        # Replicated database's cluster credentials), refuses here, with nothing changed.
        sql, params = _unmarked_read(held_copy, cluster)
        await ch.query_all(sql, params=params)
        # The marker's delete itself, of a copy id no row holds: a profile or a replica that
        # would refuse it (read-only, without its Keeper session) refuses here, with nothing
        # changed, not after the copy emptied.
        await authority_copy.unmark(ch, "")
    except _UNANSWERED as e:
        raise Refused(
            f"ClickHouse refused or did not answer ({error_line(e)}), and nothing was "
            "changed: fix what the error names, or wait until it answers, then run --abort "
            "again"
        ) from e
    # With no statement timeout: it waits for a removal from the copy (an erasure's, a
    # redaction's or an org deletion's) to commit.
    fenced = await _empty_copy(ch, ch_authority, deployment, held_copy, row)
    # Whether or not the read above saw it: a pass that lost its lock may have marked the
    # copy since (`mark` holds the record until it has), and on several replicas a row short
    # of its quorum is one the wait reads and `marker` does not.
    try:
        await authority_copy.unmark(ch, held_copy)
    except _UNANSWERED as e:
        # A replica down, read-only or with no Keeper session since the check: the delete
        # may have reached some replicas or none, and a run again sends it again.
        raise Refused(
            f"the marker of {held_copy} was not deleted on every replica ({error_line(e)}): "
            "fix what the error names, or wait until ClickHouse answers, then run --abort "
            "again"
        ) from e
    # Also when a run that stopped deleted the marker: the wait may be what stopped it.
    await _wait_unmarked(ch, held_copy, cluster)
    # The fence before the record: a deployment that boots on `clickhouse` again must find
    # its user able to connect.
    if fenced is not None:
        await lift(ch, fenced, cluster)
    thawed_at = await _thaw(ch, deployment, row.get("frozen_epoch"))
    async with pg.dedicated() as conn, conn.transaction():
        await conn.execute("DELETE FROM loom.authority_mover_copy WHERE copy_id = $1", held_copy)
        await conn.execute(
            f"DELETE FROM loom.authority WHERE authority = '{authority_copy.ABORTING}'"
        )
    return Aborted(held_copy, fenced.user if fenced else None, thawed_at)


async def _empty_copy(
    ch: Any,
    ch_authority: Mapping[str, Any],
    deployment: str,
    held_copy: str,
    row: Mapping[str, Any],
) -> Fence | None:
    """Empty `held_copy` and record `aborting`, or refuse with nothing changed. The fence
    the row recorded, for the lift after the marker is gone."""
    import asyncpg

    fenced = _fence_of(row)
    try:
        async with pg.dedicated() as conn, conn.transaction():
            # Whatever the role sets: only the TRUNCATE's wait below is bounded.
            await conn.execute("SET LOCAL lock_timeout = 0")
            # The record first, as a removal from the copy and a pass's transaction take it
            # FOR SHARE before the tables: neither waits on the other's locks, and a pass
            # that lost its lock finds no `migrating` record once this commits.
            _check_abortable(await conn.fetchrow(_HELD + " FOR UPDATE"), deployment)
            # An `--abort` beside this one, its lock gone with its session, may have
            # finished this copy since the read above, and a `--precopy` bound another.
            if (now := await authority_copy.copy_id(conn)) != held_copy:
                raise Refused(
                    f"this Postgres holds the pre-copy {now or 'none'} now, not {held_copy}: "
                    "another `loom authority migrate` ran beside this one; run --abort again"
                )
            # Under the record's lock: the grant check and the thaw were judged from the
            # read above, so a freeze or a fence `--apply` recorded since refuses.
            locked = await _copy_row(conn, held_copy)
            if (_fence_of(locked), locked.get("frozen_epoch")) != (
                _fence_of(row),
                row.get("frozen_epoch"),
            ):
                raise Refused(
                    f"`--apply` froze or fenced the pre-copy {held_copy} while this run read "
                    "it, and nothing was changed: run --abort again"
                )
            # The snapshot was taken before the pass lock. When it was not already
            # `migrating`, a freeze on another Postgres can land while this run waits
            # for the record; that freeze is not this copy's row.
            if ch_authority["authority"] != "migrating":
                from server.core import pg_profile

                with _answered("the read of its authority record"):
                    live = await pg_profile.ch_record_if_migrated(ch, warn=False)
                if live is not None and live["authority"] == "migrating":
                    _check_own_freeze(locked.get("frozen_epoch"), live)
            # The tables that exist: a Postgres an earlier build bound lacks the later ones,
            # which hold nothing to undo. No migration runs here, which could build an index
            # on a full copy, or fail on a full disk, before the copy empties.
            tables = await conn.fetchval(_EXISTING, list(ABORT_TABLES))
            await conn.execute(f"SET LOCAL lock_timeout = '{EMPTY_LOCK_WAIT_S}s'")
            await conn.execute("TRUNCATE " + ", ".join(f"loom.{t}" for t in tables))
            await conn.execute(f"UPDATE loom.authority SET authority = '{authority_copy.ABORTING}'")
    except asyncpg.exceptions.LockNotAvailableError as e:
        raise Refused(
            f"another session (a dump, an open query) held a table of the pre-copy "
            f"{held_copy} past {EMPTY_LOCK_WAIT_S} s ({error_line(e)}), and nothing was changed: "
            "end it and run --abort again"
        ) from e
    return fenced


async def _thaw(ch: Any, deployment: str, frozen_epoch: int | None) -> int | None:
    """Undo the freeze the copy's row records at `frozen_epoch`, if any: record `clickhouse`
    at the epoch after it, and answer that epoch, so the deployment boots on the ClickHouse
    authority again. It writes also while ClickHouse still reads the record from before the
    freeze: a freeze whose write did not answer can land later, and the later epoch outranks
    it. A record above the freeze is a run before's thaw."""
    from server.core import pg_profile

    if frozen_epoch is None:
        return None
    with _answered("the read of its authority record"):
        recorded = await pg_profile.ch_record_if_migrated(ch, warn=False)
    if recorded is not None and recorded["authority"] == "migrating":
        _check_own_freeze(frozen_epoch, recorded)
    elif recorded is not None and int(recorded["epoch"]) > frozen_epoch:
        return None
    epoch = frozen_epoch + 1
    with _answered("the write of `clickhouse`"):
        await pg_profile.write_ch_record(ch, "clickhouse", epoch, deployment, quorum=True)
    with _answered("the read of `clickhouse`"):
        thawed = await pg_profile.ch_record_if_migrated(ch, warn=False)
    if thawed is None or thawed["authority"] != "clickhouse" or int(thawed["epoch"]) < epoch:
        raise Refused(
            "ClickHouse does not read back the `clickhouse` record just written: run --abort again"
        )
    return epoch


# The marker's delete, which `--abort` needs, and on several replicas the reads through
# `clusterAllReplicas`, which `--abort`'s wait and `--precopy`'s check of Loom's user need.
_DELETE_GRANT = f"ALTER DELETE ON {authority_copy.MARKER}"
_REMOTE_GRANT = "READ ON REMOTE"
# ClickHouse's authority record, which `--apply`'s freeze and `--abort`'s thaw write.
_RECORD_GRANT = "INSERT ON loom.storage_authority"


def _user_grants(cluster: str) -> list[str]:
    """What locking Loom's user and giving its hosts back needs: ALTER USER, and on a
    cluster the right to run it ON CLUSTER."""
    return ["ALTER USER ON *.*"] + (["CLUSTER ON *.*"] if cluster else [])


async def _check_mover_grants(ch: Any, grants: list[str], command: str) -> None:
    """Refuse a mover user that lacks one of `grants`, before `command` changes anything:
    `--abort` would otherwise empty the copy and stop with the marker left or the user
    locked, and every erasure, redaction and org deletion would fail until the grant and a
    run again; `--apply` would freeze the deployment, then fail to lock Loom's user or lock
    one it could not give its hosts back; `--precopy` would fail on its first read of
    another replica."""
    missing = []
    for grant in grants:
        # Its one result column has no name, so it is read as text.
        if (await ch.raw_bytes(f"CHECK GRANT {grant}")).strip() != b"1":
            # As the client sends it: in the configured database.
            missing.append(ch_names.qualify(grant))
    if missing:
        raise Refused(
            f"the mover's ClickHouse user lacks {' and '.join(missing)}, which {command} "
            f"needs, and nothing was changed: grant what it lacks and run {command} again"
        )


async def one_marker(ch: Any, own: str | None = None) -> authority_copy.Marker | None:
    """The pre-copy ClickHouse marks, refusing when it marks several, unless one of them is
    the copy `own`: `--abort` undoes it and leaves the others, as erasures, redactions and
    org deletions fail closed while ClickHouse marks two anyway."""
    try:
        return await authority_copy.marker(ch)
    except authority_copy.TwoMarkers as e:
        if mine := [m for m in e.marked if m.copy_id == own]:
            return mine[0]
        raise Refused(str(e)) from e


async def replica_cluster(ch: Any) -> str:
    """The cluster to read every replica through: the configured one on several servers,
    else the one a Replicated database is named after, else '' (the connected server alone).
    """
    topology = await cell_ch.read_topology(ch, tag=current_query_tag())  # the command's
    if topology.multi:
        return topology.cluster
    row = await ch.query_one(
        "SELECT name FROM system.databases WHERE name = currentDatabase() "
        f"AND engine = 'Replicated' SETTINGS {WHOLE_SETTINGS}"
    )
    return str(row["name"]) if row else ""


def _unmarked_read(copy_id: str, cluster: str) -> tuple[str, dict[str, str]]:
    """The wait's read: the replicas of `cluster` (`replica_cluster`), or the connected
    server alone, that read the marker of `copy_id`."""
    where = "WHERE copy_id = {copy:String} "
    if cluster:
        sql = (
            "SELECT DISTINCT hostName() AS h "
            f"FROM clusterAllReplicas({{c:String}}, {authority_copy.MARKER}) "
            + where
            + cell_ch.CLUSTER_SQL
        )
    else:
        sql = (
            f"SELECT DISTINCT hostName() AS h FROM {authority_copy.MARKER} {where}"
            f"SETTINGS select_sequential_consistency = 1, {WHOLE_SETTINGS}"
        )
    return sql, {"c": cluster, "copy": copy_id}


async def _wait_unmarked(ch: Any, copy_id: str, cluster: str) -> None:
    """Wait until no replica of `cluster` (`replica_cluster`) reads the marker of `copy_id`:
    one that still does sends its erasures, redactions and org deletions to a copy that is
    gone, and they fail until it catches up."""
    sql, params = _unmarked_read(copy_id, cluster)
    deadline = time.monotonic() + UNMARK_WAIT_S
    while hosts := await _marked_on(ch, sql, params):
        if time.monotonic() > deadline:
            raise Refused(
                f"{', '.join(hosts)} still read the marker of {copy_id} after "
                f"{UNMARK_WAIT_S:.0f} s, and their erasures, redactions and org deletions fail "
                "until they catch up: run --abort again"
            )
        await asyncio.sleep(1.0)


async def _marked_on(ch: Any, sql: str, params: dict[str, str]) -> list[str]:
    """The replicas that still read the marker; a replica that does not answer refuses,
    since it may read it still."""
    try:
        rows = await ch.query_all(sql, params=params)
    except _UNANSWERED as e:
        raise Refused(
            f"a replica did not answer whether it still reads the marker of {params['copy']} "
            f"({error_line(e)}): fix what the error names, or wait until ClickHouse answers, "
            "then run --abort again"
        ) from e
    return sorted(str(r["h"]) for r in rows)
