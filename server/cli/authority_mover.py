"""`loom authority migrate`'s pre-copy: the preconditions, the scope fingerprint and the
copy of a scope's memory heads and revisions from ClickHouse into Postgres
(docs/architecture/authority-migration.md).

A scope, one `(org, namespace)`, is the copy unit. Copying it deletes its Postgres rows and
inserts them again from ClickHouse, in one Postgres transaction. A pass copies only the
scopes whose ClickHouse fingerprint changed since their last copy. The fingerprint
recorded for a scope is the one computed before its copy read, so a write landing
between them shows on the next pass."""

from __future__ import annotations

import asyncio
import hashlib
import json
import logging
import math
import re
import time
from collections.abc import AsyncIterator, Awaitable, Callable, Mapping
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from typing import Any
from uuid import UUID, uuid4

from server.core import authority_copy, pg, usage_counters
from server.core.ch import as_analyst, set_query_tag, statement_timeout
from server.core.errors import ValidationError
from server.memory.store import pg_memory
from server.memory.store.rows import MEMORY_PERSISTED_COLS, parse_memory_value
from server.settings import settings

log = logging.getLogger(__name__)

# The ClickHouse tables whose content must never expire: a TTL there would delete
# ClickHouse's rows alone once Postgres holds them.
CONTENT_TABLES = ("memory", "memory_versions", "documents")

# The ClickHouse tables the pre-copy fingerprints, each with the columns that identify a
# row within a scope and the small columns its hash covers: no content bytes. A
# redaction's rewrite sets `redacted_at` and changes `value_len`.
_IDENTITY = "agent, user_id, session_id, memory_key"
_SMALL = (
    "memory_id, version, content_sha256, tombstoned_at, redacted_at, redaction_reason, "
    "status, expires_at, updated_at, pinned, memory_type, actor, source_class, value_len"
)
# The fingerprint's form, which prefixes each recorded one: a partition holding one in
# another form is read again even when its part set did not change.
FORM = "f1"
FINGERPRINTED: Mapping[str, str] = {
    "memory": _IDENTITY,
    "memory_versions": f"{_IDENTITY}, version",
}

# Rows per ClickHouse page and Postgres batch, which bounds the mover's memory.
# not a setting: a bound on one command-line run, not on serving
PAGE_ROWS = 1000
VERIFY_TRIES = 3  # a scope failing verification this many times in a row stops the run
# Between tries of a torn read: a replica's fetch of the revision's part.
# not a setting: a pause of one command-line run, not of serving
TORN_WAIT_S = 30.0
HEADROOM = 1.3  # the sizing estimate's margin over the bytes ClickHouse reports

# A migrated revision's commit record: it was not committed through Postgres.
MIGRATED_AUDIT = {"migrated": True}


class Refused(Exception):
    """A precondition does not hold: the mover writes nothing more and says why."""


Scope = tuple[str, str]


# ---- preconditions ----------------------------------------------------------------------


async def ch_record(ch: Any) -> dict[str, Any]:
    """ClickHouse's recorded authority, which must be `clickhouse` for a pre-copy."""
    from server.core import pg_profile

    ch_authority = await pg_profile.ch_record_if_migrated(ch, warn=False)
    if ch_authority is None:
        raise Refused(
            "this ClickHouse records no authority: boot the deployment once with "
            "LOOM_BOOT_MIGRATE on before moving it"
        )
    if ch_authority["authority"] == "migrating":
        raise Refused(
            "ClickHouse records `migrating`: the switch has begun; finish it with "
            "`loom authority migrate --apply`, or undo it with `--abort`"
        )
    if ch_authority["authority"] != "clickhouse":
        raise Refused(f"this deployment's memory authority is already {ch_authority['authority']}")
    return ch_authority


def check_settings() -> None:
    if pg.enabled():
        raise Refused("run the mover with the deployment's LOOM_STORAGE_AUTHORITY=clickhouse")
    if not settings.pg_dsn:
        raise Refused("LOOM_PG_DSN must name the Postgres that will hold the memory")
    if not 0 < settings.ch_timeout_read_s < math.inf:
        raise Refused(
            "LOOM_CH_TIMEOUT_READ_S must bound ClickHouse reads: it bounds how long a copy "
            "that stopped holds the org lock erasures and redactions wait on"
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
        "WHERE database = currentDatabase() AND name IN {names:Array(String)}",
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


# Global privileges that let a user grant privileges or roles, itself included.
_GRANTS_ACCESS = ("ALL", "ACCESS MANAGEMENT", "ROLE ADMIN")


async def check_fenceable(ch: Any, loom_user: str) -> None:
    """Loom's ClickHouse user can be fenced by a revoke: SQL-managed, no access
    management, its `loom` privileges held directly, and not the mover's own user."""
    mover = await ch.query_one("SELECT currentUser() AS u")
    if mover["u"] == loom_user:
        raise Refused(
            f"the mover runs as {loom_user}, the user it fences: give it a ClickHouse user of "
            "its own"
        )
    user = await ch.query_one(
        "SELECT storage FROM system.users WHERE name = {u:String}", params={"u": loom_user}
    )
    if user is None:
        raise Refused(f"ClickHouse has no user {loom_user}")
    if user["storage"] == "users_xml":
        raise Refused(f"{loom_user} is defined in XML, where a REVOKE cannot fence it")
    grants = await ch.query_all(
        "SELECT access_type, database, database = currentDatabase() AS own "
        "FROM system.grants WHERE user_name = {u:String} AND NOT is_partial_revoke",
        params={"u": loom_user},
    )
    if any(g["database"] is None and g["access_type"] in _GRANTS_ACCESS for g in grants):
        raise Refused(f"{loom_user} can manage access, so it could grant itself back")
    # `ch-setup` grants `CURRENT GRANTS ON loom.*`, which ClickHouse lists as `ALL`
    # there: a REVOKE of INSERT on one table still fences it (a partial revoke).
    if not any(
        g["access_type"] in ("INSERT", "ALL") and (g["database"] is None or g["own"])
        for g in grants
    ):
        raise Refused(
            f"{loom_user} holds no INSERT directly; a privilege through a role is not fenced"
        )
    roles = await ch.query_one(
        "SELECT count() AS n FROM system.role_grants WHERE user_name = {u:String}",
        params={"u": loom_user},
    )
    if roles and int(roles["n"]):
        # A REVOKE from the user leaves a role's privileges, nested ones included.
        raise Refused(f"{loom_user} holds roles, whose privileges a REVOKE does not fence")


async def check_next_user(ch: Any, loom_user: str, next_user: str, password: str) -> None:
    """The ClickHouse user the deployment starts on after the switch: SQL-managed, neither
    the user `--apply` fences nor the mover's own, and it connects and can write memory."""
    mover = await ch.query_one("SELECT currentUser() AS u")
    if next_user in (loom_user, mover["u"]):
        raise Refused(
            f"the next user, {next_user}, must be a user of its own: --apply fences "
            f"{loom_user} and the mover runs as {mover['u']}"
        )
    user = await ch.query_one(
        "SELECT storage FROM system.users WHERE name = {u:String}", params={"u": next_user}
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


# The ClickHouse migration whose marker an erasure and a redaction read to reach the copy.
COPY_MIGRATION = 162


async def check_live_builds(ch: Any) -> None:
    """Every live process sharing this ClickHouse runs a build that reaches the copy from
    its erasures and redactions: one before the marker's migration leaves erased content
    in the copy (docs/architecture/rolling-upgrades.md, rule 140)."""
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
            f"erasures do not reach the copy: {', '.join(old)}; roll this build out first"
        )


async def check_capacity(ch: Any, capacity_gb: float) -> int:
    """The bytes Postgres will hold, estimated from ClickHouse's uncompressed bytes,
    refused past the operator's capacity with headroom."""
    row = await ch.query_one(
        "SELECT sum(data_uncompressed_bytes) AS b FROM system.parts "
        "WHERE database = currentDatabase() AND active AND table IN {t:Array(String)}",
        params={"t": list(FINGERPRINTED)},
    )
    estimate = int(row["b"] or 0)
    if estimate * HEADROOM > capacity_gb * 1e9:
        raise Refused(
            f"the estimate, {estimate / 1e9:.1f} GB, with {HEADROOM - 1:.0%} headroom exceeds "
            f"--pg-capacity-gb {capacity_gb:g}: one Postgres primary cannot hold this deployment"
        )
    return estimate


_HELD = "SELECT authority, deployment_id FROM loom.authority"


# A head or a revision: a copy can hold revisions whose head it left out.
_ANY_MEMORY = (
    "SELECT 1 FROM loom.memory_current UNION ALL SELECT 1 FROM loom.memory_revisions LIMIT 1"
)


async def _check_binding(
    held: Mapping[str, Any] | None, deployment: str, fetchval: Callable[..., Awaitable[Any]]
) -> None:
    """Refuse a Postgres bound to anything but this mover's copy of `deployment`, and
    one holding memory with no record."""
    if held is None:
        if await fetchval("SELECT to_regclass('loom.memory_current') IS NOT NULL") and (
            await fetchval(_ANY_MEMORY)
        ):
            raise Refused("this Postgres holds memory and records no authority: name an empty one")
        return
    if held["authority"] != "migrating" or held["deployment_id"] != deployment:
        raise Refused(
            f"this Postgres records {held['authority']} for deployment {held['deployment_id']}, "
            f"not this mover's copy of {deployment}"
        )


def _check_copy(held: str | None, marked: authority_copy.Marker | None) -> None:
    """Refuse a Postgres that is not the copy ClickHouse marks: the erasures reach only
    that one."""
    if marked is not None and held != marked.copy_id:
        raise Refused(
            f"ClickHouse marks the pre-copy {marked.copy_id}, and this Postgres holds "
            f"{held or 'none'}: point LOOM_PG_DSN at the Postgres that holds it"
        )


async def _check_unmarked(held: str | None, marked: authority_copy.Marker | None) -> None:
    """Refuse a Postgres holding a copy with memory that ClickHouse marks no more: an
    erasure since the marker went did not reach it. A copy with no memory yet is the
    one a pass bound before it could mark it."""
    if marked is None and held is not None and await pg.fetchval(_ANY_MEMORY):
        raise Refused(
            f"this Postgres holds the pre-copy {held} with memory, and ClickHouse marks no "
            "pre-copy: erasures since the marker went did not reach it; start from an empty "
            "Postgres"
        )


async def bind_postgres(
    ch_authority: Mapping[str, Any], marked: authority_copy.Marker | None
) -> authority_copy.Marker:
    """Bind this Postgres to the deployment and return the copy it holds: absent and
    empty, it records `migrating` with the deployment's id and draws a copy id; holding
    a record, that record must be this mover's own, and its copy the one ClickHouse
    marks (`marked`). A record, memory or copy already there is checked before the
    Postgres migrations run, so a wrong LOOM_PG_DSN changes nothing."""
    from server.core.schema import pg_migrate

    deployment = str(ch_authority["deployment_id"])
    if marked is not None and marked.deployment_id != deployment:
        raise Refused(f"ClickHouse marks a pre-copy of deployment {marked.deployment_id}")
    if await pg.fetchval("SELECT to_regclass('loom.authority') IS NOT NULL"):
        await _check_binding(await pg.fetchrow(_HELD), deployment, pg.fetchval)
    async with pg.connection() as conn:
        held_copy = await authority_copy.copy_id(conn)
    _check_copy(held_copy, marked)
    await _check_unmarked(held_copy, marked)
    await pg_migrate.migrate()
    async with pg.transaction() as conn:
        # Two first passes would both find no record to lock; one binds at a time.
        if not await conn.fetchval("SELECT pg_try_advisory_xact_lock($1)", _PASS_LOCK):
            raise Refused(_PASS_HELD)
        held = await conn.fetchrow(_HELD + " FOR UPDATE")
        await _check_binding(held, deployment, conn.fetchval)
        if held is None:
            await conn.execute(
                "INSERT INTO loom.authority (authority, epoch, deployment_id) "
                "VALUES ('migrating', $1, $2)",
                int(ch_authority["epoch"]),
                deployment,
            )
        copy_id = await authority_copy.copy_id(conn)
        _check_copy(copy_id, marked)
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
    "do_not_merge_across_partitions_select_final = 0"
)


async def _pages(
    ch: Any, table: str, scope: Scope, order: tuple[str, ...], threads: int, pin: ServerPin
) -> AsyncIterator[list[dict[str, Any]]]:
    """A scope's rows of `table` FINAL in `order`, a unique key of the table, a page at a
    time, keyset-paginated on it."""
    params: dict[str, Any] = {
        "org": scope[0],
        "ns": scope[1],
        "limit": PAGE_ROWS,
        "threads": threads,
    }
    columns = ", ".join(order)
    after = ""
    while True:
        page = await ch.query_all(
            f"SELECT *, hostName() AS mover_host FROM loom.{table} FINAL "
            f"WHERE org = {{org:String}} AND namespace = {{ns:String}}{after} "
            f"ORDER BY {columns} LIMIT {{limit:UInt32}} SETTINGS {_READ_SETTINGS}",
            params=params,
        )
        if not page:
            return
        pin.check(page[0]["mover_host"])
        yield page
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
        f"{usage_counters.SCOPE_TOTALS} SETTINGS max_threads = {{threads:UInt32}}",
        params={"org": scope[0], "ns": scope[1], "threads": threads},
    )
    return {str(t["memory_id"]): t for t in totals}


def _counted(page: list[dict[str, Any]], totals: Mapping[str, Any]) -> list[dict[str, Any]]:
    """A page of heads with their usage counters as a read serves them, raised to the
    usage totals (`usage_counters`): the usage fold does not write them to `loom.memory`."""
    return [{**r, **usage_counters.raised(r, totals.get(str(r["memory_id"])))} for r in page]


def _after(order: tuple[str, ...]) -> str:
    """`order` past the last page's key `k0, k1, ...`, spelled as nested comparisons:
    ClickHouse's primary index narrows on these, and reads the whole scope for a tuple
    comparison."""
    i = len(order) - 1
    pred = f"{order[i]} > {{k{i}:{_KEY_TYPES[order[i]]}}}"
    for i in range(len(order) - 2, -1, -1):
        k = f"{{k{i}:{_KEY_TYPES[order[i]]}}}"
        pred = f"({order[i]} > {k} OR ({order[i]} = {k} AND {pred}))"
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
    rows = await ch.query_all(
        "SELECT replaceRegexpOne(partition_id, '^patch-[0-9a-f]+-', '') AS partition, "
        "toString(cityHash64(arraySort(groupArray(name)))) AS parts, "
        "hostName() AS mover_host "
        "FROM system.parts WHERE database = currentDatabase() AND table = {t:String} AND active "
        "GROUP BY partition",
        params={"t": table},
    )
    for r in rows:
        pin.check(r["mover_host"])
    return {str(r["partition"]): str(r["parts"]) for r in rows}


async def _partition_fingerprints(
    ch: Any, table: str, partition: str, threads: int, pin: ServerPin
) -> dict[Scope, str]:
    rows = await ch.query_all(
        f"SELECT org, namespace, count() AS n, uniqExact({FINGERPRINTED[table]}) AS u, "
        # Hashed as one tuple: cityHash64 of a NULL argument is NULL, which `sum` skips.
        f"toString(sum(cityHash64(tuple({_IDENTITY}, {_SMALL})))) AS h, "
        "any(hostName()) AS mover_host "
        f"FROM loom.{table} FINAL WHERE _partition_id = {{p:String}} GROUP BY org, namespace "
        f"SETTINGS {_READ_SETTINGS}",
        params={"p": partition, "threads": threads},
    )
    for r in rows:
        pin.check(r["mover_host"])
    return {(r["org"], r["namespace"]): f"{FORM}:{r['n']}:{r['u']}:{r['h']}" for r in rows}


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
    only for a user's profile version, which a redaction of the memory it was folded from
    matches on; ClickHouse's history holds every other one. The typed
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
    dropped at the copy's commit, and the insert of a page into it."""
    types = [_TYPES.get(c, "text") for c in columns]
    create = (
        f"CREATE TEMPORARY TABLE {name} ("
        + ", ".join(f"{c} {t}" for c, t in zip(columns, types, strict=True))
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
    """The mutations of a copied table the server a pass reads has not applied (`n`, one's
    `id` and last failure; not the usage fold's, `COUNTERS_ONLY`), and its replicas of a
    copied table that are read-only or lost their Keeper session (`degraded`): such a
    replica never loads a mutation an erasure applied on another, so its rows may be
    ones the erasure removed."""
    row = await ch.query_one(
        "SELECT count() AS n, any(mutation_id) AS id, any(latest_fail_reason) AS failed, "
        "(SELECT count() FROM system.replicas WHERE database = currentDatabase() "
        "AND table IN {t:Array(String)} AND (is_readonly OR is_session_expired)) AS degraded, "
        "hostName() AS mover_host FROM system.mutations WHERE database = currentDatabase() "
        "AND table IN {t:Array(String)} AND NOT is_done "
        "AND NOT match(command, {c:String})",
        params={"t": list(FINGERPRINTED), "c": COUNTERS_ONLY},
    )
    pin.check(row["mover_host"])
    return dict(row)


def _held_back(pending: Mapping[str, Any]) -> str:
    """Why the server a pass reads may hold rows an erasure removed, or '' if it holds
    none."""
    if int(pending["degraded"]):
        return f"its replica of {', '.join(FINGERPRINTED)} is read-only or lost its Keeper session"
    if int(pending["n"]):
        failed = f", failing with: {pending['failed']}" if pending["failed"] else ""
        return f"mutation {pending['id']} of {', '.join(FINGERPRINTED)} is applying{failed}"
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
    """A mutation of a copied table is applying on the server a scope's copy reads. An
    erasure on another replica waits for its own mutation, then removes the scope from
    the copy, so the copy must not read rows this server has not rewritten yet: the
    scope is left for the next pass."""


@dataclass
class Copied:
    """What a scope's copy stored from its ClickHouse read: its row counts and the sum
    of their `digest`s, heads and revisions apart."""

    heads: int = 0
    revisions: int = 0
    head_digest: int = 0
    revision_digest: int = 0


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


async def copy_scope(
    ch: Any,
    scope: Scope,
    fingerprints_read: Mapping[tuple[str, str], str],
    threads: int,
    pin: ServerPin,
) -> Copied:
    """Replace the scope's heads and revisions in Postgres with ClickHouse's, in one
    transaction, with its mover rows pending: `fingerprints_read` maps each recomputed
    (table, partition) to this scope's fingerprint there, read before this copy (empty
    where the scope has no rows there now). Heads are read before revisions; raises
    `Torn`, having written nothing, when a head's revision was not among those read,
    and `Deferred` when the server could hold rows an erasure removed (`_held_back`)."""
    org, namespace = scope
    out = Copied()
    set_query_tag("authority.migrate.copy")
    # A connection without the pool's statement timeout: one statement covers the scope.
    # The transaction stays open across the ClickHouse reads, so it may sit idle for two
    # in a row (the heads' last page, then the revisions' first); a mover that stops
    # mid-copy releases the org's lock, which erasures wait on, once that has passed.
    async with pg.dedicated() as conn, conn.transaction():
        await conn.execute(
            f"SET LOCAL idle_in_transaction_session_timeout = {2 * pg.idle_across_ch_read_ms()}"
        )
        # Held to the commit: an erasure's removal from the copy waits for this copy, which
        # may have read ClickHouse before the erasure did (`authority_copy`).
        await authority_copy.lock_org(conn, org)
        # Under the lock: an erasure's removal that ran before it found the copy's rows
        # gone or not yet copied, and one after it waits for this copy's commit.
        if why := _held_back(await pending_mutations(ch, pin)):
            raise Deferred(why)
        for table in ("memory_current", "memory_revisions"):
            await conn.execute(
                f"DELETE FROM loom.{table} WHERE org = $1 AND namespace = $2", org, namespace
            )
        for create, _insert in (_STAGE_HEADS, _STAGE_REVISIONS):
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
        await conn.execute(
            "DELETE FROM loom.authority_mover_scopes WHERE org = $1 AND namespace = $2 "
            "AND (source_table, partition_id) IN (SELECT * FROM unnest($3::text[], $4::text[]))",
            org,
            namespace,
            [t for t, _p in fingerprints_read],
            [p for _t, p in fingerprints_read],
        )
        await conn.execute(
            "INSERT INTO loom.authority_mover_scopes "
            "(org, namespace, source_table, partition_id, fingerprint, parts) "
            "SELECT $1, $2, t, p, $5 || f, '' FROM unnest($3::text[], $4::text[], $6::text[]) "
            "AS k(t, p, f)",
            org,
            namespace,
            [t for t, _p in fingerprints_read],
            [p for _t, p in fingerprints_read],
            PENDING,
            list(fingerprints_read.values()),
        )
    return out


async def _read_back_digest(conn: Any, sql: str, scope: Scope) -> tuple[int, int]:
    n = total = 0
    async for r in conn.cursor(sql, *scope, prefetch=PAGE_ROWS):
        n += 1
        total += digest(dict(r))
    return n, total


async def verify_scope(scope: Scope, copied: Copied) -> list[str]:
    """What the Postgres copy of `scope` gets wrong, read back after its commit a page
    at a time: the rows hash as the ones the copy stored, the revisions are numbered in
    `SEQ_ORDER`, each head's seq is a revision of its memory and
    version, and no delivery is owed."""
    org, namespace = scope
    problems: list[str] = []
    where = "WHERE org = $1 AND namespace = $2"
    async with pg.dedicated() as conn, conn.transaction():
        revisions = await _read_back_digest(
            conn, f"SELECT {', '.join(REVISION_COLUMNS)} FROM loom.memory_revisions {where}", scope
        )
        heads = await _read_back_digest(
            conn, f"SELECT {', '.join(HEAD_COLUMNS)} FROM loom.memory_current {where}", scope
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
            f"SELECT 1 FROM loom.memory_deliveries {where} LIMIT 1", org, namespace
        )
    if revisions != (copied.revisions, copied.revision_digest):
        problems.append(
            f"{revisions[0]} revisions read back, {copied.revisions} copied, or their hashes differ"
        )
    if heads != (copied.heads, copied.head_digest):
        problems.append(
            f"{heads[0]} heads read back, {copied.heads} copied, or their hashes differ"
        )
    if misnumbered:
        problems.append(f"{misnumbered} revisions are numbered out of seq order")
    if orphans:
        problems.append(f"{orphans} heads point at no revision of their memory and version")
    if owed:
        problems.append("a delivery is owed")
    return problems


async def _verified(scope: Scope) -> None:
    """The scope's pending mover rows become its fingerprints, and a pending empty one,
    a partition the scope left, goes. Under the org's lock, as an erasure's removal from
    the copy marks the same rows: without it the two can deadlock."""
    async with pg.dedicated() as conn, conn.transaction():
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
    """One pass: the scopes that changed in each table, the scopes copied and the rows
    they held, the scopes left for the next pass, how long the pass took and how long
    its copies and verifications took."""

    changed: dict[str, int] = field(default_factory=dict)
    scopes: int = 0
    deferred: int = 0
    rows: int = 0
    seconds: float = 0.0
    copy_seconds: float = 0.0

    @property
    def rate(self) -> float:
        """Rows copied and verified per second of copying."""
        return self.rows / self.copy_seconds if self.copy_seconds else 0.0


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


def _fingerprints_for(scope: Scope, passes: Mapping[str, Pass]) -> dict[tuple[str, str], str]:
    """The scope's fingerprint in each recomputed partition it holds rows or a mover row
    in: empty where it has no rows there now."""
    return {
        (table, partition): now.get(scope, "")
        for table, p in passes.items()
        for partition, now in p.scopes.items()
        if scope in now or scope in p.held_by.get(partition, set())
    }


async def _settle_parts(passes: Mapping[str, Pass]) -> None:
    """Record the part set each recomputed partition was read at, once every changed
    scope of the pass verified, so the next pass skips the partitions nothing changed
    in since. One org at a time, under its lock, as an erasure's removal from the copy
    marks the same rows: without it the two can deadlock."""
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
    ch: Any, scope: Scope, passes: Mapping[str, Pass], threads: int, pin: ServerPin
) -> Copied:
    """Copy and verify the scope, again after a failure; `VERIFY_TRIES` failures in a
    row stop the run, the scope's mover rows pending, or as they were when no copy
    committed. A torn read waits `TORN_WAIT_S` before the next try: on a replica that
    did not take the insert, a head's part can arrive before its revision's."""
    problems: list[str] = []
    for attempt in range(VERIFY_TRIES):
        try:
            copied = await copy_scope(ch, scope, _fingerprints_for(scope, passes), threads, pin)
            problems = await verify_scope(scope, copied)
        except Torn as e:
            problems = [str(e)]
            torn = True
        else:
            torn = False
        if not problems:
            await _verified(scope)
            return copied
        log.warning("scope %s/%s failed verification (%s)", *scope, "; ".join(problems))
        if torn and attempt < VERIFY_TRIES - 1:
            await asyncio.sleep(TORN_WAIT_S)
    raise Refused(
        f"scope {scope[0]}/{scope[1]} failed verification {VERIFY_TRIES} times: "
        + "; ".join(problems)
    )


# One pass at a time: two interleaved passes could record one's older copy over the
# other's newer one.
_PASS_LOCK = 0x6C6F6F6D_6D6F7665  # "loommove"
_PASS_HELD = "another `loom authority migrate` pass holds this Postgres"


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
    ch: Any, threads: int, fingerprint_timeout_s: float = FINGERPRINT_TIMEOUT_S
) -> Report:
    """One pre-copy pass: fingerprint every table, then copy and verify each scope that
    changed, then record the part sets read."""
    started = time.monotonic()
    # The session lock is held through the whole ClickHouse copy, so it is taken on a
    # connection of its own: closing it frees the lock even if the unlock never runs.
    # A long place, so the pass's own short sessions still open under a cap of 1.
    async with pg.dedicated(session_class="long") as lock:
        if not await lock.fetchval("SELECT pg_try_advisory_lock($1)", _PASS_LOCK):
            raise Refused(_PASS_HELD)
        try:
            pin = ServerPin()
            await wait_for_mutations(ch, pin)
            passes = await fingerprints(ch, threads, pin, fingerprint_timeout_s)
            check_storable(set().union(*(p.changed for p in passes.values())))
            report = Report(changed={t: len(p.changed) for t, p in passes.items()})
            copying = time.monotonic()
            for scope in sorted(set().union(*(p.changed for p in passes.values()))):
                try:
                    copied = await _copy_verified(ch, scope, passes, threads, pin)
                except Deferred as e:
                    log.info("scope %s/%s left for the next pass (%s)", *scope, e)
                    report.deferred += 1
                    continue
                report.scopes += 1
                report.rows += copied.heads + copied.revisions
            report.copy_seconds = time.monotonic() - copying
            # A deferred scope may hold the fingerprints of an older copy, verified: its
            # partitions must be read again.
            if not report.deferred:
                await _settle_parts(passes)
        finally:
            await lock.execute("SELECT pg_advisory_unlock($1)", _PASS_LOCK)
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
            "rows": str(report.rows),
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
        "AND toUInt64OrZero(args['copy_ms']) > 0 ORDER BY ts DESC LIMIT 1",
        params={"op": PASS_EVENT},
    )
    if not last:
        return None
    return int(last["rows"]) / (int(last["copy_ms"]) / 1000)


async def status(
    ch: Any, threads: int, deployment: str, fingerprint_timeout_s: float = FINGERPRINT_TIMEOUT_S
) -> Status:
    """A read-only fingerprint pass: the scopes changed since their last copy, the rows
    they hold now, and the window the last pass's copy rate predicts. Only over this
    mover's copy of `deployment`."""
    held = None
    if await pg.fetchval("SELECT to_regclass('loom.authority') IS NOT NULL"):
        held = await pg.fetchrow(_HELD)
    if held is None:
        raise Refused("no pre-copy pass has run: start with `loom authority migrate --precopy`")
    await _check_binding(held, deployment, pg.fetchval)
    try:
        marked = await authority_copy.marker(ch)
    except authority_copy.TwoMarkers as e:
        raise Refused(str(e)) from e
    async with pg.connection() as conn:
        held_copy = await authority_copy.copy_id(conn)
    _check_copy(held_copy, marked)
    await _check_unmarked(held_copy, marked)
    started = time.monotonic()
    passes = await fingerprints(ch, threads, ServerPin(), fingerprint_timeout_s)
    elapsed = time.monotonic() - started
    changed = set().union(*(p.changed for p in passes.values()))
    # A changed scope is copied whole: every row it holds in every partition.
    rows = sum(n for p in passes.values() for scope, n in p.rows.items() if scope in changed)
    return Status(
        changed={t: len(p.changed) for t, p in passes.items()},
        rows=rows,
        fingerprint_seconds=elapsed,
        last_rate=await last_rate(ch),
        unstorable=sorted(s for s in changed if pg.unstorable(s)),
    )
