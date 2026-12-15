"""`loom authority migrate --precopy` against a real ClickHouse and Postgres: memory
written through the ClickHouse-authority write path is copied into an empty Postgres;
`memory.get` over the copy, under the Postgres authority, answers what it answered over
ClickHouse, and the copied revisions equal ClickHouse's history field by field. A
second pass copies only what changed, a lightweight UPDATE counts as a change, an
erasure and a redaction reach the copy, and verification catches each wrong copy.

The test owns its ClickHouse database pair and its Postgres database: a pass reads the
whole deployment and binds the Postgres it fills to it."""

from __future__ import annotations

import contextlib
import os
import subprocess
import sys
import uuid
from collections.abc import AsyncIterator, Iterator
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pytest

from server.cli import authority_mover as mover
from server.core import authority_copy, pg, pg_profile
from server.core import ch as ch_core
from server.memory.api.models_crud import (
    MemoryDeleteInput,
    MemoryGetInput,
    MemoryRedactInput,
    MemorySetInput,
)
from server.memory.app.curation import handle_memory_redact
from server.memory.app.handlers import handle_memory_delete, handle_memory_get
from server.memory.app.write import handle_memory_set
from server.settings import settings
from tests.fixtures.previous_usage_fold import fold_alter
from tests.integration._pg_database import create_database, drop_database
from tests.integration._resources import ch_client_from_env, unique_org

ROOT = Path(__file__).resolve().parents[2]
AGENT = "mover-agent"
NAMESPACES = ("mover-a", "mover-b")


@pytest.fixture(scope="module")
def clickhouse_databases() -> Iterator[tuple[str, str]]:
    """A ClickHouse database pair of this module's own, migrated under the ClickHouse
    authority: the layout `loom authority migrate` copies from, whatever the job's
    LOOM_STORAGE_AUTHORITY."""
    from server.core.schema import migrate

    for name in ("LOOM_PG_DSN", "LOOM_CH_HOST"):
        os.environ.get(name) or pytest.skip(f"{name} not set")
    suffix = uuid.uuid4().hex
    names = (f"loom_it_mover_{suffix}", f"loom_it_movert_{suffix}")
    admin = ch_client_from_env(database="")
    created: list[str] = []
    try:
        for name in names:
            admin.command(f"CREATE DATABASE {name}")
            created.append(name)
        with pytest.MonkeyPatch.context() as patch:
            patch.setattr(settings, "ch_database", names[0])
            patch.setattr(settings, "ch_telemetry_database", names[1])
            patch.setattr(settings, "storage_authority", "clickhouse")
            normal_client = migrate.client
            bootstrap = normal_client()
            patch.setattr(
                migrate, "client", lambda **kwargs: normal_client(**kwargs) if kwargs else bootstrap
            )
            try:
                assert migrate.main([]) == 0
            finally:
                bootstrap.close()
        yield names
    finally:
        for name in reversed(created):
            with contextlib.suppress(Exception):
                admin.command(f"DROP DATABASE {name} SYNC")
        admin.close()


@pytest.fixture
async def stores(
    monkeypatch: pytest.MonkeyPatch, clickhouse_databases: tuple[str, str]
) -> AsyncIterator[Any]:
    """A ClickHouse-authority deployment on the module's databases, and an empty
    Postgres for its copy; yields the connected ClickHouse client."""
    admin_dsn = os.environ["LOOM_PG_DSN"]
    name, dsn = await create_database(admin_dsn)
    for setting, value in {
        "storage_authority": "clickhouse",
        "boot_migrate": True,
        "pg_dsn": dsn,
        "ch_cluster": "",
        "ch_database": clickhouse_databases[0],
        "ch_telemetry_database": clickhouse_databases[1],
        "retention_memory_days": 0,
        "retention_memory_embeddings_days": 0,
        "retention_documents_days": 0,
    }.items():
        monkeypatch.setattr(settings, setting, value)
    await pg.close_pool()
    ch = ch_core.CHClient()
    monkeypatch.setattr(ch_core, "_ch", ch)
    await ch.connect()
    # The last test's marker names the copy in its own Postgres: this one starts afresh.
    await ch.execute(f"TRUNCATE TABLE {clickhouse_databases[0]}.authority_copy")
    try:
        await pg_profile.require_authority(ch)
        yield ch
    finally:
        await pg.close_pool()
        await ch.disconnect()
        if sys.exception() is None:
            await drop_database(admin_dsn, name)
        else:
            with contextlib.suppress(Exception):
                await drop_database(admin_dsn, name)


async def _pass(ch: Any) -> mover.Report:
    ch_authority = await mover.ch_record(ch)
    marked = await authority_copy.marker(ch)
    copy = await mover.bind_postgres(ch_authority, marked)
    if marked is None:
        await authority_copy.mark(ch, copy)
    return await mover.precopy(ch, threads=2)


def _set(org: str, ns: str, key: str, value: Any, **more: Any) -> MemorySetInput:
    return MemorySetInput(org=org, namespace=ns, agent=AGENT, memory_key=key, value=value, **more)


async def _write(org: str) -> dict[str, Any]:
    """Sets, revisions, a delete and a conflicting write in each namespace: the keys
    written, and one revised key's first version for a redaction."""
    first: dict[str, Any] = {}
    for ns in NAMESPACES:
        for i in range(6):
            out = await handle_memory_set(_set(org, ns, f"k{i}", f"fact {i} in {ns}"))
            first.setdefault(ns, out)
        await handle_memory_set(_set(org, ns, "k0", {"revised": True, "in": ns}))
        await handle_memory_set(_set(org, ns, "k1", f"fact one revised in {ns}", tags=["t"]))
        await handle_memory_delete(
            MemoryDeleteInput(org=org, namespace=ns, agent=AGENT, memory_key="k2")
        )
    # A user's profile version, whose payload a migrated revision keeps.
    await handle_memory_set(
        MemorySetInput(
            org=org,
            namespace=NAMESPACES[0],
            agent="-",
            memory_key="profile/language",
            value="prefers short answers",
            memory_type="profile",
        )
    )
    return first


def _plain(out: Any) -> dict[str, Any]:
    """A read's answer without what a read itself changes or times."""
    data: dict[str, Any] = out.model_dump(mode="json")
    for volatile in ("recall_count", "last_recalled_at", "served_count", "last_served_at"):
        data.pop(volatile, None)
    return data


async def _reads(org: str) -> dict[tuple[str, str], Any]:
    """Every key's `memory.get` answer. `memory.history` reads ClickHouse's history under
    either authority, so the revisions are compared field by field instead
    (`_revisions_match`)."""
    out: dict[tuple[str, str], Any] = {}
    for ns in NAMESPACES:
        for i in range(6):
            got = await handle_memory_get(
                MemoryGetInput(org=org, namespace=ns, agent=AGENT, memory_key=f"k{i}")
            )
            out[(ns, f"k{i}")] = _plain(got)
    return out


async def _over_the_copy(monkeypatch: pytest.MonkeyPatch, org: str) -> dict[Any, Any]:
    """`_reads` under the Postgres authority, reading the copy."""
    with monkeypatch.context() as patch:
        patch.setattr(settings, "storage_authority", "postgres")
        return await _reads(org)


async def _copy_rows(org: str) -> dict[str, int]:
    out = {}
    for table in ("memory_current", "memory_revisions"):
        out[table] = int(
            await pg.fetchval(f"SELECT count(*) FROM loom.{table} WHERE org = $1", org)
        )
    return out


_REVISION_FIELDS = (
    "namespace, memory_id, version, content_sha256, status, redacted_at, actor, "
    "source_class, agent, user_id, session_id, memory_key"
)


def _hash_text(value: Any) -> str:
    """A `FixedString(64)` hash as the driver answers it, as text."""
    text = value.decode() if isinstance(value, bytes) else str(value)
    return text.rstrip("\x00")


def _instant(value: Any) -> Any:
    """A time as a UTC instant to the second: the copy's `redacted_at` is ISO text."""
    if isinstance(value, str):
        value = datetime.fromisoformat(value)
    if isinstance(value, datetime):
        return (value.astimezone(UTC) if value.tzinfo else value.replace(tzinfo=UTC)).replace(
            microsecond=0
        )
    return value


async def _revisions_match(ch: Any, org: str) -> list[tuple[Any, ...]]:
    """The org's revisions in the copy, which must equal ClickHouse's `memory_versions
    FINAL` field by field; returns them."""
    clickhouse = sorted(
        (
            r["namespace"],
            str(r["memory_id"]),
            int(r["version"]),
            _hash_text(r["content_sha256"]),
            str(r["status"]),
            _instant(r["redacted_at"]),
            *(r[c] for c in ("actor", "source_class", "agent", "user_id", "session_id")),
            r["memory_key"],
        )
        for r in await ch.query_all(
            f"SELECT {_REVISION_FIELDS} FROM loom.memory_versions FINAL WHERE org = {{org:String}}",
            params={"org": org},
        )
    )
    copy = sorted(
        (
            r["namespace"],
            str(r["memory_id"]),
            int(r["version"]),
            r["content_sha256"],
            r["status"],
            _instant(r["redacted_at"]),
            *(r[c] for c in ("actor", "source_class", "agent", "user_id", "session_id")),
            r["memory_key"],
        )
        for r in await pg.fetch(
            f"SELECT {_REVISION_FIELDS} FROM loom.memory_revisions WHERE org = $1", org
        )
    )
    assert copy == clickhouse
    return copy


async def _seq_order(org: str) -> None:
    """Each namespace's revisions take seq 1..n in the documented order."""
    order = ("version", "memory_id", "agent", "user_id", "session_id", "memory_key")
    for ns in NAMESPACES:
        rows = await pg.fetch(
            f"SELECT seq, {', '.join(order)} FROM loom.memory_revisions "
            "WHERE org = $1 AND namespace = $2 ORDER BY seq",
            org,
            ns,
        )
        assert [r["seq"] for r in rows] == list(range(1, len(rows) + 1))
        keys = [tuple(str(r[c]) if c == "memory_id" else r[c] for c in order) for r in rows]
        assert keys == sorted(keys), ns


async def _payloads_kept_for_profiles_only(org: str) -> None:
    """A migrated revision keeps its payload only for a user's profile version: no other
    payload, and the profile's kept."""
    others = await pg.fetchval(
        "SELECT count(*) FROM loom.memory_revisions WHERE org = $1 AND row IS NOT NULL "
        "AND NOT (row->>'agent' = '-' AND row->>'memory_type' = 'profile')",
        org,
    )
    kept = await pg.fetchval(
        "SELECT count(*) FROM loom.memory_revisions WHERE org = $1 AND row IS NOT NULL", org
    )
    assert others == 0 and kept >= 1, (others, kept)


async def _heads(org: str) -> list[tuple[Any, ...]]:
    rows = await pg.fetch(
        "SELECT namespace, memory_key, version, seq, content_sha256 FROM loom.memory_current "
        "WHERE org = $1 ORDER BY namespace, memory_key",
        org,
    )
    return [tuple(r) for r in rows]


@pytest.mark.asyncio
async def test_a_precopy_serves_what_clickhouse_served(
    stores: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fails when a copied head or revision differs from ClickHouse's in any field a
    read answers, or when a pass copies a scope nothing changed in."""
    org = unique_org("mover")
    await _write(org)
    over_clickhouse = await _reads(org)

    await _pass(stores)
    assert await _over_the_copy(monkeypatch, org) == over_clickhouse
    await _revisions_match(stores, org)
    await _seq_order(org)
    await _payloads_kept_for_profiles_only(org)

    again = await _pass(stores)
    assert again.scopes == 0, "a pass recopied scopes nothing changed in"
    # Every partition read is recorded at its part set, so the next pass skips it.
    unsettled = await pg.fetchval(
        "SELECT count(*) FROM loom.authority_mover_scopes WHERE parts = ''"
    )
    assert unsettled == 0

    await handle_memory_set(_set(org, NAMESPACES[0], "k3", "fact three revised"))
    changed = await _pass(stores)
    assert changed.scopes == 1
    assert await _over_the_copy(monkeypatch, org) == await _reads(org)
    await _revisions_match(stores, org)


@pytest.mark.asyncio
async def test_an_export_right_after_a_move_keeps_the_usage_counts(
    stores: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fails when the copy takes a head's counters as its write left them: the usage fold
    does not raise `loom.memory`'s, and Postgres has no counter row for the memory until
    its next usage event, so the export and the snapshot would serve the write's counts."""
    from server.cli import instance_export
    from server.memory.app import snapshot_rows

    org, ns = unique_org("mover"), NAMESPACES[0]
    written = await handle_memory_set(_set(org, ns, "recalled", "a fact agents recall"))
    await handle_memory_set(_set(org, ns, "quiet", "a fact nobody recalls"))
    recalled = datetime(2030, 1, 2, 3, 4, 5)
    await stores.insert(
        "loom.memory_usage_totals",
        [
            {
                "org": org,
                "namespace": ns,
                "memory_id": written.memory_id,
                "evidence_count": 2,
                "recall_count": 50,
                "last_recalled_at": recalled,
                "bumped_at": recalled,
            }
        ],
    )
    await _pass(stores)

    with monkeypatch.context() as patch:
        patch.setattr(settings, "storage_authority", "postgres")
        exported = [r async for r in instance_export.memory_heads(stores, org, ns)]
        snapshot = await snapshot_rows.read_namespace(stores, org=org, namespace=ns)
    expected = {"recalled": (3, 50, recalled), "quiet": (1, 0, None)}
    for rows in (exported, snapshot):
        assert {
            r["memory_key"]: (
                r["evidence_count"],
                r["recall_count"],
                r["last_recalled_at"] and _instant(r["last_recalled_at"]).replace(tzinfo=None),
            )
            for r in rows
        } == expected


@pytest.mark.asyncio
async def test_a_pass_over_unchanged_partitions_reads_none_of_them(
    stores: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fails when a pass recomputes the fingerprints of a partition whose part set did
    not change since the pass that read it."""
    org = unique_org("mover-skip")
    read: list[str] = []
    real = mover._partition_fingerprints

    async def counted(ch: Any, table: str, partition: str, *rest: Any) -> Any:
        read.append(partition)
        return await real(ch, table, partition, *rest)

    # A background merge between the passes changes a part set, and the partition is
    # then read again by design.
    tables = [f"{settings.ch_database}.{t}" for t in mover.FINGERPRINTED]
    for table in tables:
        await stores.execute(f"SYSTEM STOP MERGES {table}")
    try:
        await _write(org)
        await _pass(stores)
        monkeypatch.setattr(mover, "_partition_fingerprints", counted)
        await _pass(stores)
        assert read == []
        # A write changes its partition's part set: that partition is read again.
        await handle_memory_set(_set(org, NAMESPACES[0], "later", "a later fact"))
        assert (await _pass(stores)).scopes == 1
        assert read
    finally:
        for table in tables:
            await stores.execute(f"SYSTEM START MERGES {table}")


@pytest.mark.asyncio
async def test_a_partition_the_scope_left_leaves_no_mover_row(stores: Any) -> None:
    """Fails when the empty pending row of a partition the scope no longer holds rows in
    survives verification, which counts the scope as changed on every pass."""
    org = unique_org("mover-left")
    await _write(org)
    await _pass(stores)
    await pg.execute(
        "INSERT INTO loom.authority_mover_scopes "
        "(org, namespace, source_table, partition_id, fingerprint, parts) "
        "VALUES ($1, $2, 'memory', '190001', 'f1:1:1:1', 'gone')",
        org,
        NAMESPACES[0],
    )
    assert (await _pass(stores)).scopes == 1
    left = await pg.fetch(
        "SELECT partition_id, fingerprint FROM loom.authority_mover_scopes "
        "WHERE org = $1 AND (partition_id = '190001' OR NOT fingerprint LIKE 'f1:%')",
        org,
    )
    assert left == []
    assert (await _pass(stores)).scopes == 0


@pytest.mark.asyncio
async def test_a_live_head_read_without_its_revision_refuses_and_keeps_the_copy(
    stores: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fails when a copy that read a live head and not its revision commits: the head
    is dropped, and its count with it, so verification cannot see the loss."""
    monkeypatch.setattr(mover, "TORN_WAIT_S", 0.0)
    org = unique_org("mover-torn")
    await _write(org)
    await _pass(stores)
    before = await _heads(org)
    head = await handle_memory_set(_set(org, NAMESPACES[0], "k5", "fact five revised"))
    await stores.execute(
        "ALTER TABLE loom.memory_versions DELETE WHERE org = {org:String} "
        "AND version = {v:UInt64} SETTINGS mutations_sync = 2",
        params={"org": org, "v": int(head.version)},
    )
    try:
        with pytest.raises(mover.Refused, match="heads read without their revision"):
            await _pass(stores)
        assert await _heads(org) == before
    finally:
        # A later write gives the head its revision again: the other cases' passes read
        # this database too.
        await handle_memory_set(_set(org, NAMESPACES[0], "k5", "fact five again"))


@pytest.mark.asyncio
async def test_verification_names_each_way_a_copy_can_be_wrong(stores: Any) -> None:
    """Fails when `verify_scope` passes a copy whose revisions or heads hash differently
    or are missing, whose revisions are misnumbered, whose head points at no revision,
    or that owes a delivery."""
    org = unique_org("mover-verify")
    await _write(org)
    await _pass(stores)
    scope = (org, NAMESPACES[0])
    pin = mover.ServerPin()
    tampers = [
        (
            "revisions read back",
            "UPDATE loom.memory_revisions SET status = 'superseded' "
            "WHERE org = $1 AND namespace = $2 AND seq = 1",
        ),
        (
            "numbered out of seq order",
            "UPDATE loom.memory_revisions SET seq = seq + 1000 "
            "WHERE org = $1 AND namespace = $2 AND seq = 1",
        ),
        (
            "point at no revision",
            "UPDATE loom.memory_current SET seq = 999999 "
            "WHERE org = $1 AND namespace = $2 AND memory_key = 'k3'",
        ),
        (
            "a delivery is owed",
            "INSERT INTO loom.memory_deliveries "
            "(org, namespace, seq, targets, lease_until) VALUES ($1, $2, 1, 1, now())",
        ),
        (
            "heads read back",
            "UPDATE loom.memory_current SET content_sha256 = repeat('0', 64) "
            "WHERE org = $1 AND namespace = $2 AND memory_key = 'k3'",
        ),
        (
            "heads read back",
            "DELETE FROM loom.memory_current WHERE org = $1 AND namespace = $2 "
            "AND memory_key = 'k3'",
        ),
    ]
    for problem, tamper in tampers:
        copied = await mover.copy_scope(stores, scope, {}, 2, pin)
        assert await mover.verify_scope(scope, copied) == []
        await pg.execute(tamper, *scope)
        problems = await mover.verify_scope(scope, copied)
        assert any(problem in p for p in problems), (problem, problems)
        await pg.execute("DELETE FROM loom.memory_deliveries WHERE org = $1", org)


@pytest.mark.asyncio
async def test_a_second_pass_refuses_while_one_runs(stores: Any) -> None:
    await _pass(stores)
    async with pg.connection() as other:
        assert await other.fetchval("SELECT pg_try_advisory_lock($1)", mover._PASS_LOCK)
        try:
            with pytest.raises(mover.Refused, match="another `loom authority migrate` pass"):
                await mover.precopy(stores, threads=2)
        finally:
            await other.execute("SELECT pg_advisory_unlock($1)", mover._PASS_LOCK)


@pytest.mark.asyncio
async def test_a_lightweight_update_is_a_change_the_next_pass_copies(
    stores: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fails when a pass skips a partition whose only change is a patch part, which
    leaves the data partition's part set as it was."""
    org = unique_org("mover-patch")
    await _write(org)
    await _pass(stores)
    await stores.execute(
        "UPDATE loom.memory SET pinned = 1 WHERE org = {org:String} "
        "AND namespace = {ns:String} AND memory_key = 'k4'",
        params={"org": org, "ns": NAMESPACES[1]},
    )
    report = await _pass(stores)
    assert report.scopes == 1
    pinned = await pg.fetchval(
        "SELECT row->>'pinned' FROM loom.memory_current "
        "WHERE org = $1 AND namespace = $2 AND memory_key = 'k4'",
        org,
        NAMESPACES[1],
    )
    assert pinned in ("1", "true")


@pytest.mark.asyncio
async def test_a_redaction_reaches_the_copy_and_the_next_pass_copies_it_again(
    stores: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fails when a redaction under the ClickHouse authority leaves the redacted text in
    the copy, or when the next pass does not copy the namespace again."""
    org = unique_org("mover-redact")
    first = await _write(org)
    await _pass(stores)
    ns = NAMESPACES[0]
    redacted = first[ns]
    redact = MemoryRedactInput(
        org=org, memory_id=redacted.memory_id, version=redacted.version, reason="leaked"
    )
    # A replica without the copy's Postgres answers an error once ClickHouse is scrubbed;
    # the caller's retry, on a replica with it, removes the namespace from the copy.
    dsn = settings.pg_dsn
    monkeypatch.setattr(settings, "pg_dsn", "")
    with pytest.raises(RuntimeError, match="set LOOM_PG_DSN"):
        await handle_memory_redact(redact)
    monkeypatch.setattr(settings, "pg_dsn", dsn)
    scrubbed_first = await stores.query_one(
        "SELECT redacted_at FROM loom.memory_versions FINAL WHERE org = {org:String} "
        "AND memory_id = {id:UUID} AND version = {v:UInt64}",
        params={"org": org, "id": str(redacted.memory_id), "v": int(redacted.version)},
    )
    assert scrubbed_first and scrubbed_first["redacted_at"] is not None, (
        "the redaction reached the copy before it scrubbed ClickHouse"
    )
    assert await pg.fetchval(
        "SELECT count(*) FROM loom.memory_current WHERE org = $1 AND namespace = $2", org, ns
    ), "the failed redaction removed the namespace from the copy"
    await handle_memory_redact(redact)
    rows = await _copy_rows(org)
    held = int(
        await pg.fetchval(
            "SELECT count(*) FROM loom.memory_current WHERE org = $1 AND namespace = $2",
            org,
            ns,
        )
    )
    assert held == 0, "the redaction left the namespace's heads in the copy"
    assert rows["memory_current"] > 0, "the redaction removed another namespace"

    report = await _pass(stores)
    assert report.scopes == 1
    assert await _over_the_copy(monkeypatch, org) == await _reads(org)
    revisions = await _revisions_match(stores, org)
    scrubbed = [
        r for r in revisions if r[1] == str(redacted.memory_id) and r[2] == int(redacted.version)
    ]
    assert len(scrubbed) == 1 and scrubbed[0][5] is not None, "the copy lost the redaction"


@pytest.mark.asyncio
async def test_a_users_erasure_step_removes_their_namespaces_from_the_copy(
    stores: Any,
) -> None:
    """Fails when the erasure saga's copy step leaves a row of the erased user."""
    from server.erasure.app import saga_steps

    org = unique_org("mover-erase")
    user = "erased-user"
    for ns in NAMESPACES:
        await handle_memory_set(_set(org, ns, "kept", "another user's fact"))
    await handle_memory_set(_set(org, NAMESPACES[1], "theirs", "their fact", user_id=user))
    await _pass(stores)
    from server.erasure.store import census

    # Before the step the census finds the user in the copy, and reopens the step.
    spellings = await saga_steps.census_spellings(org, "user_id", user)
    before = await census.residue_census(org, "user_id", user, ch=stores, spellings=spellings)
    assert before["copy:loom.memory_current"] == 1 and before["copy:loom.memory_revisions"] == 1
    assert "authority_copy.forget" in census.steps_to_reopen(before, "user_id")
    # The step counts the user's head and revision, not the other writer's in that
    # namespace, which go only to be copied again.
    assert await saga_steps._step_forget_copy_by_user(org, user) == 2
    left = await pg.fetchval(
        "SELECT count(*) FROM loom.memory_revisions WHERE org = $1 AND user_id = $2", org, user
    )
    assert left == 0
    kept = await pg.fetchval(
        "SELECT count(*) FROM loom.memory_current WHERE org = $1 AND namespace = $2",
        org,
        NAMESPACES[0],
    )
    assert kept == 1, "the erasure removed a namespace the user holds nothing in"
    # The census counts the copy, and finds the user gone from it.
    counted = await census.residue_census(org, "user_id", user, ch=stores, spellings=spellings)
    assert {k: counted[k] for k in authority_copy.residue_tables()} == dict.fromkeys(
        authority_copy.residue_tables(), 0
    )
    evidence, errors = await census.evidence_census(
        org, "user_id", user, ch=stores, spellings=spellings
    )
    assert not errors
    assert {k: evidence[k] for k in authority_copy.residue_tables()} == dict.fromkeys(
        authority_copy.residue_tables(), 0
    )


@pytest.mark.asyncio
async def test_an_erased_head_is_left_out_of_the_copy(stores: Any) -> None:
    """Fails when a pass refuses, or copies, a head a ClickHouse-authority erasure
    tombstoned in place and whose own version it deleted while an older one stays (a
    summary quoting the user keeps those)."""
    from server.erasure.store import steps_memory

    org = unique_org("mover-erased")
    ns, user = NAMESPACES[0], "erased-user"
    await handle_memory_set(_set(org, ns, "theirs", "their first fact", user_id=user))
    head = await handle_memory_set(_set(org, ns, "theirs", "their second fact", user_id=user))
    await handle_memory_set(_set(org, ns, "kept", "another user's fact"))
    await steps_memory.tombstone_memory_by_user(org, user, ch=stores)
    await stores.execute(
        "ALTER TABLE loom.memory_versions DELETE WHERE org = {org:String} "
        "AND user_id = {user:String} AND version = {v:UInt64} SETTINGS mutations_sync = 2",
        params={"org": org, "user": user, "v": int(head.version)},
    )
    await _pass(stores)
    heads = await pg.fetch(
        "SELECT memory_key FROM loom.memory_current WHERE org = $1 ORDER BY memory_key", org
    )
    assert [r["memory_key"] for r in heads] == ["kept"]
    older = await pg.fetchval(
        "SELECT count(*) FROM loom.memory_revisions WHERE org = $1 AND user_id = $2", org, user
    )
    assert older == 1


@pytest.mark.asyncio
async def test_a_copy_holding_only_revisions_that_no_marker_names_is_refused(
    stores: Any,
) -> None:
    """Fails when a pass reuses an abandoned copy whose memory is revisions alone (heads
    left out as erased): erasures run while no marker named it did not reach them."""
    org = unique_org("mover-headless")
    await handle_memory_set(_set(org, NAMESPACES[0], "k", "a fact"))
    await _pass(stores)
    await pg.execute("DELETE FROM loom.memory_current")
    assert await pg.fetchval("SELECT count(*) FROM loom.memory_revisions") > 0
    await stores.execute("TRUNCATE TABLE loom.authority_copy")
    with pytest.raises(mover.Refused, match="holds the pre-copy .* with memory, .* marks no"):
        await _pass(stores)


@pytest.mark.asyncio
async def test_a_removal_with_clickhouse_unchanged_is_copied_again(
    stores: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fails when a removal from the copy leaves the namespace's mover rows verified: an
    erasure step run again, or a redaction repeated, changes no part set, and the next
    pass would skip the namespace it emptied."""
    org = unique_org("mover-forgot")
    await _write(org)
    await _pass(stores)
    copy = await authority_copy.marker(stores)
    assert copy is not None
    assert await authority_copy.forget(copy, org, [NAMESPACES[0]]) > 0
    assert (await _pass(stores)).scopes == 1
    assert await _over_the_copy(monkeypatch, org) == await _reads(org)


@pytest.mark.asyncio
@pytest.mark.parametrize("scope_type", ["user_id", "namespace_list"])
async def test_an_erasure_saga_reaches_the_copy_and_completes(stores: Any, scope_type: str) -> None:
    """Fails when an erasure, run whole while a pre-copy is marked, fails, leaves the
    erased rows in the copy, or reports residue there."""
    import json

    from server.erasure.api.erasure import ErasureRequestInput
    from server.erasure.app import handlers

    org = unique_org("mover-saga")
    user = "erased-user"
    await handle_memory_set(_set(org, NAMESPACES[0], "kept", "another user's fact"))
    await handle_memory_set(_set(org, NAMESPACES[1], "theirs", "their fact", user_id=user))
    await _pass(stores)
    if scope_type == "user_id":
        request = ErasureRequestInput(
            org=org, scope_type="user_id", scope_value=user, requester="mover-test"
        )
    else:
        names = {"namespaces": [NAMESPACES[1]], "purge": True, "external": False}
        request = ErasureRequestInput(
            org=org,
            scope_type="namespace_list",
            scope_value=json.dumps(names),
            requester="mover-test",
            purge=True,
            external=False,
        )
    out = await handlers.handle_erasure_request(request)
    assert out.status == "completed", out
    assert not {k: n for k, n in out.residue.items() if k.startswith("copy:")}, out.residue
    left = await pg.fetch(
        "SELECT namespace, memory_key FROM loom.memory_revisions WHERE org = $1", org
    )
    assert [(r["namespace"], r["memory_key"]) for r in left] == [(NAMESPACES[0], "kept")]


@pytest.mark.asyncio
async def test_two_markers_refuse_until_the_operator_deletes_one(stores: Any) -> None:
    """Fails when a pass, or an erasure's reach, picks one of two marked pre-copies, or
    when deleting the other's row, as the refusal says, does not restore the pass."""
    org = unique_org("mover-two")
    await handle_memory_set(_set(org, NAMESPACES[0], "k", "a fact"))
    await _pass(stores)
    kept = await authority_copy.marker(stores)
    assert kept is not None
    await authority_copy.mark(stores, authority_copy.Marker(kept.deployment_id, "other"))
    with pytest.raises(authority_copy.TwoMarkers, match="delete each other row by its copy_id"):
        await authority_copy.marker(stores)
    from server.erasure.app import saga_steps

    with pytest.raises(authority_copy.TwoMarkers):
        await saga_steps._step_forget_copy_by_user(org, "anyone")
    with pytest.raises(authority_copy.TwoMarkers):
        await authority_copy.residue(org, "namespace", NAMESPACES[0])
    await stores.execute(
        "DELETE FROM loom.authority_copy WHERE copy_id = 'other'",
        settings={"mutations_sync": 2},
    )
    assert await authority_copy.marker(stores) == kept
    assert (await _pass(stores)).scopes == 0


@pytest.mark.asyncio
async def test_a_mutation_the_server_is_applying_holds_the_pass_back(
    stores: Any, monkeypatch: pytest.MonkeyPatch, clickhouse_databases: tuple[str, str]
) -> None:
    """Fails when a pass reads while its server still applies a mutation of a copied
    table, which an erasure on another replica may have waited out: the pass's wait
    refuses past its bound, and a copy meeting it under the lock is deferred; or when
    the usage fold's counter-only mutation, as the fold sends it, holds a pass back."""
    org = unique_org("mover-mutating")
    await handle_memory_set(_set(org, NAMESPACES[0], "k", "a fact"))
    await _pass(stores)
    await handle_memory_set(_set(org, NAMESPACES[0], "k2", "a later fact"))
    db = clickhouse_databases[0]
    monkeypatch.setattr(mover, "MUTATION_WAIT_S", 0.5)
    monkeypatch.setattr(mover, "_MUTATION_POLL_S", 0.1)
    await _the_folds_mutation_holds_nothing_back(stores, org, db)
    # A mutation that never finishes: ClickHouse retries it until it is killed.
    await stores.execute(
        f"ALTER TABLE {db}.memory UPDATE pinned = throwIf(1) WHERE org = {{org:String}} "
        "SETTINGS mutations_sync = 0",
        params={"org": org},
    )
    try:
        with pytest.raises(mover.Refused, match="still waits: mutation .* is applying"):
            await mover.precopy(stores, threads=1)
        with pytest.raises(mover.Deferred, match="is applying"):
            await mover.copy_scope(stores, (org, NAMESPACES[0]), {}, 1, mover.ServerPin())
        assert await _head_keys(org) == ["k"], "the deferred copy changed the scope"
    finally:
        await stores.execute(f"KILL MUTATION WHERE database = '{db}' AND table = 'memory' SYNC")
    report = await mover.precopy(stores, threads=1)
    assert report.deferred == 0 and await _head_keys(org) == ["k", "k2"], report


async def _the_folds_mutation_holds_nothing_back(ch: Any, org: str, db: str) -> None:
    """The previous build's usage fold fallback ALTER UPDATE reads on this server as the
    counter-only form a pass does not wait for."""
    [head] = await ch.query_all(
        "SELECT toString(memory_id) AS id FROM loom.memory FINAL "
        "WHERE org = {org:String} AND memory_key = 'k'",
        params={"org": org},
    )
    sql, params = fold_alter(
        org, NAMESPACES[0], head["id"], evidence=3, recall=2, recalled=datetime.now(UTC)
    )
    await ch.execute(sql, params=params)
    rows = await ch.query_all(
        "SELECT match(command, {c:String}) AS counters FROM system.mutations "
        "WHERE database = {db:String} AND table = 'memory' AND command LIKE {org:String}",
        params={"c": mover.COUNTERS_ONLY, "db": db, "org": f"%{org}%"},
    )
    assert rows and all(int(r["counters"]) for r in rows), rows
    await mover.wait_for_mutations(ch, mover.ServerPin())


async def _head_keys(org: str) -> list[str]:
    rows = await pg.fetch(
        "SELECT memory_key FROM loom.memory_current WHERE org = $1 ORDER BY memory_key", org
    )
    return [r["memory_key"] for r in rows]


@pytest.mark.asyncio
async def test_a_loom_user_a_revoke_cannot_fence_is_refused(
    stores: Any, clickhouse_databases: tuple[str, str]
) -> None:
    """Fails when the fence check, over real ClickHouse grants, admits a user a REVOKE
    leaves able to write (through a role, or by granting itself back) or refuses the
    grant `loom ch-setup` gives; or when the next user's check reads another user's
    grants than the next user's."""
    db, suffix = clickhouse_databases[0], uuid.uuid4().hex[:12]
    direct, roled, admin = (f"loom_it_{k}_{suffix}" for k in ("direct", "roled", "admin"))
    role, reader = f"loom_it_role_{suffix}", f"loom_it_reader_{suffix}"
    try:
        await stores.execute(f"CREATE ROLE {role}")
        await stores.execute(f"GRANT INSERT ON {db}.* TO {role}")
        for user in (direct, roled, admin):
            await stores.execute(f"CREATE USER {user} IDENTIFIED BY '{suffix}'")
        await stores.execute(f"GRANT CURRENT GRANTS ON {db}.* TO {direct}")
        await stores.execute(f"GRANT SELECT ON {db}.* TO {roled}")
        await stores.execute(f"GRANT {role} TO {roled}")
        await stores.execute(f"GRANT INSERT ON {db}.* TO {admin}")
        await stores.execute(f"GRANT ROLE ADMIN ON *.* TO {admin}")
        await mover.check_fenceable(stores, direct)
        with pytest.raises(mover.Refused, match="holds no INSERT directly"):
            await mover.check_fenceable(stores, roled)
        await stores.execute(f"GRANT INSERT ON {db}.* TO {roled}")
        with pytest.raises(mover.Refused, match="holds roles"):
            await mover.check_fenceable(stores, roled)
        with pytest.raises(mover.Refused, match="can manage access"):
            await mover.check_fenceable(stores, admin)
        # The next user's check connects as it: the mover's own user holds INSERT.
        await mover.check_next_user(stores, direct, admin, suffix)
        await stores.execute(f"CREATE USER {reader} IDENTIFIED BY '{suffix}'")
        await stores.execute(f"GRANT SELECT ON {db}.* TO {reader}")
        with pytest.raises(mover.Refused, match=f"{reader} lacks INSERT"):
            await mover.check_next_user(stores, direct, reader, suffix)
        with pytest.raises(mover.Refused, match=f"cannot connect as {admin}"):
            await mover.check_next_user(stores, direct, admin, "not-its-password")
    finally:
        for user in (direct, roled, admin, reader):
            await stores.execute(f"DROP USER IF EXISTS {user}")
        await stores.execute(f"DROP ROLE IF EXISTS {role}")


@pytest.mark.asyncio
async def test_a_scope_postgres_cannot_store_refuses_the_pass_before_any_copy(
    stores: Any, clickhouse_databases: tuple[str, str]
) -> None:
    """Fails when a namespace holding a NUL reaches the copy, where Postgres fails it
    mid-pass, instead of refusing the pass by name, or when --status misses it."""
    org = unique_org("mover-unstorable")
    bad = "bad\x00ns"
    await handle_memory_set(_set(org, NAMESPACES[0], "k", "a fact"))
    await handle_memory_set(_set(org, bad, "k", "a fact"))
    db = clickhouse_databases[0]
    try:
        with pytest.raises(mover.Refused, match="cannot store"):
            await _pass(stores)
        assert not await pg.fetchval("SELECT count(*) FROM loom.memory_current WHERE org = $1", org)
        deployment = (await mover.ch_record(stores))["deployment_id"]
        assert (org, bad) in (await mover.status(stores, 1, deployment)).unstorable
    finally:
        # The module's ClickHouse is every later test's: the scope must not refuse theirs.
        for table in mover.FINGERPRINTED:
            await stores.execute(
                f"ALTER TABLE {db}.{table} DELETE WHERE org = {{org:String}} "
                "SETTINGS mutations_sync = 2",
                params={"org": org},
            )
    assert (await mover.status(stores, 1, deployment)).unstorable == []


def _cli(*args: str, env: dict[str, str]) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        [sys.executable, "-m", "server.cli", "authority", "migrate", *args],
        cwd=ROOT,
        env=env,
        capture_output=True,
        text=True,
        timeout=600,
    )


@pytest.mark.asyncio
async def test_the_command_copies_and_reports_against_real_stores(
    stores: Any, monkeypatch: pytest.MonkeyPatch, clickhouse_databases: tuple[str, str]
) -> None:
    """Fails when `loom authority migrate --precopy`, run as an operator runs it, refuses
    a deployment its preconditions admit or copies what `memory.get` does not serve, or
    when `--status` then reports a change."""
    suffix = uuid.uuid4().hex[:12]
    fenced, following, password = f"loom_it_fence_{suffix}", f"loom_it_next_{suffix}", suffix
    db = clickhouse_databases[0]
    for user in (fenced, following):
        await stores.execute(f"CREATE USER {user} IDENTIFIED BY '{password}'")
        await stores.execute(f"GRANT SELECT, INSERT ON {db}.* TO {user}")
    try:
        org = unique_org("mover-cli")
        await _write(org)
        env = {
            **os.environ,
            "LOOM_CH_DATABASE": db,
            "LOOM_CH_TELEMETRY_DATABASE": clickhouse_databases[1],
            "LOOM_CH_CLUSTER": "",
            "LOOM_PG_DSN": settings.pg_dsn,
            "LOOM_STORAGE_AUTHORITY": "clickhouse",
            "LOOM_RETENTION_MEMORY_DAYS": "0",
            "LOOM_RETENTION_MEMORY_EMBEDDINGS_DAYS": "0",
            "LOOM_RETENTION_DOCUMENTS_DAYS": "0",
            "LOOM_MIGRATE_NEXT_CH_PASSWORD": password,
        }
        precopy = _cli(
            "--precopy",
            f"--loom-user={fenced}",
            f"--next-user={following}",
            "--pg-capacity-gb=100",
            env=env,
        )
        assert precopy.returncode == 0, precopy.stderr
        assert "scopes copied and verified" in precopy.stdout
        assert await _over_the_copy(monkeypatch, org) == await _reads(org)
        status = _cli("--status", env=env)
        assert status.returncode == 0, status.stderr
        assert "memory: 0 scopes changed" in status.stdout
        assert "memory_versions: 0 scopes changed" in status.stdout
    finally:
        for user in (fenced, following):
            await stores.execute(f"DROP USER IF EXISTS {user}")
