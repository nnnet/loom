"""The Postgres memory authority's pure parts: the boot durability verdict, the
migration plan, the row codec, the admission's gap checks and the erasure
classification of every Postgres table."""

from __future__ import annotations

import asyncio
import contextlib
import itertools
import json
import logging
import math
import re
import time
import uuid
import weakref
from collections.abc import Callable, Iterable
from dataclasses import replace
from datetime import UTC, datetime
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest
from clickhouse_connect.driver.exceptions import DatabaseError

from server.core import ch_errors, pg, pg_lease, shielded, write_stamps
from server.core.errors import BackendTimeoutError, BackendUnavailableError, OverloadedError
from server.core.paths import PG_MIGRATIONS_DIR
from server.core.pg_profile import durability_verdict
from server.core.schema import pg_migrate
from server.erasure.store.steps_pg import PG_CENSUS, PG_NAMESPACE_ONLY, PG_NO_MEMORY_CONTENT
from server.memory.api.models_bulk import MemoryBulkSetOutput
from server.memory.app import pg_admission
from server.memory.domain.fact_scope import EVERYWHERE_KEY
from server.memory.domain.redaction_lineage import REDACTED_VALUE
from server.memory.store import pg_memory
from server.memory.store.pg_publish import ClaimExpired
from server.memory.store.rows import MemoryRow, _hydrate, identity_key
from tests.unit.memory_store import heads_from
from tests.unit.test_memory_verify import _row as _memory_head


def _stamped(monkeypatch: pytest.MonkeyPatch, age: float | None) -> None:
    """The newest namespace write stamp is `age` seconds old, by Postgres's clock; None:
    no stamp."""

    async def newest_age() -> float | None:
        return age

    monkeypatch.setattr(write_stamps, "newest_age", newest_age)


@pytest.fixture(autouse=True)
def _no_write_stamp(monkeypatch: pytest.MonkeyPatch) -> None:
    """No stamp, so no send with no outcome counts, unless a test stamps one."""
    _stamped(monkeypatch, None)


@pytest.mark.parametrize(
    ("profile", "names", "sync", "refused", "warned"),
    [
        ("synchronous", "FIRST 1 (s1)", 1, False, False),
        ("synchronous", "", None, True, False),
        ("local", "", None, False, True),
        ("local", "ANY 1 (s1, s2)", 2, False, False),
        ("synchronous", "FIRST 1 (s1)", 0, False, True),
        ("synchronous", "FIRST 1 (s1)", None, False, True),
        ("synchronous", "ANY 2 (s1, s2, s3)", 1, False, True),
        ("synchronous", "FIRST 2 (s1, s2)", 2, False, False),
        ("synchronous", "2 (s1, s2)", 1, False, True),
    ],
)
def test_the_durability_verdict(
    profile: str, names: str, sync: int | None, refused: bool, warned: bool
) -> None:
    v = durability_verdict(profile, names, sync)
    assert bool(v.refusal) is refused
    assert bool(v.warnings) is warned


@pytest.mark.parametrize(
    ("names", "sync", "reported"),
    [
        ("FIRST 1 (s1)", 1, "synchronous"),
        ("FIRST 1 (s1)", 0, "waiting"),
        ("", None, "primary_only"),
        ("FIRST 1 (s1)", None, None),
        ("ANY 2 (s1, s2, s3)", 1, "waiting"),
        ("s1, s2", 1, "synchronous"),
        ("2 (s1, s2)", 1, "waiting"),
    ],
)
def test_health_reports_how_commits_are_acknowledged(
    monkeypatch: pytest.MonkeyPatch, names: str, sync: int | None, reported: str | None
) -> None:
    from server.core import pg_profile

    async def standby_state() -> tuple[str, int | None]:
        return names, sync

    monkeypatch.setattr(pg_profile, "standby_state", standby_state)
    assert asyncio.run(pg_profile.standby_now()) == reported


def _journal(tmp_path: Path, *files: tuple[str, str]) -> list[Path]:
    for name, text in files:
        (tmp_path / name).write_text(text)
    return pg_migrate.migration_files(tmp_path)


def test_the_plan_applies_what_the_ledger_lacks_in_order(tmp_path: Path) -> None:
    files = _journal(tmp_path, ("002_b.sql", "B"), ("001_a.sql", "A"), ("010_c.sql", "C"))
    applied = {"001_a.sql": pg_migrate.checksum(files[0])}
    assert [f.name for f in pg_migrate.plan(applied, files)] == ["002_b.sql", "010_c.sql"]


def test_an_edited_applied_file_refuses(tmp_path: Path) -> None:
    files = _journal(tmp_path, ("001_a.sql", "A"))
    with pytest.raises(pg_migrate.MigrationDrift, match="edited"):
        pg_migrate.plan({"001_a.sql": "0" * 64}, files)


def test_a_lost_applied_file_refuses_but_a_newer_builds_file_is_served(tmp_path: Path) -> None:
    files = _journal(tmp_path, ("002_b.sql", "B"))
    with pytest.raises(pg_migrate.MigrationDrift, match="not in this build"):
        pg_migrate.plan({"001_a.sql": "x"}, files)
    applied = {"002_b.sql": pg_migrate.checksum(files[0]), "003_new.sql": "y"}
    assert pg_migrate.plan(applied, files) == []


def test_a_row_that_leaves_out_its_default_fields_reads_as_the_full_row() -> None:
    """A stored row may leave out a field at its loom.memory default: it reads back as the
    row that stores every field, a list default a fresh list each time."""
    from server.memory.store.rows import build_first_version_row

    full = pg_memory.encode_row(
        build_first_version_row(
            {
                "org": "o",
                "namespace": "n",
                "agent": "a",
                "user_id": "-",
                "session_id": "-",
                "memory_key": "k",
                "memory_type": "semantic",
                "value": '"v"',
                "value_json": "{}",
                "confidence": 1.0,
                "version": 7,
                "content_sha256": "0" * 64,
                "actor": "t",
                "source_class": "asserted",
            },
            now=datetime(2026, 1, 2, 3, 4, 5),
        )
    )
    sparse = pg_memory.sparse_row(full)
    assert len(sparse) < len(full)
    assert sparse["value"] == full["value"]
    assert all(
        c not in sparse
        for c, v in pg_memory.SPARSE_DEFAULTS.items()
        if full[c] == v and c != "requires_review"
    )
    assert sparse["requires_review"] == 0
    assert pg_memory.decode_row(sparse) == pg_memory.decode_row(full)
    first, second = pg_memory.decode_row(sparse), pg_memory.decode_row(sparse)
    first["tags"].append("x")
    assert second["tags"] == []
    # A value other than its default is stored, a falsy one included.
    changed = {
        "evidence_count": 0,
        "pinned": 1,
        "tags": ["x"],
        "status": "superseded",
        "char_limit": 0,
    }
    kept = pg_memory.sparse_row({**full, **changed})
    assert {c: kept[c] for c in changed} == changed
    assert pg_memory.decode_row(kept) == pg_memory.decode_row({**full, **changed})


def test_the_fields_read_as_stored_are_never_left_out() -> None:
    """The profile reach matches on `row->>'agent'` and `row->>'memory_type'`
    (`memory_revisions_profile`, `_profile_built_from`), other statements read the key and
    session, the value and the creation time as stored, and the erasure export reads the
    type, value and confidence from the stored JSON: none has a default a row may leave
    out."""
    read_as_stored = {
        "agent",
        "memory_type",
        "memory_key",
        "session_id",
        "value",
        "created_at",
        "confidence",
    }
    assert not read_as_stored & pg_memory.SPARSE_DEFAULTS.keys()


def test_a_row_round_trips_at_clickhouse_precision() -> None:
    mid = uuid.uuid4()
    row = {
        "org": "o",
        "memory_id": mid,
        "created_at": datetime(2026, 1, 2, 3, 4, 5, 678901),
        "expires_at": datetime(2026, 1, 2, 3, 4, 5, 999999, tzinfo=UTC),
        "tombstoned_at": None,
        "confidence": 0.1,
        "tags": ["a"],
    }
    back = pg_memory.decode_row(pg_memory.encode_row(row))
    assert back["memory_id"] == str(mid)
    assert back["created_at"] == datetime(2026, 1, 2, 3, 4, 5)
    assert back["expires_at"] == datetime(2026, 1, 2, 3, 4, 5)
    assert back["tombstoned_at"] is None
    assert back["confidence"] == pytest.approx(0.1, abs=1e-7) and back["confidence"] != 0.1
    assert back["tags"] == ["a"]


def test_the_codec_knows_every_datetime_column_of_loom_memory() -> None:
    schema = (Path(__file__).parents[2] / "schemas" / "schema.sql").read_text()
    body = schema.split("CREATE TABLE IF NOT EXISTS loom.memory\n", 1)[1].split("ENGINE", 1)[0]
    cols = set(re.findall(r"`(\w+)` (?:Nullable\()?DateTime\b(?!64)", body))
    assert cols == set(pg_memory.DATETIME_COLS)


def test_an_audit_row_keeps_its_milliseconds() -> None:
    ts = datetime(2026, 1, 2, 3, 4, 5, 678000, tzinfo=UTC)
    assert pg_memory.decode_audit(pg_memory.encode_audit({"ts": ts, "row_hash": "h"}))["ts"] == ts


def test_distances_mark_missing_and_mismatched_vectors() -> None:
    d = pg_admission.distances([[1.0, 0.0], None, [1.0, 0.0, 0.0], [0.0, 0.0]], [1.0, 0.0])
    assert d[0] == pytest.approx(0.0)
    assert d[1] is None
    assert d[2] == 2.0 and d[3] == 2.0


def _row(key: str, mt: str = "semantic", version: int = 1, **kw: object) -> dict[str, object]:
    return {
        "org": "o",
        "namespace": "n",
        "agent": "a",
        "user_id": "u",
        "session_id": "s",
        "memory_key": key,
        "memory_type": mt,
        "version": version,
        "memory_id": str(uuid.uuid4()),
        "status": "active",
        "tombstoned_at": None,
        "pinned": 0,
        **kw,
    }


def test_a_batch_gap_clears_only_rows_out_of_every_entrys_reach() -> None:
    near, far, other_type = _row("near"), _row("far"), _row("doc", mt="procedural")
    pg_admission.remember(identity_key(near), 1, [1.0, 0.1])
    pg_admission.remember(identity_key(far), 1, [0.0, 1.0])
    entry = pg_admission.BatchEntry("semantic", "mine", [1.0, 0.0], 0.3, EVERYWHERE_KEY)
    check = pg_admission.batch_gap_check([entry], peer_ids=set(), user_id="-")
    assert check([far, other_type])
    assert not check([near])
    unknown = _row("unknown")  # no vector here: never ruled out
    assert not check([unknown])
    assert check([_row("mine")])  # the entry's own key is rechecked under its lock


def test_a_batch_gap_clears_a_delete_of_no_verdicts_peer_and_not_a_change_to_one() -> None:
    """A gap row no verdict of the batch read is judged as `memory.set` judges it: a
    delete or a retirement of it can be no entry's peer and clears, with no vector to
    measure; any change to a row a verdict read sends the batch back to its verdicts."""
    deleted = _row("deleted", version=2, tombstoned_at=datetime(2026, 1, 1))
    retired = _row("retired", version=2, status="superseded")
    peer = _row("peer", version=2)
    pg_admission.remember(identity_key(peer), 2, [0.0, 1.0])  # far: no possible peer
    entry = pg_admission.BatchEntry("semantic", "mine", [1.0, 0.0], 0.3, EVERYWHERE_KEY)
    assert pg_admission.batch_gap_check([entry], peer_ids=set(), user_id="-")(
        [deleted, retired, peer]
    )
    for row in (deleted, retired, peer):
        check = pg_admission.batch_gap_check([entry], peer_ids={str(row["memory_id"])}, user_id="-")
        assert not check([row])


def test_a_batch_gap_measures_a_row_only_for_the_entries_it_could_be_a_peer_of() -> None:
    """Each entry counts its own peers: a session's row near an entry that holds
    everywhere is none of its peers, and another user's unpinned row near an entry is
    none of a named writer's; a pinned one is."""
    session = _row("session", tags=["scope:session"])
    alices = _row("alices", user_id="alice")
    pinned = _row("pinned", user_id="alice", pinned=1)
    for row in (session, alices, pinned):
        pg_admission.remember(identity_key(row), 1, [1.0, 0.1])
    everywhere = pg_admission.BatchEntry("semantic", "mine", [1.0, 0.0], 0.3, EVERYWHERE_KEY)
    in_session = pg_admission.BatchEntry("semantic", "ours", [1.0, 0.0], 0.3, ("session", "s"))

    def clears(entries: list[pg_admission.BatchEntry], writer: str, row: dict[str, Any]) -> bool:
        return pg_admission.batch_gap_check(entries, peer_ids=set(), user_id=writer)([row])

    assert clears([everywhere], "-", session)
    assert not clears([everywhere, in_session], "-", session)
    assert clears([everywhere], "bob", alices)
    assert not clears([everywhere], "-", alices)
    assert not clears([everywhere], "bob", pinned)


@pytest.mark.asyncio
async def test_a_batch_gap_measures_only_its_possible_peers_on_clickhouses_copy(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A gap the local vectors do not clear is measured on ClickHouse's copy for the rows
    that could be an entry's peer alone: a delete of no verdict's peer is never measured,
    and a gap of only such a delete clears without waiting for ClickHouse; a change to a
    verdict's peer starts the batch over unmeasured."""
    from server.memory.store import embeddings

    deleted = _row("deleted", version=2, tombstoned_at=datetime(2026, 1, 1), seq=11)
    new = _row("new", seq=12)  # committed by another process: no vector on this one
    measured: list[list[str]] = []
    waited: list[tuple[int, list[int], float | None]] = []

    async def _since(org: str, ns: str, after: int, through: int) -> list[dict[str, Any]]:
        return gap

    async def _searchable(
        org: str, ns: str, through: int, *, seqs: list[int], deadline: float | None
    ) -> None:
        waited.append((through, seqs, deadline))

    async def _vectors(org: str, ns: str, idents: Any, *, model: str) -> dict[Any, Any]:
        measured.append(sorted(key for *_, key in idents))
        return {ident: vector for ident in idents}

    monkeypatch.setattr(pg_memory, "revisions_since", _since)
    monkeypatch.setattr(pg_admission, "wait_searchable", _searchable)
    monkeypatch.setattr(embeddings, "live_vectors", _vectors)
    monkeypatch.setattr("server.embedding.get_embedder", lambda: SimpleNamespace(model_name="m"))
    entry = pg_admission.BatchEntry("semantic", "mine", [1.0, 0.0], 0.3, EVERYWHERE_KEY)
    captured = {("o", "*"): 0, ("o", "n"): 10}

    async def clear(peer_ids: set[str]) -> dict[tuple[str, str], int] | None:
        return await pg_admission.gap_is_clear(
            captured=captured,
            moved={("o", "n"): 12},
            org="o",
            namespace="n",
            entries=[entry],
            peer_ids=peer_ids,
            user_id="-",
            deadline=1234.5,
        )

    gap, vector = [deleted], [1.0, 0.0]
    assert await clear(set()) == {("o", "*"): 0, ("o", "n"): 12}
    assert await clear({str(deleted["memory_id"])}) is None
    assert measured == [] and waited == []
    gap = [deleted, new]
    assert await clear(set()) is None  # near on ClickHouse's copy
    vector = [0.0, 1.0]
    assert await clear(set()) == {("o", "*"): 0, ("o", "n"): 12}
    assert measured == [["new"], ["new"]]
    assert waited == [(12, [12], 1234.5)] * 2  # the measured row alone, by the batch's deadline

    # An accept copies the proposal's content, so its key's vector in ClickHouse is the
    # proposal's search document: the wait covers both revisions, though only the accept
    # can be a peer.
    proposal = _row("accepted", status="proposed", seq=11)
    accept = _row("accepted", version=2, memory_id=proposal["memory_id"], seq=12)
    gap = [proposal, accept]
    waited.clear()
    assert await clear(set()) == {("o", "*"): 0, ("o", "n"): 12}
    assert waited == [(12, [11, 12], 1234.5)]


def test_a_set_gap_never_clears_a_change_to_one_of_its_peers() -> None:
    far = _row("far")
    pg_admission.remember(identity_key(far), 1, [0.0, 1.0])
    check = pg_admission.set_gap_check(
        memory_type="semantic",
        memory_key="mine",
        embedding=[1.0, 0.0],
        reach=0.3,
        peer_ids={str(far["memory_id"])},
        user_id="-",
        write_scope=EVERYWHERE_KEY,
    )
    assert not check([far])


def test_a_moves_set_gap_clears_a_commit_to_the_key_it_renames() -> None:
    """The destination write of a move stands for the row under the renamed key, so a
    commit to that key inside the reach leaves its verdict standing; for any other
    write the same row is a peer."""
    from server.memory.app import conflicts

    old = _row("old")
    pg_admission.remember(identity_key(old), 1, [1.0, 0.0])

    def gap_check() -> Any:
        return pg_admission.set_gap_check(
            memory_type="semantic",
            memory_key="mine",
            embedding=[1.0, 0.0],
            reach=0.3,
            peer_ids=set(),
            user_id="-",
            write_scope=EVERYWHERE_KEY,
        )

    with conflicts.renaming("old"):
        of_the_move = gap_check()
    # The keys are read when the check is built.
    assert of_the_move([old])
    assert not gap_check()([old])


def test_a_set_gap_for_a_named_user_ignores_another_users_unpinned_row() -> None:
    """Another user's row is no peer of the write, so committing it inside the reach
    leaves the verdict standing; the same row is a peer of a write with no user."""
    near = _row("near", user_id="alice")
    pg_admission.remember(identity_key(near), 1, [1.0, 0.1])

    def check(user: str) -> bool:
        gap = pg_admission.set_gap_check(
            memory_type="semantic",
            memory_key="mine",
            embedding=[1.0, 0.0],
            reach=0.3,
            peer_ids=set(),
            user_id=user,
            write_scope=EVERYWHERE_KEY,
        )
        return gap([near])

    assert check("bob")
    assert not check("-")


def test_a_named_users_peers_keep_only_its_rows_and_every_pinned_one() -> None:
    from server.memory.app.conflicts import could_be_peer, trim_peers

    every = {"scope_tags": [], "tags": []}
    alices = {**_row("a1", user_id="alice"), "dist": 0.1, **every}
    alices_pin = {**_row("a2", user_id="alice", pinned=1), "dist": 0.2, **every}
    bobs = {**_row("b1", user_id="bob"), "dist": 0.3, **every}
    ew = EVERYWHERE_KEY
    assert not could_be_peer(alices, "bob", ew) and could_be_peer(alices, "-", ew)
    assert could_be_peer(alices_pin, "bob", ew) and could_be_peer(bobs, "bob", ew)
    kept = trim_peers([alices, alices_pin, bobs], "bob", ew)
    assert [r["memory_key"] for r in kept] == ["b1", "a2"]
    # a write with no user: every row
    assert len(trim_peers([alices, alices_pin, bobs], "-", ew)) == 3


def test_every_postgres_table_is_classified_for_erasure() -> None:
    tables: set[str] = set()
    for f in PG_MIGRATIONS_DIR.glob("*.sql"):
        tables |= set(
            re.findall(r"CREATE (?:UNLOGGED )?TABLE IF NOT EXISTS (loom\.\w+)", f.read_text())
        )
    tables.add("loom.pg_migrations")  # the runner's ledger
    census = {t.removeprefix("pg:") for t in PG_CENSUS}
    assert tables == census | set(PG_NO_MEMORY_CONTENT)
    assert not census & set(PG_NO_MEMORY_CONTENT)


def _outbox_pass(
    monkeypatch: pytest.MonkeyPatch, claims: list[list[dict[str, str]]], refuse: Any
) -> tuple[list[str], list[str]]:
    """`publish_audit_outbox` over these claims, one namespace's rows each; `refuse(row)`
    is the error an insert holding that row meets. Returns the dropped and the counted
    row hashes."""
    from server.memory.store import pg_publish

    dropped: list[str] = []
    failed: list[str] = []

    async def _claim(limit: int, **_: object) -> tuple[list[dict[str, str]], int, float]:
        return (claims.pop(0) if claims else []), 0, 0.0

    async def _insert(batch: Any, **_: Any) -> None:
        for r in batch:
            if (error := refuse(r)) is not None:
                raise error

    async def _drop(batch: Any) -> None:
        dropped.extend(r["row_hash"] for r in batch)

    async def _fail(batch: Any, error: BaseException) -> None:
        failed.extend(r["row_hash"] for r in batch)

    monkeypatch.setattr(pg_memory, "claim_outbox", _claim)
    monkeypatch.setattr(pg_memory, "drop_outbox", _drop)
    monkeypatch.setattr(pg_memory, "fail_outbox", _fail)
    monkeypatch.setattr(pg_publish, "insert_audit_rows", _insert)
    monkeypatch.setattr("server.core.ch.get_client", lambda: None)
    _clickhouse(monkeypatch, answers=False)
    return dropped, failed


def _clickhouse(monkeypatch: pytest.MonkeyPatch, *, answers: bool) -> None:
    """Whether ClickHouse answers the probe a failed publish makes."""

    async def _probe() -> bool:
        return answers

    monkeypatch.setattr(ch_errors, "clickhouse_answers", _probe)


def _audits(namespace: str, *hashes: str) -> list[dict[str, str]]:
    return [{"org": "o", "namespace": namespace, "row_hash": h} for h in hashes]


@pytest.mark.asyncio
async def test_a_refused_outbox_batch_is_tried_row_by_row(monkeypatch: pytest.MonkeyPatch) -> None:
    """One audit row ClickHouse refuses is counted on that row alone: the rest of its
    namespace's batch, and the next namespace's, are published and dropped."""
    from server.memory.app import pg_delivery

    claims = [_audits("a", "bad", "ok1"), _audits("b", "ok2")]
    dropped, failed = _outbox_pass(
        monkeypatch, claims, lambda r: RuntimeError("refused") if r["row_hash"] == "bad" else None
    )
    assert await pg_delivery.publish_audit_outbox(10) == 2
    assert (sorted(dropped), failed) == (["ok1", "ok2"], ["bad"])


@pytest.mark.parametrize(
    "error",
    [BackendUnavailableError("down"), DatabaseError("Code: 252. Too many parts"), ClaimExpired()],
)
@pytest.mark.asyncio
async def test_an_unavailable_clickhouse_or_a_spent_claim_refuses_no_outbox_row(
    monkeypatch: pytest.MonkeyPatch, error: Exception
) -> None:
    """Neither counts an attempt: the pass stops, and the rows wait for their claim to end."""
    from server.memory.app import pg_delivery

    claims = [_audits("a", "x", "y"), _audits("b", "z")]
    dropped, failed = _outbox_pass(monkeypatch, claims, lambda r: error)
    assert await pg_delivery.publish_audit_outbox(10) == 0
    assert (dropped, failed, len(claims)) == ([], [], 1)


@pytest.mark.asyncio
async def test_an_outbox_pass_claims_at_most_its_limit_when_every_row_is_refused(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from server.memory.app import pg_delivery

    claims = [_audits("a", "x"), _audits("b", "y"), _audits("c", "z")]
    dropped, failed = _outbox_pass(monkeypatch, claims, lambda r: RuntimeError("refused"))
    assert await pg_delivery.publish_audit_outbox(2) == 0
    assert (dropped, failed, len(claims)) == ([], ["x", "y"], 1)


@pytest.mark.asyncio
async def test_a_claim_that_only_parks_rows_does_not_end_the_outbox_pass(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from server.memory.app import pg_delivery
    from server.memory.store import pg_publish

    claims = [([], 3, 0.0), ([{"org": "o", "row_hash": "b"}], 0, 0.0), ([], 0, 0.0)]
    published: list[str] = []

    async def _claim(limit: int, **_: object) -> tuple[list[dict[str, str]], int, float]:
        return claims.pop(0)

    async def _insert(rows: list[dict[str, str]], **_: object) -> None:
        published.extend(r["row_hash"] for r in rows)

    async def _drop(rows: object) -> None:
        return None

    monkeypatch.setattr(pg_memory, "claim_outbox", _claim)
    monkeypatch.setattr(pg_memory, "drop_outbox", _drop)
    monkeypatch.setattr(pg_publish, "insert_audit_rows", _insert)
    monkeypatch.setattr("server.core.ch.get_client", lambda: None)
    assert await pg_delivery.publish_audit_outbox(100) == 1
    assert published == ["b"] and claims == []


@pytest.mark.asyncio
async def test_the_hold_read_is_one_statement_over_both_queues(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    sent: list[tuple[str, tuple]] = []

    async def _fetchval(sql: str, *args: object) -> None:
        sent.append((sql, args))

    monkeypatch.setattr(pg, "fetchval", _fetchval)
    assert await pg_memory.oldest_owed_audit_ts() is None
    ((sql, args),) = sent
    assert "loom.audit_outbox" in sql and "loom.memory_deliveries" in sql
    assert f"JOIN loom.memory_journal j ON {pg_memory._POINTED}" in sql
    assert "o.audit ? 'ts'" in sql and "j.payload->'audit' ? 'ts'" in sql
    # Owed: leased, held by reconcile, or parked while its last send can still land.
    assert "d.lease_until < 'infinity' OR d.last_error = $1" in sql
    assert "d.fenced_until > now() - make_interval(secs => $2)" in sql
    assert "o.due_at < 'infinity'" in sql
    assert args[0] == pg_lease.HELD_BY_RECONCILE


@pytest.mark.asyncio
async def test_an_outbox_row_parks_at_the_claim_after_its_last_bound(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    sent: list[str] = []

    async def _execute(sql: str, *args: object) -> str:
        sent.append(sql)
        return "UPDATE 1"

    async def _fetch(sql: str, *args: object) -> list[dict[str, object]]:
        sent.append(sql)
        return [
            {"audit": {"org": "o", "namespace": "n", "row_hash": "a"}, "parks": True},
            {"audit": {"org": "o", "namespace": "n", "row_hash": "b"}, "parks": False},
        ]

    monkeypatch.setattr(pg, "execute", _execute)
    monkeypatch.setattr(pg, "fetch", _fetch)
    await pg_memory.fail_outbox([{"org": "o", "namespace": "n", "row_hash": "a"}], OSError())
    assert "due_at" not in sent[0]  # a refused row keeps its claim's bound
    rows, parked, _ = await pg_memory.claim_outbox(10, refused=[])
    assert [r["row_hash"] for r in rows] == ["b"] and parked == 1
    assert "o.attempts >= $3 AS parks" in sent[1] and "WHEN due.parks" in sent[1]


@pytest.mark.parametrize(
    "error", [BackendUnavailableError("down"), DatabaseError("Code: 242. Table is in readonly")]
)
@pytest.mark.asyncio
async def test_an_unavailable_clickhouse_counts_no_delivery_attempt(
    monkeypatch: pytest.MonkeyPatch, error: Exception
) -> None:
    """The delivery pass stops as the outbox's does: nothing is counted or parked."""
    from server.memory.app import pg_delivery

    _clickhouse(monkeypatch, answers=False)
    claims = [
        SimpleNamespace(
            org="o",
            namespace=ns,
            seq=1,
            attempts=8,
            taken_over=False,
            suspect=False,
            isolate=False,
            deadline=time.monotonic() + 30,
        )
        for ns in ("a", "b")
    ]
    counted: list[Any] = []
    released: list[Any] = []

    async def _release(batch: list[Any]) -> None:
        released.extend(batch)

    async def _renew(batch: list[Any]) -> list[Any]:
        return batch

    async def _publish(batch: list[Any], **_: Any) -> None:
        raise error

    async def _record(batch: list[Any], error: BaseException, **_: Any) -> int:
        counted.extend(batch)
        return len(batch)

    async def _unanswered(batch: list[Any], *, counted: list[bool], **_: Any) -> None:
        assert not any(counted)
        released.extend(batch)

    monkeypatch.setattr(pg_memory, "renew", _renew)
    monkeypatch.setattr(pg_memory, "record_failure", _record)
    monkeypatch.setattr(pg_memory, "release", _release)
    monkeypatch.setattr(pg_memory, "release_unanswered", _unanswered)
    monkeypatch.setattr(pg_delivery, "_publish", _publish)
    assert await pg_delivery.publish_claims(claims, refused=[], worker=True) == (0, 0)
    # Released: taken over again, neither counts an attempt.
    assert counted == [] and released == claims


@pytest.mark.parametrize("answers", [True, False])
@pytest.mark.asyncio
async def test_a_connection_failure_counts_only_while_clickhouse_answers(
    monkeypatch: pytest.MonkeyPatch, answers: bool
) -> None:
    """A batch that drops the connection, or outlasts its timeout, while ClickHouse
    answers is the batch's own fault and must park; with ClickHouse down nothing was
    refused, however the outage shows (a refused connect, a connect timeout, a proxy)."""
    from clickhouse_connect.driver.exceptions import OperationalError

    _clickhouse(monkeypatch, answers=answers)
    for error in (
        OperationalError("Network Error: Server disconnected"),
        OperationalError("Network Error: Connection timeout to host"),
        OperationalError("HTTP driver received HTTP status 503"),
        BackendUnavailableError("down"),
    ):
        assert await ch_errors.refused_nothing(error, probe=True) is not answers
    # A refusal by ClickHouse itself, and the client's own deadline, count either way.
    for error in (
        DatabaseError("Code: 159. Timeout exceeded"),
        BackendTimeoutError("slow", statement_class="write", timeout_s=60),
    ):
        assert await ch_errors.refused_nothing(error, probe=True) is False


@pytest.mark.parametrize(
    ("error", "passing"),
    [
        (DatabaseError("Code: 225. No ZooKeeper"), True),
        (DatabaseError("Code: 319. Unknown status of insert"), True),
        (DatabaseError("Code: 252. Too many parts (3000) in table"), True),
        (DatabaseError("Code: 252. Too many partitions for single INSERT block (100)"), False),
        (OverloadedError("pool busy"), True),
        (DatabaseError("Code: 241. Memory limit (total) exceeded: would use 30 GiB"), True),
        (DatabaseError("Code: 241. DB::Exception: (total) memory limit exceeded: would use"), True),
        (DatabaseError("Code: 241. Memory limit (for user) exceeded: would use 12 GiB"), True),
        (DatabaseError("Code: 241. DB::Exception: User memory limit exceeded: would use"), True),
        (DatabaseError("Code: 241. Memory limit (for query) exceeded: would use 9 GiB"), False),
    ],
)
def test_a_state_that_clears_on_its_own_is_told_from_the_rows_refusal(
    error: Exception, passing: bool
) -> None:
    from server.core.ch_errors import is_passing_state

    assert is_passing_state(error) is passing


def test_a_protocol_violation_is_not_retried_and_a_crash_shutdown_is() -> None:
    import asyncpg

    from server.core import pg

    assert not pg.is_outage(asyncpg.exceptions.ProtocolViolationError("08P01"))
    assert pg.is_outage(asyncpg.exceptions.CrashShutdownError("57P02"))
    assert pg.is_outage(asyncpg.exceptions.ConnectionFailureError("08006"))


@pytest.mark.parametrize(
    ("sqlstate", "retryable"),
    [("53100", True), ("53200", True), ("58030", True), ("53400", False), ("58P01", False)],
)
def test_a_server_short_of_a_resource_is_retried_and_a_configuration_error_is_not(
    sqlstate: str, retryable: bool
) -> None:
    from server.core import pg

    class _Err(Exception):
        pass

    err = _Err()
    err.sqlstate = sqlstate
    assert pg.is_outage(err) is retryable


def test_a_cached_statement_a_migration_changed_is_retried() -> None:
    import asyncpg

    from server.core import pg

    assert pg.is_outage(asyncpg.exceptions.InvalidCachedStatementError("0A000"))


@pytest.mark.asyncio
async def test_a_retried_audit_row_clickhouse_already_holds_is_not_written_again() -> None:
    """ClickHouse returns `row_hash` (a FixedString) as NUL-padded bytes: the dedup read
    still recognises the stored row."""
    from datetime import UTC, datetime

    from server.memory.store import pg_publish

    class _CH:
        inserted: list[Any] = []

        async def query_all(self, *_: Any, **__: Any) -> list[dict[str, Any]]:
            return [{"row_hash": b"h1" + b"\x00" * 62}]

        async def insert(self, table: str, rows: Any, **_: Any) -> None:
            _CH.inserted.extend(r["row_hash"] for r in rows)

    ts = datetime.now(UTC)
    audits = [{"org": "o", "namespace": "n", "ts": ts, "row_hash": h} for h in ("h1", "h2")]
    await pg_publish.insert_audit_rows(audits, ch=_CH(), retried=True)
    assert _CH.inserted == ["h2"]


class _AuditCH:
    def __init__(self) -> None:
        self.inserts: list[list[dict]] = []

    async def insert(self, table: str, rows: list[dict], **_: object) -> None:
        assert table == "loom.audit_log"
        self.inserts.append(rows)

    async def query_all(self, sql: str, **_: object) -> list[dict]:
        return []


@pytest.mark.asyncio
async def test_a_row_published_after_its_window_closed_queues_the_window_first() -> None:
    """A parked row retried by hand, or a restore's row published again, lands with the
    ts of its first commit, in a window the verifier may have passed."""
    from server.insights.domain.audit_verify import REQUEUE_EVENT
    from server.memory.store import pg_publish
    from server.observability.audit import audit_row

    start = int(time.time()) // 3600 * 3600 - 30 * 3600
    old = audit_row("memory.revision", "o", "n", "a", {}, ts=datetime.fromtimestamp(start, tz=UTC))
    fresh = audit_row("memory.revision", "o", "n", "a", {"i": 1})
    ch = _AuditCH()
    await pg_publish.insert_audit_rows([fresh], ch=ch, retried=True)
    assert len(ch.inserts) == 1  # a row of a window still open queues nothing
    ch.inserts.clear()
    await pg_publish.insert_audit_rows(
        [old, fresh], ch=ch, retried=True, start_by=time.monotonic() + 60
    )
    (requeue,), rows = ch.inserts
    assert requeue["event_type"] == REQUEUE_EVENT and requeue["org"] == "-"
    assert json.loads(requeue["subject"]) == {"starts": [start]}
    assert [r["row_hash"] for r in rows] == [old["row_hash"], fresh["row_hash"]]


@pytest.mark.asyncio
async def test_a_claim_whose_dedup_read_ran_past_its_bound_queues_no_window() -> None:
    from server.memory.store import pg_publish
    from server.observability.audit import audit_row

    class _SlowCH(_AuditCH):
        async def query_all(self, sql: str, **_: object) -> list[dict]:
            await asyncio.sleep(0.05)
            return []

    start = int(time.time()) // 3600 * 3600 - 30 * 3600
    old = audit_row("memory.revision", "o", "n", "a", {}, ts=datetime.fromtimestamp(start, tz=UTC))
    ch = _SlowCH()
    with pytest.raises(pg_publish.ClaimExpired):
        await pg_publish.insert_audit_rows(
            [old], ch=ch, retried=True, start_by=time.monotonic() + 0.01
        )
    assert ch.inserts == []


@pytest.mark.asyncio
async def test_an_audit_insert_is_not_sent_after_its_claim_ran_out() -> None:
    import time

    from server.memory.store import pg_publish

    class _CH:
        inserted = False

        async def insert(self, *_: Any, **__: Any) -> None:
            _CH.inserted = True

    with pytest.raises(pg_publish.ClaimExpired):
        await pg_publish.insert_audit_rows(
            [{"row_hash": "h"}], ch=_CH(), retried=False, start_by=time.monotonic() - 1
        )
    assert not _CH.inserted


def test_the_erasure_reads_the_audit_bit_the_commit_sets() -> None:
    from server.erasure.store import steps_pg

    assert steps_pg._AUDIT_ROW == pg_memory.AUDIT_ROW


def test_the_erasure_locks_heads_in_the_commits_order() -> None:
    """A different order would let an erasure and a commit deadlock on two heads."""
    from server.erasure.store import steps_pg

    assert steps_pg._KEY_ORDER == pg_memory._KEY_ORDER.replace("c.", "")


def test_the_knowledge_erasure_locks_heads_in_the_commits_order() -> None:
    """As for memory heads: a different order would let an erasure and a document
    commit deadlock on two heads."""
    from server.erasure.store import steps_pg
    from server.knowledge.store import pg_documents

    assert steps_pg._KNOWLEDGE_KEY_ORDER == pg_documents._KEY_ORDER


def test_both_deletions_of_memories_share_their_followers_and_content_keys() -> None:
    """The erasure page and the decision purge delete the same revisions, deliveries,
    follower tables, the revisions' unconfirmed markers and the content keys with a
    memory's last row: one statement text, kept once, and every table it names in the
    purge's coverage map (tests/integration/test_decision_purge.py shows the purge deletes
    the markers)."""
    from server.erasure.store import steps_pg
    from server.memory.domain import pg_followers
    from server.memory.store import decision_purge

    assert pg_followers.FOLLOWERS == ("memory_journal", "memory_vector_stage", "memory_redactions")
    assert steps_pg.HISTORY is pg_followers.HISTORY
    assert steps_pg.delete_revisions_sql is pg_followers.delete_revisions_sql
    assert steps_pg.delete_followers_sql is pg_followers.delete_followers_sql
    assert steps_pg.DELETE_CONTENT_KEYS_SQL is pg_followers.DELETE_CONTENT_KEYS_SQL
    assert steps_pg.evidence_cte is pg_followers.evidence_cte
    assert pg_followers.UNMARKED_CTE in pg_followers.delete_revisions_sql(
        "true", "$4", lease_left="0", audit_row=1
    )
    tables = ("memory_revisions", "memory_deliveries", *pg_followers.FOLLOWERS)
    for table in (*tables, "content_keys", "memory_unconfirmed"):
        assert f"pg:loom.{table}" in decision_purge.DECISION_PURGE_TABLES


def test_the_decision_purge_locks_heads_in_the_commits_order() -> None:
    import inspect

    source = inspect.getsource(pg_memory.delete_pg_memory_keys)
    assert "{_KEY_ORDER}" in source
    # heads, then generations, then deliveries: a commit's order
    assert source.index("memory_current c WHERE") < source.index("scope_generations")
    assert source.index("scope_generations") < source.index("FOR UPDATE OF d")


def test_the_document_purge_locks_heads_in_the_commits_order() -> None:
    import inspect

    from server.knowledge.store import pg_documents

    assert "{_KEY_ORDER} FOR UPDATE" in inspect.getsource(pg_documents._purge_by_uris)


def test_the_exports_times_are_times_the_authority_stores() -> None:
    from server.erasure.store import exports

    assert set(exports._PG_TIMES) <= pg_memory.DATETIME_COLS


def test_the_exports_defaults_are_the_authoritys() -> None:
    """A head may leave out a default field: the export fills it as `decode_row` would."""
    from server.erasure.store import exports

    assert exports._SPARSE == {c: pg_memory.SPARSE_DEFAULTS[c] for c in exports._SPARSE}


@pytest.mark.parametrize("bad", ["u\x00", "u\ud800"])
def test_an_erasure_of_a_scope_postgres_cannot_store_finds_nothing_there(
    monkeypatch, bad: str
) -> None:
    """A user id or namespace Postgres cannot store holds no row there: its erasure step
    and census count zero instead of failing the saga before ClickHouse is reached."""
    from server.erasure.store import steps_pg

    async def _never(*_a: Any, **_k: Any) -> Any:
        raise AssertionError("sent to Postgres")

    monkeypatch.setattr(pg, "enabled", lambda: True)
    monkeypatch.setattr(steps_pg, "_erase", _never)
    monkeypatch.setattr(pg, "transaction", _never)
    monkeypatch.setattr(pg, "dedicated", _never)

    async def _run() -> None:
        assert await steps_pg.delete_pg_memory_by_user("o", bad) == 0
        assert await steps_pg.delete_pg_memory_by_user(bad, "u") == 0
        assert await steps_pg.delete_pg_memory_by_namespace("o", bad) == 0
        assert await steps_pg.delete_pg_memory_by_namespace("o", [bad]) == 0
        assert await steps_pg.delete_pg_idempotency(bad) == 0
        zero = dict.fromkeys(steps_pg.PG_CENSUS, 0)
        user_zero = dict.fromkeys(steps_pg.pg_census("user_id"), 0)
        assert await steps_pg.pg_residue("o", "user_id", bad) == user_zero
        assert await steps_pg.pg_residue("o", "namespace", [bad]) == zero
        assert await steps_pg.pg_residue(bad, "namespace", "n") == zero

    asyncio.run(_run())


class _AuthorityCH:
    """loom.storage_authority and whether loom.memory holds a row."""

    def __init__(self, record: dict[str, object] | None, holds_memory: bool = False) -> None:
        self.record, self.holds_memory, self.inserted = record, holds_memory, []

    async def query_one(self, sql: str, params: object = None) -> dict[str, object] | None:
        if "storage_authority" in sql:
            return self.record
        return {"n": int(self.holds_memory)}

    async def insert(self, table: str, rows: list[dict[str, object]], **_: object) -> None:
        assert table == "loom.storage_authority"
        self.inserted += rows


@pytest.mark.parametrize(
    ("configured", "recorded", "refused"),
    [
        ("clickhouse", "postgres", True),
        ("postgres", "clickhouse", True),
        ("postgres", None, True),
        ("postgres", "postgres", False),
        ("clickhouse", None, False),
    ],
)
async def test_a_cli_command_checks_the_recorded_authority_before_postgres(
    monkeypatch: pytest.MonkeyPatch, configured: str, recorded: str | None, refused: bool
) -> None:
    """Postgres is not read at connect, so a token revocation runs while it is down; a
    Postgres configuration leaves the deployment check to the pool's first open."""
    from server.core import pg_profile
    from server.settings import settings

    async def _down(*_: object, **__: object) -> object:
        raise pg.PostgresUnavailableError("postgres is down")

    armed: list[object] = []
    monkeypatch.setattr(settings, "storage_authority", configured)
    monkeypatch.setattr(settings, "pg_dsn", "postgres://u@h/d")
    monkeypatch.setattr(pg, "fetchrow", _down)
    monkeypatch.setattr(pg, "expect_deployment", armed.append)
    record = None if recorded is None else {"authority": recorded, "epoch": 1, "deployment_id": "d"}
    if refused:
        with pytest.raises(pg.AuthorityMismatch):
            await pg_profile.check_configured(_AuthorityCH(record))
    else:
        await pg_profile.check_configured(_AuthorityCH(record))
    assert armed == ([("d", 1)] if configured == "postgres" and not refused else [])


@pytest.mark.parametrize(
    ("configured", "recorded", "outcome"),
    [
        ("clickhouse", "clickhouse", "unread"),
        ("postgres", None, "unchecked"),
        ("postgres", "postgres", "checked"),
        ("postgres", "clickhouse", "refused"),
        ("postgres", "migrating", "refused"),
    ],
)
async def test_the_migrations_check_the_recorded_deployment_first(
    monkeypatch: pytest.MonkeyPatch, configured: str, recorded: str | None, outcome: str
) -> None:
    """Before Postgres's migrations and the provider configuration lock, a `loom.leases`
    row: a deployment's record arms the check and runs it now. A fresh install records
    none, and ClickHouse-only reads nothing."""
    from server.core import pg_profile
    from server.settings import settings

    armed: list[object] = []
    verified: list[bool] = []

    async def _verify() -> None:
        verified.append(True)

    monkeypatch.setattr(settings, "storage_authority", configured)
    monkeypatch.setattr(pg, "expect_deployment", armed.append)
    monkeypatch.setattr(pg, "verify_deployment", _verify)
    record = None if recorded is None else {"authority": recorded, "epoch": 3, "deployment_id": "d"}
    ch = _AuthorityCH(record)
    reads: list[str] = []
    real = ch.query_one

    async def _read(sql: str, params: object = None) -> dict[str, object] | None:
        reads.append(sql)
        return await real(sql, params)

    ch.query_one = _read  # type: ignore[method-assign]
    if outcome == "refused":
        with pytest.raises(pg.AuthorityMismatch):
            await pg_profile.check_recorded_deployment(ch)
    else:
        await pg_profile.check_recorded_deployment(ch)
    assert (bool(reads), armed, verified) == {
        "unread": (False, [], []),
        "unchecked": (True, [], []),
        "checked": (True, [("d", 3)], [True]),
        "refused": (True, [], []),
    }[outcome]


@pytest.mark.parametrize("dedicated", [False, True])
@pytest.mark.parametrize(
    ("held", "refused"),
    [
        ({"epoch": 1, "deployment_id": "d"}, False),
        ({"epoch": 1, "deployment_id": "other"}, True),
        (None, True),
    ],
)
async def test_a_cli_connection_to_another_deployments_postgres_is_refused(
    monkeypatch: pytest.MonkeyPatch, held: dict[str, object] | None, refused: bool, dedicated: bool
) -> None:
    """A LOOM_PG_DSN naming another deployment's database, or one that records none, is
    refused on the first connection, pooled or the dedicated one an erasure step opens,
    before any statement of the command."""
    import asyncpg

    ran: list[str] = []

    class _Conn:
        async def fetchrow(self, sql: str) -> object:
            return held

        async def execute(self, sql: str, *_: object) -> str:
            ran.append(sql)
            return ""

        async def set_type_codec(self, *_: object, **__: object) -> None:
            return None

        async def close(self, **_: Any) -> None:
            return None

        def terminate(self) -> None:
            return None

    class _Pool:
        terminated = False

        async def acquire(self, **_: object) -> _Conn:
            return _Conn()

        async def release(self, conn: _Conn, **_: object) -> None:
            return None

        def terminate(self) -> None:
            _Pool.terminated = True

    async def _connect(*_: object, **__: object) -> _Conn:
        return _Conn()

    async def _create_pool(*_: object, **__: object) -> _Pool:
        return _Pool()

    monkeypatch.setattr(asyncpg, "connect", _connect)
    monkeypatch.setattr(asyncpg, "create_pool", _create_pool)
    monkeypatch.setattr(pg.settings, "pg_dsn", "postgres://u@h/d")
    pg.expect_deployment(("d", 1))
    try:

        async def _use() -> None:
            if dedicated:
                async with pg.dedicated() as conn:
                    await conn.execute("DELETE FROM loom.memory_current")
            else:
                await pg.open_pool()

        if refused:
            with pytest.raises(pg.AuthorityMismatch):
                await _use()
            assert not pg._pools
            if dedicated:
                assert ran == []  # refused before the command's first statement
            else:
                assert _Pool.terminated
        else:
            await _use()
            assert pg._expected is None  # checked once
    finally:
        pg.expect_deployment(None)
        pg._pools.clear()


@pytest.fixture
def authority(monkeypatch: pytest.MonkeyPatch) -> dict[str, object]:
    """The Postgres side of the record, in memory."""
    from server.core import pg_profile

    held: dict[str, object] = {}

    async def _pg_record() -> dict[str, object] | None:
        return dict(held["row"]) if "row" in held else None

    async def _execute(sql: str, *args: object) -> str:
        held.setdefault("row", {"authority": args[0], "epoch": args[1], "deployment_id": args[2]})
        return "INSERT 0 1"

    async def _fetchrow(sql: str, *args: object) -> object:
        return held.get("memory")

    class _Conn:
        execute = staticmethod(_execute)

    @contextlib.asynccontextmanager
    async def _transaction() -> Any:
        yield _Conn()

    monkeypatch.setattr(pg_profile, "_pg_record", _pg_record)
    monkeypatch.setattr(pg_profile.pg, "transaction", _transaction)
    monkeypatch.setattr(pg_profile.pg, "fetchrow", _fetchrow)
    return held


def _configure(monkeypatch: pytest.MonkeyPatch, authority: str) -> None:
    from server.settings import settings

    monkeypatch.setattr(settings, "storage_authority", authority)


@pytest.mark.asyncio
async def test_a_clickhouse_replica_records_its_authority_once(
    monkeypatch: pytest.MonkeyPatch, authority: dict[str, object]
) -> None:
    from server.core.pg_profile import _require_authority

    _configure(monkeypatch, "clickhouse")
    ch = _AuthorityCH(None)
    await _require_authority(ch)
    assert [r["authority"] for r in ch.inserted] == ["clickhouse"]
    ch = _AuthorityCH({"authority": "clickhouse", "epoch": 1, "deployment_id": "d"})
    await _require_authority(ch)
    assert ch.inserted == []


@pytest.mark.asyncio
async def test_a_replica_of_the_other_authority_refuses(
    monkeypatch: pytest.MonkeyPatch, authority: dict[str, object]
) -> None:
    """A Postgres replica on a ClickHouse deployment is told how to move it, at the boot's
    record check and at the deployment check before Postgres's migrations alike."""
    from server.core.pg import AuthorityMismatch
    from server.core.pg_profile import _require_authority, check_recorded_deployment

    _configure(monkeypatch, "clickhouse")
    with pytest.raises(AuthorityMismatch, match="postgres") as refused:
        await _require_authority(
            _AuthorityCH({"authority": "postgres", "epoch": 1, "deployment_id": "d"})
        )
    assert "authority migrate" not in str(refused.value)
    _configure(monkeypatch, "postgres")
    clickhouse = {"authority": "clickhouse", "epoch": 1, "deployment_id": "d"}
    with pytest.raises(AuthorityMismatch, match="is `loom authority migrate`"):
        await _require_authority(_AuthorityCH(clickhouse))
    with pytest.raises(AuthorityMismatch, match="is `loom authority migrate`"):
        await check_recorded_deployment(_AuthorityCH(clickhouse))


@pytest.mark.asyncio
@pytest.mark.parametrize("configured", ["clickhouse", "postgres"])
async def test_a_replica_refuses_a_move_in_progress_naming_how_to_end_it(
    monkeypatch: pytest.MonkeyPatch, authority: dict[str, object], configured: str
) -> None:
    from server.core.pg import AuthorityMismatch
    from server.core.pg_profile import _require_authority

    _configure(monkeypatch, configured)
    with pytest.raises(AuthorityMismatch, match="migrate --apply.*migrate --abort"):
        await _require_authority(
            _AuthorityCH({"authority": "migrating", "epoch": 2, "deployment_id": "d"})
        )


@pytest.mark.asyncio
async def test_postgres_never_takes_over_a_clickhouse_that_holds_memory(
    monkeypatch: pytest.MonkeyPatch, authority: dict[str, object]
) -> None:
    from server.core.pg import AuthorityMismatch
    from server.core.pg_profile import _require_authority

    _configure(monkeypatch, "postgres")
    with pytest.raises(AuthorityMismatch, match="already holds memory.*authority migrate"):
        await _require_authority(_AuthorityCH(None, holds_memory=True))
    assert "row" not in authority


@pytest.mark.asyncio
async def test_a_first_postgres_boot_records_both_stores_with_one_id(
    monkeypatch: pytest.MonkeyPatch, authority: dict[str, object]
) -> None:
    from server.core.pg_profile import _require_authority

    _configure(monkeypatch, "postgres")
    ch = _AuthorityCH(None)
    await _require_authority(ch)
    row = authority["row"]
    assert ch.inserted == [
        {"authority": "postgres", "epoch": 1, "deployment_id": row["deployment_id"]}
    ]
    # The next boot finds both records agreeing.
    ch.record = {"authority": "postgres", "epoch": 1, "deployment_id": row["deployment_id"]}
    await _require_authority(ch)


@pytest.mark.asyncio
async def test_a_postgres_of_another_deployment_refuses(
    monkeypatch: pytest.MonkeyPatch, authority: dict[str, object]
) -> None:
    from server.core.pg import AuthorityMismatch
    from server.core.pg_profile import _require_authority

    _configure(monkeypatch, "postgres")
    recorded = {"authority": "postgres", "epoch": 1, "deployment_id": "ours"}
    with pytest.raises(AuthorityMismatch, match="records none"):
        await _require_authority(_AuthorityCH(recorded))
    authority["row"] = {"authority": "postgres", "epoch": 1, "deployment_id": "theirs"}
    with pytest.raises(AuthorityMismatch, match="different deployments"):
        await _require_authority(_AuthorityCH(recorded))
    # A ClickHouse that lost its record never adopts a Postgres that holds memory.
    authority["memory"] = {"one": 1}
    with pytest.raises(AuthorityMismatch, match="not restored"):
        await _require_authority(_AuthorityCH(None))


@pytest.mark.asyncio
async def test_the_pool_opens_with_the_configured_sizes_and_timeouts(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import asyncpg

    from server.core import pg
    from server.settings import settings

    seen: dict[str, object] = {}
    checkouts: list[float] = []

    class _Pool:
        async def acquire(self, **kw: float) -> object:
            checkouts.append(kw["timeout"])
            return object()

        async def release(self, conn: object, **_: float) -> None:
            return None

    async def _create_pool(dsn: str, **kw: object) -> object:
        seen.update(kw, dsn=dsn)
        return _Pool()

    monkeypatch.setattr(asyncpg, "create_pool", _create_pool)
    monkeypatch.setattr(settings, "pg_dsn", "postgres://u@h/d")
    monkeypatch.setattr(settings, "pg_pool_min_size", 3)
    monkeypatch.setattr(settings, "pg_pool_max_size", 7)
    monkeypatch.setattr(settings, "pg_statement_timeout_ms", 1500)
    await pg.open_pool()
    pg._pools.clear()
    pg._pool_places_by_loop.clear()
    assert (seen["min_size"], seen["max_size"]) == (3, 7)
    server_settings = seen["server_settings"]
    assert server_settings["statement_timeout"] == "1500"
    assert server_settings["synchronous_commit"] == "on"
    # A pool that opens nothing up front still proves Postgres answers before boot goes on.
    assert checkouts == [1.5]


@pytest.mark.asyncio
async def test_boot_refuses_by_the_configured_durability(monkeypatch: pytest.MonkeyPatch) -> None:
    from server.core import pg_profile
    from server.settings import settings

    async def _fetchrow(sql: str, *args: object) -> dict[str, object]:
        return {"names": "", "sync": 0, "hidden": 0}

    async def _message_allowed() -> None:
        return None

    monkeypatch.setattr(pg_profile.pg, "fetchrow", _fetchrow)
    monkeypatch.setattr(pg_profile.pg, "check_durable_message", _message_allowed)
    monkeypatch.setattr(settings, "pg_durability", "synchronous")
    with pytest.raises(pg_profile.DurabilityRefused):
        await pg_profile.check_durability()
    monkeypatch.setattr(settings, "pg_durability", "local")
    assert (await pg_profile.check_durability()).warnings


@pytest.mark.parametrize("granted", [True, False])
@pytest.mark.asyncio
async def test_boot_warns_when_the_role_cannot_read_another_roles_transactions(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture, granted: bool
) -> None:
    """Without `pg_read_all_stats` Postgres hides another role's `xact_start`, so the
    snapshot gauge would read a held snapshot as none: boot says so and goes on."""
    from server.core import pg_profile

    asked: list[str] = []

    async def _fetchval(sql: str, *args: object) -> bool:
        asked.append(sql)
        return granted

    monkeypatch.setattr(pg_profile.pg, "fetchval", _fetchval)
    with caplog.at_level(logging.WARNING, logger=pg_profile.log.name):
        assert await pg_profile.check_stats_grant() is granted
    assert "'pg_read_all_stats'" in asked[0]
    warned = [r.getMessage() for r in caplog.records if r.levelno == logging.WARNING]
    assert bool(warned) is not granted
    assert all("GRANT pg_read_all_stats" in w for w in warned)


def test_a_lease_ends_its_margin_early(monkeypatch: pytest.MonkeyPatch) -> None:
    from server.settings import settings

    monkeypatch.setattr(settings, "pg_lease_margin_seconds", 0.5)
    assert pg_lease.lease_deadline(settings.pg_publish_lease_seconds, 100.0) == (
        100.0 + settings.pg_publish_lease_seconds - 0.5
    )
    assert pg_lease.lease_deadline(settings.pg_delivery_lease_seconds, 0.0) == (
        settings.pg_delivery_lease_seconds - 0.5
    )


def test_this_process_keeps_only_its_newest_vectors(monkeypatch: pytest.MonkeyPatch) -> None:
    from server.settings import settings

    monkeypatch.setattr(settings, "pg_admission_recent_vectors", 2)
    for i in range(3):
        pg_admission.remember(("o", "n", "a", "u", "s", f"k{i}"), 1, [float(i)])
    assert pg_admission._local_vector(_row("k0")) is None
    assert pg_admission._local_vector(_row("k2")) == [2.0]


@pytest.mark.asyncio
async def test_a_gap_longer_than_a_commit_reads_goes_back_to_the_check(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from server.settings import settings

    monkeypatch.setattr(settings, "pg_admission_gap_rows", 5)
    captured = {("o", "*"): 0, ("o", "n"): 10}
    assert await pg_admission._gap(captured, {("o", "n"): 16}, "o", "n") is None
    assert await pg_admission._gap(captured, {("o", "*"): 1}, "o", "n") is None


@pytest.mark.asyncio
async def test_a_capture_returns_the_namespaces_generation_beside_its_watermark(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The watermark is the published seq; the current generation is the scope's own."""

    async def _fetch(sql: str, *args: Any) -> list[dict[str, Any]]:
        return [
            {"org": "o", "scope": "*", "generation": 3, "published": None},
            {"org": "o", "scope": "n", "generation": 50, "published": 10},
        ]

    monkeypatch.setattr(pg, "fetch", _fetch)
    assert await pg_memory.capture("o", "n") == (
        {("", "*"): 0, ("o", "*"): 3, ("o", "n"): 10},
        50,
    )


@pytest.mark.asyncio
async def test_a_watermark_far_behind_is_brought_up_to_date_before_the_check(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from server.settings import settings

    waited: list[tuple[str, str, int]] = []
    # Each read's (generations, namespace's current generation): the second check's
    # watermark is far behind, so it waits and reads again.
    reads = iter(
        [
            ({("o", "*"): 3, ("o", "n"): 10}, 15),
            ({("o", "*"): 3, ("o", "n"): 10}, 50),
            ({("o", "*"): 4, ("o", "n"): 50}, 50),
        ]
    )

    async def _capture(org: str, ns: str) -> Any:
        return next(reads)

    async def _wait_searchable(org: str, ns: str, through: int) -> None:
        waited.append((org, ns, through))

    monkeypatch.setattr(settings, "pg_admission_gap_rows", 5)
    monkeypatch.setattr(pg_memory, "capture", _capture)
    monkeypatch.setattr(pg_admission, "wait_searchable", _wait_searchable)
    # Current 15 is 5 past the watermark 10, within the 5-row gap: kept as captured.
    assert await pg_admission.capture("o", "n") == {("o", "*"): 3, ("o", "n"): 10}
    assert waited == []
    # Current 50 is 40 past it: only the namespace's watermark moves; the policy stays
    # the one first captured.
    assert await pg_admission.capture("o", "n") == {("o", "*"): 3, ("o", "n"): 50}
    assert waited == [("o", "n", 50)]


@pytest.mark.asyncio
async def test_a_postgres_batch_catches_up_to_the_generation_after_its_lookups(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The verdicts pass the generation read after the lookups (50) to `catch_up`: with
    the batch's watermark at 8, more than the gap behind, they wait for search through
    50 first, and only the namespace's watermark moves."""
    from server.memory.app import bulk_set
    from server.memory.app.bulk_rows import _BulkWriteState
    from server.settings import settings

    waited: list[int] = []

    async def generation(org: str, namespace: str) -> int:
        return 50

    # A current of its own, so a decision taken from a capture would not wait.
    async def capture(org: str, namespace: str) -> Any:
        return {("o", "*"): 4, ("o", "n"): 50}, 9

    async def wait_searchable(org: str, namespace: str, through: int) -> None:
        waited.append(through)

    async def verdicts(*a: Any, **kw: Any) -> dict[int, Any]:
        return {}

    monkeypatch.setattr(settings, "pg_admission_gap_rows", 5)
    monkeypatch.setattr(bulk_set.pg, "enabled", lambda: True)
    monkeypatch.setattr(pg_memory, "generation", generation)
    monkeypatch.setattr(pg_memory, "capture", capture)
    monkeypatch.setattr(pg_admission, "wait_searchable", wait_searchable)
    monkeypatch.setattr(bulk_set, "_bulk_conflict_verdicts", verdicts)
    monkeypatch.setattr(bulk_set, "_apply_verdicts", lambda *a: None)

    state = _BulkWriteState()
    state.generations = {("o", "*"): 3, ("o", "n"): 8}
    state.memory_rows = [{"memory_type": "semantic", "memory_key": "k", "memory_id": "m"}]
    state.pending = [(0, "text", "excerpt", "key text")]
    clock = SimpleNamespace(mark=lambda _stage: None)
    await bulk_set._bulk_verdicts(SimpleNamespace(org="o", namespace="n"), state, [], [], clock)
    assert waited == [50]
    # Only the namespace's watermark moves; the policy stays the one first captured.
    assert state.generations == {("o", "*"): 3, ("o", "n"): 50}


@pytest.mark.asyncio
async def test_a_gap_with_erased_seqs_is_read_without_them(monkeypatch: pytest.MonkeyPatch) -> None:
    """An erasure removes rows from the journal and advances the generation with none:
    the gap is the rows left, or a stuck watermark below the hole would never clear."""

    async def _since(org: str, ns: str, after: int, through: int) -> list[dict[str, Any]]:
        return [{"seq": 12}]

    monkeypatch.setattr(pg_memory, "revisions_since", _since)
    captured = {("o", "*"): 0, ("o", "n"): 10}
    assert await pg_admission._gap(captured, {("o", "n"): 14}, "o", "n") == (14, [{"seq": 12}])


@pytest.mark.asyncio
async def test_a_gap_below_the_journals_floor_is_not_read(monkeypatch: pytest.MonkeyPatch) -> None:
    """A gap reaching below its namespace's journal floor cannot be judged from the
    journal: it is not read, and the write reaches its verdict on peers read anew."""

    async def _fetch(sql: str, *args: Any) -> list[dict[str, Any]]:
        return [_gap_row(None)]

    monkeypatch.setattr(pg, "fetch", _fetch)
    assert await pg_memory.revisions_since("o", "n", 10, 12) is None
    captured = {("o", "*"): 0, ("o", "n"): 10}
    assert await pg_admission._gap(captured, {("o", "n"): 12}, "o", "n") is None


@pytest.mark.asyncio
async def test_a_version_past_the_journal_serves_clickhouses_row_as_redacted(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A version the journal holds is served from it, under the key ClickHouse's row
    names; one a drop took (older than its horizon) is ClickHouse's row, served scrubbed
    when a redaction row names it (ClickHouse's scrub may not have run), and not served
    while its memory's id is erased; one the journal lacks that no drop can have taken is
    a commit a failover lost, and is not served."""
    ident = {"org": "o", "namespace": "n", "user_id": "u", "session_id": "-"}
    row = {
        **ident,
        "agent": "a",
        "memory_key": "k",
        "memory_type": "semantic",
        "value": '"the vault code is 1234"',
        "confidence": 1.0,
        "pinned": False,
        "created_at": datetime(2026, 1, 1),
    }
    mid_a, mid_b, mid_c, mid_d = (str(uuid.uuid4()) for _ in range(4))
    read = [
        _hydrate({**row, "memory_id": mid_a, "version": 1}),
        _hydrate({**row, "memory_id": mid_b, "version": 2}),
        _hydrate({**row, "memory_id": mid_c, "version": 3}),
        _hydrate({**row, "memory_id": mid_d, "version": 4}),
    ]
    stored = pg_memory.slim_row(pg_memory.encode_row({**row, "value": "the journal's text"}))
    absent = {
        "row": None,
        "redacted_at": None,
        "redaction_reason": None,
        "erased": False,
        "dropped": True,
    }

    def journal(memory_key: str = "k") -> dict[str, Any]:
        return {
            **ident,
            "agent": "a",
            "memory_key": memory_key,
            "memory_id": mid_a,
            "version": 1,
            "content_sha256": "",
            "row": stored,
            "content_key": None,
            "redacted_at": None,
            "redaction_reason": None,
            "erased": False,
            "dropped": None,
        }

    async def _fetch(sql: str, *args: Any) -> list[dict[str, Any]]:
        redacted = {"redacted_at": datetime(2026, 2, 1, tzinfo=UTC), "redaction_reason": "a secret"}
        assert args[5:] == (["a"] * 4, ["u"] * 4, ["-"] * 4, ["k"] * 4)
        # A drop is judged over every memory of the read, under each version's own key.
        assert pg_memory._dropped_through("w", "w.memory_key", "$3::uuid[]") in sql
        return [
            {**journal(), "wanted_id": mid_a, "wanted_version": 1},
            {**absent, **redacted, "wanted_id": mid_b, "wanted_version": 2},
            {**absent, "erased": True, "wanted_id": mid_c, "wanted_version": 3},
            {**absent, "dropped": False, "wanted_id": mid_d, "wanted_version": 4},
        ]

    monkeypatch.setattr(pg, "fetch", _fetch)
    held = await pg_memory.revisions_at("o", "n", read)
    assert set(held) == {(mid_a, 1), (mid_b, 2)}
    assert held[(mid_a, 1)].value == "the journal's text"
    redacted = held[(mid_b, 2)]
    assert redacted.value_text == REDACTED_VALUE and redacted.entities == []
    assert (redacted.redacted_at, redacted.redaction_reason) == (datetime(2026, 2, 1), "a secret")

    async def _other_key(sql: str, *args: Any) -> list[dict[str, Any]]:
        return [{**journal("other"), "wanted_id": mid_a, "wanted_version": 1}]

    monkeypatch.setattr(pg, "fetch", _other_key)
    assert await pg_memory.revisions_at("o", "n", read) == {}


@pytest.mark.asyncio
async def test_an_admission_waits_for_its_backlog_at_most_the_projection_wait(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from server.memory.app import pg_delivery
    from server.settings import settings

    async def _backlog(*_: object, **__: object) -> int:
        return 1

    async def _deliver(*_: object, **__: object) -> int:
        return 0

    monkeypatch.setattr(pg_memory, "search_backlog", _backlog)
    monkeypatch.setattr(pg_delivery, "deliver_namespace", _deliver)
    monkeypatch.setattr(settings, "pg_projection_wait_ms", 20)
    with pytest.raises(pg_admission.ProjectionBehindError):
        await pg_admission.wait_searchable("o", "n", 3)


@pytest.mark.asyncio
async def test_a_wait_for_one_key_reads_and_helps_only_that_keys_owed_revisions(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The key's owed seqs are read once; each backlog check and each help claim after
    that covers those seqs alone, so other keys' backlog cannot spend the wait."""
    from server.memory.app import pg_delivery

    key = ("the-agent", "the-user", "the-session", "the-key")
    looked_up: list[object] = []
    checked: list[object] = []
    helped: list[object] = []
    backlog = iter([True, False])

    async def _through(
        org: str, namespaces: list[str], owed: int, window_s: float
    ) -> pg_memory.Barrier:
        assert window_s == 0.0  # a key's wait reads no write stamps
        return pg_memory.Barrier({"n": 9}, False)

    async def _owed_seqs(*args: object, except_version: int | None) -> list[int]:
        looked_up.append((*args, except_version))
        return [4, 6]

    async def _backlog(*_: object, seqs: list[int] | None) -> bool:
        checked.append(seqs)
        return next(backlog)

    async def _deliver(org: str, namespace: str, seqs: object = None, **_: object) -> int:
        helped.append(seqs)
        return 1

    monkeypatch.setattr(pg_memory, "barrier", _through)
    monkeypatch.setattr(pg_memory, "owed_seqs", _owed_seqs)
    monkeypatch.setattr(pg_memory, "search_backlog", _backlog)
    monkeypatch.setattr(pg_delivery, "deliver_namespace", _deliver)
    await pg_admission.wait_key_published("o", "n", key, except_version=3)
    assert looked_up == [("o", "n", 9, pg_memory.MEMORY_ROW, key, 3)]
    assert checked == [[4, 6], [4, 6]]
    assert helped == [[4, 6]]


@pytest.mark.asyncio
async def test_a_wait_for_a_key_that_owes_nothing_checks_no_backlog(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async def _through(
        org: str, namespaces: list[str], owed: int, window_s: float
    ) -> pg_memory.Barrier:
        assert window_s == 0.0  # a key's wait reads no write stamps
        return pg_memory.Barrier({"n": 9}, False)

    async def _owed_seqs(*_: object, **__: object) -> list[int]:
        return []

    async def _backlog(*_: object, **__: object) -> bool:
        raise AssertionError("a key that owes nothing has nothing to wait for")

    monkeypatch.setattr(pg_memory, "barrier", _through)
    monkeypatch.setattr(pg_memory, "owed_seqs", _owed_seqs)
    monkeypatch.setattr(pg_memory, "search_backlog", _backlog)
    await pg_admission.wait_key_published("o", "n", ("a", "u", "s", "k"))


@pytest.mark.asyncio
async def test_a_lane_claims_its_batch_and_a_tenth_of_it_in_outage_mode(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from server.memory.app import pg_delivery
    from server.memory.workers import pg_delivery as worker
    from server.settings import settings

    monkeypatch.setattr(settings, "storage_authority", "postgres")
    monkeypatch.setattr(settings, "pg_delivery_batch_rows", 70)
    asked: list[int] = []

    async def _claim(limit: int, **_: object) -> list[object]:
        asked.append(limit)
        return []

    monkeypatch.setattr(pg_memory, "claim_due", _claim)
    assert await pg_delivery.lane_pass() == pg_delivery.LanePass()
    assert await pg_delivery.lane_pass(outage=True) == pg_delivery.LanePass()
    assert asked == [70, 7]

    async def _claim_outbox(limit: int, **_: object) -> tuple[list[object], int, float]:
        asked.append(limit)
        return [], 0, 0.0

    # The worker claims the audit outbox alone; the sweeps are the retention worker's.
    monkeypatch.setattr(pg_memory, "claim_outbox", _claim_outbox)
    assert (await worker.run_pass()).published_audits == 0
    assert asked == [70, 7, 70]
    assert settings.pg_delivery_enabled and settings.pg_delivery_idle_interval_seconds > 0


@pytest.mark.parametrize(
    "deleted",
    [
        {"tombstoned_at": "2026-01-01T00:00:00"},  # memory.delete
        {"tombstoned_at": "2026-01-01T00:00:00", "source_trace": "delete_version:7"},
    ],
)
def test_a_delete_committed_during_a_write_refuses_its_commit(deleted: dict[str, Any]) -> None:
    """What lets a write under Postgres go without ClickHouse's write fence: a delete of
    the key committed after the write read its head refuses the write's commit
    (HeadMoved), and the write starts over with a version drawn after it."""
    read = {"version": 7, "tombstoned_at": None, "pinned": False, "status": "active"}
    head = {**read, "version": 9, **deleted}
    recheck = pg_memory.write_recheck(read, {"pinned": 0, "content_sha256": "b"})
    with pytest.raises(pg_memory.HeadMoved):
        recheck(head)
    recheck({**read, "version": 9})  # a newer value


def _version_row(**over: Any) -> dict[str, Any]:
    from server.memory.store.rows import build_memory_version_row

    return build_memory_version_row(_memory_head(), **over)


def test_a_copy_of_the_row_a_write_replaces_drawn_above_it_sends_it_back() -> None:
    """memory.apply labels the head while a set of a new value is in flight: the label,
    drawn after the set's version, keeps the value the set replaces, and the head would
    keep serving it over the set's answered write. The set starts over above it. A
    later-drawn write of another value, a copy below the set, and a set that restates the
    value it read commit as before."""
    read = _version_row(version=7, content_sha256="a" * 64)
    row = {**read, "version": 8, "content_sha256": "b" * 64}
    label = {**read, "version": 9, "tags": ["reviewed"]}
    with pytest.raises(pg_memory.HeadMoved):
        pg_memory.write_recheck(_hydrate(read), row)(label)
    with pytest.raises(pg_memory.HeadMoved):  # the row it read, drawn after it
        pg_memory.write_recheck(_hydrate(read), {**row, "version": 6})(read)
    fridays = {**label, "value": json.dumps("Fridays"), "content_sha256": "c" * 64}
    pg_memory.write_recheck(_hydrate(read), row)(fridays)
    pg_memory.write_recheck(_hydrate(read), {**row, "version": 10})(label)
    pg_memory.write_recheck(_hydrate(read), row, restates=True)(label)


def test_a_tombstone_over_a_key_a_write_found_empty_sends_it_back() -> None:
    """A write draws its version above the head it read, a tombstone included. A write and
    a delete_version of it, both landed after that read, leave a newer tombstone that would
    hide the write: a plain write and a compare-and-set start over, and only the tombstone
    it read, or still no row, lets it commit. A conditional write that read no head is held
    only to no live head."""
    gone = datetime(2026, 1, 1)
    deleted = _version_row(version=5, tombstoned_at=gone)
    newer = _version_row(version=9, tombstoned_at=gone, source_trace="delete_version:8")
    row = {"pinned": 0, "content_sha256": "b"}
    for read in (None, _hydrate(deleted)):
        for compare in (False, True):
            with pytest.raises(pg_memory.HeadMoved):
                pg_memory.write_recheck(read, row, compare=compare)(newer)
            pg_memory.write_recheck(read, row, compare=compare)(None if read is None else deleted)
    key = ("o", "n", "a", "u", "s", "k")
    pg_memory.heads_unchanged({key: None})(key, newer)
    with pytest.raises(pg_memory.HeadMoved):
        pg_memory.heads_unchanged({key: None})(key, _version_row(version=9))
    with pytest.raises(pg_memory.HeadMoved):
        pg_memory.heads_unchanged({key: _hydrate(deleted)})(key, newer)


def test_a_restatement_of_a_pinned_row_is_held_to_its_value_and_pin() -> None:
    """A restatement writes the bytes it read and keeps the pin: another restatement since
    lets it commit, while an update that kept the pin or an unpin sends it back."""
    read = _version_row(version=7, pinned=1)
    recheck = pg_memory.write_recheck(_hydrate(read), {**read, "version": 8}, restates=True)
    recheck({**read, "version": 9, "reinforcement_count": 2})
    for moved in ({"value": "Mondays only."}, {"pinned": 0}):
        with pytest.raises(pg_memory.HeadMoved):
            recheck({**read, "version": 9, **moved})


@pytest.mark.asyncio
async def test_a_set_holds_a_pin_exactly_a_pinned_restatement_to_its_value(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """memory.set's commit: a pin is held to the very head it read, a restatement of a
    pinned row (which keeps the pin) only to its value and pin, and any write to the
    tombstone it read. The restatement is the one memory.set's guard found, a row stored
    without content_sha256 included."""
    from server.memory.api.models_crud import MemorySetInput
    from server.memory.app import set_commit

    admissions: list[Any] = []

    async def commit(_rows: Any, *, admission: Any, **_kw: Any) -> None:
        admissions.append(admission)

    monkeypatch.setattr(set_commit.pg_publish, "commit", commit)

    async def recheck(read: Any, *, pinned: bool, restated: bool = False) -> Any:
        row = _version_row(version=8, pinned=int(pinned))
        w = set_commit._SetWrite(
            input=MemorySetInput(
                org="o",
                namespace="ns",
                agent="claude-code",
                memory_key="deploy_window",
                value="Tue and Thu only; never Friday.",
                pinned=pinned,
            ),
            version=8,
            retyped_from="",
            existing=None if read is None or read.tombstoned_at else read,
            expires_at=None,
            head=read,
            memory_row=row,
            restated=restated,
        )
        await set_commit.commit_set_rows(w, [row], 0)
        return lambda head: admissions[-1].recheck(identity_key(row), head)

    plain = _version_row(version=7)
    pins = await recheck(_hydrate(plain), pinned=True)
    with pytest.raises(pg_memory.HeadMoved):  # same value, newer, unpinned
        pins({**plain, "version": 9})
    pinned = {**plain, "pinned": 1, "content_sha256": ""}
    restates = await recheck(_hydrate(pinned), pinned=True, restated=True)
    restates({**pinned, "version": 9, "reinforcement_count": 2})
    gone = _version_row(version=9, tombstoned_at=datetime(2026, 1, 1))
    for read in (None, _hydrate(_version_row(version=5, tombstoned_at=datetime(2026, 1, 1)))):
        with pytest.raises(pg_memory.HeadMoved):
            (await recheck(read, pinned=False))(gone)


def test_a_batch_holds_each_key_as_memory_set_does() -> None:
    """memory.bulk_set rechecks a key it pins against the very head it read, a pinned row
    it restates against that row's value and pin, and a key it found deleted against that
    tombstone."""
    from server.memory.app.bulk_rows import _BulkWriteState
    from server.memory.app.bulk_set import _batch_recheck

    def batch(read: dict[str, Any], row: dict[str, Any]) -> Any:
        state = _BulkWriteState(memory_rows=[row])
        if read.get("tombstoned_at") is None:
            state.existing_rows = {"deploy_window": _hydrate(read)}
            state.existing_sha = {"deploy_window": read["content_sha256"]}
        else:
            state.deleted_heads = {"deploy_window": _hydrate(read)}
        return lambda head: _batch_recheck(state)(identity_key(row), head)

    plain = _version_row(version=7, content_sha256="a")
    pins = batch(plain, _version_row(version=8, content_sha256="b", pinned=1))
    with pytest.raises(pg_memory.HeadMoved):  # a newer plain value would leave it unpinned
        pins({**plain, "version": 9})
    pinned = {**plain, "pinned": 1}
    restates = batch(pinned, {**pinned, "version": 8})
    restates({**pinned, "version": 9, "reinforcement_count": 2})
    with pytest.raises(pg_memory.HeadMoved):
        restates({**pinned, "version": 9, "value": "Mondays only.", "content_sha256": "c"})
    deleted = _version_row(version=7, tombstoned_at=datetime(2026, 1, 1))
    over = batch(deleted, _version_row(version=8, content_sha256="b"))
    over(deleted)
    with pytest.raises(pg_memory.HeadMoved):
        over({**deleted, "version": 9})


@pytest.mark.asyncio
async def test_a_head_that_keeps_moving_is_contended_after_the_rounds(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from server.memory.api.models_crud import MemorySetInput
    from server.memory.app import write
    from server.memory.store.pg_memory import HeadMoved
    from server.settings import settings

    monkeypatch.setattr(settings, "storage_authority", "postgres")
    monkeypatch.setattr(settings, "pg_admission_rounds", 2)
    passes: list[int] = []

    async def _once(input: object, **_: object) -> object:
        passes.append(1)
        raise HeadMoved()

    monkeypatch.setattr(write, "_memory_set_once", _once)
    inp = MemorySetInput(org="o", namespace="n", agent="a", memory_key="k", value="v")
    with pytest.raises(pg_memory.AdmissionContendedError):
        await write._memory_set_phases(inp)
    assert len(passes) == 2


def _bulk_input() -> Any:
    from server.memory.api.models_bulk import MemoryBulkSetInput

    return MemoryBulkSetInput(
        org="o", namespace="n", agent="a", entries=[{"memory_key": "k", "value": "v"}]
    )


def _bulk_postgres(monkeypatch: pytest.MonkeyPatch) -> Any:
    """bulk_set under the Postgres authority, on a manual clock."""
    from server.memory.app import bulk_rows, bulk_set
    from server.settings import settings
    from tests.unit.clock_fake import ManualClock

    clock = ManualClock(t=100.0)
    monkeypatch.setattr(settings, "storage_authority", "postgres")
    monkeypatch.setattr(settings, "pg_admission_deadline_ms", 100)
    monkeypatch.setattr(settings, "pg_admission_rounds", 3)
    monkeypatch.setattr(bulk_rows.time, "monotonic", clock.monotonic)
    monkeypatch.setattr(
        bulk_set, "get_embedder", lambda: type("E", (), {"model_name": "m", "dim": 2})()
    )
    return clock


@pytest.mark.asyncio
async def test_a_batch_whose_scope_keeps_moving_is_contended_at_the_deadline(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from server.memory.app import bulk_set

    clock = _bulk_postgres(monkeypatch)
    passes: list[int] = []

    async def _once(input: object, embedder: object, retry: Any, **_: object) -> object:
        passes.append(1)
        clock.advance(0.06)
        retry.start()  # as the batch's commit does
        raise pg_memory.AdmissionMoved({("o", "n"): 1})

    monkeypatch.setattr(bulk_set, "_bulk_set_once", _once)
    with pytest.raises(pg_memory.AdmissionContendedError):
        await bulk_set.handle_memory_bulk_set(_bulk_input())
    assert len(passes) == 3  # the deadline runs from the first commit, at the end of pass 1


@pytest.mark.asyncio
async def test_a_batch_whose_scope_moves_more_often_than_the_rounds_still_commits(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Rounds bound a head that keeps changing; a moved scope is bound by the deadline."""
    from server.memory.app import bulk_set

    _bulk_postgres(monkeypatch)
    passes: list[int] = []
    committed = MemoryBulkSetOutput(written=[])

    async def _once(input: object, embedder: object, retry: Any, **_: object) -> object:
        passes.append(1)
        retry.start()
        if len(passes) <= 5:
            raise pg_memory.AdmissionMoved({("o", "n"): len(passes)})
        return committed

    monkeypatch.setattr(bulk_set, "_bulk_set_once", _once)
    assert await bulk_set.handle_memory_bulk_set(_bulk_input()) is committed
    assert len(passes) == 6


@pytest.mark.asyncio
async def test_a_batch_whose_head_keeps_moving_is_contended_after_the_rounds(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from server.memory.app import bulk_set

    _bulk_postgres(monkeypatch)
    passes: list[Any] = []

    async def _once(input: object, embedder: object, retry: Any, **_: object) -> object:
        passes.append(retry)
        raise pg_memory.HeadMoved()

    monkeypatch.setattr(bulk_set, "_bulk_set_once", _once)
    with pytest.raises(pg_memory.AdmissionContendedError):
        await bulk_set.handle_memory_bulk_set(_bulk_input())
    assert len(passes) == 3 and passes[0] is passes[2]  # one retry state across the starts


def test_a_nul_character_is_refused_before_the_commit() -> None:
    from server.core.errors import ValidationError

    with pytest.raises(ValidationError, match="value"):
        pg_memory.encode_row({"memory_key": "k", "value": "a\x00b"})
    with pytest.raises(ValidationError, match="tags"):
        pg_memory.encode_row({"memory_key": "k", "tags": ["ok", "x\x00"]})
    assert pg_memory.encode_row({"memory_key": "k", "value": "ab"})["value"] == "ab"


@pytest.mark.asyncio
async def test_a_write_that_starts_over_embeds_each_text_once() -> None:
    from server.memory.app.reused_vectors import ReusedVectors

    calls: list[tuple[str, str]] = []

    class _Counting:
        model_name, dim = "m", 1

        async def embed(self, text: str) -> list[float]:
            calls.append(("query", text))
            return [float(len(text) + 10)]

        async def embed_many(self, texts: list[str]) -> list[list[float]]:
            calls.extend(("document", text) for text in texts)
            return [[float(len(text))] for text in texts]

    vectors = ReusedVectors(_Counting())
    assert await vectors.embed_many(["a", "bb", "a"]) == [[1.0], [2.0], [1.0]]
    assert await vectors.embed("bb") == [12.0]
    assert await vectors.embed_many(["ccc", "a"]) == [[3.0], [1.0]]
    assert calls == [("document", "a"), ("document", "bb"), ("query", "bb"), ("document", "ccc")]


class _Unavailable(Exception):
    sqlstate = "57014"  # a statement timeout


class _FakeTx:
    def __init__(self, *, commit_fails: bool = False, rollback_fails: bool = False) -> None:
        self.commit_fails, self.rollback_fails = commit_fails, rollback_fails

    async def start(self) -> None:
        pass

    async def commit(self) -> None:
        if self.commit_fails:
            raise _Unavailable()

    async def rollback(self) -> None:
        if self.rollback_fails:
            raise RuntimeError("rollback failed")


def _fake_connection(monkeypatch: pytest.MonkeyPatch, tx: _FakeTx) -> None:
    from contextlib import asynccontextmanager

    from server.core import pg

    class _Conn:
        def transaction(self) -> _FakeTx:
            return tx

        def is_closed(self) -> bool:
            return False

        async def execute(self, sql: str) -> None:
            raise AssertionError(f"the transaction ran {sql!r} of its own")

    @asynccontextmanager
    async def _connection():
        yield _Conn()

    monkeypatch.setattr(pg, "connection", _connection)


@pytest.mark.asyncio
async def test_a_retryable_error_in_a_transaction_is_503_and_a_failed_rollback_never_hides_it(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from server.core import pg

    _fake_connection(monkeypatch, _FakeTx(rollback_fails=True))
    with pytest.raises(pg.PostgresUnavailableError) as e:
        async with pg.transaction():
            raise _Unavailable()
    assert e.value.status_code == 503 and not e.value.extra.get("outcome_unknown")
    with pytest.raises(KeyError):
        async with pg.transaction():
            raise KeyError("not Postgres's")


@pytest.mark.asyncio
async def test_a_commit_whose_answer_was_lost_says_its_outcome_is_unknown(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from server.core import pg

    _fake_connection(monkeypatch, _FakeTx(commit_fails=True))
    with pytest.raises(pg.PostgresUnavailableError) as e:
        async with pg.transaction():
            pass
    assert e.value.extra.get("outcome_unknown") is True


def _claim(seq: int, targets: int, *, ns: str = "n", attempts: int = 1) -> pg_memory.Claimed:
    return pg_memory.Claimed(
        org="o",
        namespace=ns,
        seq=seq,
        targets=targets,
        lease_token=2,
        attempts=attempts,
        row={"memory_key": f"k{seq}"},
        audit={},
        deadline=0.0,
        # Old enough that a claim with no vectors staged is sent as a stub, not held back.
        age_s=pg_memory.STAGE_MISS_AFTER_S,
    )


async def test_delivery_retains_only_the_document_admission_withheld(monkeypatch) -> None:
    """A document admission withheld was not sent: its claim is held back, due again in
    0.2 s, not left leased to its end while its writer waits for it."""
    from dataclasses import replace

    from server.memory.app import after_write, pg_delivery
    from server.memory.store import pg_publish

    claims = [
        replace(
            _claim(i, pg_memory.SEARCH_DOC),
            lease_token=10 + i,
            deadline=time.monotonic() + 60,
            row={
                "org": "o",
                "namespace": "n",
                "agent": "a",
                "user_id": "u",
                "session_id": "s",
                "memory_key": f"k{i}",
                "version": i,
            },
        )
        for i in range(1, 5)
    ]
    completed, held_back, indexed = [], [], []

    async def none(*a, **kw):
        return None

    async def held(keys, **kw):
        assert keys == [pg_publish.document_key(c.row) for c in claims]  # one read
        return {pg_publish.document_key(claims[0].row): "m"}

    async def heads(owed, deadline):
        assert [c.seq for c in owed] == [2, 3, 4]
        return [replace(claims[2], row={**claims[2].row, "version": 30}), claims[3]]

    def documents(built, **kw):
        return [dict(c.row) for c in built]

    async def insert(rows, **kw):
        assert [r["version"] for r in rows] == [30, 4]
        return rows[:1]

    async def complete_each(clears):
        completed.extend(clears)

    async def hold_back(owed):
        held_back.extend(c.seq for c in owed)

    monkeypatch.setattr("server.core.ch.get_client", lambda: object())
    monkeypatch.setattr(pg_publish, "publish_rows", none)
    monkeypatch.setattr(pg_publish, "held_document_keys", held)
    monkeypatch.setattr(pg_publish, "retire_decision_records", none)
    monkeypatch.setattr(pg_delivery, "_still_heads", heads)
    monkeypatch.setattr(pg_delivery, "_search_documents", documents)
    monkeypatch.setattr(pg_delivery, "_retire_old_vectors", none)
    monkeypatch.setattr("server.memory.store.insert_embedding_rows", insert)
    monkeypatch.setattr(after_write, "index_late_rows", lambda rows, **kw: indexed.extend(rows))
    monkeypatch.setattr(pg_memory, "complete_each", complete_each)
    monkeypatch.setattr(pg_memory, "hold_back", hold_back)
    assert await pg_delivery._publish(claims) == 3
    # The document held (marked under the model held), the one whose key's head moved on
    # (sent nothing, no marker) and the one sent onto a newer copy of its row.
    doc = pg_memory.SEARCH_DOC
    assert completed == [
        pg_memory.Clear(("o", "n", 1), doc, 11, 0, "m"),
        pg_memory.Clear(("o", "n", 2), doc, 12, doc, ""),
        pg_memory.Clear(("o", "n", 3), doc, 13, 0, ""),
    ]
    assert held_back == [4] and [r["version"] for r in indexed] == [30]


@pytest.mark.parametrize("queue_fails", [False, True])
async def test_delivery_queues_the_rows_it_publishes_without_a_vector(
    monkeypatch: pytest.MonkeyPatch, queue_fails: bool
) -> None:
    """A restore batch whose publication is pending is committed with no search document
    owed, and its request queues nothing. The delivery worker queues each live, embedded
    row it publishes that way for the embedding worker, once the memory rows are in:
    without it a restored key that holds a vector keeps the vector of its older text.
    A row whose document the delivery builds, a delete, a `high` row and a claim whose
    memory row was already in are not queued, and a queue that fails leaves the
    publish as it is.

    A key whose newest revision in the publish gets its document from a claim of the
    same publish is not queued either: its stub would land at the version of that
    document, just before it. That is a pin of a `memory.set` beside it, and a restored
    row under a `memory.set`. A restore over a `memory.set` of other content is queued:
    the older claim's document is not built. Nor is a copy queued whose document an
    earlier delivery, claimed by another sender, still owes: that delivery builds it."""
    from dataclasses import replace

    from server.memory.app import pg_delivery
    from server.memory.store import pg_publish

    plain = pg_memory.MEMORY_ROW | pg_memory.AUDIT_ROW

    def claim(seq: int, targets: int, **row: Any) -> pg_memory.Claimed:
        identity = {"org": "o", "namespace": "n", "agent": "a", "user_id": "-", "session_id": "-"}
        head = {"memory_type": "semantic", "sensitivity": "low", "tombstoned_at": None}
        return replace(
            _claim(seq, targets),
            deadline=time.monotonic() + 60,
            row={**identity, **head, "memory_key": f"k{seq}", "version": seq, **row},
        )

    claims = [
        claim(1, plain),  # a restored row
        claim(2, plain | pg_memory.SEARCH_DOC),  # memory.set: its document is built here
        claim(3, plain, tombstoned_at=datetime.now(UTC)),
        claim(4, plain | pg_memory.OLD_VECTORS, sensitivity="high"),
        claim(5, pg_memory.AUDIT_ROW),  # its memory row is in: its request queued it
        claim(6, plain),
        claim(7, plain | pg_memory.SEARCH_DOC, memory_key="pinned", content_sha256="a" * 64),
        claim(8, plain, memory_key="pinned", content_sha256="a" * 64),  # a pin of 7
        claim(9, plain, memory_key="set-over", content_sha256="a" * 64),  # a restored row
        claim(10, plain | pg_memory.SEARCH_DOC, memory_key="set-over", content_sha256="b" * 64),
        claim(11, plain | pg_memory.SEARCH_DOC, memory_key="restored", content_sha256="a" * 64),
        claim(12, plain, memory_key="restored", content_sha256="b" * 64),  # a restore over 11
        claim(13, plain, memory_key="copied"),  # a status copy: its document is owed elsewhere
    ]
    events: list[Any] = []

    async def publish_rows(rows: Any, *a: Any, **kw: Any) -> None:
        events.append(("published", [r["memory_key"] for r in rows]))

    async def queue(keys: Any, *, embedding_model: str, ch: Any) -> list[Any]:
        events.append(("queued", list(keys), embedding_model))
        if queue_fails:
            raise RuntimeError("the embeddings insert is down")
        return []

    async def none(*a: Any, **kw: Any) -> None:
        return None

    async def no_heads(*a: Any, **kw: Any) -> list[Any]:
        return []

    def no_documents(*a: Any, **kw: Any) -> list[Any]:
        return []

    async def nothing_held(*a: Any, **kw: Any) -> dict[Any, str]:
        return {}

    async def owed(keys: Any) -> set[Any]:
        return {k for k in keys if k[-1] == "copied"}

    class _Embedder:
        model_name = "served-model"

    monkeypatch.setattr("server.core.ch.get_client", lambda: object())
    monkeypatch.setattr("server.embedding.get_embedder", lambda: _Embedder())
    monkeypatch.setattr("server.memory.store.queue_for_embedding", queue)
    monkeypatch.setattr(pg_publish, "publish_rows", publish_rows)
    monkeypatch.setattr(pg_publish, "held_document_keys", nothing_held)
    monkeypatch.setattr(pg_publish, "retire_decision_records", none)
    monkeypatch.setattr(pg_delivery, "_still_heads", no_heads)
    monkeypatch.setattr(pg_delivery, "_search_documents", no_documents)
    monkeypatch.setattr(pg_delivery, "_retire_old_vectors", none)
    monkeypatch.setattr(pg_memory, "complete", none)
    monkeypatch.setattr(pg_memory, "complete_each", none)
    monkeypatch.setattr(pg_memory, "keys_owed_document", owed)

    assert await pg_delivery._publish(claims) == len(claims)
    key = ("o", "n", "a", "-", "-")
    pairs = ["pinned", "pinned", "set-over", "set-over", "restored", "restored"]
    assert events == [
        ("published", ["k1", "k2", "k3", "k4", "k6", *pairs, "copied"]),
        ("queued", [(*key, "k1"), (*key, "k6"), (*key, "restored")], "served-model"),
    ]


async def test_a_publish_reads_what_it_queues_before_it_sends_anything(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A Postgres read that fails while a publish picks the rows to queue for the
    embedding worker fails it before anything is sent: every target stays owed for a
    retry, and no row lands unqueued."""
    from server.memory.app import pg_delivery
    from server.memory.store import pg_publish

    identity = {"org": "o", "namespace": "n", "agent": "a", "user_id": "-", "session_id": "-"}
    head = {"memory_type": "semantic", "sensitivity": "low", "tombstoned_at": None}
    restored = replace(
        _claim(1, pg_memory.MEMORY_ROW | pg_memory.AUDIT_ROW),
        deadline=time.monotonic() + 60,
        replaced_lease_s=0.0,  # its audit row would go through the outbox
        row={**identity, **head, "memory_key": "k1", "version": 1},
    )

    async def down(keys: Any) -> set[Any]:
        raise ConnectionError("postgres is down")

    async def unsent(*a: Any, **kw: Any) -> None:
        raise AssertionError("nothing is sent before the read")

    monkeypatch.setattr("server.core.ch.get_client", lambda: object())
    monkeypatch.setattr(pg_memory, "keys_owed_document", down)
    monkeypatch.setattr(pg_memory, "defer_audits", unsent)
    monkeypatch.setattr(pg_publish, "publish_rows", unsent)
    assert pg_delivery._stored_without_vector(restored)
    with pytest.raises(ConnectionError):
        await pg_delivery._publish([restored])


async def test_with_delivery_off_a_write_answers_pending_at_its_commit(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """No lane sends a commit with LOOM_PG_DELIVERY_ENABLED off: its writer answers
    PUBLICATION_PENDING at once instead of reading Postgres until its lease ends."""
    from server.memory.store import pg_publish
    from server.settings import settings

    async def owing(seqs: Any, owed: int) -> bool:
        raise AssertionError("no lane publishes it: nothing to wait for")

    monkeypatch.setattr(settings, "pg_delivery_enabled", False)
    monkeypatch.setattr(pg_memory, "owing", owing)
    committed = pg_memory.Committed(
        rows=[], audits=[], seqs=[("o", "n", 1)], targets=[3], deadline=time.monotonic() + 60
    )
    with pytest.raises(pg_lease.PublicationPending):
        await pg_publish.publish(committed)


async def test_a_writer_reads_its_publication_less_often_the_longer_it_waits(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A writer reads whether its commit is published every `POLL_S` for two lane passes,
    within which a lane usually publishes it; after that each pause doubles, up to a pass:
    a writer the lanes are slow for reads Postgres a few times a pass."""
    from server.memory.store import pg_publish
    from server.settings import settings

    reads = iter([True] * 11 + [False])
    pauses: list[float] = []
    clock = [0.0]

    async def owing(seqs: Any, owed: int) -> bool:
        clock[0] += 0.001  # a read takes a millisecond
        return next(reads)

    async def sleep(s: float) -> None:
        pauses.append(s)
        clock[0] += s

    monkeypatch.setattr(settings, "pg_delivery_enabled", True)
    monkeypatch.setattr(settings, "pg_publish_interval_ms", 100)
    monkeypatch.setattr(pg_memory, "owing", owing)
    monkeypatch.setattr(pg_publish, "asyncio", SimpleNamespace(sleep=sleep))
    monkeypatch.setattr(pg_publish, "time", SimpleNamespace(monotonic=lambda: clock[0]))
    assert await pg_publish._published([("o", "n", 1)], 60.0)
    poll = pg_publish.POLL_S
    # 0.2 s of reads 25 ms apart, then 50 ms and a pass of 100 ms
    assert pauses == pytest.approx([0.0, *[poll] * 8, 2 * poll, 0.1, 0.1])


async def test_a_delivery_withheld_by_admission_counts_no_success_or_failure(monkeypatch) -> None:
    from server.memory.app import pg_delivery

    async def renew(claims):
        return claims

    async def withheld(claims, **kw):
        return 0

    async def unexpected(*a, **kw):
        raise AssertionError("withholding counts no failure")

    monkeypatch.setattr(pg_memory, "renew", renew)
    monkeypatch.setattr(pg_memory, "record_failure", unexpected)
    monkeypatch.setattr(pg_delivery, "_publish", withheld)
    assert await pg_delivery.publish_claims(
        [_claim(1, pg_memory.SEARCH_DOC)], refused=[], worker=True
    ) == (0, 0)


@pytest.mark.parametrize("present", [False, True])
async def test_a_copy_settles_only_an_exact_document_held_in_clickhouse(monkeypatch, present):
    from server.memory.store import lifecycle, pg_publish

    row = {
        "org": "o",
        "namespace": "n",
        "agent": "a",
        "user_id": "u",
        "session_id": "s",
        "memory_key": "k",
        "version": 7,
    }
    seq, completed = ("o", "n", 3), []

    async def held(keys, **kw):
        assert keys == [pg_publish.document_key(row)]
        return {keys[0]: "m"} if present else {(*keys[0][:-1], 6): "m"}

    async def complete_each(clears):
        completed.extend(clears)

    monkeypatch.setattr(pg_publish, "held_document_keys", held)
    monkeypatch.setattr(pg_memory, "complete_each", complete_each)
    await lifecycle._settle_documents(SimpleNamespace(rows=[row], seqs=[seq]), [True], ch=object())
    # Under the writer's own lease, naming the model of the copy held, which its marker
    # witnesses.
    clear = pg_memory.Clear(seq, pg_memory.SEARCH_DOC, pg_memory.FIRST_TOKEN, model="m")
    assert completed == ([clear] if present else [])


@pytest.mark.asyncio
async def test_a_revision_clickhouse_keeps_refusing_holds_back_only_itself(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from server.memory.app import pg_delivery
    from server.settings import settings

    monkeypatch.setattr(settings, "pg_delivery_max_attempts", 3)
    published: list[tuple[list[int], bool]] = []
    failed: list[int] = []

    async def _publish(claims: list[pg_memory.Claimed], *, stub: bool = False, **_: Any) -> int:
        if any(c.seq == 2 for c in claims) and not stub:
            raise RuntimeError("refused")
        published.append(([c.seq for c in claims], stub))
        return len(claims)

    async def _record_failure(
        claims: list[pg_memory.Claimed], error: BaseException, *, park: bool = False
    ) -> int:
        failed.extend(c.seq for c in claims)
        return len(claims)

    async def _renew(claims: list[pg_memory.Claimed]) -> list[pg_memory.Claimed]:
        return list(claims)

    monkeypatch.setattr(pg_delivery, "_publish", _publish)
    monkeypatch.setattr(pg_memory, "record_failure", _record_failure)
    monkeypatch.setattr(pg_memory, "renew", _renew)
    everything = pg_memory.MEMORY_ROW | pg_memory.SEARCH_DOC
    claims = [_claim(1, everything), _claim(2, everything), _claim(5, everything, ns="m")]
    assert (await pg_delivery.publish_claims(claims, refused=[], worker=True))[0] == 2
    # n first (it holds the oldest claim), one by one; then namespace m
    assert published == [([1], False), ([5], False)]
    assert failed == [2]

    # On its last attempt a claim owing only its search document lands as a stub.
    published.clear()
    assert (
        await pg_delivery.publish_claims(
            [_claim(2, pg_memory.SEARCH_DOC, attempts=3)], refused=[], worker=True
        )
    )[0] == 1
    assert published == [([2], True)]

    # A stub refused too parks that claim alone; the rest of the pass is published.
    async def _refuse_2(claims: list[pg_memory.Claimed], *, stub: bool = False, **_: Any) -> int:
        if any(c.seq == 2 for c in claims):
            raise RuntimeError("refused")
        published.append(([c.seq for c in claims], stub))
        return len(claims)

    monkeypatch.setattr(pg_delivery, "_publish", _refuse_2)
    published.clear()
    last = [_claim(2, pg_memory.SEARCH_DOC, attempts=3), _claim(7, everything, ns="z")]
    assert (await pg_delivery.publish_claims(last, refused=[], worker=True))[0] == 1
    assert published == [([7], False)]


@pytest.mark.asyncio
async def test_a_call_without_a_key_never_commits_under_the_previous_calls_key() -> None:
    """An MCP batch runs its calls in one context: the claim one call bound is
    forgotten before the next is admitted."""

    from server.core import idempotency
    from server.transport import gates

    idempotency._bound.set(("o", "the previous call's key", 1))
    op = SimpleNamespace(idempotent=True, read_only=False, replays=True)  # all but the key
    replay = await gates.idempotency_check(op, None, None, "", object())
    assert replay.scope is None
    assert idempotency.bound_key() is None


def test_only_an_op_whose_answer_replays_marks_its_key_committed() -> None:
    """profile.set writes through memory.set: its key is not marked committed, since
    the committed replay would answer in memory.set's shape."""
    from server.core import idempotency

    for op, marks in (
        ("memory.set", True),
        ("memory.bulk_set", True),
        ("memory.append_batch", True),
        ("profile.set", False),
    ):
        idempotency._bound.set(("o", "k", 1))
        idempotency._bound_op.set(op)
        assert (idempotency.bound_key() is not None) is marks, op
    idempotency.unbind()
    assert idempotency.bound_key() is None


def test_the_authoritys_erasure_step_leads_the_erasing_steps_and_runs_only_under_it(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from server.erasure.app.saga_steps import NAMESPACE_STEPS, USER_STEPS, authority_steps
    from server.erasure.store.census import census_tables
    from server.settings import settings

    monkeypatch.setattr(settings, "storage_authority", "postgres")
    # The refusals are captured again once `pg_memory.delete` has waited out its
    # deliveries' publishers, before any ClickHouse step removes what they sent.
    assert [name for name, _ in authority_steps(USER_STEPS)][:3] == [
        "memory.refusals",
        "pg_memory.delete",
        "memory.refusals.delivered",
    ]
    # A namespace's sources stop first, so no sync turn writes into what the steps erase.
    names = [name for name, _ in authority_steps(NAMESPACE_STEPS)]
    # The workers delete the tokens before the step that deletes the account rows.
    assert names[:7] == [
        "memory.refusals",
        "knowledge_sources.retire",
        "knowledge_source_push.delete",
        "pg_memory.delete",
        "memory.refusals.delivered",
        "worker_credentials.revoke",
        "pg_knowledge.delete",
    ]
    assert set(PG_CENSUS) <= set(census_tables("namespace"))
    # Source worker rows name a sign-in owner, never an end user: namespace scope only.
    assert set(PG_CENSUS) - set(census_tables("user_id")) == PG_NAMESPACE_ONLY
    # Under Postgres the copy is the authority, so only the pre-copy's step is left out.
    for steps in (USER_STEPS, NAMESPACE_STEPS):
        names = [name for name, _ in authority_steps(steps)]
        assert names == [name for name, _ in steps if name != "authority_copy.forget"]
    monkeypatch.setattr(settings, "storage_authority", "clickhouse")
    for steps in (USER_STEPS, NAMESPACE_STEPS):
        names = [name for name, _ in authority_steps(steps)]
        assert "authority_copy.forget" in names
        assert all(not name.startswith("pg_") for name in names)
        assert "memory.refusals.delivered" not in names
        assert "worker_credentials.revoke" not in names
    assert not set(PG_CENSUS) & set(census_tables("user_id"))


@pytest.mark.asyncio
async def test_a_guard_reads_the_blacklist_again_when_another_replica_changed_it(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The write captured a policy generation the cache was not loaded at: the guard
    reloads before it checks, whatever the cache's own staleness says, and neither the
    check nor the reload reads the watermark."""
    from server.memory.app import blacklist_guard

    loads: list[bool] = []
    checks: list[bool] = []

    async def _refresh(*, watermark: bool = True) -> None:
        loads.append(watermark)

    async def _fresh(*, watermark: bool = True) -> bool:
        checks.append(watermark)
        return False

    monkeypatch.setattr(pg, "enabled", lambda: True)
    monkeypatch.setattr(blacklist_guard, "_refresh_cache", _refresh)
    monkeypatch.setattr(blacklist_guard, "_is_stale", _fresh)
    monkeypatch.setattr(blacklist_guard, "_covered", {})
    await blacklist_guard._ensure_loaded({("o", "*"): 3})
    await blacklist_guard._ensure_loaded({("o", "*"): 3})
    await blacklist_guard._ensure_loaded({("o", "*"): 4})
    await blacklist_guard._ensure_loaded(None)
    assert loads == [False, False]
    assert checks == [False, True]  # a write without generations keeps the watermark


def _hit(key: str, *, user: str | None = "u", version: int = 5, source: str = "fact") -> Any:
    from server.memory.api.models_search import _MemorySearchHit

    hit = _MemorySearchHit(
        memory_key=key,
        memory_type="semantic",
        content_excerpt=key,
        distance=0.1,
        similarity=0.9,
        source=source,
        version=version,
        namespace="n",
        session_id="s",
    )
    hit._row_identity = None if user is None else ("a", user, "s")
    return hit


@pytest.mark.asyncio
async def test_a_stale_hit_is_replaced_from_the_remainder_and_left_off_the_next_page(
    monkeypatch: pytest.MonkeyPatch,
) -> None:

    from server.memory.app.search import pg_validation
    from server.settings import settings

    monkeypatch.setattr(settings, "storage_authority", "postgres")
    gone = {"p2", "t1"}

    async def _live(org: str, ids: list[tuple[Any, ...]]) -> set[tuple[Any, ...]]:
        return {i for i in ids if i[4] not in gone}

    async def _heads(org: str, ids: list[tuple[Any, ...]]) -> dict[Any, Any]:
        return {}

    monkeypatch.setattr(pg_memory, "live_versions", _live)
    monkeypatch.setattr(pg_memory, "chunk_heads", _heads)
    page = [_hit("p1"), _hit("p2"), _hit("p3"), _hit("chunk:s:0", source="chunk")]
    tail = [_hit("t1"), _hit("t2"), _hit("nobody", user=None), _hit("t4"), _hit("t5")]
    ctx = SimpleNamespace(
        input=SimpleNamespace(org="o", namespace="n", as_of=None),
        final_hits=page,
        page_tail=tail,
        candidates_total=9,
        stale_dropped=0,
        actual_work={},
    )
    kept = await pg_validation.validate(ctx)
    # p2 dropped; t1 (stale) passed over while refilling to 4; the identity-less row is
    # left off the remainder and the total. Every stale row read is counted.
    assert [h.memory_key for h in kept] == ["p1", "p3", "chunk:s:0", "t2"]
    assert ctx.stale_dropped == 3 and ctx.candidates_total == 6
    assert [h.memory_key for h in ctx.page_tail] == ["t4", "t5"]


@pytest.mark.asyncio
async def test_a_folded_chunk_is_checked_by_its_parents_key(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from server.memory.app.search import pg_validation
    from server.settings import settings

    monkeypatch.setattr(settings, "storage_authority", "postgres")
    asked: list[Any] = []

    async def _live(org: str, ids: list[Any]) -> set[Any]:
        return set()

    async def _heads(org: str, ids: list[Any]) -> dict[Any, Any]:
        asked.extend(ids)
        return {("n", "a", "u", "long"): [("the long value", "semantic")]}

    monkeypatch.setattr(pg_memory, "live_versions", _live)
    monkeypatch.setattr(pg_memory, "chunk_heads", _heads)
    # The head's value is cut into chunk 0 with this hash, and no other.
    monkeypatch.setattr(
        pg_validation, "set_chunk_identities", lambda v, t, k, at_least=0: {(0, "sha")}
    )
    folded = _hit("long", user=None, version=0)
    folded.score_components = {"folded_from_chunk": 3.0}
    folded._row_chunk = ("a", "u", 0, "sha")
    old = _hit("long", user=None, version=0)
    old.score_components = {"folded_from_chunk": 1.0}
    old._row_chunk = ("a", "u", 0, "an older value's chunk")
    hits = [folded, _hit("bare", user=None), old]
    assert await pg_validation.stale_flags("o", "n", hits) == [False, True, True]
    assert asked == [("n", "a", "u", "long")]


async def test_a_hit_made_from_a_chunk_is_judged_by_its_row_and_its_chunk(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A chunk made into its row's hit shows the chunk's type: its own row (session and
    version) must still be served, under any type, and the head must still cut the chunk.
    A row lifting a chunk's passage is checked by its type and by the chunk. A chunk whose
    row in its session is gone is refused, though another session's head still cuts it."""
    from server.memory.app.retrieval.pool import ChunkId, SetChunkRow, fold_set_chunks
    from server.memory.app.search import pg_validation
    from server.memory.app.search.vector_legs import _stamp_row_fields
    from server.memory.domain.search_types import SearchHit
    from server.settings import settings

    monkeypatch.setattr(settings, "storage_authority", "postgres")
    live = {
        ("n", "a", "u", "s1", "long", "", 7, ""),
        ("n", "a", "u", "s1", "long", "semantic", 7, ""),
    }
    asked: list[Any] = []

    async def _live(org: str, ids: list[Any]) -> set[Any]:
        asked.extend(ids)
        return live & set(ids)

    async def _heads(org: str, ids: list[Any]) -> dict[Any, Any]:
        return {i: [("the long value", "semantic")] for i in ids}

    monkeypatch.setattr(pg_memory, "live_versions", _live)
    monkeypatch.setattr(pg_memory, "chunk_heads", _heads)
    monkeypatch.setattr(
        pg_validation, "set_chunk_identities", lambda v, t, k, at_least=0: {(2, "sha")}
    )
    chunk = SearchHit(
        memory_key="chunk:memory.set:long:2",
        memory_type="episodic",
        content_excerpt="a passage",
        distance=0.1,
        rank_score=0.9,
        source="chunk",
        parent_memory_key="long",
        identity=("a", "u", "memory.set:long"),
        chunk_sha256="sha",
    )

    def _folded(session: str, *, pooled: bool) -> Any:
        rows = {ChunkId("a", "u", "long", 2, "sha"): SetChunkRow(("a", "u", session), 7, ())}
        row = replace(chunk, memory_key="long", source="fact", parent_memory_key="")
        row = replace(row, identity=("a", "u", session), version=7, memory_type="semantic")
        (made,) = fold_set_chunks(
            [replace(row, rank_score=0.1), chunk] if pooled else [chunk], rows
        )
        assert made.chunk == ("a", "u", 2, "sha")
        return _stamp_row_fields(made, _hit("long", version=7))

    made, lifted, gone = (
        _folded("s1", pooled=False),
        _folded("s1", pooled=True),
        _folded("s2", pooled=False),
    )
    for wire, session in ((made, "s1"), (lifted, "s1"), (gone, "s2")):
        wire._row_identity = ("a", "u", session)
    assert made._chunk_typed and not lifted._chunk_typed
    assert await pg_validation.stale_flags("o", "n", [made, lifted, gone]) == [False, False, True]
    assert sorted(i[3:6] for i in asked) == [
        ("s1", "long", ""),
        ("s1", "long", "semantic"),
        ("s2", "long", ""),
    ]


async def test_a_hit_is_judged_by_the_content_hash_its_document_carries(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A hit's document hash goes to the authority with its version, so the document of
    a commit the authority lost is refused though the journal holds an older revision
    under its version. A hit showing a chunk's passage is judged by the chunk, and a
    value that is no content hash is not sent."""
    from server.memory.app.search import pg_validation
    from server.settings import settings

    monkeypatch.setattr(settings, "storage_authority", "postgres")
    head, lost = "a" * 64, "b" * 64
    asked: list[Any] = []

    async def _live(org: str, ids: list[Any]) -> set[Any]:
        asked.extend(ids)
        return {i for i in ids if i[7] != lost}

    async def _heads(org: str, ids: list[Any]) -> dict[Any, Any]:
        return {i: [("the long value", "semantic")] for i in ids}

    monkeypatch.setattr(pg_memory, "live_versions", _live)
    monkeypatch.setattr(pg_memory, "chunk_heads", _heads)
    monkeypatch.setattr(
        pg_validation, "set_chunk_identities", lambda v, t, k, at_least=0: {(0, "sha")}
    )
    hits = [_hit(key) for key in ("held", "lost", "unhashed", "placeholder", "lifted")]
    hits[0]._row_content_sha256 = head
    hits[1]._row_content_sha256 = lost
    hits[3]._row_content_sha256 = "0"
    hits[4]._row_content_sha256, hits[4]._row_chunk = lost, ("a", "u", 0, "sha")
    assert await pg_validation.stale_flags("o", "n", hits) == [False, True, False, False, False]
    assert {i[4]: i[7] for i in asked} == {
        "held": head,
        "lost": lost,
        "unhashed": "",
        "placeholder": "",
        "lifted": "",
    }


def test_a_parked_page_keeps_what_its_hits_are_checked_by(monkeypatch: pytest.MonkeyPatch) -> None:
    """A later page checks a parked hit as the first did: its row, chunk and version, and
    whether it shows a chunk's type."""
    from server.memory.app import search_pages
    from server.settings import settings

    monkeypatch.setattr(settings, "storage_authority", "postgres")
    hit = _hit("long", version=7)
    hit._row_chunk, hit._chunk_typed = ("a", "u", 2, "sha"), True
    back = search_pages.unparked(json.loads(json.dumps(search_pages._parked(hit))))
    assert back is not None
    assert back.model_dump()["agent"] == "a"
    assert (back._row_identity, back._row_chunk, back._chunk_typed) == (
        ("a", "u", "s"),
        ("a", "u", 2, "sha"),
        True,
    )


def _parked_page(hits: list[Any], **kw: Any) -> dict[str, Any]:
    from server.memory.app import search_pages

    return dict(
        json.loads(
            search_pages.encode_page(
                query="q",
                top_k=2,
                candidates_total=len(hits),
                tail=hits,
                namespaces_searched=["n"],
                namespaces_skipped=[],
                **kw,
            )
        )
    )


def _page_input(top_k: int) -> Any:
    from server.memory.api.models_search import MemorySearchInput

    return MemorySearchInput(org="o", namespace="n", query="q", top_k=top_k)


@pytest.fixture
def current_parked_heads(monkeypatch: pytest.MonkeyPatch) -> None:
    from server.memory.app.search import guidance

    async def heads(keys: list[tuple[str, ...]]) -> dict[tuple[str, ...], dict[str, Any]]:
        return {key: {"version": 42 if key[-1] == "k1" else 5, "status": "active"} for key in keys}

    monkeypatch.setattr(guidance, "guidance_heads", heads)


@pytest.mark.asyncio
async def test_a_parked_page_keeps_each_hits_identity(
    monkeypatch: pytest.MonkeyPatch, current_parked_heads: None
) -> None:
    from server.core import pg
    from server.memory.app.search.output import _parked_slice

    with monkeypatch.context() as m:  # parked under the Postgres authority
        m.setattr(pg, "enabled", lambda: True)
        payload = _parked_page([_hit("k1", version=42), _hit("k2", user=None)])
    hits, nxt, _ = await _parked_slice(_page_input(2), payload, 0, {"n"})
    assert [h._row_identity for h in hits] == [("a", "u", "s")]
    assert nxt == -1


@pytest.mark.asyncio
async def test_a_parked_page_reads_on_past_stale_rows_and_resumes_after_the_last_served(
    monkeypatch: pytest.MonkeyPatch,
    current_parked_heads: None,
) -> None:
    from server.memory.app.search import pg_validation
    from server.memory.app.search.output import _parked_slice

    async def _flags(org: str, namespace: str, hits: list[Any]) -> list[bool]:
        return [h.memory_key.startswith("stale") for h in hits]

    monkeypatch.setattr(pg_validation, "stale_flags", _flags)
    rows = [_hit("stale1"), _hit("a"), _hit("b"), _hit("stale2"), _hit("c")]
    payload = _parked_page(rows)
    hits, nxt, dropped = await _parked_slice(_page_input(2), payload, 0, {"n"})
    assert [h.memory_key for h in hits] == ["a", "b"] and (nxt, dropped) == (3, 1)
    hits, nxt, dropped = await _parked_slice(_page_input(2), payload, nxt, {"n"})
    assert [h.memory_key for h in hits] == ["c"] and (nxt, dropped) == (-1, 1)


@pytest.mark.asyncio
async def test_a_page_parked_for_a_date_filter_answers_as_expired(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A page marked `replay` holds today's rows filtered by a date. No search serves
    that, so the page answers as an expired one and reads no head."""
    from server.memory.api.models_search import MemorySearchInput
    from server.memory.app import search_pages
    from server.memory.app.search import guidance, output, pg_validation

    payload = _parked_page(
        [_hit("edited", version=5), _hit("unchanged", version=5)],
        first_page=[_hit("first"), _hit("second")],
    )

    async def _unread(*a: Any, **kw: Any) -> Any:
        raise AssertionError("an expired page reads nothing")

    async def _load(*a: Any, **kw: Any) -> dict[str, Any]:
        return payload

    monkeypatch.setattr(pg_validation, "stale_flags", _unread)
    monkeypatch.setattr(guidance, "guidance_heads", _unread)
    monkeypatch.setattr(search_pages, "load_page", _load)
    monkeypatch.setattr(output, "get_client", lambda: None)
    page = MemorySearchInput(
        org="o",
        namespace="n",
        query="q",
        top_k=2,
        page=search_pages.make_handle("page/" + "b" * 16, 0),
    )
    payload["replay"] = True
    out = await output._serve_parked_page(page)
    assert (out.results, out.abstain, out.abstain_code) == ([], True, "page_expired")
    assert out.next_page == ""


@pytest.mark.parametrize("namespace", ["*", ""])
@pytest.mark.asyncio
async def test_a_namespace_named_like_a_policy_scope_is_refused(namespace: str) -> None:
    """A namespace's generation shares its key with the policy generations: '*' and ''
    are refused before any statement runs."""
    from server.core.errors import ValidationError

    row = {"org": "o", "namespace": namespace, "memory_key": "k", "memory_id": str(uuid.uuid4())}
    with pytest.raises(ValidationError):
        await pg_memory.commit_versions([row], [{}], writer="human:test", rules={})


def test_a_page_parked_under_clickhouse_carries_revision_without_chunk_identity() -> None:
    from server.memory.app.search_pages import _parked

    hit = _hit("k1")
    hit._row_version, hit._row_chunk = 42, ("a", "u", 3, "sha")
    parked = _parked(hit)
    assert "row_chunk" not in parked
    assert parked["row_version"] == 42
    # The row's identity is kept: a later page tells a shared definition by it.
    assert "row_identity" in parked


@pytest.mark.asyncio
async def test_a_parked_page_keeps_each_hits_chunk_and_version(
    monkeypatch: pytest.MonkeyPatch,
    current_parked_heads: None,
) -> None:
    from server.core import pg
    from server.memory.app.search.output import _parked_slice

    hit = _hit("k1", version=0)
    hit._row_version, hit._row_chunk = 42, ("a", "u", 3, "sha")
    with monkeypatch.context() as m:  # parked under the Postgres authority
        m.setattr(pg, "enabled", lambda: True)
        payload = _parked_page([hit])
    (back,), _, _ = await _parked_slice(_page_input(1), payload, 0, {"n"})
    assert (back._row_version, back._row_chunk) == (42, ("a", "u", 3, "sha"))
    assert "row_version" not in back.model_dump() and back.version == 0


@pytest.mark.parametrize("held_when_parked", [True, False])
@pytest.mark.asyncio
async def test_a_later_page_drops_a_hit_whose_document_hash_is_not_its_heads(
    monkeypatch: pytest.MonkeyPatch, held_when_parked: bool
) -> None:
    """A parked hit keeps the content hash of its document's row, and a later page serves
    it only while the head that page reads holds that hash. The document of a commit the
    authority lost is dropped and counted, whether its key's head is an older revision
    or holds another body under the document's version. A page parked after the loss
    holds only the first: the head read at parking keeps a hit whose head holds another
    body under its version off the page, uncounted. The journal alone passes all of
    them: it holds a revision at or below each document's version."""
    from server.core import pg
    from server.memory.app.search import guidance
    from server.memory.app.search.output import _parked_slice

    monkeypatch.setattr(pg, "enabled", lambda: True)
    head, lost = "a" * 64, "b" * 64
    # Per key: its document's version and hash, and its head's version after the loss.
    docs = {"held": (9, head, 9), "older": (9, lost, 5), "reused": (9, lost, 9)}

    async def _live(org: str, ids: list[Any]) -> set[Any]:
        return {i for i in ids if i[7] in ("", head)}

    async def _chunks(org: str, ids: list[Any]) -> dict[Any, Any]:
        return {}

    def _heads(*, after_the_loss: bool) -> Any:
        async def read(keys: list[tuple[str, ...]]) -> dict[tuple[str, ...], dict[str, Any]]:
            held = {k: docs[k[-1]] for k in keys}
            return {
                k: {
                    "version": at if after_the_loss else version,
                    "content_sha256": head if after_the_loss else sha,
                    "status": "active",
                }
                for k, (version, sha, at) in held.items()
            }

        return read

    async def _unknown(org: str, rows: list[Any]) -> list[str]:
        return ["unknown"] * len(rows)

    monkeypatch.setattr(pg_memory, "live_versions", _live)
    monkeypatch.setattr(pg_memory, "chunk_heads", _chunks)
    monkeypatch.setattr(guidance, "guidance_code_states", _unknown)
    monkeypatch.setattr(guidance, "guidance_source_states", _unknown)
    hits = []
    for key, (version, sha, _) in docs.items():
        hit = _hit(key, version=version)
        hit._row_content_sha256 = sha
        hits.append(hit)
    # The tail as a search parks it: after the head read that records what it served.
    monkeypatch.setattr(guidance, "guidance_heads", _heads(after_the_loss=not held_when_parked))
    tail = await guidance.attach_search_guidance(_page_input(3), hits, snapshot_only=True)
    payload = _parked_page(tail)
    parked = {row["memory_key"]: row["guidance_content_sha256"] for row in payload["hits"]}
    # A head that holds another body under the document's version refuses it at parking.
    lost_keys = ["older", "reused"] if held_when_parked else ["older"]
    assert parked == {"held": head} | dict.fromkeys(lost_keys, lost)

    monkeypatch.setattr(guidance, "guidance_heads", _heads(after_the_loss=True))
    served, nxt, dropped = await _parked_slice(_page_input(3), payload, 0, {"n"})
    assert [h.memory_key for h in served] == ["held"]
    assert (nxt, dropped) == (-1, len(lost_keys))


@pytest.mark.asyncio
async def test_a_tier_row_the_authority_no_longer_serves_is_left_out_and_counted(
    monkeypatch: pytest.MonkeyPatch,
) -> None:

    from server.memory.app.search import pg_validation, tiers

    rows = [
        SimpleNamespace(
            memory_key=k,
            memory_type="semantic",
            value=k,
            created_at="",
            agent="a",
            user_id="u",
            session_id="s",
            version=7,
            run_id="",
        )
        for k in ("kept", "gone")
    ]

    async def _rows(*_: object, **__: object) -> list[object]:
        return rows

    async def _flags(org: str, namespace: str, hits: list[Any]) -> list[bool]:
        assert all(h._row_version == 7 for h in hits)
        return [h.memory_key == "gone" for h in hits]

    async def _annotate(*_: object) -> None:
        return None

    monkeypatch.setattr("server.memory.store.list_by_namespace", _rows)
    monkeypatch.setattr(tiers, "request_scope", lambda: None)
    monkeypatch.setattr(pg_validation, "stale_flags", _flags)
    monkeypatch.setattr("server.memory.app.code_link_reads.annotate_hits", _annotate)
    inp = SimpleNamespace(
        org="o", namespace="n", top_k=5, run_id="", anchor_first=2, recent_first=0
    )
    out, stale = await tiers._prepend_tier([], inp, "anchor_first", {}, work={})
    assert [h.memory_key for h in out] == ["kept"] and stale == 1


@pytest.mark.asyncio
async def test_a_refused_statement_is_the_claims_attempt_and_the_rest_still_publish(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A refused Postgres statement fails the same way on every pass: it counts on its
    claim, which parks at the limit, rather than ending each pass with nothing counted."""
    import asyncpg

    from server.memory.app import pg_delivery
    from server.settings import settings

    monkeypatch.setattr(settings, "pg_delivery_max_attempts", 3)
    recorded: list[tuple[int, bool]] = []
    published: list[int] = []
    refused = pg.PostgresRefusedError(asyncpg.exceptions.CheckViolationError("check"))

    async def _publish(claims: list[pg_memory.Claimed], *, stub: bool = False, **_: Any) -> int:
        if any(c.seq == 1 for c in claims):
            raise refused
        published.extend(c.seq for c in claims)
        return len(claims)

    async def _record(
        claims: list[pg_memory.Claimed], error: BaseException, *, park: bool = False
    ) -> int:
        recorded.extend((c.seq, park) for c in claims)
        return len(claims)

    async def _renew(claims: list[pg_memory.Claimed]) -> list[pg_memory.Claimed]:
        return list(claims)

    monkeypatch.setattr(pg_delivery, "_publish", _publish)
    monkeypatch.setattr(pg_memory, "record_failure", _record)
    monkeypatch.setattr(pg_memory, "renew", _renew)
    owed_row = pg_memory.MEMORY_ROW | pg_memory.SEARCH_DOC
    claims = [_claim(1, owed_row, attempts=2), _claim(2, owed_row, attempts=0)]
    assert await pg_delivery.publish_claims(claims, refused=[], worker=True) == (1, 1)
    assert recorded == [(1, True)] and published == [2]


@pytest.mark.parametrize("evidence", [True, False])
@pytest.mark.asyncio
async def test_a_failed_publish_counts_once_and_the_last_one_parks(
    monkeypatch: pytest.MonkeyPatch, evidence: bool
) -> None:
    """Attempts count refused publishes, and a publish alone its lease ran out on while
    ClickHouse took other rows; the refusal reaching LOOM_PG_DELIVERY_MAX_ATTEMPTS parks
    the delivery. With no stamp raised meanwhile, the one with no outcome counts nothing."""
    from server.memory.app import pg_delivery
    from server.settings import settings

    monkeypatch.setattr(settings, "pg_delivery_max_attempts", 3)
    recorded: list[tuple[int, bool]] = []
    released: list[tuple[int, bool]] = []
    # Raised just now by another process, or a minute before the send started.
    _stamped(monkeypatch, 0.0 if evidence else 60.0)

    async def _publish(claims: list[pg_memory.Claimed], *, stub: bool = False, **_: Any) -> None:
        if claims[0].seq == 2:
            raise pg_lease.PublicationPending()
        raise RuntimeError("refused")

    async def _record(
        claims: list[pg_memory.Claimed], error: BaseException, *, park: bool = False
    ) -> int:
        recorded.extend((c.seq, park) for c in claims)
        return len(claims)

    async def _renew(claims: list[pg_memory.Claimed]) -> list[pg_memory.Claimed]:
        return [replace(c, deadline=time.monotonic() + 30) for c in claims]

    async def _release(claims: list[pg_memory.Claimed]) -> None:
        return None

    async def _unanswered(claims: list[Any], *, counted: list[bool], **_: Any) -> None:
        released.extend((c.seq, n) for c, n in zip(claims, counted, strict=True))

    monkeypatch.setattr(pg_delivery, "_publish", _publish)
    monkeypatch.setattr(pg_memory, "record_failure", _record)
    monkeypatch.setattr(pg_memory, "renew", _renew)
    monkeypatch.setattr(pg_memory, "release", _release)
    monkeypatch.setattr(pg_memory, "release_unanswered", _unanswered)
    owed_row = pg_memory.MEMORY_ROW | pg_memory.SEARCH_DOC
    claims = [_claim(1, owed_row, attempts=2), _claim(2, owed_row, attempts=1)]
    counted = 2 if evidence else 1
    assert await pg_delivery.publish_claims(claims, refused=[], worker=True) == (0, counted)
    assert recorded == [(1, True)] and released == [(2, evidence)]


@pytest.mark.asyncio
async def test_a_namespace_whose_claims_are_all_gone_leaves_the_rest_of_the_pass(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from server.memory.app import pg_delivery

    published: list[str] = []

    async def _publish(claims: list[pg_memory.Claimed], *, stub: bool = False, **_: Any) -> int:
        published.extend(c.namespace for c in claims)
        return len(claims)

    async def _renew(claims: list[pg_memory.Claimed]) -> list[pg_memory.Claimed]:
        return [c for c in claims if c.namespace != "erased"]

    monkeypatch.setattr(pg_delivery, "_publish", _publish)
    monkeypatch.setattr(pg_memory, "renew", _renew)
    claims = [_claim(1, pg_memory.MEMORY_ROW, ns="erased"), _claim(2, pg_memory.MEMORY_ROW)]
    assert (await pg_delivery.publish_claims(claims, refused=[], worker=True))[0] == 1
    assert published == ["n"]


@pytest.mark.asyncio
async def test_a_last_attempt_its_lease_ran_out_on_publishes_its_stub_under_a_new_lease(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """An isolated claim's publish its lease ran out on while other inserts landed counts
    an attempt; past the limit, the claim's stub goes under a new lease."""
    import time
    from dataclasses import replace

    from server.memory.app import pg_delivery
    from server.settings import settings

    monkeypatch.setattr(settings, "pg_delivery_max_attempts", 2)
    stubs: list[pg_memory.Claimed] = []
    renewals: list[int] = []
    counted: list[bool] = []
    _stamped(monkeypatch, 0.0)  # another process's rows landed meanwhile

    async def _publish(claims: list[pg_memory.Claimed], *, stub: bool = False, **_: Any) -> int:
        pg_lease.check_lease(claims[0].deadline)
        if not stub:
            raise pg_lease.PublicationPending()  # the embedder outlasted the lease
        stubs.extend(claims)
        return len(claims)

    async def _renew(claims: list[pg_memory.Claimed]) -> list[pg_memory.Claimed]:
        renewals.append(len(claims))
        # The send's renewal is spent by the slow publish, which landed the memory row:
        # the stub's renewal reads only the search document owed.
        if len(renewals) == 1:
            return [replace(c, deadline=0.0) for c in claims]
        fresh = time.monotonic() + 30
        return [replace(c, targets=pg_memory.SEARCH_DOC, deadline=fresh) for c in claims]

    async def _record(*a: object, **kw: object) -> None:
        raise AssertionError("the stub landed: nothing is recorded")

    async def _unanswered(claims: list[Any], **flags: list[bool]) -> None:
        counted.extend(flags["counted"])

    monkeypatch.setattr(pg_delivery, "_publish", _publish)
    monkeypatch.setattr(pg_memory, "renew", _renew)
    monkeypatch.setattr(pg_memory, "record_failure", _record)
    monkeypatch.setattr(pg_memory, "release_unanswered", _unanswered)
    owed = pg_memory.MEMORY_ROW | pg_memory.SEARCH_DOC
    claim = replace(_claim(1, owed, attempts=1), isolate=True)
    assert await pg_delivery.publish_claims([claim], refused=[], worker=True) == (0, 1)
    assert counted == [True] and stubs == []
    # The next claim comes back past the limit, for its stub.
    assert (
        await pg_delivery.publish_claims([replace(claim, attempts=2)], refused=[], worker=True)
    )[0] == 1
    (stub,) = stubs
    assert stub.targets == pg_memory.SEARCH_DOC and stub.deadline > time.monotonic()


def test_a_failed_publish_is_recorded_without_its_text() -> None:
    from clickhouse_connect.driver.exceptions import DatabaseError

    from server.core.error_summary import error_summary

    err = DatabaseError("Code: 27. DB::Exception: Cannot parse input: 'the secret value'")
    assert error_summary(err) == "DatabaseError code 27"
    # Another error quoting a code is not a ClickHouse error.
    assert error_summary(ValueError("Code: 27. the secret value")) == "ValueError"

    class _ProviderError(Exception):
        status_code = 400

    assert error_summary(_ProviderError("the secret value")) == "_ProviderError status 400"

    class _PgError(Exception):
        sqlstate = "40P01"

    wrapped = RuntimeError("Postgres did not answer")
    wrapped.__cause__ = _PgError("deadlock over the secret value")
    assert error_summary(wrapped) == "RuntimeError sqlstate 40P01"


@pytest.mark.asyncio
async def test_a_claim_on_a_just_replaced_lease_sends_its_audit_row_through_the_outbox(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The holder a claim replaced may still land its audit row until the insert bound has
    passed after its lease, and the claim's read would miss it: that row goes to the
    outbox, due once it cannot, and the claim inserts only the others."""
    from dataclasses import replace as with_fields

    from server.memory.app import pg_delivery
    from server.memory.store import pg_publish

    sent: list[Any] = []
    deferred: list[Any] = []

    async def _rows(rows: Any, audits: Any, *_: object, **__: object) -> None:
        sent.extend(audits)

    async def _defer(claims: Any, bound_s: float) -> None:
        deferred.extend((c.seq, bound_s) for c in claims)

    async def _none(*_: object, **__: object) -> None:
        return None

    monkeypatch.setattr(pg_publish, "publish_rows", _rows)
    monkeypatch.setattr(pg_publish, "retire_decision_records", _none)
    monkeypatch.setattr(pg_memory, "defer_audits", _defer)
    monkeypatch.setattr("server.core.ch.get_client", lambda: object())
    fresh = with_fields(
        _claim(4, pg_memory.AUDIT_ROW), audit={"row_hash": "a4"}, replaced_lease_s=-2.0
    )
    old = with_fields(_claim(5, pg_memory.AUDIT_ROW), audit={"row_hash": "a5"})
    await pg_delivery._publish([fresh, old])
    assert deferred == [(4, pg.insert_bound_s())]
    assert sent == [{"row_hash": "a5"}]


@pytest.mark.asyncio
async def test_a_refused_audit_row_fails_the_attempt_after_the_search_document_is_in(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from server.memory.app import pg_delivery
    from server.memory.store import pg_publish

    steps: list[str] = []
    refusal = RuntimeError("audit_log refused")

    async def _rows(*_: object, **__: object) -> BaseException:
        steps.append("rows")
        return refusal

    async def _held(*_: object, **__: object) -> dict[object, str]:
        return {}

    def _docs(claims: list[object], *, stub: bool = False) -> list[dict[str, object]]:
        return [{"org": "o", "namespace": "n", "memory_key": "k", "embedding_model": "m"}]

    async def _insert(docs: list[object], ch: object = None) -> list[object]:
        steps.append("documents")
        return docs

    async def _complete(clears: list[pg_memory.Clear]) -> None:
        steps.extend(f"complete {c.done}" for c in clears)

    async def _no_late_rows(docs: object, ch: object = None) -> int:
        return 0

    monkeypatch.setattr(pg_publish, "publish_rows", _rows)
    monkeypatch.setattr(pg_publish, "held_document_keys", _held)
    monkeypatch.setattr(pg_publish, "document_key", lambda row: ("k",))
    monkeypatch.setattr(pg_delivery, "_search_documents", _docs)
    monkeypatch.setattr("server.memory.store.insert_embedding_rows", _insert)
    monkeypatch.setattr("server.memory.store.index_late_rows", _no_late_rows)

    async def _all_heads(claims: Any, deadline: float) -> Any:
        return claims

    monkeypatch.setattr(pg_delivery, "_still_heads", _all_heads)
    monkeypatch.setattr(pg_memory, "complete_each", _complete)
    monkeypatch.setattr(pg_lease, "check_lease", lambda deadline: None)
    monkeypatch.setattr("server.core.ch.get_client", lambda: object())
    claim = _claim(4, pg_memory.SEARCH_DOC | pg_memory.AUDIT_ROW)
    with pytest.raises(RuntimeError, match="audit_log refused"):
        await pg_delivery._publish([claim])
    assert steps == ["rows", "documents", f"complete {pg_memory.SEARCH_DOC}"]


@pytest.mark.asyncio
async def test_a_commit_does_not_queue_for_its_refusal_locks_and_bounds_its_other_lock_waits(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A commit tries its namespace's refusal lock and its user's erasure lock in one
    statement and does not queue for them, so an erasure holding one answers it 503 at
    once; it waits for its user lock and later locks at most
    LOOM_PG_COMMIT_LOCK_TIMEOUT_MS, so a forget or a slow commit gives its pooled
    connection back."""
    from contextlib import asynccontextmanager

    from server.core import pg
    from server.memory.store import refusals
    from server.settings import settings

    monkeypatch.setattr(settings, "pg_commit_lock_timeout_ms", 1234)
    first: list[tuple[str, tuple[object, ...]]] = []

    class _Stop(Exception):
        pass

    class _Conn:
        async def execute(self, sql: str, *args: object) -> None:
            first.append((sql, args))
            if len(first) == 3:  # the user lock: what follows is not this test's
                raise _Stop()

        async def fetchval(self, sql: str, *args: object) -> bool:
            first.append((sql, args))
            return True

    @asynccontextmanager
    async def _transaction():
        yield _Conn()

    monkeypatch.setattr(pg, "transaction", _transaction)
    row = {
        "org": "o",
        "namespace": "n",
        "agent": "a",
        "user_id": "-",
        "session_id": "-",
        "memory_key": "k",
        "memory_id": str(uuid.uuid4()),
        "version": 1,
    }
    with pytest.raises(_Stop):
        await pg_memory.commit_versions([row], [{}], writer="human:test", rules={})
    lock = "SELECT pg_advisory_xact_lock_shared(hashtextextended($1, 0))"
    tried = [refusals._scope("namespace", "o", "n"), refusals._scope("user_erasure", "o", "-")]
    assert first == [
        (refusals._TRY_SHARED, (tried,)),
        ("SET LOCAL lock_timeout = 1234", ()),
        (lock, (refusals._scope("user_id", "o", "-"),)),
    ]


@pytest.mark.asyncio
async def test_an_admission_publishes_at_most_its_help_rows_of_another_writers_backlog(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from server.memory.app import pg_delivery
    from server.settings import settings

    monkeypatch.setattr(settings, "pg_admission_help_rows", 7)
    asked: list[tuple[int, object, object]] = []

    async def _claim(
        limit: int,
        *,
        refused: object,
        scope: object = None,
        seqs: object = None,
        alone: object = None,
    ) -> list[object]:
        asked.append((limit, scope, seqs))
        return []

    monkeypatch.setattr(pg_memory, "claim_due", _claim)
    assert await pg_delivery.deliver_namespace("o", "n") == 0
    assert asked == [(7, ("o", "n"), None)]


@pytest.mark.asyncio
async def test_a_trace_leaves_out_the_candidates_the_authority_no_longer_serves(
    monkeypatch: pytest.MonkeyPatch,
) -> None:

    from server.memory.app.search import pg_validation, trace
    from server.memory.domain.search_types import SearchTraceHit

    seen: list[Any] = []

    async def _flags(org: str, namespace: str, hits: list[Any]) -> list[bool]:
        seen.extend(hits)
        return [h.memory_key == "gone" for h in hits]

    from server.settings import settings

    monkeypatch.setattr(settings, "storage_authority", "postgres")
    monkeypatch.setattr(pg_validation, "stale_flags", _flags)
    hits = [
        SearchTraceHit(
            memory_key=k,
            memory_type="semantic",
            content_excerpt=k,
            distance=0.1,
            version=7,
            content_sha256="c" * 64,
            identity=("a", "u", "s"),
        )
        for k in ("kept", "gone")
    ]
    out = await trace._served(SimpleNamespace(org="o", namespace="n"), hits)
    assert [h.memory_key for h in out] == ["kept"]
    assert [(h._row_identity, h.version, h._row_content_sha256) for h in seen] == [
        (("a", "u", "s"), 7, "c" * 64)
    ] * 2


@pytest.mark.asyncio
async def test_a_trace_leaves_out_the_document_of_a_rewrite_the_authority_lost(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The trace's statement reads each candidate's content hash and the check sends it
    to the authority, so ClickHouse's document of a lost rewrite is left out though the
    journal holds an older revision under its version."""
    from server.memory.app.retrieval import SearchQuery, vector_search_trace
    from server.memory.app.search import trace
    from server.settings import settings

    monkeypatch.setattr(settings, "storage_authority", "postgres")
    head, lost = "a" * 64, "b" * 64
    asked: list[Any] = []

    async def _live(org: str, ids: list[Any]) -> set[Any]:
        asked.extend(ids)
        return {i for i in ids if i[7] != lost}

    async def _heads(org: str, ids: list[Any]) -> dict[Any, Any]:
        return {}

    monkeypatch.setattr(pg_memory, "live_versions", _live)
    monkeypatch.setattr(pg_memory, "chunk_heads", _heads)

    class _Ch:
        async def query_all(self, sql: str, params: Any = None) -> list[dict[str, Any]]:
            return [
                {
                    "memory_key": key,
                    "memory_type": "semantic",
                    "content_excerpt": key,
                    "status": "active",
                    "version": 7,
                    "content_sha256": sha,
                    "agent": "a",
                    "user_id": "u",
                    "session_id": "s",
                    "distance": 0.1,
                    "entity_boost": 0.0,
                    "rank_score": 0.9,
                }
                for key, sha in (("held", head), ("rewritten", lost))
            ]

    q = SearchQuery(
        org="o",
        namespace="n",
        scope="private",
        agent="a",
        embedding_model="m",
        query_vec=[0.1] * 8,
        top_k=10,
    )
    hits = await vector_search_trace(q, ch=_Ch())
    out = await trace._served(SimpleNamespace(org="o", namespace="n"), hits)
    assert [h.memory_key for h in out] == ["held"]
    assert {i[4]: i[6:] for i in asked} == {"held": (7, head), "rewritten": (7, lost)}


@pytest.mark.asyncio
async def test_the_ledger_describes_the_page_the_authority_left(
    monkeypatch: pytest.MonkeyPatch,
) -> None:

    from server.memory.app.search import pg_validation
    from server.settings import settings

    async def _flags(org: str, namespace: str, hits: list[Any]) -> list[bool]:
        return [h.memory_key == "gone" for h in hits]

    monkeypatch.setattr(settings, "storage_authority", "postgres")
    monkeypatch.setattr(pg_validation, "stale_flags", _flags)
    ctx = SimpleNamespace(
        input=SimpleNamespace(org="o", namespace="n", as_of=None),
        final_hits=[_hit("kept"), _hit("gone")],
        page_tail=[],
        candidates_total=2,
        stale_dropped=0,
        actual_work={"candidates_total": 2, "items_by_source": {"fact": 2}},
    )
    await pg_validation.validate(ctx)
    assert ctx.actual_work["candidates_total"] == 1
    assert ctx.actual_work["items_by_source"] == {"fact": 1}
    assert ctx.stale_versions == {("n", "a", "u", "s", "gone"): 5}


@pytest.mark.asyncio
async def test_a_stale_row_only_in_the_tail_still_lowers_the_ledgers_total(
    monkeypatch: pytest.MonkeyPatch,
) -> None:

    from server.memory.app.search import pg_validation
    from server.settings import settings

    async def _flags(org: str, namespace: str, hits: list[Any]) -> list[bool]:
        return [h.memory_key == "gone" for h in hits]

    monkeypatch.setattr(settings, "storage_authority", "postgres")
    monkeypatch.setattr(pg_validation, "stale_flags", _flags)
    ctx = SimpleNamespace(
        input=SimpleNamespace(org="o", namespace="n", as_of=None),
        final_hits=[_hit("kept")],
        page_tail=[_hit("gone")],
        candidates_total=2,
        stale_dropped=0,
        actual_work={"candidates_total": 2},
    )
    await pg_validation.validate(ctx)
    assert ctx.candidates_total == ctx.actual_work["candidates_total"] == 1


@pytest.mark.asyncio
async def test_a_parked_page_under_clickhouse_resumes_past_the_rows_a_caller_lost(
    current_parked_heads: None,
) -> None:
    """A full page followed by rows of a namespace the caller lost hands the next page
    the first of them."""
    from server.memory.app.search.output import _parked_slice

    lost = _hit("lost")
    lost.namespace = "gone"
    payload = _parked_page([_hit("a"), _hit("b"), lost, _hit("c")])
    hits, nxt, dropped = await _parked_slice(_page_input(2), payload, 0, {"n"})
    assert [h.memory_key for h in hits] == ["a", "b"] and (nxt, dropped) == (2, 0)
    hits, nxt, dropped = await _parked_slice(_page_input(2), payload, nxt, {"n"})
    assert [h.memory_key for h in hits] == ["c"] and (nxt, dropped) == (-1, 0)


@pytest.mark.asyncio
async def test_a_batch_restarts_for_a_head_then_a_scope_under_one_deadline(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from server.memory.app import bulk_set

    clock = _bulk_postgres(monkeypatch)
    passes: list[Any] = []

    async def _once(input: object, embedder: object, retry: Any, **_: object) -> object:
        passes.append(retry)
        clock.advance(0.06)
        retry.start()
        if len(passes) == 1:
            raise pg_memory.HeadMoved()
        raise pg_memory.AdmissionMoved({("o", "n"): len(passes)})

    monkeypatch.setattr(bulk_set, "_bulk_set_once", _once)
    with pytest.raises(pg_memory.AdmissionContendedError):
        await bulk_set.handle_memory_bulk_set(_bulk_input())
    # The deadline started at the first commit, before the head moved: two more passes.
    assert len(passes) == 3 and len({id(r) for r in passes}) == 1


@pytest.mark.asyncio
async def test_a_tier_does_not_count_again_a_key_the_page_dropped(
    monkeypatch: pytest.MonkeyPatch,
) -> None:

    from server.memory.app.search import pg_validation, tiers

    async def _rows(*a: object, **kw: object) -> list[Any]:
        return [
            SimpleNamespace(
                memory_key=k,
                value=k,
                memory_type="semantic",
                created_at="",
                version=7,
                agent="a",
                user_id="u",
                session_id="s",
                run_id="",
            )
            for k in ("dropped", "newer", "kept")
        ]

    checked: list[str] = []

    async def _flags(org: str, namespace: str, hits: list[Any]) -> list[bool]:
        checked.extend(h.memory_key for h in hits)
        return [h.memory_key == "dropped" for h in hits]

    async def _annotate(*_: object) -> None:
        return None

    monkeypatch.setattr("server.memory.store.list_by_namespace", _rows)
    monkeypatch.setattr(tiers, "request_scope", lambda: None)
    monkeypatch.setattr(pg_validation, "stale_flags", _flags)
    monkeypatch.setattr("server.memory.app.code_link_reads.annotate_hits", _annotate)
    inp = SimpleNamespace(
        org="o", namespace="n", top_k=5, run_id="", anchor_first=0, recent_first=3
    )
    # The page dropped `dropped` at version 7 and `newer` at 6 (a stale passage, say):
    # every tier row is checked; `newer` is served, `dropped` is refused and not counted
    # again, by this tier or the next.
    skip = {("n", "a", "u", "s", "dropped"): 7, ("n", "a", "u", "s", "newer"): 6}
    out, stale = await tiers._prepend_recent([], inp, skip, work={})
    assert [h.memory_key for h in out] == ["newer", "kept"] and stale == 0
    assert checked == ["dropped", "newer", "kept"]
    skip.pop(("n", "a", "u", "s", "dropped"))
    _, first = await tiers._prepend_recent([], inp, skip, work={})
    _, second = await tiers._prepend_anchor(
        [], SimpleNamespace(**{**vars(inp), "anchor_first": 3}), skip, work={}
    )
    assert (first, second) == (1, 0)


async def _no_head(keys: Any) -> dict[Any, int]:
    """The authority's settled read finds no head: a first write that may be in, fenced."""
    return {}


@pytest.mark.parametrize(
    ("error", "fenced"),
    [
        (pg_memory.MemoryErased(), False),
        ("unavailable", False),
        ("outcome_unknown", True),
        ("cancelled_in_commit", True),
        (asyncio.CancelledError(), False),  # cancelled in the block: rolled back
        (pg_memory.AdmissionContendedError("moved"), False),
    ],
)
@pytest.mark.asyncio
async def test_a_high_update_is_fenced_only_when_its_commit_may_have_landed(
    monkeypatch: pytest.MonkeyPatch, error: Any, fenced: bool
) -> None:
    """A commit refused or unanswered before it ran writes nothing to fence; one whose
    answer was lost, or that was cancelled while it ran, may be in."""
    from server.core import pg
    from server.memory.app import high_fence, update
    from server.settings import settings

    if error == "unavailable":
        error = pg.PostgresUnavailableError("Postgres did not answer")
    elif error == "outcome_unknown":
        error = pg.PostgresUnavailableError("lost", outcome_unknown=True)
    elif error == "cancelled_in_commit":
        error = asyncio.CancelledError()
        error.commit_in_flight = True  # as `pg.transaction` marks a cancel at its COMMIT
    fences: list[Any] = []

    async def _commit(*a: object, **kw: object) -> Any:
        raise error

    async def _fence(keys: Any, *, ch: Any) -> None:
        fences.append(keys)

    async def _never() -> None:
        raise AssertionError("a commit that raised records nothing")

    monkeypatch.setattr(settings, "storage_authority", "postgres")
    monkeypatch.setattr(update, "_commit_revision", _commit)
    monkeypatch.setattr(high_fence, "fence_high", _fence)
    monkeypatch.setattr(update, "identity_key", lambda row: ("o", "n", "a", "u", "-", "k"))
    with pytest.raises(type(error)):
        await update._land_revision(
            SimpleNamespace(),
            {"version": 3},
            [],
            None,
            None,
            searchable=True,
            high=True,
            record=_never,
            op="memory.update",
        )
    assert bool(fences) is fenced


async def test_a_commit_that_may_have_landed_keeps_its_error_when_its_fence_fails(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from server.memory.app import high_fence, update
    from server.settings import settings

    lost = pg.PostgresUnavailableError("lost", outcome_unknown=True)
    dropped: list[str] = []

    async def _commit(*_a: Any, **_k: Any) -> Any:
        raise lost

    async def _fence(*_a: Any, **_k: Any) -> None:
        raise RuntimeError("clickhouse down")

    async def _never() -> None:
        raise AssertionError("a commit that raised records nothing")

    monkeypatch.setattr(settings, "storage_authority", "postgres")
    monkeypatch.setattr(pg_memory, "settled_head_versions", _no_head)
    monkeypatch.setattr(update, "_commit_revision", _commit)
    monkeypatch.setattr(high_fence, "fence_high", _fence)
    monkeypatch.setattr(update, "identity_key", lambda row: ("o", "n", "a", "u", "-", "k"))
    monkeypatch.setattr(high_fence, "record_drop", lambda _o, _n, _s, why, **_: dropped.append(why))
    with pytest.raises(pg.PostgresUnavailableError) as raised:
        await update._land_revision(
            SimpleNamespace(),
            {"version": 3, "org": "o", "namespace": "n", "agent": "a"}
            | {"user_id": "u", "session_id": "-", "memory_key": "k"},
            [],
            None,
            None,
            searchable=True,
            high=True,
            record=_never,
            op="memory.update",
        )
    # it may never have committed: the drop says the outcome is unknown
    assert raised.value is lost and dropped == ["fence_failed_outcome_unknown"]


async def test_a_high_update_cancelled_while_publishing_is_recorded_and_fenced(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from server.memory.app import high_fence, update
    from server.settings import settings

    done: list[str] = []
    publishing = asyncio.Event()

    async def _commit(*_a: Any, **_k: Any) -> Any:
        return SimpleNamespace()

    async def _publish(*_a: Any, **_k: Any) -> Any:
        publishing.set()
        await asyncio.Event().wait()

    async def _record() -> None:
        done.append("recorded")

    async def _fence(keys: Any, *, ch: Any) -> None:
        done.append("fenced")

    monkeypatch.setattr(settings, "storage_authority", "postgres")
    monkeypatch.setattr(update, "_commit_revision", _commit)
    monkeypatch.setattr(update, "_publish_revision", _publish)
    monkeypatch.setattr(high_fence, "fence_high", _fence)
    monkeypatch.setattr(update, "identity_key", lambda row: ("o", "n", "a", "u", "-", "k"))
    task = asyncio.create_task(
        update._land_revision(
            SimpleNamespace(),
            {"version": 3},
            [],
            None,
            None,
            searchable=True,
            high=True,
            record=_record,
            op="memory.update",
        )
    )
    await publishing.wait()
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert done == ["recorded", "fenced"]


@pytest.mark.parametrize("published", [True, False])
@pytest.mark.parametrize("high", [False, True])
async def test_a_committed_revision_is_recorded_once_and_its_fence_never_its_answer(
    monkeypatch: pytest.MonkeyPatch, published: bool, high: bool
) -> None:
    """Once the commit is in: its audit row and announcement are written once, published
    or pending; a 'high' one's fence that fails is recorded, and the answer stands."""
    from server.memory.app import high_fence, update
    from server.settings import settings

    pending = None if published else pg_lease.PublicationPending()
    recorded: list[str] = []
    dropped: list[tuple[str, str, str]] = []

    async def _commit(*_a: Any, **_k: Any) -> Any:
        return SimpleNamespace()

    async def _publish(*_a: Any, **_k: Any) -> Any:
        return pending

    async def _record() -> None:
        recorded.append("recorded")

    async def _fence(*_a: Any, **_k: Any) -> None:
        raise RuntimeError("clickhouse down")

    monkeypatch.setattr(settings, "storage_authority", "postgres")
    monkeypatch.setattr(update, "_commit_revision", _commit)
    monkeypatch.setattr(update, "_publish_revision", _publish)
    monkeypatch.setattr(high_fence, "fence_high", _fence)
    monkeypatch.setattr(
        high_fence,
        "record_drop",
        lambda _o, _n, stage, why, *, item: dropped.append((stage, why, item)),
    )
    key = {"org": "o", "namespace": "n", "agent": "a", "user_id": "u", "session_id": "-"}
    answer = await update._land_revision(
        key | {"memory_key": "k"},  # the head the revision fences, by its own key
        key | {"version": 3, "memory_key": "k"},
        [],
        None,
        None,
        searchable=True,
        high=high,
        record=_record,
        op="memory.update_by_id",
    )
    assert answer is pending and recorded == ["recorded"]
    assert dropped == ([("memory.update_by_id", "fence_failed", "a/-/k")] if high else [])


@pytest.mark.parametrize("moved", [pg_memory.HeadMoved(), pg_memory.AdmissionMoved({})])
async def test_an_update_over_a_moved_head_or_policy_answers_contended(
    monkeypatch: pytest.MonkeyPatch, moved: Exception
) -> None:
    from server.memory.app import update
    from server.memory.store import pg_publish

    async def _commit(*_: Any, **__: Any) -> Any:
        raise moved

    monkeypatch.setattr(pg_publish, "commit", _commit)
    with pytest.raises(pg_memory.AdmissionContendedError):
        await update._commit_revision(SimpleNamespace(), _row("k"), [], None)


async def test_a_revision_commits_its_document_and_returns_a_pending_publication(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The revision's search document goes into its commit, which stages its vectors for
    the publication lanes; a publication they have not landed by the lease's end is
    returned, not raised."""
    from server.memory.app import update
    from server.memory.store import pg_publish

    sent: list[Any] = []
    committed = SimpleNamespace(seqs=[1], deadline=None)

    async def _commit(_rows: Any, **kwargs: Any) -> Any:
        sent.append(kwargs["documents"])
        return committed

    async def _published(_committed: Any) -> None:
        return None

    emb = [{"version": 1, "embedding": [0.1]}]
    monkeypatch.setattr(pg_publish, "commit", _commit)
    assert await update._commit_revision(SimpleNamespace(), _row("k"), emb, None) is committed
    assert sent == [emb]
    monkeypatch.setattr(pg_publish, "publish", _published)
    assert await update._publish_revision(committed) is None  # type: ignore[arg-type]

    async def _pending(*_: Any, **__: Any) -> None:
        raise pg_lease.PublicationPending()

    monkeypatch.setattr(pg_publish, "publish", _pending)
    pending = await update._publish_revision(committed)  # type: ignore[arg-type]
    assert isinstance(pending, pg_lease.PublicationPending)


def test_a_constraint_error_is_raised_without_the_row_it_quotes() -> None:
    """A not-null or check violation's text quotes the failing row; another error (a
    missing table, which a read of an unmigrated store answers) passes through."""
    import asyncpg

    quoted = asyncpg.exceptions.NotNullViolationError.new(
        {"M": "null value", "D": "Failing row contains (sk-live-1234).", "C": "23502"}
    )
    with pytest.raises(pg.PostgresRefusedError) as refused:
        pg._raise_if_unavailable(quoted)
    assert "sk-live-1234" not in str(refused.value) and refused.value.__suppress_context__
    assert refused.value.sqlstate == "23502"  # what `error_summary` reports of it
    # The driver's own argument error quotes the value it could not encode.
    from asyncpg.exceptions._base import DataError as ClientDataError

    with pytest.raises(pg.PostgresRefusedError) as bad_argument:
        pg._raise_if_unavailable(
            ClientDataError("invalid input for query argument $1: 'sk-live-1234'")
        )
    assert "sk-live-1234" not in str(bad_argument.value)
    pg._raise_if_unavailable(asyncpg.exceptions.UndefinedTableError("relation does not exist"))
    # One raised in a transaction's block is already the answer: it keeps what it names.
    pg._raise_if_unavailable(refused.value)


def test_a_write_that_read_a_version_before_its_redaction_starts_over() -> None:
    """A redaction since the read is a head that moved: the write reads again and
    rebuilds from the scrubbed head, never from the text the redaction removed."""

    from server.memory.store.rows import build_memory_version_row
    from tests.unit.test_memory_verify import _row

    read = build_memory_version_row(_row(version=7))
    redacted = {**read, "redacted_at": datetime(2026, 1, 1)}
    then = _hydrate(read)
    # A compare-and-set too: a redaction keeps the version.
    for recheck in (
        pg_memory.write_recheck(then, read),
        pg_memory.write_recheck(then, read, compare=True),
    ):
        recheck({**read, "version": 7})
        with pytest.raises(pg_memory.HeadMoved):
            recheck(redacted)


class _PgConn:
    """A pooled connection whose statement, rollback or commit is told what to do."""

    def __init__(self, *, fails: BaseException | None = None, commit: BaseException | None = None):
        self.fails = fails
        self.commit_fails = commit
        self.terminated = False
        self.rolled_back = False

    def terminate(self) -> None:
        self.terminated = True

    def is_closed(self) -> bool:
        return self.terminated

    async def fetch(self, *a: object) -> list[object]:
        if self.fails is not None:
            raise self.fails
        return [(1,)]

    async def execute(self, *a: object) -> str:
        return "SET"

    def transaction(self) -> Any:
        conn = self

        class _Tx:
            async def start(self) -> None:
                return None

            async def rollback(self) -> None:
                conn.rolled_back = True

            async def commit(self) -> None:
                if conn.commit_fails is not None:
                    raise conn.commit_fails

        return _Tx()


def _pg_pool(
    monkeypatch: pytest.MonkeyPatch, conn: _PgConn, release: BaseException | None = None
) -> None:
    from server.core import pg

    class _Pool:
        async def acquire(self, **_: float) -> _PgConn:
            return conn

        async def release(self, c: _PgConn, **_: float) -> None:
            if release is not None:
                raise release  # asyncpg's reset ran past its bound and closed it

    async def _pool() -> _Pool:
        return _Pool()

    monkeypatch.setattr(pg, "_pool_for_loop", _pool)


@pytest.mark.parametrize(
    ("error", "answer", "closed"),
    [
        (TimeoutError(), "PostgresUnavailableError", False),
        (asyncio.CancelledError(), "CancelledError", False),
        (ConnectionResetError(), "PostgresUnavailableError", True),
    ],
)
@pytest.mark.asyncio
async def test_a_connection_is_closed_only_when_it_is_lost(
    monkeypatch: pytest.MonkeyPatch, error: BaseException, answer: str, closed: bool
) -> None:
    """A timed-out or cancelled statement is left to the bounded release, which sends its
    cancel (closing the connection would stop it, and the server would run the
    statement on with its locks held); a lost connection is closed. The caller sees its
    own outcome."""
    from server.core import pg

    conn = _PgConn(fails=error)
    _pg_pool(monkeypatch, conn)
    with pytest.raises(BaseException) as raised:
        await pg.fetch("SELECT 1")
    assert type(raised.value).__name__ == answer and conn.terminated is closed


@pytest.mark.asyncio
async def test_a_connect_that_fails_still_counts_its_wait(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A pooled connect that fails answers POSTGRES_UNAVAILABLE; the request's bag keeps
    the wait."""
    from server.core import pg, request_work

    class _Pool:
        async def acquire(self, **_: float) -> None:
            raise TimeoutError

    async def _pool() -> _Pool:
        return _Pool()

    monkeypatch.setattr(pg, "_pool_for_loop", _pool)
    bag = request_work.begin()
    try:
        with pytest.raises(pg.PostgresUnavailableError):
            await pg.fetch("SELECT 1")
        assert bag.pg_wait_ms > 0 and bag.pg_statements == 0
    finally:
        request_work._current.set(None)


@pytest.mark.asyncio
async def test_a_pooled_connection_counts_its_statements_in_the_callers_bag(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Each connection the pool opens logs its statements to the bag of the request that
    ran them; with no bag bound (the publication flush) nothing is counted."""
    import asyncpg

    from server.core import pg, request_work

    loggers: list[Any] = []

    async def _connect(*a: object, **kw: object) -> Any:
        return SimpleNamespace(add_query_logger=loggers.append)

    async def _init(conn: Any) -> None:
        pass

    monkeypatch.setattr(asyncpg, "connect", _connect)
    monkeypatch.setattr(pg, "init_connection", _init)
    await pg._pool_connect()
    (log,) = loggers
    request_work._current.set(None)
    log(SimpleNamespace(elapsed=0.5))
    bag = request_work.begin()
    try:
        log(SimpleNamespace(elapsed=0.002))
        log(SimpleNamespace(elapsed=0.001))
        assert bag.pg_statements == 2 and bag.pg_elapsed_ms == pytest.approx(3.0)
    finally:
        request_work._current.set(None)


@pytest.mark.asyncio
async def test_a_release_that_ran_past_its_bound_never_replaces_the_blocks_outcome(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from server.core import pg

    _pg_pool(monkeypatch, _PgConn(), release=TimeoutError())
    assert await pg.fetchval("SELECT 1") == 1
    async with pg.transaction() as conn:  # committed: the release's failure is not its
        await conn.execute("SELECT 1")
    _pg_pool(monkeypatch, _PgConn(fails=asyncio.CancelledError()), release=TimeoutError())
    with pytest.raises(asyncio.CancelledError):
        await pg.fetch("SELECT 1")


class _OneHolderPool:
    """asyncpg's pool around one holder, as far as a release goes: `Pool.release` returns
    at once for a connection its holder already took back, else starts the holder's
    release a loop turn later, and a free holder refuses a release. With `cut` the server
    ends the session in that turn, so the driver's cleanup frees the holder first."""

    def __init__(self, conn: _PgConn, *, cut: bool) -> None:
        self.conn, self.cut = conn, cut
        self.checked_out = False
        self.releases = 0

    async def acquire(self, **_: float) -> _PgConn:
        self.checked_out = True
        return self.conn

    async def release(self, c: _PgConn, **_: float) -> None:
        import asyncpg

        self.releases += 1
        if not self.checked_out:
            return
        await asyncio.sleep(0)
        if self.cut:
            self.checked_out = False
        if not self.checked_out:
            raise asyncpg.exceptions.InternalClientError(
                "PoolConnectionHolder.release() called on a free connection holder"
            )
        self.checked_out = False


def _one_holder_pool(
    monkeypatch: pytest.MonkeyPatch, conn: _PgConn, *, cut: bool
) -> _OneHolderPool:
    pool = _OneHolderPool(conn, cut=cut)

    async def _pool() -> _OneHolderPool:
        return pool

    monkeypatch.setattr(pg, "_pool_for_loop", _pool)
    # The places of this test alone, whatever another test's loop still holds.
    monkeypatch.setattr(pg, "_pool_places_by_loop", weakref.WeakKeyDictionary())
    return pool


async def _read(block: str) -> Any:
    """One statement through `block`, a pooled read path."""
    if block == "barrier":
        return await pg_memory.barrier("acme", ["team"], 1, 0.0)
    if block == "fetchval":
        return await pg.fetchval("SELECT 1")
    async with getattr(pg, block)() as conn:
        return await conn.fetch("SELECT 1")


_READ_BLOCKS = ["fetchval", "connection", "rolled_back", "transaction"]


@pytest.mark.parametrize("block", ["barrier", *_READ_BLOCKS])
@pytest.mark.asyncio
async def test_a_session_cut_while_its_connection_is_released_answers_the_statements_503(
    monkeypatch: pytest.MonkeyPatch, block: str
) -> None:
    """The server ends a session, its statement fails, and the driver takes the holder
    back before the pool's release reaches it: the holder refuses that release. The
    caller sees the statement's 503, never the refusal, and the pool's place is free
    after the one release."""
    import asyncpg

    ended = asyncpg.exceptions.AdminShutdownError(
        "terminating connection due to administrator command"
    )
    pool = _one_holder_pool(monkeypatch, _PgConn(fails=ended), cut=True)
    if block == "connection":  # its caller maps the statement's error, which passes as it is
        with pytest.raises(asyncpg.exceptions.AdminShutdownError):
            await _read(block)
    else:
        with pytest.raises(pg.PostgresUnavailableError) as raised:
            await _read(block)
        assert raised.value.status_code == 503 and raised.value.__cause__ is ended
    assert pool.releases == 1 and pg.pool_reading()["in_use"] == 0


@pytest.mark.parametrize("cut", [False, True])
@pytest.mark.parametrize("block", _READ_BLOCKS)
@pytest.mark.asyncio
async def test_a_served_statement_keeps_its_answer_whatever_its_release_finds(
    monkeypatch: pytest.MonkeyPatch, block: str, cut: bool
) -> None:
    """A healthy release returns the connection once. A session cut after its statement
    answered, as the connection is released, leaves the answer served: the rows were
    read, or the commit acknowledged, before the cut, so a refusal would report a
    committed write as not made."""
    pool = _one_holder_pool(monkeypatch, _PgConn(), cut=cut)
    assert await _read(block) in (1, [(1,)])
    assert pool.releases == 1 and pool.checked_out is False
    assert pg.pool_reading()["in_use"] == 0


@pytest.mark.parametrize(
    ("error", "answer"),
    [(TimeoutError(), "PostgresUnavailableError"), (asyncio.CancelledError(), "CancelledError")],
)
@pytest.mark.asyncio
async def test_a_transaction_whose_statement_is_in_flight_is_rolled_back_within_its_bound(
    monkeypatch: pytest.MonkeyPatch, error: BaseException, answer: str
) -> None:
    """The rollback is bounded (the release's bound), so a statement still in flight never
    holds the request for a second full timeout; the connection is not closed, so its
    cancel still reaches the server."""
    from server.core import pg

    conn = _PgConn()
    _pg_pool(monkeypatch, conn)
    with pytest.raises(BaseException) as raised:
        async with pg.transaction():
            raise error
    assert type(raised.value).__name__ == answer
    assert conn.rolled_back and not conn.terminated


@pytest.mark.parametrize(
    ("error", "answer"),
    [
        (None, None),
        (TimeoutError(), "PostgresUnavailableError"),
        (asyncio.CancelledError(), "CancelledError"),
    ],
)
@pytest.mark.asyncio
async def test_a_rolled_back_read_rolls_back_whatever_ends_it(
    monkeypatch: pytest.MonkeyPatch, error: BaseException | None, answer: str | None
) -> None:
    """An error is answered as `transaction` answers it in its block; a cancel is never
    marked as a commit that may have landed: there is none."""
    conn = _PgConn(commit=AssertionError("a rolled-back read commits nothing"))
    _pg_pool(monkeypatch, conn)
    if error is None:
        async with pg.rolled_back():
            pass
    else:
        with pytest.raises(BaseException) as raised:
            async with pg.rolled_back():
                raise error
        assert type(raised.value).__name__ == answer
        assert not pg.may_have_committed(raised.value)
    assert conn.rolled_back and not conn.terminated


@pytest.mark.asyncio
async def test_a_rolled_back_read_whose_begin_fails_answers_503(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    class _NoBegin(_PgConn):
        def transaction(self) -> Any:
            tx = super().transaction()

            async def _start() -> None:
                raise TimeoutError()

            tx.start = _start
            return tx

    _pg_pool(monkeypatch, _NoBegin())
    with pytest.raises(pg.PostgresUnavailableError):
        async with pg.rolled_back():
            raise AssertionError("the block never runs")


@pytest.mark.parametrize(
    ("error", "answer"),
    [(TimeoutError(), "PostgresUnavailableError"), (asyncio.CancelledError(), "CancelledError")],
)
@pytest.mark.asyncio
async def test_a_commit_whose_answer_will_not_come_may_have_landed(
    monkeypatch: pytest.MonkeyPatch, error: BaseException, answer: str
) -> None:
    """A COMMIT waiting on the standby is cancelled by the client, never closed under it:
    the cancel ends the wait and frees its locks; the outcome is unknown."""
    from server.core import pg

    conn = _PgConn(commit=error)
    _pg_pool(monkeypatch, conn)
    with pytest.raises(BaseException) as raised:
        async with pg.transaction():
            pass
    assert type(raised.value).__name__ == answer and not conn.terminated
    assert pg.may_have_committed(raised.value)


@pytest.mark.parametrize(("in_block", "landed"), [(False, True), (True, False)])
@pytest.mark.asyncio
async def test_a_cancel_while_the_connection_is_released_is_marked_only_after_the_commit(
    monkeypatch: pytest.MonkeyPatch, in_block: bool, landed: bool
) -> None:
    """asyncpg shields the release but still raises the caller's cancel: after the COMMIT
    it may have landed; a cancel inside the block was rolled back."""
    from server.core import pg

    _pg_pool(monkeypatch, _PgConn(), release=asyncio.CancelledError())
    with pytest.raises(asyncio.CancelledError) as raised:
        async with pg.transaction():
            if in_block:
                raise asyncio.CancelledError()
    assert pg.may_have_committed(raised.value) is landed


@pytest.mark.asyncio
async def test_a_cancel_before_the_commit_is_not_marked(monkeypatch: pytest.MonkeyPatch) -> None:
    from server.core import pg

    class _Cancelled(_PgConn):
        def transaction(self) -> Any:
            tx = super().transaction()

            async def _start() -> None:
                raise asyncio.CancelledError()

            tx.start = _start
            return tx

    _pg_pool(monkeypatch, _Cancelled())
    with pytest.raises(asyncio.CancelledError) as raised:
        async with pg.transaction():
            pass
    assert not pg.may_have_committed(raised.value)


@pytest.mark.asyncio
async def test_a_parked_page_checks_at_most_two_windows(
    monkeypatch: pytest.MonkeyPatch, current_parked_heads: None
) -> None:
    """A tail mostly stale is not read a window at a time: the first window, then four
    rows for each hit still missing, in one check; a page still short hands on the rest."""
    from server.memory.app.search import pg_validation
    from server.memory.app.search.output import _parked_slice

    calls: list[int] = []

    async def _flags(org: str, namespace: str, hits: list[Any]) -> list[bool]:
        calls.append(len(hits))
        return [h.memory_key != "live" for h in hits]

    monkeypatch.setattr(pg_validation, "stale_flags", _flags)
    payload = _parked_page([_hit(f"s{i}") for i in range(4)] + [_hit("live")])
    hits, nxt, dropped = await _parked_slice(_page_input(1), payload, 0, {"n"})
    assert [h.memory_key for h in hits] == ["live"] and (nxt, dropped) == (-1, 4)
    assert calls == [1, 4]
    calls.clear()
    payload = _parked_page([_hit(f"s{i}") for i in range(40)] + [_hit("live")])
    hits, nxt, dropped = await _parked_slice(_page_input(1), payload, 0, {"n"})
    assert (hits, nxt, dropped, calls) == ([], 5, 5, [1, 4])


@pytest.mark.asyncio
async def test_an_empty_parked_page_with_more_behind_it_does_not_abstain(
    monkeypatch: pytest.MonkeyPatch,
    current_parked_heads: None,
) -> None:
    from server.memory.api.models_search import MemorySearchInput
    from server.memory.app import search_pages
    from server.memory.app.search import output, pg_validation

    async def _flags(org: str, namespace: str, hits: list[Any]) -> list[bool]:
        return [h.memory_key.startswith("s") for h in hits]

    payload = _parked_page([*(_hit(f"s{i}") for i in range(12)), _hit("live")])

    async def _load(*a: Any, **kw: Any) -> dict[str, Any]:
        return payload

    monkeypatch.setattr(pg_validation, "stale_flags", _flags)
    monkeypatch.setattr(search_pages, "load_page", _load)
    monkeypatch.setattr(output, "get_client", lambda: None)

    async def _page(offset: int) -> Any:
        handle = search_pages.make_handle("page/" + "b" * 16, offset)
        return await output._serve_parked_page(
            MemorySearchInput(org="o", namespace="n", query="q", top_k=1, page=handle)
        )

    out = await _page(0)
    assert out.results == [] and out.next_page and not out.abstain
    assert "no row of it is served now" in out.score_explanation
    last = await _page(12)
    assert [h.memory_key for h in last.results] == ["live"] and not last.next_page
    gone = await _page(13)
    assert gone.abstain and gone.abstain_code == "no_match"


@pytest.mark.parametrize(("depth", "cap"), [(0, None), (1, 0.4)])
@pytest.mark.asyncio
async def test_a_search_caps_its_barrier_wait_on_a_reentrant_pass_only(
    monkeypatch: pytest.MonkeyPatch, depth: int, cap: float | None
) -> None:
    """A first pass waits the barrier's own bound; a fallback or re-read pass no longer
    than its parent's time left."""
    from contextlib import ExitStack

    from server.memory.api.models_search import MemorySearchInput
    from server.memory.app.search import handler, pg_validation

    seen: list[tuple[str, list[str], float | None]] = []

    async def _admit(org: str, namespaces: Any, cap_s: float | None, **_: Any) -> bool:
        seen.append((org, list(namespaces), cap_s))
        return False

    monkeypatch.setattr(pg_validation, "admit", _admit)
    run = SimpleNamespace(namespaces=["n"], sequential_scope=ExitStack())
    budget = SimpleNamespace(wall_left_s=lambda: 0.4)
    search = MemorySearchInput(org="o", namespace="n", query="q", memory_type="semantic")
    search._pass_depth = depth
    await handler._admit(search, run, budget, None, "fake-ngram-1024")
    assert seen == [("o", ["n"], cap)]


@pytest.mark.parametrize(("cap", "bound"), [(None, 2.0), (0.3, 0.3)])
@pytest.mark.asyncio
async def test_only_a_reentrant_pass_waits_at_the_barrier_less_than_its_bound(
    monkeypatch: pytest.MonkeyPatch, cap: float | None, bound: float
) -> None:
    """A first pass waits up to LOOM_PG_PROJECTION_WAIT_MS whatever its fallback budget
    has left; a re-entrant pass no longer than its parent's time left."""
    import time

    from server.memory.app.search import pg_validation
    from server.settings import settings

    waits: list[float] = []

    async def _behind(org: str, namespaces: Any, owed: int, window_s: float, **_: Any) -> Any:
        return pg_memory.Barrier({"n": 3}, False)

    async def _wait(org: str, namespace: str, through: int, *, deadline: float, owed: int) -> None:
        waits.append(deadline - time.monotonic())

    monkeypatch.setattr(settings, "storage_authority", "postgres")
    monkeypatch.setattr(settings, "pg_projection_wait_ms", 2000)
    monkeypatch.setattr(pg_memory, "barrier", _behind)
    monkeypatch.setattr(pg_validation, "wait_searchable", _wait)
    assert await pg_validation.admit("o", ["n"], cap) is True
    assert bound - 0.1 < waits[0] <= bound


@pytest.mark.asyncio
async def test_a_verdict_linking_an_erased_memory_is_reached_again(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """An erasure leaves no revision in the gap: the commit asks whether a memory the
    row links to was erased, and sends the write back to read its peers anew."""
    from contextlib import asynccontextmanager

    from server.core import pg

    erased = str(uuid.uuid4())
    asked: list[list[Any]] = []

    class _Conn:
        async def execute(self, sql: str, *args: object) -> None:
            return None

        async def fetch(self, sql: str, *args: Any) -> list[dict[str, Any]]:
            if "loom.memory_refusals" in sql:
                return []
            return [{"org": "o", "scope": "n", "generation": 5}]

        async def fetchval(self, sql: str, *args: Any) -> bool:
            if "pg_try_advisory" in sql:
                return True
            if "loom.memory_refusals" in sql:
                return False
            asked.append(list(args[2]))
            return uuid.UUID(erased) in args[2]

    @asynccontextmanager
    async def _transaction():
        yield _Conn()

    monkeypatch.setattr(pg, "transaction", _transaction)
    own = str(uuid.uuid4())
    row = {
        "org": "o",
        "namespace": "n",
        "agent": "a",
        "user_id": "-",
        "session_id": "-",
        "memory_key": "k",
        "memory_id": own,
        "version": 1,
        "duplicate_of": erased,
        "conflict_with": [],
    }
    admission = pg_memory.Admission(gap_check=lambda rows: True)
    with pytest.raises(pg_memory.PeerErased):
        await pg_memory.commit_versions(
            [row], [{}], writer="human:test", rules={}, admission=admission
        )
    assert asked == [[uuid.UUID(own)], [uuid.UUID(erased)]]


def _gap_row(seq: int | None, memory_id: str = "") -> dict[str, Any]:
    """A row of the gap read (`pg_memory._GAP`): the journal's row, beside whether the
    namespace's floor is above the gap (`below`, with no row)."""
    typed = {"org": "o", "namespace": "n", "agent": "a", "user_id": "u", "session_id": "s"}
    typed |= {"memory_key": "k", "memory_id": memory_id, "version": 1, "content_sha256": ""}
    if seq is None:
        return {"below": True, "seq": None}
    return {"below": False, "seq": seq, **typed, "row": {"tags": []}, "content_key": None}


@pytest.mark.asyncio
async def test_a_commits_gap_with_erased_seqs_is_checked_on_the_rows_left() -> None:
    """The in-commit check of `_gap`'s rule: seqs 11 and 13 were erased, 12 is read."""
    seen: list[list[dict[str, Any]]] = []

    class _Conn:
        async def fetch(self, sql: str, *args: Any) -> list[dict[str, Any]]:
            assert sql == pg_memory._GAP and args == ("o", "n", 10, 13)
            return [_gap_row(12, "m12")]

    def _check(rows: list[dict[str, Any]]) -> bool:
        seen.append(rows)
        return True

    admission = pg_memory.Admission(generations={("o", "n"): 10}, gap_check=_check)
    assert await pg_memory._gap_cleared(_Conn(), admission, {("o", "n"): 13}) is True
    assert [[r["memory_id"] for r in rows] for rows in seen] == [["m12"]]


@pytest.mark.asyncio
async def test_a_commits_gap_below_the_journals_floor_is_judged_again() -> None:
    """A gap reaching below its namespace's journal floor lost rows to a dropped
    partition: the commit refuses it as moved (`BelowJournalFloor`), and the write reaches
    its verdict again on peers read anew, rather than judging the rows left."""
    seen: list[list[dict[str, Any]]] = []

    class _Conn:
        async def fetch(self, sql: str, *args: Any) -> list[dict[str, Any]]:
            return [_gap_row(None)]

    def _check(rows: list[dict[str, Any]]) -> bool:
        seen.append(rows)
        return True

    admission = pg_memory.Admission(generations={("o", "n"): 10}, gap_check=_check)
    with pytest.raises(pg_memory.BelowJournalFloor) as moved:
        await pg_memory._gap_cleared(_Conn(), admission, {("o", "n"): 13})
    assert isinstance(moved.value, pg_memory.AdmissionMoved)
    assert seen == []


@pytest.mark.asyncio
async def test_a_redaction_finds_a_version_clickhouse_does_not_hold_yet(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Under the Postgres authority the target comes from the revision journal, whose
    version a parked or pending delivery has not published."""
    from server.core import pg
    from server.memory.store import history
    from server.settings import settings

    monkeypatch.setattr(settings, "storage_authority", "postgres")
    mid = str(uuid.uuid4())
    head = {
        "org": "o",
        "namespace": "n",
        "agent": "a",
        "user_id": "u",
        "session_id": "-",
        "memory_key": "k",
        "memory_id": mid,
        "version": 7,
        "tombstoned_at": None,
    }
    asked: list[Any] = []

    async def _fetchrow(sql: str, *args: Any) -> dict[str, Any]:
        asked.append(args)
        assert "FROM loom.memory_journal WHERE" in sql
        assert "(payload->'row')->>'redacted_at' AS redacted_at" in sql
        assert "(payload->'row')->>'expires_at' AS expires_at" in sql
        return {
            **head,
            "content_sha256": "",
            "redacted_at": "2026-01-01T00:00:00",
            "expires_at": "2026-02-01T00:00:00",
        }

    monkeypatch.setattr(pg, "fetchrow", _fetchrow)
    target = await history.find_history_target("o", mid, 7, ch=object())
    assert target is not None and (target.namespace, target.version) == ("n", 7)
    assert target.redacted_at == "2026-01-01T00:00:00"
    assert target.expires_at == "2026-02-01T00:00:00"
    assert asked == [("o", uuid.UUID(mid), 7)]


@pytest.mark.asyncio
async def test_a_verdict_is_never_reached_against_an_erased_peer(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """ClickHouse still serves an erased peer until the erasure's ClickHouse steps run;
    the retry after `PeerErased` must not link it again."""
    from server.memory.app import conflicts
    from server.settings import settings

    monkeypatch.setattr(settings, "storage_authority", "postgres")
    gone, kept = str(uuid.uuid4()), str(uuid.uuid4())

    async def _erased(org: str, namespace: str, ids: list[str]) -> set[str]:
        return {gone} & set(ids)

    monkeypatch.setattr(pg_memory, "erased_ids", _erased)
    rows = [{"memory_id": gone}, {"memory_id": kept}]
    assert await conflicts.without_erased("o", "n", rows) == [{"memory_id": kept}]


def _delivery_pass(monkeypatch: pytest.MonkeyPatch, publish: Any) -> dict[str, list[Any]]:
    """`publish_claims` with every store call recorded; `publish(batch)` stands in for
    the ClickHouse publish."""

    from server.memory.app import pg_delivery

    seen: dict[str, list[Any]] = {
        "published": [],
        "released": [],
        "held_back": [],
        "held_back_if_held": [],
        "stubbed": [],
        "counted": [],
        "isolated": [],
        "silent": [],
    }

    async def _renew(batch: list[Any]) -> list[Any]:
        # New objects, as the store's `replace` returns.
        return [SimpleNamespace(**vars(c)) for c in batch]

    async def _publish(batch: list[Any], **_: Any) -> int:
        seen["published"].append([c.seq for c in batch])
        await publish(batch)
        return len(batch)

    async def _release(batch: list[Any]) -> None:
        seen["released"].extend(c.seq for c in batch)

    async def _hold_back(batch: list[Any], *, started: bool = False) -> None:
        seen["held_back_if_held" if started else "held_back"].extend(c.seq for c in batch)

    async def _stub(c: Any, run: Any) -> bool:
        seen["stubbed"].append(c.seq)
        return True

    async def _record(batch: list[Any], error: BaseException, **_: Any) -> int:
        seen["counted"].extend(c.seq for c in batch)
        return len(batch)

    async def _unanswered(batch: list[Any], *, isolate: Any, silent: Any, counted: Any) -> None:
        seen["released"].extend(c.seq for c in batch)
        seen["isolated"].extend(c.seq for c, i in zip(batch, isolate, strict=True) if i)
        seen["silent"].extend(c.seq for c, n in zip(batch, silent, strict=True) if n)
        seen["counted"].extend(c.seq for c, n in zip(batch, counted, strict=True) if n)

    monkeypatch.setattr(pg_memory, "renew", _renew)
    monkeypatch.setattr(pg_memory, "release", _release)
    monkeypatch.setattr(pg_memory, "hold_back", _hold_back)
    monkeypatch.setattr(pg_memory, "release_unanswered", _unanswered)
    monkeypatch.setattr(pg_memory, "record_failure", _record)
    monkeypatch.setattr(pg_delivery, "_publish", _publish)
    monkeypatch.setattr(pg_delivery, "_publish_stub", _stub)
    # The suspects split in claim order, unless a test draws another split.
    monkeypatch.setattr(pg_delivery, "_rng", SimpleNamespace(shuffle=lambda claims: None))
    return seen


def _pass_claim(seq: int, *, ns: str = "n", attempts: int = 0, taken_over: bool = False) -> Any:
    return SimpleNamespace(
        org="o",
        namespace=ns,
        seq=seq,
        attempts=attempts,
        taken_over=taken_over,
        suspect=False,
        isolate=False,
        silent_sends=0,
        deadline=time.monotonic() + 30,
    )


@pytest.mark.asyncio
async def test_a_cancelled_pass_releases_what_it_had_not_started(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A deadline, a shutdown or a client gone: a claim not yet published had no
    outcome and counts no attempt; the publish that was running keeps its mark, so one
    that always outlasts the pass still counts and parks."""
    from server.memory.app import pg_delivery

    async def _hang(batch: list[Any]) -> None:
        raise asyncio.CancelledError

    seen = _delivery_pass(monkeypatch, _hang)
    suspect = SimpleNamespace(**{**vars(_pass_claim(3, ns="a")), "suspect": True})
    claims = [_pass_claim(1, ns="a"), _pass_claim(2, ns="b"), suspect]
    with pytest.raises(asyncio.CancelledError):
        await pg_delivery.publish_claims(claims, refused=[], worker=True)
    # One send over both namespaces, the suspect after it.
    assert seen["published"] == [[1, 2]]
    assert seen["released"] == [3] and seen["counted"] == []


def test_a_claim_builds_its_document_from_the_vectors_its_writer_staged(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A lane embeds nothing: a claim with vectors staged under the embedder's model is
    sent with them and its writer's resolver mark; any other is sent as a stub for the
    embedding worker, owing the resolver its judgement. Each document carries the row's
    concepts, temporal anchor and mention time, as its writer's did; the embedder's model
    is read once a build, and not at all for none."""
    import server.embedding
    from server.memory.app import pg_delivery
    from server.memory.store.conflict_resolver import OWED_MARK
    from server.settings import settings

    async def embed_many(texts: list[str]) -> list[list[float]]:
        raise AssertionError("a lane embeds nothing")

    embedder = SimpleNamespace(model_name="m", dim=4, embed_many=embed_many)
    reads: list[str] = []

    def get_embedder() -> Any:
        reads.append("embedder")
        return embedder

    monkeypatch.setattr(server.embedding, "get_embedder", get_embedder)
    monkeypatch.setattr(settings, "memory_conflict_resolver_enabled", True)
    mark = datetime(2026, 1, 1, tzinfo=UTC)
    said = {
        "concepts": ["billing"],
        "temporal_anchor": datetime(2025, 3, 4),
        "temporal_confidence": 0.75,
        "mentioned_at": datetime(2025, 3, 5),
    }
    staged = {
        1: pg_memory.Staged("m", [0.25] * 4, [0.75] * 4, mark),
        2: pg_memory.Staged("another model", [1.0] * 4, [1.0] * 4),
        3: None,
    }
    claims = [
        replace(
            _claim(i, pg_memory.SEARCH_DOC),
            row=_version_row(memory_key=f"key{i}", value=f"value {i}", **said),
            staged=s,
        )
        for i, s in staged.items()
    ]
    assert pg_delivery._search_documents([]) == [] and reads == []
    docs = pg_delivery._search_documents(claims)
    assert reads == ["embedder"]
    assert docs[0]["embedding"] == [0.25] * 4 and docs[0]["memory_key_embedding"] == [0.75] * 4
    assert docs[0]["conflict_checked_at"] == mark
    assert [d["embedding_dim"] for d in docs[1:]] == [0, 0]
    assert [d["conflict_checked_at"] for d in docs[1:]] == [OWED_MARK, OWED_MARK]
    assert all({f: d[f] for f in said} == said for d in docs)
    stub = pg_delivery._search_documents(claims, stub=True)
    assert all(d["embedding_dim"] == 0 for d in stub)


@pytest.mark.parametrize(("age_s", "late"), [(0.1, True), (pg_memory.STAGE_MISS_AFTER_S, False)])
def test_a_young_claim_with_nothing_staged_waits_and_an_old_one_is_a_stub(
    age_s: float, late: bool
) -> None:
    """A commit's stage may be lost only once it is old enough; until then a claim with none
    is held back, not sent as a stub. One with vectors staged never waits."""
    from server.memory.app import pg_delivery

    claim = replace(_claim(1, pg_memory.SEARCH_DOC), staged=None, age_s=age_s)
    assert pg_delivery._stage_late(claim) is late
    staged = replace(claim, staged=pg_memory.Staged("m", [0.5], [0.5]))
    assert pg_delivery._stage_late(staged) is False


def test_staged_vectors_are_read_as_bfloat16_and_only_under_the_rows_identity() -> None:
    import numpy as np

    raw = (np.array([0.5, -2.0, 1.0], dtype="<f4").view("<u4") >> 16).astype("<u2").tobytes()
    assert pg_memory.bfloat16_floats(raw) == [0.5, -2.0, 1.0]
    row = {"agent": "a", "user_id": "u", "session_id": "s", "redacted_at": None}
    staged = {
        "embedding": raw,
        "key_embedding": raw,
        "embedding_model": "m",
        "staged_agent": "a",
        "staged_user_id": "u",
        "staged_session_id": "s",
        "conflict_checked_at": None,
    }
    assert pg_memory._staged(staged, row) == pg_memory.Staged(
        "m", [0.5, -2.0, 1.0], [0.5, -2.0, 1.0]
    )
    assert pg_memory._staged({**staged, "staged_user_id": "v"}, row) is None
    assert pg_memory._staged(staged, {**row, "redacted_at": "2026-01-01"}) is None
    assert pg_memory._staged({**staged, "embedding": None}, row) is None


@pytest.mark.parametrize("evidence", [True, False])
@pytest.mark.asyncio
async def test_a_send_with_no_answer_counts_only_by_the_evidence_rule(
    monkeypatch: pytest.MonkeyPatch, evidence: bool
) -> None:
    """A send ClickHouse leaves unanswered while it takes other rows, from any process (a
    namespace write stamp raised since the send started): a suspect in it is isolated from
    now on, and a claim sent alone counts an attempt, though no send of this process
    landed. With no stamp raised since the send started, ClickHouse may be down for
    everyone: neither counts nor isolates, and both are handed back uncounted."""
    from server.memory.app import pg_delivery

    async def _silent(batch: list[Any]) -> None:
        raise TimeoutError

    _stamped(monkeypatch, 0.0 if evidence else 60.0)
    seen = _delivery_pass(monkeypatch, _silent)
    suspect = SimpleNamespace(**{**vars(_pass_claim(1)), "suspect": True})
    isolated = SimpleNamespace(**{**vars(_pass_claim(2)), "isolate": True})
    assert await pg_delivery.publish_claims([suspect, isolated], refused=[], worker=True) == (
        0,
        1 if evidence else 0,
    )
    assert seen["published"] == [[1], [2]] and seen["released"] == [1, 2]
    assert seen["isolated"] == ([1] if evidence else [])
    assert seen["counted"] == ([2] if evidence else [])


def _suspects(*namespaces: str) -> list[Any]:
    return [
        SimpleNamespace(**{**vars(_pass_claim(i, ns=ns)), "suspect": True})
        for i, ns in enumerate(namespaces)
    ]


@pytest.mark.parametrize("evidence", [False, True])
@pytest.mark.asyncio
async def test_a_revision_that_hangs_holds_back_only_its_half_of_the_suspects(
    monkeypatch: pytest.MonkeyPatch, evidence: bool
) -> None:
    """The suspects go in two sends at once: the half without the revision that hangs lands
    whether or not anything else lands in the cell, so a quiet cell no longer holds them
    back. The silent one alone in its send is isolated only on evidence; nothing counts."""
    from server.memory.app import pg_delivery

    other_started = asyncio.Event()

    async def _publish(batch: list[Any]) -> None:
        if any(c.namespace == "ns0" for c in batch):
            await other_started.wait()  # the other half is sent meanwhile
            raise TimeoutError
        other_started.set()

    _stamped(monkeypatch, 0.0 if evidence else 60.0)
    seen = _delivery_pass(monkeypatch, _publish)
    landed = pg_delivery.publish_claims(_suspects("ns0", "ns1", "ns2"), refused=[], worker=True)
    assert await asyncio.wait_for(landed, 1) == (2, 0)
    assert seen["published"] == [[0], [1, 2]]
    assert seen["released"] == [0] and seen["counted"] == []
    assert seen["isolated"] == ([0] if evidence else [])


@pytest.mark.parametrize("hang", ["one in each half", "all four"])
@pytest.mark.asyncio
async def test_suspects_that_hang_together_are_isolated_at_their_third_silent_send(
    monkeypatch: pytest.MonkeyPatch, hang: str
) -> None:
    """With evidence, each send of several that leaves a suspect silent counts on it
    (`silent_sends`), and the third isolates it: halves never part four that all hang, nor
    two that keep falling in different halves. Sent alone, the healthy ones land and the
    ones that hang count attempts, so they park in time."""
    from server.memory.app import pg_delivery

    async def _publish(batch: list[Any]) -> None:
        if hang == "all four" or any(c.seq in (0, 2) for c in batch):
            raise TimeoutError

    _stamped(monkeypatch, 0.0)
    seen = _delivery_pass(monkeypatch, _publish)
    claims = _suspects("ns0", "ns0", "ns1", "ns1")
    for sends in (1, 2, 3):
        for found in seen.values():
            found.clear()
        assert await pg_delivery.publish_claims(claims, refused=[], worker=True) == (0, 0)
        assert seen["published"] == [[0, 1], [2, 3]] and seen["counted"] == []
        assert seen["silent"] == [0, 1, 2, 3]
        assert seen["isolated"] == ([0, 1, 2, 3] if sends == 3 else [])
        # As Postgres keeps them for the next claim.
        claims = [
            SimpleNamespace(**{**vars(c), "silent_sends": sends, "isolate": sends == 3})
            for c in claims
        ]
    seen["counted"].clear()
    landed = await pg_delivery.publish_claims(claims, refused=[], worker=True)
    hung = [0, 2] if hang == "one in each half" else [0, 1, 2, 3]
    assert landed == (4 - len(hung), len(hung)) and seen["counted"] == hung


@pytest.mark.asyncio
async def test_another_split_lands_the_suspects_beside_two_that_hang(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Two revisions that hang, one in each half, hold back every suspect of the pass; the
    next pass draws another split by claim, whatever their namespaces, and once both share a
    half, the other half lands."""
    from server.memory.app import pg_delivery

    async def _publish(batch: list[Any]) -> None:
        if any(c.seq in (0, 2) for c in batch):
            raise TimeoutError

    def _together(claims: list[Any]) -> None:
        claims.sort(key=lambda c: c.seq not in (0, 2))

    _stamped(monkeypatch, 0.0)
    seen = _delivery_pass(monkeypatch, _publish)
    claims = _suspects("ns0", "ns0", "ns1", "ns1")
    assert await pg_delivery.publish_claims(claims, refused=[], worker=True) == (0, 0)
    monkeypatch.setattr(pg_delivery, "_rng", SimpleNamespace(shuffle=_together))
    assert await pg_delivery.publish_claims(claims, refused=[], worker=True) == (2, 0)
    assert seen["published"] == [[0, 1], [2, 3], [0, 2], [1, 3]]
    assert seen["isolated"] == seen["counted"] == []


@pytest.mark.parametrize("hangs", ["publish", "stub"])
@pytest.mark.asyncio
async def test_an_admission_helping_is_cut_at_its_wait(
    monkeypatch: pytest.MonkeyPatch, hangs: str
) -> None:
    """A send may outlast the admission's wait up to its claim's deadline: it is cut at the
    admission's deadline and handed back as a send with no outcome, uncounted and not
    isolated (fenced at its lease end, due again within seconds), and the claims the help
    had not sent are held back unsent."""
    from server.memory.app import pg_delivery
    from server.settings import settings

    async def _hang(batch: list[Any]) -> None:
        await asyncio.sleep(30)

    past_limit = SimpleNamespace(
        **vars(_pass_claim(0, attempts=settings.pg_delivery_max_attempts)),
        targets=pg_memory.SEARCH_DOC,
    )
    claims = {
        "publish": [_pass_claim(0), *_suspects("n", "n")[1:]],
        "stub": [past_limit, _pass_claim(1)],
    }[hangs]

    async def _claim_due(limit: int, **kw: Any) -> list[Any]:
        return claims

    unanswered: list[tuple[int, bool, bool, bool]] = []

    async def _unanswered(batch: list[Any], *, isolate: Any, silent: Any, counted: Any) -> None:
        unanswered.extend(zip([c.seq for c in batch], isolate, silent, counted, strict=True))

    publish_stub = pg_delivery._publish_stub
    seen = _delivery_pass(monkeypatch, _hang)
    monkeypatch.setattr(pg_memory, "claim_due", _claim_due)
    monkeypatch.setattr(pg_memory, "release_unanswered", _unanswered)
    monkeypatch.setattr(pg_delivery, "_publish_stub", publish_stub)
    started = time.monotonic()
    helped = pg_delivery.deliver_namespace("o", "n", deadline=started + 0.05)
    assert await asyncio.wait_for(helped, 1) == 0
    assert time.monotonic() - started < 0.5
    assert seen["published"] == [[0]] and seen["held_back"] == [1]
    assert unanswered == [(0, False, False, False)] and seen["counted"] == []


@pytest.mark.asyncio
async def test_an_admission_takes_nothing_once_its_wait_is_up_and_holds_back_a_late_claim(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The claim is not cut, so no lease is taken for a pass that never sees it: with its
    wait up the help claims nothing, and a claim that ends past the wait is held back
    unsent, due again in 0.2 s."""
    from server.memory.app import pg_delivery
    from server.settings import settings

    asked: list[int] = []

    async def _claim_due(limit: int, **kw: Any) -> list[Any]:
        asked.append(limit)
        await asyncio.sleep(0.05)
        return [_pass_claim(0), _pass_claim(1)]

    seen = _delivery_pass(monkeypatch, lambda batch: asyncio.sleep(0))
    monkeypatch.setattr(pg_memory, "claim_due", _claim_due)
    assert await pg_delivery.deliver_namespace("o", "n", deadline=time.monotonic()) == 0
    assert asked == []
    assert await pg_delivery.deliver_namespace("o", "n", deadline=time.monotonic() + 0.01) == 0
    assert asked == [settings.pg_admission_help_rows]
    assert seen["published"] == [] and seen["held_back"] == [0, 1]


@pytest.mark.asyncio
async def test_an_admission_helping_hands_back_a_send_with_no_answer_uncounted(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """What a lane would not count, an admission helping does not either; nor does it
    isolate."""
    from server.memory.app import pg_delivery

    async def _silent(batch: list[Any]) -> None:
        raise TimeoutError

    _stamped(monkeypatch, 0.0)
    seen = _delivery_pass(monkeypatch, _silent)
    isolated = SimpleNamespace(**{**vars(_pass_claim(2)), "isolate": True, "suspect": True})
    assert await pg_delivery.publish_claims([isolated], refused=[], worker=False) == (0, 0)
    assert seen["released"] == [2] and seen["counted"] == seen["isolated"] == []


@pytest.mark.parametrize("cut", ["admission's wait", "stub's deadline"])
@pytest.mark.asyncio
async def test_a_stub_with_no_outcome_after_a_refused_last_publish_counts_it_unparked(
    monkeypatch: pytest.MonkeyPatch, cut: str
) -> None:
    """A claim's last publish is refused, and the stub sent in its place has no outcome:
    cut at an admission's wait, or at its deadline. The refusal counts, unparked and named
    as the claim's last error, so the next pass sends only the stub, which may land
    meanwhile under the lease the claim keeps."""
    from server.memory.app import pg_delivery
    from server.settings import settings

    refusal = RuntimeError("ClickHouse refused a row")

    async def _publish(batch: list[Any], *, stub: bool = False, **_: Any) -> int:
        if not stub:
            raise refusal
        if cut == "admission's wait":
            await asyncio.sleep(30)
        raise TimeoutError

    publish_stub = pg_delivery._publish_stub
    seen = _delivery_pass(monkeypatch, _publish)
    recorded: list[tuple[int, BaseException, bool]] = []

    async def _record(batch: list[Any], error: BaseException, *, park: bool = False) -> int:
        recorded.extend((c.seq, error, park) for c in batch)
        return len(batch)

    claim = SimpleNamespace(
        **vars(_pass_claim(0, attempts=settings.pg_delivery_max_attempts - 1)),
        targets=pg_memory.SEARCH_DOC,
    )

    async def _claim_due(limit: int, **kw: Any) -> list[Any]:
        return [claim]

    monkeypatch.setattr(pg_delivery, "_publish", _publish)
    monkeypatch.setattr(pg_delivery, "_publish_stub", publish_stub)
    monkeypatch.setattr(pg_memory, "record_failure", _record)
    monkeypatch.setattr(pg_memory, "claim_due", _claim_due)
    if cut == "admission's wait":
        helped = pg_delivery.deliver_namespace("o", "n", deadline=time.monotonic() + 0.1)
        assert await asyncio.wait_for(helped, 2) == 0
    else:
        assert await pg_delivery.publish_claims([claim], refused=[], worker=True) == (0, 1)
    assert recorded == [(0, refusal, False)]
    assert seen["released"] == seen["held_back"] == []


@pytest.mark.asyncio
async def test_an_admission_that_stops_holds_back_a_refused_batch_waiting_to_go_alone(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A refused batch's claims wait for their turn alone; the admission's wait ends after
    the first is sent. With no send out, every claim still held is due again in 0.2 s, not
    kept for its lease: the store's statement skips one whose outcome was recorded, as the
    cut send handed back fenced."""
    from server.memory.app import pg_delivery

    async def _publish(batch: list[Any]) -> None:
        if len(batch) > 1:
            await asyncio.sleep(0.05)
            raise RuntimeError("ClickHouse refused a row")
        await asyncio.sleep(30)  # cut at the admission's wait

    seen = _delivery_pass(monkeypatch, _publish)
    claims = [_pass_claim(i) for i in range(3)]
    cut_at = time.monotonic() + 0.3
    landed = pg_delivery.publish_claims(claims, refused=[], worker=False, cut_at=cut_at)
    assert await asyncio.wait_for(landed, 2) == (0, 0)
    assert seen["published"] == [[0, 1, 2], [0]] and seen["released"] == [0]
    assert seen["held_back_if_held"] == [0, 1, 2] and seen["held_back"] == []
    assert seen["counted"] == []


@pytest.mark.parametrize("cut", ["cancelled", "postgres down"])
@pytest.mark.asyncio
async def test_a_lane_pass_that_stops_leaves_the_claims_it_sent_beside_it_held(
    monkeypatch: pytest.MonkeyPatch, cut: str
) -> None:
    """A claim handed to a send beside the pass is that send's: a pass that stops does not
    release it, so the mark of a send alone that outlasts the pass still counts."""
    from server.memory.app import pg_delivery

    async def _stop(batch: list[Any]) -> None:
        if cut == "cancelled":
            raise asyncio.CancelledError
        raise pg.PostgresUnavailableError("failover")

    hang = asyncio.Event()
    beside: list[int] = []

    async def _beside(c: Any, refused: Any) -> None:
        beside.append(c.seq)
        await hang.wait()

    async def _hold_back(claims: list[Any]) -> None:
        assert claims == []

    seen = _delivery_pass(monkeypatch, _stop)
    monkeypatch.setattr(pg_delivery, "_beside", _beside)
    monkeypatch.setattr(pg_memory, "hold_back", _hold_back)
    isolated = SimpleNamespace(**{**vars(_pass_claim(2)), "isolate": True})
    suspect = SimpleNamespace(**{**vars(_pass_claim(3)), "suspect": True})
    with pytest.raises((asyncio.CancelledError, pg.PostgresUnavailableError)):
        await pg_delivery._publish_pass(
            [_pass_claim(1), isolated, suspect], refused=[], worker=True, beside=True
        )
    await asyncio.sleep(0)
    assert beside == [2] and seen["published"] == [[1]]
    # The publish that was running keeps its mark when cancelled; the rest are released.
    assert seen["released"] == ([3] if cut == "cancelled" else [1, 3])
    hang.set()
    await pg_delivery.drain_alone(1)


@pytest.mark.asyncio
async def test_a_refused_send_over_many_namespaces_goes_again_in_halves(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """An erasure holding one namespace of eight refuses the whole send: the others go in
    halves, about 2 log2 n sends rather than one a namespace, and only the held
    namespace's claim is released."""
    from server.memory.app import pg_delivery
    from server.memory.store import refusals

    async def _publish(batch: list[Any]) -> None:
        if any(c.namespace == "n5" for c in batch):
            raise refusals.RefusalLocked("an erasure holds n5")

    seen = _delivery_pass(monkeypatch, _publish)
    claims = [_pass_claim(i, ns=f"n{i}") for i in range(8)]
    assert await pg_delivery.publish_claims(claims, refused=[], worker=True) == (7, 0)
    assert seen["published"] == [
        list(range(8)),
        [0, 1, 2, 3],
        [4, 5, 6, 7],
        [4, 5],
        [4],
        [5],
        [6, 7],
    ]
    assert seen["released"] == [5] and seen["counted"] == []


@pytest.mark.asyncio
async def test_an_admission_claims_no_delivery_to_send_alone(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A send alone may run to its claim's deadline: the admission's claim leaves isolated
    and taken-over deliveries to the lanes. Those come on top of the claim's limit, up to
    the cap it is given, among the oldest `limit` due."""
    from server.memory.app import pg_delivery

    claim_due = pg_memory.claim_due
    asked: list[dict[str, Any]] = []
    statements: list[tuple[str, tuple[Any, ...]]] = []

    async def _claim_due(limit: int, **kw: Any) -> list[Any]:
        asked.append(kw)
        return []

    async def _fetch(sql: str, *args: Any) -> list[Any]:
        statements.append((sql, args))
        return []

    monkeypatch.setattr(pg_memory, "claim_due", _claim_due)
    assert await pg_delivery.deliver_namespace("o", "n", [3]) == 0
    assert asked[0]["alone"] == 0 and asked[0]["scope"] == ("o", "n")
    monkeypatch.setattr(pg, "fetch", _fetch)
    await claim_due(5, refused=[], scope=("o", "n"), alone=0)
    await claim_due(5, refused=[], alone=3)
    await claim_due(5, refused=[])
    for (sql, args), cap in zip(statements, [0, 3, None], strict=True):
        assert "NOT d.isolate AND NOT d.held" in sql and "(d.isolate OR d.held)" in sql
        assert f"LIMIT ${len(args)}" in sql and args[-1] == cap


@pytest.mark.asyncio
async def test_a_send_reads_the_documents_clickhouse_holds_once_whatever_its_namespaces(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A held read a namespace would bring back the round trip a namespace that sending
    across namespaces removes."""
    from server.memory.app import pg_delivery
    from server.memory.store import pg_publish

    claims = [
        replace(
            _claim(i, pg_memory.SEARCH_DOC, ns=f"n{i}"),
            deadline=time.monotonic() + 60,
            row={
                "org": "o",
                "namespace": f"n{i}",
                "agent": "a",
                "user_id": "u",
                "session_id": "s",
                "memory_key": "k",
                "version": i,
            },
        )
        for i in range(3)
    ]
    reads: list[list[Any]] = []

    async def _held(keys: list[Any], **kw: Any) -> dict[Any, str]:
        reads.append(keys)
        return dict.fromkeys(keys, "m")

    async def _none(*a: Any, **kw: Any) -> None:
        return None

    async def _heads(owed: list[Any], deadline: float) -> list[Any]:
        return owed

    monkeypatch.setattr("server.core.ch.get_client", lambda: object())
    monkeypatch.setattr(pg_publish, "publish_rows", _none)
    monkeypatch.setattr(pg_publish, "held_document_keys", _held)
    monkeypatch.setattr(pg_delivery, "_still_heads", _heads)
    monkeypatch.setattr(pg_memory, "complete", _none)
    monkeypatch.setattr(pg_memory, "complete_each", _none)
    assert await pg_delivery._publish(claims) == 3
    assert reads == [[pg_publish.document_key(c.row) for c in claims]]


@pytest.mark.asyncio
async def test_a_claim_taken_over_from_a_stopped_publish_goes_alone(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """One that ended the process must not take its namespace's batch with it again;
    one past the limit gets only its stub."""
    from server.memory.app import pg_delivery
    from server.settings import settings

    async def _land(batch: list[Any]) -> None:
        return None

    seen = _delivery_pass(monkeypatch, _land)
    limit = settings.pg_delivery_max_attempts
    claims = [
        _pass_claim(1),
        _pass_claim(2, taken_over=True),
        _pass_claim(3),
        _pass_claim(4, attempts=limit),
    ]
    assert await pg_delivery.publish_claims(claims, refused=[], worker=True) == (4, 0)
    assert seen["published"] == [[1, 3], [2]] and seen["stubbed"] == [4]


@pytest.mark.asyncio
async def test_a_spent_claim_whose_stub_fails_is_parked(monkeypatch: pytest.MonkeyPatch) -> None:
    """Past the limit the stub is the last try: refused, the delivery is parked, never
    claimed again on every pass."""
    from server.memory.app import pg_delivery
    from server.settings import settings

    async def _land(batch: list[Any]) -> None:
        return None

    seen = _delivery_pass(monkeypatch, _land)
    parked: list[Any] = []

    async def _refused_stub(c: Any, run: Any) -> bool:
        raise RuntimeError("audit row refused")

    async def _record(batch: list[Any], error: BaseException, *, park: bool = False) -> int:
        parked.extend((c.seq, park) for c in batch)
        return len(batch)

    monkeypatch.setattr(pg_delivery, "_publish_stub", _refused_stub)
    monkeypatch.setattr(pg_memory, "record_failure", _record)
    spent = _pass_claim(1, attempts=settings.pg_delivery_max_attempts)
    assert await pg_delivery.publish_claims([spent], refused=[], worker=True) == (0, 1)
    assert parked == [(1, True)] and seen["released"] == []


@pytest.mark.parametrize(
    ("answer", "up"), [({"ok": 1}, True), (None, False), (OverloadedError("busy"), False)]
)
@pytest.mark.asyncio
async def test_the_probe_is_a_plain_read_of_clickhouse(
    monkeypatch: pytest.MonkeyPatch, answer: Any, up: bool
) -> None:

    class _CH:
        async def query_one(self, sql: str, params: Any = None) -> Any:
            assert sql == "SELECT 1 AS ok"
            if isinstance(answer, Exception):
                raise answer
            return answer

    monkeypatch.setattr("server.core.ch.get_client", lambda: _CH())
    assert await ch_errors.clickhouse_answers() is up


@pytest.mark.asyncio
async def test_a_cancelled_admission_help_releases_everything(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A request gone, or its deadline, is no fault of another writer's revision."""
    from server.memory.app import pg_delivery

    async def _hang(batch: list[Any]) -> None:
        raise asyncio.CancelledError

    seen = _delivery_pass(monkeypatch, _hang)
    claims = [_pass_claim(1), _pass_claim(2)]
    with pytest.raises(asyncio.CancelledError):
        await pg_delivery.publish_claims(claims, worker=False, refused=[])
    assert seen["released"] == [1, 2]


@pytest.mark.asyncio
async def test_a_postgres_error_in_the_last_stub_ends_the_pass_uncounted(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from server.core.pg import PostgresUnavailableError
    from server.memory.app import pg_delivery
    from server.settings import settings

    async def _land(batch: list[Any]) -> None:
        return None

    seen = _delivery_pass(monkeypatch, _land)

    async def _stub(c: Any, run: Any) -> bool:
        raise PostgresUnavailableError("failover")

    monkeypatch.setattr(pg_delivery, "_publish_stub", _stub)
    spent = _pass_claim(1, attempts=settings.pg_delivery_max_attempts)
    with pytest.raises(PostgresUnavailableError):
        await pg_delivery.publish_claims([spent], refused=[], worker=True)
    assert seen["counted"] == [] and seen["released"] == [1]


@pytest.mark.parametrize("by", ["lock", "ledger row"])
@pytest.mark.parametrize("where", ["batch", "alone", "stub"])
@pytest.mark.asyncio
async def test_a_pass_releases_an_erased_namespaces_claims_and_goes_on(
    monkeypatch: pytest.MonkeyPatch, where: str, by: str
) -> None:
    """An erasure holding namespace a, by its refusal lock or by a ledger row that reaches
    every row of a, answers its publishes at once, from a's batch, from a claim sent alone
    after the batch was refused, or from a spent claim's stub: a's claims are released
    uncounted, no other claim of a is sent, and b's are published."""
    from server.memory.app import pg_delivery
    from server.memory.store import refusals
    from server.settings import settings

    def _held() -> Exception:
        if by == "lock":
            return refusals.RefusalLocked("an erasure holds the namespace")
        return refusals.ErasureUnfinished("an erasure holds the namespace", whole_namespace=True)

    async def _publish(batch: list[Any]) -> None:
        if batch[0].namespace != "a":
            return
        if where == "alone" and len(batch) > 1:
            raise RuntimeError("ClickHouse refused a row")
        raise _held()

    seen = _delivery_pass(monkeypatch, _publish)

    async def _stub(c: Any, run: Any) -> bool:
        seen["stubbed"].append(c.seq)
        raise _held()

    attempts = 0
    if where == "stub":
        monkeypatch.setattr(pg_delivery, "_publish_stub", _stub)
        attempts = settings.pg_delivery_max_attempts
    claims = [
        _pass_claim(1, ns="a", attempts=attempts),
        _pass_claim(2, ns="a", attempts=attempts),
        _pass_claim(3, ns="b"),
    ]
    assert await pg_delivery.publish_claims(claims, refused=[], worker=True) == (1, 0)
    assert seen["released"] == [1, 2] and seen["counted"] == []
    # One send over both namespaces, then a namespace at a time.
    published = {
        "batch": [[1, 2, 3], [1, 2], [3]],
        "alone": [[1, 2, 3], [1, 2], [1], [3]],
        "stub": [[3]],
    }
    assert seen["published"] == published[where]
    assert seen["stubbed"] == ([1] if where == "stub" else [])


@pytest.mark.parametrize("where", ["batch", "alone", "stub"])
@pytest.mark.asyncio
async def test_a_pass_releases_only_the_claims_an_unfinished_erasure_may_reach(
    monkeypatch: pytest.MonkeyPatch, where: str
) -> None:
    """A session erasure's ledger row refuses only its own session's claim (1), whether
    that claim comes in the namespace's batch, alone, or as a spent claim's stub: it is
    released uncounted, and the other sessions' claims in the namespace are published in
    the same pass."""
    from server.memory.app import pg_delivery
    from server.memory.store import refusals
    from server.settings import settings

    async def _publish(batch: list[Any]) -> None:
        if any(c.seq == 1 for c in batch):
            raise refusals.ErasureUnfinished("an erasure may reach session s1")

    seen = _delivery_pass(monkeypatch, _publish)

    async def _stub(c: Any, run: Any) -> bool:
        raise refusals.ErasureUnfinished("an erasure may reach session s1")

    erased = _pass_claim(1, ns="a", taken_over=where == "alone")
    if where == "stub":
        monkeypatch.setattr(pg_delivery, "_publish_stub", _stub)
        erased = _pass_claim(1, ns="a", attempts=settings.pg_delivery_max_attempts)
    claims = [erased, _pass_claim(2, ns="a"), _pass_claim(3, ns="a")]
    assert await pg_delivery.publish_claims(claims, refused=[], worker=True) == (2, 0)
    assert seen["released"] == [1] and seen["counted"] == []
    published = {"batch": [[1, 2, 3], [1], [2], [3]], "alone": [[2, 3], [1]], "stub": [[2, 3]]}
    assert seen["published"] == published[where]


@pytest.mark.parametrize("whole", [False, True])
@pytest.mark.asyncio
async def test_a_failed_last_publish_counts_when_an_unfinished_erasure_refuses_its_stub(
    monkeypatch: pytest.MonkeyPatch, whole: bool
) -> None:
    """A claim's last full publish fails, and an unfinished erasure refuses the stub sent in
    its place: the failed publish counts, unparked, so the next pass finds the claim past
    the limit and sends only the stub. A refusal of the whole namespace then releases the
    namespace's claims, and its other claim (2) is not sent alone."""
    from server.memory.app import pg_delivery
    from server.memory.store import refusals
    from server.settings import settings

    async def _publish(batch: list[Any]) -> None:
        if any(c.seq == 1 for c in batch):
            raise RuntimeError("the embedder failed")

    seen = _delivery_pass(monkeypatch, _publish)
    parked: list[bool] = []

    async def _record(batch: list[Any], error: BaseException, *, park: bool = False) -> int:
        seen["counted"].extend(c.seq for c in batch)
        parked.append(park)
        return len(batch)

    async def _stub(c: Any, run: Any) -> bool:
        raise refusals.ErasureUnfinished("an erasure may reach it", whole_namespace=whole)

    monkeypatch.setattr(pg_memory, "record_failure", _record)
    monkeypatch.setattr(pg_delivery, "_publish_stub", _stub)
    claims = [
        _pass_claim(1, ns="a", attempts=settings.pg_delivery_max_attempts - 1),
        _pass_claim(2, ns="a"),
    ]
    assert await pg_delivery.publish_claims(claims, refused=[], worker=True) == (
        0 if whole else 1,
        1,
    )
    assert seen["counted"] == [1] and parked == [False]
    assert seen["released"] == ([1, 2] if whole else [])
    assert seen["published"] == [[1, 2], [1]] + ([] if whole else [[2]])


@pytest.mark.asyncio
async def test_a_postgres_outage_ends_the_pass_and_releases_every_claim(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from server.core.pg import PostgresUnavailableError
    from server.memory.app import pg_delivery

    async def _down(batch: list[Any]) -> None:
        raise PostgresUnavailableError("failover")

    seen = _delivery_pass(monkeypatch, _down)
    claims = [_pass_claim(1, ns="a"), _pass_claim(2, ns="a"), _pass_claim(3, ns="b")]
    with pytest.raises(PostgresUnavailableError):
        await pg_delivery.publish_claims(claims, refused=[], worker=True)
    assert seen["published"] == [[1, 2, 3]]
    assert seen["released"] == [1, 2, 3] and seen["counted"] == []


@pytest.mark.asyncio
async def test_an_admission_helping_counts_no_connection_failure(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """It does not probe: a failed connection refuses nothing."""
    from clickhouse_connect.driver.exceptions import OperationalError

    async def _probe() -> bool:
        raise AssertionError("an admission helping does not probe")

    monkeypatch.setattr(ch_errors, "clickhouse_answers", _probe)
    error = OperationalError("Network Error: Server disconnected")
    assert await ch_errors.refused_nothing(error, probe=False) is True


@pytest.mark.asyncio
async def test_the_profile_keys_of_a_redaction_match_any_spelling_of_the_id(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The trace holds the id in its canonical form; the caller may send another."""
    from server.core import pg

    mid = uuid.uuid4()
    asked: list[Any] = []

    async def _fetch(sql: str, *args: Any) -> list[dict[str, Any]]:
        asked.append(args[3])
        return [{"agent": "-", "session_id": "-", "memory_key": "structured_profile", "newest": 4}]

    monkeypatch.setattr(pg, "fetch", _fetch)
    keys = await pg_memory.profile_keys_built_from("o", "n", "u", str(mid).upper())
    assert asked == [mid] and keys[0]["newest"] == 4
    assert await pg_memory.profile_keys_built_from("o", "n", "u", "not-an-id") == []


@pytest.mark.asyncio
async def test_a_copy_writer_commits_only_over_the_version_it_read(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A copy is built from the authority's head and commits only over that version: a
    value another write committed in between, or a redaction of the version read (in
    place, the version kept), refuses it with 503, and the retry reads the newer head."""
    from datetime import datetime

    from server.memory.store import lifecycle, pg_publish
    from server.memory.store.rows import MemoryRow
    from server.settings import settings

    monkeypatch.setattr(settings, "storage_authority", "postgres")
    mid = str(uuid.uuid4())
    read = MemoryRow(
        memory_id=mid,
        org="o",
        namespace="n",
        agent="a",
        user_id="-",
        session_id="-",
        memory_key="k",
        memory_type="fact",
        value="v",
        confidence=1.0,
        version=1,
        pinned=False,
        created_at=datetime(2026, 1, 1),
        expires_at=None,
    )

    async def _get_by_id(*_: Any, **__: Any) -> MemoryRow:
        return read

    heads: list[dict[str, Any]] = []

    async def _commit(rows: list[dict[str, Any]], *, admission: Any, **_: Any) -> Any:
        admission.recheck(identity_key(rows[0]), heads[-1])
        return pg_memory.Committed(rows=rows, audits=[], seqs=[], targets=[])

    async def _publish(committed: Any, **_: Any) -> None:
        return None

    monkeypatch.setattr(lifecycle, "heads_by_ids", heads_from(_get_by_id))
    monkeypatch.setattr(pg_publish, "commit", _commit)
    monkeypatch.setattr(pg_publish, "publish", _publish)
    from server.memory.store.rows import build_memory_version_row

    base = build_memory_version_row(read)
    heads.append({**base, "version": 1})  # the version read
    assert (
        await lifecycle.write_versions_by_ids(
            "o", [mid], lambda r: {"status": "superseded"}, namespace="n", ch=object()
        )
        == 1
    )
    for moved in (
        {"version": 5, "value": '"newer"'},  # a newer value
        {"version": 1, "redacted_at": "2026-01-02T00:00:00"},  # the same version, scrubbed
    ):
        heads.append({**base, **moved})
        with pytest.raises(pg_memory.AdmissionContendedError):
            await lifecycle.write_versions_by_ids(
                "o", [mid], lambda r: {"status": "superseded"}, namespace="n", ch=object()
            )


@pytest.mark.asyncio
async def test_a_search_document_clickhouse_holds_is_not_built_again() -> None:
    """The held read's keys compare equal to the claim's, version as the driver reads it:
    otherwise every owed document is rebuilt over the writer's own."""
    from server.memory.store import pg_publish
    from server.memory.store.pg_publish import document_key

    row = {
        "org": "o",
        "namespace": "n",
        "agent": "a",
        "user_id": "-",
        "session_id": "-",
        "memory_key": "k",
        "version": 7,
    }

    class _CH:
        async def query_all(self, sql: str, params: Any = None) -> list[dict[str, Any]]:
            return [{**row, "embedding_model": "m"}]

    held = await pg_publish.held_document_keys([document_key(row)], ch=_CH())
    assert held == {document_key(row): "m"}  # with the model of the copy held
    assert await pg_publish.held_document_keys([], ch=_CH()) == {}


def test_a_raw_socket_error_is_no_clickhouse_connection_failure() -> None:
    """The client turns its own transport failures into `BackendUnavailableError`; a bare
    socket or timeout error comes from elsewhere and counts."""
    from server.core.ch_errors import is_connection_failure

    assert not is_connection_failure(ConnectionError("x"))
    assert not is_connection_failure(TimeoutError())


@pytest.mark.asyncio
async def test_a_lane_stops_between_sends_once_its_time_is_up(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Claims that queued behind a send are held back unsent and uncounted, not cut by the
    pass deadline in the middle of their publish."""
    from server.memory.app import pg_delivery
    from server.settings import settings

    now = {"t": 0.0}
    monkeypatch.setattr(pg_delivery.time, "monotonic", lambda: now["t"])

    async def _land(batch: list[Any]) -> None:
        now["t"] = settings.pg_delivery_lease_seconds + 1.0  # the first send took it all

    seen = _delivery_pass(monkeypatch, _land)
    suspect = SimpleNamespace(**{**vars(_pass_claim(2, ns="b")), "suspect": True})
    claims = [_pass_claim(1, ns="a"), suspect]
    assert await pg_delivery.publish_claims(claims, refused=[], worker=True) == (1, 0)
    assert seen["published"] == [[1]] and seen["released"] == [] and seen["held_back"] == [2]
    assert seen["held_back_if_held"] == [1]  # landed: the store's statement leaves it


@pytest.mark.asyncio
async def test_a_pass_whose_time_runs_out_inside_a_namespace_reports_what_landed(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Cut between two claims of the one-by-one loop, the pass counts the one it
    published and holds back the rest unsent and uncounted."""
    from server.memory.app import pg_delivery
    from server.settings import settings

    now = {"t": 0.0}
    monkeypatch.setattr(pg_delivery.time, "monotonic", lambda: now["t"])

    async def _land(batch: list[Any]) -> None:
        now["t"] = settings.pg_delivery_lease_seconds + 1.0

    seen = _delivery_pass(monkeypatch, _land)
    claims = [_pass_claim(seq, taken_over=True) for seq in (1, 2, 3)]
    assert await pg_delivery.publish_claims(claims, refused=[], worker=True) == (1, 0)
    assert seen["published"] == [[1]] and seen["counted"] == []
    assert seen["released"] == [] and seen["held_back"] == [2, 3]
    assert seen["held_back_if_held"] == [1]  # landed: the store's statement leaves it


@pytest.mark.asyncio
async def test_a_lock_over_a_head_redacted_since_its_read_answers_contended(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A copy writer with no head to read again answers 503: its retry reads the newer
    head, and the redacted text is never written back."""
    from server.memory.store import lifecycle, pg_publish
    from server.settings import settings

    monkeypatch.setattr(settings, "storage_authority", "postgres")
    read: dict[str, Any] = {}

    async def _commit(rows: list[dict[str, Any]], *, admission: Any, **_: Any) -> Any:
        # The head as read, redacted since: only the redaction differs.
        admission.recheck(identity_key(rows[0]), {**read, "redacted_at": "2026-01-01"})
        raise AssertionError("committed over a changed head")

    monkeypatch.setattr(pg_publish, "commit", _commit)
    from server.memory.store.rows import build_memory_version_row

    read.update(build_memory_version_row(_memory_head(version=1)))
    row = {**read, "version": 2, "lock_mode": "read_only"}
    with pytest.raises(pg_memory.AdmissionContendedError):
        await lifecycle.insert_versions_over_heads(
            [row],
            [_hydrate(read)],
            ch=object(),
        )


@pytest.mark.asyncio
async def test_a_clickhouse_boot_without_migrations_serves_without_the_authority_table(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """With boot migrations off a process serves the schema it finds: the table may not
    exist yet, and nothing is written into a service that never asked for a record."""
    from clickhouse_connect.driver.exceptions import DatabaseError

    from server.core import pg_profile
    from server.settings import settings

    monkeypatch.setattr(settings, "storage_authority", "clickhouse")
    monkeypatch.setattr(settings, "boot_migrate", False)

    class _CH:
        async def query_one(self, sql: str, params: Any = None) -> Any:
            raise DatabaseError("Code: 60. DB::Exception: Unknown table loom.storage_authority")

        async def insert(self, *a: Any, **k: Any) -> None:
            raise AssertionError("no record is written")

    await pg_profile.require_authority(_CH())


class _RecordOnlyCH:
    """A ClickHouse whose authority table answers `recorded` (None: no row); it never
    takes a write."""

    def __init__(self, recorded: dict[str, Any] | None) -> None:
        self.recorded = recorded

    async def query_one(self, sql: str, params: Any = None) -> Any:
        return self.recorded

    async def insert(self, *a: Any, **k: Any) -> None:
        raise AssertionError("a process that runs no migrations writes no record")


@pytest.mark.asyncio
async def test_a_no_migration_boot_only_checks_the_record(monkeypatch: pytest.MonkeyPatch) -> None:
    from server.core import pg_profile
    from server.settings import settings

    monkeypatch.setattr(settings, "boot_migrate", False)
    monkeypatch.setattr(settings, "storage_authority", "clickhouse")
    await pg_profile.require_authority(_RecordOnlyCH(None))  # an empty table: nothing written
    postgres = {"authority": "postgres", "epoch": 1, "deployment_id": "d"}
    with pytest.raises(pg.AuthorityMismatch, match="postgres"):
        await pg_profile.require_authority(_RecordOnlyCH(postgres))

    async def _no_pg_record() -> None:
        return None

    monkeypatch.setattr(settings, "storage_authority", "postgres")
    monkeypatch.setattr(pg_profile, "_pg_record", _no_pg_record)
    with pytest.raises(pg.AuthorityMismatch, match="LOOM_BOOT_MIGRATE"):
        await pg_profile.require_authority(_RecordOnlyCH(None))


@pytest.mark.asyncio
@pytest.mark.usefixtures("no_blacklisted_values")
async def test_a_restore_refused_by_an_erasure_answers_not_found(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """An erasure since the restore's read refuses its commit with 404, a final answer; a
    lost answer that did not land is the 503 that asks for a retry, its outcome unknown."""
    import server.memory.store as memory_repo
    from server.core.errors import NotFoundError
    from server.memory.app import restore

    async def _erased(rows: Any, read: Any, **_: Any) -> None:
        raise pg_memory.MemoryErased()

    async def _lost(rows: Any, read: Any, **_: Any) -> None:
        raise ConnectionError("answer lost")

    async def _not_landed(*_: Any) -> bool | None:
        return None  # the re-read could not tell

    async def _mirror() -> None:
        return None

    monkeypatch.setattr(restore, "_restore_landed", _not_landed)
    row = {"version": 7, "memory_key": "k"}
    monkeypatch.setattr(memory_repo, "insert_versions_over_heads", _erased)
    with pytest.raises(NotFoundError):
        await restore._insert_restore(None, row, None, ch=None, what="the restore", mirror=_mirror)
    from server.core.errors import PreconditionFailedError

    async def _refused(rows: Any, read: Any, **_: Any) -> None:
        raise PreconditionFailedError("refused")

    monkeypatch.setattr(memory_repo, "insert_versions_over_heads", _refused)
    with pytest.raises(PreconditionFailedError):  # an answer the server gave stays itself
        await restore._insert_restore(None, row, None, ch=None, what="the restore", mirror=_mirror)
    monkeypatch.setattr(memory_repo, "insert_versions_over_heads", _lost)
    with pytest.raises(BackendUnavailableError) as lost:
        await restore._insert_restore(None, row, None, ch=None, what="the restore", mirror=_mirror)
    assert lost.value.extra["outcome_unknown"] is True


@pytest.mark.parametrize(
    ("error", "checked"),
    [
        (pg.PostgresUnavailableError("down"), False),
        (pg.PostgresUnavailableError("lost", outcome_unknown=True), True),
        (pg_lease.PublicationPending(), True),
        (pg_memory.AdmissionContendedError("moved"), False),
        (BackendTimeoutError("slow insert"), True),
        (BackendUnavailableError("reconnected"), True),
    ],
)
@pytest.mark.asyncio
@pytest.mark.usefixtures("no_blacklisted_values")
async def test_a_restore_checks_the_key_only_when_its_outcome_is_unknown(
    monkeypatch: pytest.MonkeyPatch, error: Exception, checked: bool
) -> None:
    """A refusal before the commit is final; a lost answer, a ClickHouse insert that timed
    out or a commit whose publication is pending reads the key, and a restore that landed
    answers as written."""
    import server.memory.store as memory_repo
    from server.memory.app import restore

    reads: list[int] = []

    async def _insert(rows: Any, read: Any, **_: Any) -> None:
        raise error

    async def _landed(_input: Any, row: dict[str, Any]) -> bool:
        reads.append(row["version"])
        return True

    monkeypatch.setattr(memory_repo, "insert_versions_over_heads", _insert)
    monkeypatch.setattr(restore, "_restore_landed", _landed)

    async def _mirror() -> None:
        return None

    call = restore._insert_restore(
        None,
        {"version": 7, "memory_key": "k"},
        None,
        ch=None,
        what="the restore",
        mirror=_mirror,
    )
    if checked:
        await call
        assert reads == [7]
    else:
        with pytest.raises(type(error)):
            await call
        assert reads == []


@pytest.mark.parametrize(
    ("memory_type", "sensitivity", "owed"),
    [("semantic", "", True), ("episodic", "", False), ("semantic", "high", False)],
)
@pytest.mark.usefixtures("no_blacklisted_values")
async def test_a_committed_restore_whose_document_failed_owes_it_only_when_embedded(
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
    memory_type: str,
    sensitivity: str,
    owed: bool,
) -> None:
    """Under Postgres the mirror's failure reaches the commit, which settles nothing,
    publishes and announces; the restore answers as written without reading the key. Only
    an embedded row's document is owed."""
    from types import SimpleNamespace

    from server.memory.app import restore
    from server.memory.store import lifecycle, pg_publish

    seen: list[Any] = []

    async def _commit(rows: Any, *, targets: list[int], **_: Any) -> Any:
        seen.append(("owed", targets))
        return SimpleNamespace(seqs=[1], deadline=None)

    async def _publish(committed: Any, **_: Any) -> None:
        seen.append("published")

    async def _complete(seqs: Any, targets: int) -> None:
        seen.append("settled")

    async def _mirror() -> None:
        raise RuntimeError("insert into loom.memory_embeddings unavailable")

    async def _announce() -> None:
        seen.append("announced")

    async def _reread(_input: Any, _row: Any) -> bool | None:
        raise AssertionError("a committed restore is not read again")

    monkeypatch.setattr(pg, "enabled", lambda: True)
    monkeypatch.setattr(lifecycle, "check_memory_rows", lambda rows: None)
    monkeypatch.setattr(pg_publish, "commit", _commit)
    monkeypatch.setattr(pg_publish, "publish", _publish)
    monkeypatch.setattr(pg_memory, "complete", _complete)
    monkeypatch.setattr(restore, "_restore_landed", _reread)
    row = _row("k", mt=memory_type, version=7, sensitivity=sensitivity)
    await restore._insert_restore(
        None, row, None, ch=None, what="the restore", mirror=_mirror, landed=_announce
    )
    targets = pg_memory.MEMORY_ROW | pg_memory.AUDIT_ROW
    if owed:
        targets |= pg_memory.SEARCH_DOC
    assert seen == [("owed", [targets]), "published", "announced"]
    outcome = "is left owed" if owed else "failed"
    assert f"search document {outcome} for k" in caplog.text


def _retired_row() -> MemoryRow:
    """A row retired at version 9, as an Undo reads it."""
    return MemoryRow(
        org="o",
        namespace="n",
        agent="a",
        user_id="u",
        session_id="s",
        memory_key="k",
        memory_type="semantic",
        value="v",
        confidence=0.9,
        version=9,
        created_at=datetime(2026, 9, 1),
        status="superseded",
        memory_id="mid",
        pinned=False,
        expires_at=None,
    )


async def test_under_postgres_the_status_before_a_retirement_is_read_from_the_authority(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """ClickHouse's history may still lack the `conflicted` revision the retirement went over
    (its publication owed): the status is read from the authority, by the row's key."""
    from server.memory.store import history

    asked: list[tuple[Any, str, int]] = []

    async def _status_before(key: Any, memory_id: str, version: int) -> tuple[int, str, bool]:
        asked.append((key, memory_id, version))
        return 8, "conflicted", True

    monkeypatch.setattr(pg, "enabled", lambda: True)
    monkeypatch.setattr(pg_memory, "status_before", _status_before)
    assert await history.status_before(_retired_row(), ch=None) == "conflicted"  # no ClickHouse
    assert asked == [(("o", "n", "a", "u", "s", "k"), "mid", 9)]


@pytest.mark.parametrize(
    ("journal", "delivered", "status"),
    [
        ((5, "conflicted", False), {"version": 7, "was": "duplicate"}, "duplicate"),
        ((7, "conflicted", False), {"version": 5, "was": "duplicate"}, "conflicted"),
        (None, {"version": 5, "was": "duplicate"}, "duplicate"),
        (None, None, ""),
    ],
)
async def test_under_postgres_a_status_the_journal_may_lack_is_read_from_clickhouse_too(
    monkeypatch: pytest.MonkeyPatch,
    journal: tuple[int, str, bool] | None,
    delivered: dict[str, Any] | None,
    status: str,
) -> None:
    """A revision at or below the journal's floor may have later ones dropped above it:
    ClickHouse's history, read without sequential consistency, answers past the horizon,
    and the newer of the two answers wins."""
    from server.memory.store import history

    sent: list[str] = []

    async def _status_before(key: Any, memory_id: str, version: int) -> Any:
        return journal

    class _CH:
        async def query_one(self, sql: str, params: dict[str, Any]) -> dict[str, Any] | None:
            sent.append(sql)
            return delivered

    monkeypatch.setattr(pg, "enabled", lambda: True)
    monkeypatch.setattr(pg_memory, "status_before", _status_before)
    assert await history.status_before(_retired_row(), ch=_CH()) == status
    [sql] = sent
    assert "select_sequential_consistency" not in sql


@pytest.mark.parametrize(
    ("found", "status"), [({"version": 8, "was": "duplicate"}, "duplicate"), (None, "")]
)
async def test_on_clickhouse_the_status_before_a_retirement_is_read_by_the_rows_key(
    monkeypatch: pytest.MonkeyPatch, found: dict[str, Any] | None, status: str
) -> None:
    """A namespace restored into itself under another agent holds the id under another key:
    the history read names the key and the id, takes the newest version below the retirement
    that is not `superseded`, and answers nothing when none matches."""
    from server.memory.store import history

    sent: list[tuple[str, dict[str, Any]]] = []

    class _CH:
        async def query_one(self, sql: str, params: dict[str, Any]) -> dict[str, Any] | None:
            sent.append((sql, params))
            return found

    monkeypatch.setattr(pg, "enabled", lambda: False)
    assert await history.status_before(_retired_row(), ch=_CH()) == status
    [(sql, params)] = sent
    # Every clause but the row limit and sequential consistency is also shown against real
    # rows (`test_undo_ch.py`); all stay pinned here so the check runs without a ClickHouse.
    clauses = (
        "org = {org:String}",
        "namespace = {ns:String}",
        "agent = {a:String}",
        "user_id = {u:String}",
        "session_id = {s:String}",
        "memory_key = {k:String}",
        "memory_id = {id:UUID}",
        "version < {version:UInt64}",
        "status != 'superseded'",
        "ORDER BY version DESC LIMIT 1",
        "select_sequential_consistency = 1",
    )
    for clause in clauses:
        assert clause in sql
    key = (params["org"], params["ns"], params["a"], params["u"], params["s"], params["k"])
    assert key == ("o", "n", "a", "u", "s", "k")
    assert (params["id"], params["version"]) == ("mid", 9)


@pytest.mark.usefixtures("no_blacklisted_values")
async def test_a_clickhouse_restore_whose_document_fails_is_announced_once_and_logged(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    """The row is in: a failed search document is logged by key, never answered as a lost
    insert that would announce the restore again."""
    from server.memory.app import restore
    from server.memory.store import lifecycle

    ran: list[str] = []

    async def _insert(rows: Any, **_: Any) -> None:
        ran.append("insert")
        if on_inserted := _.get("on_inserted"):
            on_inserted()

    async def _mirror() -> None:
        raise RuntimeError("clickhouse refused the document")

    async def _announce() -> None:
        ran.append("announce")

    async def _reread(_input: Any, _row: Any) -> bool | None:
        raise AssertionError("a restore whose row is in is not read again")

    monkeypatch.setattr(pg, "enabled", lambda: False)
    monkeypatch.setattr(lifecycle, "insert_memory_versions", _insert)
    monkeypatch.setattr(restore, "_restore_landed", _reread)
    row = {"version": 7, "memory_key": "k", "memory_type": "semantic", "sensitivity": ""}
    await restore._insert_restore(
        None,
        row,
        None,
        ch=None,
        what="the restore",
        mirror=_mirror,
        landed=_announce,
    )
    assert ran == ["insert", "announce"]
    assert "search document failed for k" in caplog.text


@pytest.mark.usefixtures("no_blacklisted_values")
async def test_a_clickhouse_restore_that_lost_its_answer_still_announces_and_mirrors(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The insert landed but answered an error, so nothing after it ran: once the key reads
    as restored, the announce and the search document run."""
    from server.memory.app import restore
    from server.memory.store import lifecycle

    ran: list[str] = []

    async def _insert(rows: Any, **_: Any) -> None:
        raise BackendTimeoutError("slow insert")

    async def _landed(_input: Any, _row: Any) -> bool | None:
        return True

    async def _mirror() -> None:
        ran.append("mirror")

    async def _announce() -> None:
        ran.append("announce")

    monkeypatch.setattr(pg, "enabled", lambda: False)
    monkeypatch.setattr(lifecycle, "insert_memory_versions", _insert)
    monkeypatch.setattr(restore, "_restore_landed", _landed)
    row = {"version": 7, "memory_key": "k", "memory_type": "semantic", "sensitivity": ""}
    await restore._insert_restore(
        None, row, None, ch=None, what="the restore", mirror=_mirror, landed=_announce
    )
    assert ran == ["announce", "mirror"]


@pytest.mark.parametrize(
    ("committed", "reread", "fenced"),
    [
        (True, None, [True]),
        (False, True, [True]),  # the answer was lost, the re-read finds it landed
        (False, False, []),  # settled: the head never took it
        (False, None, [False]),  # unknown: fenced on the context's own settled read
    ],
)
@pytest.mark.usefixtures("no_blacklisted_values")
async def test_a_postgres_restore_of_a_high_key_is_fenced_once_its_commit_may_have_landed(
    monkeypatch: pytest.MonkeyPatch, committed: bool, reread: bool | None, fenced: list[bool]
) -> None:
    """The restore marks its commit answered from inside the insert, or from its re-read
    after a lost answer; a re-read that settles it as not landed answers a plain 503."""
    import server.memory.store as memory_repo
    from server.memory.app import high_fence, restore

    seen: list[bool] = []

    async def _over_heads(rows: Any, read: Any, *, on_commit: Any, **_: Any) -> None:
        if committed:
            on_commit()
            return
        raise pg.PostgresUnavailableError("lost", outcome_unknown=True)

    async def _landed(_input: Any, _row: Any) -> bool | None:
        return reread

    async def _fence(items: Any, *, op: str, confirmed: bool = True, **_: Any) -> bool:
        seen.append(confirmed)
        return True

    async def _mirror() -> None:
        pass

    monkeypatch.setattr(pg, "enabled", lambda: True)
    monkeypatch.setattr(memory_repo, "insert_versions_over_heads", _over_heads)
    monkeypatch.setattr(restore, "_restore_landed", _landed)
    monkeypatch.setattr(high_fence, "fence_committed", _fence)
    monkeypatch.setattr(pg_memory, "settled_head_versions", _no_head)
    row = _row("k", version=7, sensitivity="high")
    with contextlib.suppress(BackendUnavailableError):
        async with high_fence.fenced_once_committed(
            lambda: [(identity_key(row), 7)], op="memory.restore"
        ) as answer:
            await restore._insert_restore(
                None,
                row,
                None,
                ch=None,
                what="the restore",
                mirror=_mirror,
                on_commit=answer.mark_committed,
            )
    assert seen == fenced


@pytest.mark.asyncio
async def test_old_deliveries_are_pointed_a_batch_at_a_time_in_key_order(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Each batch is a statement of its own after the last key the one before pointed, so
    a backlog of any size stays within the statement timeout; an empty batch ends it."""
    batches = [
        [{"org": "o", "namespace": "n", "seq": 2}, {"org": "o", "namespace": "n", "seq": 1}],
        [{"org": "p", "namespace": "m", "seq": 1}],
        [],
    ]
    seen: list[tuple[Any, ...]] = []

    async def _fetch(sql: str, *args: Any) -> list[dict[str, Any]]:
        assert sql == pg_memory._POINT_AT_JOURNAL
        seen.append(args)
        return batches.pop(0)

    monkeypatch.setattr(pg, "fetch", _fetch)
    assert await pg_memory.point_old_deliveries(batch=2) == 3
    assert seen == [("", "", -1, 2), ("o", "n", 2, 2), ("p", "m", 1, 2)]
    assert "AND (d.org, d.namespace, d.seq) > ($1, $2, $3)" in pg_memory._POINT_AT_JOURNAL
    assert "ORDER BY d.org, d.namespace, d.seq LIMIT $4 FOR UPDATE OF d" in (
        pg_memory._POINT_AT_JOURNAL
    )


@pytest.mark.asyncio
async def test_a_boot_without_migrations_lists_the_postgres_files_it_skips(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The skipped files reach `/v1/health` as `pg:<file>`, once however often the step
    runs; a ledger that disagrees with the build refuses the boot, and one that cannot
    be read is listed as unknown."""
    from server import boot
    from server.core import pg, pg_profile

    async def _start() -> list[str]:
        return ["002_more.sql"]

    monkeypatch.setattr(pg, "enabled", lambda: True)
    monkeypatch.setattr(pg_profile, "start", _start)
    from server.memory.store import pg_journal

    async def _no_partitions() -> None:
        return None

    monkeypatch.setattr(pg_journal, "prepare", _no_partitions)
    monkeypatch.setattr(pg_memory, "point_old_deliveries", _no_partitions)
    monkeypatch.setattr(pg_journal, "require_commit_times", _no_partitions)
    monkeypatch.setattr(boot, "SKIPPED_PENDING_MIGRATIONS", ("900_ch.sql",))
    monkeypatch.setattr(boot, "SKIPPED_PG_MIGRATIONS", ())

    async def _no_record(ch: object) -> None:
        return None

    monkeypatch.setattr(pg_profile, "check_recorded_deployment", _no_record)
    for _ in range(2):
        await boot.start_postgres(object())
    assert boot.skipped_migrations() == ("900_ch.sql", "pg:002_more.sql")

    async def _drifted() -> list[str]:
        raise pg_migrate.MigrationDrift("001_memory_authority.sql was edited")

    async def _unreadable() -> list[str]:
        raise OSError("connection reset")

    monkeypatch.setattr(pg_migrate, "pending", _drifted)
    with pytest.raises(pg_migrate.MigrationDrift):
        await pg_profile.pending_files()
    monkeypatch.setattr(pg_migrate, "pending", _unreadable)
    assert await pg_profile.pending_files() == ["<ledger unreadable>"]


@pytest.mark.asyncio
async def test_a_skipped_postgres_file_keeps_the_replica_not_ready(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """With ClickHouse's schema current, a Postgres file the boot skipped still fails the
    `migrations` readiness check, as a skipped ClickHouse file does; a ledger the boot
    could not read is read again."""
    from server import boot
    from server.core import readiness
    from server.core.schema import status

    checks: dict[str, Any] = {}
    monkeypatch.setattr(
        readiness, "register", lambda name, check, **_: checks.update({name: check})
    )

    async def _current(**_: Any) -> dict[str, Any]:
        return {"pending": []}

    monkeypatch.setattr(status, "schema_status", _current)
    monkeypatch.setattr(boot, "SKIPPED_PENDING_MIGRATIONS", ())
    boot.register_readiness_checks(object())
    monkeypatch.setattr(boot, "SKIPPED_PG_MIGRATIONS", ())
    assert (await checks["migrations"]()).ok
    monkeypatch.setattr(boot, "SKIPPED_PG_MIGRATIONS", ("pg:002_more.sql",))
    answer = await checks["migrations"]()
    assert not answer.ok and "pg:002_more.sql" in answer.reason

    # A ledger the boot could not read is read again, and the replica is ready once it is.
    from server.core import pg_profile

    async def _none_pending() -> list[str]:
        return []

    monkeypatch.setattr(pg_profile, "pending_files", _none_pending)
    monkeypatch.setattr(boot, "SKIPPED_PG_MIGRATIONS", (f"pg:{pg_profile.LEDGER_UNREADABLE}",))
    assert (await checks["migrations"]()).ok and boot.SKIPPED_PG_MIGRATIONS == ()


@pytest.mark.asyncio
async def test_an_unreadable_ledger_is_logged_once_until_it_reads_again(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    """Readiness reads an unreadable ledger on every probe; the warning comes once, and
    again after a read in between succeeded."""
    import logging

    from server.core import pg_profile

    reads = iter(["fail", "fail", "fail", "ok", "fail"])

    async def _pending() -> list[str]:
        if next(reads) == "fail":
            raise OSError("connection reset")
        return []

    monkeypatch.setattr(pg_migrate, "pending", _pending)
    monkeypatch.setattr(pg_profile, "_ledger_unread", False)
    with caplog.at_level(logging.WARNING, logger=pg_profile.log.name):
        answers = [await pg_profile.pending_files() for _ in range(5)]
    assert answers == [[pg_profile.LEDGER_UNREADABLE]] * 3 + [[]] + [[pg_profile.LEDGER_UNREADABLE]]
    failed = [r for r in caplog.records if "pending-migration check failed" in r.getMessage()]
    assert len(failed) == 2


class _BusyTable:
    """A migration connection whose table stays locked for its first `busy` tries."""

    def __init__(self, busy: int) -> None:
        self.busy = busy
        self.recorded: list[str] = []

    def transaction(self) -> Any:
        return contextlib.nullcontext()

    async def execute(self, sql: str, *args: Any) -> None:
        import asyncpg

        if sql.startswith("INSERT INTO loom.pg_migrations"):
            self.recorded.append(args[0])
        elif self.busy:
            self.busy -= 1
            raise asyncpg.exceptions.LockNotAvailableError("55P03")


@pytest.mark.asyncio
@pytest.mark.parametrize(("busy", "applied"), [(4, True), (5, False)])
async def test_a_migration_waiting_on_a_lock_is_tried_five_times(
    monkeypatch: pytest.MonkeyPatch, busy: int, applied: bool
) -> None:
    import asyncpg

    async def _no_sleep(_: float) -> None:
        return None

    monkeypatch.setattr(pg, "sleep", _no_sleep)
    conn = _BusyTable(busy)
    if applied:
        await pg_migrate._apply(conn, "002_x.sql", "ALTER TABLE t ADD COLUMN x int", "d")
        assert conn.recorded == ["002_x.sql"]
    else:
        with pytest.raises(asyncpg.exceptions.LockNotAvailableError):
            await pg_migrate._apply(conn, "002_x.sql", "ALTER TABLE t ADD COLUMN x int", "d")
        assert conn.recorded == []


@pytest.mark.asyncio
async def test_a_redaction_keeps_the_chunks_a_searchable_head_writes_on_its_key(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Under Postgres a profile key's name may hold a long searchable value in another
    session: the redaction reads it from the authority and keeps its chunks, as far as
    they were written. The ClickHouse authority keeps what it holds as live."""
    import server.memory.store as memory_repo
    from server.memory.app import curation
    from server.memory.app.set_chunks import set_chunk_identities
    from server.settings import settings

    value = "\n\n".join(f"Paragraph {i}: the incident notes run on. " * 12 for i in range(40))

    asked: list[Any] = []

    async def _heads(org: str, ids: Any, *, servable: bool = True) -> dict[Any, Any]:
        asked.append((org, list(ids), servable))
        return {("n", "-", "u", "profile"): [(value, "semantic")]}

    async def _count(*_: Any) -> int:
        return 60

    monkeypatch.setattr(pg, "enabled", lambda: True)
    monkeypatch.setattr(pg_memory, "chunk_heads", _heads)
    monkeypatch.setattr(memory_repo, "set_chunk_count", _count)
    monkeypatch.setattr(settings, "memory_set_chunk_max_chunks", 4)  # lowered since
    kept = await curation._kept_set_chunks("o", "n", "-", "u", "profile")
    planned = set_chunk_identities(value, "semantic", "profile", at_least=60)
    assert kept == sorted({sha for _, sha in planned})
    assert len(kept) > len(set_chunk_identities(value, "semantic", "profile"))
    # Every live head in any session, those search does not serve included.
    assert asked == [("o", [("n", "-", "u", "profile")], False)]
    monkeypatch.setattr(pg, "enabled", lambda: False)
    assert await curation._kept_set_chunks("o", "n", "-", "u", "profile") is None


def test_a_gap_row_no_entry_pairs_with_may_hold_a_stubs_empty_vector() -> None:
    """A row of another type is measured against no entry: its stub's empty vector does
    not stop the gap from clearing the batch."""
    entry = pg_admission.BatchEntry("semantic", "k1", [1.0, 0.0], 0.2, EVERYWHERE_KEY)
    far, stub = _row("k2"), _row("k3", mt="episodic")
    pg_admission.remember(identity_key(far), 1, [0.0, 1.0])
    pg_admission.remember(identity_key(stub), 1, [])
    assert pg_admission.batch_gap_check([entry], peer_ids=set(), user_id="-")([far, stub])


@pytest.mark.parametrize(
    ("vector", "entries"),
    [
        (
            [1.0, 0.0, 0.0],
            [pg_admission.BatchEntry("semantic", "k1", [0.0, 1.0], 0.2, EVERYWHERE_KEY)],
        ),
        (
            [0.0, 1.0],
            [
                pg_admission.BatchEntry("semantic", "k1", [1.0, 0.0], 0.2, EVERYWHERE_KEY),
                pg_admission.BatchEntry("episodic", "k9", [1.0], 0.2, EVERYWHERE_KEY),
            ],
        ),
    ],
    ids=["row-of-another-width", "entries-of-two-widths"],
)
def test_a_gap_of_mixed_widths_is_not_cleared(
    vector: list[float], entries: list[pg_admission.BatchEntry]
) -> None:
    """A width the batch's entries do not share cannot be measured: the gap is not clear
    and the batch starts again."""
    assert pg_admission._clear([vector], [(0, 0)], entries) is False


@pytest.mark.asyncio
async def test_a_gap_is_measured_by_the_embedders_own_model(
    monkeypatch: pytest.MonkeyPatch,
) -> None:

    from server.memory.store import embeddings

    asked: list[str] = []

    async def _vectors(org: str, ns: str, idents: Any, *, model: str) -> dict[Any, Any]:
        asked.append(model)
        return {}

    async def _searchable(*_: Any, **__: Any) -> None:
        return None

    monkeypatch.setattr(embeddings, "live_vectors", _vectors)
    monkeypatch.setattr(pg_admission, "wait_searchable", _searchable)
    monkeypatch.setattr(
        "server.embedding.get_embedder", lambda: SimpleNamespace(model_name="model-now")
    )
    row = {
        "org": "o",
        "namespace": "n",
        "agent": "a",
        "user_id": "u",
        "session_id": "-",
        "memory_key": "k",
        "seq": 1,
    }
    assert await pg_admission._measure("o", "n", 1, [row], gap=[row], deadline=0.0) == [None]
    assert asked == ["model-now"]


@pytest.mark.usefixtures("no_blacklisted_values")
async def test_a_restore_leaves_out_the_memories_whose_erasure_evidence_is_kept(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Under Postgres the snapshot's memories an erasure removed from the target are left
    out and counted; on the ClickHouse authority every memory is restored, with no read.
    An erasure that lands before the commit refuses it as a precondition."""

    from server.core.errors import PreconditionFailedError
    from server.memory.app import snapshot_rows

    async def _erased(org: str, ns: str, ids: list[str]) -> set[str]:
        assert pg.enabled()
        return {"erased"}

    async def _commit(*_: Any, **__: Any) -> int:
        raise pg_memory.MemoryErased()

    monkeypatch.setattr(pg_memory, "erased_ids", _erased)
    monkeypatch.setattr(snapshot_rows.store, "insert_memory_versions", _commit)
    kept, erased = SimpleNamespace(memory_id="kept"), SimpleNamespace(memory_id="erased")

    monkeypatch.setattr(pg, "enabled", lambda: False)
    assert await snapshot_rows.without_erased("o", "n", [kept, erased]) == ([kept, erased], 0)
    monkeypatch.setattr(pg, "enabled", lambda: True)
    assert await snapshot_rows.without_erased("o", "n", [kept, erased]) == ([kept], 1)
    with pytest.raises(PreconditionFailedError, match="restore it again"):
        await snapshot_rows.insert_version_rows([{}], ch=None)


@pytest.mark.parametrize("confidence", [float("nan"), float("inf"), 1e39])
def test_a_non_finite_or_out_of_range_float32_is_refused(confidence: float) -> None:
    """The jsonb row cannot hold NaN or Infinity, nor a Float32 column a value past its
    range: a write carrying one is a 422, not a failed commit."""
    from server.core.errors import ValidationError

    with pytest.raises(ValidationError, match="confidence"):
        pg_memory.encode_row({"confidence": confidence})


@pytest.mark.usefixtures("no_blacklisted_values")
async def test_a_restore_commits_in_batches_and_leaves_a_pending_rest_to_the_worker(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A large restore commits batch by batch, each within a commit's lease. Once one's
    publication is pending, the rest are only committed, without waiting on ClickHouse
    again, and the restore completes: the delivery worker publishes them."""
    from server.memory.app import blacklist_guard, snapshot_rows
    from server.settings import settings

    calls: list[tuple[int, bool]] = []
    checked_policy = {("", "*"): 1, ("o", "*"): 4}

    async def checked(rows: Any) -> dict[tuple[str, str], int]:
        return checked_policy

    monkeypatch.setattr(blacklist_guard, "enforce_rows", checked)

    async def _insert(rows: Any, *, ch: Any, publish_now: bool = True, policy: Any) -> int:
        assert policy == checked_policy, "every batch keeps the policy checked for the payload"
        calls.append((len(rows), publish_now))
        if len(calls) == 2:
            raise pg_lease.PublicationPending()
        return len(rows)

    monkeypatch.setattr(pg, "enabled", lambda: True)
    monkeypatch.setattr(settings, "pg_restore_batch_rows", 2)
    monkeypatch.setattr(snapshot_rows.store, "insert_memory_versions", _insert)
    assert await snapshot_rows.insert_version_rows([{}] * 7, ch=None) is True
    assert calls == [(2, True), (2, True), (2, False), (1, False)]


@pytest.mark.usefixtures("no_blacklisted_values")
async def test_an_erasure_between_batches_refuses_the_batch_it_meets(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The batches before it stay committed; the restore answers the precondition and
    tries no later batch."""
    from server.core.errors import PreconditionFailedError
    from server.memory.app import snapshot_rows
    from server.settings import settings

    tried: list[int] = []

    async def _commit(rows: Any, **_: Any) -> int:
        tried.append(len(rows))
        if len(tried) == 2:
            raise pg_memory.MemoryErased()
        return len(rows)

    monkeypatch.setattr(pg, "enabled", lambda: True)
    monkeypatch.setattr(settings, "pg_restore_batch_rows", 2)
    monkeypatch.setattr(snapshot_rows.store, "insert_memory_versions", _commit)
    with pytest.raises(PreconditionFailedError):
        await snapshot_rows.insert_version_rows([{}] * 6, ch=None)
    assert tried == [2, 2]


async def test_a_decision_record_is_judged_by_the_writers_the_authority_holds(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """ClickHouse may not hold a committed tombstone yet: under Postgres the record's
    writer is live only if the authority holds its decision head."""
    from server.memory.store import records

    class _CH:
        def __init__(self) -> None:
            self.sent: list[tuple[str, dict[str, Any], dict[str, Any]]] = []

        async def execute(self, sql: str, params: Any = None, settings: Any = None) -> None:
            self.sent.append((sql, params, settings))

    async def _writers(
        org: str, ns: str, keys: list[str], *, durable: bool = False
    ) -> list[tuple[str, str, str, str]]:
        assert durable  # a retirement acts on a writer's absence
        return [("k", "a", "-", "-")]

    from server.core import rmt_carry
    from server.settings import settings

    monkeypatch.setattr(pg, "enabled", lambda: True)
    monkeypatch.setattr(settings, "ch_timeout_write_s", 0)
    monkeypatch.setattr(pg_memory, "live_decision_writers", _writers)

    async def _deadline(ch: Any) -> float:
        return 1_700_000_000.0

    monkeypatch.setattr(rmt_carry, "measured_send_deadline", _deadline)
    ch = _CH()
    await records.tombstone_decision_records("o", "n", ["k"], version=7, ch=ch)
    ((sql, params, limits),) = ch.sent
    assert "FROM loom.memory FINAL" not in sql
    assert params["live"] == [("k", "a", "-", "-")]
    assert params["start_by"] == 1_700_000_000_000  # starts by the server's send deadline
    # Bounded with no write timeout too, as long as an erasure waits for it.
    assert limits == {"max_execution_time": 60}
    assert pg.insert_bound_s() == 15 + 60 + 5


async def test_an_audit_insert_is_sent_under_its_claim() -> None:
    """An outbox claimer's audit insert starts on the server within the transit allowance
    of its claim's `start_by`, as an insert under a lease does, so it cannot land after
    the claim ran out and the next claimer inserted the row again."""
    from server.core import rmt_carry
    from server.memory.store import pg_publish

    sent_under: list[float | None] = []

    class _CH:
        async def insert(self, table: str, rows: Any, settings: Any = None) -> None:
            sent_under.append(rmt_carry._lease_end.get())

    start_by = time.monotonic() + 30
    row = {"row_hash": "h", "ts": datetime.now(UTC)}
    await pg_publish.insert_audit_rows([row], ch=_CH(), retried=False)
    await pg_publish.insert_audit_rows([row], ch=_CH(), retried=False, start_by=start_by)
    assert sent_under == [None, start_by]


async def test_a_writers_record_is_live_only_by_the_heads_the_authority_holds(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A decision row ClickHouse still holds but the authority deleted leaves its record
    to the extractor, and one the authority holds but ClickHouse lacks keeps it."""
    from server.memory.store import records

    writers: list[tuple[str, str, str, str]] = []

    class _CH:
        def __init__(self) -> None:
            self.sent: list[tuple[str, dict[str, Any]]] = []

        async def query_one(self, sql: str, params: Any = None) -> dict[str, Any]:
            self.sent.append((sql, params))
            return {
                "identity_agent": "a",
                "user_id": "-",
                "session_id": "-",
                "record_json": "{}",
                "created_at": None,
            }

    async def _writers(org: str, ns: str, keys: list[str]) -> list[tuple[str, str, str, str]]:
        return writers

    monkeypatch.setattr(pg, "enabled", lambda: True)
    monkeypatch.setattr(pg_memory, "live_decision_writers", _writers)
    ch = _CH()
    assert await records.live_writer_record("o", "n", "k", ch=ch) is None
    assert ch.sent == []
    writers.append(("k", "a", "-", "-"))
    found = await records.live_writer_record("o", "n", "k", ch=ch)
    assert found is not None and found.agent == "a"
    ((sql, params),) = ch.sent
    assert "FROM loom.memory FINAL" not in sql
    assert params["live"] == writers


async def test_a_snapshot_under_postgres_reads_the_authoritys_heads(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A delete ClickHouse has not published, or never will (a parked delivery), is not
    snapshotted: the heads come from the authority, every page, oldest first."""
    from server.memory.app import snapshot_rows

    pages = [
        [
            {"created_at": datetime(2026, 1, 2), "k": 2},
            {"created_at": datetime(2026, 1, 1), "k": 1},
        ],
        [{"created_at": datetime(2026, 1, 3), "k": 3}],
        [],
    ]
    asked: list[Any] = []

    async def _page(org: str, ns: str, *, after: Any = None) -> list[dict[str, Any]]:
        asked.append(after)
        return pages[len(asked) - 1]

    monkeypatch.setattr(pg, "enabled", lambda: True)
    monkeypatch.setattr(pg_memory, "live_heads_in", _page)
    monkeypatch.setattr(snapshot_rows, "identity_key", lambda row: row["k"])
    rows = await snapshot_rows.read_namespace(None, org="o", namespace="n")
    assert [r["k"] for r in rows] == [1, 2, 3]
    assert asked == [None, 1, 3]


async def test_an_inventory_behind_its_projection_answers_it(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from server.identity.api.models_inventory import NamespaceInventoryInput
    from server.identity.app import namespace_inventory
    from server.memory.app.pg_admission import ProjectionBehindError

    async def _behind(*_: Any, **__: Any) -> bool:
        raise ProjectionBehindError("behind")

    monkeypatch.setattr(namespace_inventory.pg_validation, "admit", _behind)
    with pytest.raises(ProjectionBehindError):
        await namespace_inventory.handle_namespace_inventory(
            NamespaceInventoryInput(org="o", namespace="n")
        )


async def test_an_imports_key_heads_come_from_the_authority(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """memory.import decides from the heads: under Postgres, the authority's, so a delete
    ClickHouse has not published reads as deleted."""
    from server.identity.domain.read_scope import WHOLE_NAMESPACE
    from server.memory.store import reads

    async def _heads(*args: Any, **kwargs: Any) -> list[dict[str, Any]]:
        return [{"memory_key": "k", "deleted": True}]

    monkeypatch.setattr(pg, "enabled", lambda: True)
    monkeypatch.setattr(pg_memory, "key_heads_across_sessions", _heads)
    got = await reads.key_heads_across_sessions(
        "o", "n", "a", "-", ["k"], scope=WHOLE_NAMESPACE, ch=object()
    )
    assert got == [{"memory_key": "k", "deleted": True}]


async def test_a_copys_follow_up_left_by_an_ended_lease_answers_none_copied(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A commit whose lease ended before its follow-up ran is published and answered with
    nothing copied; the heal copies what the follow-up would have."""
    from server.memory.store import lifecycle, pg_publish

    order: list[str] = []

    async def _commit(rows: Any, **_: Any) -> Any:
        order.append("commit")
        return SimpleNamespace(rows=rows, deadline=time.monotonic() - 1)

    async def _publish(*_: Any, **__: Any) -> None:
        order.append("publish")

    async def _then() -> int:
        order.append("then")
        return 1

    async def _hand_over(committed: Any, *, returned: bool) -> None:
        order.append(f"hand_over returned={returned}")

    monkeypatch.setattr(pg, "enabled", lambda: True)
    monkeypatch.setattr("server.memory.store.lifecycle.check_memory_rows", lambda rows: None)
    monkeypatch.setattr(pg_publish, "commit", _commit)
    monkeypatch.setattr(pg_publish, "publish", _publish)
    monkeypatch.setattr(pg_publish, "hand_over", _hand_over)
    copy = {"org": "o", "namespace": "n", "agent": "a", "user_id": "-", "session_id": "-"}
    answer = await lifecycle.insert_versions_over_heads(
        [{**copy, "memory_key": "k", "version": 2}],
        [SimpleNamespace(version=1)],
        ch=None,
        then=_then,
    )
    assert answer == 0 and order == ["commit", "hand_over returned=False", "publish"]


@pytest.mark.parametrize("fails", [True, False])
async def test_a_copys_follow_up_runs_under_its_lease_and_cannot_undo_the_commit(
    monkeypatch: pytest.MonkeyPatch, fails: bool
) -> None:
    """The follow-up runs under the commit's lease before the publish clears the delivery
    (a redaction waits it out); one that fails is answered once the commit is published.
    The hand-over says whether it returned: only then may a redaction skip the wait for
    its inserts."""
    from server.core import rmt_carry
    from server.memory.store import lifecycle, pg_publish

    order: list[str] = []

    async def _commit(rows: Any, **_: Any) -> Any:
        order.append("commit")
        return SimpleNamespace(rows=rows, deadline=time.monotonic() + 60)

    async def _publish(*_: Any, **__: Any) -> None:
        order.append("publish")

    async def _then() -> int:
        order.append("leased" if rmt_carry._lease_end.get() is not None else "unleased")
        if fails:
            raise RuntimeError("ClickHouse refused the copy")
        return 1

    async def _hand_over(committed: Any, *, returned: bool) -> None:
        order.append(f"hand_over returned={returned}")

    monkeypatch.setattr(pg, "enabled", lambda: True)
    monkeypatch.setattr("server.memory.store.lifecycle.check_memory_rows", lambda rows: None)
    monkeypatch.setattr(pg_publish, "commit", _commit)
    monkeypatch.setattr(pg_publish, "publish", _publish)
    monkeypatch.setattr(pg_publish, "hand_over", _hand_over)
    copy = {"org": "o", "namespace": "n", "agent": "a", "user_id": "-", "session_id": "-"}
    insert = lifecycle.insert_versions_over_heads(
        [{**copy, "memory_key": "k", "version": 2}],
        [SimpleNamespace(version=1)],
        ch=None,
        then=_then,
    )
    if fails:
        with pytest.raises(RuntimeError, match="refused the copy"):
            await insert
    else:
        assert await insert == 1
    assert order == ["commit", "leased", f"hand_over returned={not fails}", "publish"]


async def test_a_copy_whose_publication_is_pending_is_done(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A copy of a head committed over that head is done: the delivery worker publishes
    it, and the caller is not told to retry a write it must not repeat."""

    from server.memory.store import lifecycle, pg_publish

    committed: list[Any] = []

    async def _commit(rows: Any, **_: Any) -> Any:
        committed.extend(rows)
        return SimpleNamespace(rows=rows)

    async def _publish(*_: Any, **__: Any) -> None:
        raise pg_lease.PublicationPending()

    monkeypatch.setattr(pg, "enabled", lambda: True)
    monkeypatch.setattr("server.memory.store.lifecycle.check_memory_rows", lambda rows: None)
    monkeypatch.setattr(pg_publish, "commit", _commit)
    monkeypatch.setattr(pg_publish, "publish", _publish)
    row = {"org": "o", "namespace": "n", "agent": "a", "user_id": "-", "session_id": "-"}
    copy = {**row, "memory_key": "k", "version": 2}
    head = SimpleNamespace(version=1)
    assert await lifecycle.insert_versions_over_heads([copy], [head], ch=None) == 0
    assert committed == [copy]


async def test_a_by_id_write_under_postgres_is_confirmed_unless_overtaken(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The commit is over each head read and keeps the newer version: a row is confirmed
    and mirrored unless it is older than the head it was read from, published or not;
    ClickHouse, which may not hold them yet, is not asked."""

    from server.memory.store import lifecycle

    mirrored: list[Any] = []
    heard: list[Any] = []
    unconfirmed: list[Any] = []
    read = {"m1": 5, "m2": 9}  # m2's head moved past the version drawn for it

    async def _row(mid: str, **_: Any) -> Any:
        return SimpleNamespace(memory_id=mid, version=read[mid])

    async def _insert(*_: Any, **__: Any) -> None:
        return None

    async def _mirror(rows: Any, **_: Any) -> None:
        mirrored.extend(rows)

    async def _unconfirmed(rows: Any) -> None:
        unconfirmed.extend(rows)

    async def _no_reread(*_: Any, **__: Any) -> Any:
        raise AssertionError("read ClickHouse")

    identity = {"namespace": "n", "agent": "a", "user_id": "-", "session_id": "-"}
    monkeypatch.setattr(pg, "enabled", lambda: True)
    monkeypatch.setattr(lifecycle, "heads_by_ids", heads_from(_row))
    monkeypatch.setattr(
        lifecycle,
        "build_memory_version_row",
        lambda e, **kw: {**identity, "memory_key": e.memory_id, **kw},
    )
    monkeypatch.setattr(lifecycle, "insert_versions_over_heads", _insert)
    monkeypatch.setattr(lifecycle, "mirror_status_to_embeddings", _mirror)
    monkeypatch.setattr(lifecycle, "_head_versions", _no_reread)
    written = await lifecycle.write_versions_by_ids(
        "o",
        ["m1", "m2"],
        lambda e: {"status": "superseded", "version": 7},
        namespace="n",
        ch=object(),
        on_written=heard.extend,
        on_unconfirmed=_unconfirmed,
    )
    assert written == 1
    assert [r["memory_key"] for r in heard] == ["m1"]
    assert unconfirmed == []
    assert [r["memory_key"] for r in mirrored] == ["m1"]


async def test_a_cleared_page_is_announced_before_its_vectors_retire(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """memory.clear under Postgres: a page committed with its publication pending is
    announced, and a failure retiring its vectors then answers that failure."""

    from server.memory.store import lifecycle, pg_publish

    head = {
        "org": "o",
        "namespace": "n",
        "agent": "a",
        "user_id": "-",
        "session_id": "-",
        "memory_key": "k",
        "memory_id": "m1",
        "version": 1,
    }
    announced: list[Any] = []

    async def _page(*_: Any, after: Any = None, **__: Any) -> list[dict[str, Any]]:
        return [] if after else [head]

    async def _commit(rows: Any, **_: Any) -> Any:
        return SimpleNamespace(rows=rows)

    async def _publish(*_: Any, **__: Any) -> None:
        raise pg_lease.PublicationPending()

    async def _announce(rows: Any) -> None:
        announced.extend(rows)

    async def _retire(*_: Any, **__: Any) -> int:
        raise ConnectionError("clickhouse down")

    monkeypatch.setattr(pg_memory, "live_heads_in", _page)
    monkeypatch.setattr(lifecycle, "_hydrate", lambda h: SimpleNamespace(**h))
    monkeypatch.setattr(lifecycle, "build_memory_version_row", lambda h, **kw: {**vars(h), **kw})
    monkeypatch.setattr("server.memory.domain.lock.effective_mode", lambda h: "")
    monkeypatch.setattr(pg_publish, "commit", _commit)
    monkeypatch.setattr(pg_publish, "publish", _publish)
    monkeypatch.setattr(lifecycle, "retire_vectors_for_keys", _retire)
    with pytest.raises(ConnectionError):
        await lifecycle._tombstone_heads(
            "o", "n", None, None, datetime.now(UTC), _announce, ch=None
        )
    assert [r["memory_id"] for r in announced] == ["m1"]


async def test_a_cleared_page_whose_head_moved_is_read_again(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """memory.clear under Postgres: a page whose head changed before the commit is read
    again and tombstoned over the new head."""

    from server.memory.store import lifecycle, pg_publish

    def head(version: int) -> dict[str, Any]:
        return {
            "org": "o",
            "namespace": "n",
            "agent": "a",
            "user_id": "-",
            "session_id": "-",
            "memory_key": "k",
            "memory_id": "m1",
            "version": version,
        }

    reads: list[int] = []
    committed: list[Any] = []

    async def _page(*_: Any, after: Any = None, **__: Any) -> list[dict[str, Any]]:
        if after:
            return []
        reads.append(1)
        return [head(1 if len(reads) == 1 else 5)]

    async def _commit(rows: Any, **_: Any) -> Any:
        if len(reads) == 1:
            raise pg_memory.HeadMoved()
        committed.extend(rows)
        return SimpleNamespace(rows=rows)

    async def _publish(*_: Any, **__: Any) -> None:
        return None

    async def _retire(*_: Any, **__: Any) -> int:
        return 0

    monkeypatch.setattr(pg_memory, "live_heads_in", _page)
    monkeypatch.setattr(lifecycle, "_hydrate", lambda h: SimpleNamespace(**h))
    monkeypatch.setattr(lifecycle, "build_memory_version_row", lambda h, **kw: {**vars(h), **kw})
    monkeypatch.setattr("server.memory.store.rows.next_version", lambda: 2)
    monkeypatch.setattr("server.memory.domain.lock.effective_mode", lambda h: "")
    monkeypatch.setattr(pg_publish, "commit", _commit)
    monkeypatch.setattr(pg_publish, "publish", _publish)
    monkeypatch.setattr(lifecycle, "retire_vectors_for_keys", _retire)
    total, _, locked = await lifecycle._tombstone_heads(
        "o", "n", None, None, datetime.now(UTC), None, ch=None
    )
    assert (total, locked) == (1, 0)
    assert len(reads) == 2
    assert [r["version"] for r in committed] == [7]


async def test_a_list_serves_only_what_the_authority_still_serves(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """memory.list reads ClickHouse: a row deleted, rewritten or redacted in the authority
    but not yet published there is not read back; a row both stores hold redacted is."""
    from server.memory.store import lifecycle

    identity = {"org": "o", "namespace": "n", "agent": "a", "user_id": "-", "session_id": "-"}
    when = datetime.now(UTC)

    def row(key: str, version: int, redacted: Any = None) -> dict[str, Any]:
        return {**identity, "memory_key": key, "version": version, "redacted_at": redacted}

    read = [
        row("live", 1),
        row("deleted", 1),
        row("rewritten", 1),
        row("redacted", 1),
        row("scrubbed", 1, when),
    ]
    heads = {
        ("o", "n", "a", "-", "-", "live"): {"version": 1},
        ("o", "n", "a", "-", "-", "rewritten"): {"version": 2},
        ("o", "n", "a", "-", "-", "redacted"): {"version": 1, "redacted_at": when.isoformat()},
        ("o", "n", "a", "-", "-", "scrubbed"): {"version": 1, "redacted_at": str(when)},
    }

    async def _heads(keys: Any, **_: Any) -> dict[Any, Any]:
        return {k: heads[k] for k in keys if k in heads}

    monkeypatch.setattr(pg_memory, "heads_by_keys", _heads)
    monkeypatch.setattr(pg, "enabled", lambda: False)
    assert await lifecycle.served_rows(read) == read
    monkeypatch.setattr(pg, "enabled", lambda: True)
    served = await lifecycle.served_rows(read)
    assert [r["memory_key"] for r in served] == ["live", "scrubbed"]


async def test_a_recovery_listing_lists_what_the_authority_holds(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A row the authority has since only deleted is listed as it holds it, with
    ClickHouse's preview; one rewritten, relabelled (even before a delete), restored, or
    redacted only in the authority, waits until ClickHouse holds it."""
    from server.memory.store import lifecycle
    from server.memory.store.rows import MemoryRow

    now = datetime.now(UTC).replace(tzinfo=None, microsecond=0)

    def row(key: str, **kw: Any) -> MemoryRow:
        base = {
            "memory_id": f"id-{key}",
            "org": "o",
            "namespace": "n",
            "agent": "a",
            "user_id": "-",
            "session_id": "-",
            "memory_key": key,
            "memory_type": "semantic",
            "value": "a preview",
            "confidence": 1.0,
            "version": 1,
            "pinned": False,
            "created_at": now,
            "updated_at": now,
            "expires_at": now,
            "content_sha256": "s",
            "value_truncated": True,
        }
        return MemoryRow(**{**base, **kw})

    def head(key: str, **kw: Any) -> dict[str, Any]:
        return {**row(key, value="the whole text", value_truncated=False, **kw).model_dump()}

    read = [
        row("gone"),
        row("restored", tombstoned_at=now, status="tombstoned"),
        row("rewritten"),
        row("redacted", tombstoned_at=now, status="tombstoned"),
        row("same"),
        row("superseded"),
        row("retagged", tags=["a"]),
        row("traced", source_trace="decision"),
        row("hidden"),
    ]
    heads = {
        "gone": head("gone", version=2, tombstoned_at=now, status="tombstoned", expires_at=None),
        "restored": head("restored", version=3),
        "rewritten": head("rewritten", version=2, content_sha256="other"),
        "redacted": head("redacted", tombstoned_at=now, status="tombstoned", redacted_at=now),
        "same": head("same"),
        "superseded": head("superseded", version=2, status="superseded"),  # a relabel
        # retagged, then deleted, at the same text: not what a tag filter selected
        "retagged": head("retagged", version=3, tags=["b"], tombstoned_at=now, status="tombstoned"),
        # deleted by memory.delete, which writes its tombstone with an empty trace
        "traced": head("traced", version=2, tombstoned_at=now, source_trace=""),
        # superseded, then deleted by memory.delete, which keeps the status
        "hidden": head("hidden", version=3, tombstoned_at=now, status="superseded"),
    }
    asked: list[bool] = []

    async def _heads(keys: Any, *, include_tombstoned: bool) -> dict[Any, Any]:
        asked.append(include_tombstoned)
        return {k: heads[k[5]] for k in keys if k[5] in heads}

    monkeypatch.setattr(pg, "enabled", lambda: True)
    monkeypatch.setattr(pg_memory, "heads_by_keys", _heads)
    listed = {r.memory_key: r for r in await lifecycle.recovered_rows(read)}
    assert asked == [True]
    assert sorted(listed) == ["gone", "hidden", "same", "traced"]
    gone = listed["gone"]
    assert (gone.version, gone.status, gone.expires_at) == (2, "tombstoned", None)
    assert gone.tombstoned_at is not None and gone.value == "a preview" and gone.value_truncated
    assert gone.value_text == read[0].value_text  # ClickHouse's, not the authority's text
    assert listed["traced"].source_trace == ""  # the delete's own trace
    assert listed["same"] is read[4]
    # Filtered by the trace the row had, the delete (whose trace is the delete's own) is not
    # what the listing selected; filtered by the delete's own trace, it is.
    traced = [r for r in read if r.memory_key == "traced"]
    assert await lifecycle.recovered_rows(traced, source_trace="decision") == []
    assert len(await lifecycle.recovered_rows(traced, source_trace="")) == 1
    # A status the listing hides: not swapped.
    superseded = [r for r in read if r.memory_key == "hidden"]
    assert await lifecycle.recovered_rows(superseded) != []
    assert (
        await lifecycle.recovered_rows(superseded, hidden_statuses=frozenset({"superseded"})) == []
    )


@pytest.mark.parametrize("widen", [False, True])
@pytest.mark.parametrize("status", ["active", "rejected"])
async def test_recovery_listing_never_swaps_in_a_rejected_authority_head(
    monkeypatch: pytest.MonkeyPatch, widen: bool, status: str
) -> None:
    from server.core.datetimes import naive_utc_now
    from server.memory.api.models_crud import MemoryListInput
    from server.memory.app.query import _served_by_authority
    from server.memory.app.served_superseded import served_flags

    now = naive_utc_now()
    projected = _hydrate(
        _row("k", created_at=now, value='"preview"', confidence=1.0, content_sha256="sha")
    )
    head = projected.model_copy(
        update={"version": 3, "status": status, "tombstoned_at": now, "value": "whole text"}
    )

    async def heads(keys: Any, *, include_tombstoned: bool) -> dict[Any, Any]:
        return {identity_key(projected): head.model_dump()}

    monkeypatch.setattr(pg, "enabled", lambda: True)
    monkeypatch.setattr(pg_memory, "heads_by_keys", heads)
    request = MemoryListInput(
        org="o",
        namespace="n",
        agent="a",
        user_id="u",
        session_id="s",
        include_tombstoned=True,
        include_duplicates=widen,
        include_superseded=widen,
        include_proposed=widen,
    )
    rows = await _served_by_authority(request, [projected], served_flags(request))
    assert [(row.memory_key, row.status, row.version, row.value) for row in rows] == (
        [("k", "active", 3, projected.value)] if status == "active" else []
    )


async def test_a_send_deadline_measures_the_server_clock_it_lacks(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A process whose first ClickHouse write is not a carried insert (a delivery worker
    owing only a record retirement) measures the server's clock before its deadline."""
    from server.core import rmt_carry

    class _CH:
        def __init__(self) -> None:
            self.reads = 0

        async def query_one(self, sql: str, params: Any = None) -> dict[str, Any]:
            self.reads += 1
            return {"ms": 1_700_000_000_000}

    monkeypatch.setattr(rmt_carry, "_server_anchor", None)
    monkeypatch.setattr(rmt_carry, "_skew_at", -math.inf)
    ch = _CH()
    deadline = await rmt_carry.measured_send_deadline(ch)
    assert deadline == pytest.approx(1_700_000_000 + 15, abs=1)
    await rmt_carry.measured_send_deadline(ch)
    assert ch.reads == 1  # measured lately: not again
    monkeypatch.setattr(rmt_carry, "_skew_at", time.monotonic() - 61)
    await rmt_carry.measured_send_deadline(ch)
    assert ch.reads == 2  # stale: measured again, as the watcher would


@pytest.mark.asyncio
@pytest.mark.parametrize("authority", ["postgres", "clickhouse"])
async def test_an_update_whose_retirement_fails(
    monkeypatch: pytest.MonkeyPatch, authority: str
) -> None:
    """Under Postgres the commit owes the retirement of the old vectors (`OLD_VECTORS`),
    which the publication lanes run: the write retires nothing itself and answers
    PublicationPending when they have not by its lease's end. Without it the retirement
    is the write's own error, as on any insert."""
    import server.memory.store as memory_repo
    from server.memory.app import update
    from server.memory.store import pg_publish
    from server.settings import settings

    async def _retire(*a: object, **kw: object) -> None:
        raise RuntimeError("retire refused")

    async def _ok(*a: object, **kw: object) -> None:
        if on_inserted := kw.get("on_inserted"):
            on_inserted()
        return None

    async def _commit(rows: Any, *, targets: int, **kw: object) -> Any:
        owed = targets | pg_memory.OLD_VECTORS  # the head it replaced had vectors
        return pg_memory.Committed(
            rows=rows, audits=[], seqs=[("o", "n", 1)], targets=[owed], deadline=0.0
        )

    async def _owing(seqs: Any, owed: int) -> bool:
        assert owed & pg_memory.OLD_VECTORS
        return True  # the lanes have not retired them yet

    monkeypatch.setattr(pg_memory, "owing", _owing)
    monkeypatch.setattr(settings, "storage_authority", authority)
    monkeypatch.setattr(memory_repo, "tombstone_vectors_of", _retire)
    monkeypatch.setattr("server.memory.store.embeddings.retire_vectors_for_keys", _retire)
    monkeypatch.setattr(update, "insert_memory_versions", _ok)
    monkeypatch.setattr(pg_publish, "commit", _commit)
    monkeypatch.setattr(pg_publish, "publish_rows", _ok)
    row = {"version": 3, "memory_key": "k", "org": "o", "namespace": "n", "agent": "a"}
    row |= {"user_id": "-", "session_id": "-"}
    existing = SimpleNamespace(memory_type="semantic", sensitivity="")
    args = (existing, row, [], None, None)
    kw = {"searchable": False, "high": False, "record": _ok, "op": "memory.update"}
    if authority == "postgres":
        pending = await update._land_revision(*args, **kw)
        assert isinstance(pending, pg_lease.PublicationPending)
    else:
        with pytest.raises(RuntimeError, match="retire refused"):
            await update._land_revision(*args, **kw)


@pytest.mark.asyncio
async def test_the_worker_retires_the_old_vectors_a_revision_owes(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A claim owing OLD_VECTORS retires the vectors below its revision under the claim's
    lease, and clears the target once they are."""
    from server.memory.app import pg_delivery
    from server.memory.store import pg_publish

    retired: list[Any] = []
    completed: list[tuple[Any, int]] = []

    async def _none(*_: object, **__: object) -> None:
        return None

    async def _retire(items: Any, *, ch: Any, bare: bool) -> int:
        from server.core import rmt_carry

        assert rmt_carry.sent_under_lease()  # its copies start within the claim's lease
        assert bare  # a redaction's fence may let it land after the purge
        retired.extend(items)
        return len(items)

    async def _complete(seqs: Any, done: int, *, tokens: Any = 1) -> None:
        completed.append((seqs, done))

    monkeypatch.setattr(pg_publish, "publish_rows", _none)
    monkeypatch.setattr(pg_publish, "retire_decision_records", _none)
    monkeypatch.setattr("server.memory.store.embeddings.retire_vectors_for_keys", _retire)
    monkeypatch.setattr(pg_memory, "complete", _complete)
    monkeypatch.setattr("server.core.ch.get_client", lambda: object())
    row = {"org": "o", "namespace": "n", "agent": "a", "user_id": "-", "session_id": "-"}
    claim = replace(
        _claim(4, pg_memory.OLD_VECTORS),
        row={**row, "memory_key": "k4", "version": 9},
        deadline=time.monotonic() + 30,
    )
    await pg_delivery._publish([claim])
    assert retired == [(("o", "n", "a", "-", "-", "k4"), 9)]
    assert ([("o", "n", 4)], pg_memory.OLD_VECTORS) in completed


@pytest.mark.asyncio
async def test_an_expiry_pass_leaves_a_moved_head_for_the_next_one(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """One head that moved since the pass read it refuses the batch: the heads are read
    again and the batch goes once more without it, which the next pass sees."""
    from server.memory.app import expiry
    from server.settings import settings

    monkeypatch.setattr(settings, "storage_authority", "postgres")
    batches: list[list[str]] = []

    async def _over_heads(
        rows: list[dict[str, Any]],
        read: Any,
        *,
        ch: Any,
        exact: bool,
        on_commit: Any,
        landed: Any,
    ) -> None:
        assert exact
        batches.append([r["memory_key"] for r in rows])
        if any(r["memory_key"] == "moved" for r in rows):
            raise pg_memory.AdmissionContendedError("the memory changed while it was read")

    async def _heads(rows: list[Any]) -> list[Any]:
        return [
            r.model_copy(update={"version": r.version + (r.memory_key == "moved")}) for r in rows
        ]

    monkeypatch.setattr("server.memory.store.insert_versions_over_heads", _over_heads)
    monkeypatch.setattr("server.memory.store.authority_heads", _heads)
    res = expiry.ExpiryResult(tombstoned=2, demoted=1)
    rows = [{"memory_key": k} for k in ("a", "moved", "b")]
    reads = [
        _memory_head(
            version=1, org="o", namespace="n", agent="a", user_id="-", session_id="-", memory_key=k
        )
        for k in ("a", "moved", "b")
    ]
    mirrors = [("tombstone", reads[0], 1), ("demote", reads[1], 2), ("tombstone", reads[2], 3)]
    landed, kept = await expiry._over_unmoved_heads(rows, mirrors, res, ch=None)
    assert batches == [["a", "moved", "b"], ["a", "b"]]
    assert [r["memory_key"] for r in landed] == ["a", "b"] and [m[2] for m in kept] == [1, 3]
    assert (res.moved_skipped, res.tombstoned, res.demoted) == (1, 2, 0)


@pytest.mark.asyncio
async def test_an_expiry_batch_refused_again_is_left_whole_for_the_next_pass(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A head redacted in place keeps its version but is no longer the row read, so it is
    left out; a batch refused once more (a head moved after the re-read) is left whole,
    counted for the next pass and not as a failure."""
    from server.memory.app import expiry
    from server.settings import settings

    monkeypatch.setattr(settings, "storage_authority", "postgres")

    async def _always_moved(
        rows: list[dict[str, Any]],
        read: Any,
        *,
        ch: Any,
        exact: bool,
        on_commit: Any,
        landed: Any,
    ) -> None:
        assert exact
        raise pg_memory.AdmissionContendedError("the memory changed while it was read")

    def _row(key: str, *, redacted: bool = False) -> Any:
        return _memory_head(
            org="o",
            namespace="n",
            agent="a",
            user_id="-",
            session_id="-",
            memory_key=key,
            version=1,
            tombstoned_at=None,
            pinned=False,
            lock_mode="",
            lock_until=None,
            status="active",
            redacted_at=datetime(2026, 1, 1) if redacted else None,
        )

    async def _heads(rows: list[Any]) -> list[Any]:
        return [_row(r.memory_key, redacted=r.memory_key == "redacted") for r in rows]

    monkeypatch.setattr("server.memory.store.insert_versions_over_heads", _always_moved)
    monkeypatch.setattr("server.memory.store.authority_heads", _heads)
    res = expiry.ExpiryResult(tombstoned=2)
    reads = [_row("redacted"), _row("b")]
    mirrors = [("tombstone", reads[0], 1), ("tombstone", reads[1], 2)]
    landed, kept = await expiry._over_unmoved_heads(
        [{"memory_key": "redacted"}, {"memory_key": "b"}], mirrors, res, ch=None
    )
    assert (landed, kept) == ([], [])
    assert (res.moved_skipped, res.tombstoned) == (2, 0)


def test_a_send_under_a_lease_starts_by_the_leases_end(monkeypatch: pytest.MonkeyPatch) -> None:
    """However long a send waits after its lease was checked, it starts within the transit
    allowance of the lease's end, which is what an erasure waits out."""
    from server.core import rmt_carry

    monkeypatch.setattr(rmt_carry, "_server_anchor", (1_700_000_000.0, time.monotonic()))
    with rmt_carry.under_lease(time.monotonic() + 60):
        assert rmt_carry.send_deadline() == pytest.approx(1_700_000_015, abs=1)
    with rmt_carry.under_lease(time.monotonic() - 10):
        assert rmt_carry.send_deadline() == pytest.approx(1_700_000_005, abs=1)
    with pytest.raises(pg_lease.PublicationPending), pg_lease.leased(time.monotonic() - 1):
        pass


def test_a_deleted_decision_owes_its_record_retirement() -> None:
    """A deleted decision's delivery owes the retirement of its record as a target of its
    own, apart from the memory row the search barrier waits on."""
    deleted = {"memory_type": "decision", "tombstoned_at": "2026-01-01T00:00:00"}
    assert pg_memory.deleted_decision(deleted)
    assert not pg_memory.deleted_decision({**deleted, "tombstoned_at": None})
    assert not pg_memory.deleted_decision({**deleted, "memory_type": "semantic"})
    assert pg_memory.DECISION_RECORD & pg_memory.SEARCHED == 0


async def test_a_deleted_decisions_record_retires_where_it_is_published(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The records of deleted decisions retire a namespace at a time, below a version
    drawn before the live writers are read and under the lease, each namespace's target
    cleared as it lands; one that fails stays owed while the others go on, and its error
    is returned for the worker to count."""
    from server.memory.store import pg_publish

    events: list[Any] = []
    failing: set[str] = set()

    def _version() -> int:
        events.append("drawn")
        return 42

    async def _live(org: str, ns: str, keys: list[str], *, durable: bool = False) -> list[Any]:
        assert durable
        events.append("live")
        return [(keys[0], "a", "-", "-")]

    async def _records(
        org: str, ns: str, keys: list[str], *, version: int, live: Any, **_: Any
    ) -> None:
        if ns in failing:
            raise ConnectionError("clickhouse down")
        events.append(("retired", ns, keys, version, live))

    async def _complete(seqs: Any, landed: int, **kw: Any) -> None:
        events.append(("cleared", seqs, landed, kw["tokens"]))

    def owe(ns: str, key: str, seq: int) -> Any:
        return pg_publish.OwedRecord({"memory_key": key}, ("o", ns, seq), 9)

    monkeypatch.setattr(pg_publish, "next_version", _version)
    monkeypatch.setattr(pg_memory, "live_decision_writers", _live)
    monkeypatch.setattr(pg_memory, "complete", _complete)
    monkeypatch.setattr(pg_lease, "check_lease", lambda deadline: None)
    monkeypatch.setattr(pg_lease, "check_lease_after_durable_read", lambda deadline: None)
    monkeypatch.setattr(pg_publish, "tombstone_decision_records", _records)
    owing = [owe("a", "k1", 1), owe("a", "k2", 2), owe("b", "k3", 3)]
    assert await pg_publish.retire_decision_records(owing, deadline=0.0, ch=object()) is None
    assert events == [
        "drawn",
        "live",
        ("retired", "a", ["k1", "k2"], 42, [("k1", "a", "-", "-")]),
        ("cleared", [("o", "a", 1), ("o", "a", 2)], pg_memory.DECISION_RECORD, [9, 9]),
        "drawn",
        "live",
        ("retired", "b", ["k3"], 42, [("k3", "a", "-", "-")]),
        ("cleared", [("o", "b", 3)], pg_memory.DECISION_RECORD, [9]),
    ]

    failing.add("a")
    events.clear()
    error = await pg_publish.retire_decision_records(owing, deadline=0.0, ch=object())
    assert isinstance(error, ConnectionError)
    cleared = [e for e in events if isinstance(e, tuple) and e[0] == "cleared"]
    assert cleared == [("cleared", [("o", "b", 3)], pg_memory.DECISION_RECORD, [9])]


async def test_a_cascade_draws_its_version_once_every_row_is_read(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The tombstones' version is drawn after the reads, so a write that landed before a
    read sorts below it."""
    from server.memory.store import lifecycle

    events: list[str] = []

    async def _row(mid: str, **_: Any) -> Any:
        events.append(f"read {mid}")
        return _head(mid, "x")

    def _version() -> int:
        events.append("drawn")
        return 2

    async def _noop(*_: Any, **__: Any) -> None:
        return None

    monkeypatch.setattr(lifecycle, "heads_by_ids", heads_from(_row))
    monkeypatch.setattr(lifecycle, "next_version", _version)
    monkeypatch.setattr(lifecycle, "build_memory_version_row", lambda e, **kw: dict(kw))
    monkeypatch.setattr(lifecycle, "memory_change", lambda e, v: {"version": v})
    monkeypatch.setattr(lifecycle, "insert_versions_over_heads", _noop)
    monkeypatch.setattr(lifecycle, "mirror_status_to_embeddings", _noop)
    done = await lifecycle.tombstone_cascade_by_ids(
        "o", ["m1", "m2"], when=datetime.now(UTC), namespace="n", ch=object()
    )
    assert events == ["read m1", "read m2", "drawn"]
    assert [c["version"] for c in done] == [3, 3]


async def test_a_bulk_read_answers_from_the_authority(monkeypatch: pytest.MonkeyPatch) -> None:
    """memory.bulk_get under Postgres reads the authority's heads, a newer one not yet in
    ClickHouse included, leaving out a 'high' head past its retention window as
    ClickHouse's read does; a strong read, which feeds a write, keeps it."""
    from server.identity.domain.read_scope import WHOLE_NAMESPACE
    from server.memory.store import reads
    from server.memory.store.rows import Identity

    asked: list[bool] = []

    async def _heads(identity: Any, keys: Any, **kw: Any) -> dict[str, Any]:
        asked.append(kw["retained_only"])
        return {}

    monkeypatch.setattr(pg, "enabled", lambda: True)
    monkeypatch.setattr(pg_memory, "heads_for_identity", _heads)
    ident = Identity(org="o", namespace="n", agent="a", user_id="-", session_id="-")
    await reads.get_many_by_keys(ident, ["k"], scope=WHOLE_NAMESPACE, ch=object())
    await reads.get_many_by_keys(ident, ["k"], scope=WHOLE_NAMESPACE, ch=object(), strong=True)
    assert asked == [True, False]


async def test_a_tombstone_goes_above_a_head_from_a_clock_ahead(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A head carrying a version above the one the cascade drew (written on a replica
    whose clock is ahead) is tombstoned just above it, announced, counted and its record
    retired."""
    from server.memory.app import blacklist_sweep

    future = _head("m2", "decided 5555", "decision")
    future.version = 2**62
    heads = {"m1": _head("m1", "card 1234"), "m2": future}
    ch, written, retired = _sweep_heads(monkeypatch, heads, matched=["m1", "m2"])
    monkeypatch.setattr(pg, "enabled", lambda: False)
    result = await blacklist_sweep.sweep_pattern(
        org="o",
        namespace="n",
        pattern_id="p",
        pattern="5",
        pattern_type="substring",
        scope="namespace",
        ch=ch,
    )
    assert written == ["m1", "m2"]
    assert (result.matched, result.tombstoned) == (2, 2)
    assert len(retired) == 1


def _sweep_heads(
    monkeypatch: pytest.MonkeyPatch, heads: dict[str, Any], *, matched: list[str]
) -> tuple[Any, list[str], list[str]]:
    """The real cascade over `heads` (by memory_id), and a ClickHouse matching the ids
    `matched`; with what was tombstoned and which decision keys were retired."""
    from server.memory.app import blacklist_sweep
    from server.memory.store import lifecycle

    written: list[str] = []
    retired: list[str] = []

    async def _row(mid: str, **_: Any) -> Any:
        return heads.get(mid)

    async def _insert(rows: Any, *_: Any, **__: Any) -> None:
        written.extend(r["memory_id"] for r in rows)

    async def _noop(*_: Any, **__: Any) -> Any:
        return None

    async def _records(org: str, ns: str, keys: list[str], **_: Any) -> None:
        retired.extend(keys)

    monkeypatch.setattr(lifecycle, "heads_by_ids", heads_from(_row))
    monkeypatch.setattr(
        lifecycle, "build_memory_version_row", lambda e, **kw: {"memory_id": e.memory_id, **kw}
    )
    monkeypatch.setattr(
        lifecycle,
        "memory_change",
        lambda e, v: {"namespace": e.namespace, "memory_id": e.memory_id},
    )
    monkeypatch.setattr(lifecycle, "insert_versions_over_heads", _insert)
    monkeypatch.setattr(lifecycle, "mirror_status_to_embeddings", _noop)
    monkeypatch.setattr(lifecycle, "tombstone_decision_records", _records)

    async def _caught_up(*_: Any, **__: Any) -> bool:
        return False

    monkeypatch.setattr(blacklist_sweep.webhooks, "announce", _noop)
    monkeypatch.setattr("server.memory.app.drops.record_drop", lambda *a, **k: None)
    monkeypatch.setattr("server.memory.app.search.pg_validation.admit", _caught_up)

    class _CH:
        async def query_all(self, sql: str, params: Any = None) -> list[dict[str, Any]]:
            return [{"memory_id": m, "namespace": "n"} for m in matched]

    return _CH(), written, retired


def _head(mid: str, value: str, memory_type: str = "semantic") -> Any:
    return SimpleNamespace(
        memory_id=mid,
        namespace="n",
        version=1,  # below every version a tombstone draws
        memory_key=f"k-{mid}",
        memory_type=memory_type,
        value_text=json.dumps(value),
    )


async def test_a_sweep_under_postgres_judges_every_head_the_authority_holds(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Each head ClickHouse matched, or whose row it keeps refusing (read a page at a
    time), is judged as the authority holds it, with ClickHouse's RE2 match: one
    rewritten or redacted since is left, and `matched` counts what ClickHouse matched and
    the parked heads that match."""
    from server.memory.app import blacklist_sweep

    heads = {
        "m1": _head("m1", "card 1234"),
        "m2": _head("m2", "rewritten, no number"),
        "m3": _head("m3", "decided, no number", "decision"),
        "m4": _head("m4", "parked card 9876"),
        "m5": _head("m5", "decided 5555", "decision"),
        "m6": _head("m6", "parked, no number"),
        "m7": _head("m7", "parked card 1111"),
        "m8": _head("m8", "parked, none"),
        "m9": _head("m9", "parked card 2222"),
    }
    ch, written, retired = _sweep_heads(monkeypatch, heads, matched=["m1", "m2", "m3", "m5"])

    def park(seq: int, mid: str) -> Any:
        return pg_memory.ParkedHead("n", seq, mid, heads[mid].value_text)

    parked = [park(7, "m4"), park(8, "m6"), park(9, "m7"), park(10, "m8")]
    pages = {None: parked, ("n", 10): [park(11, "m9")]}
    afters: list[Any] = []

    async def _parked(org: str, ns: str, *, after: Any, limit: int) -> list[Any]:
        afters.append(after)
        return pages[after][:limit]

    sequential: list[bool] = []

    @contextlib.contextmanager
    def _sequential() -> Any:
        sequential.append(True)
        yield

    monkeypatch.setattr(pg, "enabled", lambda: True)
    monkeypatch.setattr(pg_memory, "parked_heads", _parked)
    monkeypatch.setattr(blacklist_sweep, "sequential_reads", _sequential)
    result = await blacklist_sweep.sweep_pattern(
        org="o",
        namespace="n",
        pattern_id="p",
        pattern="[[:digit:]]{4}",  # POSIX classes: RE2's, not Python's
        pattern_type="regex",
        scope="namespace",
        limit=4,  # ClickHouse's four matches; the parked heads come in pages of four too
        ch=ch,
    )
    assert sequential == [True]  # nothing was behind, and the match still reads sequentially
    assert afters == [None, ("n", 10)]  # a full page reads the next, a short one ends it
    assert sorted(written) == ["m1", "m4", "m5", "m7", "m9"]
    assert retired == []  # under Postgres the tombstones' publication retires the records
    assert (result.matched, result.tombstoned) == (7, 5)


async def test_a_clickhouse_sweep_tombstones_what_clickhouse_matched(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Without the Postgres authority ClickHouse's match decides, as it always has."""
    from server.memory.app import blacklist_sweep

    heads = {"m1": _head("m1", "rewritten, no number")}
    ch, written, _ = _sweep_heads(monkeypatch, heads, matched=["m1"])
    monkeypatch.setattr(pg, "enabled", lambda: False)
    result = await blacklist_sweep.sweep_pattern(
        org="o",
        namespace="n",
        pattern_id="p",
        pattern="[[:digit:]]{4}",
        pattern_type="regex",
        scope="namespace",
        ch=ch,
    )
    assert written == ["m1"]
    assert result.tombstoned == 1


@pytest.mark.parametrize(("scope", "waited"), [("namespace", ["n"]), ("org", None)])
async def test_a_sweep_waits_for_the_memory_rows_of_its_scope(
    monkeypatch: pytest.MonkeyPatch, scope: str, waited: list[str] | None
) -> None:
    """A namespace pattern waits for its namespace's memory rows, an org pattern for every
    namespace of the org, and reads the parked heads of that scope."""
    from server.memory.app import blacklist_sweep
    from server.memory.app.search import pg_validation

    admitted: list[Any] = []
    parked: list[Any] = []

    async def _admit(org: str, namespaces: list[str] | None, *, owed: int, stamps: bool) -> bool:
        admitted.append((namespaces, owed, stamps))
        return False

    async def _parked(org: str, ns: str | None, *, after: Any, limit: int) -> list[Any]:
        parked.append(ns)
        return []

    class _CH:
        async def query_all(self, *_: Any, **__: Any) -> list[dict[str, Any]]:
            return []

    monkeypatch.setattr(pg, "enabled", lambda: True)
    monkeypatch.setattr(pg_validation, "admit", _admit)
    monkeypatch.setattr(pg_memory, "parked_heads", _parked)
    await blacklist_sweep.sweep_pattern(
        org="o",
        namespace="n",
        pattern_id="p",
        pattern="x",
        pattern_type="substring",
        scope=scope,
        ch=_CH(),
    )
    assert admitted == [(waited, pg_memory.MEMORY_ROW, False)]
    assert parked == [None if waited is None else "n"]


async def test_a_sweep_that_stops_answers_what_it_tombstoned(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    """A failure after a row landed answers the rows that landed, with its code; one
    before any landed is the call's error, and blacklist.add then keeps its pattern."""
    from server.memory.app import blacklist, blacklist_sweep

    real_sweep = blacklist_sweep.sweep_pattern
    heads = {"m1": _head("m1", "card 1234")}
    ch, written, _ = _sweep_heads(monkeypatch, heads, matched=["m1"])

    async def _down(*_: Any, **__: Any) -> list[Any]:
        raise pg.PostgresUnavailableError("down")

    monkeypatch.setattr(pg, "enabled", lambda: True)
    monkeypatch.setattr(pg_memory, "parked_heads", _down)
    sweep = {
        "org": "o",
        "namespace": "n",
        "pattern_id": "p",
        "pattern": "1234",
        "pattern_type": "substring",
        "scope": "namespace",
        "ch": ch,
    }
    result = await blacklist_sweep.sweep_pattern(**sweep)
    assert written == ["m1"]
    assert (result.tombstoned, result.error) == (1, "POSTGRES_UNAVAILABLE: down")

    ch, written, _ = _sweep_heads(monkeypatch, {}, matched=[])
    with pytest.raises(pg.PostgresUnavailableError):
        await blacklist_sweep.sweep_pattern(**{**sweep, "ch": ch})

    # A cascade whose commit answer was lost may have landed: the sweep answers with the
    # error and claims nothing it cannot see.
    import server.memory.store as memory_repo

    announced: list[Any] = []

    async def _lost(*_: Any, **__: Any) -> list[Any]:
        raise pg.PostgresUnavailableError("lost", outcome_unknown=True)

    async def _announce(events: Any) -> None:
        announced.extend(events)

    ch, _, _ = _sweep_heads(monkeypatch, {}, matched=["m1"])
    monkeypatch.setattr(memory_repo, "tombstone_cascade_by_ids", _lost)
    monkeypatch.setattr(blacklist_sweep.webhooks, "announce", _announce)
    result = await blacklist_sweep.sweep_pattern(**{**sweep, "ch": ch})
    assert (result.tombstoned, result.error) == (0, "POSTGRES_UNAVAILABLE: lost")
    assert announced == []

    async def _noop(*_: Any, **__: Any) -> None:
        return None

    async def _sweep(**_: Any) -> Any:
        raise pg_memory.AdmissionContendedError("moved")

    monkeypatch.setattr(blacklist, "_require_scope_authority", lambda *a, **k: None)
    monkeypatch.setattr(blacklist.blacklist_repo, "insert_row", _noop)
    monkeypatch.setattr(blacklist, "_bump_version", _noop)
    monkeypatch.setattr(blacklist, "invalidate_cache", lambda: None)
    monkeypatch.setattr(blacklist_sweep, "sweep_pattern", _sweep)
    out = await blacklist.handle_blacklist_add(
        blacklist.BlacklistAddInput(org="o", namespace="n", pattern="x", reason="r", sweep=True)
    )
    assert out.pattern_id and out.sweep_error == "ADMISSION_CONTENDED: moved"
    # An error with no Loom code is named, its detail left to the server log.
    assert blacklist_sweep.sweep_error_text(RuntimeError("host:9000 refused")) == (
        "SWEEP_FAILED: the sweep did not finish; the server log has the cause"
    )

    # The rows a sweep writes match the pattern: an error quoting one logs its summary.
    async def _quotes_the_row(**_: Any) -> Any:
        raise RuntimeError("Failing row contains (card 1234)")

    monkeypatch.setattr(blacklist_sweep, "sweep_pattern", _quotes_the_row)
    await blacklist.handle_blacklist_add(
        blacklist.BlacklistAddInput(org="o", namespace="n", pattern="x", reason="r", sweep=True)
    )
    assert "sweep not finished" in caplog.text and "card 1234" not in caplog.text

    # Nor does the sweep's own log, after a row landed or when its match query fails.
    from server.memory.store import lifecycle

    monkeypatch.setattr(blacklist_sweep, "sweep_pattern", real_sweep)
    monkeypatch.setattr(memory_repo, "tombstone_cascade_by_ids", lifecycle.tombstone_cascade_by_ids)
    ch, written, _ = _sweep_heads(monkeypatch, {"m1": _head("m1", "card 1234")}, matched=["m1"])

    async def _quotes(*_: Any, **__: Any) -> list[Any]:
        raise RuntimeError("Failing row contains (card 1234)")

    monkeypatch.setattr(pg, "enabled", lambda: True)
    monkeypatch.setattr(pg_memory, "parked_heads", _quotes)
    caplog.clear()
    out = await blacklist_sweep.sweep_pattern(**{**sweep, "ch": ch})
    assert out.tombstoned == 1 and written == ["m1"]
    assert "stopped after" in caplog.text and "card 1234" not in caplog.text

    class _Refuses:
        async def query_all(self, *_: Any, **__: Any) -> list[Any]:
            raise RuntimeError("Code: 427. cannot compile regexp (?=card 1234)")

    caplog.clear()
    out = await real_sweep(**{**sweep, "ch": _Refuses()})
    assert out.error and "match query failed" in caplog.text and "card 1234" not in caplog.text


async def test_a_sweep_behind_its_projection_is_the_callers_to_retry(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """blacklist.sweep answers 503 PROJECTION_BEHIND; blacklist.add, whose pattern is
    stored, answers its id with the error."""
    from server.memory.app import blacklist, blacklist_sweep

    async def _behind(*_: Any, **__: Any) -> Any:
        raise pg_admission.ProjectionBehindError("behind")

    monkeypatch.setattr("server.memory.app.search.pg_validation.admit", _behind)
    with pytest.raises(pg_admission.ProjectionBehindError):
        await blacklist_sweep.sweep_pattern(
            org="o",
            namespace="n",
            pattern_id="p",
            pattern="secret",
            pattern_type="substring",
            scope="namespace",
            ch=object(),
        )

    async def _noop(*_: Any, **__: Any) -> None:
        return None

    monkeypatch.setattr(blacklist, "_require_scope_authority", lambda *a, **k: None)
    monkeypatch.setattr(blacklist.blacklist_repo, "insert_row", _noop)
    monkeypatch.setattr(blacklist, "_bump_version", _noop)
    monkeypatch.setattr(blacklist, "invalidate_cache", lambda: None)
    out = await blacklist.handle_blacklist_add(
        blacklist.BlacklistAddInput(
            org="o", namespace="n", pattern="secret", reason="r", sweep=True
        )
    )
    assert out.pattern_id and out.sweep_error == "PROJECTION_BEHIND: behind"


def test_a_fallback_that_is_no_providers_stays_out_of_health() -> None:
    """A tier left out is on the response, and /v1/health is not marked degraded."""
    from server.observability import degradations, provider_health

    provider_health.reset()
    degradations.begin()
    degradations.partial("memory.search", "anchor_first_unchecked", "down")
    assert degradations.current() == ["memory.search: anchor_first_unchecked (down)"]
    assert "memory.search" not in provider_health.status()["providers"]


async def test_a_tier_whose_check_fails_is_left_out(monkeypatch: pytest.MonkeyPatch) -> None:
    """A tier never fails a search, and never serves rows it could not check."""
    import server.memory.store as memory_repo
    from server.memory.app.search import pg_validation, tiers

    checked: list[int] = []

    async def _broken(org: str, ns: str, rows: list[Any]) -> list[bool]:
        checked.append(len(rows))
        raise RuntimeError("postgres down")

    async def _rows(*_: Any, **__: Any) -> list[Any]:
        return [SimpleNamespace(memory_key="k", memory_type="semantic", value='"v"')]

    from server.observability import degradations

    monkeypatch.setattr(pg_validation, "stale_flags", _broken)
    monkeypatch.setattr(memory_repo, "list_by_namespace", _rows)
    degradations.begin()
    hits = [SimpleNamespace(memory_key="h")]
    got, stale = await tiers._prepend_tier(
        hits, SimpleNamespace(anchor_first=1, org="o", namespace="n"), "anchor_first", {}, work={}
    )
    assert checked and got == hits and stale == 0
    assert degradations.current() == [
        "memory.search: anchor_first_unchecked (RuntimeError)"  # a summary, not the text
    ]


@pytest.mark.asyncio
async def test_a_search_document_is_built_only_while_the_head_serves_it(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A newer head that copies the revision (a pin, a status) serves the document, built
    from that head's row; one deleted, redacted, made 'high' or of other content replaced
    it, and so does a copy whose content has no hash to match. A redacted head serves no
    document, its own revision's either."""
    from server.memory.app import pg_delivery

    ident = {"org": "o", "namespace": "n", "agent": "a", "user_id": "-", "session_id": "-"}
    revision = {**ident, "version": 1, "memory_type": "semantic", "content_sha256": "a" * 64}
    newer = {**revision, "version": 2, "status": "superseded"}
    heads = {
        "same": {**revision, "memory_key": "same"},
        "scrubbed": {**revision, "memory_key": "scrubbed", "redacted_at": "2026-01-01 00:00:00"},
        "copy": {**newer, "memory_key": "copy"},
        "deleted": {**newer, "memory_key": "deleted", "tombstoned_at": "2026-01-01 00:00:00"},
        "redacted": {**newer, "memory_key": "redacted", "redacted_at": "2026-01-01 00:00:00"},
        "high": {**newer, "memory_key": "high", "sensitivity": "high"},
        "other": {**newer, "memory_key": "other", "content_sha256": "b" * 64},
        "unhashed": {**newer, "memory_key": "unhashed", "content_sha256": ""},
    }

    reads: list[bool] = []

    async def _heads(
        keys: list[Any], *, include_tombstoned: bool, durable: bool = False
    ) -> dict[Any, Any]:
        assert include_tombstoned
        reads.append(durable)
        return {identity_key(h): h for h in heads.values()}

    monkeypatch.setattr(pg_memory, "heads_by_keys", _heads)
    claims = [
        replace(_claim(i, pg_memory.SEARCH_DOC), row={**revision, "memory_key": k})
        for i, k in enumerate([*heads, "gone"])
    ]
    claims[-2] = replace(claims[-2], row={**claims[-2].row, "content_sha256": ""})
    served = await pg_delivery._still_heads(claims, time.monotonic() + 60)
    assert [(c.row["memory_key"], c.row["version"]) for c in served] == [("same", 1), ("copy", 2)]
    assert reads == [False, True]  # the copy is another commit: read again durably
    assert served[1].row["status"] == "superseded"  # the head's own row, not the revision's


def test_a_commit_owes_the_retirement_only_over_a_live_embedded_head() -> None:
    embedded = {"memory_type": "semantic", "sensitivity": ""}
    high = {"memory_type": "semantic", "sensitivity": "high"}
    assert pg_memory._replaces_vectors(high, embedded)
    assert not pg_memory._replaces_vectors(high, None)
    assert not pg_memory._replaces_vectors(high, {**embedded, "tombstoned_at": "2026-01-01"})
    assert not pg_memory._replaces_vectors(high, high)
    assert not pg_memory._replaces_vectors(embedded, embedded)


@pytest.mark.asyncio
async def test_a_report_waits_once_for_the_projection_and_reads_sequentially(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A report's reads wait for ClickHouse to publish what the namespace committed, read
    sequentially when it was behind, and a report run inside another's reads (tune's
    audit) waits no second time."""
    from server.core.ch import sequential_reads_active
    from server.memory.app.search import pg_validation

    calls: list[tuple[str, list[str]]] = []

    async def admit(org: str, namespaces: list[str]) -> bool:
        calls.append((org, list(namespaces)))
        return True

    monkeypatch.setattr(pg_validation, "admit", admit)
    async with pg_validation.published_reads("o", ["n"]):
        assert sequential_reads_active()
        async with pg_validation.published_reads("o", ["n"]):
            assert sequential_reads_active()
    assert calls == [("o", ["n"])]
    assert not sequential_reads_active()


@pytest.mark.asyncio
async def test_a_report_whose_caller_found_postgres_down_does_not_wait_again(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """`down`: the caller already found Postgres down and said so; the reads run
    sequentially with no wait and nothing more is reported, nested reads included."""
    from server.core.ch import sequential_reads_active
    from server.memory.app.search import pg_validation

    async def admit(*_: object) -> bool:
        raise AssertionError("no wait against a Postgres found down")

    monkeypatch.setattr(pg_validation, "admit", admit)
    reasons: list[str] = []
    async with pg_validation.published_reads("o", ["n"], reasons.append, down=True):
        assert sequential_reads_active()
        async with pg_validation.published_reads("o", ["n"], reasons.append):
            assert sequential_reads_active()
    assert reasons == []


@pytest.mark.asyncio
@pytest.mark.parametrize("unpublished", ["behind", "down", "busy"])
async def test_a_report_without_a_skip_fails_on_an_unpublished_projection(
    monkeypatch: pytest.MonkeyPatch, unpublished: str
) -> None:
    """Past the wait, with Postgres down or with this process's pool full, a caller with
    nowhere to say so (the inventory) gets the 503; one with a `skip` reads on and is told
    why."""
    from server.core import pg
    from server.core.ch import sequential_reads_active
    from server.memory.app.pg_admission import ProjectionBehindError
    from server.memory.app.search import pg_validation

    error = {
        "behind": ProjectionBehindError(),
        "down": pg.PostgresUnavailableError(),
        "busy": pg.PgPoolBusyError("busy"),
    }[unpublished]

    async def admit(*_: object) -> bool:
        raise error

    monkeypatch.setattr(pg_validation, "admit", admit)
    with pytest.raises(type(error)):
        async with pg_validation.published_reads("o", ["n"]):
            pass
    reasons: list[str] = []
    async with pg_validation.published_reads("o", ["n"], reasons.append):
        assert sequential_reads_active()
    assert [r.split(":")[0] for r in reasons] == [error.code]


async def _report_while_the_authority_is_down(op: str, monkeypatch: pytest.MonkeyPatch) -> Any:
    """The answer of the report `op` for o/ns, read through the stand-ins its own unit
    file reads it through, with the authority on and its barrier read refused."""
    from server.identity.api.models_inventory import NamespaceInventoryInput
    from server.identity.api.models_worklist import NamespaceWorklistInput
    from server.identity.app import (
        namespace_audit,
        namespace_inventory,
        namespace_tune,
        namespace_validate,
        namespace_worklist,
    )
    from server.memory.api.models_curator import CuratorStatusInput
    from server.memory.app import curator_status
    from tests.unit import test_namespace_audit as audit_case
    from tests.unit import test_namespace_tune as tune_case
    from tests.unit import test_namespace_validate as validate_case

    async def down(*_: Any, **__: Any) -> Any:
        raise pg.PostgresUnavailableError("down")

    monkeypatch.setattr(pg, "enabled", lambda: True)
    monkeypatch.setattr(pg_memory, "barrier", down)
    if op == "namespace.audit":
        monkeypatch.setattr(namespace_audit, "get_client", lambda: audit_case._CH({}))
        return await namespace_audit.handle_namespace_audit(audit_case._inp())
    if op == "namespace.validate":
        monkeypatch.setattr(namespace_validate, "get_client", lambda: validate_case._CH({}))
        return await namespace_validate.handle_namespace_validate(validate_case._inp())
    if op == "namespace.tune":
        tune_case.World().install(monkeypatch)
        return await namespace_tune.handle_namespace_tune(tune_case._inp())
    body = {"org": "o", "namespace": "ns"}
    if op == "namespace.inventory":
        return await namespace_inventory.handle_namespace_inventory(NamespaceInventoryInput(**body))
    if op == "namespace.worklist":
        return await namespace_worklist.handle_namespace_worklist(NamespaceWorklistInput(**body))
    return await curator_status.handle_curator_status(CuratorStatusInput(**body))


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("op", "refuses"),
    [
        ("namespace.inventory", True),
        ("namespace.worklist", True),
        ("curator.status", True),
        ("namespace.audit", False),
        ("namespace.validate", False),
        ("namespace.tune", False),
    ],
)
async def test_every_report_op_refuses_or_names_the_projection_when_the_authority_is_unavailable(
    monkeypatch: pytest.MonkeyPatch, op: str, refuses: bool
) -> None:
    """With the authority on and Postgres refusing the barrier's read, a report with
    nowhere to say what it did not read answers that 503, before any read of ClickHouse
    (the three stand in none); a diagnostic report reads on and names `projection` in
    `skipped`, and the audit and the validation then do not report complete coverage."""
    from server.memory.app.search import pg_validation

    if refuses:
        with pytest.raises(pg.PostgresUnavailableError) as raised:
            await _report_while_the_authority_is_down(op, monkeypatch)
        assert raised.value.status_code == 503 and raised.value.code == "POSTGRES_UNAVAILABLE"
        return
    out = await _report_while_the_authority_is_down(op, monkeypatch)
    named = [s for s in out.skipped if s.split(":")[0] == pg_validation.PROJECTION]
    assert len(named) == 1 and pg.PostgresUnavailableError.code in named[0], out.skipped
    if op != "namespace.tune":
        assert pg_validation.PROJECTION in out.coverage.rules_skipped
        assert out.coverage.complete is False


@pytest.mark.asyncio
async def test_a_findings_citation_is_the_head_the_authority_serves(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Under Postgres a report cites a ClickHouse row only while it is its key's live head
    at the version read, in the same redaction state, and hashes the value memory.get serves
    there, whose object keeps a null field the JSON column drops. A row the authority has
    rewritten, deleted or redacted since is not cited."""
    from server.core import pg
    from server.core.hashing import served_content_sha256
    from server.identity.domain.read_scope import WHOLE_NAMESPACE
    from server.memory.store import reads

    def _row(key: str, version: int, *, redacted: bool = False) -> dict[str, Any]:
        return {
            "memory_key": key,
            "id": str(uuid.uuid5(uuid.NAMESPACE_OID, key)),
            "version": version,
            "sensitivity": "",
            "value_len": 10,
            "redacted": redacted,
            "agent": "a",
            "user_id": "-",
            "session_id": "-",
            "memory_type": "semantic",
            "source_class": "tool",
            "updated_at": datetime(2026, 1, 1),
        }

    class _CH:
        async def query_all(self, sql: str, **_: object) -> list[dict[str, Any]]:
            return [_row("k", 3), _row("moved", 4), _row("gone", 1), _row("scrubbed", 2)]

    async def _heads(keys: list[Any], **_: object) -> dict[Any, Any]:
        assert [k[-1] for k in keys] == ["k", "moved", "gone", "scrubbed"]
        return {
            keys[0]: {"version": 3, "value": '{"a": null, "b": 1}', "redacted_at": None},
            keys[1]: {"version": 9, "value": "the newer value", "redacted_at": None},
            keys[3]: {"version": 2, "value": "[redacted]", "redacted_at": datetime(2026, 1, 2)},
        }

    monkeypatch.setattr(pg, "enabled", lambda: True)
    monkeypatch.setattr(pg_memory, "heads_by_keys", _heads)
    cited = await reads.live_revisions(
        "o",
        "n",
        scope=WHOLE_NAMESPACE,
        memory_ids=[],
        identities=[("a", "-", "-", k) for k in ("k", "moved", "gone", "scrubbed")],
        hash_max_bytes=100,
        ch=_CH(),  # type: ignore[arg-type]
    )
    assert [(r["memory_key"], r["version"]) for r in cited] == [("k", 3)]
    assert cited[0]["content_sha256"] == served_content_sha256({"a": None, "b": 1})
    assert "redacted" not in cited[0]


@pytest.mark.asyncio
@pytest.mark.parametrize("admission", [None, pg_memory.Admission()])
async def test_a_commit_owes_the_retirement_from_the_head_it_locks(
    monkeypatch: pytest.MonkeyPatch, admission: Any
) -> None:
    """Whatever the write read, and with or without an admission: a row made 'high' over
    the embedded head the commit locks owes its vectors' retirement."""
    from contextlib import asynccontextmanager

    from server.core import pg

    row = {"org": "o", "namespace": "n", "agent": "a", "user_id": "-", "session_id": "-"}
    row |= {"memory_key": "k", "memory_id": str(uuid.uuid4()), "version": 2}
    head = {**row, "version": 1, "memory_type": "semantic", "sensitivity": ""}

    class _Conn:
        async def execute(self, sql: str, *args: object) -> None:
            return None

        async def fetch(self, sql: str, *args: Any) -> list[dict[str, Any]]:
            if "loom.memory_refusals" in sql:
                return []
            if sql == pg_memory._JUDGE:
                stored = pg_memory.encode_row(head)
                return [{**head, "content_sha256": "", "row": stored, "seq": 5, "generations": [5]}]
            return [{"written": True, "idempotency_held": False, "org": None}]

        async def fetchval(self, sql: str, *args: Any) -> bool:
            return "pg_try_advisory" in sql

    @asynccontextmanager
    async def _transaction():
        yield _Conn()

    monkeypatch.setattr(pg, "transaction", _transaction)
    high = {**row, "memory_type": "semantic", "sensitivity": "high"}
    committed = await pg_memory.commit_versions(
        [high], [{}], writer="human:test", rules={}, admission=admission
    )
    assert committed.targets[0] & pg_memory.OLD_VECTORS
    committed = await pg_memory.commit_versions(
        [{**high, "sensitivity": ""}], [{}], writer="human:test", rules={}
    )
    assert not committed.targets[0] & pg_memory.OLD_VECTORS


class _JudgedConn:
    """A commit's connection: each judgement reads the next of `generations` for every
    namespace and finds no head, each write answers the next of `written`, and a gap read
    finds one revision at its last seq. A judgement that takes no head another holds
    raises `nowait`'s next error, if any. Every statement is kept with its arguments, in
    the order sent."""

    def __init__(
        self,
        generations: Iterable[int],
        written: Iterable[bool],
        nowait: Iterable[Exception | None] = (),
    ) -> None:
        self.generations, self.written = iter(generations), iter(written)
        self.nowait = iter(nowait)
        self.sent: list[tuple[str, tuple[Any, ...]]] = []

    async def execute(self, sql: str, *args: Any) -> None:
        self.sent.append((sql, args))

    async def fetchval(self, sql: str, *args: Any) -> bool:
        self.sent.append((sql, args))
        return "pg_try_advisory" in sql

    async def fetch(self, sql: str, *args: Any) -> list[dict[str, Any]]:
        self.sent.append((sql, args))
        if sql == pg_memory._JUDGE_NOWAIT and (error := next(self.nowait, None)):
            raise error
        if sql in (pg_memory._JUDGE, pg_memory._JUDGE_NOWAIT):
            # One generation for each namespace, the judgement's last parameter.
            return [{"generations": [next(self.generations)] * len(args[-1]), "row": None}]
        if sql == pg_memory._WRITE:
            return [{"written": next(self.written), "idempotency_held": True, "org": None}]
        if sql == pg_memory._GAP:
            return [_gap_row(args[3], f"m{args[3]}")]
        return []

    def writes(self) -> list[pg_memory._WriteArgs]:
        fields = len(pg_memory._WriteArgs._fields)
        return [
            pg_memory._WriteArgs(*a[:fields]) for sql, a in self.sent if sql == pg_memory._WRITE
        ]


async def _commit_on(
    monkeypatch: pytest.MonkeyPatch,
    conn: _JudgedConn,
    namespaces: tuple[str, ...] = ("n",),
    **kwargs: Any,
) -> pg_memory.Committed:
    """Commit one new row of each of (o, `namespaces`) on `conn`."""

    @contextlib.asynccontextmanager
    async def _transaction() -> Any:
        yield conn

    monkeypatch.setattr(pg, "transaction", _transaction)
    rows = []
    for ns in namespaces:
        row = {"org": "o", "namespace": ns, "agent": "a", "user_id": "-", "session_id": "-"}
        rows.append(row | {"memory_key": "k", "memory_id": str(uuid.uuid4()), "version": 1})
    return await pg_memory.commit_versions(
        rows, [{}] * len(rows), writer="human:test", rules={}, **kwargs
    )


@pytest.mark.asyncio
async def test_a_commit_takes_its_namespaces_generation_only_in_its_last_statement(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Every statement of a commit but its last reads the namespace's generation with no
    row lock; the last, its one write statement, locks the generation row and advances it
    beside the heads, the journal, the staged vectors, their deliveries, the idempotency
    key's state and the usage counters, so the COMMIT is the only round trip made holding
    the row, and no statement writes `memory_revisions`. Fails when the generation is
    locked or advanced by a statement of its own."""
    conn = _JudgedConn([5], [True])
    await _commit_on(monkeypatch, conn, idempotency=("o", "h", 1))
    sent = [sql for sql, _ in conn.sent]
    assert sent[-1] == pg_memory._WRITE
    for sql in sent[:-1]:
        assert not re.search(r"(INTO|UPDATE) loom\.scope_generations", sql), sql
        # A judgement locks heads alone (`c`), not the generation it reads.
        assert re.findall(r"FOR \w+( OF \w+)?", sql) in ([], [" OF c"]), sql
    tables = (
        "memory_current|memory_journal|memory_vector_stage|memory_deliveries|idempotency"
        "|org_usage_counts"
    )
    writes = re.compile(rf"(INTO|UPDATE) loom\.({tables})\b")
    assert [sql for sql in sent if writes.search(sql)] == [pg_memory._WRITE]
    assert {m[1] for m in writes.findall(pg_memory._WRITE)} == set(tables.split("|"))
    assert not [sql for sql in sent if "loom.memory_revisions" in sql]
    [args] = conn.writes()
    assert (args.judged, args.seqs) == ([5], [6])


@pytest.mark.asyncio
@pytest.mark.parametrize("follow_ups", [False, True])
async def test_a_commit_writes_its_deliveries_unsent_and_due_soon_and_stages_its_vectors(
    monkeypatch: pytest.MonkeyPatch, follow_ups: bool
) -> None:
    """The write statement inserts each delivery unsent (`UNSENT_TOKEN`) and due
    `DUE_AFTER_S` after the commit; a writer with follow-ups holds it as its first holder
    (`FIRST_TOKEN`) for its request lease. A row's staged vectors are its writer's
    document at its identity and version, as BFloat16 with the document's resolver mark;
    a row with no document stages none."""
    from server.settings import settings

    assert "$41::bigint, now() + make_interval(secs => $28)" in pg_memory._WRITE
    mark = datetime(2026, 1, 2, 3, 4, 5)
    document = {
        "org": "o",
        "namespace": "n",
        "agent": "a",
        "user_id": "-",
        "session_id": "-",
        "memory_key": "k",
        "version": 1,
        "embedding_model": "model-a",
        "embedding": [1.0, -2.5],
        "memory_key_embedding": [0.5, 0.25],
        "conflict_checked_at": mark,
    }
    conn = _JudgedConn([5], [True])
    await _commit_on(monkeypatch, conn, ("n", "m"), documents=[document], follow_ups=follow_ups)
    [args] = conn.writes()
    if follow_ups:
        assert args.delivery_token == pg_memory.FIRST_TOKEN
        assert args.due_s == settings.pg_publish_lease_seconds
    else:
        assert args.delivery_token == pg_memory.UNSENT_TOKEN
        assert args.due_s == pg_memory.DUE_AFTER_S
    assert args.stage_models == ["model-a", None]
    assert args.stage_embeddings == [pg_memory.bfloat16_bytes([1.0, -2.5]), None]
    assert args.stage_key_embeddings == [pg_memory.bfloat16_bytes([0.5, 0.25]), None]
    assert args.stage_marks == [mark.replace(tzinfo=UTC), None]
    assert pg_memory.bfloat16_floats(args.stage_embeddings[0]) == [1.0, -2.5]


def _tries(conn: _JudgedConn) -> list[str]:
    """The judgements, writes and rollbacks `conn` was sent, by name."""
    names = {
        pg_memory._JUDGE: "judge",
        pg_memory._JUDGE_NOWAIT: "judge nowait",
        pg_memory._WRITE: "write",
        pg_memory._RETRY: "rollback",
    }
    return [names[sql] for sql, _ in conn.sent if sql in names]


@pytest.mark.asyncio
async def test_a_commit_whose_generation_moved_after_its_judgement_judges_again(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The commit judged generation 5, the one its admission captured, and another commit
    took 6 before its write, which wrote nothing. The commit, of one namespace, keeps what
    its write locked and judges again in the same transaction, taking its heads without
    waiting, checks the gap through 6 and writes its row as revision 7. Fails when a write
    that missed is taken as done, when the commit lets go of the row it may hold, or when
    it writes again at the generation it judged first."""
    gaps: list[list[str]] = []

    def gap_check(rows: list[dict[str, Any]]) -> bool:
        gaps.append([r["memory_id"] for r in rows])
        return True

    conn = _JudgedConn([5, 6], [False, True])
    admission = pg_memory.Admission(generations={("o", "n"): 5}, gap_check=gap_check)
    committed = await _commit_on(monkeypatch, conn, admission=admission)
    assert [(args.judged, args.seqs) for args in conn.writes()] == [([5], [6]), ([6], [7])]
    assert _tries(conn) == ["judge", "write", "judge nowait", "write"]
    sent = [sql for sql, _ in conn.sent]
    assert sent.index(pg_memory._SAVEPOINT) < sent.index(pg_memory._JUDGE)
    assert gaps == [["m6"]]
    assert committed.seqs == [("o", "n", 7)]


@pytest.mark.asyncio
async def test_a_commit_that_finds_a_head_held_lets_go_of_its_row_before_it_waits(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """After its write missed, the commit judges again holding what it locked, and another
    transaction holds one of its heads (55P03). It rolls back to the savepoint, letting
    go of the generation row, before a judgement that waits for the head, so it never
    waits for a head while holding the row. Fails when the 55P03 is raised, or when the
    commit waits holding the row."""
    import asyncpg

    assert pg_memory._JUDGE_NOWAIT.count("FOR UPDATE OF c NOWAIT") == 1
    held = asyncpg.exceptions.LockNotAvailableError("could not obtain lock on row")
    conn = _JudgedConn([5, 6], [False, True], nowait=[held])
    committed = await _commit_on(monkeypatch, conn)
    assert _tries(conn) == ["judge", "write", "judge nowait", "rollback", "judge", "write"]
    assert committed.seqs == [("o", "n", 7)]


@pytest.mark.asyncio
async def test_a_commit_of_two_namespaces_that_misses_lets_go_before_it_judges_again(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A batch of two namespaces whose write missed may hold one namespace's row and wait
    for the other's in its next write, so it rolls back to the savepoint, letting go of
    what it locked, and judges again waiting for its heads. Fails when it keeps them."""
    conn = _JudgedConn([5, 6], [False, True])
    committed = await _commit_on(monkeypatch, conn, namespaces=("m", "n"))
    assert _tries(conn) == ["judge", "write", "rollback", "judge", "write"]
    assert committed.seqs == [("o", "m", 7), ("o", "n", 7)]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("seq", "guard", "reread"), [(5, False, False), (6, False, True), (6, True, False)]
)
async def test_a_judgement_whose_head_is_newer_than_its_generation_reads_it_again(
    monkeypatch: pytest.MonkeyPatch, seq: int, guard: bool, reread: bool
) -> None:
    """The judgement read generation 5 at its snapshot and locked k's head. A head at seq
    6 was written after that snapshot, by a commit its lock waited for, so the commit
    reads the generation again, under the head's lock, and writes at the newer one; a
    head at seq 5 or below needs no new read. A guard key with no head is not locked, so
    a newer generation could hide a commit that created it: the commit writes at the
    generation judged, which on Postgres misses and judges again. Fails when the commit
    writes at the generation its judgement's snapshot read with every key locked, which then
    always misses, or reads it again with a key it does not hold."""
    row = {"org": "o", "namespace": "n", "agent": "a", "user_id": "-", "session_id": "-"}
    row |= {"memory_key": "k", "memory_id": str(uuid.uuid4()), "version": 1}
    head = {**row, "memory_type": "semantic", "content_sha256": "", "seq": seq}

    class _HeadConn(_JudgedConn):
        async def fetch(self, sql: str, *args: Any) -> list[dict[str, Any]]:
            got = await super().fetch(sql, *args)
            if sql == pg_memory._JUDGE:
                return [{**got[0], **head, "row": pg_memory.encode_row(head)}]
            return got

        async def fetchval(self, sql: str, *args: Any) -> Any:
            if sql == pg_memory._GENERATIONS:
                self.sent.append((sql, args))
                return [6]
            return await super().fetchval(sql, *args)

    conn = _HeadConn([5], [True])
    head_keys = [("o", "n", "a", "-", "-", "guard")] if guard else []
    await _commit_on(monkeypatch, conn, admission=pg_memory.Admission(head_keys=head_keys))
    assert (pg_memory._GENERATIONS in [sql for sql, _ in conn.sent]) is reread
    [args] = conn.writes()
    assert (args.judged, args.seqs) == (([6], [7]) if reread else ([5], [6]))


@pytest.mark.asyncio
async def test_a_commit_whose_write_keeps_missing_answers_contended_past_the_deadline(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Commits keep landing in the namespace between the judgement and the write: past
    LOOM_PG_ADMISSION_DEADLINE_MS the commit answers ADMISSION_CONTENDED, each try having
    judged the newer generation, and nothing written."""
    from server.settings import settings

    monkeypatch.setattr(settings, "pg_admission_deadline_ms", 100)
    conn = _JudgedConn(itertools.count(5), itertools.repeat(False))
    started = time.monotonic()
    with pytest.raises(pg_memory.AdmissionContendedError):
        await _commit_on(monkeypatch, conn)
    assert time.monotonic() - started >= 0.1
    judged = [args.judged for args in conn.writes()]
    assert len(judged) >= 2 and judged == [[5 + i] for i in range(len(judged))]


async def test_an_admission_in_a_namespace_postgres_cannot_store_is_refused() -> None:
    """Refused before Postgres sees it, as a row holding the character is."""
    from server.core.errors import ValidationError

    with pytest.raises(ValidationError):
        await pg_memory.capture("o", "n\x00s")


def test_a_row_left_for_the_next_expiry_pass_keeps_another_users_sample() -> None:
    from server.memory.app import expiry

    def row(user_id: str) -> MemoryRow:
        return MemoryRow.model_construct(
            org="o", namespace="n", agent="a", user_id=user_id, session_id="-", memory_key="k"
        )

    res = expiry.ExpiryResult(tombstoned=2)
    for user_id in ("u1", "u2"):
        res.sampled.append((identity_key(row(user_id)), {"memory_key": "k", "user": user_id}))
    expiry._leave(res, [("tombstone", row("u1"), 1)])
    assert res.sample == [{"memory_key": "k", "user": "u2"}]
    assert (res.tombstoned, res.moved_skipped) == (1, 1)


async def test_a_postgres_that_cannot_answer_the_deployment_check_is_unavailable(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A dropped connection during the check, on the dedicated connection an erasure step
    opens, is the 503 outage it is, not a wrong LOOM_PG_DSN."""
    import asyncpg

    class _Conn:
        async def fetchrow(self, sql: str) -> object:
            raise ConnectionResetError("connection lost")

        async def close(self, **_: Any) -> None:
            return None

        def terminate(self) -> None:
            return None

    async def _connect(*_: object, **__: object) -> _Conn:
        return _Conn()

    monkeypatch.setattr(asyncpg, "connect", _connect)
    monkeypatch.setattr(pg.settings, "pg_dsn", "postgres://u@h/d")
    pg.expect_deployment(("d", 1))
    try:
        with pytest.raises(pg.PostgresUnavailableError):
            async with pg.dedicated():
                pass
    finally:
        pg.expect_deployment(None)


async def test_a_deadlock_in_an_erasure_block_reaches_its_retry(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A dedicated connection maps only its own opening to 503: the deadlock the real
    `_erase_knowledge_once` meets on its connection reaches `_erase_knowledge` as
    itself, which runs again."""
    import asyncpg

    from server.erasure.store import steps_pg

    class _Again(Exception):
        """The second attempt's first statement: it was retried."""

    attempts: list[int] = []

    class _Tx:
        async def __aenter__(self) -> None:
            return None

        async def __aexit__(self, *_: object) -> None:
            return None

    class _Conn:
        async def set_type_codec(self, *_: object, **__: object) -> None:
            return None

        def transaction(self) -> _Tx:
            return _Tx()

        async def execute(self, *_: object) -> str:
            attempts.append(1)
            if len(attempts) == 1:
                raise asyncpg.exceptions.DeadlockDetectedError("deadlock detected")
            raise _Again

        async def close(self, **_: Any) -> None:
            return None

        def terminate(self) -> None:
            return None

    async def _connect(*_: object, **__: object) -> _Conn:
        return _Conn()

    monkeypatch.setattr(asyncpg, "connect", _connect)
    monkeypatch.setattr(pg.settings, "pg_dsn", "postgres://u@h/d")
    with pytest.raises(_Again):
        await steps_pg._erase_knowledge("o", ["n"], None)
    assert len(attempts) == 2


async def test_verify_deployment_runs_the_armed_check_and_nothing_else(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    opened: list[bool] = []

    async def _pool() -> object:
        opened.append(True)
        raise pg.AuthorityMismatch("LOOM_PG_DSN names a database that records no authority")

    monkeypatch.setattr(pg, "_pool_for_loop", _pool)
    await pg.verify_deployment()  # nothing armed: no connection
    assert opened == []
    pg.expect_deployment(("d", 1))
    try:
        with pytest.raises(pg.AuthorityMismatch):
            await pg.verify_deployment()
    finally:
        pg.expect_deployment(None)
    assert opened == [True]


async def test_a_cli_command_configured_for_postgres_with_no_dsn_is_refused(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The one-line refusal, before any statement, not a later RuntimeError."""
    from server.core import pg_profile
    from server.settings import settings

    monkeypatch.setattr(settings, "storage_authority", "postgres")
    monkeypatch.setattr(settings, "pg_dsn", "")
    with pytest.raises(pg.AuthorityMismatch, match="LOOM_PG_DSN"):
        await pg_profile.check_configured(
            _AuthorityCH({"authority": "postgres", "epoch": 1, "deployment_id": "d"})
        )


async def test_an_outage_during_the_deployment_check_is_unavailable(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async def _down() -> object:
        raise ConnectionRefusedError("postgres is down")

    monkeypatch.setattr(pg, "_pool_for_loop", _down)
    pg.expect_deployment(("d", 1))
    try:
        with pytest.raises(pg.PostgresUnavailableError):
            await pg.verify_deployment()
    finally:
        pg.expect_deployment(None)


async def test_a_copy_with_no_sources_asks_nothing() -> None:
    class _Conn:
        async def fetchval(self, *_a: Any) -> bool:
            raise AssertionError("no sources, no query")

    await pg_memory._refuse_moved_sources(_Conn(), [("o", "n")], pg_memory.Admission())
    await pg_memory._refuse_moved_sources(_Conn(), [("o", "n")], None)


async def test_verify_deployment_checks_a_pool_already_open(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    class _Conn:
        async def fetchrow(self, sql: str) -> object:
            return {"epoch": 1, "deployment_id": "other"}

    class _Pool:
        async def acquire(self, **_: object) -> _Conn:
            return _Conn()

        async def release(self, conn: _Conn, **_: object) -> None:
            return None

    async def _open() -> _Pool:
        return _Pool()

    monkeypatch.setattr(pg, "_pool_for_loop", _open)
    pg.expect_deployment(("d", 1))
    try:
        with pytest.raises(pg.AuthorityMismatch):
            await pg.verify_deployment()
    finally:
        pg.expect_deployment(None)


async def test_verify_deployment_checks_a_pool_it_opens_once(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Opening the pool runs the check and disarms it: no second connection is taken."""

    class _Pool:
        def acquire(self) -> Any:
            raise AssertionError("the pool was checked as it opened")

    async def _open() -> _Pool:
        pg.expect_deployment(None)
        return _Pool()

    monkeypatch.setattr(pg, "_pool_for_loop", _open)
    pg.expect_deployment(("d", 1))
    try:
        await pg.verify_deployment()
    finally:
        pg.expect_deployment(None)


@pytest.mark.parametrize("error", [asyncio.CancelledError(), ConnectionResetError("reset")])
@pytest.mark.asyncio
async def test_a_dedicated_connection_that_fails_to_open_is_terminated(
    monkeypatch: pytest.MonkeyPatch, error: BaseException
) -> None:
    """A cancellation while it opens stays a cancellation; an outage there is the 503.
    Either way the connection is terminated, never handed out."""
    import asyncpg

    terminated: list[bool] = []

    class _Conn:
        def terminate(self) -> None:
            terminated.append(True)

    async def _connect(*_a: Any, **_k: Any) -> _Conn:
        return _Conn()

    async def _check(conn: Any) -> None:
        raise error

    monkeypatch.setattr(asyncpg, "connect", _connect)
    monkeypatch.setattr(pg, "_check_deployment", _check)
    monkeypatch.setattr(pg, "_require_dsn", lambda: None)
    expected = (
        type(error) if isinstance(error, asyncio.CancelledError) else pg.PostgresUnavailableError
    )
    with pytest.raises(expected):
        async with pg.dedicated():
            raise AssertionError("never handed out")
    assert terminated == [True]


@pytest.mark.asyncio
async def test_a_dedicated_blocks_own_error_passes_through(monkeypatch: pytest.MonkeyPatch) -> None:
    """A deadlock inside the block reaches its caller's retry as itself, not as a 503."""
    import asyncpg

    closed: list[bool] = []

    class _Conn:
        async def close(self, **kw: Any) -> None:
            closed.append(kw.get("timeout") is not None)

    async def _connect(*_a: Any, **_k: Any) -> _Conn:
        return _Conn()

    async def _nothing(conn: Any) -> None:
        return None

    monkeypatch.setattr(asyncpg, "connect", _connect)
    monkeypatch.setattr(pg, "_check_deployment", _nothing)
    monkeypatch.setattr(pg, "init_connection", _nothing)
    monkeypatch.setattr(pg, "_require_dsn", lambda: None)
    with pytest.raises(asyncpg.exceptions.DeadlockDetectedError):
        async with pg.dedicated():
            raise asyncpg.exceptions.DeadlockDetectedError("deadlock detected")
    assert closed == [True]


async def test_a_dedicated_close_that_fails_keeps_the_blocks_outcome(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    """A close cut off by its bound (a cancel never acknowledged) is logged, not raised."""
    import asyncpg

    class _Conn:
        async def close(self, **_: Any) -> None:
            raise TimeoutError("cancel not acknowledged")

    async def _connect(*_a: Any, **_k: Any) -> _Conn:
        return _Conn()

    async def _nothing(conn: Any) -> None:
        return None

    monkeypatch.setattr(asyncpg, "connect", _connect)
    monkeypatch.setattr(pg, "_check_deployment", _nothing)
    monkeypatch.setattr(pg, "init_connection", _nothing)
    monkeypatch.setattr(pg, "_require_dsn", lambda: None)
    async with pg.dedicated() as conn:
        assert isinstance(conn, _Conn)
    with pytest.raises(asyncpg.exceptions.DeadlockDetectedError):  # what an erasure retries
        async with pg.dedicated():
            raise asyncpg.exceptions.DeadlockDetectedError("deadlock detected")
    assert "not closed cleanly" in caplog.text
    assert "cancel not acknowledged" not in caplog.text  # its summary, not its message


async def test_the_documents_a_delivery_holds_are_read_a_field_at_a_time() -> None:
    from server.core.ch_params import FIELD_BYTES, format_bind_value
    from server.memory.store import pg_publish

    sent: list[list[Any]] = []
    scopes: list[tuple[list[str], list[str]]] = []

    class _CH:
        async def query_all(self, sql: str, params: dict[str, Any]) -> list[Any]:
            sent.append(params["keys"])
            scopes.append((params["orgs"], params["nss"]))
            return []

    keys = [("o", f"n{i % 2}", "a", "-", "-", "k/" + "x" * 300 + f"/{i}", i) for i in range(500)]
    assert await pg_publish.held_document_keys(keys, ch=_CH()) == {}
    assert len(sent) > 1 and [k for part in sent for k in part] == keys
    assert all(len(format_bind_value(part).encode()) <= FIELD_BYTES for part in sent)
    assert all(scope == (["o"], ["n0", "n1"]) for scope in scopes)


def test_a_redacted_row_written_over_an_embedded_head_owes_its_vectors_retirement() -> None:
    """A rollback that brings back a revision the authority holds redacted: the head's
    vectors would otherwise stay live under a row that serves no document."""
    head = {"memory_type": "semantic", "sensitivity": "", "redacted_at": None}
    redacted = {**head, "redacted_at": "2026-01-01T00:00:00"}
    assert pg_memory._replaces_vectors(redacted, head)
    assert not pg_memory._replaces_vectors(head, head)


async def test_a_copy_passes_its_sources_to_the_commit(monkeypatch: pytest.MonkeyPatch) -> None:
    """`insert_versions_over_heads` hands the revisions a copy brings back to the commit,
    which refuses one redacted since (`_refuse_moved_sources`)."""
    from server.memory.store import lifecycle, pg_publish

    asked: list[Any] = []

    async def _commit(rows: Any, *, targets: Any, admission: Any, **_: Any) -> Any:
        asked.append(list(admission.sources))
        raise pg_memory.HeadMoved()

    monkeypatch.setattr(pg, "enabled", lambda: True)
    monkeypatch.setattr(lifecycle, "check_memory_rows", lambda rows: None)
    monkeypatch.setattr(pg_publish, "commit", _commit)
    head = SimpleNamespace(version=1)
    row = {
        "org": "o",
        "namespace": "n",
        "agent": "a",
        "user_id": "-",
        "session_id": "-",
        "memory_key": "k",
        "version": 2,
    }
    with pytest.raises(pg_memory.AdmissionContendedError):
        await lifecycle.insert_versions_over_heads(
            [row],
            [head],
            sources=[("11111111-1111-1111-1111-111111111111", 1)],
        )
    assert asked == [[("11111111-1111-1111-1111-111111111111", 1)]]


@pytest.mark.parametrize(
    ("caller", "actor"),
    [
        ("token", "process:sa:deleter"),
        ("stage", "process:cli:period-digest"),
        ("request", "-"),
        ("job", "process:loom"),
    ],
)
async def test_a_commits_audit_row_names_the_caller_not_the_rows_earlier_writer(
    monkeypatch: pytest.MonkeyPatch, caller: str, actor: str
) -> None:
    """A copy (a delete's tombstone, a pin) carries its earlier writer's `actor`; the
    commit's audit row names who wrote this revision: the token's principal, else the
    pipeline stage, else '-' inside a request and `process:loom` for Loom's own jobs."""
    from server.core.logging_config import request_id_var
    from server.memory.domain.provenance import cli_actor, pipeline_actor
    from server.memory.store import pg_publish
    from tests.unit.principals import acting_as, principal

    audits: list[Any] = []

    async def _commit_versions(rows: Any, audit_rows: Any, **_: Any) -> Any:
        audits.extend(audit_rows)

    monkeypatch.setattr(pg_memory, "commit_versions", _commit_versions)
    row = {"org": "o", "namespace": "n", "memory_key": "k", "memory_id": "m", "version": 2}
    row |= {"actor": "user:earlier", "tombstoned_at": datetime(2026, 1, 1)}
    rid = request_id_var.set("req-1" if caller == "request" else None)
    try:
        with acting_as(principal("writer", subject="sa:deleter") if caller == "token" else None):
            stage = pipeline_actor(cli_actor("period-digest")) if caller == "stage" else None
            with stage or contextlib.nullcontext():
                await pg_publish.commit([row])
    finally:
        request_id_var.reset(rid)
    [audit] = audits
    assert audit["actor"] == actor


async def test_a_commit_in_a_process_never_wired_is_refused(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Rather than an audit row naming the wrong writer: every root calls `wire()`."""
    from server.memory.store import pg_publish

    async def _commit_versions(*_a: Any, **_k: Any) -> Any:
        raise AssertionError("nothing is committed")

    monkeypatch.setattr(pg_memory, "commit_versions", _commit_versions)
    monkeypatch.setattr(pg_publish, "_writer", None)
    with pytest.raises(pg_publish.WriterNotWired):
        await pg_publish.commit([{"org": "o", "namespace": "n"}])


@pytest.mark.parametrize(
    ("margin", "publish_s", "delivery_s", "accepted"),
    [
        (1.0, 5, 30, True),
        (4.9, 5, 30, True),
        (5.0, 5, 30, False),  # as long as the publication lease
        (10.0, 60, 10, False),  # as long as the delivery lease
        (6.0, 5, 30, False),
    ],
)
def test_a_lease_margin_must_be_shorter_than_both_leases(
    margin: float, publish_s: int, delivery_s: int, accepted: bool
) -> None:
    from server.settings.catalog import StorageSettings

    def build() -> StorageSettings:
        return StorageSettings(
            storage_authority="postgres",
            pg_lease_margin_seconds=margin,
            pg_publish_lease_seconds=publish_s,
            pg_delivery_lease_seconds=delivery_s,
        )

    if accepted:
        assert build().pg_lease_margin_seconds == margin
    else:
        with pytest.raises(ValueError, match="LOOM_PG_LEASE_MARGIN_SECONDS"):
            build()


@pytest.mark.parametrize("confirmed", [True, False])
async def test_a_committed_revisions_fence_that_fails_is_recorded_never_raised(
    monkeypatch: pytest.MonkeyPatch, confirmed: bool
) -> None:
    """`memory.set`, `memory.bulk_set` and the revisions all fence a committed row this
    way: the drop names each key without its user id, and says when the commit's outcome
    is unknown."""
    from server.memory.app import high_fence

    dropped: list[tuple[str, str, str, str]] = []

    async def _down(*_a: Any, **_k: Any) -> None:
        raise RuntimeError("clickhouse down")

    monkeypatch.setattr(high_fence, "fence_high", _down)
    monkeypatch.setattr(
        high_fence,
        "record_drop",
        lambda org, _ns, stage, why, *, item: dropped.append((org, stage, why, item)),
    )
    keys = [(("o", "n", "a", "u", "-", "k1"), 3), (("o", "n", "a", "u", "s", "k2"), 4)]
    await high_fence.fence_committed(keys, op="memory.bulk_set", confirmed=confirmed)
    reason = "fence_failed" if confirmed else "fence_failed_outcome_unknown"
    assert dropped == [
        ("o", "memory.bulk_set", reason, "a/-/k1"),
        ("o", "memory.bulk_set", reason, "a/s/k2"),
    ]


def test_the_worker_and_the_cli_wire_the_commits_writer(monkeypatch: pytest.MonkeyPatch) -> None:
    """Each root calls `wire()` before it runs: a commit in a process that never did is
    refused (`WriterNotWired`)."""
    from server import worker_main
    from server.cli import app, dispatch
    from server.memory.app import provenance
    from server.memory.store import pg_publish
    from server.workers import child

    def _ran(coro: Any) -> None:
        coro.close()

    monkeypatch.setattr(child, "die_with_parent", lambda: None)
    monkeypatch.setattr("server.core.logging_config.configure_logging", lambda: None)
    monkeypatch.setattr("server.observability.otel.init_otel", lambda: None)
    monkeypatch.setattr(worker_main.asyncio, "run", _ran)
    monkeypatch.setattr(pg_publish, "_writer", None)
    worker_main.main(["--lease-fd", "3", "--alive-fd", "4"])
    assert pg_publish._writer is provenance.writer_actor

    monkeypatch.setattr(dispatch, "_dispatch", lambda args: 0)
    monkeypatch.setattr(app, "_load_dotenv_like_the_container", lambda: None)
    monkeypatch.setattr(pg_publish, "_writer", None)
    assert app.main(["period-digest", "--org", "o", "--namespace", "n"]) == 0
    assert pg_publish._writer is provenance.writer_actor


def _high_set(memory_key: str = "k") -> Any:
    from server.memory.api.models_crud import MemorySetInput
    from server.memory.app import set_commit

    row = {"org": "o", "namespace": "n", "agent": "a", "user_id": "u", "session_id": "-"}
    row |= {"memory_key": memory_key, "version": 7, "sensitivity": "high"}
    return set_commit._SetWrite(
        input=MemorySetInput(org="o", namespace="n", agent="a", memory_key=memory_key, value="v"),
        version=7,
        retyped_from="",
        existing=None,
        expires_at=None,
        new_sha="sha",
        memory_row=row,
        memory_id="m1",
        had_existing_row=False,
    )


@pytest.mark.parametrize("commit", ["landed", "answer_lost", "refused", "cancelled_publish"])
async def test_a_high_sets_failed_fence_after_its_commit_is_recorded(
    monkeypatch: pytest.MonkeyPatch, commit: str
) -> None:
    """Under Postgres a high memory.set fences whatever may have committed: a failed fence
    is a drop, never the answer; a commit refused before it ran fences nothing."""
    from server.memory.app import high_fence, set_commit
    from server.memory.store import pg_publish
    from server.settings import settings

    fenced: list[Any] = []
    dropped: list[tuple[str, str, str]] = []
    lost = pg.PostgresUnavailableError("lost", outcome_unknown=True)
    refused = pg.PostgresUnavailableError("down", outcome_unknown=False)

    async def _commit(*_a: Any, **_k: Any) -> Any:
        if commit == "answer_lost":
            raise lost
        if commit == "refused":
            raise refused
        return SimpleNamespace()

    async def _nothing(*_a: Any, **_k: Any) -> Any:
        return 7

    async def _publish(*_a: Any, **_k: Any) -> Any:
        if commit == "cancelled_publish":
            raise asyncio.CancelledError()
        return None

    async def _down(items: Any, **_k: Any) -> None:
        fenced.extend(items)
        raise RuntimeError("clickhouse down")

    monkeypatch.setattr(settings, "storage_authority", "postgres")
    monkeypatch.setattr(pg_memory, "settled_head_versions", _no_head)
    monkeypatch.setattr(set_commit, "commit_set_rows", _commit)
    monkeypatch.setattr(pg_publish, "publish", _publish)
    for name in ("_lift_before_insert", "_lift_after_insert", "_announce_set"):
        monkeypatch.setattr(set_commit, name, _nothing)
    monkeypatch.setattr(set_commit, "project_stated_relations", _nothing)
    monkeypatch.setattr(high_fence, "fence_high", _down)
    monkeypatch.setattr(
        high_fence,
        "record_drop",
        lambda _o, _n, stage, why, *, item: dropped.append((stage, why, item)),
    )
    call = set_commit._set_plain_insert(_high_set(), object())
    if commit == "landed":
        assert (await call).version == 7
        assert dropped == [("memory.set", "fence_failed", "a/-/k")]
    elif commit == "cancelled_publish":  # its commit answered: fenced, and known committed
        with pytest.raises(asyncio.CancelledError):
            await call
        assert dropped == [("memory.set", "fence_failed", "a/-/k")]
    else:
        with pytest.raises(pg.PostgresUnavailableError):
            await call
        reason = [("memory.set", "fence_failed_outcome_unknown", "a/-/k")]
        assert dropped == (reason if commit == "answer_lost" else [])
    assert len(fenced) == (0 if commit == "refused" else 1)


async def test_a_high_set_on_clickhouse_is_fenced_after_a_failed_lift(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The row is in: the fence still runs at its version, and the lift's error is the
    answer, as a failed fence would be."""
    from server.memory.app import set_commit
    from server.settings import settings

    fenced: list[Any] = []

    async def _nothing(*_a: Any, **_k: Any) -> Any:
        if on_send := _k.get("on_send"):
            on_send()
        if on_inserted := _k.get("on_inserted"):
            on_inserted()
        return None

    async def _lift_fails(*_a: Any, **_k: Any) -> int:
        raise RuntimeError("lift failed")

    async def _fence(items: Any, **_k: Any) -> None:
        fenced.extend(items)

    monkeypatch.setattr(settings, "storage_authority", "clickhouse")
    monkeypatch.setattr(set_commit, "insert_memory_versions", _nothing)
    monkeypatch.setattr(set_commit, "_lift_before_insert", _nothing)
    monkeypatch.setattr(set_commit, "_lift_after_insert", _lift_fails)
    monkeypatch.setattr(set_commit, "_announce_set", _nothing)
    monkeypatch.setattr("server.observability.audit.emit_strict", _nothing)
    monkeypatch.setattr(set_commit, "fence_high", _fence)
    with pytest.raises(RuntimeError, match="lift failed"):
        await set_commit._set_plain_insert(_high_set(), object())
    assert fenced == [(("o", "n", "a", "u", "-", "k"), 7)]


def _commit_in_flight_cancel() -> asyncio.CancelledError:
    e = asyncio.CancelledError()
    e.commit_in_flight = True  # as `pg.transaction` marks a cancel at its COMMIT
    return e


@pytest.mark.parametrize(
    ("answered", "raised", "dropped_as"),
    [
        (True, None, "fence_failed"),  # committed and published
        (True, asyncio.CancelledError(), "fence_failed"),  # cancelled after the commit answered
        (False, "outcome_unknown", "fence_failed_outcome_unknown"),
        (False, "cancelled_in_commit", "fence_failed_outcome_unknown"),
        (False, "restore_unknown", "fence_failed_outcome_unknown"),  # a restore's re-read
        (False, asyncio.CancelledError(), None),  # cancelled before the commit: rolled back
        (False, "refused", None),
    ],
)
async def test_a_postgres_write_of_high_rows_is_fenced_once_whenever_its_commit_may_have_landed(
    monkeypatch: pytest.MonkeyPatch, answered: bool, raised: Any, dropped_as: str | None
) -> None:
    """`fenced_once_committed` fences once as the block ends, the rows read then (a lifted
    version is the one fenced), when the commit answered or may have landed."""
    from server.core.errors import BackendUnavailableError
    from server.memory.app import high_fence
    from server.settings import settings

    errors = {
        "outcome_unknown": pg.PostgresUnavailableError("lost", outcome_unknown=True),
        "cancelled_in_commit": _commit_in_flight_cancel(),
        "restore_unknown": BackendUnavailableError("may not have landed", outcome_unknown=True),
        "refused": pg.PostgresUnavailableError("down", outcome_unknown=False),
    }
    error = errors.get(raised, raised) if isinstance(raised, str) else raised
    fenced: list[Any] = []
    dropped: list[str] = []

    async def _down(items: Any, **_k: Any) -> None:
        fenced.append(list(items))
        raise RuntimeError("clickhouse down")

    monkeypatch.setattr(settings, "storage_authority", "postgres")
    monkeypatch.setattr(pg_memory, "settled_head_versions", _no_head)
    monkeypatch.setattr(high_fence, "fence_high", _down)
    monkeypatch.setattr(high_fence, "record_drop", lambda _o, _n, _s, why, **_: dropped.append(why))
    rows = [(("o", "n", "a", "u", "-", "k"), 7)]

    async def _write() -> None:
        async with high_fence.fenced_once_committed(lambda: rows, op="memory.set") as answer:
            if answered:
                answer.mark_committed()
            rows[0] = (rows[0][0], 9)  # lifted above a delete that landed meanwhile
            if error is not None:
                raise error

    if error is None:
        await _write()
    else:
        with pytest.raises(type(error)):
            await _write()
    assert dropped == ([dropped_as] if dropped_as else [])
    assert fenced == ([[(("o", "n", "a", "u", "-", "k"), 9)]] if dropped_as else [])


@pytest.mark.parametrize(
    ("held", "fenced", "dropped"),
    [
        ({}, [7], []),  # no head: a first write may still be in flight
        ({("o", "n", "a", "u", "-", "k"): 6}, [], []),  # settled below it: not landed
        ({("o", "n", "a", "u", "-", "k"): 7}, [7], []),
        ({("o", "n", "a", "u", "-", "k"): 8}, [], []),  # a later write owns the key
        (pg.PostgresUnavailableError("lock wait"), [7], ["fenced_outcome_unknown"]),
    ],
)
async def test_a_lost_commit_is_fenced_by_its_settled_head(
    monkeypatch: pytest.MonkeyPatch, held: Any, fenced: list[int], dropped: list[str]
) -> None:
    from server.memory.app import high_fence
    from server.settings import settings

    seen: list[int] = []
    drops: list[str] = []

    async def _heads(keys: Any) -> dict[Any, int]:
        if isinstance(held, Exception):
            raise held
        return dict(held)

    async def _fence(items: Any, **_k: Any) -> None:
        seen.extend(v for _key, v in items)

    monkeypatch.setattr(settings, "storage_authority", "postgres")
    monkeypatch.setattr(pg_memory, "settled_head_versions", _heads)
    monkeypatch.setattr(high_fence, "fence_high", _fence)
    monkeypatch.setattr(high_fence, "record_drop", lambda _o, _n, _s, why, **_: drops.append(why))
    with pytest.raises(pg.PostgresUnavailableError):
        async with high_fence.fenced_once_committed(
            lambda: [(("o", "n", "a", "u", "-", "k"), 7)], op="memory.set"
        ):
            raise pg.PostgresUnavailableError("lost", outcome_unknown=True)
    assert (seen, drops) == (fenced, dropped)


async def test_a_lost_commit_whose_heads_and_fence_both_fail_is_recorded_once(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from server.memory.app import high_fence
    from server.settings import settings

    drops: list[str] = []

    async def _unread(keys: Any) -> dict[Any, int]:
        raise pg.PostgresUnavailableError("lock wait")

    async def _down(*_a: Any, **_k: Any) -> None:
        raise RuntimeError("clickhouse down")

    monkeypatch.setattr(settings, "storage_authority", "postgres")
    monkeypatch.setattr(pg_memory, "settled_head_versions", _unread)
    monkeypatch.setattr(high_fence, "fence_high", _down)
    monkeypatch.setattr(high_fence, "record_drop", lambda _o, _n, _s, why, **_: drops.append(why))
    with pytest.raises(pg.PostgresUnavailableError):
        async with high_fence.fenced_once_committed(
            lambda: [(("o", "n", "a", "u", "-", "k"), 7)], op="memory.set"
        ):
            raise pg.PostgresUnavailableError("lost", outcome_unknown=True)
    assert drops == ["fence_failed_outcome_unknown"]


async def test_a_cancel_during_the_release_after_commit_reaches_the_fence(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The chain end to end: `pg.transaction` marks the cancel, the fence reads it."""
    from server.memory.app import high_fence
    from server.settings import settings

    seen: list[bool] = []

    async def _fence(items: Any, *, confirmed: bool = True, **_k: Any) -> None:
        seen.append(confirmed)

    monkeypatch.setattr(settings, "storage_authority", "postgres")
    monkeypatch.setattr(pg_memory, "settled_head_versions", _no_head)
    monkeypatch.setattr(high_fence, "fence_committed", _fence)
    _pg_pool(monkeypatch, _PgConn(), release=asyncio.CancelledError())
    with pytest.raises(asyncio.CancelledError):
        async with high_fence.fenced_once_committed(
            lambda: [(("o", "n", "a", "u", "-", "k"), 7)], op="memory.set"
        ):
            async with pg.transaction():
                pass
    assert seen == [False]


async def test_the_settled_read_locks_the_heads_in_order_and_never_commits(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Its row locks give it a transaction id: a COMMIT would wait on the synchronous
    standby as a write's does, so it is rolled back."""
    sent: list[str] = []

    class _Conn(_PgConn):
        async def execute(self, sql: object, *a: object) -> str:
            sent.append(str(sql))
            return "SET"

        async def fetch(self, sql: object, *a: object) -> list[Any]:
            sent.append(str(sql))
            head = {"org": "o", "namespace": "n", "agent": "a", "user_id": "u"}
            return [head | {"session_id": "-", "memory_key": "k", "version": 7}]

    conn = _Conn(commit=AssertionError("the settled read commits nothing"))
    _pg_pool(monkeypatch, conn)
    key = ("o", "n", "a", "u", "-", "k")
    assert await pg_memory.settled_head_versions([key]) == {key: 7}
    [read] = [q for q in sent if "FOR SHARE OF c" in q]
    assert "ORDER BY c.org" in read and any("lock_timeout" in q for q in sent)
    assert conn.rolled_back


@pytest.mark.parametrize(
    ("head", "landed"),
    [
        (7, True),
        (6, False),  # settled below it: heads only move up
        (8, None),  # a later write may sit over a restore that landed
        (None, None),
        (pg.PostgresUnavailableError("lock wait"), None),
    ],
)
async def test_a_postgres_restore_reads_its_lost_commit_back_settled(
    monkeypatch: pytest.MonkeyPatch, head: Any, landed: bool | None
) -> None:
    from server.memory.app import restore

    async def _heads(keys: Any) -> dict[Any, int]:
        if isinstance(head, Exception):
            raise head
        return {} if head is None else dict.fromkeys(keys, head)

    monkeypatch.setattr(pg, "enabled", lambda: True)
    monkeypatch.setattr(pg_memory, "settled_head_versions", _heads)
    assert await restore._restore_landed(None, _row("k", version=7)) is landed


@pytest.mark.parametrize(
    ("found", "landed"),
    [(7, True), (6, None), (None, None), (RuntimeError("down"), None)],
)
async def test_a_clickhouse_restore_never_settles_that_it_did_not_land(
    monkeypatch: pytest.MonkeyPatch, found: Any, landed: bool | None
) -> None:
    from server.memory.app import restore

    async def _read(_input: Any) -> Any:
        if isinstance(found, Exception):
            raise found
        return None if found is None else SimpleNamespace(version=found)

    monkeypatch.setattr(pg, "enabled", lambda: False)
    monkeypatch.setattr(restore, "_read_restorable", _read)
    assert await restore._restore_landed(None, _row("k", version=7)) is landed


@pytest.mark.usefixtures("no_blacklisted_values")
async def test_a_clickhouse_restore_whose_reread_misses_answers_outcome_unknown(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import server.memory.store as memory_repo
    from server.memory.app import restore

    async def _insert(*_a: Any, **_k: Any) -> None:
        raise BackendTimeoutError("slow insert")

    async def _missing(_input: Any) -> None:
        return None

    async def _mirror() -> None:
        return None

    monkeypatch.setattr(pg, "enabled", lambda: False)
    monkeypatch.setattr(memory_repo, "insert_versions_over_heads", _insert)
    monkeypatch.setattr(restore, "_read_restorable", _missing)
    with pytest.raises(BackendUnavailableError) as raised:
        await restore._insert_restore(
            None,
            _row("k", version=7),
            None,
            ch=None,
            what="the restore",
            mirror=_mirror,
        )
    assert raised.value.extra["outcome_unknown"] is True


@pytest.mark.usefixtures("no_blacklisted_values")
async def test_a_restore_cancelled_while_it_reads_a_lost_commit_back_is_fenced(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import server.memory.store as memory_repo
    from server.memory.app import high_fence, restore

    seen: list[bool] = []
    reading = asyncio.Event()

    async def _lost(*_a: Any, **_k: Any) -> None:
        raise pg.PostgresUnavailableError("lost", outcome_unknown=True)

    async def _stuck(_input: Any, _row: Any) -> bool | None:
        reading.set()
        await asyncio.Event().wait()
        return None

    async def _fence(items: Any, *, confirmed: bool = True, **_k: Any) -> bool:
        seen.append(confirmed)
        return True

    async def _mirror() -> None:
        return None

    monkeypatch.setattr(pg, "enabled", lambda: True)
    monkeypatch.setattr(memory_repo, "insert_versions_over_heads", _lost)
    monkeypatch.setattr(restore, "_restore_landed", _stuck)
    monkeypatch.setattr(high_fence, "fence_committed", _fence)
    monkeypatch.setattr(pg_memory, "settled_head_versions", _no_head)
    row = _row("k", version=7, sensitivity="high")

    async def _restore() -> None:
        async with high_fence.fenced_once_committed(
            lambda: [(identity_key(row), 7)], op="memory.restore"
        ) as answer:
            await restore._insert_restore(
                None,
                row,
                None,
                ch=None,
                what="the restore",
                mirror=_mirror,
                on_commit=answer.mark_committed,
            )

    task = asyncio.create_task(_restore())
    await reading.wait()
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert seen == [False]


async def test_the_shutdown_drain_names_the_writes_it_leaves_running() -> None:
    release = asyncio.Event()

    async def _slow() -> None:
        await release.wait()

    async def _quick() -> None:
        return None

    task = asyncio.create_task(shielded.shielded(_slow(), name="memory.set.fence"))
    await shielded.shielded(_quick(), name="quick")
    assert await shielded.drain(timeout_s=0.01) == ["memory.set.fence"]
    release.set()
    await task
    assert await shielded.drain(timeout_s=0.01) == []


async def test_a_fence_runs_to_its_end_when_the_request_is_cancelled_again(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """anyio repeats a cancellation at every await: the fence is shielded from it."""
    from server.memory.app import high_fence
    from server.settings import settings

    fencing, release = asyncio.Event(), asyncio.Event()
    done: list[str] = []

    async def _fence(items: Any, **_k: Any) -> None:
        fencing.set()
        await release.wait()
        done.append("fenced")

    monkeypatch.setattr(settings, "storage_authority", "postgres")
    monkeypatch.setattr(high_fence, "fence_high", _fence)

    async def _write() -> None:
        async with high_fence.fenced_once_committed(
            lambda: [(("o", "n", "a", "u", "-", "k"), 7)], op="memory.set"
        ) as answer:
            answer.mark_committed()
            await asyncio.Event().wait()

    task = asyncio.create_task(_write())
    await asyncio.sleep(0)
    task.cancel()
    await fencing.wait()
    task.cancel()  # the second cancel, during the fence
    with pytest.raises(asyncio.CancelledError):
        await task
    release.set()
    await shielded.drain(timeout_s=1)
    assert done == ["fenced"]


async def test_a_write_on_clickhouse_is_not_fenced_by_the_postgres_context(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from server.memory.app import high_fence
    from server.settings import settings

    async def _never(*_a: Any, **_k: Any) -> None:
        raise AssertionError("each ClickHouse write fences in place")

    monkeypatch.setattr(settings, "storage_authority", "clickhouse")
    monkeypatch.setattr(high_fence, "fence_high", _never)
    async with high_fence.fenced_once_committed(lambda: [(("o",) * 6, 1)], op="x") as answer:
        answer.mark_committed()


@pytest.mark.parametrize(
    ("outcome", "fenced"),
    [
        ("committed", [True]),
        ("outcome_unknown", [False]),
        ("cancelled_in_commit", [False]),
        ("unavailable", []),  # refused before it ran
    ],
)
async def test_a_postgres_bulk_batch_of_high_rows_is_fenced_once_its_commit_may_have_landed(
    monkeypatch: pytest.MonkeyPatch, outcome: str, fenced: list[bool]
) -> None:
    from server.memory.app import bulk_set, high_fence

    seen: list[bool] = []
    key = ("o", "n", "a", "u", "-", "k")
    errors: dict[str, BaseException] = {
        "outcome_unknown": pg.PostgresUnavailableError("lost", outcome_unknown=True),
        "cancelled_in_commit": _commit_in_flight_cancel(),
        "unavailable": pg.PostgresUnavailableError("down"),
    }

    async def _commit(state: Any, retire: Any) -> Any:
        if outcome in errors:
            raise errors[outcome]
        return SimpleNamespace()

    async def _land(*_a: Any) -> None:
        pass

    async def _no_lift(*_a: Any, **_k: Any) -> dict[Any, int]:
        return {}

    async def _fence(items: Any, *, confirmed: bool = True, **_k: Any) -> None:
        seen.append(confirmed)

    monkeypatch.setattr(pg, "enabled", lambda: True)
    monkeypatch.setattr(bulk_set, "lift_before_insert", _no_lift)
    monkeypatch.setattr(bulk_set, "_vectors_to_retire", lambda state: {})
    monkeypatch.setattr(bulk_set, "_high_winners", lambda state: [(key, 7)])
    monkeypatch.setattr(bulk_set, "_commit_batch", _commit)
    monkeypatch.setattr(bulk_set, "_land_batch", _land)
    monkeypatch.setattr(high_fence, "fence_committed", _fence)
    state = SimpleNamespace(
        memory_rows=[{"org": "o", "namespace": "n"}], embedding_rows=[], strict_append=False
    )
    state.results = []
    with contextlib.suppress(pg.PostgresUnavailableError, asyncio.CancelledError):
        await bulk_set._bulk_insert(None, state)
    assert seen == fenced


async def test_a_clickhouse_bulk_batch_is_fenced_after_a_failed_lift(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from server.memory.app import bulk_set

    fenced: list[Any] = []

    async def _inserted(*_a: Any, on_send: Any, on_inserted: Any) -> None:
        on_send()
        on_inserted()
        return None

    async def _lift_fails(*_a: Any, **_k: Any) -> dict[Any, int]:
        raise RuntimeError("lift failed")

    async def _fence(items: Any, **_k: Any) -> None:
        fenced.append(items)

    async def _announce(state: Any) -> None:
        pass

    winners = [(("o", "n", "a", "u", "-", "k"), 7)]
    monkeypatch.setattr(pg, "enabled", lambda: False)
    monkeypatch.setattr(bulk_set, "_insert_batch", _inserted)
    monkeypatch.setattr(bulk_set, "lift_after_insert", _lift_fails)
    monkeypatch.setattr(bulk_set, "_high_winners", lambda state: winners)
    monkeypatch.setattr(bulk_set, "fence_high", _fence)
    monkeypatch.setattr(bulk_set, "_bulk_announce", _announce)
    state = SimpleNamespace(
        memory_rows=[{"org": "o", "namespace": "n"}], strict_append=False, existing_rows={}
    )
    state.embedding_rows = []
    with pytest.raises(RuntimeError, match="lift failed"):
        await bulk_set._land_batch(None, state, None, {})
    assert fenced == [winners]


@pytest.mark.parametrize("authority", ["postgres", "clickhouse"])
async def test_a_bulk_batch_is_announced_and_on_clickhouse_fenced_whatever_failed_before(
    monkeypatch: pytest.MonkeyPatch, authority: str
) -> None:
    from server.memory.app import bulk_set

    fenced: list[Any] = []
    announced: list[str] = []

    async def _down(items: Any, **_k: Any) -> None:
        fenced.append(items)
        raise RuntimeError("clickhouse down")

    async def _announce(state: Any) -> None:
        announced.append("announced")

    monkeypatch.setattr(pg, "enabled", lambda: authority == "postgres")
    monkeypatch.setattr(
        bulk_set, "_high_winners", lambda state: [(("o", "n", "a", "u", "-", "k"), 7)]
    )
    monkeypatch.setattr(bulk_set, "_bulk_announce", _announce)
    monkeypatch.setattr(bulk_set, "fence_high", _down)
    call = bulk_set._fence_and_announce(object(), ch=None)
    if authority == "clickhouse":
        with pytest.raises(RuntimeError, match="clickhouse down"):
            await call
    else:
        await call
    assert announced == ["announced"]
    assert len(fenced) == (1 if authority == "clickhouse" else 0)


@pytest.mark.parametrize("spent", [1, 2])
async def test_the_worker_stops_its_stubs_past_the_pass_deadline(monkeypatch, spent) -> None:
    """Claims past their attempts each publish a stub; once the lane's time for the pass
    is up after one, it starts neither the next stub nor the pass's sends, as it does
    between claims it publishes one by one."""
    import time

    from server.memory.app import pg_delivery
    from server.memory.store.pg_memory import Claimed

    stubbed: list[int] = []
    renewed: list[Any] = []

    async def _last_attempt(c, error, run):
        stubbed.append(c.seq)
        await run.renew([c])  # as the stub's send does
        run.stop_at = time.monotonic() - 1  # the pass's time runs out during this stub

    async def _renew(claims):
        renewed.extend(claims)
        return claims

    def _claim(seq: int, attempts: int) -> Claimed:
        return Claimed(
            org="o",
            namespace="n",
            seq=seq,
            targets=pg_memory.SEARCH_DOC,
            lease_token=1,
            attempts=attempts,
            row={},
            audit={},
            deadline=0.0,
        )

    released: list[int] = []
    held_back: list[tuple[int, bool]] = []

    async def _release(claims):
        released.extend(c.seq for c in claims)

    async def _hold_back(claims, *, started=False):
        held_back.extend((c.seq, started) for c in claims)

    monkeypatch.setattr(pg_delivery, "_last_attempt", _last_attempt)
    monkeypatch.setattr(pg_delivery.pg_memory, "renew", _renew)
    monkeypatch.setattr(pg_delivery.pg_memory, "release", _release)
    monkeypatch.setattr(pg_delivery.pg_memory, "hold_back", _hold_back)
    monkeypatch.setattr(pg_delivery.settings, "pg_delivery_max_attempts", 1)
    claims = [*(_claim(seq, 1) for seq in range(1, spent + 1)), _claim(9, 0)]
    assert await pg_delivery.publish_claims(claims, refused=[], worker=True) == (0, 0)
    assert stubbed == [1] and [c.seq for c in renewed] == [1] and released == []
    # The stub's claim is held back only if its publish has no outcome recorded.
    assert held_back == [(1, True), *((c.seq, False) for c in claims[1:])]


@pytest.mark.parametrize(
    "field",
    ["retention_memory_days", "retention_memory_embeddings_days", "retention_documents_days"],
)
@pytest.mark.asyncio
async def test_the_postgres_profile_refuses_a_ttl_on_a_table_it_holds(monkeypatch, field) -> None:
    from server.core import pg_profile

    monkeypatch.setattr(pg_profile.settings, field, 30)
    with pytest.raises(RuntimeError, match="Unset them"):
        await pg_profile.start()


@pytest.mark.parametrize("both_embedded", [False, True])
async def test_a_bulk_batch_writing_a_key_twice_owes_a_document_only_for_its_embedded_rows(
    monkeypatch: pytest.MonkeyPatch, both_embedded: bool
) -> None:
    """A row owes ClickHouse a search document only when the batch built one at its
    version, since the publication clears the target for that version alone: an earlier
    revision of a key written twice and not embedded owing one would hold the namespace's
    searches at their barrier until its lease ran out. Both embedded, both owe one."""
    from server.memory.app import bulk_set
    from server.memory.store import pg_publish

    seen: list[list[int]] = []

    async def _commit(rows: Any, *, targets: list[int], **_k: Any) -> Any:
        seen.append(targets)
        return SimpleNamespace()

    async def _no_reach(_state: Any) -> list[Any]:
        return []

    monkeypatch.setattr(pg_publish, "commit", _commit)
    monkeypatch.setattr(bulk_set, "_reach_of", _no_reach)
    key = {
        "org": "o",
        "namespace": "n",
        "agent": "a",
        "user_id": "-",
        "session_id": "-",
        "pinned": 0,
        "content_sha256": "a",
    }
    first, last = key | {"memory_key": "k", "version": 1}, key | {"memory_key": "k", "version": 2}
    state = SimpleNamespace(
        strict_append=False,
        memory_rows=[first, last],
        embedding_rows=[
            r | {"embedding": [0.1]} for r in ([first, last] if both_embedded else [last])
        ],
        existing_rows={},
        existing_sha={},
        deleted_heads={},
        generations={},
        retry=SimpleNamespace(start=lambda: None),
    )
    await bulk_set._commit_batch(state, {})
    row = pg_memory.MEMORY_ROW | pg_memory.AUDIT_ROW
    doc = row | pg_memory.SEARCH_DOC
    assert seen == [[doc if both_embedded else row, doc]]


async def test_a_batch_keeps_the_ids_of_every_row_its_verdicts_read(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The verdict phase gathers each check's `read_ids` for the commit's gap rule, not
    only the last one's: a change to a row only the first entry read refuses the commit."""
    from server.memory.app import bulk_set
    from server.memory.app.bulk_rows import _BulkWriteState
    from server.memory.app.search.clock import StageClock
    from server.memory.domain.conflicts import ConflictResult

    async def _verdicts(*_a: Any, **_k: Any) -> dict[int, ConflictResult]:
        return {
            0: ConflictResult(verdict="clear", peers=[], read_ids=frozenset({"p1"})),
            1: ConflictResult(verdict="clear", peers=[], read_ids=frozenset({"p2"})),
        }

    monkeypatch.setattr(bulk_set, "_bulk_conflict_verdicts", _verdicts)
    state = _BulkWriteState()
    await bulk_set._bulk_verdicts(None, state, [], [], StageClock({}))
    assert state.peer_ids == {"p1", "p2"}


async def test_a_bulk_commit_judges_its_gap_against_its_verdicts_peers_and_writer(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The batch's commit hands the gap rule the ids its verdicts read and the writer
    they were judged for, in the transaction's check and in the measured one after it,
    which waits no longer than the batch's deadline: a change to a peer is refused
    there, a delete of another memory clears."""
    from server.memory.app import bulk_set
    from server.memory.store import pg_publish

    peer = _row("peer", user_id="bob")
    gone = _row("gone", user_id="bob", version=2, tombstoned_at=datetime(2026, 1, 1))
    # Near the entry, but another user's and unpinned: no peer of bob's verdicts, while a
    # writer for the whole namespace would count it.
    alices = _row("alice_near", user_id="alice")
    pg_admission.remember(identity_key(alices), 1, [1.0, 0.1])
    judged: list[bool] = []
    asked: list[tuple[set[str], str, float]] = []

    async def _commit(rows: Any, *, admission: Any, **_k: Any) -> Any:
        judged.extend(admission.gap_check([row]) for row in (peer, gone, alices))
        if len(judged) == 3:
            raise pg_memory.AdmissionMoved({("o", "n"): 12})
        return SimpleNamespace()

    async def _gap_is_clear(**kw: Any) -> dict[tuple[str, str], int]:
        asked.append((kw["peer_ids"], kw["user_id"], kw["deadline"]))
        return {("o", "n"): 12}

    async def _reach(_state: Any) -> list[Any]:
        return [pg_admission.BatchEntry("semantic", "mine", [1.0, 0.0], 0.3, EVERYWHERE_KEY)]

    monkeypatch.setattr(pg_publish, "commit", _commit)
    monkeypatch.setattr(pg_admission, "gap_is_clear", _gap_is_clear)
    monkeypatch.setattr(bulk_set, "_reach_of", _reach)
    state = SimpleNamespace(
        strict_append=False,
        memory_rows=[_row("mine", user_id="bob", content_sha256="a")],
        embedding_rows=[],
        existing_rows={},
        existing_sha={},
        deleted_heads={},
        generations={("o", "n"): 10},
        peer_ids={str(peer["memory_id"])},
        retry=SimpleNamespace(start=lambda: 1234.5, passed=lambda: False),
    )
    await bulk_set._commit_batch(state, {})
    assert judged == [False, True, True] * 2
    assert asked == [({str(peer["memory_id"])}, "bob", 1234.5)]


@pytest.mark.asyncio
async def test_a_connection_lost_in_a_transaction_is_503_not_the_drivers_error(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """asyncpg detaches a pooled connection's proxy when its connection is lost: the
    terminate and is_closed calls on it raise InterfaceError, which must not replace the
    outage the block raised."""
    import asyncpg

    from server.core import pg

    class _Detached(_PgConn):
        def terminate(self) -> None:
            raise asyncpg.InterfaceError("connection has been released back to the pool")

        def is_closed(self) -> bool:
            raise asyncpg.InterfaceError("connection has been released back to the pool")

    _pg_pool(monkeypatch, _Detached())
    with pytest.raises(pg.PostgresUnavailableError) as raised:
        async with pg.transaction():
            raise asyncpg.exceptions.ConnectionDoesNotExistError("connection was closed")
    assert raised.value.status_code == 503
    assert isinstance(raised.value.__cause__, asyncpg.exceptions.ConnectionDoesNotExistError)


@pytest.mark.asyncio
@pytest.mark.parametrize("closed", [True, False])
@pytest.mark.parametrize("block", ["transaction", "rolled_back"])
async def test_the_drivers_own_error_on_a_lost_connection_is_503(
    monkeypatch: pytest.MonkeyPatch, closed: bool, block: str
) -> None:
    """The server ended the connection between two statements: which error the next one
    raises depends on when the driver noticed. Its protocol caught mid-switch
    (InternalClientError) is an outage either way; any error once the connection reads
    closed is too."""
    import asyncpg

    from server.core import pg

    class _Ended(_PgConn):
        def is_closed(self) -> bool:
            return closed

    _pg_pool(monkeypatch, _Ended())
    with pytest.raises(pg.PostgresUnavailableError) as raised:
        async with getattr(pg, block)():
            if closed:
                raise asyncpg.InterfaceError("connection is closed")
            raise asyncpg.exceptions.InternalClientError("cannot switch to state 15")
    assert raised.value.status_code == 503


@pytest.mark.asyncio
async def test_a_commit_on_a_lost_connection_is_503_with_its_outcome_unknown(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import asyncpg

    from server.core import pg

    class _Tx:
        async def start(self) -> None:
            return None

        async def commit(self) -> None:
            raise asyncpg.InterfaceError("connection is closed")

        async def rollback(self) -> None:
            return None

    class _Ended(_PgConn):
        def transaction(self) -> _Tx:
            return _Tx()

        def is_closed(self) -> bool:
            return True

    _pg_pool(monkeypatch, _Ended())
    with pytest.raises(pg.PostgresUnavailableError) as raised:
        async with pg.transaction():
            pass
    assert raised.value.status_code == 503
    assert pg.may_have_committed(raised.value)


@pytest.mark.asyncio
async def test_a_durable_read_on_a_demoted_primary_is_the_read_only_outage(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Its logical message cannot take an xid in recovery (XX000), which counts as the
    demoted primary's 25006: the caller gets a 503 and the pool is expired."""
    from server.core import pg

    class _InRecovery(Exception):
        sqlstate = "XX000"

    class _Demoted(_PgConn):
        async def execute(self, *a: object) -> str:
            raise _InRecovery("cannot assign TransactionIds during recovery")

    expired: list[bool] = []
    conn = _Demoted()

    class _Pool:
        async def acquire(self, **_: float) -> _PgConn:
            return conn

        async def release(self, c: _PgConn, **_: float) -> None:
            return None

        async def expire_connections(self) -> None:
            expired.append(True)

    async def _pool() -> _Pool:
        return _Pool()

    monkeypatch.setattr(pg, "_pool_for_loop", _pool)
    with pytest.raises(pg.PostgresUnavailableError):
        async with pg.durable_transaction() as c:
            await c.fetch("SELECT 1")
    assert expired == [True] and conn.terminated
    assert not pg.is_outage(_InRecovery("some other internal error"))


async def test_a_postgres_point_write_reads_the_peers_of_its_user(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from types import SimpleNamespace

    from server.memory.api.models_crud import MemorySetInput
    from server.memory.app import conflicts, set_commit

    reads: list[dict[str, object]] = []

    async def distance(*a: object, **kw: object) -> float:
        return 0.3

    async def peer_rows(**kw: object) -> list[object]:
        reads.append(kw)
        return []

    monkeypatch.setattr(conflicts, "peer_distance", distance)
    monkeypatch.setattr(conflicts, "peer_rows", peer_rows)
    input = MemorySetInput(
        org="o", namespace="n", agent="a", user_id="bob", memory_key="seat", value="aisle"
    )
    w = set_commit._SetWrite(
        input=input, version=1, retyped_from="", existing=None, expires_at=None
    )
    w.embedding = [0.1, 0.2]
    await set_commit._pg_peer_rows(w, SimpleNamespace(policy="auto_reinforce"))
    assert [r["user_id"] for r in reads] == ["bob"]


async def test_absorb_rejoins_a_gap_row_only_for_a_write_it_could_be_a_peer_of(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A commit of Alice's unpinned row inside the reach joins the peers of a write with no
    user, and is no peer of Bob's write, as on the verdict's first round."""
    alices = _row(
        "hers", user_id="alice", value="Prefers aisle seats", run_id="-", valid_at=None, tags=[]
    )
    pg_admission.remember(identity_key(alices), 1, [1.0, 0.0])

    async def gap(*_a: object) -> tuple[int, list[dict[str, object]]]:
        return 7, [alices]

    async def measure(*_a: object, **_k: object) -> list[list[float] | None]:
        return [[1.0, 0.0]]

    monkeypatch.setattr(pg_admission, "_gap", gap)
    monkeypatch.setattr(pg_admission, "_measure", measure)

    async def peers(user: str) -> list[str]:
        out = await pg_admission.absorb(
            captured={},
            moved={},
            org="o",
            namespace="n",
            memory_type="semantic",
            memory_key="mine",
            embedding=[1.0, 0.0],
            max_distance=0.3,
            peers=[],
            user_id=user,
            write_scope=EVERYWHERE_KEY,
            deadline=1234.5,
        )
        assert out is not None
        return [str(r["memory_key"]) for r in out[1]]

    assert await peers("bob") == []
    assert await peers("-") == ["hers"]


async def test_absorb_leaves_out_a_commit_to_the_key_a_move_renames(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A commit to the renamed key at distance 0 does not join the peers of the move's
    destination write, which would merge into it; it joins those of any other write."""
    from server.memory.app import conflicts

    old = _row("old", value="Prefers aisle seats", run_id="-", valid_at=None, tags=[])
    pg_admission.remember(identity_key(old), 1, [1.0, 0.0])

    async def gap(*_a: object) -> tuple[int, list[dict[str, object]]]:
        return 7, [old]

    async def measure(*_a: object, **_k: object) -> list[list[float] | None]:
        return [[1.0, 0.0]]

    monkeypatch.setattr(pg_admission, "_gap", gap)
    monkeypatch.setattr(pg_admission, "_measure", measure)

    async def peers() -> list[str]:
        out = await pg_admission.absorb(
            captured={},
            moved={},
            org="o",
            namespace="n",
            memory_type="semantic",
            memory_key="mine",
            embedding=[1.0, 0.0],
            max_distance=0.3,
            peers=[],
            user_id="-",
            write_scope=EVERYWHERE_KEY,
            deadline=1234.5,
        )
        assert out is not None
        return [str(r["memory_key"]) for r in out[1]]

    with conflicts.renaming("old"):
        assert await peers() == []
    assert await peers() == ["old"]


def _gap_publication(
    monkeypatch: pytest.MonkeyPatch,
    gap: list[dict[str, object]],
    unpublished: set[int],
    *,
    lands_on_help: int | None,
    vector: Callable[[], list[float]],
) -> list[object]:
    """Fakes for an absorb over `gap`: the `unpublished` seqs owe search until the help
    pass numbered `lands_on_help` (None: never) publishes the ones it is asked for, and
    ClickHouse holds `vector()` for each key measured. Returns the seqs each help pass
    was asked for."""
    from server.memory.app import pg_delivery
    from server.memory.store import embeddings

    helped: list[object] = []

    async def _since(*_a: object) -> list[dict[str, object]]:
        return gap

    async def _backlog(org: str, ns: str, through: int, owed: int, *, seqs: Any = None) -> bool:
        return any(s <= through and (seqs is None or s in seqs) for s in unpublished)

    async def _deliver(org: str, ns: str, seqs: Any = None, **_: Any) -> int:
        helped.append(seqs)
        if len(helped) == lands_on_help:
            unpublished.difference_update(seqs)
        return 0

    async def _vectors(org: str, ns: str, idents: Any, *, model: str) -> dict[Any, Any]:
        return {ident: vector() for ident in idents}

    monkeypatch.setattr(pg_memory, "revisions_since", _since)
    monkeypatch.setattr(pg_memory, "search_backlog", _backlog)
    monkeypatch.setattr(pg_delivery, "deliver_namespace", _deliver)
    monkeypatch.setattr(embeddings, "live_vectors", _vectors)
    monkeypatch.setattr("server.embedding.get_embedder", lambda: SimpleNamespace(model_name="m"))
    return helped


async def _absorb_gap(deadline: float) -> Any:
    """`memory.set` of the semantic key "mine" absorbing a gap from 10 to 12."""
    return await pg_admission.absorb(
        captured={("o", "n"): 10},
        moved={("o", "n"): 12},
        org="o",
        namespace="n",
        memory_type="semantic",
        memory_key="mine",
        embedding=[1.0, 0.0],
        max_distance=0.3,
        peers=[],
        user_id="-",
        write_scope=EVERYWHERE_KEY,
        deadline=deadline,
    )


def _gap_peer(key: str, **kw: object) -> dict[str, object]:
    """A gap row committed by another process (no vector on this one), so it is measured."""
    return _row(key, value="Prefers aisle seats", run_id="-", valid_at=None, tags=[], **kw)


async def test_an_absorb_waits_for_the_keys_it_measures_alone_until_the_writes_deadline(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """An absorb waits for the gap rows of the keys it measures, while another writer's
    row of another key stays unpublished, and until the write's admission deadline
    rather than LOOM_PG_PROJECTION_WAIT_MS: a measured row published inside it joins the
    peers."""
    from server.settings import settings

    near = _gap_peer("near", seq=12)
    other = _row("other", mt="procedural", seq=11)  # another type: never measured
    unpublished = {11, 12}
    helped = _gap_publication(
        monkeypatch, [other, near], unpublished, lands_on_help=2, vector=lambda: [1.0, 0.0]
    )
    monkeypatch.setattr(settings, "pg_projection_wait_ms", 0)

    out = await _absorb_gap(time.monotonic() + 2)
    assert out is not None
    generations, peers = out
    assert generations == {("o", "n"): 12}
    assert [r["memory_key"] for r in peers] == ["near"]
    assert helped == [[12], [12]]
    assert unpublished == {11}


async def test_an_absorb_answers_projection_behind_at_the_writes_deadline(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A measured row still unpublished at the write's admission deadline answers
    PROJECTION_BEHIND there, well inside LOOM_PG_PROJECTION_WAIT_MS."""
    from server.settings import settings

    _gap_publication(
        monkeypatch,
        [_gap_peer("near", seq=12)],
        {12},
        lands_on_help=None,
        vector=lambda: [1.0, 0.0],
    )
    monkeypatch.setattr(settings, "pg_projection_wait_ms", 10_000)

    with pytest.raises(pg_admission.ProjectionBehindError):
        await asyncio.wait_for(_absorb_gap(time.monotonic() + 0.05), 2)


async def test_an_absorb_waits_for_every_gap_revision_of_a_key_it_measures(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A revision that copies its key's content (an unpin) owes no search document: the
    key's vector in ClickHouse is the one of the revision it copies. With both in the
    gap, the absorb waits for the earlier one too before it measures the key, so the
    key joins on the vector of the value it holds, not on the one before the gap."""
    revised = _gap_peer("near", version=2, pinned=1, seq=11)  # a new value, owed to search
    unpinned = _gap_peer("near", version=3, memory_id=revised["memory_id"], pinned=0, seq=12)
    unpublished = {11}
    before_gap, revised_vector = [0.0, 1.0], [1.0, 0.0]
    helped = _gap_publication(
        monkeypatch,
        [revised, unpinned],
        unpublished,
        lands_on_help=1,
        vector=lambda: before_gap if unpublished else revised_vector,
    )

    out = await _absorb_gap(time.monotonic() + 2)
    assert out is not None
    _, peers = out
    assert [r["memory_key"] for r in peers] == ["near"]
    assert peers[0]["dist"] == pytest.approx(0.0)
    assert helped == [[11, 12]]


@pytest.mark.parametrize(
    "hidden", [{"sensitivity": "high"}, {"redacted_at": "2026-01-02 03:04:05"}]
)
async def test_a_gap_revision_with_no_search_document_is_never_a_peer(
    monkeypatch: pytest.MonkeyPatch, hidden: dict[str, object]
) -> None:
    """A gap revision that relabels its key 'high' or redacts it is never a peer (a
    'high' row's value never reaches the LLM, a redacted one holds none), though the
    key's vector from before the gap stays in ClickHouse until its retirement is
    published: the gap checks clear it inside the transaction, and an absorb neither
    measures it on that vector nor adds its value to the peers."""
    near = _gap_peer("near", version=2, seq=12, **hidden)
    _gap_publication(monkeypatch, [near], set(), lands_on_help=None, vector=lambda: [1.0, 0.0])

    set_check = pg_admission.set_gap_check(
        memory_type="semantic",
        memory_key="mine",
        embedding=[1.0, 0.0],
        reach=0.3,
        peer_ids=set(),
        user_id="-",
        write_scope=EVERYWHERE_KEY,
    )
    entry = pg_admission.BatchEntry("semantic", "mine", [1.0, 0.0], 0.3, EVERYWHERE_KEY)
    assert set_check([near])
    assert pg_admission.batch_gap_check([entry], peer_ids=set(), user_id="-")([near])
    out = await _absorb_gap(time.monotonic() + 2)
    assert out is not None
    assert out[1] == []


async def test_a_set_commit_hands_its_admission_deadline_to_the_absorb(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A semantic memory.set's commit whose generations moved hands `absorb` the write's
    admission deadline (`_SetWrite.admission_deadline`)."""
    from server.memory.api.models_crud import MemorySetInput
    from server.memory.app import set_commit

    asked: list[float | None] = []

    async def _commit(*_a: object, **_k: object) -> None:
        raise pg_memory.AdmissionMoved({("o", "ns"): 12})

    async def _absorb(**kw: Any) -> None:
        asked.append(kw["deadline"])

    monkeypatch.setattr(set_commit.pg_publish, "commit", _commit)
    monkeypatch.setattr(pg_admission, "absorb", _absorb)
    row = _version_row(version=8)
    w = set_commit._SetWrite(
        input=MemorySetInput(org="o", namespace="ns", agent="a", memory_key="k", value="v"),
        version=8,
        retyped_from="",
        existing=None,
        expires_at=None,
        memory_row=row,
        generations={("o", "ns"): 10},
        peer_rows=[],
        admission_deadline=1234.5,
    )
    with pytest.raises(set_commit.VerdictStale):
        await set_commit.commit_set_rows(w, [row], 0, semantic=True)
    assert asked == [1234.5]


async def test_a_sets_verdict_rounds_start_the_deadline_its_commit_measures_by(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """memory.set's admission deadline starts with its first verdict
    (LOOM_PG_ADMISSION_DEADLINE_MS), and every commit of its rounds carries that one
    deadline: a round sent back to its verdict does not start another."""
    from server.memory.api.models_crud import MemorySetInput
    from server.memory.app import set_commit, write
    from server.settings import settings

    seen: list[float | None] = []

    async def _nothing(*_a: object, **_k: object) -> None:
        return None

    async def _generations(_w: object) -> dict[tuple[str, str], int]:
        return {("o", "ns"): 10}

    async def _verdict(*_a: object) -> tuple[None, Any, list[Any], None]:
        return None, SimpleNamespace(verdict="clear"), [], None

    async def _dual_write(w: Any, *_a: object) -> Any:
        seen.append(w.admission_deadline)
        if len(seen) == 1:
            raise set_commit.VerdictStale()
        return SimpleNamespace(verdict="clear")

    async def _after_write(*_a: object) -> str:
        return "answered"

    monkeypatch.setattr(settings, "storage_authority", "postgres")
    monkeypatch.setattr(settings, "pg_admission_deadline_ms", 3000)
    monkeypatch.setattr(write, "_set_prepare_value", _nothing)
    monkeypatch.setattr(write, "_set_check_if_match", _nothing)
    monkeypatch.setattr(write, "_set_build_memory_row", lambda _w: None)
    monkeypatch.setattr(write.codes_state, "refuse_width", _nothing)
    monkeypatch.setattr(write, "get_embedder", lambda: SimpleNamespace(dim=2))
    monkeypatch.setattr(write, "_set_embed", _nothing)
    monkeypatch.setattr(write, "_verdict_generations", _generations)
    monkeypatch.setattr(write, "_set_conflict_verdict", _verdict)
    monkeypatch.setattr(write, "_set_dual_write", _dual_write)
    monkeypatch.setattr(write, "_set_after_write", _after_write)
    w = set_commit._SetWrite(
        input=MemorySetInput(org="o", namespace="ns", agent="a", memory_key="k", value="v"),
        version=8,
        retyped_from="",
        existing=None,
        expires_at=None,
    )

    started = time.monotonic()
    assert await write._set_decided(w, None, None, None, review=False) == "answered"
    ended = time.monotonic()
    assert len(seen) == 2 and seen[0] == seen[1]
    assert seen[0] is not None and started + 3 <= seen[0] <= ended + 3


def test_the_publisher_wait_timeout_outlasts_two_waits_under_the_default_settings() -> None:
    """An erasure waits out its publishers twice (`pg.wait_out`): with the server's
    default settings both fit in the client timeout of the ops that wait."""
    from server.operations.base import PUBLISHER_WAIT_TIMEOUT_S
    from server.settings import settings

    lease = max(settings.pg_publish_lease_seconds, settings.pg_delivery_lease_seconds)
    assert 2 * (lease + pg.insert_bound_s()) < PUBLISHER_WAIT_TIMEOUT_S


def _holding_registry(monkeypatch: pytest.MonkeyPatch, **states: str) -> dict[str, str]:
    """A cell process that holds the org registry with these live rows, its gate open."""
    from server.core import cell, org_registry
    from server.settings import settings

    monkeypatch.setattr(settings, "cell", "eu-1")
    monkeypatch.setattr(org_registry, "_holds", True)
    monkeypatch.setattr(org_registry, "_orgs", dict(states))
    monkeypatch.setattr(cell, "gate_reason", lambda: "")
    return org_registry._orgs


@pytest.mark.asyncio
async def test_an_org_suspended_mid_pass_gets_nothing_more_from_it(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Checked per item, not per pass: the org is suspended while the pass's first send
    is published, so the suspects' send and the claim sent alone get no renew, publish
    or release; those claims wait for their lease to run out."""
    from server.memory.app import pg_delivery

    orgs = _holding_registry(monkeypatch, o="active")

    async def _suspend(batch: list[Any]) -> None:
        orgs["o"] = "suspended"

    seen = _delivery_pass(monkeypatch, _suspend)
    renewed: list[str] = []
    renew = pg_memory.renew

    async def _renew(batch: list[Any]) -> list[Any]:
        renewed.extend(c.namespace for c in batch)
        return await renew(batch)

    monkeypatch.setattr(pg_memory, "renew", _renew)
    suspect = SimpleNamespace(**{**vars(_pass_claim(2, ns="b")), "suspect": True})
    claims = [_pass_claim(1, ns="a"), suspect, _pass_claim(3, ns="b", taken_over=True)]
    assert await pg_delivery.publish_claims(claims, refused=[], worker=True) == (1, 0)
    assert seen["published"] == [[1]] and set(renewed) <= {"a"}
    assert seen["stubbed"] == seen["released"] == seen["counted"] == []


@pytest.mark.asyncio
async def test_a_stopped_pass_releases_no_claim_of_a_refused_org(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A release writes the claim's row: one of an org that is not active keeps what the
    claim statement wrote."""
    from server.memory.app import pg_delivery

    _holding_registry(monkeypatch, o="active", hold="suspended")

    async def _hang(batch: list[Any]) -> None:
        raise asyncio.CancelledError

    seen = _delivery_pass(monkeypatch, _hang)
    held = SimpleNamespace(
        org="hold", namespace="h", seq=9, attempts=0, taken_over=False, suspect=False, isolate=False
    )
    suspect = SimpleNamespace(**{**vars(_pass_claim(2, ns="b")), "suspect": True})
    claims = [_pass_claim(1, ns="a"), suspect, held]
    with pytest.raises(asyncio.CancelledError):
        await pg_delivery.publish_claims(claims, refused=["hold"], worker=True)
    assert seen["published"] == [[1]] and seen["released"] == [2]


@pytest.mark.asyncio
async def test_the_lanes_and_the_outbox_send_the_refused_list_and_take_nothing_gated(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A lane's claim and the worker's outbox claim send `work_refused`'s list; with the
    cell gate shut (None) neither is sent."""
    from server.core import org_registry
    from server.memory.app import pg_delivery
    from server.memory.workers import pg_delivery as worker
    from server.settings import settings

    monkeypatch.setattr(settings, "storage_authority", "postgres")
    answer: list[list[str] | None] = [["hold"]]
    sent: list[list[str]] = []

    async def _refused() -> list[str] | None:
        return answer[0]

    async def _claim(limit: int, *, refused: list[str], **_: object) -> list[object]:
        sent.append(list(refused))
        return []

    async def _claim_outbox(
        limit: int, *, refused: list[str], org: str | None = None
    ) -> tuple[list[object], int, float]:
        assert org is None
        sent.append(list(refused))
        return [], 0, 0.0

    monkeypatch.setattr(org_registry, "work_refused", _refused)
    monkeypatch.setattr(pg_memory, "claim_due", _claim)
    monkeypatch.setattr(pg_memory, "claim_outbox", _claim_outbox)
    await pg_delivery.lane_pass()
    await worker.run_pass()
    assert sent == [["hold"], ["hold"]]
    answer[0] = None
    sent.clear()
    assert await pg_delivery.lane_pass() == pg_delivery.LanePass()
    assert (await worker.run_pass()).published_audits == 0 and sent == []
