"""The `replica_consistency` doctor line: sequential reads are exact only on
SharedMergeTree or one server."""

from __future__ import annotations

from types import SimpleNamespace

import pytest

from server.cli import doctor


def test_one_replica_or_shared_merge_tree_passes(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(doctor, "_doctor_ch_query", lambda *_: [])
    assert (
        doctor._doctor_replica_consistency_check(SimpleNamespace(storage_authority="clickhouse"))[1]
        == doctor.PASS
    )


def test_a_replicated_attempts_table_warns(monkeypatch: pytest.MonkeyPatch) -> None:
    rows = [{"table": "auth_attempts", "total_replicas": 3}]
    monkeypatch.setattr(doctor, "_doctor_ch_query", lambda *_: rows)
    name, grade, detail = doctor._doctor_replica_consistency_check(
        SimpleNamespace(storage_authority="clickhouse")
    )
    assert (name, grade) == ("replica_consistency", doctor.WARN)
    assert "loom.auth_attempts (3 replicas)" in detail and "one replica" in detail


def test_an_unreadable_catalog_warns_and_is_skipped_offline(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    def boom(*_: object) -> list[dict[str, str]]:
        raise ConnectionError("down")

    monkeypatch.setattr(doctor, "_doctor_ch_query", boom)
    assert (
        doctor._doctor_replica_consistency_check(SimpleNamespace(storage_authority="clickhouse"))[1]
        == doctor.WARN
    )
    assert "replica_consistency" in [n for n, _, _ in doctor._doctor_ch_read_checks(None)]


def test_the_task_tables_are_checked(monkeypatch: pytest.MonkeyPatch) -> None:
    # task.create's idempotency and the coverage ready event's exactly-once rest on a
    # sequential read seeing another process's insert, as the sign-in limits do.
    asked: list[dict[str, list[str]]] = []
    monkeypatch.setattr(
        doctor, "_doctor_ch_query", lambda _s, _sql, params: asked.append(params) or []
    )
    doctor._doctor_replica_consistency_check(SimpleNamespace(storage_authority="clickhouse"))
    assert {"tasks", "task_events"} <= set(asked[0]["tables"])
    # The document bucket's walk and user erasure rest on it too.
    assert {"document_blobs", "blob_uploads"} <= set(asked[0]["tables"])


def test_loom_documents_is_checked_under_either_authority(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A knowledge delete re-reads the document after a restore under either authority."""
    asked: list[dict[str, list[str]]] = []

    def query(_s: object, _sql: str, params: dict[str, list[str]]) -> list[dict[str, str]]:
        asked.append(params)
        return []

    monkeypatch.setattr(doctor, "_doctor_ch_query", query)
    doctor._doctor_replica_consistency_check(SimpleNamespace())
    assert "documents" in asked[0]["tables"]


def test_the_skills_table_is_checked_and_its_guarantee_named(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A skill save's compare-and-set and bounds rest on its read seeing every earlier
    save. Fails when `loom.skills` leaves the checked tables or the warning stops
    naming what a missed write breaks."""
    asked: list[dict[str, list[str]]] = []

    def query(_s: object, _sql: str, params: dict[str, list[str]]) -> list[dict[str, object]]:
        asked.append(params)
        return [{"table": "skills", "total_replicas": 2}]

    monkeypatch.setattr(doctor, "_doctor_ch_query", query)
    _, grade, detail = doctor._doctor_replica_consistency_check(SimpleNamespace())
    assert "skills" in asked[0]["tables"]
    assert grade == doctor.WARN and "loom.skills (2 replicas)" in detail
    assert "a skill save's compare-and-set and per-namespace bounds" in detail


def test_the_vector_index_state_table_is_checked_and_its_guarantee_named(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A reset's version is one past the slot's newest row, and a write an erasure
    overtook acts on the state it reads: both rest on the read seeing a row another
    replica wrote. Fails when `loom.chunk_vector_state` leaves the checked tables or
    the warning stops naming what a missed write breaks."""
    asked: list[dict[str, list[str]]] = []

    def query(_s: object, _sql: str, params: dict[str, list[str]]) -> list[dict[str, object]]:
        asked.append(params)
        return [{"table": "chunk_vector_state", "total_replicas": 2}]

    monkeypatch.setattr(doctor, "_doctor_ch_query", query)
    _, grade, detail = doctor._doctor_replica_consistency_check(SimpleNamespace())
    assert "chunk_vector_state" in asked[0]["tables"]
    assert grade == doctor.WARN and "loom.chunk_vector_state (2 replicas)" in detail
    assert "a vector index reset, the state read of a write an erasure overtook" in detail


def test_the_audit_log_is_checked_and_the_verifier_named(monkeypatch: pytest.MonkeyPatch) -> None:
    """The audit verifier closes a window once Postgres published its rows, which holds
    only when its reads see every acknowledged insert."""
    asked: list[dict[str, list[str]]] = []

    def query(_s: object, _sql: str, params: dict[str, list[str]]) -> list[dict[str, object]]:
        asked.append(params)
        return [{"table": "audit_log", "total_replicas": 2}]

    monkeypatch.setattr(doctor, "_doctor_ch_query", query)
    _, grade, detail = doctor._doctor_replica_consistency_check(SimpleNamespace())
    assert "audit_log" in asked[0]["tables"]
    assert grade == doctor.WARN and "an audit verifier pass" in detail


@pytest.mark.parametrize("postgres", [True, False])
def test_the_code_link_worker_s_tables_are_checked_under_postgres_only(
    monkeypatch: pytest.MonkeyPatch, postgres: bool
) -> None:
    """Under Postgres the code-link worker's rescans, its first pass's read of the queue's
    tail and its cursor reads rest on a sequential read seeing every acknowledged insert.
    ClickHouse-only reads the queue a settle lag behind instead, and its line is
    unchanged."""
    from server.core import pg

    monkeypatch.setattr(pg, "enabled", lambda: postgres)
    asked: list[dict[str, list[str]]] = []

    def query(_s: object, _sql: str, params: dict[str, list[str]]) -> list[dict[str, object]]:
        asked.append(params)
        return [{"table": "code_index_state", "total_replicas": 2}]

    monkeypatch.setattr(doctor, "_doctor_ch_query", query)
    _, grade, detail = doctor._doctor_replica_consistency_check(SimpleNamespace())
    worker = {"memory", "memory_code_link_queue", "code_index_state"}
    assert (worker <= set(asked[0]["tables"])) is postgres
    assert ("the code-link worker's rescans" in detail) is postgres
    assert grade == doctor.WARN
