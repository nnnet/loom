"""The decision record versions a served answer reads (`decision_record_versions`, real
SQL on clickhouse-local), and `decision_versions`' second read of the ids the first missed
under sequential consistency."""

from __future__ import annotations

import json
import uuid
from datetime import datetime
from pathlib import Path
from typing import Any

import pytest

from server.core.ch import sequential_reads_active
from server.memory.app import decision
from server.memory.store import records
from server.memory.store.records import DecisionRecord
from tests.unit import clickhouse_local

needs_clickhouse = pytest.mark.skipif(
    clickhouse_local.CLICKHOUSE is None, reason="needs the clickhouse binary"
)

ORG, NS, KEY = "o", "team", "decision:aaaaaaaaaaaaaaaa"


async def _write(ch: clickhouse_local.KeptCH, key: str, status: str, **over: Any) -> str:
    rid = str(uuid.uuid4())
    row = {
        "record_id": rid,
        "org": ORG,
        "namespace": NS,
        "schema_id": str(uuid.uuid4()),
        "schema_name": "decision",
        "memory_key": key,
        "record_json": json.dumps({"category": "question", "outcome": status}),
        "status": status,
        "created_at": "2026-06-01 12:00:00",
        **over,
    }
    await ch.insert("loom.memory_records", [row])
    return rid


@needs_clickhouse
async def test_a_version_is_read_by_its_key_and_id_and_never_once_tombstoned(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    ch = clickhouse_local.KeptCH(tmp_path, clickhouse_local.ddl("memory_records"))
    active = await _write(ch, KEY, "active")
    superseded = await _write(ch, KEY, "superseded")
    gone = await _write(ch, KEY, "tombstoned", tombstoned_at="2026-06-02 00:00:00")
    other = await _write(ch, "decision:bbbbbbbbbbbbbbbb", "active")
    refs = [(KEY, active), (KEY, superseded.upper()), (KEY, gone), (KEY, other), (KEY, "junk")]
    found = await records.decision_record_versions(ORG, NS, refs, ch=ch)
    # Each under the id as its pair spells it.
    assert {r.record_id for r in found} == {active, superseded.upper()}
    assert all(r.memory_key == KEY and r.proposed is False for r in found)
    # Another namespace's versions are not read.
    assert await records.decision_record_versions(ORG, "other", [(KEY, active)], ch=ch) == []

    reads: list[list[tuple[str, str]]] = []

    async def versions(org: str, ns: str, refs: Any) -> list[DecisionRecord]:
        reads.append(list(refs))
        return await records.decision_record_versions(org, ns, refs, ch=ch)

    monkeypatch.setattr(decision, "decision_record_versions", versions)
    # Found by the first read, and keyed as the caller looks it up.
    out = await decision.decision_versions(ORG, NS, [(KEY, superseded.upper())])
    assert list(out) == [superseded.upper()] and len(reads) == 1


async def test_a_missed_version_is_read_once_more_with_sequential_consistency(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    reads: list[tuple[list[tuple[str, str]], bool]] = []
    held = {"r1"}

    async def versions(org: str, ns: str, refs: Any) -> list[DecisionRecord]:
        reads.append((list(refs), sequential_reads_active()))
        return [
            DecisionRecord(k, json.dumps({"outcome": r}), datetime(2026, 6, 1), False, r)
            for k, r in refs
            if r in held
        ]

    monkeypatch.setattr(decision, "decision_record_versions", versions)
    out = await decision.decision_versions(ORG, NS, [(KEY, "r1")])
    assert list(out) == ["r1"] and reads == [([(KEY, "r1")], False)]
    assert out["r1"].outcome == "r1" and out["r1"].made_at == "2026-06-01T00:00:00"

    reads.clear()
    held.add("r2")
    out = await decision.decision_versions(ORG, NS, [(KEY, "r1"), (KEY, "r2"), (KEY, "r3")])
    assert set(out) == {"r1", "r2"}
    assert reads == [([(KEY, "r1"), (KEY, "r2"), (KEY, "r3")], False), ([(KEY, "r3")], True)]
    assert await decision.decision_versions(ORG, NS, [("", "r1"), (KEY, "")]) == {}
