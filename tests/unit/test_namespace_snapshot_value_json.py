"""A snapshot carries `value_json` as text and the `value`
bytes verbatim.

`loom.memory.value_json` is a ClickHouse JSON column; the client returns it
parsed — `{}` for the placeholder `memory.set` writes when the value is not an
object — while the payload model declares it `str`, so a raw read answers
`namespace.snapshot` with a 500 (`value_json: Input should be a valid string
… input_type=dict`). The snapshot SELECT reads `toString(value_json)` like
the repository projection, the
payload model dumps a parsed object it is still handed (an older payload, a
raw-column read), and a restore writes the same text and the same `value`
bytes back. CH-free.
"""

from __future__ import annotations

import json
from datetime import datetime, timedelta, timezone
from typing import Any

import pydantic
import pytest

from server.core.hashing import sha256_value_json
from server.identity.api.models import (
    NamespaceRestoreInput,
    NamespaceSnapshotInput,
    NamespaceSnapshotOutput,
    _SnapshotMemoryRow,
)
from server.identity.app import namespace as registry
from server.identity.app import namespace_snapshot as ns
from server.memory import store as mr
from server.memory.app import snapshot_rows
from server.memory.store import MEMORY_PERSISTED_COLS, MemoryRow
from tests.unit.test_head_state_stored_text import _deepest_parsed, _nested

pytestmark = pytest.mark.usefixtures("no_blacklisted_values")

_NOW = datetime(2026, 9, 19, 8, 40, 0)

# The three value shapes: `stored` is the `value`
# column as the writer left it, `parsed` what a read hydrates it to, and
# `value_json` what the JSON column holds — the parsed object for an object
# value, the `{}` placeholder otherwise. The client returns the column as a
# dict; the wire-shape text is what `toString(value_json)` renders.
_JSON_STRING = '{\n  "available_at": null,\n  "host": "ch-3",\n  "minutes": 42\n}'
_PLAIN = "hello, world"
_OBJECT = {"b": [1, 2], "a": {"c": None}}
_CASES: dict[str, tuple[str, Any, dict[str, Any]]] = {
    "json_string": (json.dumps(_JSON_STRING), _JSON_STRING, {}),
    "plain_string": (json.dumps(_PLAIN), _PLAIN, {}),
    "object": ('{\n  "b": [1, 2],\n  "a": {\n    "c": null\n  }\n}', _OBJECT, _OBJECT),
}


def _memory_row(stored: str, parsed: Any, **over: Any) -> MemoryRow:
    base: dict[str, Any] = {
        "memory_id": "11111111-1111-1111-1111-111111111111",
        "org": "clickhouse",
        "namespace": "ops-alerts",
        "agent": "sre",
        "user_id": "-",
        "session_id": "-",
        "memory_key": "alert_3f9c",
        "memory_type": "semantic",
        "value": parsed,
        "value_text": stored,
        "confidence": 0.9,
        "version": 100,
        "pinned": False,
        "created_at": _NOW - timedelta(days=3),
        "expires_at": None,
        "tags": ["alert"],
        "entities": ["ch-3"],
        "content_sha256": sha256_value_json(stored),
    }
    base.update(over)
    return MemoryRow(**base)


def _ch_row(name: str, *, raw_json_column: bool) -> dict[str, Any]:
    """One `loom.memory` row as the fake client hands it to the snapshot
    handler: every persisted column, `value` the stored bytes. With
    `raw_json_column` the JSON column arrives parsed (a dict), as the client
    returns it for a bare `value_json` read; otherwise as the text
    `toString(value_json)` renders."""
    stored, parsed, obj = _CASES[name]
    row = mr.build_memory_version_row(_memory_row(stored, parsed))
    row["value_json"] = dict(obj) if raw_json_column else json.dumps(obj, separators=(",", ":"))
    return row


class _CH:
    """Answers `query_all` by the first marker found in the SQL; records inserts."""

    def __init__(self, routes: list[tuple[str, list[dict[str, Any]]]]) -> None:
        self.routes = routes
        self.sqls: list[str] = []
        self.inserts: list[tuple[str, list[dict[str, Any]]]] = []

    async def query_all(self, sql: str, params: Any = None, **_: Any) -> list[dict[str, Any]]:
        self.sqls.append(sql)
        for needle, result in self.routes:
            if needle in sql:
                return [dict(r) for r in result]
        return []

    async def query_one(self, sql: str, params: Any = None, **_: Any) -> dict[str, Any] | None:
        self.sqls.append(sql)
        return None

    async def insert(self, table: str, rows: list[dict[str, Any]], settings: Any = None) -> None:
        self.inserts.append((table, [dict(r) for r in rows]))

    def rows_for(self, table: str) -> list[dict[str, Any]]:
        return [r for t, rows in self.inserts if t == table for r in rows]


def _wire(monkeypatch: pytest.MonkeyPatch, memory_rows: list[dict[str, Any]]) -> _CH:
    from server.memory.app import namespace_types as _types
    from server.observability import audit as _audit

    ch = _CH(routes=[("FROM loom.memory FINAL", memory_rows)])
    monkeypatch.setattr(ns, "get_client", lambda: ch)
    monkeypatch.setattr(registry, "resolve_subject", lambda *_a, **_k: "human:tester")

    async def _no_types(*_a: Any, **_k: Any) -> list[dict[str, Any]]:
        return []

    async def _no_audit(*_a: Any, **_k: Any) -> str:
        return ""

    monkeypatch.setattr(_types, "list_type_configs", _no_types)
    monkeypatch.setattr(_audit, "emit", _no_audit)
    monkeypatch.setattr(_audit, "emit_strict", _no_audit)
    return ch


def _snapshot_input() -> NamespaceSnapshotInput:
    return NamespaceSnapshotInput(
        org="clickhouse",
        namespace="ops-alerts",
        include_embeddings=True,
        include_audit_tail_n=0,
    )


# ------------------------------------------------------------- the SELECT


def test_the_snapshot_select_reads_the_json_column_as_text() -> None:
    """Consistent with `_MEMORY_FINAL_PROJECTION`: the payload never sees the
    client's parsed form of the JSON column."""
    assert "toString(value_json) AS value_json" in snapshot_rows.SNAPSHOT_SELECT
    assert "toString(value_json) AS value_json" in mr._MEMORY_FINAL_PROJECTION
    # the raw `value` column, not the projection's rendering of value_json
    assert "value" in snapshot_rows.SNAPSHOT_SELECT.split(",\n            ")


# ------------------------------------------------------------- the model


def test_the_payload_row_dumps_a_parsed_json_column() -> None:
    """A dict where the model wants text."""
    kw: dict[str, Any] = dict(
        memory_id="33333333-3333-3333-3333-333333333333",
        agent="a",
        user_id="-",
        session_id="-",
        run_id="-",
        memory_key="k",
        memory_type="semantic",
        value='"v"',
        confidence=1.0,
        source_trace="",
        pinned=False,
    )
    assert _SnapshotMemoryRow(**kw, value_json={}).value_json == "{}"
    assert _SnapshotMemoryRow(**kw, value_json={"a": 1}).value_json == '{"a": 1}'
    assert _SnapshotMemoryRow(**kw, value_json=[1, 2]).value_json == "[1, 2]"
    assert _SnapshotMemoryRow(**kw, value_json=b'{"a":1}').value_json == '{"a":1}'
    assert _SnapshotMemoryRow(**kw, value_json=None).value_json == "{}"
    # text passes through unchanged, whitespace included
    assert _SnapshotMemoryRow(**kw, value_json='{"a":  1}').value_json == '{"a":  1}'
    assert _SnapshotMemoryRow(**kw).value_json == "{}"
    # the field stays a string on the wire
    assert _SnapshotMemoryRow.model_fields["value_json"].annotation is str


@pytest.mark.parametrize("name", sorted(_CASES))
def test_snapshot_memory_row_takes_the_json_column_parsed_or_as_text(name: str) -> None:
    stored, _parsed, obj = _CASES[name]
    from_dict = ns.snapshot_memory_row(_ch_row(name, raw_json_column=True))
    from_text = ns.snapshot_memory_row(_ch_row(name, raw_json_column=False))
    assert json.loads(from_dict.value_json) == obj
    assert from_text.value_json == json.dumps(obj, separators=(",", ":"))
    assert from_dict.value == from_text.value == stored


# ------------------------------------------------------------- the handler


@pytest.mark.asyncio
@pytest.mark.parametrize("raw_json_column", [True, False], ids=["client-dict", "toString"])
async def test_a_namespace_with_rows_snapshots(
    monkeypatch: pytest.MonkeyPatch, raw_json_column: bool
) -> None:
    """A namespace mixing object and non-object values snapshots; a `{}`
    dict never answers a 500."""
    rows = [_ch_row(name, raw_json_column=raw_json_column) for name in sorted(_CASES)]
    for i, r in enumerate(rows):
        r["memory_id"] = f"00000000-0000-0000-0000-00000000000{i + 1}"
        r["memory_key"] = f"k{i + 1}"
    ch = _wire(monkeypatch, rows)
    out = await ns.handle_namespace_snapshot(_snapshot_input())
    assert out.memory_count == len(_CASES) == len(out.memories)
    by_key = {m.memory_key: m for m in out.memories}
    for i, name in enumerate(sorted(_CASES)):
        stored, _parsed, obj = _CASES[name]
        m = by_key[f"k{i + 1}"]
        assert m.value == stored  # the raw column: the stored bytes verbatim
        assert isinstance(m.value_json, str) and json.loads(m.value_json) == obj
    (memory_sql,) = [s for s in ch.sqls if "FROM loom.memory FINAL" in s]
    assert "toString(value_json) AS value_json" in memory_sql
    # the payload serialises: value_json is text on the wire
    wire = json.loads(out.model_dump_json())
    assert all(isinstance(m["value_json"], str) for m in wire["memories"])
    (snap,) = ch.rows_for("loom.namespace_snapshots")
    assert snap["memory_count"] == len(_CASES) and snap["include_embeddings"] is True


@pytest.mark.asyncio
@pytest.mark.parametrize("name", sorted(_CASES))
async def test_a_restore_of_the_snapshot_writes_the_same_bytes(
    monkeypatch: pytest.MonkeyPatch, name: str
) -> None:
    """Snapshot → restore round trip through both handlers: the target row's
    `value` is byte-identical to the source row's (same hash, same encoding
    level) and `value_json` is the same JSON text the column serves."""
    stored, parsed, obj = _CASES[name]
    source = _ch_row(name, raw_json_column=True)
    ch = _wire(monkeypatch, [source])
    payload = await ns.handle_namespace_snapshot(_snapshot_input())

    ch.inserts.clear()
    out = await ns.handle_namespace_restore(
        NamespaceRestoreInput(org="clickhouse", target_namespace="ops-alerts-copy", payload=payload)
    )
    assert out.restored is True and out.counts["memories"] == 1
    (restored,) = ch.rows_for("loom.memory")
    assert set(restored) == set(MEMORY_PERSISTED_COLS)
    assert restored["value"] == source["value"] == stored
    assert sha256_value_json(restored["value"]) == sha256_value_json(stored)
    assert type(json.loads(restored["value"])) is type(parsed)
    assert json.loads(restored["value"]) == parsed
    # the JSON column gets JSON text back (what memory.set writes), same object
    assert isinstance(restored["value_json"], str)
    assert json.loads(restored["value_json"]) == obj
    assert restored["content_sha256"] == source["content_sha256"]
    assert restored["namespace"] == "ops-alerts-copy" and restored["source_class"] == "imported"


def test_an_older_payload_with_a_parsed_value_json_restores() -> None:
    """A payload written before this record (or by hand) may carry the object
    itself; a restore still writes JSON text and the `value` bytes as given."""
    stored, _parsed, obj = _CASES["object"]
    payload = json.loads(
        ns.snapshot_memory_row(_ch_row("object", raw_json_column=False)).model_dump_json()
    )
    payload["value_json"] = obj  # the parsed form an older writer produced
    row = _SnapshotMemoryRow(**payload)
    (restored,) = snapshot_rows.restore_rows(
        [row],
        org="o",
        target_namespace="n",
        rebind_agent=None,
        version_base=1,
        actor="process:restore",
    )
    assert restored["value"] == stored
    assert isinstance(restored["value_json"], str) and json.loads(restored["value_json"]) == obj


def _restored(**over: Any) -> dict[str, Any]:
    row = _SnapshotMemoryRow(
        memory_id="33333333-3333-3333-3333-333333333333",
        agent="a",
        user_id="-",
        session_id="-",
        run_id="-",
        memory_key="k",
        memory_type="semantic",
        value='"v"',
        confidence=1.0,
        source_trace="",
        pinned=False,
    )
    (built,) = snapshot_rows.restore_rows(
        [row], org="o", target_namespace="n", rebind_agent=None, version_base=1, actor="t"
    )
    return {**built, **over}


def test_a_snapshot_row_reads_back_what_clickhouse_holds() -> None:
    """A snapshot is built from stored rows: a NUL in a tag or a NaN confidence, which a
    ClickHouse column holds, does not stop it; an id is read back canonical."""
    mid = "33333333-3333-3333-3333-33333333abcd"
    row = _SnapshotMemoryRow(
        memory_id=mid.upper(),
        agent="a",
        user_id="-",
        session_id="-",
        run_id="-",
        memory_key="k",
        memory_type="semantic",
        value='"v"',
        confidence=float("nan"),
        source_trace="",
        pinned=False,
        tags=["a\x00b"],
    )
    assert row.memory_id == mid


def test_a_restore_refuses_what_a_column_cannot_hold_before_it_writes(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A payload is caller-written: its rows are checked before the restore writes
    anything, ids stored canonical; under Postgres, text and floats the authority cannot
    store are refused as well."""
    from server.core import pg
    from server.core.errors import ValidationError

    mid = "33333333-3333-3333-3333-33333333abcd"
    (row,) = snapshot_rows.checked_rows(
        [_restored(conflict_with=["{" + mid.upper() + "}"], duplicate_of=mid.upper())]
    )
    assert row["conflict_with"] == [mid] and row["duplicate_of"] == mid
    # ClickHouse's String column keeps a duplicate_of that is not an id.
    (kept,) = snapshot_rows.checked_rows([_restored(duplicate_of="not-an-id")])
    assert kept["duplicate_of"] == "not-an-id"
    for bad in (
        {"conflict_with": ["x"]},
        {"cross_promoted_from_memory_id": "x"},
        {"content_sha256": "ab"},
        {"value_json": "{"},
        {"value_json": "[1]"},
        {"value_json": '{"a": NaN}'},
        {"value_json": "[" * 100_000},
        {"created_at": datetime(2200, 1, 1)},
        {"created_at": datetime(1970, 1, 1, 0, 30, tzinfo=timezone(timedelta(hours=1)))},
        {"created_at": datetime(1, 1, 1, tzinfo=timezone(timedelta(hours=1)))},
    ):
        with pytest.raises(ValidationError):
            snapshot_rows.checked_rows([_restored(**bad)])
    monkeypatch.setattr(pg, "enabled", lambda: True)
    for bad in (
        {"tags": ["a\x00b"]},
        {"confidence": float("nan")},
        {"confidence": 1e39},
        {"duplicate_of": "not-an-id"},
    ):
        with pytest.raises(ValidationError):
            snapshot_rows.checked_rows([_restored(**bad)])


# `value` texts nested past the depth the reads' parser reaches, closed and not.
_TOO_DEEP = {
    "arrays": "[" * 20_000 + "]" * 20_000,
    "objects": '{"a":' * 20_000 + "1" + "}" * 20_000,
    "unterminated": "[" * 20_000,
}


@pytest.mark.parametrize("postgres", [False, True], ids=["clickhouse", "postgres"])
@pytest.mark.parametrize("value_json", ["{}", '{"a":1}'])
@pytest.mark.parametrize("shape", sorted(_TOO_DEEP))
def test_a_restore_refuses_a_value_nested_deeper_than_a_read_parses(
    monkeypatch: pytest.MonkeyPatch, shape: str, value_json: str, postgres: bool
) -> None:
    """Fails when a restore accepts a `value` text the reads' parser raises on for its
    depth, beside either JSON column, under either authority: the refusal names the
    memory by id and key."""
    from server.core import pg
    from server.core.errors import ValidationError

    monkeypatch.setattr(pg, "enabled", lambda: postgres)
    with pytest.raises(ValidationError) as refused:
        snapshot_rows.checked_rows([_restored(value=_TOO_DEEP[shape], value_json=value_json)])
    assert str(refused.value) == (
        "memory 33333333-3333-3333-3333-333333333333 ('k'): its value is nested deeper "
        "than Loom reads"
    )


def test_a_restore_refuses_a_value_within_the_headroom_of_the_parser_s_depth() -> None:
    """Fails when a text that is not JSON is parsed only as it is: one nested within the
    headroom of the parser's depth raises at a read made further down the stack, before
    the parser finds that it is not JSON. Unterminated texts 10 and 60 levels below that
    depth are refused; one 80 levels below is stored as given and read as the text. A
    closed text at any of those depths is JSON nested past the bound, and is refused."""
    from server.core.errors import ValidationError
    from server.memory.store import rows

    accepted = _deepest_parsed()
    for depth in (accepted - 10, accepted - 60):
        with pytest.raises(ValidationError):
            snapshot_rows.checked_rows([_restored(value="[" * depth)])
    text = "[" * (accepted - 80)
    (row,) = snapshot_rows.checked_rows([_restored(value=text)])
    assert row["value"] == text
    assert rows._hydrate(row).value == text
    for depth in (accepted, accepted - 60, accepted - 80):
        with pytest.raises(ValidationError):
            snapshot_rows.checked_rows([_restored(value=_nested(depth), value_json='{"a":1}')])


@pytest.mark.parametrize(
    "value",
    ["Alice likes coffee", '"v"', "[" * 100 + "]" * 100, "[" * 200],
    ids=["raw-text", "json-string", "100-arrays", "200-unterminated"],
)
def test_a_restore_keeps_a_value_a_read_parses(value: str) -> None:
    """Fails when the depth check refuses or rewrites a text the reads serve: one that is
    not JSON, a JSON string, a text nested as deep as a write accepts."""
    (row,) = snapshot_rows.checked_rows([_restored(value=value)])
    assert row["value"] == value


def _objects(depth: int) -> str:
    return '{"a":' * (depth - 1) + "{}" + "}" * (depth - 1)


def _dotted(parts: int) -> str:
    """The text of an object with one key of `parts` parts."""
    return json.dumps({".".join("a" for _ in range(parts)): 1})


# Row columns nested one level past what an argument of a write may nest.
_PAST_THE_BOUND: dict[str, tuple[dict[str, str], str]] = {
    "value-arrays": (
        {"value": "[" * 101 + "]" * 101},
        "memory 33333333-3333-3333-3333-333333333333 ('k'): its value is nested deeper "
        "than Loom reads",
    ),
    "value-objects": (
        {"value": _objects(101), "value_json": '{"a":1}'},
        "memory 33333333-3333-3333-3333-333333333333 ('k'): its value is nested deeper "
        "than Loom reads",
    ),
    # An object value as a snapshot holds it, the JSON column being the same text: the
    # value is judged first.
    "value-objects-in-both-columns": (
        {"value": _objects(101), "value_json": _objects(101)},
        "memory 33333333-3333-3333-3333-333333333333 ('k'): its value is nested deeper "
        "than Loom reads",
    ),
    # A dot in an object key is a level: the JSON column holds the key as a path.
    "value-dotted-key": (
        {"value": _dotted(101), "value_json": _dotted(101)},
        "memory 33333333-3333-3333-3333-333333333333 ('k'): its value is nested deeper "
        "than Loom reads",
    ),
    "value_json": (
        {"value_json": _objects(101)},
        "memory 33333333-3333-3333-3333-333333333333 ('k'): its value_json is nested "
        "deeper than Loom reads",
    ),
    "value_json-dotted-key": (
        {"value_json": _dotted(101)},
        "memory 33333333-3333-3333-3333-333333333333 ('k'): its value_json is nested "
        "deeper than Loom reads",
    ),
    # Past what the parser reads: the same refusal, by the same name.
    "value_json-past-the-parser": (
        {"value_json": '{"a":' * 20_000},
        "memory 33333333-3333-3333-3333-333333333333 ('k'): its value_json is nested "
        "deeper than Loom reads",
    ),
}


@pytest.mark.parametrize("postgres", [False, True], ids=["clickhouse", "postgres"])
@pytest.mark.parametrize("column", sorted(_PAST_THE_BOUND))
def test_a_restore_refuses_a_value_nested_deeper_than_a_write_accepts(
    monkeypatch: pytest.MonkeyPatch, column: str, postgres: bool
) -> None:
    """Fails when a restore stores a `value` text, or a JSON column, nested deeper than
    `memory.set` accepts, under either authority: the same row nested to the bound is
    kept as given."""
    from server.core import pg
    from server.core.errors import ValidationError

    monkeypatch.setattr(pg, "enabled", lambda: postgres)
    over, message = _PAST_THE_BOUND[column]
    with pytest.raises(ValidationError) as refused:
        snapshot_rows.checked_rows([_restored(**over)])
    assert str(refused.value) == message
    for text in (_objects(100), _dotted(100)):
        at_the_bound = {"value": text, "value_json": text}
        (row,) = snapshot_rows.checked_rows([_restored(**at_the_bound)])
        assert {name: row[name] for name in at_the_bound} == at_the_bound


def test_the_depth_check_passes_an_empty_text() -> None:
    """Fails when the check refuses a memory with no value text, which an import's merge
    hands it as the bundle holds it: the checks after it judge that row."""
    snapshot_rows.refuse_unreadable_value("", memory_id="m", memory_key="k")


@pytest.mark.asyncio
async def test_a_restore_holding_a_value_nested_too_deep_writes_nothing(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Fails when the depth check runs after a write: a restore refused for one memory's
    value among good ones leaves no namespace row, grant, memory or audit row, where the
    same payload without that value writes each of them."""
    from server.core.errors import ValidationError
    from server.observability import audit

    rows = [_ch_row(name, raw_json_column=False) for name in sorted(_CASES)]
    for i, r in enumerate(rows):
        r["memory_id"] = f"00000000-0000-0000-0000-00000000000{i + 1}"
        r["memory_key"] = f"k{i + 1}"
    ch = _wire(monkeypatch, rows)
    audited: list[str] = []

    async def emit_strict(**event: Any) -> str:
        audited.append(event["event_type"])
        return ""

    monkeypatch.setattr(audit, "emit_strict", emit_strict)
    payload = await ns.handle_namespace_snapshot(_snapshot_input())
    restore = NamespaceRestoreInput(
        org="clickhouse", target_namespace="ops-alerts-copy", payload=payload
    )

    ch.inserts.clear()
    audited.clear()
    await ns.handle_namespace_restore(restore)
    assert {table for table, _ in ch.inserts} == {
        "loom.namespaces",
        "loom.namespace_grants",
        "loom.memory",
    }
    assert audited == ["namespace.restore"]

    ch.inserts.clear()
    audited.clear()
    payload.memories[1] = payload.memories[1].model_copy(update={"value": _TOO_DEEP["arrays"]})
    with pytest.raises(ValidationError) as refused:
        await ns.handle_namespace_restore(restore)
    assert refused.value.status_code == 422
    assert "00000000-0000-0000-0000-000000000002 ('k2')" in str(refused.value)
    assert ch.inserts == [] and audited == []


@pytest.mark.asyncio
@pytest.mark.parametrize("column", sorted(_PAST_THE_BOUND))
async def test_a_restore_holding_a_value_nested_past_the_bound_writes_nothing(
    monkeypatch: pytest.MonkeyPatch, column: str
) -> None:
    """Fails when the bound is checked after a write: a restore refused for one memory's
    value or JSON column leaves no namespace row, grant, memory or audit row."""
    from server.core.errors import ValidationError
    from server.observability import audit

    rows = [_ch_row(name, raw_json_column=False) for name in sorted(_CASES)]
    ch = _wire(monkeypatch, rows)
    audited: list[str] = []

    async def emit_strict(**event: Any) -> str:
        audited.append(event["event_type"])
        return ""

    monkeypatch.setattr(audit, "emit_strict", emit_strict)
    payload = await ns.handle_namespace_snapshot(_snapshot_input())
    payload.memories[1] = payload.memories[1].model_copy(update=_PAST_THE_BOUND[column][0])
    ch.inserts.clear()
    with pytest.raises(ValidationError) as refused:
        await ns.handle_namespace_restore(
            NamespaceRestoreInput(
                org="clickhouse", target_namespace="ops-alerts-copy", payload=payload
            )
        )
    assert refused.value.status_code == 422
    assert "nested deeper than Loom reads" in str(refused.value)
    assert ch.inserts == [] and audited == []


@pytest.mark.parametrize("snapshot_id", ["", "snap-1"])
def test_a_payload_snapshot_id_is_a_uuid(snapshot_id: str) -> None:
    """The id is a server-minted UUID; a replay matches it in that spelling."""
    with pytest.raises(pydantic.ValidationError):
        NamespaceSnapshotOutput(
            snapshot_id=snapshot_id,
            org="o",
            source_namespace="n",
            created_at=datetime(2026, 1, 1),
            memory_count=0,
            type_count=0,
            grant_count=0,
            audit_tail_count=0,
            include_embeddings=False,
            memories=[],
            types=[],
            grants=[],
            audit_tail=[],
        )


def test_a_snapshot_row_holds_a_memory_status_and_id() -> None:
    kw: dict[str, Any] = dict(
        agent="a",
        user_id="-",
        session_id="-",
        run_id="-",
        memory_key="k",
        memory_type="semantic",
        value='"v"',
        confidence=1.0,
        source_trace="",
        pinned=False,
    )
    for bad in (
        {"memory_id": "m"},
        {"status": "bogus"},
        {"evidence_count": -1},
        {"reinforcement_count": 2**32},
        {"char_limit": -1},
    ):
        with pytest.raises(pydantic.ValidationError):
            _SnapshotMemoryRow(**{"memory_id": "33333333-3333-3333-3333-333333333333", **kw, **bad})


def test_a_restored_memory_without_its_times_lands_created_at_or_the_restore_time() -> None:
    created = datetime(2026, 1, 2, 3, 4, 5)
    fresh = _restored()  # no time in the payload: the restore time, in every column
    assert fresh["created_at"] == fresh["updated_at"] == fresh["last_reinforced_at"]
    row = _SnapshotMemoryRow(
        memory_id="33333333-3333-3333-3333-333333333333",
        agent="a",
        user_id="-",
        session_id="-",
        run_id="-",
        memory_key="k",
        memory_type="semantic",
        value='"v"',
        confidence=1.0,
        source_trace="",
        pinned=False,
        created_at=created,
    )
    (built,) = snapshot_rows.restore_rows(
        [row], org="o", target_namespace="n", rebind_agent=None, version_base=1, actor="t"
    )
    assert built["created_at"] == built["updated_at"] == built["last_reinforced_at"] == created


def test_the_snapshot_status_is_the_memory_status_column() -> None:
    """A snapshot reads back every stored row, so its status holds every value the
    column does."""
    import re
    import typing

    from tests.unit.clickhouse_local import ddl

    enum = re.search(r"`status` Enum8\(([^)]*)\)", ddl("memory")).group(1)
    assert set(typing.get_args(_SnapshotMemoryRow.model_fields["status"].annotation)) == set(
        re.findall(r"'([a-z]+)'", enum)
    )
