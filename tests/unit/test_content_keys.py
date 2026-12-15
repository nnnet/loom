"""A stored memory row sealed under its content key (`server.memory.domain.sealed_memory`):
a reader opens a sealed row and refuses one read without its key or stored plain, no
reader asks whether a row is sealed, a redaction stores the cleared values sealed, and an
erasure page deletes the keys in its transaction, after the rows."""

from __future__ import annotations

import contextlib
import os
import re
import uuid
from collections.abc import AsyncIterator
from pathlib import Path
from typing import Any

import pytest
from cryptography.exceptions import InvalidTag

from server.core.seal import SEALED
from server.erasure.store import consent, steps_pg
from server.memory.domain import sealed_memory
from server.memory.domain.sealed_memory import SCRUBBED, VALUE_LEN, open_row, seal_row
from server.memory.store import pg_memory

ROOT = Path(__file__).resolve().parents[2]

KEY = os.urandom(32)
MEMORY_ID = uuid.uuid4()
ROW = {
    "memory_type": "semantic",
    "value": "Alice prefers tea",
    "value_json": '{"drink": "tea"}',
    "evidence": "she said so",
    "rejection_reason": "",
    "entities": ["Alice"],
    "concepts": ["preference"],
    "tags": ["t"],
    "updated_at": "2026-01-01T10:00:00",
}


def _head(row: dict[str, Any], key: bytes | None = None) -> dict[str, Any]:
    return {
        "org": "o",
        "namespace": "n",
        "agent": "a",
        "user_id": "u",
        "session_id": "s",
        "memory_key": "k",
        "memory_id": MEMORY_ID,
        "version": 7,
        "content_sha256": "c" * 64,
        "row": row,
        "content_key": key,
    }


def test_a_sealed_row_keeps_its_metadata_and_hides_its_content() -> None:
    sealed = seal_row(ROW, KEY)
    assert set(sealed) == {"memory_type", "tags", "updated_at", SEALED, VALUE_LEN}
    # The ciphertext is random bytes, which may spell anything: only the plain fields.
    plain = str({k: v for k, v in sealed.items() if k != SEALED})
    assert "tea" not in plain and "Alice" not in plain
    assert sealed[VALUE_LEN] == len("Alice prefers tea")
    # A fresh nonce each time.
    assert seal_row(ROW, KEY)[SEALED] != sealed[SEALED]


def test_sealed_content_is_compressed_before_it_is_encrypted() -> None:
    """Postgres compresses a large plain value but not ciphertext, so a sealed document
    would store several times its plain size."""
    from server.core.seal import seal, unseal

    text = "## A heading\n\nA paragraph of a document, as markdown. " * 2000
    sealed = seal({"content": text}, KEY)
    assert len(sealed) < len(text) // 10
    assert unseal(sealed, KEY) == {"content": text}


def test_a_reader_opens_a_sealed_row() -> None:
    assert open_row(seal_row(ROW, KEY), KEY) == ROW
    assert pg_memory.decode_stored(seal_row(ROW, KEY), KEY) == pg_memory.decode_row(ROW)
    head = pg_memory.decode_head(_head(seal_row(ROW, KEY), KEY))
    assert {c: head[c] for c in ROW if c != "updated_at"} == {
        c: v for c, v in ROW.items() if c != "updated_at"
    }
    assert (head["memory_id"], head["version"]) == (str(MEMORY_ID), 7)


def test_a_row_without_its_key_under_another_or_stored_plain_is_refused() -> None:
    sealed = seal_row(ROW, KEY)
    with pytest.raises(RuntimeError, match="without its content key"):
        pg_memory.decode_stored(sealed, None)
    with pytest.raises(RuntimeError, match="without its content key"):
        pg_memory.decode_head(_head(sealed))
    with pytest.raises(InvalidTag):
        open_row(sealed, os.urandom(32))
    # The boot seals every row stored plain before anything serves: no reader serves one.
    with pytest.raises(KeyError):
        open_row(ROW, KEY)


# A test of whether a stored value is sealed: Python's membership test on the ciphertext's
# field, a lookup that tolerates its absence, or SQL's key test on it.
_SEALED_TEST = re.compile(
    r"\bSEALED\s+(not\s+)?in\b|get\(SEALED|pop\(SEALED,|\?\s*'(enc|\{SEALED\})'"
)


def test_no_reader_asks_whether_a_row_is_sealed() -> None:
    """Every writer seals and the boot seals the rows stored plain, so readers know one form.
    The boot's walk (`content_keys._plain_rows`) alone tells a plain row from a sealed one."""
    found = {
        f"{path.relative_to(ROOT)}:{n}"
        for path in (ROOT / "server").rglob("*.py")
        for n, line in enumerate(path.read_text().splitlines(), 1)
        if _SEALED_TEST.search(line)
    }
    assert {f.rsplit(":", 1)[0] for f in found} == {"server/core/content_keys.py"}, found
    assert len(found) == 1, found
    # Nor does a statement read a sealed field in SQL, from a memory row or a document's.
    sealed_fields = "|".join((*sealed_memory.CONTENT_FIELDS, "content", "description"))
    read = re.compile(rf"row\s*->>?\s*'({sealed_fields})'")
    readers = ("memory/store/pg_memory.py", "erasure/store/steps_pg.py", "erasure/store/exports.py")
    readers += ("knowledge/store/pg_documents.py", "knowledge/store/source_documents.py")
    for name in readers:
        text = (ROOT / "server" / name).read_text()
        assert not read.search(text), (name, read.search(text))


def test_a_redaction_stores_the_cleared_values_sealed() -> None:
    """The sealed fields are those a redaction clears; it lays them over each row sealed
    under the row's memory's key, read in the statement before, then its time and reason."""
    assert sealed_memory.CONTENT_FIELDS == tuple(SCRUBBED)
    assert open_row(seal_row(SCRUBBED, KEY), KEY) == SCRUBBED
    assert set(seal_row(SCRUBBED, KEY)) == {SEALED, VALUE_LEN}
    assert pg_memory._SCRUBBED.startswith(
        "row || (SELECT s.sealed FROM unnest($12::uuid[], $13::jsonb[]) AS s(id, sealed) "
    )
    assert pg_memory._SCRUBBED.endswith(
        "|| jsonb_build_object('redacted_at', $10::text, 'redaction_reason', $11::text)"
    )
    for where in (
        pg_memory._REDACTED_HEADS,
        f"{pg_memory._REDACTED} AND row IS NOT NULL",
        pg_memory._REDACTED_PAYLOADS,
    ):
        assert f"WHERE {where}" in pg_memory._SCRUBBED_KEYS


def test_the_boot_seals_a_redacted_row_with_its_rejection_reason_cleared() -> None:
    """An earlier build's redaction left the reason, which SQL cannot find once it is
    sealed; a reason on a row that is not redacted stays."""
    redacted = {**ROW, "redacted_at": "2026-01-02T00:00:00", "rejection_reason": "tea, wrong"}
    for table in (sealed_memory.HEADS, sealed_memory.REVISIONS):
        assert open_row(table.seal(redacted, KEY), KEY)["rejection_reason"] == ""
        kept = {**ROW, "rejection_reason": "tea, wrong"}
        assert open_row(table.seal(kept, KEY), KEY)["rejection_reason"] == "tea, wrong"


def test_value_len_is_the_longer_of_the_value_and_its_json() -> None:
    assert sealed_memory.value_len({"value": "ab", "value_json": "{}"}) == 2
    assert sealed_memory.value_len({"value": "", "value_json": '{"a": 1}'}) == 8
    assert sealed_memory.value_len({}) == 2  # value_json's default, '{}'


async def test_a_locked_read_selects_a_missing_key_again() -> None:
    """A head a row lock returned without its key gets it from a second statement; a
    keyed head sends none."""
    sent: list[tuple[Any, ...]] = []

    class _Fetch:
        async def fetch(self, sql: str, *args: Any) -> list[dict[str, Any]]:
            sent.append(args)
            return [{"content_key": KEY}]

    keyed = _head(seal_row(ROW, KEY), KEY)
    assert await pg_memory._with_keys(_Fetch(), [keyed]) == [keyed]
    assert sent == []
    unkeyed = _head(seal_row(ROW, KEY))
    heads = await pg_memory._with_keys(_Fetch(), [keyed, unkeyed])
    assert sent == [(["o"], ["n"], [MEMORY_ID])]
    assert [pg_memory.decode_head(h) for h in heads] == [pg_memory.decode_head(keyed)] * 2


class _Conn:
    """Records the page's statements and its transaction's begin and commit."""

    def __init__(self) -> None:
        self.log: list[str] = []

    @contextlib.asynccontextmanager
    async def transaction(self) -> AsyncIterator[None]:
        self.log.append("BEGIN")
        yield
        self.log.append("COMMIT")

    async def execute(self, sql: str, *args: Any) -> None:
        self.log.append(sql)
        if sql == steps_pg._DELETE_KEYS:
            assert args == ("o", ["n"], [MEMORY_ID])

    async def fetchval(self, sql: str, *args: Any) -> int:
        self.log.append(sql)
        return 0

    async def fetchrow(self, sql: str, *args: Any) -> dict[str, Any]:
        self.log.append(sql)
        return {"n": 1, "live": 1, "left_s": []}


async def test_an_erasure_page_deletes_the_keys_in_its_transaction_after_the_rows(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    class _Policy:
        async def lock_erasure(self, *_a: Any) -> None:
            return None

        async def lock_namespaces(self, *_a: Any) -> None:
            return None

    async def candidates(*_a: Any) -> tuple[list[Any], bool]:
        return [(("n", MEMORY_ID), 1)], True

    async def nothing(*_a: Any, **_k: Any) -> Any:
        return []

    monkeypatch.setattr(consent, "_policy", _Policy())
    monkeypatch.setattr(steps_pg, "_candidates", candidates)
    monkeypatch.setattr(steps_pg, "_earlier_run", nothing)
    monkeypatch.setattr(steps_pg, "_capture_history", nothing)
    monkeypatch.setattr(steps_pg.usage_counts, "apply", nothing)
    conn = _Conn()
    await steps_pg._erase_page(conn, "o", ["n"], None, 100)
    log = conn.log
    keys = log.index(steps_pg._DELETE_KEYS)
    heads = next(i for i, s in enumerate(log) if "DELETE FROM loom.memory_current" in s)
    revisions = next(i for i, s in enumerate(log) if "DELETE FROM loom.memory_revisions" in s)
    assert log[0] == "BEGIN" and log[-1] == "COMMIT"
    assert max(heads, revisions) < keys < len(log) - 1
    # Only a key no head or revision of the memory still holds.
    assert "NOT EXISTS (SELECT 1 FROM loom.memory_current" in steps_pg._DELETE_KEYS
    assert "NOT EXISTS (SELECT 1 FROM loom.memory_revisions" in steps_pg._DELETE_KEYS
