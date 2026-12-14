"""A stored memory row sealed under its content key (`server.memory.domain.content_keys`):
a reader serves the same row from a sealed and a plain one, refuses a sealed one read
without its key, and an erasure page deletes the keys in its transaction, after the
rows."""

from __future__ import annotations

import contextlib
import os
import uuid
from collections.abc import AsyncIterator
from typing import Any

import pytest
from cryptography.exceptions import InvalidTag

from server.erasure.store import consent, steps_pg
from server.memory.domain import content_keys
from server.memory.domain.content_keys import SEALED, VALUE_LEN, open_row, seal_row
from server.memory.store import pg_memory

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


def test_a_reader_returns_the_same_row_sealed_or_plain() -> None:
    assert open_row(seal_row(ROW, KEY), KEY) == ROW
    assert open_row(ROW, None) == open_row(ROW, KEY) == ROW
    plain = pg_memory.decode_head(_head(ROW))
    assert pg_memory.decode_head(_head(seal_row(ROW, KEY), KEY)) == plain
    assert pg_memory.decode_row(seal_row(ROW, KEY), KEY) == pg_memory.decode_row(ROW)


def test_a_sealed_row_without_its_key_or_under_another_is_refused() -> None:
    sealed = seal_row(ROW, KEY)
    with pytest.raises(RuntimeError, match="without its content key"):
        pg_memory.decode_row(sealed)
    with pytest.raises(RuntimeError, match="without its content key"):
        pg_memory.decode_head(_head(sealed))
    with pytest.raises(InvalidTag):
        open_row(sealed, os.urandom(32))


def test_the_sealed_fields_are_the_fields_a_redaction_clears() -> None:
    assert set(content_keys.CONTENT_FIELDS) == set(pg_memory._SCRUB_VALUES)
    # The scrub drops the ciphertext with them, so the cleared values are what is served.
    assert f"- '{SEALED}' - '{VALUE_LEN}'" in pg_memory._SCRUBBED


def test_value_len_is_the_longer_of_the_value_and_its_json() -> None:
    assert content_keys.value_len({"value": "ab", "value_json": "{}"}) == 2
    assert content_keys.value_len({"value": "", "value_json": '{"a": 1}'}) == 8
    assert content_keys.value_len({}) == 2  # value_json's default, '{}'


async def test_a_locked_read_selects_a_missing_key_again() -> None:
    """A sealed head a row lock returned without its key gets it from a second statement;
    a plain or keyed head sends none."""
    sent: list[tuple[Any, ...]] = []

    class _Fetch:
        async def fetch(self, sql: str, *args: Any) -> list[dict[str, Any]]:
            sent.append(args)
            return [{"content_key": KEY}]

    plain, keyed = _head(ROW), _head(seal_row(ROW, KEY), KEY)
    assert await pg_memory._with_keys(_Fetch(), [plain, keyed]) == [plain, keyed]
    assert sent == []
    unkeyed = _head(seal_row(ROW, KEY))
    heads = await pg_memory._with_keys(_Fetch(), [plain, unkeyed])
    assert sent == [(["o"], ["n"], [MEMORY_ID])]
    assert [pg_memory.decode_head(h) for h in heads] == [pg_memory.decode_head(plain)] * 2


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
        if sql == steps_pg.DELETE_CONTENT_KEYS_SQL:
            assert args == ("o", ["n"], [MEMORY_ID])

    async def fetchval(self, sql: str, *args: Any) -> int:
        self.log.append(sql)
        return 0

    async def fetchrow(self, sql: str, *args: Any) -> dict[str, Any]:
        self.log.append(sql)
        return {"n": 1, "live": 1, "left_s": []}

    async def cursor(self, sql: str, *args: Any) -> AsyncIterator[Any]:
        """No held write in the scope (`steps_pg._erase_held`)."""
        self.log.append(sql)
        for row in ():
            yield row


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
    keys = log.index(steps_pg.DELETE_CONTENT_KEYS_SQL)
    heads = next(i for i, s in enumerate(log) if "DELETE FROM loom.memory_current" in s)
    revisions = next(i for i, s in enumerate(log) if "DELETE FROM loom.memory_revisions" in s)
    assert log[0] == "BEGIN" and log[-1] == "COMMIT"
    assert max(heads, revisions) < keys < len(log) - 1
    # Only a key no head or revision of the memory still holds.
    assert "NOT EXISTS (SELECT 1 FROM loom.memory_current" in steps_pg.DELETE_CONTENT_KEYS_SQL
    assert "NOT EXISTS (SELECT 1 FROM loom.memory_revisions" in steps_pg.DELETE_CONTENT_KEYS_SQL
