"""Which writes are held, and what a held write answers (server/memory/app/held_writes.py).

The hold's storage, replay, bounds, erasure and redaction run against Postgres in
tests/integration/test_pg_held_writes.py; these pin the choice of what is held, the
answer's shape and the reads' authorization, without a database.
"""

from __future__ import annotations

import asyncio
import contextlib
import dataclasses
import inspect
import json
import types
import uuid
from collections.abc import Sequence
from datetime import UTC, datetime
from typing import Any
from unittest.mock import AsyncMock

import asyncpg
import pytest
from fastapi import HTTPException

import server.memory.app.write as write_mod
import server.memory.store as memory_repo
from server.auth.context import current_auth_var, set_current_auth
from server.auth.jwt import AuthInfo, SigningAuthority
from server.code.app import member_writes
from server.core import idempotency, instances, pg
from server.core.errors import ProviderUnavailableError, ValidationError
from server.core.hashing import sha256_value
from server.core.pg import PostgresUnavailableError
from server.core.secrets_at_rest import unseal
from server.erasure.app import handlers as erasure_handlers
from server.erasure.store import exports as erasure_exports
from server.identity.domain.read_scope import ReadFilters
from server.memory.api.models_bulk import MemoryBulkSetInput
from server.memory.api.models_crud import (
    MemoryClearInput,
    MemoryDeleteInput,
    MemoryGetInput,
    MemoryGetOutput,
    MemoryHeldStatusInput,
    MemoryHeldStatusOutput,
    MemorySetInput,
    MemorySetOutput,
    MemoryUpdateByIdInput,
)
from server.memory.api.ops_crud import memory_set, memory_update_by_id
from server.memory.app import (
    bulk_set,
    handlers,
    held_writes,
    id_namespace,
    pg_admission,
    provenance,
    scan_ceiling,
    set_commit,
    update,
)
from server.memory.app.bulk_rows import _BulkWriteState
from server.memory.domain import held_admission as held_domain
from server.memory.domain.value_shape import value_shape_advisories
from server.memory.store import (
    MemoryRow,
    lifecycle,
    pg_held,
    pg_held_admission,
    pg_memory,
    pg_publish,
    refusals,
    review_gate,
)
from server.memory.store.pg_memory import (
    AdmissionContendedError,
    AdmissionDeadlineError,
    ContendedBeforeCommitError,
    HeldForget,
    HeldKey,
)
from server.memory.store.rows import IDENTITY_COLUMNS
from server.observability import metrics
from server.observability.budget_shape import budget_shape_var, note_budget_shape
from server.operations.base import Role
from server.settings import Settings, settings
from server.settings._live import coerce
from server.workers import registry


def _input(**extra: Any) -> MemorySetInput:
    return MemorySetInput(
        org="o", namespace="n", agent="a", memory_key="k", value="the dog is Biscuit", **extra
    )


def _head(**fields: Any) -> MemoryRow:
    """A head of the key `_input` writes, `fields` laid over it."""
    row: dict[str, Any] = {
        "memory_id": "m",
        "org": "o",
        "namespace": "n",
        "agent": "a",
        "user_id": "-",
        "session_id": "-",
        "memory_key": "k",
        "memory_type": "semantic",
        "value": "v",
        "confidence": 1.0,
        "version": 3,
        "pinned": False,
        "created_at": datetime(2026, 9, 24, tzinfo=UTC),
        "expires_at": None,
    }
    return MemoryRow(**(row | fields))


@pytest.fixture
def counted(monkeypatch: pytest.MonkeyPatch) -> list[str]:
    calls: list[str] = []

    monkeypatch.setattr(metrics, "record_memory_write", lambda *, outcome: calls.append(outcome))
    return calls


@pytest.fixture
def holds(monkeypatch: pytest.MonkeyPatch) -> list[tuple[pg_held.HeldWrite, dict[str, Any]]]:
    """The Postgres authority on, `pg_held.hold` recording what it was asked to store."""
    stored: list[tuple[pg_held.HeldWrite, dict[str, Any]]] = []

    async def _hold(write: pg_held.HeldWrite, answer: dict[str, Any]) -> str | None:
        stored.append((write, dict(answer)))
        return "11111111-1111-1111-1111-111111111111"

    monkeypatch.setattr(pg, "enabled", lambda: True)
    monkeypatch.setattr(settings, "pg_held_writes_per_namespace", 10)
    monkeypatch.setattr(settings, "pg_held_writes_per_org", 100)
    monkeypatch.setattr(instances, "every_live_replica_at", _fleet_at_admission)
    monkeypatch.setattr(pg_held, "hold", _hold)
    return stored


def _fleet_at_admission(migration: int) -> bool:
    """Every live replica runs the admission's migration, and no later one."""
    return migration <= held_writes.ADMISSION_MIGRATION


def _failing(error: Exception) -> Any:
    async def _raise(_input: MemorySetInput, **_: Any) -> MemorySetOutput:
        raise error

    return _raise


@pytest.mark.parametrize(
    ("error", "reason"),
    [
        (AdmissionDeadlineError("busy"), "deadline"),
        (pg_admission.AdmissionBehindError("behind"), "deadline"),
        (ProviderUnavailableError("down"), "embedder_unreachable"),
    ],
)
async def test_the_op_holds_a_write_that_failed_on_its_deadline_or_its_embedder(
    monkeypatch: pytest.MonkeyPatch,
    holds: list[Any],
    counted: list[str],
    error: Exception,
    reason: str,
) -> None:
    monkeypatch.setattr(write_mod, "_handle_memory_set", _failing(error))
    out = await memory_set.handler(_input(user_id="u7", session_id="s9"))
    assert (out.admission, out.held_id, out.version) == (
        "held",
        "11111111-1111-1111-1111-111111111111",
        0,
    )
    [(write, answer)] = holds
    assert write.key == ("o", "n", "a", "u7", "s9", "k")
    assert (write.operation, write.reason) == ("memory.set", reason)
    assert write.request["value"] == "the dog is Biscuit"
    assert write.content_sha256 == out.content_sha256 != ""
    # The answer stored for a replay is the one given, its id included by the store.
    assert answer["admission"] == "held" and answer["memory_key"] == "k"
    assert counted == ["held"]


async def test_a_held_answer_carries_the_value_shape_advisories(
    monkeypatch: pytest.MonkeyPatch, holds: list[Any]
) -> None:
    """The advisory is about the value, so a held write earns it as a committed one does."""
    value = json.dumps(
        {"dog": "Biscuit", "owner": "the household", "breed": "beagle", "age": "four years"}
    )
    monkeypatch.setattr(write_mod, "_handle_memory_set", _failing(AdmissionDeadlineError("late")))
    input = MemorySetInput(org="o", namespace="n", agent="a", memory_key="k", value=value)
    out = await write_mod.handle_memory_set_op(input)
    assert out.admission == "held"
    assert out.advisories == value_shape_advisories(value, input.memory_type) != []
    # The answer the hold stores for a retry carries them too, once.
    assert holds[0][1]["advisories"] == out.advisories


@pytest.mark.parametrize(
    ("refusal", "outcome"),
    [
        (HTTPException(422, {"code": "VALIDATION_FAILED"}), "rejected"),
        (ValidationError("a value its writer deleted"), "error"),
        (PostgresUnavailableError("Postgres did not answer"), "error"),
        (RuntimeError("driver"), "error"),
    ],
)
async def test_a_hold_that_fails_counts_as_its_own_failure(
    monkeypatch: pytest.MonkeyPatch, counted: list[str], refusal: Exception, outcome: str
) -> None:
    """Counted as the write path counts the same failure of its commit."""

    async def _hold(*_: Any) -> None:
        raise refusal

    monkeypatch.setattr(pg, "enabled", lambda: True)
    monkeypatch.setattr(settings, "pg_held_writes_per_namespace", 10)
    monkeypatch.setattr(settings, "pg_held_writes_per_org", 100)
    monkeypatch.setattr(instances, "every_live_replica_at", _fleet_at_admission)
    monkeypatch.setattr(pg_held, "hold", _hold)
    monkeypatch.setattr(write_mod, "_handle_memory_set", _failing(ProviderUnavailableError()))
    with pytest.raises(type(refusal)):
        await write_mod.handle_memory_set_op(_input())
    assert counted == [outcome]


@pytest.mark.parametrize(
    ("declared", "trace", "stamped"),
    [(None, "", "asserted"), ("external", "", "external"), (None, "conversation:c1", "extracted")],
)
async def test_a_held_write_keeps_the_provenance_its_commit_would_stamp(
    monkeypatch: pytest.MonkeyPatch,
    holds: list[tuple[pg_held.HeldWrite, dict[str, Any]]],
    declared: str | None,
    trace: str,
    stamped: str,
) -> None:
    """The class from the op, a declared downgrade and the server's own trace, as
    `provenance.set_source_class` gives the commit; the actor and the claims from the
    token."""
    auth = AuthInfo(
        subject="writer-1",
        org="o",
        namespaces=("n",),
        roles=(Role.WRITER,),
        is_service_account=True,
        token_id="jti-1",
        signing_authority=SigningAuthority("issuer", "kid", "HS256", "sha256-of-the-signing-key"),
    )
    input = _input(source_class=declared)
    input._trace = trace
    monkeypatch.setattr(write_mod, "_handle_memory_set", _failing(ProviderUnavailableError()))
    token = current_auth_var.set(auth)
    try:
        await write_mod.handle_memory_set_op(input)
        actor = provenance.writer_actor()
    finally:
        current_auth_var.reset(token)
    [(write, _answer)] = holds
    assert write.source_class == provenance.set_source_class(input) == stamped
    assert write.actor == actor != ""

    sealed = write.principal.pop("signing_authority")
    assert write.principal == {
        k: v for k, v in dataclasses.asdict(auth).items() if k != "signing_authority"
    }
    # The key's identity is kept sealed, never as its fingerprint in the clear.
    assert "sha256-of-the-signing-key" not in sealed
    assert json.loads(unseal(pg_held.SIGNING_PURPOSE, sealed)) == {
        "issuer": "issuer",
        "kid": "kid",
        "algorithm": "HS256",
        "fingerprint": "sha256-of-the-signing-key",
    }
    assert write.principal["token_id"] == "jti-1"


async def test_an_in_process_caller_a_dry_run_and_a_conditional_set_are_never_held(
    monkeypatch: pytest.MonkeyPatch, holds: list[Any], counted: list[str]
) -> None:
    monkeypatch.setattr(write_mod, "_handle_memory_set", _failing(AdmissionDeadlineError("busy")))
    with pytest.raises(AdmissionDeadlineError):
        await write_mod.handle_memory_set(_input())  # an in-process caller needs its commit
    with pytest.raises(AdmissionDeadlineError):
        await write_mod.handle_memory_set_op(_input(dry_run=True))
    for condition in ("absent", "0" * 64):
        with pytest.raises(AdmissionDeadlineError):
            await write_mod.handle_memory_set_op(_input(if_match_sha256=condition))
    assert holds == []
    assert counted == ["error"] * 4


@pytest.mark.parametrize(
    "error",
    [
        RuntimeError("clickhouse"),
        # A head or a policy that moved, or rounds spent: another contention than the
        # deadline, which a later admission would meet again.
        AdmissionContendedError("kept changing"),
        ContendedBeforeCommitError("kept changing"),
    ],
)
async def test_any_other_failure_answers_its_own_error(
    monkeypatch: pytest.MonkeyPatch, holds: list[Any], error: Exception
) -> None:
    monkeypatch.setattr(write_mod, "_handle_memory_set", _failing(error))
    with pytest.raises(type(error)):
        await write_mod.handle_memory_set_op(_input())
    assert holds == []


@pytest.mark.parametrize("unset", ["pg_held_writes_per_namespace", "pg_held_writes_per_org"])
async def test_with_a_bound_of_0_the_write_answers_its_own_error_and_nothing_is_held(
    monkeypatch: pytest.MonkeyPatch, holds: list[Any], unset: str
) -> None:
    """Either bound at 0 holds nothing: a set and a revision answer the error they failed
    with."""
    monkeypatch.setattr(settings, unset, 0)
    monkeypatch.setattr(write_mod, "_handle_memory_set", _failing(ProviderUnavailableError()))
    with pytest.raises(ProviderUnavailableError):
        await write_mod.handle_memory_set_op(_input())
    head = _head()
    error = ProviderUnavailableError()
    with pytest.raises(ProviderUnavailableError) as raised:
        await held_writes.hold_update_by_id(
            MemoryUpdateByIdInput(org="o", memory_id="m", value="new"), head, error
        )
    assert raised.value is error
    assert holds == []


@pytest.mark.parametrize("value", [{"x": float("nan")}, [float("inf")], float("-inf")])
async def test_a_value_its_json_would_not_keep_is_not_held(holds: list[Any], value: Any) -> None:
    """A NaN or an infinity reads back as null: the held request would not be the write
    its hash names, so the write answers its own error."""

    error = ProviderUnavailableError()
    with pytest.raises(ProviderUnavailableError) as raised:
        await held_writes.hold_set(_input().model_copy(update={"value": value}), error)
    assert raised.value is error
    head = _head()
    with pytest.raises(ProviderUnavailableError):
        await held_writes.hold_update_by_id(
            MemoryUpdateByIdInput(org="o", memory_id="m", value=value), head, error
        )
    assert holds == []


async def test_a_request_with_a_nan_in_another_field_is_not_held(holds: list[Any]) -> None:
    error = ProviderUnavailableError()
    with pytest.raises(ProviderUnavailableError):
        await held_writes.hold_set(_input().model_copy(update={"confidence": float("nan")}), error)
    assert holds == []


async def test_a_request_with_validity_dates_is_held_as_json_text(holds: list[Any]) -> None:
    """`valid_at` and `valid_to`, which JSON has no type for, are stored as text that reads
    back as the same dates."""
    write_in = _input(
        valid_at=datetime(2030, 1, 1, tzinfo=UTC), valid_to=datetime(2031, 1, 1, tzinfo=UTC)
    )
    await held_writes.hold_set(write_in, ProviderUnavailableError())
    [(write, _answer)] = holds
    assert json.loads(json.dumps(write.request)) == write.request
    assert MemorySetInput.model_validate(write.request) == write_in


@pytest.mark.parametrize(
    "error", [ProviderUnavailableError("down"), AdmissionDeadlineError("busy")]
)
async def test_a_write_the_store_does_not_hold_answers_its_own_error(
    monkeypatch: pytest.MonkeyPatch, holds: list[Any], counted: list[str], error: Exception
) -> None:
    """Past a bound, or over a head that moved, `pg_held.hold` stores nothing."""

    async def _full(_write: Any, _answer: Any) -> None:
        return None

    monkeypatch.setattr(pg_held, "hold", _full)
    monkeypatch.setattr(write_mod, "_handle_memory_set", _failing(error))
    with pytest.raises(type(error)) as raised:
        await write_mod.handle_memory_set_op(_input())
    assert raised.value is error
    assert counted == ["error"]


class _DownEmbedder:
    model_name = "down"
    dim = 4

    async def embed_many(self, _texts: list[str]) -> list[list[float]]:
        raise ProviderUnavailableError("did not answer", provider="openai", model="down")


@pytest.mark.parametrize("key_text", ["", "the key"])
async def test_an_update_whose_embedder_is_down_raises_its_error(key_text: str) -> None:
    with pytest.raises(ProviderUnavailableError):
        await update._embed_value_and_key(_DownEmbedder(), "the value", key_text)


@pytest.mark.parametrize("memory_key", ["k", "a key with words"])
async def test_a_set_whose_embedder_is_down_raises_its_error(memory_key: str) -> None:
    w = types.SimpleNamespace(input=_input().model_copy(update={"memory_key": memory_key}))
    w.serialized_value = "the dog is Biscuit"
    w.existing = None  # a new key: the embed request carries no replaced text
    with pytest.raises(ProviderUnavailableError):
        await set_commit._set_embed(w, _DownEmbedder())  # type: ignore[arg-type]


async def test_only_the_update_by_id_op_holds_a_revision(
    monkeypatch: pytest.MonkeyPatch, holds: list[tuple[pg_held.HeldWrite, dict[str, Any]]]
) -> None:
    """The op holds an unconditional update of the value; an in-process caller (the
    decision pass), a conditional update and one sending no value get the error."""

    head = _head(
        user_id="u",
        session_id="-",
        actor="",
        source_class="asserted",
        version=7,
    )

    async def _namespace(*_a: Any, **_k: Any) -> str:
        return "n"

    async def _by_id(*_a: Any, **_k: Any) -> Any:
        return head

    async def _down(*_a: Any, **_k: Any) -> Any:
        raise ProviderUnavailableError("down")

    monkeypatch.setattr(update, "get_client", lambda: None)
    monkeypatch.setattr(id_namespace, "namespace_for_id", _namespace)
    monkeypatch.setattr(memory_repo, "get_by_id", _by_id)
    monkeypatch.setattr(update, "_update_live_row", _down)
    input = MemoryUpdateByIdInput(org="o", memory_id="m", value="new")
    with pytest.raises(ProviderUnavailableError):
        await update.handle_memory_update_by_id(input)
    assert holds == []
    out = await memory_update_by_id.handler(input)
    assert (out.admission, out.updated) == ("held", False)
    assert [w.over_version for w, _ in holds] == [7]
    for unheld in ({"if_match_sha256": "x"}, {"value": None, "tags": ["t"]}):
        with pytest.raises(ProviderUnavailableError):
            await memory_update_by_id.handler(input.model_copy(update=unheld))
    assert len(holds) == 1

    # An update whose op committed a revision before it failed is not held either.
    async def _committed_then_down(*_a: Any, **_k: Any) -> Any:
        pg_publish._watch.get().committed = True  # type: ignore[union-attr]
        raise ProviderUnavailableError("down")

    monkeypatch.setattr(update, "_update_live_row", _committed_then_down)
    with pytest.raises(ProviderUnavailableError):
        await memory_update_by_id.handler(input)
    assert len(holds) == 1


async def test_an_embedder_outage_answers_503_provider_unavailable_with_nothing_held(
    monkeypatch: pytest.MonkeyPatch, counted: list[str]
) -> None:
    monkeypatch.setattr(pg, "enabled", lambda: False)
    monkeypatch.setattr(write_mod, "_handle_memory_set", _failing(ProviderUnavailableError()))
    with pytest.raises(ProviderUnavailableError) as raised:
        await memory_set.handler(_input())
    assert (raised.value.status_code, raised.value.code) == (503, "PROVIDER_UNAVAILABLE")
    assert counted == ["error"]


async def test_a_key_postgres_cannot_store_reads_and_forgets_nothing(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A NUL in the org or key names no held write: forget, status and the newest held
    write answer without a statement."""

    def _no_statement(*_a: Any, **_k: Any) -> Any:
        raise AssertionError("no statement for a key Postgres cannot store")

    monkeypatch.setattr(pg, "transaction", _no_statement)
    monkeypatch.setattr(pg, "fetchrow", _no_statement)
    monkeypatch.setattr(pg, "fetch", _no_statement)
    monkeypatch.setattr(pg, "fetchval", _no_statement)
    await pg_held.forget(HeldKey("o", "n", "k\x00", "-", None))
    assert await pg_held.status("o\x00", "11111111-1111-1111-1111-111111111111") is None
    assert await pg_held.newest_held(HeldKey("o", "n", "k\x00", "-", "-")) is None


async def test_the_newest_held_write_is_the_last_the_admission_takes(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Two writes held at one instant: the newest is the one with the greater `held_id`, the
    one the admission commits last."""
    seen: list[tuple[str, tuple[Any, ...]]] = []

    async def _fetchrow(sql: str, *args: Any) -> None:
        seen.append((sql, args))

    monkeypatch.setattr(pg, "fetchrow", _fetchrow)
    key = HeldKey("o", "n", "k", "u", None)
    assert await pg_held.newest_held(key) is None
    [(sql, args)] = seen
    assert sql.endswith("ORDER BY held_at DESC, held_id DESC LIMIT 1")
    assert args == tuple(key)


async def test_a_pin_is_never_held(monkeypatch: pytest.MonkeyPatch, holds: list[Any]) -> None:
    """Neither `memory.pin` nor a `memory.set` that pins, which is the same write."""
    monkeypatch.setattr(write_mod, "_handle_memory_set", _failing(ProviderUnavailableError()))
    with pytest.raises(ProviderUnavailableError):
        await handlers.handle_memory_pin(_input())
    with pytest.raises(ProviderUnavailableError):
        await write_mod.handle_memory_set_op(_input(pinned=True))
    assert holds == []


def test_a_claim_belongs_to_its_own_operation() -> None:
    idempotency._bound.set(("o", "key", 3))
    idempotency._bound_op.set("memory.update_by_id")
    try:
        assert idempotency.claim_of("memory.update_by_id") == ("o", "key", 3)
        assert idempotency.claim_of("memory.set") is None
    finally:
        idempotency.unbind()


_ROW = {
    "held_id": "h",
    "namespace": "n",
    "user_id": "u",
    "session_id": "-",
    "memory_key": "k",
    "operation": "memory.set",
    "content_sha256": "s",
    "reason": "deadline",
    "held_at": datetime(2026, 1, 1, tzinfo=UTC),
    "verdict": "held",
    "verdict_at": None,
    "revision": None,
    "detail": "",
}


@pytest.mark.parametrize(
    ("in_namespace", "in_read_scope", "found"),
    [(True, True, True), (False, True, False), (True, False, False), (False, False, False)],
)
async def test_held_status_answers_a_write_outside_the_callers_reach_as_none(
    monkeypatch: pytest.MonkeyPatch,
    in_namespace: bool,
    in_read_scope: bool,
    found: bool,
) -> None:
    async def _row(_org: str, _held_id: str) -> dict[str, Any]:
        return _ROW

    asked: list[tuple[Any, ...]] = []

    async def _reach(*args: Any) -> bool:
        asked.append(args)
        return in_namespace

    def _read_scope(*args: Any) -> bool:
        asked.append(args)
        return in_read_scope

    monkeypatch.setattr(pg, "enabled", lambda: True)
    monkeypatch.setattr(pg_held, "status", _row)
    monkeypatch.setattr(held_writes, "row_in_scope", _reach)
    monkeypatch.setattr(held_writes, "request_scope", lambda: "the scope")
    monkeypatch.setattr(held_writes, "row_in_read_scope", _read_scope)
    out = await held_writes.handle_memory_held_status(MemoryHeldStatusInput(org="o", held_id="h"))
    assert out.found is found
    # Viewer of the row's namespace, then the reader's scope over its user and session.
    expected = [("o", "n", Role.VIEWER), ("the scope", "u", "-")]
    assert asked == expected[: 1 if not in_namespace else 2]
    if found:
        assert (out.status, out.memory_key, out.version) == ("held", "k", 0)
    else:
        assert out.model_dump() == MemoryHeldStatusOutput(found=False).model_dump()


async def test_held_status_names_the_revision_a_write_was_admitted_as(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """And reads nothing without the Postgres authority."""
    admitted = {**_ROW, "verdict": "admitted", "revision": {"memory_id": "m1", "version": 7}}

    async def _row(_org: str, _held_id: str) -> dict[str, Any]:
        return admitted

    async def _reach(*_a: Any, **_k: Any) -> bool:
        return True

    monkeypatch.setattr(pg_held, "status", _row)
    monkeypatch.setattr(held_writes, "row_in_scope", _reach)
    monkeypatch.setattr(held_writes, "request_scope", lambda: None)
    monkeypatch.setattr(held_writes, "row_in_read_scope", lambda *_a: True)
    input = MemoryHeldStatusInput(org="o", held_id="h")
    monkeypatch.setattr(pg, "enabled", lambda: True)
    out = await held_writes.handle_memory_held_status(input)
    assert (out.status, out.memory_id, out.version) == ("admitted", "m1", 7)
    monkeypatch.setattr(pg, "enabled", lambda: False)
    assert (await held_writes.handle_memory_held_status(input)).found is False


async def test_a_held_revision_names_the_head_it_read(
    holds: list[tuple[pg_held.HeldWrite, dict[str, Any]]],
) -> None:
    """Held under the head's key and version, with the head's writer as its actor (no
    token here) and the head's class, as the revision's commit would stamp them."""

    head = _head(
        user_id="u",
        session_id="s1",
        actor="service:w",
        source_class="derived",
        version=42,
    )
    out = await held_writes.hold_update_by_id(
        MemoryUpdateByIdInput(org="o", memory_id="m", value="new"), head, ProviderUnavailableError()
    )
    [(write, _answer)] = holds
    assert (write.key, write.over_version, write.operation) == (
        ("o", "n", "a", "u", "s1", "k"),
        42,
        "memory.update_by_id",
    )
    assert (write.actor, write.source_class) == ("service:w", "derived")
    assert write.content_sha256 == out.content_sha256 == sha256_value("new")
    assert (out.admission, out.updated) == ("held", False)

    # Under a token the actor is the reviser's, and the class stays the head's.

    reviser = AuthInfo(
        subject="reviser",
        org="o",
        namespaces=("n",),
        roles=(Role.WRITER,),
        is_service_account=True,
        token_id="tok-r",
    )
    set_current_auth(reviser)
    try:
        await held_writes.hold_update_by_id(
            MemoryUpdateByIdInput(org="o", memory_id="m", value="newer"),
            head,
            ProviderUnavailableError(),
        )
    finally:
        set_current_auth(None)
    revised = holds[1][0]
    assert revised.actor == "process:reviser"
    assert revised.source_class == "derived"
    # The reviser's claims, which the admission checks again.
    assert (revised.principal["subject"], revised.principal["token_id"]) == ("reviser", "tok-r")
    # A token of the root secret names no signing key, so none is sealed.
    assert revised.principal["signing_authority"] is None


@pytest.mark.parametrize(
    ("bound", "default"),
    [("pg_held_writes_per_namespace", 1000), ("pg_held_writes_per_org", 10000)],
)
def test_holding_is_on_by_default_and_a_bound_of_0_or_an_older_replica_turns_it_off(
    monkeypatch: pytest.MonkeyPatch, bound: str, default: int
) -> None:
    assert Settings.model_fields[bound].default == default
    for name in ("pg_held_writes_per_namespace", "pg_held_writes_per_org"):
        monkeypatch.setattr(settings, name, Settings.model_fields[name].default)
    monkeypatch.setattr(pg, "enabled", lambda: True)
    monkeypatch.setattr(instances, "every_live_replica_at", _fleet_at_admission)
    assert held_writes.holding()
    # A live replica one migration below, or a fleet not read: nothing is held.
    admission = held_writes.ADMISSION_MIGRATION
    monkeypatch.setattr(instances, "every_live_replica_at", lambda m: m < admission)
    assert not held_writes.holding()
    monkeypatch.setattr(instances, "every_live_replica_at", lambda _migration: False)
    assert not held_writes.holding()
    monkeypatch.setattr(instances, "every_live_replica_at", _fleet_at_admission)
    monkeypatch.setattr(settings, bound, coerce(Settings, bound, 0))
    assert not held_writes.holding()


async def test_a_verdict_still_stale_at_the_deadline_raises_the_holdable_error(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A `memory.set` whose verdict commits in its namespace keep making stale takes it
    again before its deadline, and once the deadline has come answers
    AdmissionDeadlineError, a contention a write is held on (`held_writes.HOLDABLE`)."""

    rounds: list[int] = []
    # The deadline is drawn at 0; the first stale verdict comes before it, the second after.
    clock = iter([0.0, 1.0, 5.0])

    async def _nothing(*_a: object, **_k: object) -> None:
        return None

    async def _generations(_w: object) -> dict[tuple[str, str], int]:
        return {("o", "n"): 1}

    async def _verdict(*_a: object) -> tuple[None, Any, list[Any], None]:
        return None, types.SimpleNamespace(verdict="clear"), [], None

    async def _stale(*_a: object) -> Any:
        rounds.append(1)
        raise set_commit.VerdictStale()

    monkeypatch.setattr(pg, "enabled", lambda: True)
    monkeypatch.setattr(settings, "pg_admission_deadline_ms", 3000)
    monkeypatch.setattr(write_mod, "time", types.SimpleNamespace(monotonic=lambda: next(clock)))
    for name in ("_set_prepare_value", "_set_check_if_match", "_set_embed"):
        monkeypatch.setattr(write_mod, name, _nothing)
    monkeypatch.setattr(write_mod, "_set_build_memory_row", lambda _w: None)
    monkeypatch.setattr(write_mod.codes_state, "refuse_width", _nothing)
    monkeypatch.setattr(write_mod, "get_embedder", lambda: types.SimpleNamespace(dim=2))
    monkeypatch.setattr(write_mod, "_verdict_generations", _generations)
    monkeypatch.setattr(write_mod, "_set_conflict_verdict", _verdict)
    monkeypatch.setattr(write_mod, "_set_dual_write", _stale)
    w = set_commit._SetWrite(
        input=MemorySetInput(org="o", namespace="n", agent="a", memory_key="k", value="v"),
        version=8,
        retyped_from="",
        existing=None,
        expires_at=None,
    )
    with pytest.raises(AdmissionDeadlineError) as raised:
        await write_mod._set_decided(w, None, None, None, review=False)
    assert len(rounds) == 2
    # Held writes off, the caller retries it as a contended write.
    assert (raised.value.status_code, raised.value.code) == (503, "ADMISSION_CONTENDED")


@pytest.mark.parametrize(
    ("key", "fields", "authority", "reads"),
    [
        ("k", None, True, 1),
        ("k", ["value"], True, 0),
        ("k", ["value", "held_version"], True, 1),
        ("chunk:k:0", None, True, 0),
        # Without the Postgres authority there is no held table.
        ("k", None, False, 0),
    ],
)
async def test_memory_get_reads_the_held_table_only_for_an_answer_that_shows_it(
    monkeypatch: pytest.MonkeyPatch,
    key: str,
    fields: list[str] | None,
    authority: bool,
    reads: int,
) -> None:
    asked: list[HeldKey] = []

    async def _newest(held: HeldKey) -> dict[str, Any]:
        asked.append(held)
        return {
            "held_id": "h",
            "held_at": datetime(2026, 1, 1, tzinfo=UTC),
            "content_sha256": "s",
            "operation": "memory.set",
        }

    async def _get(_input: Any) -> MemoryGetOutput:
        note_budget_shape("audited")
        return MemoryGetOutput(found=False)

    monkeypatch.setattr(pg, "enabled", lambda: authority)
    monkeypatch.setattr(pg_held, "newest_held", _newest)
    monkeypatch.setattr(handlers, "_handle_memory_get", _get)
    body: dict[str, Any] = {"org": "o", "namespace": "n", "agent": "a", "memory_key": key}
    if fields is not None:
        body["fields"] = fields
    budget_shape_var.set("")
    out = await handlers.handle_memory_get_op(MemoryGetInput(**body))
    assert asked == [HeldKey("o", "n", key, "-", None)] * reads
    # The read runs in the request's context: the budget shape it notes is the request's.
    assert budget_shape_var.get() == "audited"
    held = out.model_dump().get("held_version")
    assert (held or {}).get("held_id") == ("h" if reads else None)
    # An in-process reader (a profile, a procedure) never reads the held table.
    await handlers.handle_memory_get(MemoryGetInput(**body))
    assert len(asked) == reads


@pytest.mark.parametrize(
    ("scope", "sessions"), [("namespace", None), ("own_user", None), ("own_session", "s1")]
)
async def test_held_version_reads_the_sessions_a_delete_of_the_key_forgets(
    monkeypatch: pytest.MonkeyPatch, scope: str, sessions: str | None
) -> None:
    """Every session, as the get reads the user's head in any, or only its own for a token
    that reads its own session: the sessions `memory.delete` forgets the key's writes in."""
    asked: list[str | None] = []

    async def _newest(key: HeldKey) -> None:
        asked.append(key.session_id)

    async def _get(_input: Any) -> MemoryGetOutput:
        return MemoryGetOutput(found=False)

    filters = ReadFilters(scope=scope, user_id="-", session_id="s1")
    monkeypatch.setattr(pg, "enabled", lambda: True)
    monkeypatch.setattr(pg_held, "newest_held", _newest)
    monkeypatch.setattr(handlers, "_handle_memory_get", _get)
    monkeypatch.setattr(handlers, "request_scope", lambda: filters)
    body = {"org": "o", "namespace": "n", "agent": "a", "session_id": "s1", "memory_key": "k"}
    await handlers.handle_memory_get_op(MemoryGetInput(**body))
    assert asked == [sessions]
    assert handlers._own_session() == sessions  # what the delete forgets in


@pytest.mark.parametrize("instant", [{"version": 3}, {"as_of": "2026-01-01T00:00:00Z"}])
async def test_a_get_for_another_time_reads_no_held_write(
    monkeypatch: pytest.MonkeyPatch, instant: dict[str, Any]
) -> None:
    """A held write is of now: a read for another time shows none and reads nothing more."""

    async def _newest(_key: HeldKey) -> dict[str, Any]:
        raise AssertionError("no held lookup")

    async def _at(_input: Any, _instants: Any) -> MemoryGetOutput:
        return MemoryGetOutput(found=False)

    monkeypatch.setattr(pg, "enabled", lambda: True)
    monkeypatch.setattr(pg_held, "newest_held", _newest)
    monkeypatch.setattr(handlers, "_memory_get_at", _at)
    body = {"org": "o", "namespace": "n", "agent": "a", "memory_key": "k", **instant}
    out = await handlers.handle_memory_get_op(MemoryGetInput(**body))
    assert out.model_dump().get("held_version") is None


async def test_a_failed_held_lookup_fails_the_get_and_the_lookup_follows_the_read(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The lookup reads the same Postgres as the head: its failure fails the get. It runs
    after the read, so a get holds one pooled connection at a time, and a read that fails
    runs no lookup."""
    body = MemoryGetInput(org="o", namespace="n", agent="a", memory_key="k")
    monkeypatch.setattr(pg, "enabled", lambda: True)
    reading = False

    async def _down(_key: HeldKey) -> None:
        assert not reading
        raise PostgresUnavailableError("down")

    async def _found(_input: Any) -> MemoryGetOutput:
        nonlocal reading
        reading = True
        await asyncio.sleep(0)
        reading = False
        return MemoryGetOutput(found=False)

    monkeypatch.setattr(pg_held, "newest_held", _down)
    monkeypatch.setattr(handlers, "_handle_memory_get", _found)
    with pytest.raises(PostgresUnavailableError):
        await handlers.handle_memory_get_op(body)

    lookups: list[HeldKey] = []

    async def _lookup(key: HeldKey) -> None:
        lookups.append(key)

    async def _failing(_input: Any) -> MemoryGetOutput:
        raise PostgresUnavailableError("down")

    monkeypatch.setattr(pg_held, "newest_held", _lookup)
    monkeypatch.setattr(handlers, "_handle_memory_get", _failing)
    with pytest.raises(PostgresUnavailableError):
        await handlers.handle_memory_get_op(body)
    assert lookups == []


async def test_a_delete_of_a_key_nothing_is_held_to_takes_no_lock(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async def _none(*_a: Any) -> bool:
        return False

    def _no_transaction() -> Any:
        raise AssertionError("no transaction when nothing is held to the key")

    monkeypatch.setattr(pg, "fetchval", _none)
    monkeypatch.setattr(pg, "transaction", _no_transaction)
    await pg_held.forget(HeldKey("o", "n", "k", "-", None))


@pytest.mark.parametrize(
    ("memory_key", "value", "subject", "actor"),
    [
        ("k\x00", "v", "s", ""),
        ("k", "a NUL \x00 in the value", "s", ""),
        ("k", "\ud800", "s", ""),
        ("k", "v", "a NUL \x00 in a claim", ""),
        ("k", "v", "s", "a NUL \x00 in the actor"),
    ],
)
async def test_text_postgres_cannot_store_is_never_held(
    monkeypatch: pytest.MonkeyPatch,
    memory_key: str,
    value: str,
    subject: str,
    actor: str,
) -> None:
    """Refused before any statement: the write answers its own error, as its commit
    would refuse the text."""

    def _no_transaction() -> Any:
        raise AssertionError("no statement runs")

    monkeypatch.setattr(pg, "transaction", _no_transaction)
    write = pg_held.HeldWrite(
        key=("o", "n", "a", "-", "-", memory_key),
        operation="memory.set",
        request={"value": value},
        principal={"subject": subject},
        actor=actor,
        source_class="asserted",
        content_sha256="s",
        reason="deadline",
    )
    assert await pg_held.hold(write, {}) is None


@pytest.mark.parametrize("namespace", ["*", ""])
async def test_a_write_to_the_orgs_policy_scope_is_never_held(
    monkeypatch: pytest.MonkeyPatch, namespace: str
) -> None:
    """`*` and `''` name no memory namespace: the write answers its own error, as its
    commit would refuse the name."""

    def _no_transaction() -> Any:
        raise AssertionError("no statement runs")

    monkeypatch.setattr(pg, "transaction", _no_transaction)
    write = pg_held.HeldWrite(
        key=("o", namespace, "a", "-", "-", "k"),
        operation="memory.set",
        request={"value": "v"},
        principal={},
        actor="",
        source_class="asserted",
        content_sha256="s",
        reason="embedder_unreachable",
    )
    assert await pg_held.hold(write, {}) is None


def _hold_world(
    monkeypatch: pytest.MonkeyPatch,
    counts: dict[str, int],
    refused: Exception | None = None,
    *,
    no_turn: Exception | None = None,
    head: dict[str, Any] | None = None,
    raised: tuple[str, int] | None = None,
) -> list[str]:
    """A transaction that records what a hold does, in order, under `counts` held writes
    and the key's `head`; `no_turn` is what the wait for the org's turn raises, and
    `raised` the bound a live override sets, and to what, while the hold counts."""
    steps: list[str] = []

    class Conn:
        async def execute(self, sql: str, *args: Any) -> None:
            if sql == f"SELECT pg_advisory_xact_lock({pg_held._HOLD_LOCK})":
                assert args == ("o",)  # the org's turn
                if no_turn is not None:
                    raise no_turn
                steps.append("turn")
            elif "INSERT INTO loom.memory_held_writes" in sql:
                steps.append("stored")
            elif "FOR SHARE" in sql:
                steps.append("generation")

        async def fetchrow(self, sql: str, *args: Any) -> Any:
            if "count(*)" in sql:
                steps.append("bounds")
                if raised is not None:
                    monkeypatch.setattr(settings, *raised)
                # Each count stops at its LIMIT, as Postgres's does.
                return {"ns": min(counts["ns"], args[2]), "org": min(counts["org"], args[3])}
            if "memory_current" in sql:
                return head
            return None

    @contextlib.asynccontextmanager
    async def transaction() -> Any:
        yield Conn()

    async def bound(_conn: Any) -> None:
        return None

    async def lock(_conn: Any, rows: Any, **kw: Any) -> None:
        # The write's own scope: its namespace and its user, shared as a commit takes it, so
        # a hold in flight stops none of the user's commits in the org.
        assert rows == [{"org": "o", "namespace": "n", "user_id": "u"}]
        assert kw == {}
        steps.append("scope locks")

    async def check(_conn: Any, rows: Any, **_kw: Any) -> None:
        # The write's own key and text.
        assert [(r["user_id"], r["memory_key"], r["value"]) for r in rows] == [("u", "k", '"v"')]
        steps.append("refusals")
        if refused is not None:
            raise refused

    monkeypatch.setattr(pg, "transaction", transaction)
    monkeypatch.setattr(pg, "bound_lock_waits", bound)
    monkeypatch.setattr(refusals, "lock_postgres", lock)
    monkeypatch.setattr(refusals, "check_postgres", check)
    monkeypatch.setattr(idempotency, "claim_of", lambda _op: None)
    monkeypatch.setattr(settings, "pg_held_writes_per_namespace", 2)
    monkeypatch.setattr(settings, "pg_held_writes_per_org", 3)
    return steps


_HELD = pg_held.HeldWrite(
    key=("o", "n", "a", "u", "-", "k"),
    operation="memory.set",
    request={"value": "v"},
    principal={},
    actor="",
    source_class="asserted",
    content_sha256="s",
    reason="embedder_unreachable",
)


async def test_a_hold_takes_its_turn_the_scope_locks_and_the_refusal_check_before_storing(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The org's turn, then the scope's admission locks (an erasure's), then the refusal
    check and the bounds, then the namespace's generation, then the row."""
    steps = _hold_world(monkeypatch, {"ns": 1, "org": 2})
    assert await pg_held.hold(_HELD, {}) is not None
    assert steps == ["turn", "scope locks", "refusals", "bounds", "generation", "stored"]


async def test_text_an_erasure_refused_refuses_the_hold_and_stores_nothing(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    steps = _hold_world(monkeypatch, {"ns": 0, "org": 0}, refused=ValidationError("refused"))
    with pytest.raises(ValidationError):
        await pg_held.hold(_HELD, {})
    assert "stored" not in steps


@pytest.mark.parametrize("counts", [{"ns": 2, "org": 2}, {"ns": 0, "org": 3}])
async def test_a_hold_at_either_bound_stores_nothing(
    monkeypatch: pytest.MonkeyPatch, counts: dict[str, int]
) -> None:
    steps = _hold_world(monkeypatch, counts)
    assert await pg_held.hold(_HELD, {}) is None
    assert "stored" not in steps


@pytest.mark.parametrize(
    ("counts", "bound"),
    [
        ({"ns": 20, "org": 0}, "pg_held_writes_per_namespace"),
        ({"ns": 0, "org": 30}, "pg_held_writes_per_org"),
    ],
)
async def test_a_bound_raised_while_a_hold_counts_judges_it_by_the_bound_it_counted_to(
    monkeypatch: pytest.MonkeyPatch, counts: dict[str, int], bound: str
) -> None:
    """A namespace or an org already past its bound (2 and 3): the hold counts to the bound,
    and the bound raised to 10 meanwhile does not let it store another write."""
    steps = _hold_world(monkeypatch, counts, raised=(bound, 10))
    assert await pg_held.hold(_HELD, {}) is None
    assert "stored" not in steps


@pytest.mark.parametrize("error", [asyncpg.LockNotAvailableError, asyncpg.QueryCanceledError])
async def test_a_hold_whose_turn_does_not_come_stores_nothing(
    monkeypatch: pytest.MonkeyPatch, error: type[Exception]
) -> None:
    steps = _hold_world(monkeypatch, {"ns": 0, "org": 0}, no_turn=error("lock timeout"))
    assert await pg_held.hold(_HELD, {}) is None
    assert steps == []


@pytest.mark.parametrize("head", [None, {"seq": 1, "memory_id": "m", "version": 4}])
async def test_a_held_revision_over_a_head_that_moved_stores_nothing(
    monkeypatch: pytest.MonkeyPatch, head: dict[str, Any] | None
) -> None:
    """Held over version 3: a key with no head, or a head at another version, stores
    nothing, so the revision never overwrites a commit it did not read."""
    steps = _hold_world(monkeypatch, {"ns": 0, "org": 0}, head=head)
    assert await pg_held.hold(dataclasses.replace(_HELD, over_version=3), {}) is None
    assert "stored" not in steps
    steps = _hold_world(
        monkeypatch, {"ns": 0, "org": 0}, head={"seq": 1, "memory_id": "m", "version": 3}
    )
    assert await pg_held.hold(dataclasses.replace(_HELD, over_version=3), {}) is not None
    assert steps[-1] == "stored"


async def test_a_held_set_does_not_flag_the_scan_ceiling(
    monkeypatch: pytest.MonkeyPatch, holds: list[Any]
) -> None:
    """A held write adds no vector row, so it starts no count of the namespace's rows."""
    flagged: list[tuple[str, str]] = []
    monkeypatch.setattr(scan_ceiling, "flag_write", lambda org, ns: flagged.append((org, ns)))
    monkeypatch.setattr(write_mod, "_handle_memory_set", _failing(ProviderUnavailableError("down")))
    out = await write_mod.handle_memory_set_op(_input())
    assert out.admission == "held"
    assert flagged == []


async def test_a_held_id_that_is_not_a_uuid_names_no_held_write(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async def _no_read(*_: Any) -> None:
        raise AssertionError("an id that is not a uuid reaches Postgres")

    monkeypatch.setattr(pg, "fetchrow", _no_read)
    assert await pg_held.status("o", "not-a-uuid") is None


async def test_a_set_that_committed_before_it_failed_is_not_held(
    monkeypatch: pytest.MonkeyPatch, holds: list[Any], counted: list[str]
) -> None:
    """A holdable failure after the op committed a revision (a step after the commit)
    answers its own error: holding it would store a committed write a second time."""

    async def _commit_versions(*_: Any, **__: Any) -> Any:
        return types.SimpleNamespace(admitted_held=False)

    monkeypatch.setattr(pg_memory, "commit_versions", _commit_versions)
    monkeypatch.setattr(pg_publish, "_writer", lambda: "service:w")

    async def _commits_then_fails(_input: MemorySetInput, **_: Any) -> MemorySetOutput:
        await pg_publish.commit([])
        raise ProviderUnavailableError("down after the commit")

    monkeypatch.setattr(write_mod, "_handle_memory_set", _commits_then_fails)
    with pytest.raises(ProviderUnavailableError):
        await write_mod.handle_memory_set_op(_input())
    assert holds == []

    # A commit made in a task the op started is the op's too.
    async def _commits_in_a_task_then_fails(_input: MemorySetInput, **_: Any) -> MemorySetOutput:
        await asyncio.create_task(pg_publish.commit([]))
        raise ProviderUnavailableError("down after the commit")

    monkeypatch.setattr(write_mod, "_handle_memory_set", _commits_in_a_task_then_fails)
    with pytest.raises(ProviderUnavailableError):
        await write_mod.handle_memory_set_op(_input())
    assert holds == []
    assert counted == ["error", "error"]
    # The watch ends with the op: a later op's holdable failure is held.
    monkeypatch.setattr(write_mod, "_handle_memory_set", _failing(ProviderUnavailableError()))
    assert (await write_mod.handle_memory_set_op(_input())).admission == "held"


@pytest.mark.parametrize(("member", "actor"), [(True, "member-a"), (False, None)])
async def test_a_code_members_delete_names_its_actor_to_the_held_writes_it_supersedes(
    monkeypatch: pytest.MonkeyPatch, member: bool, actor: str | None
) -> None:
    asked: list[Any] = []

    async def _forget(_key: HeldKey, *, actor: str | None) -> None:
        asked.append(actor)

    async def _no_head(*_: Any, **__: Any) -> None:
        return None

    monkeypatch.setattr(pg, "enabled", lambda: True)
    monkeypatch.setattr(pg_held, "forget", _forget)
    monkeypatch.setattr("server.memory.store.get_by_key", _no_head)
    monkeypatch.setattr(handlers, "writer_actor", lambda: "member-a")
    token = member_writes._member_write.set(member)
    try:
        body = MemoryDeleteInput(org="o", namespace="code-n", agent="a", memory_key="k")
        await handlers.handle_memory_delete(body)
        assert handlers._member_actor() == actor
    finally:
        member_writes._member_write.reset(token)
    assert asked == [actor]


@pytest.mark.parametrize(("expected_version", "forgets"), [(None, True), (7, False)])
async def test_a_versioned_delete_that_finds_no_head_leaves_the_held_writes(
    monkeypatch: pytest.MonkeyPatch, expected_version: int | None, forgets: bool
) -> None:
    """memory.apply deletes the row it resolved, at its version; once that row is gone, the
    key's held writes are not what it named."""
    asked: list[Any] = []

    async def _forget(key: HeldKey, **_: Any) -> None:
        asked.append(key)

    async def _no_head(*_: Any, **__: Any) -> None:
        return None

    monkeypatch.setattr(pg, "enabled", lambda: True)
    monkeypatch.setattr(pg_held, "forget", _forget)
    monkeypatch.setattr("server.memory.store.get_by_key", _no_head)
    body = MemoryDeleteInput(org="o", namespace="n", agent="a", memory_key="k")
    out = await handlers.handle_memory_delete(body, expected_version=expected_version)
    assert not out.found
    assert asked == ([HeldKey("o", "n", "k", "-", None)] if forgets else [])


async def test_a_versioned_delete_of_the_version_it_finds_supersedes_no_held_write(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """memory.apply's delete of the head at the version it resolved tombstones that row
    alone: its commit carries no `HeldForget`, so the key's held writes stay held."""
    head = _head(version=7)
    forgets: list[HeldForget | None] = []

    async def by_key(*_: Any, **__: Any) -> MemoryRow:
        return head

    async def tombstone(existing: Any, *, forget_held: HeldForget | None = None, **_: Any) -> None:
        forgets.append(forget_held)
        raise _Stop

    monkeypatch.setattr("server.memory.store.get_by_key", by_key)
    monkeypatch.setattr(handlers, "_write_tombstone_row", tombstone)
    body = MemoryDeleteInput(org="o", namespace="n", agent="a", memory_key="k")
    with pytest.raises(_Stop):
        await handlers.handle_memory_delete(body, expected_version=7)
    assert forgets == [None]


async def test_a_delete_of_its_own_agents_head_supersedes_only_the_writes_held_to_it(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A head found under the deleter's own agent is the row it named, not the key: its
    commit supersedes the writes held to that head, not every agent's writes to the key."""
    forgets: list[HeldForget | None] = []

    async def by_key(*_: Any, **__: Any) -> MemoryRow:
        return _head()

    async def tombstone(existing: Any, *, forget_held: HeldForget | None = None, **_: Any) -> None:
        forgets.append(forget_held)
        raise _Stop

    monkeypatch.setattr("server.memory.store.get_by_key", by_key)
    monkeypatch.setattr(handlers, "_write_tombstone_row", tombstone)
    body = MemoryDeleteInput(org="o", namespace="n", agent="a", memory_key="k")
    with pytest.raises(_Stop):
        await handlers.handle_memory_delete(body)
    assert forgets == [HeldForget(head=("o", "n", "a", "-", "-", "k"), key=None, actor=None)]


@pytest.mark.parametrize("own_session", [False, True])
async def test_a_head_the_any_agent_lookup_finds_goes_with_the_keys_held_writes(
    monkeypatch: pytest.MonkeyPatch, own_session: bool
) -> None:
    """A delete names a key: when the head it deletes is another agent's, found by the
    any-agent lookup, its commit also supersedes every agent's writes held to the key, in
    the sessions the lookup reads (only its own for a token bound to its session)."""
    head = _head(agent="b", session_id="s1")
    forgets: list[HeldForget | None] = []

    async def by_key(identity: Any, key: str, **_: Any) -> MemoryRow | None:
        return head if identity.agent == "*" else None

    async def tombstone(existing: Any, *, forget_held: HeldForget | None = None, **_: Any) -> None:
        forgets.append(forget_held)
        raise _Stop

    scope = ReadFilters(
        scope="own_session" if own_session else "namespace", user_id="-", session_id="s1"
    )
    monkeypatch.setattr("server.memory.store.get_by_key", by_key)
    monkeypatch.setattr(handlers, "_write_tombstone_row", tombstone)
    monkeypatch.setattr(handlers, "request_scope", lambda: scope)
    body = MemoryDeleteInput(org="o", namespace="n", agent="a", session_id="s1", memory_key="k")
    with pytest.raises(_Stop):
        await handlers.handle_memory_delete(body)
    sessions = "s1" if own_session else None
    key = HeldKey("o", "n", "k", "-", sessions)
    assert forgets == [HeldForget(head=("o", "n", "b", "-", "s1", "k"), key=key, actor=None)]


async def test_a_delete_deletes_the_head_an_admission_committed_during_its_forget(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Both lookups miss, then an admission commits a write held to the key before the
    forget takes the user's lock: the delete reads the key again after the forget and
    tombstones the head that admission wrote, rather than answering that nothing was found."""
    admitted = _head(agent="b")
    heads: list[MemoryRow | None] = [None]
    forgets: list[HeldForget | None] = []

    async def by_key(*_: Any, **__: Any) -> MemoryRow | None:
        return heads[-1]

    async def forget_held(*_: Any) -> None:
        heads.append(admitted)  # the admission's commit, which the forget's lock waited for

    async def tombstone(existing: Any, *, forget_held: HeldForget | None = None, **_: Any) -> None:
        forgets.append(forget_held)
        raise _Stop

    monkeypatch.setattr(pg, "enabled", lambda: True)
    monkeypatch.setattr("server.memory.store.get_by_key", by_key)
    monkeypatch.setattr(handlers, "_forget_held_without_head", forget_held)
    monkeypatch.setattr(handlers, "_write_tombstone_row", tombstone)
    body = MemoryDeleteInput(org="o", namespace="n", agent="a", memory_key="k")
    with pytest.raises(_Stop):
        await handlers.handle_memory_delete(body)
    key = HeldKey("o", "n", "k", "-", None)
    assert forgets == [HeldForget(head=("o", "n", "b", "-", "-", "k"), key=key, actor=None)]


class _Stop(Exception):
    pass


class _Row(dict[str, Any]):
    """A head read by column, as a driver record, and by attribute, as a MemoryRow."""

    def __getattr__(self, name: str) -> Any:
        return self[name]


async def test_a_code_members_delete_of_its_head_names_its_actor_in_the_commit(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The tombstone's commit supersedes only the member's own held writes: the
    `HeldForget` it carries names the deleter's actor."""
    seen: list[Any] = []
    auth = AuthInfo(
        subject="sa:member-a",
        org="o",
        namespaces=("code-n",),
        roles=(Role.WRITER,),
        is_service_account=True,
    )
    token = current_auth_var.set(auth)
    member = member_writes._member_write.set(True)
    try:
        head = _Row(
            org="o",
            namespace="code-n",
            agent="a",
            user_id="-",
            session_id="-",
            memory_key="k",
            actor=provenance.writer_actor(),
            version=1,
        )

        async def _by_key(*_a: Any, **_k: Any) -> Any:
            return head

        async def _tombstone(_row: Any, **kw: Any) -> None:
            seen.append(kw["forget_held"])
            raise _Stop

        monkeypatch.setattr(memory_repo, "get_by_key", _by_key)
        monkeypatch.setattr(handlers._lock, "assert_unlocked", lambda *_a, **_k: None)
        monkeypatch.setattr(handlers, "version_over", lambda _row: 2)
        monkeypatch.setattr(handlers, "_write_tombstone_row", _tombstone)
        body = MemoryDeleteInput(org="o", namespace="code-n", agent="*", memory_key="k")
        with pytest.raises(_Stop):
            await handlers.handle_memory_delete(body)
    finally:
        member_writes._member_write.reset(member)
        current_auth_var.reset(token)
    [forget] = seen
    assert forget.actor == head.actor != ""
    assert forget.key == ("o", "code-n", "k", "-", None)


@pytest.mark.parametrize(("dry_run", "count"), [(True, 2), (False, 1)])
async def test_a_reseal_counts_only_the_rows_it_wrote(
    monkeypatch: pytest.MonkeyPatch, dry_run: bool, count: int
) -> None:
    """A row that changed between the reseal's read and its write is not written, so not
    counted; a dry run counts every row it would write. One neither root opens is named."""
    rows = [
        {"org": "o", "held_id": "a", "sealed": "old-a"},
        {"org": "o", "held_id": "b", "sealed": "old-b"},
        {"org": "o", "held_id": "c", "sealed": "lost"},
        {"org": "o", "held_id": "d", "sealed": "current"},
    ]
    written: list[str] = []

    async def _fetch(sql: str, *args: Any) -> list[dict[str, Any]]:
        return rows

    async def _execute(sql: str, *args: Any) -> str:
        written.append(args[1])
        return "UPDATE 1" if args[1] == "a" else "UPDATE 0"

    monkeypatch.setattr(pg, "fetch", _fetch)
    monkeypatch.setattr(pg, "execute", _execute)
    # "current" already opens with the current root: nothing to write, and not lost.
    monkeypatch.setattr(
        pg_held, "resealed", lambda purpose, v: None if v in ("lost", "current") else f"new-{v}"
    )
    monkeypatch.setattr(
        pg_held, "unseal", lambda purpose, v, *, warn: v if v == "current" else None
    )

    assert await pg_held.reseal_signing(dry_run=dry_run) == (count, ["o/c"])
    assert written == ([] if dry_run else ["a", "b"])


async def test_a_revision_the_store_does_not_hold_answers_its_own_error(
    holds: list[Any], monkeypatch: pytest.MonkeyPatch
) -> None:
    """Past a bound, or over a head that moved since its read, `pg_held.hold` stores
    nothing, and the update answers the error it failed with, not a held answer."""

    async def _full(_write: Any, _answer: Any) -> None:
        return None

    monkeypatch.setattr(pg_held, "hold", _full)
    head = _head(
        user_id="u",
        session_id="-",
        actor="service:w",
        source_class="derived",
        version=42,
    )
    error = ProviderUnavailableError()
    with pytest.raises(ProviderUnavailableError) as raised:
        await held_writes.hold_update_by_id(
            MemoryUpdateByIdInput(org="o", memory_id="m", value="new"), head, error
        )
    assert raised.value is error


@pytest.mark.parametrize("held", [True, False])
@pytest.mark.parametrize("actor", [None, "member-a"])
async def test_a_deletes_commit_supersedes_only_the_actors_held_writes(
    monkeypatch: pytest.MonkeyPatch, actor: str | None, held: bool
) -> None:
    """The tombstone's commit, from `_write_tombstone_row` through `pg_publish.commit` to
    `commit_versions`: a read before the transaction says whether a write is held to the
    key, and only when one is does the commit, which takes the user's lock exclusively,
    supersede, after its write, holding the generation row as a redaction and an erasure
    page do when they reach held writes. The deleter's actor is in the read and both
    statements, so a code namespace's member supersedes only the writes it held; any other
    delete names no actor."""
    # Naive UTC, as a head reads back from the store.
    head = _head(memory_id="00000000-0000-0000-0000-000000000001", created_at=datetime(2026, 9, 24))
    stored = pg_memory.encode_row(head.model_dump())
    calls: list[tuple[str, tuple[Any, ...]]] = []

    class _Committed(Exception):
        """The commit's transaction ended."""

    class _Conn:
        async def execute(self, sql: str, *args: Any) -> str:
            calls.append((sql, args))
            return ""

        async def executemany(self, sql: str, args: Any) -> None:
            calls.append((sql, ()))

        async def fetchval(self, sql: str, *args: Any) -> bool:
            calls.append((sql, args))
            return "pg_try_advisory" in sql  # the try-locks taken, nothing erased

        async def fetch(self, sql: str, *args: Any) -> list[dict[str, Any]]:
            calls.append((sql, args))
            if sql == pg_memory._JUDGE:
                return [
                    {**stored, "content_sha256": "", "row": stored, "seq": 5, "generations": [5]}
                ]
            if sql == pg_memory._WRITE:
                return [{"written": True, "idempotency_held": False, "org": None}]
            return []

    @contextlib.asynccontextmanager
    async def _transaction() -> Any:
        calls.append(("BEGIN", ()))
        yield _Conn()
        raise _Committed

    async def _no_rules(*_: Any, **__: Any) -> dict[Any, Any]:
        return {}

    async def _any_held(sql: str, *args: Any) -> bool:
        calls.append((sql, args))
        return held

    monkeypatch.setattr(pg, "enabled", lambda: True)
    monkeypatch.setattr(pg, "transaction", _transaction)
    monkeypatch.setattr(pg, "fetchval", _any_held)
    monkeypatch.setattr(handlers, "get_client", lambda: None)
    monkeypatch.setattr(pg_publish, "_writer", lambda: "service:w")
    monkeypatch.setattr(review_gate, "orgs_asked", lambda *_a, **_k: [])
    monkeypatch.setattr(review_gate, "rules_for", _no_rules)
    forget = pg_memory.HeldForget(
        head=("o", "n", "a", "-", "-", "k"),
        key=pg_memory.HeldKey("o", "n", "k", "-", None),
        actor=actor,
    )
    with pytest.raises(_Committed):
        await handlers._write_tombstone_row(head, version=4, refuse_value=True, forget_held=forget)
    sqls = [sql for sql, _ in calls]
    exclusive = "SELECT pg_advisory_xact_lock(hashtextextended($1, 0))"
    assert exclusive in sqls  # the user's lock, as a forgetting commit takes it
    assert [a for sql, a in calls if sql == pg_memory.ANY_HELD] == [
        ("o", "n", "k", "-", None, actor)
    ]
    assert sqls.index(pg_memory.ANY_HELD) < sqls.index("BEGIN") < sqls.index(exclusive)
    statements = [
        (sql, a) for sql, a in calls if sql in (pg_memory.SUPERSEDE_HELD, pg_memory.FORGET_HELD)
    ]
    if not held:
        assert statements == []
        return
    assert [sql for sql, _ in statements] == [pg_memory.SUPERSEDE_HELD, pg_memory.FORGET_HELD]
    assert [a[-1] for _, a in statements] == [actor, actor]
    assert sqls.index(pg_memory._WRITE) < sqls.index(pg_memory.SUPERSEDE_HELD)


async def test_a_commit_that_supersedes_held_writes_takes_the_users_lock_exclusively(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Superseding held writes needs the user's lock a forget takes: a commit given held
    writes to supersede takes it exclusively, whether or not it refuses its own values, so
    no write of the user is held while it runs."""
    row = {"org": "o", "namespace": "n", "agent": "a", "user_id": "u", "session_id": "-"}
    row |= {"memory_key": "k", "memory_id": "00000000-0000-0000-0000-000000000002", "version": 2}
    sent: list[str] = []

    class _Conn:
        async def execute(self, sql: str, *args: Any) -> None:
            sent.append(sql)

        async def fetch(self, sql: str, *args: Any) -> list[dict[str, Any]]:
            sent.append(sql)
            if sql == pg_memory._JUDGE:
                return [{"generations": [5], "row": None}]
            if sql == pg_memory._WRITE:
                return [{"written": True, "idempotency_held": False, "org": None}]
            return []

        async def fetchval(self, sql: str, *args: Any) -> bool:
            sent.append(sql)
            return "pg_try_advisory" in sql

    @contextlib.asynccontextmanager
    async def _transaction() -> Any:
        yield _Conn()

    monkeypatch.setattr(pg, "transaction", _transaction)
    forget = pg_memory.HeldForget(head=("o", "n", "a", "u", "-", "k"))
    await pg_memory.commit_versions([row], [{}], writer="human:test", rules={}, forget_held=forget)
    assert "SELECT pg_advisory_xact_lock(hashtextextended($1, 0))" in sent
    assert sent.index(pg_memory._WRITE) < sent.index(pg_memory.SUPERSEDE_HELD)


_COMMIT_ROW = {"org": "o", "namespace": "n", "agent": "a", "user_id": "-", "session_id": "-"}
_COMMIT_ROW |= {"memory_key": "k", "version": 2}
_COMMIT_ROW["memory_id"] = "00000000-0000-0000-0000-000000000003"
# carry_base's statement, which moves the base of the writes held to a key.
_CARRY = "UPDATE loom.memory_held_writes h SET base_seq"


class _OverHead:
    """A commit's connection over a head of `_COMMIT_ROW`'s key at version 1 and seq 5 in
    each of `namespaces`, whose value hashes to `head_sha`, live unless `tombstoned`. Each
    judgement reads the next of `judged` as every namespace's generation; the generation
    rows hold `now`, which a lock of them reads and a write needs. Every statement is kept
    with its arguments, in the order sent."""

    def __init__(
        self,
        head_sha: str,
        judged: list[int],
        now: int,
        *,
        tombstoned: bool = False,
        namespaces: Sequence[str] = ("n",),
    ) -> None:
        head = {**_COMMIT_ROW, "version": 1, "content_sha256": head_sha}
        if tombstoned:
            head["tombstoned_at"] = datetime(2026, 1, 1, tzinfo=UTC)
        self.heads = [{**head, "namespace": ns} for ns in namespaces]
        self.namespaces = list(namespaces)
        self.judged, self.now = iter(judged), now
        self.sent: list[tuple[str, tuple[Any, ...]]] = []

    async def execute(self, sql: str, *args: Any) -> str:
        self.sent.append((sql, args))
        return ""

    async def fetchval(self, sql: str, *args: Any) -> bool:
        self.sent.append((sql, args))
        return "pg_try_advisory" in sql

    async def fetch(self, sql: str, *args: Any) -> list[dict[str, Any]]:
        self.sent.append((sql, args))
        if sql in (pg_memory._JUDGE, pg_memory._JUDGE_NOWAIT):
            generations = [next(self.judged)] * len(self.namespaces)
            stored = [pg_memory.encode_row(head) for head in self.heads]
            return [{**h, "row": h, "seq": 5, "generations": generations} for h in stored]
        if sql == pg_memory._LOCK_GENERATIONS:
            assert args == (["o"] * len(self.namespaces), self.namespaces)
            return [{"org": "o", "scope": ns, "generation": self.now} for ns in self.namespaces]
        if sql == pg_memory._WRITE:
            written = args[2] == [self.now] * len(self.namespaces)
            return [{"written": written, "idempotency_held": False, "org": None}]
        return []

    def index(self, prefix: str) -> int:
        """Where the first statement starting with `prefix` was sent."""
        return next(i for i, (sql, _) in enumerate(self.sent) if sql.startswith(prefix))


def _committing(monkeypatch: pytest.MonkeyPatch, conn: _OverHead) -> None:
    @contextlib.asynccontextmanager
    async def _transaction() -> Any:
        yield conn

    monkeypatch.setattr(pg, "transaction", _transaction)


def _recording(monkeypatch: pytest.MonkeyPatch) -> None:
    """`record_in_commit` sends a mark with the row's version and the seq it was given."""

    async def _record(c: Any, ticket: Any, row: Any, seq: int) -> None:
        c.sent.append(("record_in_commit", (int(row["version"]), seq)))

    monkeypatch.setattr(pg_held_admission, "record_in_commit", _record)


def _ticket(key: str, operation: str = "memory.set", memory_id: str | None = None) -> Any:
    """An admission's ticket for the held write of `key`, in `_COMMIT_ROW`'s scope."""
    return types.SimpleNamespace(
        key=("o", "n", "a", "-", "-", key), operation=operation, memory_id=memory_id
    )


def test_a_commit_locks_its_generation_rows_for_update_in_its_writes_order() -> None:
    """The lock a try takes before held writes is the one a hold's share lock waits for,
    taken in the order its write statement takes the rows, so two commits of several
    namespaces cannot deadlock on them."""
    order = "ORDER BY g.org, g.scope FOR UPDATE OF g"
    assert " ".join(pg_memory._LOCK_GENERATIONS.split()).endswith(order)
    assert order in " ".join(pg_memory._WRITE.split())


@pytest.mark.parametrize(
    ("head_sha", "commit", "carries"),
    [
        ("aa", {}, True),  # the head's value again: an unpin, a lock, a peer's conflict mark
        ("bb", {}, False),  # a new value supersedes the held writes
        ("aa", {"supersedes_held": [("o", "n", "a", "-", "-", "k")]}, False),  # a caller's set
        ("bb", {"carry_held": True}, True),  # a delete_version, the expiry sweep, a pipeline's
        ("aa", {"tombstoned": True}, False),  # a restore of the deleted value brings it back
        ("aa", {"tombstone": True}, False),  # a tombstone keeps the hash: memory.move's source
    ],
)
async def test_a_commit_takes_the_generation_row_before_the_held_writes_whose_base_it_moves(
    monkeypatch: pytest.MonkeyPatch, head_sha: str, commit: dict[str, Any], carries: bool
) -> None:
    """A commit that moves the base of its key's held writes to the head it writes takes the
    namespace's generation row first, as a hold takes it, so no write is held between the
    base it moves and that head, and moves the base to the seq it writes. A commit that
    moves none takes that row only in its write statement."""
    flags = dict(commit)
    conn = _OverHead(head_sha, judged=[5], now=5, tombstoned=flags.pop("tombstoned", False))
    _committing(monkeypatch, conn)
    row = {**_COMMIT_ROW, "content_sha256": "aa"}
    if flags.pop("tombstone", False):
        row["tombstoned_at"] = datetime(2026, 1, 1, tzinfo=UTC)
    await pg_memory.commit_versions([row], [{}], writer="human:test", rules={}, **flags)
    carried = [args for sql, args in conn.sent if sql.startswith(_CARRY)]
    if not carries:
        assert carried == []
        assert pg_memory._LOCK_GENERATIONS not in [sql for sql, _ in conn.sent]
        return
    assert carried == [(["o"], ["n"], ["a"], ["-"], ["-"], ["k"], [6], [2], None, None)]
    lock = conn.index(pg_memory._LOCK_GENERATIONS)
    assert lock < conn.index(_CARRY) < conn.index(pg_memory._WRITE)


async def test_a_commit_of_two_namespaces_locks_both_generation_rows_before_it_carries(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A commit across namespaces that carries in one of them, as an expiry pass does,
    locks every namespace's generation row it judged, so its write is the one it judged."""
    conn = _OverHead("aa", judged=[5], now=5, namespaces=["n", "n2"])
    _committing(monkeypatch, conn)
    kept = {**_COMMIT_ROW, "content_sha256": "aa"}
    changed = {**_COMMIT_ROW, "namespace": "n2", "content_sha256": "cc"}
    await pg_memory.commit_versions([kept, changed], [{}, {}], writer="human:test", rules={})
    carried = [args for sql, args in conn.sent if sql.startswith(_CARRY)]
    assert carried == [(["o"], ["n"], ["a"], ["-"], ["-"], ["k"], [6], [2], None, None)]
    assert conn.index(pg_memory._LOCK_GENERATIONS) < conn.index(_CARRY)


async def test_a_commit_whose_generation_moved_since_its_judgement_carries_on_its_next_try(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A commit that lands in the namespace between a try's judgement and its lock of the
    generation row leaves that try's seqs stale: it moves no base and its write misses. The
    next try judges again holding the row, as a commit of one namespace does after a miss,
    and moves the base to the seq it then writes."""
    conn = _OverHead("aa", judged=[5, 6], now=6)
    _committing(monkeypatch, conn)
    row = {**_COMMIT_ROW, "content_sha256": "aa"}
    await pg_memory.commit_versions([row], [{}], writer="human:test", rules={})
    assert [args[6] for sql, args in conn.sent if sql.startswith(_CARRY)] == [[7]]
    assert [args[2] for sql, args in conn.sent if sql == pg_memory._WRITE] == [[5], [6]]
    assert pg_memory._RETRY not in [sql for sql, _ in conn.sent]


async def test_an_admissions_commit_records_its_verdict_after_the_generation_row(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The commit that admits a held write records its verdict holding the namespace's
    generation row, as `settle` records one, and before its write; it answers that it did."""
    conn = _OverHead("bb", judged=[5], now=5)
    _committing(monkeypatch, conn)
    _recording(monkeypatch)
    row = {**_COMMIT_ROW, "content_sha256": "aa"}
    done = await pg_memory.commit_versions(
        [row], [{}], writer="human:test", rules={}, admitting=_ticket("k")
    )
    assert done.admitted_held
    lock = conn.index(pg_memory._LOCK_GENERATIONS)
    assert lock < conn.index("record_in_commit") < conn.index(pg_memory._WRITE)
    assert [a for sql, a in conn.sent if sql == "record_in_commit"] == [(2, 6)]


@pytest.mark.parametrize("newest_first", [True, False])
async def test_an_admissions_commit_of_two_rows_of_the_key_records_its_newest(
    monkeypatch: pytest.MonkeyPatch, newest_first: bool
) -> None:
    """A commit may write an older version of the key beside its head, before or after
    it: the verdict names the newest row, at the seq the commit writes it."""
    conn = _OverHead("bb", judged=[5], now=5)
    _committing(monkeypatch, conn)
    _recording(monkeypatch)
    older = {**_COMMIT_ROW, "content_sha256": "aa"}
    newest = {**older, "version": 3, "memory_id": "00000000-0000-0000-0000-000000000004"}
    rows = [newest, older] if newest_first else [older, newest]
    await pg_memory.commit_versions(
        rows, [{}, {}], writer="human:test", rules={}, admitting=_ticket("k")
    )
    seq = 6 if newest_first else 7
    assert [a for sql, a in conn.sent if sql == "record_in_commit"] == [(3, seq)]


async def test_an_admission_whose_generation_moved_records_its_verdict_on_its_next_try(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A try whose generation moved since its judgement records no verdict, as it moves no
    base: its write misses, and the next try records the verdict with the seq it writes."""
    conn = _OverHead("bb", judged=[5, 6], now=6)
    _committing(monkeypatch, conn)
    _recording(monkeypatch)
    row = {**_COMMIT_ROW, "content_sha256": "aa"}
    done = await pg_memory.commit_versions(
        [row], [{}], writer="human:test", rules={}, admitting=_ticket("k")
    )
    assert done.admitted_held
    assert [a for sql, a in conn.sent if sql == "record_in_commit"] == [(2, 7)]
    assert [args[2] for sql, args in conn.sent if sql == pg_memory._WRITE] == [[5], [6]]


@pytest.mark.parametrize("operation", ["memory.set", "memory.update_by_id"])
async def test_a_replays_commit_to_another_key_takes_the_generation_row_only_in_its_write(
    monkeypatch: pytest.MonkeyPatch, operation: str
) -> None:
    """A commit the replay of a held write makes to other keys, of another memory than an
    update's, records nothing, so it takes the generation row as any commit that moves no
    base does."""
    conn = _OverHead("bb", judged=[5], now=5)
    _committing(monkeypatch, conn)
    _recording(monkeypatch)
    row = {**_COMMIT_ROW, "content_sha256": "aa"}
    held = _ticket("other", operation, "00000000-0000-0000-0000-000000000009")
    done = await pg_memory.commit_versions(
        [row], [{}], writer="human:test", rules={}, admitting=held
    )
    assert not done.admitted_held
    assert pg_memory._LOCK_GENERATIONS not in [sql for sql, _ in conn.sent]


async def test_a_held_updates_replay_that_revises_its_memory_under_another_key_rolls_back(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A held `memory.update_by_id` revises its key's head. A replay that finds its memory
    heading another key (an id a restore left under two keys) would revise that key: its
    commit writes nothing and the write is superseded."""
    conn = _OverHead("bb", judged=[5], now=5)
    _committing(monkeypatch, conn)
    _recording(monkeypatch)
    row = {**_COMMIT_ROW, "content_sha256": "aa"}
    held = _ticket("other", "memory.update_by_id", _COMMIT_ROW["memory_id"])
    with pytest.raises(pg_held_admission.HeldNotAdmitted) as raised:
        await pg_memory.commit_versions([row], [{}], writer="human:test", rules={}, admitting=held)
    assert raised.value.outcome == "superseded"
    assert pg_memory._WRITE not in [sql for sql, _ in conn.sent]


@pytest.mark.parametrize("pipeline", [False, True])
async def test_a_callers_revision_supersedes_its_keys_held_writes_and_a_pipelines_carries(
    monkeypatch: pytest.MonkeyPatch, pipeline: bool
) -> None:
    """A revision a caller asked for supersedes the writes held to its key; one of Loom's
    own (`revise_as_pipeline`), which nobody asked for, carries them over its head."""
    sent: list[dict[str, Any]] = []

    async def _commit(_rows: Any, **kw: Any) -> Any:
        sent.append({k: kw[k] for k in ("carry_held", "supersedes_held")})

    monkeypatch.setattr(pg_publish, "commit", _commit)
    row = {**_COMMIT_ROW, "content_sha256": "bb"}
    await update._commit_revision(types.SimpleNamespace(), row, [], None, pipeline=pipeline)
    key = ("o", "n", "a", "-", "-", "k")
    assert sent == [{"carry_held": pipeline, "supersedes_held": [] if pipeline else [key]}]


class _Stopped(Exception):
    """Raised by a fake at the step a test reads, so nothing after it runs."""


@pytest.mark.parametrize("pipeline", [False, True])
async def test_a_revision_under_postgres_hands_its_commit_whether_it_is_a_pipelines(
    monkeypatch: pytest.MonkeyPatch, pipeline: bool
) -> None:
    """`_land_revision` passes `pipeline` down to `_commit_revision`, which carries or
    supersedes the writes held to the key by it."""

    seen: list[bool] = []

    async def _commit(*_: Any, pipeline: bool, **__: Any) -> Any:
        seen.append(pipeline)
        raise _Stopped

    monkeypatch.setattr(pg, "enabled", lambda: True)
    monkeypatch.setattr(update, "_commit_revision", _commit)
    with pytest.raises(_Stopped):
        await update._land_revision(
            _head(),
            {},
            [],
            None,
            None,
            searchable=False,
            high=False,
            pipeline=pipeline,
            record=AsyncMock(),
            op="memory.update_by_id",
        )
    assert seen == [pipeline]


@pytest.mark.parametrize("carry", [False, True])
async def test_an_insert_over_heads_hands_its_carry_to_the_commit(
    monkeypatch: pytest.MonkeyPatch, carry: bool
) -> None:
    """`lifecycle.insert_versions_over_heads` (a delete_version's tombstone, the expiry
    pass's) passes `carry_held` on to the commit."""
    seen: list[bool] = []

    async def _commit(_rows: Any, **kw: Any) -> Any:
        seen.append(kw["carry_held"])
        raise _Stopped

    monkeypatch.setattr(pg, "enabled", lambda: True)
    monkeypatch.setattr(pg_publish, "commit", _commit)
    head = _head()
    row = memory_repo.build_memory_version_row(head, version=3, updated_at=datetime.now(UTC))
    with pytest.raises(_Stopped):
        await lifecycle.insert_versions_over_heads([row], [head], ch=object(), carry_held=carry)
    assert seen == [carry]


@pytest.mark.parametrize(
    "flags", [{"carry_held": True}, {"supersedes_held": [("o", "n", "a", "-", "-", "k")]}]
)
async def test_a_publish_hands_the_commit_what_becomes_of_the_held_writes(
    monkeypatch: pytest.MonkeyPatch, flags: dict[str, Any]
) -> None:
    """`pg_publish.commit` passes on whether the commit carries the held writes or
    supersedes those of the keys it names."""
    sent: list[dict[str, Any]] = []

    async def _commit_versions(*_: Any, **kw: Any) -> Any:
        sent.append({k: kw[k] for k in ("carry_held", "supersedes_held")})
        return types.SimpleNamespace(admitted_held=False)

    monkeypatch.setattr(pg_memory, "commit_versions", _commit_versions)
    monkeypatch.setattr(pg_publish, "_writer", lambda: "service:w")
    await pg_publish.commit([], **flags)
    assert sent == [{"carry_held": False, "supersedes_held": (), **flags}]


async def test_a_sets_and_a_bulk_sets_commits_supersede_the_held_writes_of_their_keys(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A caller's memory.set and memory.bulk_set name every key they write, so a commit of
    the value already stored supersedes the writes held to it too."""
    sent: list[Any] = []

    async def _commit(_rows: Any, **kw: Any) -> Any:
        sent.append(kw["supersedes_held"])
        return types.SimpleNamespace()

    async def _no_reach(_state: Any) -> list[Any]:
        return []

    monkeypatch.setattr(pg_publish, "commit", _commit)
    monkeypatch.setattr(bulk_set, "_reach_of", _no_reach)
    row = {**_COMMIT_ROW, "content_sha256": "aa", "pinned": 0}
    w = set_commit._SetWrite(
        input=_input(),
        version=2,
        retyped_from="",
        existing=None,
        expires_at=None,
        head=None,
        memory_row=row,
        restated=False,
    )
    await set_commit.commit_set_rows(w, [row], 0)
    other = {**row, "memory_key": "k2"}
    state = types.SimpleNamespace(
        strict_append=False,
        memory_rows=[row, other],
        embedding_rows=[],
        existing_rows={},
        existing_sha={},
        deleted_heads={},
        generations={},
        retry=types.SimpleNamespace(start=lambda: None),
    )
    await bulk_set._commit_batch(state, {})
    key = ("o", "n", "a", "-", "-", "k")
    assert sent == [[key], [key, (*key[:5], "k2")]]


def test_the_statements_that_lock_several_held_writes_take_them_in_one_order() -> None:
    """A redaction shares no earlier lock with a forget or a clear: each locks the held
    writes it changes in `(org, held_id)` order, so they cannot deadlock on two writes of one
    key."""
    statements = (
        pg_memory.SUPERSEDE_HELD,
        pg_memory.FORGET_HELD,
        pg_memory.REFUSE_REDACTED_HELD,
        pg_held._CLEAR_HELD,
    )
    for sql in statements:
        assert "ORDER BY h.org, h.held_id FOR UPDATE OF h" in " ".join(sql.split())


def test_a_verdict_takes_the_time_it_is_decided() -> None:
    """A delete, a clear or a redaction that waited on a lock decides writes held while it
    waited: stamped with its transaction's start, `now()`, their verdict would come before
    their hold. No statement of the stores that decide held writes stamps `now()`."""
    for sql in (pg_memory.SUPERSEDE_HELD, pg_memory.FORGET_HELD, pg_memory.REFUSE_REDACTED_HELD):
        assert "verdict_at = clock_timestamp()" in sql
    assert "verdict_at = clock_timestamp()" in pg_held._CLEAR_HELD
    for module in (pg_memory, pg_held, pg_held_admission):
        assert "verdict_at = now()" not in inspect.getsource(module)


def test_a_redaction_compares_the_key_in_the_order_it_passes_it() -> None:
    """`redact` passes the redacted version's key as an `IdentityKey`, so the statement that
    refuses its held writes compares the columns in that order: two of them swapped would
    miss the key's writes of the redacted text."""
    columns = ", ".join(f"h.{c}" for c in IDENTITY_COLUMNS)
    sql = " ".join(pg_memory.REFUSE_REDACTED_HELD.split())
    assert f"WHERE ({columns}) = ($1, $2, $3, $4, $5, $6)" in sql


async def test_a_clear_takes_each_users_lock_alone_before_it_supersedes(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """As a forget does: a write of that user checking the refusals waits for the clear's,
    so it never commits text the clear refuses."""
    steps: list[Any] = []

    class Conn:
        async def fetch(self, sql: str, *_args: Any) -> list[dict[str, Any]]:
            if sql == pg_held._CLEAR_HELD:
                steps.append("supersede")
                return []
            return [{"user_id": "u"}, {"user_id": "v"}]

    @contextlib.asynccontextmanager
    async def transaction() -> Any:
        yield Conn()

    async def lock(_conn: Any, rows: Any, **kw: Any) -> None:
        steps.append(([r["user_id"] for r in rows], kw))

    async def record(_conn: Any, _rows: Any) -> None:
        return None

    monkeypatch.setattr(pg, "transaction", transaction)
    monkeypatch.setattr(refusals, "lock_postgres", lock)
    monkeypatch.setattr(refusals, "record_postgres", record)
    assert await pg_held.clear("o", "n", None, None) == 0
    assert steps == [(["u", "v"], {"forgetting": True}), "supersede"]


@pytest.mark.parametrize("user_id", ["u", None])
async def test_the_sweeps_try_locks_are_the_ones_an_erasure_page_holds_alone(
    user_id: str | None, monkeypatch: pytest.MonkeyPatch
) -> None:
    """`try_lock_unerased` tries the names a writer tries (`lock_postgres`), which an
    erasure page takes exclusively: a user erasure's `user_erasure` lock, a namespace
    erasure's namespace lock. Another user's writes in another namespace stay sweepable."""
    held: list[str] = []
    tried: list[list[str]] = []
    steps: list[str] = []

    async def _advisory(conn: Any, name: str, *, exclusive: bool) -> None:
        if exclusive:
            held.append(name)

    class Savepoint:
        async def start(self) -> None:
            steps.append("start")

        async def commit(self) -> None:
            steps.append("kept")

        async def rollback(self) -> None:
            steps.append("given back")

    class Conn:
        def transaction(self) -> Savepoint:
            return Savepoint()

        async def fetchval(self, sql: str, names: list[str]) -> bool:
            tried.append(names)
            steps.append("try")
            return not set(names) & set(held)

    monkeypatch.setattr(refusals, "_advisory_lock", _advisory)
    await refusals.lock_erasure(Conn(), "o", user_id)
    if user_id is None:
        await refusals.lock_namespaces(Conn(), "o", ["n"])
    assert await refusals.try_lock_unerased(Conn(), "o", "n", "u") is False
    assert await refusals.try_lock_unerased(Conn(), "o", "n2", "u2") is True
    # Each try runs in a savepoint: a miss rolls it back, giving back the lock it may have got.
    assert steps == ["start", "try", "given back", "start", "try", "kept"]
    writer: list[list[str]] = []

    class Writer:
        async def fetchval(self, sql: str, names: list[str]) -> bool:
            writer.append(names)
            return True

        async def execute(self, sql: str, *args: Any) -> None:
            return None

    await refusals.lock_postgres(Writer(), [{"org": "o", "namespace": "n", "user_id": "u"}])
    assert writer == [tried[0]]


async def test_the_erasure_sweep_locks_the_scopes_first_and_leaves_an_erased_users_writes(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The sweep takes the writer locks of the scopes it read before it locks a held write,
    as a commit does, skipping the rows another statement holds; the writes of a scope an
    erasure page holds (`try_lock_unerased`: its namespace's or its user's lock) are left,
    and the others are swept. A user erasure's page holds its cut's namespaces too, so
    another user's writes there are swept once that page ends."""
    steps: list[Any] = []
    swept = {"org": "o", "namespace": "n", "user_id": "u1", "held_id": uuid.uuid4()}
    erased = {"org": "o", "namespace": "n", "user_id": "u2", "held_id": uuid.uuid4()}

    class Conn:
        async def fetch(self, sql: str, *args: Any) -> list[Any]:
            if "FOR UPDATE" not in sql:
                steps.append("read")
                return [swept, erased]
            assert "FOR UPDATE OF h SKIP LOCKED" in sql
            steps.append(("lock rows", args[-1]))
            return []

    @contextlib.asynccontextmanager
    async def transaction() -> Any:
        yield Conn()

    async def unerased(conn: Any, org: str, namespace: str, user_id: str) -> bool:
        return user_id != "u2"

    async def lock(conn: Any, rows: Any, **kw: Any) -> None:
        steps.append(("lock scopes", list(rows)))

    monkeypatch.setattr(pg, "transaction", transaction)
    monkeypatch.setattr(refusals, "try_lock_unerased", unerased)
    monkeypatch.setattr(refusals, "lock_postgres", lock)
    assert await pg_held_admission.sweep_erased(10) == (0, "")
    assert steps == ["read", ("lock scopes", [swept]), ("lock rows", [swept["held_id"]])]


async def test_a_full_sweep_page_moves_the_cursor_past_its_last_pair_and_reads_every_pair(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A full page answers a cursor past its last pair (when it was held, the write, the
    erasure), and the writes it deletes have their text refused under every erasure that
    covers them, those whose pairs fall past the page included, in Postgres and in the
    refusal twin before the delete and the commit. A pair `covers` rejects (a list that
    leaves the namespace out, which the SQL keeps when Postgres cannot read it) deletes and
    refuses nothing."""
    held_at = datetime(2030, 1, 1, tzinfo=UTC)
    first, second, third = uuid.uuid4(), uuid.uuid4(), uuid.uuid4()
    by_namespace, by_user, by_list = uuid.uuid4(), uuid.uuid4(), uuid.uuid4()

    def pair(held_id: uuid.UUID, erasure: uuid.UUID, scope_type: str, value: str) -> Any:
        return {
            "org": "o",
            "namespace": "n",
            "user_id": "u",
            "held_id": held_id,
            "held_at": held_at,
            "erasure_id": erasure,
            "scope_type": scope_type,
            "scope_value": value,
        }

    page = [
        pair(first, by_namespace, "namespace", "n"),
        pair(second, by_namespace, "namespace", "n"),
    ]
    every = [
        *page,
        pair(second, by_user, "user_id", "u"),
        pair(third, by_list, "namespace_list", '["other"]'),
    ]

    class Conn:
        async def fetch(self, sql: str, *args: Any) -> list[Any]:
            if "FOR UPDATE" in sql:
                return every
            return page

        async def execute(self, sql: str, *args: Any) -> None:
            if sql.startswith("DELETE"):
                events.append(("delete", args[1]))
            elif sql.startswith("SET LOCAL idle_in_transaction_session_timeout"):
                events.append(sql)

    events: list[Any] = []

    @contextlib.asynccontextmanager
    async def transaction() -> Any:
        yield Conn()
        events.append("commit")

    async def unerased(conn: Any, org: str, namespace: str, user_id: str) -> bool:
        return True

    async def lock(conn: Any, rows: Any, **kw: Any) -> None:
        return None

    recorded: list[Any] = []

    async def record(conn: Any, texts: Any, *, scope_kind: str, scope_value: Any) -> Any:
        recorded.append((scope_kind, scope_value, texts))
        return [(scope_kind, text) for text in texts]

    async def twin(_ch: Any, rows: Any) -> None:
        events.append(rows)

    monkeypatch.setattr(pg, "transaction", transaction)
    monkeypatch.setattr(refusals, "try_lock_unerased", unerased)
    monkeypatch.setattr(refusals, "lock_postgres", lock)
    monkeypatch.setattr(refusals, "held_text_rows", lambda rs: [r["held_id"] for r in rs])
    monkeypatch.setattr(refusals, "record_postgres", record)
    monkeypatch.setattr(refusals, "insert_clickhouse", twin)
    monkeypatch.setattr(pg_held_admission, "get_client", lambda: None)
    erased, cursor = await pg_held_admission.sweep_erased(2)
    assert erased == 2
    assert cursor == f"{held_at.isoformat()}|{second}|{by_namespace}"
    assert recorded == [("namespace", None, [first, second]), ("user_id", "u", [second])]
    idle = f"SET LOCAL idle_in_transaction_session_timeout = {pg.idle_across_ch_ms(writes=1)}"
    assert events == [
        idle,
        [("namespace", first), ("namespace", second)],
        idle,
        [("user_id", second)],
        ("delete", [first, second]),
        "commit",
    ]


async def test_an_admissions_drop_refuses_its_text_in_postgres_and_the_twin_before_it_commits(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A write an erasure drops at its admission is deleted and its text refused under the
    erasure, in Postgres and then in the refusal twin, before the transaction commits, which
    may idle while the twin insert runs."""
    ticket = pg_held_admission.Ticket(
        org="o",
        held_id=str(uuid.uuid4()),
        key=("o", "n", "a", "u", "-", "k"),
        operation="memory.set",
        request={"value": "v"},
        principal={},
        memory_id=None,
        held_at=datetime(2030, 1, 1, tzinfo=UTC),
        lease_token=1,
    )
    erasure = held_domain.Erasure("user_id", "u", datetime(2030, 1, 2, tzinfo=UTC))
    events: list[Any] = []

    class Conn:
        async def fetch(self, sql: str, *args: Any) -> list[Any]:
            assert sql.startswith("DELETE"), sql
            events.append("delete")
            return [{"org": "o", "namespace": "n", "user_id": "u", "v": "v"}]

        async def execute(self, sql: str, *args: Any) -> None:
            if sql.startswith("SET LOCAL idle_in_transaction_session_timeout"):
                events.append(sql)

    @contextlib.asynccontextmanager
    async def transaction() -> Any:
        yield Conn()
        events.append("commit")

    async def locks_held(*_: Any) -> bool:
        return True

    async def base(*_: Any) -> int:
        return 7

    async def judgement(*_: Any) -> Any:
        return "drop", [erasure]

    async def record(conn: Any, texts: Any, *, scope_kind: str, scope_value: Any) -> Any:
        events.append((scope_kind, scope_value, texts))
        return [(scope_kind, text) for text in texts]

    async def twin(_ch: Any, rows: Any) -> None:
        events.append(("twin", rows))

    monkeypatch.setattr(pg, "transaction", transaction)
    monkeypatch.setattr(pg_held_admission, "_hold_locks", locks_held)
    monkeypatch.setattr(pg_held_admission, "_locked", base)
    monkeypatch.setattr(pg_held_admission, "_judgement", judgement)
    monkeypatch.setattr(refusals, "held_text_rows", lambda rs: [r["v"] for r in rs])
    monkeypatch.setattr(refusals, "record_postgres", record)
    monkeypatch.setattr(refusals, "insert_clickhouse", twin)
    monkeypatch.setattr(pg_held_admission, "get_client", lambda: None)
    assert await pg_held_admission.settle(ticket, "drop") == "dropped"
    assert events == [
        "delete",
        f"SET LOCAL idle_in_transaction_session_timeout = {pg.idle_across_ch_ms(writes=1)}",
        ("user_id", "u", ["v"]),
        ("twin", [("user_id", "v")]),
        "commit",
    ]


async def test_under_the_clickhouse_authority_nothing_is_held_or_read(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """ClickHouse-only mode: a set or a revision the embedder refused answers its error, a
    get, a held write's status, a clear or an erasure export never reaches Postgres, a
    delete of a key with no head makes its exact and wide lookups only, and neither
    held-write worker runs, whatever the bounds and the admission's switch say."""
    monkeypatch.setattr(settings, "storage_authority", "clickhouse")
    monkeypatch.setattr(settings, "pg_held_admission_enabled", True)
    monkeypatch.setattr(settings, "pg_held_writes_per_namespace", 1000)
    monkeypatch.setattr(settings, "pg_held_writes_per_org", 10000)
    # A fleet that would hold, so the authority alone turns holding off.
    monkeypatch.setattr(instances, "every_live_replica_at", lambda _migration: True)

    async def unreachable(*args: Any, **kwargs: Any) -> None:
        raise AssertionError("Postgres read under the ClickHouse authority")

    for name in ("hold", "newest_held", "forget", "status", "clear"):
        monkeypatch.setattr(pg_held, name, unreachable)
    monkeypatch.setattr(erasure_exports, "export_held_writes", unreachable)
    assert not held_writes.holding()
    error = ProviderUnavailableError()
    with pytest.raises(ProviderUnavailableError) as raised:
        await held_writes.hold_set(_input(), error)
    assert raised.value is error
    with pytest.raises(ProviderUnavailableError) as raised:
        await held_writes.hold_update_by_id(
            MemoryUpdateByIdInput(org="o", memory_id="m", value="new"), _head(), error
        )
    assert raised.value is error

    async def get(input: Any) -> MemoryGetOutput:
        return MemoryGetOutput(found=False, namespace=input.namespace, memory_key="k")

    monkeypatch.setattr(handlers, "_handle_memory_get", get)
    got = await handlers.handle_memory_get_op(
        MemoryGetInput(org="o", namespace="n", agent="a", memory_key="k")
    )
    assert got.held_version is None
    status = await held_writes.handle_memory_held_status(
        MemoryHeldStatusInput(org="o", held_id="h")
    )
    assert not status.found

    lookups: list[str] = []

    async def no_head(identity: Any, *_: Any, **__: Any) -> None:
        lookups.append(identity.agent)
        return None

    monkeypatch.setattr("server.memory.store.get_by_key", no_head)
    gone = await handlers.handle_memory_delete(
        MemoryDeleteInput(org="o", namespace="n", agent="a", memory_key="k")
    )
    assert not gone.found
    assert lookups == ["a", "*"]

    async def tombstones(**_kwargs: Any) -> dict[str, int]:
        return {}

    async def no_subscribers(*_args: Any) -> bool:
        return False

    monkeypatch.setattr(memory_repo, "bulk_tombstone_scope", tombstones)
    monkeypatch.setattr(handlers.webhooks, "subscribers", no_subscribers)
    await handlers.handle_memory_clear(
        MemoryClearInput(org="o", namespace="n", user_id="alice", confirm_subject="alice")
    )
    exported = await erasure_handlers._export_held_writes(
        "o", "user_id", "alice", limit=10, shown=erasure_exports.Shown()
    )
    assert exported == ([], 0, False)
    running = registry.enabled_worker_names()
    assert "held_admission" not in running and "held_erasure_sweep" not in running


@pytest.mark.parametrize("postgres", [True, False])
async def test_a_bulk_set_reads_its_keys_held_writes_before_their_heads(
    monkeypatch: pytest.MonkeyPatch, postgres: bool
) -> None:
    """Under Postgres a bulk_set reads which of its keys a write is held to before it
    reads their heads, so a held write admitted in between is in the heads it reads; under
    the ClickHouse authority it reads no held write."""
    reads: list[str] = []

    async def held_keys(key: Any, memory_keys: Any) -> set[str]:
        reads.append("held")
        assert key == ("o", "n", "a", "-", "-") and memory_keys == ["k", "j"]
        return {"k"}

    async def heads(*_: Any, **__: Any) -> dict[Any, Any]:
        reads.append("heads")
        return {}

    async def no_quota(*_: Any) -> None:
        return None

    monkeypatch.setattr(pg, "enabled", lambda: postgres)
    monkeypatch.setattr(pg_held, "held_keys", held_keys)
    monkeypatch.setattr(memory_repo, "memory_rows_by_identity_keys", heads)
    monkeypatch.setattr(bulk_set.org_quota, "refuse", no_quota)
    entries = [{"memory_key": "k", "value": "v"}, {"memory_key": "j", "value": "w"}]
    input = MemoryBulkSetInput(org="o", namespace="n", agent="a", entries=entries)
    state = _BulkWriteState()
    await bulk_set._bulk_existing_lookup(None, input, state)
    assert reads == (["held", "heads"] if postgres else ["heads"])
    assert state.held_write_keys == ({"k"} if postgres else set())
