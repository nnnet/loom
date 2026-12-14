"""Which writes are held, and what a held write answers (server/memory/app/held_writes.py).

The hold's storage, replay, bounds, erasure and redaction run against Postgres in
tests/integration/test_pg_held_writes.py; these pin the choice of what is held, the
answer's shape and the reads' authorization, without a database.
"""

from __future__ import annotations

import asyncio
import contextlib
import dataclasses
import json
import types
from datetime import UTC, datetime
from typing import Any

import asyncpg
import pydantic
import pytest
from fastapi import HTTPException

import server.memory.app.write as write_mod
import server.memory.store as memory_repo
from server.auth.context import current_auth_var, set_current_auth
from server.auth.jwt import AuthInfo, SigningAuthority
from server.code.app import member_writes
from server.core import idempotency, pg
from server.core.errors import ProviderUnavailableError, ValidationError
from server.core.hashing import sha256_value
from server.core.pg import PostgresUnavailableError
from server.core.secrets_at_rest import unseal
from server.identity.domain.read_scope import ReadFilters
from server.memory.api.models_crud import (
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
    handlers,
    held_writes,
    id_namespace,
    pg_admission,
    provenance,
    scan_ceiling,
    set_commit,
    update,
)
from server.memory.domain.value_shape import value_shape_advisories
from server.memory.store import MemoryRow, pg_held, pg_memory, pg_publish, refusals, review_gate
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
    monkeypatch.setattr(pg_held, "hold", _hold)
    return stored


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


@pytest.mark.parametrize("bound", ["pg_held_writes_per_namespace", "pg_held_writes_per_org"])
def test_holding_is_off_and_cannot_be_switched_on_in_this_build(
    bound: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    assert Settings.model_fields[bound].default == 0
    monkeypatch.setenv(f"LOOM_{bound.upper()}", "1")
    with pytest.raises(pydantic.ValidationError):
        Settings()
    # A live update, as an operator would make it, is refused too.
    with pytest.raises(ValueError):
        coerce(Settings, bound, 1)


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
        return object()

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


def test_the_statements_that_lock_several_held_writes_take_them_in_one_order() -> None:
    """A forget and a redaction share no earlier lock: each locks the held writes it
    changes in `(org, held_id)` order, so they cannot deadlock on two writes of one key."""
    for sql in (pg_memory.SUPERSEDE_HELD, pg_memory.FORGET_HELD, pg_memory.REFUSE_REDACTED_HELD):
        assert "ORDER BY h.org, h.held_id FOR UPDATE OF h" in " ".join(sql.split())


def test_a_verdict_takes_the_time_it_is_decided() -> None:
    """A delete or a redaction that waited on a lock decides writes held while it waited:
    stamped with its transaction's start, `now()`, their verdict would come before their
    hold."""
    for sql in (pg_memory.SUPERSEDE_HELD, pg_memory.FORGET_HELD, pg_memory.REFUSE_REDACTED_HELD):
        assert "verdict_at = clock_timestamp()" in sql


def test_a_redaction_compares_the_key_in_the_order_it_passes_it() -> None:
    """`redact` passes the redacted version's key as an `IdentityKey`, so the statement that
    refuses its held writes compares the columns in that order: two of them swapped would
    miss the key's writes of the redacted text."""
    columns = ", ".join(f"h.{c}" for c in IDENTITY_COLUMNS)
    sql = " ".join(pg_memory.REFUSE_REDACTED_HELD.split())
    assert f"WHERE ({columns}) = ($1, $2, $3, $4, $5, $6)" in sql


async def test_under_the_clickhouse_authority_nothing_is_held_or_read(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """ClickHouse-only mode: a set or a revision the embedder refused answers its error, and a
    get, a held write's status or a delete of a key with no head never reaches Postgres,
    whatever the bounds say."""
    monkeypatch.setattr(settings, "storage_authority", "clickhouse")
    monkeypatch.setattr(settings, "pg_held_writes_per_namespace", 1000)
    monkeypatch.setattr(settings, "pg_held_writes_per_org", 10000)

    async def unreachable(*args: Any, **kwargs: Any) -> None:
        raise AssertionError("Postgres read under the ClickHouse authority")

    for name in ("hold", "newest_held", "forget", "status"):
        monkeypatch.setattr(pg_held, name, unreachable)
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

    async def no_head(*_: Any, **__: Any) -> None:
        return None

    monkeypatch.setattr("server.memory.store.get_by_key", no_head)
    gone = await handlers.handle_memory_delete(
        MemoryDeleteInput(org="o", namespace="n", agent="a", memory_key="k")
    )
    assert not gone.found
