"""Memory webhook events under the Postgres authority: an (event, webhook) is a job of kind
`webhook` (server/memory/store/pg_webhook_jobs.py, server/memory/app/webhooks.py,
server/memory/workers/webhook_deliver.py).

- an announcement is one `enqueue_many` for all its events and webhooks, and inserts no
  outbox row; an event's job carries its id as 32 hex digits, its webhook as its keys,
  its key under its user, and `memory.erased` in namespace '' with no user;
- a pass and webhook.deliveries send no statement on the outbox or its attempts, and the
  ClickHouse authority's pass and announcement reach no job;
- the first boot's copy carries an event by the state of its newest attempt.

The statements run against Postgres in tests/integration/test_webhook_jobs_pg.py.
"""

from __future__ import annotations

import time
import uuid
from contextlib import asynccontextmanager
from datetime import UTC, datetime, timedelta
from typing import Any

import httpx
import pytest

from server.core import jobs, pg
from server.core import webhooks as signed
from server.memory.api.models_webhook import WebhookDeliveriesInput
from server.memory.app import webhooks as app
from server.memory.domain.webhook_events import EVENT_TYPES
from server.memory.store import pg_webhook_jobs as pg_hooks
from server.memory.store import webhooks as store
from server.memory.workers import webhook_deliver as worker

pytestmark = pytest.mark.usefixtures("no_blacklisted_values")

NOW = datetime(2026, 9, 20, 12, 0)
REF = "LOOM_WEBHOOK_SECRET_ACME__CHAT"
SECRET = "whsec_MDEyMzQ1Njc4OWFiY2RlZjAxMjM0NTY3ODlhYmNkZWY="
EVENT = "5f" * 16


def _change(key: str = "user/pref/tea", **kw: Any) -> dict[str, Any]:
    return {
        "org": "acme",
        "namespace": "chat",
        "agent": "bot",
        "user_id": "u1",
        "session_id": "s1",
        "memory_key": key,
        "memory_id": "m1",
        "version": 7,
        **kw,
    }


def _row(event: str = "memory.written", **kw: Any) -> dict[str, Any]:
    change = _change(**kw)
    return app._outbox_row(event, "wh1", change, actor="user:alice", request_id="r1", now=NOW)


def _refuse(monkeypatch: pytest.MonkeyPatch, module: Any, *names: str) -> None:
    """Each named function of `module` fails the test when called."""
    for name in names:

        async def _never(*_: Any, _name: str = name, **__: Any) -> Any:
            raise AssertionError(f"{module.__name__}.{_name} was called")

        monkeypatch.setattr(module, name, _never)


@pytest.fixture
def postgres(monkeypatch: pytest.MonkeyPatch) -> None:
    """The Postgres authority, where no outbox or attempt statement may be sent."""
    monkeypatch.setattr(pg, "enabled", lambda: True)
    _refuse(
        monkeypatch,
        store,
        "insert_outbox",
        "insert_attempts",
        "due_events",
        "mark_dead",
        "namespace_deliveries",
    )


async def _hooks_of(*webhook_ids: str) -> app.Registry:
    return {("acme", "chat"): tuple((w, frozenset(EVENT_TYPES)) for w in webhook_ids)}


# --- announcing -------------------------------------------------------------------------


async def test_an_announcement_is_one_enqueue_many_and_no_outbox_row(
    postgres: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    sent: list[list[jobs.NewJob]] = []

    async def enqueue_many(batch: list[jobs.NewJob], **_: Any) -> int:
        sent.append(list(batch))
        return len(batch)

    async def fresh() -> app.Registry:
        return await _hooks_of("wh1", "wh2")

    monkeypatch.setattr(jobs, "enqueue_many", enqueue_many)
    monkeypatch.setattr(app, "_fresh_hooks", fresh)

    changes = [("memory.written", _change(f"k{n}", memory_id=f"m{n}")) for n in range(100)]
    assert await app.announce(changes, actor="user:alice", request_id="r1")

    (batch,) = sent
    assert len(batch) == 200 and len({(j.org, j.id) for j in batch}) == 200
    assert {j.fair_key for j in batch} == {"wh1", "wh2"}


def test_an_event_s_job_carries_its_id_its_webhook_and_its_key_under_its_user() -> None:
    row = _row()
    job = pg_hooks.new_job(row)

    assert job.id.hex == row["event_id"] and job.kind == "webhook"
    assert (job.fair_key, job.serial_key) == ("wh1", "wh1")
    assert (job.org, job.namespace, job.agent, job.user_id, job.session_id) == (
        "acme",
        "chat",
        "bot",
        "u1",
        "s1",
    )
    assert job.payload == {
        "event_type": "memory.written",
        "webhook_id": "wh1",
        "memory_id": "m1",
        "memory_version": 7,
        "erasure_id": "",
        "users": {"u1": {"memory_key": "user/pref/tea", "actor": "user:alice", "request_id": "r1"}},
    }
    assert job.summary == {}


def test_an_erasure_event_acts_in_no_namespace_and_names_no_user() -> None:
    change = _change(
        "", agent="-", user_id="-", session_id="-", memory_id="", version=0, erasure_id="e1"
    )
    row = app._outbox_row("memory.erased", "wh1", change, actor="-", request_id="", now=NOW)
    job = pg_hooks.new_job(row)

    assert job.namespace == "" and job.payload["namespace"] == "chat"
    assert job.payload["users"] == {} and job.payload["erasure_id"] == "e1"
    claimed = jobs.Job(
        org=job.org,
        id=job.id,
        kind=job.kind,
        namespace=job.namespace,
        payload=job.payload,
        attempts=1,
        token=1,
        deadline=time.monotonic() + 60,
        agent=job.agent,
        user_id=job.user_id,
        session_id=job.session_id,
        created_at=NOW.replace(tzinfo=UTC),
    )
    event = pg_hooks.event_row(claimed)
    assert {k: event[k] for k in ("namespace", "memory_key", "actor", "request_id")} == {
        "namespace": "chat",
        "memory_key": "",
        "actor": "-",
        "request_id": "",
    }
    assert event["event_id"] == row["event_id"]


@pytest.mark.parametrize(
    ("text", "parsed"),
    [
        (EVENT, uuid.UUID(EVENT)),
        (str(uuid.UUID(EVENT)), None),
        ("ev-1", None),
        (EVENT.upper(), None),
    ],
)
def test_an_event_id_is_32_lowercase_hex_digits(text: str, parsed: uuid.UUID | None) -> None:
    assert pg_hooks.job_id(text) == parsed


# --- the copy ---------------------------------------------------------------------------


def _carried(status: str) -> dict[str, Any]:
    tried = status not in ("", "leased")
    return {
        **_row(),
        "status": status,
        "attempts": 2 if tried else 0,
        "next_attempt_at": NOW + timedelta(minutes=5) if status else None,
        "last_status": 503 if tried else 0,
        "last_error": "boom" if tried else "",
    }


def test_the_copy_carries_an_event_by_its_newest_attempt() -> None:
    occurred = NOW.replace(tzinfo=UTC)
    later = occurred + timedelta(minutes=5)

    assert pg_hooks.carried_job(_carried("delivered")) is None
    untried = pg_hooks.carried_job(_carried(""))
    leased = pg_hooks.carried_job(_carried("leased"))
    pending = pg_hooks.carried_job(_carried("pending"))
    dead = pg_hooks.carried_job(_carried("dead"))
    assert untried is not None and leased is not None and pending is not None and dead is not None
    for carried in (untried, leased, pending, dead):
        assert carried.created_at == occurred and carried.job.id.hex == _row()["event_id"]
    assert (untried.state, untried.due_at) == ("ready", None)
    assert (leased.state, leased.due_at) == ("ready", None)
    assert (pending.state, pending.due_at, pending.last_error) == ("ready", later, "boom")
    assert pending.job.summary == {"delivery": {"attempts": 2, "last_status": 503}}
    assert (dead.state, dead.last_error, dead.finished_at) == ("failed", "boom", later)


# --- the pass ---------------------------------------------------------------------------


class _Jobs:
    """`jobs` as a pass calls it, over one claimed event of `wh1`."""

    def __init__(self, monkeypatch: pytest.MonkeyPatch) -> None:
        self.calls: list[str] = []
        self.job = jobs.Job(
            org="acme",
            id=uuid.UUID(EVENT),
            kind="webhook",
            namespace="chat",
            payload=pg_hooks.new_job({**_row(), "event_id": EVENT}).payload,
            attempts=1,
            token=1,
            deadline=time.monotonic() + 600,
            agent="bot",
            user_id="u1",
            session_id="s1",
            created_at=NOW.replace(tzinfo=UTC),
        )
        claims = [[self.job]]

        async def claim_keys(kind: str, keys: Any, **_: Any) -> list[jobs.Job]:
            self.calls.append(f"claim_keys {kind} {list(keys)}")
            return claims.pop(0) if claims else []

        async def named(name: str, *_: Any, **__: Any) -> Any:
            self.calls.append(name)
            return self.job if name in ("renew", "save") else 0

        monkeypatch.setattr(jobs, "claim_keys", claim_keys)
        for name in ("renew", "save", "complete", "fail", "sweep_enqueued"):

            async def _call(*a: Any, _name: str = name, **kw: Any) -> Any:
                return await named(_name, *a, **kw)

            monkeypatch.setattr(jobs, name, _call)

        async def give_up(hooks: Any, reason: str, **_: Any) -> int:
            self.calls.append(f"give_up {reason}")
            return 0

        monkeypatch.setattr(pg_hooks, "give_up", give_up)

        @asynccontextmanager
        async def transaction() -> Any:
            yield None

        monkeypatch.setattr(pg, "transaction", transaction)


def _registry(monkeypatch: pytest.MonkeyPatch) -> None:
    hook = {
        "org": "acme",
        "namespace": "chat",
        "webhook_id": "wh1",
        "url": "https://chat.example/hooks/wh1",
        "secret_ref": REF,
        "events": list(EVENT_TYPES),
        "created_at": NOW,
        "is_deleted": 0,
        "version": 1,
    }

    async def live() -> list[dict[str, Any]]:
        return [hook]

    async def none(*_: Any) -> Any:
        return []

    async def not_removed(*_: Any) -> bool:
        return False

    async def kept(keys: Any) -> set[Any]:
        return set(keys)

    async def public(host: str, **_: Any) -> tuple[str, str]:
        return "", "93.184.215.14"

    monkeypatch.setattr(store, "live_webhooks", live)
    monkeypatch.setattr(store, "removed_webhooks", none)
    monkeypatch.setattr(store, "webhook_removed_since", not_removed)
    monkeypatch.setattr(store, "keys_with_history", kept)
    monkeypatch.setattr(signed, "vet_host", public)
    # No cooldown left by another test's POSTs to a webhook of the same id.
    monkeypatch.setattr(worker, "_health", worker.TtlCache(float("inf"), name="test"))


async def test_a_pass_under_postgres_sends_no_outbox_or_attempt_statement(
    postgres: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    fake = _Jobs(monkeypatch)
    _registry(monkeypatch)
    seen: list[httpx.Request] = []

    async with httpx.MockTransport(lambda r: seen.append(r) or httpx.Response(204)) as transport:
        result = await worker.deliver_once(transport=transport, env={REF: SECRET})

    assert result.delivered == 1 and seen[0].headers["webhook-id"] == EVENT
    assert fake.calls == [
        "give_up the webhook was removed",
        "give_up no usable secret",
        "give_up not delivered in time",
        "sweep_enqueued",
        "claim_keys webhook [('acme', 'wh1')]",
        "renew",
        "save",
        "complete",
        "claim_keys webhook [('acme', 'wh1')]",
    ]


async def test_the_clickhouse_authority_reaches_no_job(monkeypatch: pytest.MonkeyPatch) -> None:
    _refuse(monkeypatch, jobs, "enqueue_many", "claim_keys", "sweep_enqueued", "renew")
    _refuse(monkeypatch, pg_hooks, "give_up", "deliveries")
    _registry(monkeypatch)
    inserted: list[Any] = []

    async def insert_outbox(rows: list[dict[str, Any]], **_: Any) -> None:
        inserted.extend(rows)

    async def fresh() -> app.Registry:
        return await _hooks_of("wh1")

    async def no_due(*_: Any, **__: Any) -> list[Any]:
        return []

    async def no_rows(*_: Any, **__: Any) -> None:
        return None

    monkeypatch.setattr(store, "insert_outbox", insert_outbox)
    monkeypatch.setattr(store, "mark_dead", no_rows)
    monkeypatch.setattr(store, "due_events", no_due)
    monkeypatch.setattr(store, "namespace_deliveries", no_due)
    monkeypatch.setattr(app, "_fresh_hooks", fresh)

    assert await app.announce([("memory.written", _change())])
    assert [r["webhook_id"] for r in inserted] == ["wh1"]
    assert (await worker.deliver_once(env={REF: SECRET})).total == 0
    shown = await app.handle_webhook_deliveries(
        WebhookDeliveriesInput(org="acme", namespace="chat")
    )
    assert shown.deliveries == []


async def test_deliveries_under_postgres_read_the_jobs_as_the_wire_shows_them(
    postgres: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    occurred = NOW.replace(tzinfo=UTC)
    asked: list[Any] = []

    async def deliveries(org: str, namespace: str, **kw: Any) -> list[dict[str, Any]]:
        asked.append((org, namespace, kw))
        return [
            {
                "event_id": EVENT,
                "webhook_id": "wh1",
                "event_type": "memory.written",
                "memory_key": "k",
                "memory_id": "m1",
                "memory_version": 7,
                "occurred_at": occurred,
                "status": "pending",
                "attempts": 2,
                "next_attempt_at": occurred + timedelta(seconds=30),
                "last_status": 503,
                "last_error": "",
            }
        ]

    monkeypatch.setattr(pg_hooks, "deliveries", deliveries)
    out = await app.handle_webhook_deliveries(
        WebhookDeliveriesInput(org="acme", namespace="chat", status="pending", limit=5)
    )

    (shown,) = out.deliveries
    assert (shown.event_id, shown.status, shown.attempts, shown.last_status) == (
        EVENT,
        "pending",
        2,
        503,
    )
    assert shown.occurred_at == NOW and shown.next_attempt_at == NOW + timedelta(seconds=30)
    assert asked == [
        ("acme", "chat", {"keep_s": 3 * 86400.0, "webhook_id": "", "status": "pending", "limit": 5})
    ]
