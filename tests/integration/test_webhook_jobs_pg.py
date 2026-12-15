"""Memory webhook events under the Postgres authority (server/memory/app/webhooks.py,
server/memory/workers/webhook_deliver.py, server/memory/store/pg_webhook_jobs.py), on a
database of the test's own (LOOM_PG_DSN), the registry reads and the key history read
answered in memory and the receivers by a mock transport: an announcement is one job per
event and webhook at its event id; a pass POSTs a claimed event and ends its job with its
counted attempts, retries after a backoff and gives up at the limit; waits, a check error
and a budget cut spend no counted attempt; a pass keeps to its per-webhook and per-pass
limits, one POST at a time per webhook; a head event an erasure takes while it waits is
not sent; removed, unsecured and late events are given up; webhook.deliveries reads the
jobs; a namespace's erasure leaves its `memory.erased` events; and the first boot copies
the events not delivered, whose read runs against the ClickHouse of the run
(LOOM_CH_HOST)."""

from __future__ import annotations

import asyncio
import base64
import json
import os
import uuid
from collections import Counter
from collections.abc import AsyncIterator, Callable
from datetime import UTC, datetime, timedelta
from typing import Any

import httpx
import pytest

from server.core import mode_steps, pg
from server.core import webhooks as signed
from server.core.ch import get_client
from server.core.datetimes import naive_utc_now
from server.erasure.domain.scopes import Unfinished
from server.erasure.store import steps_pg
from server.memory.api.models_webhook import WebhookDeliveriesInput
from server.memory.app import webhook_boot
from server.memory.app import webhooks as app
from server.memory.domain.webhook_events import EVENT_TYPES
from server.memory.store import webhooks as store
from server.memory.workers import webhook_deliver as worker
from server.settings import settings
from tests.integration._pg_database import own_database

pytestmark = pytest.mark.asyncio

ORG, NS = "acme", "chat"
REF = "LOOM_WEBHOOK_SECRET_ACME__CHAT"
SECRET = "whsec_" + base64.b64encode(b"0123456789abcdef0123456789abcdef").decode()
ENV = {REF: SECRET}
PUBLIC = "93.184.215.14"


@pytest.fixture
async def dsn(monkeypatch: pytest.MonkeyPatch) -> AsyncIterator[str]:
    async with own_database() as target:
        monkeypatch.setattr(settings, "pg_dsn", target)
        monkeypatch.setattr(settings, "storage_authority", "postgres")
        try:
            yield target
        finally:
            await pg.close_pool()


class Registry:
    """The ClickHouse reads a pass makes, answered in memory: the registrations, the
    removals and the key history."""

    def __init__(self, monkeypatch: pytest.MonkeyPatch) -> None:
        self.hooks: list[dict[str, Any]] = []
        self.removed: list[store.Hook] = []
        self.erased: set[str] = set()  # memory keys with no history left
        monkeypatch.setattr(store, "live_webhooks", self._live)
        monkeypatch.setattr(store, "removed_webhooks", self._removed)
        monkeypatch.setattr(store, "webhook_removed_since", self._removed_since)
        monkeypatch.setattr(store, "keys_with_history", self._history)
        monkeypatch.setattr(signed, "vet_host", self._public)
        monkeypatch.setattr(worker, "_health", worker.TtlCache(float("inf"), name="t"))

        async def fresh() -> app.Registry:
            by_ns: dict[tuple[str, str], list[tuple[str, frozenset[str]]]] = {}
            for h in self.hooks:
                key = (h["org"], h["namespace"])
                by_ns.setdefault(key, []).append((h["webhook_id"], frozenset(EVENT_TYPES)))
            return {k: tuple(v) for k, v in by_ns.items()}

        monkeypatch.setattr(app, "_fresh_hooks", fresh)

    def add(self, webhook_id: str, namespace: str = NS) -> None:
        self.hooks.append(
            {
                "org": ORG,
                "namespace": namespace,
                "webhook_id": webhook_id,
                "url": f"https://{namespace}.example/hooks/{webhook_id}",
                "secret_ref": REF,
                "events": list(EVENT_TYPES),
                "created_at": naive_utc_now(),
                "is_deleted": 0,
                "version": 1,
            }
        )

    async def _live(self) -> list[dict[str, Any]]:
        return [dict(h) for h in self.hooks]

    async def _removed(self, since: datetime) -> list[store.Hook]:
        return list(self.removed)

    async def _removed_since(self, hook: store.Hook, since: datetime) -> bool:
        return hook in self.removed

    async def _history(self, keys: list[tuple[str, ...]]) -> set[tuple[str, ...]]:
        return {k for k in keys if k[5] not in self.erased}

    async def _public(self, host: str, **_: Any) -> tuple[str, str]:
        return "", PUBLIC


@pytest.fixture
def registry(dsn: str, monkeypatch: pytest.MonkeyPatch) -> Registry:
    return Registry(monkeypatch)


def _change(key: str, *, user_id: str = "u1", namespace: str = NS, version: int = 1) -> Any:
    return {
        "org": ORG,
        "namespace": namespace,
        "agent": "bot",
        "user_id": user_id,
        "session_id": "-",
        "memory_key": key,
        "memory_id": str(uuid.uuid5(uuid.NAMESPACE_URL, key)),
        "version": version,
    }


async def _announce(*keys: str, **kw: Any) -> None:
    assert await app.announce([("memory.written", _change(k, **kw)) for k in keys])


async def _jobs() -> list[dict[str, Any]]:
    rows = await pg.fetch("SELECT * FROM loom.jobs ORDER BY created_at, id")
    return [dict(r) for r in rows]


async def _pass(handler: Callable[[httpx.Request], Any], env: dict[str, str] | None = None) -> Any:
    async with httpx.MockTransport(handler) as transport:
        return await worker.deliver_once(transport=transport, env=ENV if env is None else env)


def _ok(request: httpx.Request) -> httpx.Response:
    return httpx.Response(204)


async def _make_due(*ids: uuid.UUID) -> None:
    await pg.execute(
        "UPDATE loom.jobs SET lease_until = now() WHERE id = ANY($1::uuid[])", list(ids)
    )


async def test_an_announcement_is_one_job_per_event_and_webhook_and_a_repeat_adds_none(
    registry: Registry,
) -> None:
    registry.add("wh1")
    registry.add("wh2")
    keys = [f"k{n}" for n in range(100)]
    await _announce(*keys)
    await _announce(*keys)
    await app.announce_erasure(ORG, [NS], "erasure-1")

    rows = await _jobs()
    assert len(rows) == 202
    first = next(
        r for r in rows if r["fair_key"] == "wh1" and r["payload"]["event_type"] != "memory.erased"
    )
    event_id = app.event_id(
        "wh1", "memory.written", _change(first["payload"]["users"]["u1"]["memory_key"])
    )
    assert first["id"].hex == event_id
    assert {k: first[k] for k in ("kind", "namespace", "agent", "user_id", "session_id")} == {
        "kind": "webhook",
        "namespace": NS,
        "agent": "bot",
        "user_id": "u1",
        "session_id": "-",
    }
    assert first["serial_key"] == "wh1" and first["state"] == "ready"
    assert set(first["payload"]["users"]["u1"]) == {"memory_key", "actor", "request_id"}
    users = await pg.fetch("SELECT user_id FROM loom.job_users WHERE job_id = $1", first["id"])
    assert [u["user_id"] for u in users] == ["u1"]
    erased = [r for r in rows if r["payload"]["event_type"] == "memory.erased"]
    assert [(r["namespace"], r["payload"]["namespace"], r["payload"]["users"]) for r in erased] == [
        ("", NS, {}),
        ("", NS, {}),
    ]
    assert (
        await pg.fetchval("SELECT count(*) FROM loom.job_users WHERE job_id = $1", erased[0]["id"])
        == 0
    )


async def test_a_pass_posts_an_event_under_its_id_and_ends_its_job(registry: Registry) -> None:
    registry.add("wh1")
    await _announce("k1")
    seen: list[httpx.Request] = []

    result = await _pass(lambda r: seen.append(r) or httpx.Response(204))

    (job,) = await _jobs()
    assert (result.delivered, result.failed, result.dead) == (1, 0, 0)
    assert seen[0].headers["webhook-id"] == job["id"].hex
    body = json.loads(seen[0].content)
    assert (body["event_id"], body["memory_key"], body["namespace"]) == (job["id"].hex, "k1", NS)
    assert body["occurred_at"].endswith("Z")
    assert job["state"] == "done"
    assert job["summary"] == {"delivery": {"attempts": 1, "last_status": 204}}
    (shown,) = (
        await app.handle_webhook_deliveries(WebhookDeliveriesInput(org=ORG, namespace=NS))
    ).deliveries
    assert (shown.event_id, shown.status, shown.attempts, shown.last_status) == (
        job["id"].hex,
        "delivered",
        1,
        204,
    )
    assert shown.occurred_at.tzinfo is None and shown.memory_key == "k1"


async def test_a_failed_post_is_retried_after_its_backoff_and_dead_at_the_limit(
    registry: Registry, monkeypatch: pytest.MonkeyPatch
) -> None:
    registry.add("wh1")
    await _announce("k1")

    assert (await _pass(lambda r: httpx.Response(500))).failed == 1
    (job,) = await _jobs()
    assert job["state"] == "ready" and job["summary"]["delivery"] == {
        "attempts": 1,
        "last_status": 500,
    }
    waits = (job["lease_until"] - job["updated_at"]).total_seconds()
    assert waits == pytest.approx(5, abs=1)
    assert (await _pass(_ok)).total == 0  # not due before its backoff

    await _make_due(job["id"])
    monkeypatch.setattr(settings, "memory_webhook_max_attempts", 2)
    assert (await _pass(lambda r: httpx.Response(502))).dead == 1
    (job,) = await _jobs()
    assert job["state"] == "failed" and job["summary"]["delivery"] == {
        "attempts": 2,
        "last_status": 502,
    }
    (shown,) = (
        await app.handle_webhook_deliveries(
            WebhookDeliveriesInput(org=ORG, namespace=NS, status="dead")
        )
    ).deliveries
    assert (shown.status, shown.attempts) == ("dead", 2)


async def test_an_unsecured_webhooks_event_is_never_claimed_and_dies_after_the_deadline(
    registry: Registry,
) -> None:
    registry.add("wh1")
    await _announce("k1")
    seen: list[httpx.Request] = []

    for _ in range(3):
        assert (await _pass(lambda r: seen.append(r) or httpx.Response(204), env={})).waiting == 1
    (job,) = await _jobs()
    assert (job["state"], job["attempts"], seen) == ("ready", 0, [])

    await pg.execute(
        "UPDATE loom.jobs SET created_at = now() - make_interval(secs => $1)",
        worker.SECRET_DEADLINE.total_seconds() + 60,
    )
    await _pass(_ok, env={})
    (job,) = await _jobs()
    assert (job["state"], job["last_error"], job["summary"]) == ("failed", "no usable secret", {})


async def test_a_check_error_keeps_the_lease_and_spends_no_counted_attempt(
    registry: Registry, monkeypatch: pytest.MonkeyPatch
) -> None:
    registry.add("wh1")
    await _announce("k1")

    async def broken(*_: Any) -> bool:
        raise RuntimeError("the registry is unreachable")

    monkeypatch.setattr(store, "webhook_removed_since", broken)
    assert (await _pass(_ok)).total == 0
    (job,) = await _jobs()
    assert (job["state"], job["summary"]) == ("running", {})

    monkeypatch.setattr(store, "webhook_removed_since", registry._removed_since)
    assert (await _pass(_ok)).total == 0  # its lease holds it
    # Once the lease of the pass that took it has passed, the event goes again in place.
    await pg.execute("UPDATE loom.jobs SET lease_until = now() - interval '1 second'")
    assert (await _pass(_ok)).delivered == 1
    (job,) = await _jobs()
    assert job["summary"]["delivery"]["attempts"] == 1 and job["attempts"] == 2


async def test_a_cooling_webhook_waits_without_a_counted_attempt(
    registry: Registry, monkeypatch: pytest.MonkeyPatch
) -> None:
    registry.add("wh1")
    await _announce("k1", "k2")
    until = naive_utc_now() + timedelta(minutes=5)
    calls: list[str] = []

    def cooling(webhook_id: str) -> datetime | None:
        # Sendable when the pass reads the registry, cooling at the event's turn.
        calls.append(webhook_id)
        return None if len(calls) == 1 else until

    monkeypatch.setattr(worker, "_cooling_until", cooling)
    assert (await _pass(_ok)).total == 0
    first, second = await _jobs()
    assert (first["state"], first["last_error"], first["summary"]) == (
        "ready",
        "the webhook is cooling down",
        {},
    )
    assert first["lease_until"] > datetime.now(UTC) + timedelta(minutes=4)
    assert (second["state"], second["attempts"]) == ("ready", 0)  # no claim after it


async def test_a_pass_keeps_its_limits_and_one_post_at_a_time_per_webhook(
    registry: Registry, monkeypatch: pytest.MonkeyPatch
) -> None:
    for webhook_id in ("wh1", "wh2", "wh3"):
        registry.add(webhook_id)
    await _announce(*[f"k{n}" for n in range(5)])
    monkeypatch.setattr(settings, "memory_webhook_posts_per_webhook", 2)
    monkeypatch.setattr(settings, "memory_webhook_max_posts_per_pass", 5)
    monkeypatch.setattr(settings, "memory_webhook_deliver_concurrency", 4)
    flying: Counter[str] = Counter()
    most: Counter[str] = Counter()
    sent: list[tuple[str, str]] = []

    async def handler(request: httpx.Request) -> httpx.Response:
        webhook_id = request.url.path.rsplit("/", 1)[-1]
        flying[webhook_id] += 1
        most[webhook_id] = max(most[webhook_id], flying[webhook_id])
        await asyncio.sleep(0.01)
        flying[webhook_id] -= 1
        sent.append((webhook_id, json.loads(request.content)["memory_key"]))
        return httpx.Response(204)

    assert (await _pass(handler)).delivered == 5
    per_hook = Counter(webhook_id for webhook_id, _ in sent)
    assert sum(per_hook.values()) == 5 and max(per_hook.values()) == 2
    assert set(most.values()) == {1}
    for webhook_id in per_hook:  # each webhook's events oldest first
        keys = [k for w, k in sent if w == webhook_id]
        assert keys == sorted(keys)


async def test_a_head_event_taken_while_it_waits_for_its_slot_is_not_sent(
    registry: Registry, monkeypatch: pytest.MonkeyPatch
) -> None:
    registry.add("wh1")
    registry.add("wh2")
    await _announce("k1")
    monkeypatch.setattr(settings, "memory_webhook_deliver_concurrency", 1)
    sent: list[str] = []

    async def handler(request: httpx.Request) -> httpx.Response:
        webhook_id = request.url.path.rsplit("/", 1)[-1]
        sent.append(webhook_id)
        # While this POST holds the one slot, an erasure fences the other webhook's event.
        await pg.execute(
            "UPDATE loom.jobs SET state = 'cancelled', token = token + 1 WHERE fair_key <> $1",
            webhook_id,
        )
        return httpx.Response(204)

    result = await _pass(handler)

    assert (len(sent), result.delivered) == (1, 1)


async def test_removed_unsecured_and_late_events_are_given_up(registry: Registry) -> None:
    registry.add("wh1")
    registry.add("wh2", namespace="ops")
    registry.add("wh3", namespace="old")
    await _announce("k1")
    await _announce("k2", namespace="ops")
    await _announce("k3", namespace="old")
    # wh1's event was taken by a pass that crashed: its lease passed.
    await pg.execute(
        "UPDATE loom.jobs SET state = 'running', attempts = 1, "
        "lease_until = now() - interval '1 second' WHERE fair_key = 'wh1'"
    )
    await pg.execute(
        "UPDATE loom.jobs SET created_at = now() - make_interval(secs => $1) "
        "WHERE fair_key = 'wh3'",
        worker.DELIVERY_DEADLINE.total_seconds() + 60,
    )
    registry.removed = [(ORG, NS, "wh1")]
    registry.hooks = [h for h in registry.hooks if h["webhook_id"] != "wh1"]
    seen: list[str] = []

    await _pass(lambda r: seen.append(r.url.path) or httpx.Response(204))

    state = {r["fair_key"]: (r["state"], r["last_error"]) for r in await _jobs()}
    assert state == {
        "wh1": ("failed", "the webhook was removed"),
        "wh2": ("done", ""),
        "wh3": ("failed", "not delivered in time"),
    }
    assert seen == ["/hooks/wh2"]


async def test_deliveries_read_the_jobs_and_the_erasures_of_the_namespace(
    registry: Registry,
) -> None:
    registry.add("wh1")
    registry.add("wh2")
    registry.add("wh9", namespace="ops")
    await _announce("k1")
    await app.announce_erasure(ORG, [NS], "erasure-1")
    await app.announce_erasure(ORG, ["ops"], "erasure-2")

    async def read(**kw: Any) -> list[Any]:
        out = await app.handle_webhook_deliveries(
            WebhookDeliveriesInput(org=ORG, namespace=NS, **kw)
        )
        return out.deliveries

    shown = await read()
    assert sorted((d.webhook_id, d.event_type) for d in shown) == [
        ("wh1", "memory.erased"),
        ("wh1", "memory.written"),
        ("wh2", "memory.erased"),
        ("wh2", "memory.written"),
    ]
    assert [d.occurred_at for d in shown] == sorted((d.occurred_at for d in shown), reverse=True)
    assert all(d.status == "pending" and len(d.event_id) == 32 for d in shown)
    assert {d.webhook_id for d in await read(webhook_id="wh2")} == {"wh2"}
    assert await read(status="delivered") == []
    assert len(await read(limit=1)) == 1


async def test_a_namespace_erasure_leaves_its_erasure_events_and_a_users_erasure_deletes_theirs(
    registry: Registry,
) -> None:
    registry.add("wh1")
    await _announce("k1", user_id="u1")
    await _announce("k2", user_id="u2")
    await app.announce_erasure(ORG, [NS], "erasure-1")

    await steps_pg.delete_pg_cell_jobs_by_user(ORG, "u1")
    assert sorted(r["user_id"] for r in await _jobs()) == ["-", "u2"]
    assert (await steps_pg.pg_residue(ORG, "user_id", "u1"))["pg:loom.jobs"] == 0

    await steps_pg.delete_pg_cell_jobs_by_namespace(ORG, NS)
    (left,) = await _jobs()
    assert left["payload"]["event_type"] == "memory.erased"
    assert (await steps_pg.pg_residue(ORG, "namespace", NS))["pg:loom.jobs"] == 0


async def test_a_pass_deletes_events_enqueued_three_days_ago(registry: Registry) -> None:
    registry.add("wh1")
    await _announce("k1", "k2")
    await pg.execute(
        "UPDATE loom.jobs SET created_at = now() - interval '3 days 1 minute', state = 'done', "
        "finished_at = now() - interval '1 hour', lease_until = now() - interval '1 hour' "
        "WHERE payload->'users'->'u1'->>'memory_key' = 'k1'"
    )
    await _pass(_ok)
    assert [r["payload"]["users"]["u1"]["memory_key"] for r in await _jobs()] == ["k2"]


def _outbox(n: int, status: str, base: datetime, **kw: Any) -> dict[str, Any]:
    at = base + timedelta(seconds=n)
    attempted = status not in ("", "leased")
    return {
        "org": ORG,
        "namespace": NS,
        "webhook_id": "wh1",
        "event_id": f"{n:032x}",
        "event_type": "memory.written",
        "agent": "bot",
        "user_id": "u1",
        "session_id": "-",
        "memory_key": f"k{n}",
        "memory_id": "m",
        "memory_version": n,
        "actor": "user:alice",
        "request_id": "",
        "erasure_id": "",
        "occurred_at": at,
        "status": status,
        "attempts": 3 if attempted else 0,
        "next_attempt_at": at + timedelta(minutes=10) if status else None,
        "last_status": 500 if attempted else 0,
        "last_error": "boom" if attempted else "",
        **kw,
    }


async def test_the_first_boot_copies_the_events_not_delivered_once(
    registry: Registry, monkeypatch: pytest.MonkeyPatch
) -> None:
    base = naive_utc_now().replace(microsecond=0) - timedelta(hours=1)
    rows = [
        _outbox(1, "", base),
        _outbox(2, "pending", base),
        _outbox(3, "leased", base),
        _outbox(4, "delivered", base),
        _outbox(5, "dead", base),
        _outbox(6, "pending", base, user_id="erased"),
        _outbox(7, "pending", base, event_id="not-hex"),
    ]
    clears: list[bool] = []

    async def carried(ch: Any, after: Any, limit: int, *, since: datetime) -> list[dict[str, Any]]:
        keys = [store.carried_key(r) for r in rows]
        start = 0 if after is None else keys.index(after) + 1
        return rows[start : start + limit]

    async def clear(ch: Any) -> None:
        clears.append(True)

    monkeypatch.setattr(store, "carried_events", carried)
    monkeypatch.setattr(store, "clear_outbox", clear)
    monkeypatch.setattr(webhook_boot, "_PAGE", 4)
    step = webhook_boot.mode_step(None, Unfinished(users=frozenset({(ORG, "erased")})))
    name = "queue_carried:memory_webhook_outbox"

    copied = await mode_steps.run_once(name, step.page, step.clear)
    again = await mode_steps.run_once(name, step.page, step.clear)

    assert (copied, again, clears) == (4, 0, [True])
    by_n = {r["id"].int: r for r in await _jobs()}
    assert sorted(by_n) == [1, 2, 3, 5]
    aware = base.replace(tzinfo=UTC)
    for n in (1, 2, 3, 5):
        assert by_n[n]["created_at"] == aware + timedelta(seconds=n)
    assert by_n[2]["lease_until"] == aware + timedelta(minutes=10, seconds=2)
    assert by_n[2]["summary"] == {"delivery": {"attempts": 3, "last_status": 500}}
    assert by_n[1]["state"] == by_n[3]["state"] == "ready"
    assert (by_n[5]["state"], by_n[5]["last_error"]) == ("failed", "boom")

    # A copied event 1.4 had POSTed goes again under the id its receiver holds.
    registry.add("wh1")
    seen: list[httpx.Request] = []
    await _pass(lambda r: seen.append(r) or httpx.Response(204))
    assert seen[0].headers["webhook-id"] == f"{1:032x}"
    assert json.loads(seen[0].content)["event_id"] == f"{1:032x}"


async def test_the_copy_reads_the_outbox_with_each_events_newest_attempt() -> None:
    """Against the run's ClickHouse, in an org of the test's own."""
    os.environ.get("LOOM_CH_HOST") or pytest.skip("needs LOOM_CH_HOST")
    org = f"wh-copy-{uuid.uuid4().hex[:8]}"
    ch = get_client()
    await ch.connect()
    since = naive_utc_now() - timedelta(days=store.KEEP_DAYS)
    at = naive_utc_now() - timedelta(hours=1)
    try:
        outbox = [
            {c: r[c] for c in store.OUTBOX_COLS}
            for r in (_outbox(n, "", at, org=org) for n in (1, 2, 3))
        ]
        await ch.insert(store.OUTBOX, outbox, settings={"async_insert": 0})
        attempts = [
            {
                "event_id": f"{2:032x}",
                "status": status,
                "attempts": tried,
                "next_attempt_at": at,
                "last_status": 500,
                "last_error": "boom",
                "recorded_at": at,
                "version": version,
            }
            for status, tried, version in (("leased", 0, 1), ("pending", 1, 2))
        ]
        await ch.insert(store.ATTEMPTS, attempts, settings={"async_insert": 0})
        start = [org, "", "", "1970-01-01 00:00:00.000", ""]
        read = await store.carried_events(ch, start, 2, since=since)
        assert [(r["org"], r["event_id"], r["status"], r["attempts"]) for r in read] == [
            (org, f"{1:032x}", "", 0),
            (org, f"{2:032x}", "pending", 1),
        ]
        past = await store.carried_events(ch, store.carried_key(read[1]), 5, since=since)
        assert [r["event_id"] for r in past if r["org"] == org] == [f"{3:032x}"]
    finally:
        for table in (store.OUTBOX, store.ATTEMPTS):
            await ch.execute(
                f"DELETE FROM {table} WHERE event_id IN {{ids:Array(String)}}",
                params={"ids": [f"{n:032x}" for n in (1, 2, 3)]},
            )
        await ch.disconnect()
