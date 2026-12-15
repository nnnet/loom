"""Sign-in state against the real store: of several requests spending one
credential or moving one device grant at the same moment, exactly one goes
ahead. Needs a ClickHouse with a Keeper (loom.oauth_signin_state, migration 040)."""

from __future__ import annotations

import asyncio
import re
import secrets
import time
import uuid
from pathlib import Path
from typing import Any

import httpx
import pytest
from fastapi import FastAPI

from server.auth import claims, device, oauth
from server.auth.oauth_store import (
    ClickHouseStore,
    CodeReplayed,
    Device,
    FamilyEnd,
    Grant,
    SessionEnded,
    token_id,
)
from tests.integration._resources import unique_org

pytestmark = pytest.mark.asyncio


@pytest.fixture(autouse=True)
async def store() -> Any:
    from server.core.ch import get_client

    ch = get_client()
    await ch.connect()
    yield ClickHouseStore()
    await ch.disconnect()


async def _delete(sql: str, value: str) -> None:
    """Rows a test wrote where the session purge cannot reach: `sql` binds `{v:String}`."""
    from server.core.ch import get_client

    await get_client().execute(sql, {"v": value})


def _grant(client_id: str) -> Grant:
    return {
        "client_id": client_id,
        "redirect_uri": "",
        "code_challenge": "",
        "subject": "alice@example.com",
        "org": unique_org("claims"),
        "namespaces": ["alice"],
        "roles": ["writer"],
        "exp": int(time.time()) + 600,
        "since": int(time.time()),
        "family": uuid.uuid4().hex,
        "upstream_refresh": "",
    }


def _device() -> tuple[Device, str]:
    user_code = "".join(secrets.choice("BCDFGHJKLMNPQRSTVWXZ") for _ in range(8))
    d: Device = {
        "id": token_id(secrets.token_urlsafe(32)),
        "client_id": device.DEVICE_CLIENT_ID,
        "subject": "",
        "org": "",  # set at approval, as in production
        "namespaces": [],
        "roles": [],
        "exp": int(time.time()) + 600,
        "family": "",
        "upstream_refresh": "",
        "user_code": device._user_code_id(user_code),
        "status": "pending",
        "address": "127.0.0.1",
        "ticket": "",
    }
    return d, user_code


async def _all(*calls: Any) -> list[Any]:
    return await asyncio.gather(*calls, return_exceptions=True)


async def test_refresh_tokens_are_not_shared_with_a_build_without_sessions(store: Any) -> None:
    """The previous build reads `record_type = 'refresh'`: it never finds this
    build's tokens (it would take a spent one as live), and this build never
    rotates one it issued (no session could end it)."""
    from server.core.ch import get_client

    ch = get_client()
    ours, theirs = secrets.token_urlsafe(32), secrets.token_urlsafe(32)
    await store.save_refresh(ours, _grant("loom-mcp"))
    row = {k: v for k, v in _grant("loom-mcp").items() if k in ("client_id", "subject", "org")}
    await ch.insert(
        "loom.oauth_state",
        [
            {
                "record_type": "refresh",
                "id": token_id(theirs),
                **row,
                "expires_at": int(time.time()) + 600,
                "version": time.time_ns(),
            }
        ],
    )
    previous_build_sees = await ch.query_one(
        "SELECT count() AS n FROM loom.oauth_state FINAL "
        "WHERE record_type = 'refresh' AND id = {id:String} AND consumed = 0",
        params={"id": token_id(ours)},
    )
    assert previous_build_sees["n"] == 0
    assert await store.take_refresh(theirs, "loom-mcp") is None


async def test_a_refresh_token_presented_five_times_at_once_is_spent_once(store: Any) -> None:
    token = secrets.token_urlsafe(32)
    await store.save_refresh(token, _grant("loom-cli"))
    results = await _all(*(store.take_refresh(token, "loom-cli") for _ in range(5)))
    won = [r for r in results if isinstance(r, dict)]
    assert len(won) == 1, results
    # The others see it being spent: told to retry, then finding it spent.
    assert all(isinstance(r, claims.Busy | CodeReplayed) for r in results if r not in won), results


async def test_a_rotation_makes_only_the_new_token_current(store: Any) -> None:
    old, new = secrets.token_urlsafe(32), secrets.token_urlsafe(32)
    await store.save_refresh(old, _grant("loom-cli"))
    grant = await store.take_refresh(old, "loom-cli")
    await store.save_refresh(new, {**grant, "generation": grant["generation"] + 1})  # as issued
    assert await store.take_refresh(new, "loom-cli") is not None
    with pytest.raises(CodeReplayed):
        await store.take_refresh(old, "loom-cli")


async def test_a_refresh_token_put_back_after_a_failure_works_again(store: Any) -> None:
    token = secrets.token_urlsafe(32)
    await store.save_refresh(token, _grant("loom-cli"))
    grant = await store.take_refresh(token, "loom-cli")
    await store.save_refresh(token, grant)  # Loom failed after spending it
    assert await store.take_refresh(token, "loom-cli") is not None


async def test_an_admit_refusal_leaves_the_session_key_unspent(store: Any) -> None:
    token = secrets.token_urlsafe(32)
    grant = _grant("loom-cli")
    await store.save_refresh(token, grant)
    key = f"family:{grant['family']}"
    before = await store._get(key)

    async def suspended(g: Grant) -> None:
        raise oauth.OrgSuspendedGrantError(g["org"])

    with pytest.raises(oauth.OrgSuspendedGrantError):
        await store.take_refresh(token, "loom-cli", suspended)
    assert await store._get(key) == before
    assert await store.take_refresh(token, "loom-cli") is not None  # still the session's


async def test_a_code_presented_five_times_at_once_is_spent_once(store: Any) -> None:
    code = secrets.token_urlsafe(32)
    await store.save_code(code, _grant("loom-mcp"))
    results = await _all(*(store.take_code(code, "loom-mcp", lambda _g: True) for _ in range(5)))
    assert len([r for r in results if isinstance(r, dict)]) == 1, results


async def test_an_approved_device_code_is_redeemed_once(store: Any) -> None:
    d, _ = _device()
    code = secrets.token_urlsafe(32)
    d["id"] = token_id(code)
    await store.save_device(d)
    approved = await store.device(d["id"])
    await store.save_device(approved | {"status": "approved", "family": uuid.uuid4().hex})
    results = await _all(*(store.take_device(code) for _ in range(5)))
    assert len([r for r in results if isinstance(r, dict)]) == 1, results


async def test_a_swap_from_a_value_already_replaced_loses(store: Any) -> None:
    from server.core.ch import get_client

    ch, key, exp = get_client(), f"test:{uuid.uuid4().hex}", int(time.time()) + 60
    assert await claims.swap(ch, key, None, "v1", exp) == "v1"
    first, second = await _all(
        claims.swap(ch, key, "v1", "a", exp), claims.swap(ch, key, "v1", "b", exp)
    )
    assert sorted([first, second]) in (["a", "a"], ["b", "b"])  # both see the one winner
    assert await claims.swap(ch, key, "v1", "late", exp) in ("a", "b")


async def test_of_concurrent_changes_of_one_key_one_lands(store: Any) -> None:
    from server.core.ch import get_client

    ch, key, exp = get_client(), f"test:{uuid.uuid4().hex}", int(time.time()) + 60
    created = await _all(*(claims.swap(ch, key, None, f"new{i}", exp) for i in range(5)))
    first = [c for c in created if isinstance(c, str)]
    assert len(set(first)) == 1, created  # every caller that got an answer saw the one key
    swapped = await _all(*(claims.swap(ch, key, first[0], f"v{i}", exp) for i in range(10)))
    answers = {s for s in swapped if isinstance(s, str)}
    assert len(answers) == 1, swapped
    assert all(isinstance(s, str | claims.Busy) for s in swapped), swapped
    assert await claims.get(ch, key) == answers.pop()


async def test_a_spend_whose_answer_keeper_lost_is_no_replay_on_retry(
    store: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    token = secrets.token_urlsafe(32)
    await store.save_refresh(token, _grant("loom-cli"))
    real = claims.get
    failed = False

    async def get(ch: Any, key: str) -> str | None:
        nonlocal failed
        if not failed:  # the spend landed, then Keeper failed on the read-back
            failed = True
            raise claims.Busy(key)
        return await real(ch, key)

    monkeypatch.setattr(claims, "get", get)
    with pytest.raises(claims.Busy):  # the client is told to retry
        await store.take_refresh(token, "loom-cli")
    assert await store.take_refresh(token, "loom-cli") is not None  # and the retry works


async def test_a_new_key_whose_answer_keeper_lost_is_undone(
    store: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    grant, token = _grant("loom-cli"), secrets.token_urlsafe(32)
    real = claims.get
    failed = False

    async def get(ch: Any, key: str) -> str | None:
        nonlocal failed
        if key.startswith("family:") and not failed:  # the insert landed, the read-back failed
            failed = True
            raise claims.Busy(key)
        return await real(ch, key)

    monkeypatch.setattr(claims, "get", get)
    with pytest.raises(claims.Busy):
        await store.save_refresh(token, grant)  # the code exchange answers 503
    retried = secrets.token_urlsafe(32)  # the retried exchange mints a new token
    await store.save_refresh(retried, grant)
    assert await store.take_refresh(retried, "loom-cli") is not None


async def test_two_people_signing_in_on_one_code_at_once_end_it_for_both(store: Any) -> None:
    d, user_code = _device()
    await store.save_device(d)
    alice = ("alice@example.com", "claims-it", ["alice"], ["writer"])
    mallory = ("mallory@example.com", "claims-it", ["mallory"], ["writer"])
    pages = await _all(
        device.signed_in(user_code, alice, ""), device.signed_in(user_code, mallory, "")
    )
    codes = sorted(p.status_code for p in pages)
    # One signs in first; the other then finds it taken, and the grant ends.
    assert codes == [200, 409], codes
    found = await store._device(d["id"])
    assert found is not None and found[0]["status"] == "denied"


async def test_one_approval_ticket_approves_once(store: Any) -> None:
    d, user_code = _device()
    await store.save_device(d)
    page = await device.signed_in(
        user_code, ("alice@example.com", "claims-it", ["alice"], ["writer"]), ""
    )
    ticket = re.search(r'name="ticket" value="([^"]+)"', page.body.decode())
    assert ticket
    app = FastAPI()
    app.add_exception_handler(oauth.OAuthError, oauth.oauth_error_response)
    app.include_router(device.router)
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as c:
        answers = await _all(
            *(
                c.post(
                    "/oauth/device/approve",
                    data={"user_code": user_code, "ticket": ticket.group(1), "decision": "approve"},
                )
                for _ in range(5)
            )
        )
    approved = [a for a in answers if a.status_code == 200 and "signed in" in a.text]
    assert len(approved) == 1, [a.status_code for a in answers]


async def test_polling_a_pending_device_grant_writes_nothing(
    store: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    d, _ = _device()
    code = secrets.token_urlsafe(32)
    d["id"] = token_id(code)
    await store.save_device(d)
    swaps: list[str] = []
    real = store._swap

    async def swap(key: str, old: str | None, new: str, expires_at: int) -> str | None:
        swaps.append(key)
        return await real(key, old, new, expires_at)

    monkeypatch.setattr(store, "_swap", swap)
    polled = await store.take_device(code)
    assert polled is not None and polled["status"] == "pending"
    assert swaps == []


async def test_an_owed_revocation_counts_in_every_process(store: Any) -> None:
    from server.auth import revocation

    family = uuid.uuid4().hex
    await store.owe_revocation(family, "logout")
    try:
        await revocation.refresh()  # what every process loads, at boot and on its cadence
        assert revocation.is_revoked(family)
    finally:  # an owed row has no org for the session purge to find
        await _delete(
            "DELETE FROM loom.oauth_state WHERE record_type = 'revocation_owed' AND id = {v:String}",
            family,
        )


async def test_a_session_another_process_ended_reads_as_ended(
    store: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    from server.auth import revocation

    family = uuid.uuid4().hex
    assert not await revocation.revoked_outright(family)
    await revocation.revoke(family, reason="logout", revoked_by="claims-it")
    try:
        monkeypatch.setattr(revocation, "_revoked_jtis", frozenset())  # this process lags
        assert await revocation.revoked_outright(family)
    finally:  # revoked_tokens has no org column for the session purge to match
        await _delete("DELETE FROM loom.revoked_tokens WHERE jti = {v:String}", family)


async def _end(store: Any, grant: Grant) -> FamilyEnd:
    return await store.end_family(grant["family"], grant["exp"], grant["exp"] + 60)


async def test_enders_at_once_end_the_key_once_and_the_current_token_reads_it(
    store: Any,
) -> None:
    grant, token = _grant("loom-cli"), secrets.token_urlsafe(32)
    await store.save_refresh(token, grant)
    ends = await _all(*(_end(store, grant) for _ in range(5)))
    assert all(isinstance(e, FamilyEnd) for e in ends), ends
    assert sorted(e.by_this_call for e in ends) == [False] * 4 + [True]
    assert len({e.at for e in ends}) == 1  # every ender reports the one end
    with pytest.raises(SessionEnded) as ended:
        await store.take_refresh(token, "loom-cli")
    assert ended.value.ended_at == ends[0].at


async def test_an_ender_whose_read_was_stale_finds_the_first_end(
    store: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    grant = _grant("loom-cli")
    await store.save_refresh(secrets.token_urlsafe(32), grant)
    key = f"family:{grant['family']}"
    before = await store._get(key)
    first = await _end(store, grant)
    real, reads = store._get, iter([before])

    async def stale_once(k: str) -> str | None:
        return next(reads, None) or await real(k)

    monkeypatch.setattr(store, "_get", stale_once)  # its update then matches no row
    assert await _end(store, grant) == FamilyEnd(first.at, by_this_call=False)


async def test_a_key_read_as_absent_is_found_by_the_insert_and_ended(
    store: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    grant, token = _grant("loom-cli"), secrets.token_urlsafe(32)
    await store.save_refresh(token, grant)
    real, lagged = store._get, []

    async def lagging_once(k: str) -> str | None:
        if not lagged:
            lagged.append(k)
            return None  # a Keeper replica that has not seen the key yet
        return await real(k)

    monkeypatch.setattr(store, "_get", lagging_once)  # the strict insert meets "Node exists"
    assert (await _end(store, grant)).by_this_call
    value = await real(f"family:{grant['family']}")
    assert value is not None and value.startswith("1:ended:")  # past generation 0
    with pytest.raises(SessionEnded):
        await store.take_refresh(token, "loom-cli")


async def test_the_ended_sessions_among_many_keys_are_read_at_once(store: Any) -> None:
    live, ended = _grant("loom-cli"), _grant("loom-cli")
    await store.save_refresh(secrets.token_urlsafe(32), live)
    await store.save_refresh(secrets.token_urlsafe(32), ended)
    await _end(store, ended)
    families = [live["family"], ended["family"], uuid.uuid4().hex]
    assert await store.ended_families(families) == {ended["family"]}


async def test_a_first_issue_after_its_key_was_created_ended_saves_nothing(store: Any) -> None:
    grant = _grant("loom-mcp")
    assert (await _end(store, grant)).by_this_call  # a replayed code, before the first save
    with pytest.raises(SessionEnded):
        await store.save_refresh(secrets.token_urlsafe(32), grant)


async def test_a_refresh_whose_key_ended_while_spending_saves_nothing(store: Any) -> None:
    old, new = secrets.token_urlsafe(32), secrets.token_urlsafe(32)
    await store.save_refresh(old, _grant("loom-cli"))
    grant = await store.take_refresh(old, "loom-cli")  # the key holds the spend
    assert (await _end(store, grant)).by_this_call  # a logout meanwhile
    with pytest.raises(SessionEnded):
        await store.save_refresh(new, {**grant, "generation": grant["generation"] + 1})
    with pytest.raises(SessionEnded):  # the spent token is still the current one
        await store.take_refresh(old, "loom-cli")


async def test_past_its_rows_window_an_ended_session_stays_refused(store: Any) -> None:
    from server.core.ch import get_client

    grant, token = _grant("loom-cli"), secrets.token_urlsafe(32)
    await store.save_refresh(token, grant)
    await _end(store, grant)
    key = f"family:{grant['family']}"
    held = await store._get(key)
    generation, _, at, nonce = held.split(":")
    long_ago = f"{generation}:ended:{int(at) - oauth._session_row_s()}:{nonce}"
    assert await claims.swap(get_client(), key, held, long_ago, grant["exp"]) == long_ago
    with pytest.raises(SessionEnded) as ended:
        await store.take_refresh(token, "loom-cli")
    refused = await oauth._refuse_ended_session(ended.value)
    assert refused.error == "invalid_grant"
    assert not await store.revocation_stored(grant["family"])  # the key answered alone


async def test_the_sweep_worker_drops_keys_once_their_credential_expired(store: Any) -> None:
    import importlib

    from server.core.ch import get_client
    from server.workers.registry import _WORKERS

    row = next(w for w in _WORKERS if w.name == "oauth_signin_state_sweep")
    sweep = getattr(importlib.import_module(row.module), row.pass_attr)

    ch, old, fresh = get_client(), f"test:{uuid.uuid4().hex}", f"test:{uuid.uuid4().hex}"
    await claims.swap(ch, old, None, "x", int(time.time()) - 60)
    await claims.swap(ch, fresh, None, "y", int(time.time()) + 60)
    await sweep()
    assert await claims.get(ch, old) is None
    assert await claims.get(ch, fresh) == "y"


class _OwnTable:
    """The ClickHouse client, with loom.oauth_signin_state replaced by a table of the test's."""

    def __init__(self, ch: Any, table: str) -> None:
        self._ch, self._table = ch, table

    def _sql(self, sql: str) -> str:
        return sql.replace("loom.oauth_signin_state", self._table)

    async def execute(self, sql: str, *args: Any, **kwargs: Any) -> Any:
        return await self._ch.execute(self._sql(sql), *args, **kwargs)

    async def query_one(self, sql: str, *args: Any, **kwargs: Any) -> Any:
        return await self._ch.query_one(self._sql(sql), *args, **kwargs)

    async def query_all(self, sql: str, *args: Any, **kwargs: Any) -> Any:
        return await self._ch.query_all(self._sql(sql), *args, **kwargs)


async def _sweep_table(ch: Any, name: str, expired: int, fresh: int) -> None:
    """A sign-in state table of the test's own, at a Keeper path of its own, holding
    `expired` keys past their expiry (`old:<i>`) and `fresh` ones (`new:<i>`)."""
    await ch.execute(
        f"CREATE TABLE loom.{name} (claim_key String, value String, expires_at UInt32) "
        f"ENGINE = KeeperMap('/loom/tests/{name}', 2000) PRIMARY KEY claim_key"
    )
    now = int(time.time())
    await ch.execute(
        f"INSERT INTO loom.{name} SELECT concat('old:', toString(number)), 'x', "
        f"{now - 60} FROM numbers({expired})"
    )
    await ch.execute(
        f"INSERT INTO loom.{name} SELECT concat('new:', toString(number)), 'y', "
        f"{now + 600} FROM numbers({fresh})"
    )


async def _sweep_statements(ch: Any, name: str, tag: str) -> list[dict[str, Any]]:
    """The sweep's statements on loom.<name>, oldest first, from system.query_log."""
    await ch.execute("SYSTEM FLUSH LOGS query_log")
    return await ch.query_all(
        "SELECT query_kind, query, ProfileEvents['ZooKeeperList'] AS lists, "
        "Settings['max_execution_time'] AS max_s FROM system.query_log "
        "WHERE type = 'QueryFinish' AND startsWith(log_comment, {tag:String}) "
        "AND position(query, {t:String}) > 0 AND query NOT LIKE 'INSERT%' "
        "ORDER BY event_time_microseconds",
        {"tag": tag, "t": f"loom.{name}"},
    )


async def test_the_sweep_deletes_every_expired_key_with_point_deletes(store: Any) -> None:
    """One round reads the expired keys and deletes them 500 to a statement; each
    DELETE reaches its keys as point reads, with no list of the table."""
    from server.core.ch import get_client, query_tag

    ch, name = get_client(), f"signin_sweep_{uuid.uuid4().hex[:12]}"
    await _sweep_table(ch, name, expired=1201, fresh=3)
    tag = f"test.signin_sweep.{name}"
    try:
        with query_tag(tag):
            done = await claims.sweep_keys(
                _OwnTable(ch, f"loom.{name}"), stop_at=time.monotonic() + 450
            )
        assert done == claims.Swept(
            expired_seen=1201, batches_deleted=3, batches_voided=0, reads=1, stopped_short=0
        )
        rows = await ch.query_all(f"SELECT claim_key FROM loom.{name} ORDER BY claim_key")
        assert [r["claim_key"] for r in rows] == ["new:0", "new:1", "new:2"]
        log = await _sweep_statements(ch, name, tag)
        assert [r["query_kind"] for r in log] == ["Select", "Alter", "Alter", "Alter"]
        assert log[0]["max_s"] == "300"
        assert [int(r["lists"]) for r in log[1:]] == [0, 0, 0]
    finally:
        await ch.execute(f"DROP TABLE IF EXISTS loom.{name} SYNC")


async def test_the_sweep_rounds_reach_every_expired_key_on_keeper(
    store: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    from server.core.ch import get_client, query_tag

    monkeypatch.setattr(claims, "_KEYS_PER_ROUND", 600)
    ch, name = get_client(), f"signin_rounds_{uuid.uuid4().hex[:12]}"
    await _sweep_table(ch, name, expired=1201, fresh=3)
    tag = f"test.signin_sweep.{name}"
    try:
        with query_tag(tag):
            done = await claims.sweep_keys(
                _OwnTable(ch, f"loom.{name}"), stop_at=time.monotonic() + 450
            )
        assert done == claims.Swept(
            expired_seen=1201, batches_deleted=5, batches_voided=0, reads=3, stopped_short=0
        )
        row = await ch.query_one(
            f"SELECT count() AS n FROM loom.{name} WHERE expires_at < toUInt32(now())"
        )
        assert row is not None and int(row["n"]) == 0
        row = await ch.query_one(f"SELECT count() AS n FROM loom.{name}")
        assert row is not None and int(row["n"]) == 3
        log = await _sweep_statements(ch, name, tag)
        kinds = [r["query_kind"] for r in log]
        assert kinds == ["Select", "Alter", "Alter", "Select", "Alter", "Alter", "Select", "Alter"]
        assert [int(r["lists"]) for r in log if r["query_kind"] == "Select"] == [1, 1, 1]
        assert [int(r["lists"]) for r in log if r["query_kind"] == "Alter"] == [0] * 5
    finally:
        await ch.execute(f"DROP TABLE IF EXISTS loom.{name} SYNC")


class _RenewsAfterRead(_OwnTable):
    """Renews a key of the second batch once the sweep's read has returned it, as a
    sign-in would."""

    renewed = ""

    async def query_all(self, sql: str, *args: Any, **kwargs: Any) -> Any:
        rows = await super().query_all(sql, *args, **kwargs)
        self.renewed = str(rows[700]["claim_key"])
        assert await claims.swap(self, self.renewed, "x", "renewed", int(time.time()) + 600)
        return rows


async def test_a_key_renewed_after_the_sweep_read_it_stays(store: Any) -> None:
    """Each batch's DELETE checks the expiry again: a key renewed between the round's
    read and its batch is not deleted."""
    from server.core.ch import get_client

    ch, name = get_client(), f"signin_renew_{uuid.uuid4().hex[:12]}"
    await _sweep_table(ch, name, expired=1201, fresh=0)
    own = _RenewsAfterRead(ch, f"loom.{name}")
    try:
        done = await claims.sweep_keys(own, stop_at=time.monotonic() + 450)
        assert (done.expired_seen, done.batches_voided) == (1201, 0)
        rows = await ch.query_all(f"SELECT claim_key, value FROM loom.{name}")
        assert [(r["claim_key"], r["value"]) for r in rows] == [(own.renewed, "renewed")]
    finally:
        await ch.execute(f"DROP TABLE IF EXISTS loom.{name} SYNC")


async def test_at_the_key_limit_a_new_key_is_refused_and_a_session_key_still_moves(
    store: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The limit docs/operations/sso.md states: a sign-in that needs a new key
    fails and health says so, while a refresh moves its session's key in place."""
    from server.core.ch import get_client

    ch, name = get_client(), f"signin_limit_{uuid.uuid4().hex[:12]}"
    await ch.execute(
        f"CREATE TABLE loom.{name} (claim_key String, value String, expires_at UInt32) "
        f"ENGINE = KeeperMap('/loom/tests/{name}', 3) PRIMARY KEY claim_key"
    )
    monkeypatch.setattr(claims, "_full_at", None)
    own, exp = _OwnTable(ch, f"loom.{name}"), int(time.time()) + 600
    try:
        for i in range(3):
            assert await claims.swap(own, f"family:{i}", None, f"v{i}", exp) == f"v{i}"
        with pytest.raises(claims.Busy) as refused:
            await claims.swap(own, "family:3", None, "v3", exp)
        assert "LIMIT_EXCEEDED" in str(refused.value.__cause__)
        assert claims.full()
        assert await claims.swap(own, "family:0", "v0", "v0-next", exp) == "v0-next"
    finally:
        await ch.execute(f"DROP TABLE IF EXISTS loom.{name} SYNC")


def _key_limit_migration(name: str) -> str:
    """Migration 181's statement, on table loom.<name> at a Keeper path of the test's."""
    path = Path(__file__).resolve().parents[2] / "schemas" / "migrations"
    sql = (path / "181_oauth_signin_state_key_limit.sql").read_text().split(";")[0]
    sql = sql.replace("'/loom/oauth_signin_state'", f"'/loom/tests/{name}'")
    return sql.replace("loom.oauth_signin_state", f"loom.{name}")


async def test_the_key_limit_migration_keeps_every_key_and_raises_the_limit(store: Any) -> None:
    """Migration 181 replaces the table to raise its key limit: run on a full table
    of the test's own, it keeps the keys and takes new ones."""
    from server.core.ch import get_client

    ch, name = get_client(), f"signin_raise_{uuid.uuid4().hex[:12]}"
    own = _OwnTable(ch, f"loom.{name}")
    await ch.execute(
        f"CREATE TABLE loom.{name} (claim_key String, value String, expires_at UInt32) "
        f"ENGINE = KeeperMap('/loom/tests/{name}', 3) PRIMARY KEY claim_key"
    )
    exp = int(time.time()) + 600
    try:
        for i in range(3):
            assert await claims.swap(own, f"family:{i}", None, f"v{i}", exp) == f"v{i}"
        await ch.execute(_key_limit_migration(name))
        assert await claims.get(own, "family:0") == "v0"
        assert await claims.swap(own, "family:3", None, "v3", exp) == "v3"
        row = await ch.query_one(f"SELECT count() AS n FROM loom.{name}")
        assert row is not None and int(row["n"]) == 4
    finally:
        await ch.execute(f"DROP TABLE IF EXISTS loom.{name} SYNC")


async def test_the_migrated_table_carries_the_raised_key_limit(store: Any) -> None:
    from server.core.ch import get_client

    row = await get_client().query_one(
        "SELECT engine_full FROM system.tables "
        "WHERE database = currentDatabase() AND name = 'oauth_signin_state'"
    )
    assert row is not None and ", 2000000) PRIMARY KEY claim_key" in str(row["engine_full"])


async def test_a_grant_put_back_wins_over_one_a_replica_ahead_wrote(store: Any) -> None:
    # A faster replica wrote the grant; this one puts it back with the IdP
    # token it rotated, and that one must be what FINAL serves.
    from server.auth.oauth_store import _REFRESH_TYPE, UPSTREAM_PURPOSE
    from server.core.ch import get_client
    from server.core.secrets_at_rest import seal

    rid, grant = token_id(secrets.token_urlsafe(32)), _grant("loom-mcp")
    ahead = time.time_ns() + 4 * 10**9
    row = {
        "record_type": _REFRESH_TYPE,
        "id": rid,
        "client_id": grant["client_id"],
        "subject": grant["subject"],
        "org": grant["org"],
        "namespaces": grant["namespaces"],
        "roles": grant["roles"],
        "expires_at": int(grant["exp"]),
        "family": grant["family"],
        "generation": 0,
        "upstream_refresh": seal(UPSTREAM_PURPOSE, "spent-upstream"),
        "version": ahead,
    }
    await get_client().insert("loom.oauth_state", [row])
    await store._save_refresh_grant(rid, {**grant, "upstream_refresh": "rotated-upstream"})
    kept = await store.refresh_grant(rid)
    assert kept is not None and kept["upstream_refresh"] == "rotated-upstream"


async def test_reseal_counts_a_sign_in_in_flight_under_the_previous_root(
    store: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    from server.cli.secrets import in_flight
    from server.core.ch import get_client
    from server.core.secrets_at_rest import seal
    from server.settings import settings

    old, new = secrets.token_hex(16), secrets.token_hex(16)
    monkeypatch.setattr(settings, "jwt_secret", old)
    state = secrets.token_hex(8)
    sealed = seal(oauth.UPSTREAM_PURPOSE, "idp-refresh")
    await store.save_pending(state, {"kind": "connect", "upstream_refresh": sealed}, ttl=60)
    try:
        monkeypatch.setattr(settings, "jwt_secret", new)
        monkeypatch.setattr(settings, "jwt_secret_previous", old)
        pending, until = await in_flight(get_client())
        assert pending == 1 and until >= int(time.time()) + 50
    finally:
        await _delete(
            "ALTER TABLE loom.oauth_signin_state DELETE WHERE claim_key = {v:String}",
            f"pending:{state}",
        )
    assert (await in_flight(get_client()))[0] == 0  # expired and swept
