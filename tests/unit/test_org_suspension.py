"""Suspending an org (docs/architecture/cells.md, "Suspending an org"): org.update's state on
the first cell, which the router writes; the carry of a rewound state; the refresh and
device grants, which mint nothing for an org that is not active; and, with no router under
the ClickHouse authority, the deployment's own directory, which every process reads and
refuses as a cell's registry does. The router's statements and the ClickHouse table run
against real stores in tests/integration/test_org_directory_pg.py and
tests/integration/test_org_owner_claims_ch.py."""

from __future__ import annotations

import inspect
import time
from collections.abc import Iterator
from contextlib import asynccontextmanager
from datetime import datetime, timedelta
from typing import Any, get_args

import pytest

from server.auth import local_orgs, oauth, oidc, tenancy
from server.core import instances, org_names, org_registry
from server.core.errors import BackendUnavailableError, OrgSuspendedError, ValidationError
from server.core.paths import MIGRATIONS_DIR
from server.identity.api.models_org import OrgUpdateInput
from server.identity.app import orgs as handlers
from server.identity.store import org_replica
from server.identity.workers import org_directory_sync
from server.operations.base import Role
from server.router import directory, orgs
from server.router.org_routes import _carried
from server.settings import settings
from tests.unit.clock_fake import ManualClock
from tests.unit.principals import acting_as, principal
from tests.unit.test_org_owner_claims import _Directory, _routes
from tests.unit.test_scim_people import people as people
from tests.unit.test_scim_sessions import grant
from tests.unit.test_scim_sessions import session as session

# A platform admin whose token acts in another org than the one it suspends.
ADMIN = principal(Role.PLATFORM_ADMIN, org="ops")


def test_the_writers_of_this_build_take_active_and_suspended_only() -> None:
    """The release before this one refuses every state but active, so this one may write
    `suspended` (docs/architecture/rolling-upgrades.md, rule 3); a create, backfill and
    the configuration still write `active` alone."""
    assert get_args(org_names.OrgState) == ("active", "suspended")
    assert OrgUpdateInput(name="a", version=1, state="suspended").state == "suspended"
    for writer in (orgs.create, orgs.backfill, directory.register_orgs):
        assert "state" not in inspect.signature(writer).parameters
    assert "state" in inspect.signature(orgs.update).parameters


def test_the_state_migration_is_the_file_that_adds_the_column() -> None:
    path = MIGRATIONS_DIR / f"{local_orgs.STATE_MIGRATION}_org_directory_state.sql"
    assert "ADD COLUMN IF NOT EXISTS state" in path.read_text()


# -- on a cell: org.update and the router ----------------------------------------------------


class _Suspending(_Directory):
    """The router's routes, which take a state as the router does."""

    def _update(self, body: dict[str, Any]) -> dict[str, Any]:
        row = self.rows[body["name"]]
        if "state" in body:
            if body["state"] == "suspended":
                row["suspended_at"] = row.get("suspended_at") or self.now.isoformat()
            else:
                row["suspended_at"] = None
            row["state"] = body["state"]
        return super()._update(body)


@pytest.fixture
def router_directory(monkeypatch: pytest.MonkeyPatch) -> Iterator[_Suspending]:
    from server.auth import org_claims
    from server.core import cell, org_admins

    fake = _Suspending()
    monkeypatch.setattr(type(settings), "auth_actually_required", lambda self: True)
    monkeypatch.setattr(settings, "cell", "eu-1")
    monkeypatch.setattr(settings, "jwt_secret", "s" * 40)
    monkeypatch.setattr(cell, "is_first", lambda: True)
    monkeypatch.setattr(tenancy, "ask_router", fake.ask)
    monkeypatch.setattr(org_admins, "claimable", fake.claimable)
    assert org_claims.org_directory() is org_claims._ROUTER
    yield fake


async def test_org_update_suspends_and_reactivates_through_the_router(
    router_directory: _Suspending, monkeypatch: pytest.MonkeyPatch
) -> None:
    from server.identity.api.models_org import OrgCreateInput

    with acting_as(ADMIN):
        await handlers.handle_create(OrgCreateInput(name="acme"))
        sent: list[dict[str, Any]] = []
        real = router_directory.ask

        async def _recording(org: str, what: str, method: str, path: str, **kw: Any) -> Any:
            if path.endswith("/update"):
                sent.append(kw["json"])
            return await real(org, what, method, path, **kw)

        monkeypatch.setattr(tenancy, "ask_router", _recording)
        held = await handlers.handle_update(
            OrgUpdateInput(name="acme", version=1, state="suspended")
        )
        assert (held.state, held.version) == ("suspended", 2) and held.suspended_at
        assert sent[-1] == {
            "name": "acme",
            "version": 1,
            "actor": sent[-1]["actor"],
            "state": "suspended",
        }
        back = await handlers.handle_update(OrgUpdateInput(name="acme", version=2, state="active"))
        assert (back.state, back.suspended_at) == ("active", None)


async def test_a_state_is_the_updates_one_change(router_directory: _Suspending) -> None:
    with acting_as(ADMIN), pytest.raises(ValidationError, match="one change"):
        await handlers.handle_update(
            OrgUpdateInput(name="acme", version=1, state="suspended", display_name="X")
        )
    with pytest.raises(Exception, match="literal_error|Input should be"):
        OrgUpdateInput(name="acme", version=1, state="deleted")  # type: ignore[arg-type]


async def test_a_router_of_the_build_before_suspension_answers_no_suspended_at(
    router_directory: _Suspending,
) -> None:
    from server.identity.api.models_org import OrgGetInput

    router_directory.rows["acme"] = {
        **{k: None for k in ("owner_claim_sha256", "owner_claim_expires_at", "claimed_at")},
        "org": "acme",
        "state": "active",
        "display_name": "acme",
        "legacy_name": False,
        "origin": "backfill",
        "version": 1,
        "cell": "eu-1",
        "created_at": router_directory.now.isoformat(),
        "updated_at": router_directory.now.isoformat(),
        "request_hash": None,
        "owner_claim_version": 0,
    }
    with acting_as(ADMIN):
        got = await handlers.handle_get(OrgGetInput(name="acme"))
    assert got.suspended_at is None and got.state == "active"


def test_the_router_refuses_a_state_it_does_not_write() -> None:
    client = _routes()
    update = {"name": "acme", "version": 1, "actor": "a", "state": "deleted"}
    r = client.post("/cells/v1/cells/eu-1/orgs/update", json=update)
    assert r.status_code == 400 and "active or suspended" in r.json()["error"]


def test_the_router_takes_a_carry_with_or_without_a_state() -> None:
    row = {
        "org": "acme",
        "version": 3,
        "display_name": "Acme",
        "legacy_name": False,
        "origin": "admin",
    }
    assert _carried(dict(row)) == row  # a cell of the build before suspension
    assert _carried({**row, "state": "suspended"}) == {**row, "state": "suspended"}
    # A deletion a directory restore rewound is carried back too (test_org_deletion.py).
    assert _carried({**row, "state": "deleted"}) == {**row, "state": "deleted"}
    for bad in ("purged", None, 1):
        assert _carried({**row, "state": bad}) is None


async def test_the_carry_posts_the_state_only_to_a_router_that_answers_it(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    posted: list[dict[str, Any]] = []

    async def _ask(what: str, method: str, path: str, **kw: Any) -> dict[str, Any]:
        posted.append(kw["json"])
        return {}

    monkeypatch.setattr(org_directory_sync, "ask", _ask)
    mine = {"org": "acme", "state": "suspended", "version": 3}
    await org_directory_sync._carry(dict(mine), {"org": "acme", "version": 1, "suspended_at": None})
    await org_directory_sync._carry(dict(mine), {"org": "acme", "version": 1})
    assert posted == [mine, {"org": "acme", "version": 3}]
    assert "state" in org_replica._LOCAL


# -- the grants ------------------------------------------------------------------------------


FORM = {"client_id": "unit-client", "refresh_token": "unit-refresh"}


class _Store:
    """The session store's grant reads and saves, counted from when it is installed: a
    refresh refused before its spend reads one grant and saves none (no put-back)."""

    def __init__(self, store: Any, monkeypatch: pytest.MonkeyPatch) -> None:
        self.store = store
        self.reads = self.saves = 0
        read, save = store.refresh_grant, store.save_refresh

        async def reading(rid: str) -> Any:
            self.reads += 1
            return await read(rid)

        async def saving(token: str, g: Any) -> None:
            self.saves += 1
            await save(token, g)

        monkeypatch.setattr(store, "refresh_grant", reading)
        monkeypatch.setattr(store, "save_refresh", saving)

    def key(self) -> str | None:
        return self.store.keeper.get("family:unit-family")


async def _saved(session: dict[str, Any], monkeypatch: pytest.MonkeyPatch, **g: Any) -> _Store:
    """`unit-refresh` saved as the session's current token, then the store counted."""
    await session["store"].save_refresh("unit-refresh", grant(**g))
    return _Store(session["store"], monkeypatch)


@pytest.fixture
def cell_states(monkeypatch: pytest.MonkeyPatch) -> Iterator[dict[str, str]]:
    """A cell whose loaded registry map holds acme suspended; a test edits the map."""
    monkeypatch.setattr(settings, "cell", "eu-1")
    org_registry._reset_for_tests()
    states = {"acme": "suspended"}
    monkeypatch.setattr(org_registry, "_loaded", True)
    monkeypatch.setattr(org_registry, "_orgs", states)
    yield states
    org_registry._reset_for_tests()


async def test_a_refresh_in_a_suspended_org_mints_nothing_and_keeps_the_session(
    session: dict[str, Any], cell_states: dict[str, str], monkeypatch: pytest.MonkeyPatch
) -> None:
    with pytest.raises(oauth.OrgSuspendedGrantError) as refused:
        await oauth.issue_tokens(grant(), "unit-client", since=int(time.time()))
    assert refused.value.status_code == 403 and not session["minted"]
    counted = await _saved(session, monkeypatch)
    key = counted.key()
    with pytest.raises(oauth.OrgSuspendedGrantError):
        await oauth._refresh_token_grant(FORM)
    # Refused before the spend: the session key is as it was and nothing is put back, and
    # the IdP refresh token is neither spent nor revoked.
    assert counted.key() == key and counted.saves == 0
    assert not session["minted"] and not session["rotated"] and not session["revoked"]
    # Active again: the same refresh token refreshes, as it does while both it and the IdP
    # token are live. A long suspension can outlast either, and then the session ends.
    cell_states["acme"] = "active"
    await oauth._refresh_token_grant(FORM)
    assert session["minted"] and not session["revoked"]
    assert session["rotated"] == ["unit-upstream-old"]


async def test_a_suspended_refresh_asked_again_reads_no_grant(
    session: dict[str, Any], cell_states: dict[str, str], monkeypatch: pytest.MonkeyPatch
) -> None:
    counted = await _saved(session, monkeypatch)
    for _ in range(3):
        with pytest.raises(oauth.OrgSuspendedGrantError):
            await oauth._refresh_token_grant(FORM)
    # The first refusal read the grant; the next ones answer from the registry alone.
    assert counted.reads == 1 and counted.saves == 0 and not session["rotated"]
    cell_states["acme"] = "active"
    await oauth._refresh_token_grant(FORM)
    assert counted.reads == 2 and session["rotated"] == ["unit-upstream-old"]
    assert oauth.token_id("unit-refresh") not in oauth._suspended_refresh


async def test_a_refresh_in_a_deleting_org_is_refused_and_not_held(
    session: dict[str, Any], cell_states: dict[str, str], monkeypatch: pytest.MonkeyPatch
) -> None:
    cell_states["acme"] = org_names.DELETING
    counted = await _saved(session, monkeypatch)
    for _ in range(2):
        with pytest.raises(oauth.OrgSuspendedGrantError):
            await oauth._refresh_token_grant(FORM)
    # Only a suspended org's refusal is held: the held check answers no other state.
    assert oauth.token_id("unit-refresh") not in oauth._suspended_refresh
    assert counted.reads == 2 and counted.saves == 0 and not session["rotated"]


@pytest.mark.parametrize("change", ["client", "expired", "deleting"])
async def test_a_held_refusal_is_dropped_when_it_no_longer_fits(
    session: dict[str, Any],
    cell_states: dict[str, str],
    monkeypatch: pytest.MonkeyPatch,
    change: str,
) -> None:
    from server.core import ttl_cache

    clock = ManualClock(t=time.monotonic())
    monkeypatch.setattr(ttl_cache, "time", clock)  # not time.monotonic: asyncio reads that
    # Before the cache's TTL, as a grant's exp (its last mint plus 30 days) usually is.
    start = time.time()
    exp = int(start) + 600
    counted = await _saved(session, monkeypatch, exp=exp)
    with pytest.raises(oauth.OrgSuspendedGrantError):
        await oauth._refresh_token_grant(FORM)
    form = dict(FORM)
    if change == "client":
        form["client_id"] = "another-client"
    elif change == "expired":  # the held entry lives until the grant's exp, not the cache's TTL
        # The put reads the wall clock after `start`, so this passes its expiry however
        # long the refusal took.
        clock.advance(exp - start + 1)
        monkeypatch.setattr(time, "time", lambda: exp + 1)
    else:  # the org_delete job erases the org's grant rows while the org is deleting
        cell_states["acme"] = org_names.DELETING
        session["store"].refresh.clear()
    # The full path answers: the grant read finds no token this client may refresh.
    with pytest.raises(oauth.OAuthError) as refused:
        await oauth._refresh_token_grant(form)
    assert refused.value.error == "invalid_grant" and counted.reads == 2
    assert oauth.token_id("unit-refresh") not in oauth._suspended_refresh
    assert counted.saves == 0 and not session["rotated"] and not session["revoked"]


async def test_the_refused_token_record_drops_its_oldest_past_the_cap(
    session: dict[str, Any], cell_states: dict[str, str], monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(oauth._suspended_refresh, "_maxsize", 2)
    for n in range(3):
        await session["store"].save_refresh(f"unit-refresh-{n}", grant(family=f"unit-{n}"))
    counted = _Store(session["store"], monkeypatch)

    async def refused(n: int) -> None:
        with pytest.raises(oauth.OrgSuspendedGrantError):
            await oauth._refresh_token_grant({**FORM, "refresh_token": f"unit-refresh-{n}"})

    evicted = oauth._suspended_refresh.evicted
    for n in range(3):
        await refused(n)
    assert oauth._suspended_refresh.evicted == evicted + 1  # the first, for the third
    await refused(1)
    await refused(2)
    assert counted.reads == 3
    await refused(0)  # its grant is read once more
    assert counted.reads == 4


async def test_a_refresh_in_an_org_the_registry_lacks_is_retired_once(
    session: dict[str, Any], cell_states: dict[str, str], monkeypatch: pytest.MonkeyPatch
) -> None:
    async def required_no_row(org: str) -> org_registry.RegistryAnswer:
        return org_registry.RegistryAnswer(None, required=True)

    monkeypatch.setattr(org_registry, "_loaded", False)
    monkeypatch.setattr(org_registry, "_read_row", required_no_row)
    counted = await _saved(session, monkeypatch)
    # Spent, then refused before the IdP call: the token is retired and its IdP token revoked.
    with pytest.raises(oauth.OAuthError) as refused:
        await oauth._refresh_token_grant(FORM)
    assert refused.value.error == "invalid_grant"
    assert "not registered here" in refused.value.description
    assert not session["rotated"] and session["revoked"] == ["unit-upstream-old"]
    with pytest.raises(oauth.OAuthError) as again:
        await oauth._refresh_token_grant(FORM)
    assert again.value.description == oauth._ended_session_error().description
    assert session["revoked"] == ["unit-upstream-old"] and counted.saves == 0


@pytest.mark.parametrize("meanwhile", ["suspended", "unreadable"])
async def test_a_registry_answer_that_changes_during_the_refresh_puts_the_rotated_token_back(
    session: dict[str, Any],
    cell_states: dict[str, str],
    monkeypatch: pytest.MonkeyPatch,
    meanwhile: str,
) -> None:
    """Active at the spend, then suspended or unreadable at the mint, after the IdP rotated:
    the token is put back with the IdP token the refresh rotated (a 503 the mint's check
    raised as an OAuthError would leave the key spending and that token held nowhere)."""
    cell_states["acme"] = "active"

    async def unreadable(org: str) -> org_registry.RegistryAnswer:
        raise BackendUnavailableError("the registry is away", operation="org_registry")

    async def rotate_then_change(current: Any, refresh: str, provider: Any) -> oidc.Refreshed:
        session["rotated"].append(current["upstream_refresh"])
        if meanwhile == "suspended":
            cell_states["acme"] = "suspended"
        else:
            monkeypatch.setattr(org_registry, "_loaded", False)
            monkeypatch.setattr(org_registry, "_read_row", unreadable)
        return oidc.Refreshed("unit-upstream-next", "", "")

    monkeypatch.setattr(oauth, "_ask_identity_provider", rotate_then_change)
    await session["store"].save_refresh("unit-refresh", grant())
    with pytest.raises(oauth.OAuthError) as refused:
        await oauth._refresh_token_grant(FORM)
    if meanwhile == "suspended":
        assert isinstance(refused.value, oauth.OrgSuspendedGrantError)
    else:
        assert refused.value.status_code == 503
    assert not session["minted"] and not session["revoked"]
    back = await session["store"].take_refresh("unit-refresh", "unit-client")
    assert back is not None and back["upstream_refresh"] == "unit-upstream-next"


async def test_a_person_scim_refuses_in_a_suspended_org_is_refused_after_reactivation(
    session: dict[str, Any], cell_states: dict[str, str], monkeypatch: pytest.MonkeyPatch
) -> None:
    counted = await _saved(session, monkeypatch, verified_email="missing@example.test")
    with pytest.raises(oauth.OrgSuspendedGrantError):
        await oauth._refresh_token_grant(FORM)
    assert counted.saves == 0 and not session["revoked"]
    cell_states["acme"] = "active"
    with pytest.raises(oauth.OAuthError) as refused:
        await oauth._refresh_token_grant(FORM)
    assert refused.value.error == "invalid_grant" and "provisioning" in refused.value.description
    assert session["revoked"] == ["unit-upstream-old"] and not session["rotated"]
    with pytest.raises(oauth.OAuthError) as again:  # retired
        await oauth._refresh_token_grant(FORM)
    assert again.value.description == oauth._ended_session_error().description


async def test_an_ended_session_in_a_suspended_org_answers_suspended_then_ended(
    session: dict[str, Any], cell_states: dict[str, str], monkeypatch: pytest.MonkeyPatch
) -> None:
    await session["store"].save_refresh("unit-refresh", grant())
    await oauth.end_session(grant(), "unit test")
    with pytest.raises(oauth.OrgSuspendedGrantError):
        await oauth._refresh_token_grant(FORM)
    cell_states["acme"] = "active"
    with pytest.raises(oauth.OAuthError) as refused:
        await oauth._refresh_token_grant(FORM)
    assert refused.value.description == oauth._ended_session_error().description
    assert not session["minted"] and not session["rotated"]


async def test_logout_in_a_suspended_org_ends_the_session(
    session: dict[str, Any], cell_states: dict[str, str]
) -> None:
    await session["store"].save_refresh("unit-refresh", grant())
    assert await oauth._log_out_refresh_token("unit-refresh", "unit-client")
    assert await session["store"].ended_families(["unit-family"]) == {"unit-family"}
    assert session["revoked"] == ["unit-upstream-old"]


# -- with no router ----------------------------------------------------------------------------


class _Reads:
    """The deployment's own directory's suspended orgs, as ClickHouse answers them."""

    def __init__(self) -> None:
        self.states: dict[str, str] = {}
        self.count = 0
        self.fail = False

    async def read(self) -> dict[str, str]:
        self.count += 1
        if self.fail:
            raise RuntimeError("ClickHouse is away")
        return dict(self.states)


@pytest.fixture
def local(monkeypatch: pytest.MonkeyPatch) -> Iterator[_Reads]:
    reads = _Reads()
    monkeypatch.setattr(type(settings), "auth_actually_required", lambda self: True)
    monkeypatch.setattr(settings, "cell", "")
    monkeypatch.setattr(settings, "storage_authority", "clickhouse")
    monkeypatch.setattr(org_registry._local, "_read", reads.read)
    org_registry._reset_for_tests()
    yield reads
    org_registry._reset_for_tests()


async def test_with_no_router_the_gate_refuses_a_suspended_org(local: _Reads) -> None:
    local.states = {"acme": "suspended"}
    assert org_registry.gates_locally()
    with pytest.raises(OrgSuspendedError):
        await tenancy.ensure_held("acme", principal(Role.WRITER))
    # A token of another org learns nothing of the org's state.
    with pytest.raises(PermissionError):
        await tenancy.ensure_held("acme", principal(Role.WRITER, org="other"))
    await tenancy.ensure_held("other", principal(Role.WRITER, org="other"))
    with pytest.raises(OrgSuspendedError):
        await tenancy.check_registry("acme")
    assert local.count == 1  # one read serves every call until it is due again
    assert await org_registry.work_refused() == ["acme"]
    assert not org_registry.takes_work("acme", ["acme"])
    assert org_registry.takes_work("other", ["acme"])


async def test_with_no_router_a_change_made_here_is_read_at_the_next_call(local: _Reads) -> None:
    await tenancy.ensure_held("acme", None)
    local.states = {"acme": "suspended"}
    await tenancy.ensure_held("acme", None)  # the copy in hand is fresh
    org_registry.note_local_change()
    with pytest.raises(OrgSuspendedError):
        await tenancy.ensure_held("acme", None)
    assert local.count == 2


async def test_with_no_router_a_stale_copy_refuses_every_org(local: _Reads) -> None:
    local.fail = True
    with pytest.raises(BackendUnavailableError):
        await tenancy.ensure_held("acme", None)
    assert await org_registry.work_refused() is None
    assert not org_registry.takes_work("acme", None)
    # Read once, then unread past the stale bound: refused again.
    local.fail = False
    org_registry._local._reset_for_tests(
        {}, read_age_s=settings.jwt_revocation_max_stale_seconds + 1, due_in_s=60
    )
    with pytest.raises(BackendUnavailableError):
        await tenancy.ensure_held("acme", None)


async def test_with_no_router_a_pass_reads_the_orgs_changed_within_the_stale_bound(
    local: _Reads, monkeypatch: pytest.MonkeyPatch
) -> None:
    # Fails when the read starts at `at` itself: a pass judges orgs by a copy up to the
    # stale bound old, so a reactivation that copy did not hold can be dated before
    # `at`, and the relink sweep would not read the org whole.
    from server.core import ch

    reads: list[tuple[str, dict[str, Any], bool]] = []

    class _CH:
        async def query_all(self, sql: str, params: dict[str, Any]) -> list[dict[str, Any]]:
            reads.append((sql, params, ch.sequential_reads_active()))
            return [{"org": "paused"}]

    monkeypatch.setattr(ch, "get_client", _CH)
    at = datetime(2031, 5, 1, 10)
    stale = timedelta(seconds=settings.jwt_revocation_max_stale_seconds)

    assert org_registry.work_seq() == 0
    assert await org_registry.changed_since(0, at) == ["paused"]
    assert reads == [(org_registry._LOCAL_CHANGED, {"at": at - stale}, True)]


@pytest.mark.parametrize("case", ["auth_off", "postgres", "cell"])
async def test_where_the_deployment_has_no_directory_of_its_own_nothing_is_read(
    local: _Reads, monkeypatch: pytest.MonkeyPatch, case: str
) -> None:
    """Auth off (Lite's default, where no org op runs), a Postgres deployment, and a cell's
    gate off its map read nothing of the ClickHouse directory."""
    local.states = {"acme": "suspended"}
    if case == "auth_off":
        monkeypatch.setattr(type(settings), "auth_actually_required", lambda self: False)
    elif case == "postgres":
        monkeypatch.setattr(settings, "storage_authority", "postgres")
        monkeypatch.setattr(settings, "pg_dsn", "postgresql:///loom")
    else:
        monkeypatch.setattr(settings, "cell", "eu-1")
        monkeypatch.setattr(org_registry, "_loaded", True)
        monkeypatch.setattr(org_registry, "_orgs", {"acme": "active"})
    assert not org_registry.gates_locally()
    if case != "cell":
        await tenancy.ensure_held("acme", None)
        assert await org_registry.work_refused() == []
        assert org_registry.takes_work("acme", [])
        assert await org_registry.changed_since(0, datetime(2031, 5, 1)) == []
    assert (await org_registry.lookup("acme")).admits
    assert local.count == 0


async def test_with_no_router_a_grant_in_a_suspended_org_mints_nothing(
    local: _Reads,
    session: dict[str, Any],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(settings, "cell", "")  # the session's fixture sets one
    local.states = {"acme": "suspended"}
    with pytest.raises(oauth.OrgSuspendedGrantError):
        await oauth.issue_tokens(grant(), "unit-client", since=int(time.time()))
    counted = await _saved(session, monkeypatch)
    key = counted.key()
    for _ in range(2):
        with pytest.raises(oauth.OrgSuspendedGrantError):
            await oauth._refresh_token_grant(FORM)
    # Refused before the spend, and the second time with no grant read.
    assert counted.key() == key and counted.saves == 0 and counted.reads == 1
    assert not session["minted"] and not session["rotated"] and not session["revoked"]
    assert local.count == 1
    local.states = {}
    org_registry.note_local_change()
    await oauth._refresh_token_grant(FORM)
    # One directory read, though this refresh looks the org up four times: for the held
    # refusal, before the spend, before the IdP call and at the mint.
    assert session["rotated"] == ["unit-upstream-old"] and local.count == 2


async def test_with_no_router_an_unread_directory_answers_503_before_the_spend(
    local: _Reads, session: dict[str, Any], monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(settings, "cell", "")
    local.fail = True
    counted = await _saved(session, monkeypatch)
    key = counted.key()
    with pytest.raises(oauth.OAuthError) as refused:
        await oauth._refresh_token_grant(FORM)
    assert refused.value.status_code == 503 and refused.value.error == "temporarily_unavailable"
    assert counted.key() == key and counted.saves == 0 and not session["rotated"]


async def test_with_auth_off_a_refresh_reads_no_directory(
    local: _Reads, session: dict[str, Any], monkeypatch: pytest.MonkeyPatch
) -> None:
    """Loom Lite's default: with auth off the deployment's directory gates nothing
    (`gates_locally()` is false), so nothing is read and nothing refused."""
    monkeypatch.setattr(settings, "cell", "")
    monkeypatch.setattr(type(settings), "auth_actually_required", lambda self: False)
    local.states = {"acme": "suspended"}
    await _saved(session, monkeypatch)
    await oauth._refresh_token_grant(FORM)
    assert session["rotated"] == ["unit-upstream-old"] and local.count == 0


class _Table:
    """`loom.org_directory`'s rows under the org's lease, as local_orgs reads and writes them."""

    def __init__(self) -> None:
        self.row: dict[str, Any] = {
            "org": "acme",
            "display_name": "acme",
            "origin": "admin",
            "request_hash": "00",
            "owner_claim_sha256": "",
            "owner_claim_expires_at": None,
            "owner_claim_version": 1,
            "claimed_at": None,
            "created_at": local_orgs._now(),
            "updated_at": local_orgs._now(),
            "version": 1,
            "state": "active",
            "suspended_at": None,
            "deleting_at": None,
            "deleted_at": None,
        }
        self.audited: list[dict[str, Any]] = []

    @asynccontextmanager
    async def changing(self, org: str) -> Any:
        yield dict(self.row)

    async def write(self, row: dict[str, Any], actor: str, action: str, **detail: Any) -> Any:
        self.row = dict(row)
        self.audited.append(detail)
        return local_orgs.answer(row)


@pytest.fixture
def table(local: _Reads, monkeypatch: pytest.MonkeyPatch) -> _Table:
    fake = _Table()
    monkeypatch.setattr(local_orgs, "_changing", fake.changing)
    monkeypatch.setattr(local_orgs, "_write", fake.write)
    monkeypatch.setattr(instances, "every_live_replica_at", lambda m: m == 197)
    return fake


async def test_with_no_router_a_suspension_sets_and_keeps_and_a_reactivation_clears_its_time(
    table: _Table,
) -> None:
    held = await local_orgs.update("acme", 1, "admin", state="suspended")
    first = held["suspended_at"]
    assert held["state"] == "suspended" and first and held["version"] == 2
    again = await local_orgs.update("acme", 2, "admin", state="suspended")
    assert again["suspended_at"] == first
    back = await local_orgs.update("acme", 3, "admin", state="active")
    assert (back["state"], back["suspended_at"]) == ("active", None)
    assert [d.get("state") for d in table.audited] == ["suspended", "suspended", "active"]
    # A rename keeps the state.
    await local_orgs.update("acme", 4, "admin", state="suspended")
    renamed = await local_orgs.update("acme", 5, "admin", display_name="Acme")
    assert renamed["state"] == "suspended"


async def test_with_no_router_a_suspension_waits_for_every_replica_to_refuse_it(
    table: _Table, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(instances, "every_live_replica_at", lambda m: False)
    with pytest.raises(BackendUnavailableError, match="rollout"):
        await local_orgs.update("acme", 1, "admin", state="suspended")
    assert table.row["state"] == "active"
    # A reactivation is what an older build serves anyway: it never waits.
    table.row["state"] = "suspended"
    back = await local_orgs.update("acme", 1, "admin", state="active")
    assert back["state"] == "active"


async def test_with_no_router_org_update_suspends_through_the_handler(
    table: _Table, monkeypatch: pytest.MonkeyPatch
) -> None:
    async def read() -> dict[str, str]:
        return {} if table.row["state"] == "active" else {"acme": table.row["state"]}

    monkeypatch.setattr(org_registry._local, "_read", read)
    # A fresh copy that is not due: only the write's own note reads the table again.
    org_registry._local._reset_for_tests({}, read_age_s=0, due_in_s=60)
    await tenancy.ensure_held("acme", None)
    with acting_as(ADMIN):
        held = await handlers.handle_update(
            OrgUpdateInput(name="acme", version=1, state="suspended")
        )
    assert (held.state, held.cell) == ("suspended", "") and held.suspended_at
    # The process that wrote it refuses the org at once.
    with pytest.raises(OrgSuspendedError):
        await tenancy.ensure_held("acme", None)


async def test_a_platform_admin_does_not_suspend_the_org_its_token_acts_in(
    table: _Table,
) -> None:
    """Every later call of that token, its reactivation too, would be refused."""
    with acting_as(principal(Role.PLATFORM_ADMIN, org="acme")):
        with pytest.raises(ValidationError, match="another org"):
            await handlers.handle_update(OrgUpdateInput(name="acme", version=1, state="suspended"))
    assert table.row["state"] == "active"
