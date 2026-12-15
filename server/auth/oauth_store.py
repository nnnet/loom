"""Where OAuth state lives.

What a sign-in spends or moves once is kept in Keeper (claims.py), changed only
by compare-and-set: a code, a device grant, a single-use mark per identity
provider callback the provider vouched for (`callback:<state>`) and per provider
token an ended session revoked (`idp_revoked:<id>`), an MCP approval awaiting its
click (`pending`), and which refresh token is each session's current one
(`family:<id>`). Of two requests spending the same credential exactly one wins.
The rest is in `loom.oauth_state` (ClickHouse): registered clients, refresh
tokens' grants (written before the token is handed out, read with sequential
consistency) and owed revocations. Under the Postgres authority Keeper's part is
in Postgres (claims.py) and so is `loom.oauth_state` (`server.auth.pg_oauth_store`),
copied from ClickHouse at the upgrade's boot (`COPY`).

Codes, refresh tokens and device codes are bearer secrets, so they are keyed by
`token_id(token)` (sha256 hex), never the token: a key or row read out of
storage is not a working credential. Device user codes are keyed with the
server secret by device.py; the identity provider's refresh token has to be
sent back to it, so it is sealed (secrets_at_rest). Expiry is a Unix epoch.

A record read from Keeper carries `held`, the values this request read or
wrote by key, so its next write swaps from them: a put-back after a failure,
or the next step of a device grant.
"""

from __future__ import annotations

import hashlib
import json
import time
from collections.abc import Callable
from typing import Any, Literal, NamedTuple, NotRequired, Protocol, TypedDict, cast

from server.auth import claims, pg_oauth_store
from server.core import pg, pg_copy
from server.core.secrets_at_rest import seal, unseal

_T = "loom.oauth_state"
UPSTREAM_PURPOSE = "oidc refresh token"
PENDING_TTL = 600  # an IdP sign-in's cookie, and an MCP approval: time to finish either

DeviceStatus = Literal["pending", "approved", "denied"]


class Grant(TypedDict):
    """A code or refresh token: who it signs in, for which client, in which
    session `family`. A refresh token has no redirect_uri or code_challenge."""

    client_id: str
    redirect_uri: str
    code_challenge: str
    subject: str
    org: str
    namespaces: list[str]
    roles: list[str]
    exp: int
    family: str
    upstream_refresh: str
    verified_email: NotRequired[str]
    # A refresh token's place in its session's rotations (0 for the first).
    generation: NotRequired[int]
    # A code's: when its identity was resolved, the cutoff for revocations.
    since: NotRequired[int]
    held: NotRequired[dict[str, str]]
    # A refresh taken over from a process that died mid-spend.
    taken_over: NotRequired[bool]
    # The org sign-in connection the session signed in through, and its issuer then
    # (`server.auth.org_connections`); '' for the deployment's own sign-in.
    connection_id: NotRequired[str]
    connection_issuer: NotRequired[str]


class Device(TypedDict):
    """A device grant (device.py). `subject`… are empty until someone signs in
    on it; `ticket` is the sha256 of its one-time approval ticket."""

    id: str
    client_id: str
    subject: str
    org: str
    namespaces: list[str]
    roles: list[str]
    exp: int
    family: str
    upstream_refresh: str
    verified_email: NotRequired[str]
    user_code: str
    status: DeviceStatus
    address: str
    ticket: str
    held: NotRequired[dict[str, str]]
    connection_id: NotRequired[str]
    connection_issuer: NotRequired[str]


class SessionRetired(Exception):
    """A refresh token whose session key names no current refresh token: a
    refusal retired it, which ends no session and wrote no revocation row, or,
    as SessionEnded, the session ended. Nothing replaced it, so it is no theft."""

    def __init__(self, grant: Grant) -> None:
        super().__init__("retired refresh token presented again")
        self.grant = grant


class SessionEnded(SessionRetired):
    """A credential of a session its key says has ended (a logout, a replay, a
    refusal that ended it), at `ended_at` (unix seconds)."""

    def __init__(self, grant: Grant, ended_at: int) -> None:
        super().__init__(grant)
        self.ended_at = ended_at


class FamilyEnd(NamedTuple):
    """When a session's key was ended (unix seconds), whether this call ended it,
    and the id of the refresh token it named when this call ended it, if any."""

    at: int
    by_this_call: bool
    current_token_id: str | None = None


class CodeReplayed(Exception):
    """A single-use code, refresh token or device code was presented after
    it was spent."""

    def __init__(self, grant: Grant | Device) -> None:
        super().__init__("spent credential presented again")
        self.grant = grant


def token_id(token: str) -> str:
    return hashlib.sha256(token.encode()).hexdigest()


class OAuthStore(Protocol):
    """What oauth.py and device.py need from the store. take_* spend a
    credential: None when it is unknown, expired or another client's (left
    unspent), CodeReplayed when it was spent; take_refresh raises
    SessionRetired for a token a refusal retired, and SessionEnded for the
    current token of an ended session. A save that finds the record changed
    since this request read it raises claims.Changed, and save_refresh raises
    SessionEnded when the session ended meanwhile."""

    async def save_client(self, client_id: str, redirect_uris: list[str], name: str) -> None: ...
    async def get_client(self, client_id: str) -> dict[str, Any] | None: ...
    async def save_code(self, code: str, g: Grant) -> None: ...
    async def take_code(
        self, code: str, client_id: str, accept: Callable[[Grant], bool]
    ) -> Grant | None: ...
    async def save_refresh(self, token: str, g: Grant) -> None: ...
    async def take_refresh(self, token: str, client_id: str) -> Grant | None: ...
    async def refresh_grant(self, rid: str) -> Grant | None: ...
    async def retire_refresh(self, g: Grant) -> None: ...
    async def end_family(
        self, family: str, key_until: int, create_until: int | None
    ) -> FamilyEnd: ...
    async def ended_families(self, families: list[str]) -> set[str]: ...
    async def save_pending(
        self, state: str, data: dict[str, Any], ttl: int = PENDING_TTL
    ) -> None: ...
    async def take_pending(self, state: str) -> dict[str, Any] | None: ...
    async def pending(self, state: str) -> dict[str, Any] | None: ...
    async def use_once(self, key: str, expires_at: int) -> bool: ...
    async def used(self, key: str) -> bool: ...
    async def save_device(self, d: Device) -> None: ...
    async def device(self, device_id: str) -> Device | None: ...
    async def device_by_user_code(self, user_code_id: str) -> Device | None: ...
    async def take_device(self, device_code: str) -> Device | None: ...
    async def owe_revocation(self, family: str, reason: str) -> None: ...
    async def revocation_stored(self, family: str) -> bool: ...


_CODE_FIELDS = (
    "client_id",
    "redirect_uri",
    "code_challenge",
    "subject",
    "org",
    "namespaces",
    "roles",
    "exp",
    "since",
    "family",
)
_DEVICE_FIELDS = (
    "id",
    "client_id",
    "subject",
    "org",
    "namespaces",
    "roles",
    "exp",
    "family",
    "user_code",
    "status",
    "address",
    "ticket",
)


def _record(g: Grant | Device, fields: tuple[str, ...], spent: bool) -> dict[str, Any]:
    """A grant as kept in Keeper: its IdP token sealed, and a nonce so no two
    versions are equal (claims.swap relies on it)."""
    record: dict[str, Any] = {f: g[f] for f in fields}  # type: ignore[literal-required]
    record["verified_email"] = g.get("verified_email", "")
    record["upstream_refresh"] = seal(UPSTREAM_PURPOSE, g["upstream_refresh"])
    record["connection_id"] = g.get("connection_id", "")
    record["connection_issuer"] = g.get("connection_issuer", "")
    return record | {"spent": spent, "nonce": claims.nonce()}


def _code(r: dict[str, Any]) -> Grant:
    g = {f: r[f] for f in _CODE_FIELDS}
    return cast(
        Grant,
        g
        | {
            "verified_email": r.get("verified_email", ""),
            "upstream_refresh": unseal(UPSTREAM_PURPOSE, r["upstream_refresh"]),
            "connection_id": r.get("connection_id", ""),
            "connection_issuer": r.get("connection_issuer", ""),
        },
    )


def _device(r: dict[str, Any]) -> Device:
    d = {f: r[f] for f in _DEVICE_FIELDS}
    return cast(
        Device,
        d
        | {
            "verified_email": r.get("verified_email", ""),
            "upstream_refresh": unseal(UPSTREAM_PURPOSE, r["upstream_refresh"]),
            "connection_id": r.get("connection_id", ""),
            "connection_issuer": r.get("connection_issuer", ""),
        },
    )


# Not `refresh`, the type a build without sign-in sessions keeps its refresh
# tokens under: that build would find these and take a spent one as live.
_REFRESH_TYPE = pg_oauth_store.REFRESH_TYPE
# How long an owed revocation stands in for the revocation, the longest a session's lasts.
_OWED_S = 30 * 86400


def _refresh_row(rid: str, g: Grant, version: int) -> dict[str, Any]:
    return {
        "record_type": _REFRESH_TYPE,
        "id": rid,
        "client_id": g["client_id"],
        "subject": g["subject"],
        "org": g["org"],
        "namespaces": list(g["namespaces"]),
        "roles": list(g["roles"]),
        "expires_at": int(g["exp"]),
        "family": g["family"],
        "generation": g.get("generation", 0),
        "verified_email": g.get("verified_email", ""),
        "upstream_refresh": seal(UPSTREAM_PURPOSE, g["upstream_refresh"]),
        "connection_id": g.get("connection_id", ""),
        "connection_issuer": g.get("connection_issuer", ""),
        "version": version,
    }


async def session_families(subject: str) -> dict[str, int]:
    """The sign-in sessions of `subject`, in any org, that hold a refresh token
    not yet expired, ended ones included: each family, and when its newest
    refresh token was written (unix seconds), which a refresh is judged by."""
    from server.core.ch import get_client

    if pg.enabled():
        return await pg_oauth_store.session_families(subject)
    rows = await get_client().query_all(
        f"SELECT family, toUnixTimestamp(max(created_at)) AS at FROM {_T} FINAL "
        "WHERE record_type = {t:String} AND subject = {s:String} AND family != '' "
        "AND expires_at > toUInt32(now()) GROUP BY family",
        params={"t": _REFRESH_TYPE, "s": subject},
    )
    return {str(r["family"]): int(r["at"]) for r in rows}


def _current(generation: int, rid: str) -> str:
    """A session key's value naming its current refresh token."""
    return f"{generation}:{rid}"


def _generation(value: str) -> int:
    return int(value.split(":", 1)[0])


# A session key ends in one of two forms. `n:ended` (retire_refresh) answers a
# refused refresh that ends no session and writes no revocation row; only the
# holder of the spend writes it, so it needs no nonce. `n:ended:<at>:<nonce>`
# (end_family) ends the session at `at`, unix seconds.
def _ended_value(generation: int, at: int) -> str:
    return f"{generation}:ended:{at}:{claims.nonce()}"


def _ended_at(value: str | None) -> int | None:
    """When the session was ended, if `value` is end_family's form."""
    if value is None:
        return None
    parts = value.split(":")
    return int(parts[2]) if len(parts) == 4 and parts[1] == "ended" else None


def _current_token_id(value: str | None) -> str | None:
    """The refresh token id a session key's value names as current, if any."""
    parts = (value or "").split(":")
    return parts[1] if len(parts) == 2 and parts[1] != "ended" else None


def _retired(value: str) -> bool:
    return value.split(":")[1:] == ["ended"]


def names_no_current_token(value: str) -> bool:
    """Whether a session key's value names no current refresh token: a refusal
    retired it, or the session ended."""
    return _retired(value) or _ended_at(value) is not None


_ABANDONED_S = 120  # past a refresh's deadline and put-back (oauth._REFRESH_DEADLINE_S)


def _abandoned(value: str) -> bool:
    """A spend begun this long ago never finished: its process died, or
    Keeper failed on its write and its undo."""
    _, kind, *rest = value.split(":")
    return kind == "spending" and time.time() - int(rest[0]) > _ABANDONED_S


def _held(g: Grant | Device, key: str) -> str | None:
    return g.get("held", {}).get(key)


def _grant(row: dict[str, Any]) -> Grant:
    """A refresh token's grant from its stored row."""
    return {
        "client_id": row["client_id"],
        "redirect_uri": "",
        "code_challenge": "",
        "subject": row["subject"],
        "org": row["org"],
        "namespaces": list(row["namespaces"]),
        "roles": list(row["roles"]),
        "exp": int(row["expires_at"]),
        "family": row["family"],
        "generation": int(row["generation"]),
        "verified_email": row.get("verified_email", ""),
        "upstream_refresh": unseal(UPSTREAM_PURPOSE, row["upstream_refresh"]),
        "connection_id": row.get("connection_id", ""),
        "connection_issuer": row.get("connection_issuer", ""),
    }


class ClickHouseStore:
    """OAuth state in Keeper and loom.oauth_state: durable across restarts
    and replicas. Under the Postgres authority both are in Postgres."""

    def _ch(self) -> Any:
        from server.core.ch import get_client

        return get_client()

    async def _get(self, key: str) -> str | None:
        return await claims.get(self._ch(), key)

    async def _get_many(self, keys: list[str]) -> dict[str, str]:
        return await claims.get_many(self._ch(), keys)

    async def _swap(self, key: str, old: str | None, new: str, expires_at: int) -> str | None:
        return await claims.swap(self._ch(), key, old, new, expires_at)

    async def _advance(self, key: str, old: str | None, new: str, expires_at: int) -> str | None:
        return await claims.advance(self._ch(), key, old, new, expires_at)

    async def _load(self, key: str) -> tuple[dict[str, Any], str] | None:
        value = await self._get(key)
        return (json.loads(value), value) if value is not None else None

    async def _put(self, key: str, old: str | None, record: dict[str, Any]) -> str:
        """Write `record` (kept until its `exp`) over `old` (None: a new key);
        the value written. Raises claims.Changed when someone else changed it
        first."""
        new = json.dumps(record)
        if await self._swap(key, old, new, record["exp"]) != new:
            raise claims.Changed(key)
        return new

    async def save_client(self, client_id: str, redirect_uris: list[str], name: str) -> None:
        if pg.enabled():
            from server.settings import settings

            unused_s = int(settings.oauth_unused_client_seconds)
            await pg_oauth_store.save_client(client_id, redirect_uris, name, unused_s)
            return
        await self._ch().insert(
            _T,
            [
                {
                    "record_type": "client",
                    "id": client_id,
                    "redirect_uris": list(redirect_uris),
                    "client_name": name,
                    "version": time.time_ns(),
                }
            ],
        )

    async def get_client(self, client_id: str) -> dict[str, Any] | None:
        from server.core.ch import own_write_reads

        if pg.enabled():
            return await pg_oauth_store.get_client(client_id)
        with own_write_reads():  # /register may have landed on another replica
            row = await self._ch().query_one(
                f"SELECT redirect_uris, client_name FROM {_T} FINAL "
                "WHERE record_type = 'client' AND id = {id:String} AND consumed = 0 LIMIT 1",
                params={"id": client_id},
            )
        if not row:
            return None
        return {"redirect_uris": list(row["redirect_uris"]), "client_name": row["client_name"]}

    async def save_code(self, code: str, g: Grant) -> None:
        """A new code, or a spent one put back. Under the Postgres authority its client is
        marked used, so it is kept past `oauth_unused_client_seconds`."""
        key = f"code:{token_id(code)}"
        await self._put(key, _held(g, key), _record(g, _CODE_FIELDS, spent=False))
        if pg.enabled():
            await pg_oauth_store.mark_client_used(g["client_id"])

    async def take_code(
        self, code: str, client_id: str, accept: Callable[[Grant], bool]
    ) -> Grant | None:
        """`accept` (the redirect URI and PKCE verifier match) is checked before
        the spend, like the client: a code presented wrongly is left unspent."""
        key = f"code:{token_id(code)}"
        loaded = await self._load(key)
        if loaded is None or loaded[0]["exp"] < int(time.time()):
            return None
        record, value = loaded
        grant = _code(record)
        if grant["client_id"] != client_id or not accept(grant):
            return None
        if record["spent"]:
            raise CodeReplayed(grant)
        try:
            spent = await self._put(key, value, {**record, "spent": True, "nonce": claims.nonce()})
        except claims.Changed:
            await self._raise_if_spent(key, grant)
            raise
        return {**grant, "held": {key: spent}}

    async def save_refresh(self, token: str, g: Grant) -> None:
        """Make `token` its session's current refresh token: a new session's
        first, the next in a rotation, or a spent one put back. Its grant is
        written before the token is handed out."""
        rid = token_id(token)
        await self._save_refresh_grant(rid, g)
        key = f"family:{g['family']}"
        current = _current(g.get("generation", 0), rid)
        held = await self._swap(key, _held(g, key), current, g["exp"])
        if held == current:
            return
        ended_at = _ended_at(held)
        if ended_at is not None:  # ended meanwhile (a replay, a logout): no retry mints
            raise SessionEnded(g, ended_at)
        raise claims.Changed(key)

    async def _save_refresh_grant(self, rid: str, g: Grant) -> None:
        from server.core.ch import own_write_reads

        if pg.enabled():  # in place, under its key
            await pg_oauth_store.save_refresh_grant(rid, _refresh_row(rid, g, 0))
            return
        # Past the stored row, whichever replica's clock wrote it: a grant put
        # back with the IdP token it rotated must win under FINAL.
        with own_write_reads():
            row = await self._ch().query_one(
                f"SELECT max(version) AS v FROM {_T} "
                "WHERE record_type = {t:String} AND id = {id:String}",
                params={"t": _REFRESH_TYPE, "id": rid},
            )
        version = max(time.time_ns(), int((row or {}).get("v") or 0) + 1)
        await self._ch().insert(_T, [_refresh_row(rid, g, version)])

    async def refresh_grant(self, rid: str) -> Grant | None:
        from server.core.ch import own_write_reads

        if pg.enabled():
            found = await pg_oauth_store.refresh_grant(rid)
            return None if found is None else _grant(found)
        with own_write_reads():  # handed out a moment ago, maybe through another replica
            row = await self._ch().query_one(
                f"""SELECT client_id, subject, org, namespaces, roles, expires_at, family,
                           generation, upstream_refresh, verified_email, connection_id,
                           connection_issuer
                    FROM {_T} FINAL
                    WHERE record_type = {{t:String}} AND id = {{id:String}} LIMIT 1""",
                params={"t": _REFRESH_TYPE, "id": rid},
            )
        return _grant(row) if row else None

    async def take_refresh(self, token: str, client_id: str) -> Grant | None:
        rid = token_id(token)
        grant = await self.refresh_grant(rid)
        if grant is None or grant["exp"] < int(time.time()) or grant["client_id"] != client_id:
            return None
        key = f"family:{grant['family']}"
        generation = grant.get("generation", 0)
        spending = f"{generation}:spending:{int(time.time())}:{claims.nonce()}"
        now = await self._swap(key, _current(generation, rid), spending, grant["exp"])
        if now == spending:
            return {**grant, "held": {key: spending}}
        if now is None:
            return None  # the session's key is gone: it has expired
        if now == _current(generation + 1, "ended"):
            raise SessionRetired(grant)  # a client asking twice is refused, not taken for a theft
        ended_at = _ended_at(now)
        if ended_at is not None and _generation(now) == generation + 1:
            raise SessionEnded(grant, ended_at)
        # A read may lag behind Keeper, never run ahead of it: a later
        # generation seen is one that was issued, so this token was spent.
        if _generation(now) > generation:
            raise CodeReplayed(grant)
        if _generation(now) == generation and _abandoned(now):
            # Its process died before the next token was saved, so none was
            # handed out: this token is still the session's. One presenter
            # takes the spend over. (A put-back after an IdP outage drops the
            # mark, so a refusal after that reads as the IdP's.)
            if await self._swap(key, now, spending, grant["exp"]) == spending:
                return {**grant, "held": {key: spending}, "taken_over": True}
        raise claims.Busy(f"{key} is being spent")  # or this read is behind: retry

    async def retire_refresh(self, g: Grant) -> None:
        """A spent token that no token replaces (logout, a refusal): its
        session key moves on, so presenting it again reads as spent."""
        key = f"family:{g['family']}"
        ended = _current(g.get("generation", 0) + 1, "ended")
        await self._swap(key, _held(g, key), ended, g["exp"])

    async def end_family(self, family: str, key_until: int, create_until: int | None) -> FamilyEnd:
        """End the session's key for good, past every refresh token it named,
        kept until `key_until`; a key read as absent is created ended, kept until
        `create_until` (None: `key_until`). Raises claims.Busy when Keeper
        cannot answer or the key keeps changing."""
        key = f"family:{family}"
        for _ in range(3):
            loaded = await self._get(key)
            if loaded is None:  # or a lagging read: the strict insert then fails
                generation, until = 1, key_until if create_until is None else create_until
            else:
                ended_at = _ended_at(loaded)
                if ended_at is not None:
                    return FamilyEnd(ended_at, by_this_call=False)
                # From the loaded value, never the caller's grant: the current
                # token must read the end as its own next generation.
                generation = _generation(loaded) + (0 if _retired(loaded) else 1)
                until = key_until
            at = int(time.time())
            ended = _ended_value(generation, at)
            held = await self._advance(key, loaded, ended, until)
            if held == ended:
                return FamilyEnd(at, by_this_call=True, current_token_id=_current_token_id(loaded))
            ended_at = _ended_at(held)
            if ended_at is not None:
                return FamilyEnd(ended_at, by_this_call=False)
        raise claims.Busy(f"{key} kept changing")

    async def ended_families(self, families: list[str]) -> set[str]:
        """Those of `families` whose keys say they were ended (a refusal's retired
        key does not), read 500 keys at a time."""
        values = await self._get_many([f"family:{f}" for f in families])
        return {k.removeprefix("family:") for k, v in values.items() if _ended_at(v) is not None}

    async def save_pending(self, state: str, data: dict[str, Any], ttl: int = PENDING_TTL) -> None:
        exp = int(time.time()) + ttl
        record = {"data": data, "exp": exp, "spent": False, "nonce": claims.nonce()}
        await self._put(f"pending:{state}", None, record)

    async def _live_pending(self, key: str) -> tuple[dict[str, Any], str] | None:
        loaded = await self._load(key)
        if loaded is None or loaded[0]["spent"] or loaded[0]["exp"] < int(time.time()):
            return None
        return loaded

    async def pending(self, state: str) -> dict[str, Any] | None:
        """The record `take_pending` would spend, left unspent."""
        loaded = await self._live_pending(f"pending:{state}")
        if loaded is None:
            return None
        data: dict[str, Any] = loaded[0]["data"]
        return data

    async def take_pending(self, state: str) -> dict[str, Any] | None:
        key = f"pending:{state}"
        loaded = await self._live_pending(key)
        if loaded is None:
            return None
        record, value = loaded
        try:
            await self._put(key, value, {**record, "spent": True, "nonce": claims.nonce()})
        except claims.Changed:
            return None  # the approval submitted twice: the other submit answers
        data: dict[str, Any] = record["data"]
        return data

    async def use_once(self, key: str, expires_at: int) -> bool:
        """Mark `key` used until `expires_at`; False if it already was."""
        mark = f"used:{claims.nonce()}"
        return await self._swap(key, None, mark, expires_at) == mark

    async def used(self, key: str) -> bool:
        """Whether `key` holds a use_once mark."""
        return await self._get(key) is not None

    async def owe_revocation(self, family: str, reason: str) -> None:
        """Record that the session must be revoked: the revocation itself did
        not land. revocation.refresh() counts the family as revoked from it."""
        if pg.enabled():
            await pg_oauth_store.owe_revocation(family, reason, int(time.time()) + _OWED_S)
            return
        await self._ch().insert(
            _T,
            [
                {
                    "record_type": "revocation_owed",
                    "id": family,
                    "client_name": reason,  # a revocation_owed row's reason
                    "expires_at": int(time.time()) + _OWED_S,
                    "version": time.time_ns(),
                }
            ],
        )

    async def revocation_stored(self, family: str) -> bool:
        """Whether the session is revoked or owed its revocation, read from
        storage rather than this process's revocation snapshot."""
        from server.auth.revocation import revoked_outright

        return await revoked_outright(family)

    async def save_device(self, d: Device) -> None:
        """A new device grant, or its next step (from the version this
        request read), or a redeemed one put back."""
        key = f"device:{d['id']}"
        held = _held(d, key)
        if held is None:  # new: its user code leads to it
            await self._put(f"user_code:{d['user_code']}", None, {"id": d["id"], "exp": d["exp"]})
        await self._put(key, held, _record(d, _DEVICE_FIELDS, spent=False))

    async def _device(self, device_id: str) -> tuple[Device, dict[str, Any]] | None:
        key = f"device:{device_id}"
        loaded = await self._load(key)
        if loaded is None:
            return None
        record, value = loaded
        return {**_device(record), "held": {key: value}}, record

    async def device(self, device_id: str) -> Device | None:
        found = await self._device(device_id)
        return found[0] if found and not found[1]["spent"] else None

    async def device_by_user_code(self, user_code_id: str) -> Device | None:
        """The unexpired device grant whose user code keys to this: pending,
        decided, or already collected by the terminal."""
        pointer = await self._load(f"user_code:{user_code_id}")
        found = await self._device(pointer[0]["id"]) if pointer else None
        if found is None or found[0]["exp"] < int(time.time()):
            return None
        return found[0]

    async def take_device(self, device_code: str) -> Device | None:
        """The device grant as the polling client sees it. An approved or
        denied grant is spent by this read; a pending one is not."""
        found = await self._device(token_id(device_code))
        if found is None:
            return None
        d, record = found
        if d["exp"] < int(time.time()):
            return d  # expired: the poller hears so, spent or not
        if record["spent"]:
            raise CodeReplayed(d)
        if d["status"] == "pending":
            return d
        key = f"device:{d['id']}"
        try:
            spent = await self._put(
                key, d["held"][key], {**record, "spent": True, "nonce": claims.nonce()}
            )
        except claims.Changed:
            await self._raise_if_spent(key, d)
            raise
        return {**d, "held": {key: spent}}

    async def _raise_if_spent(self, key: str, grant: Grant | Device) -> None:
        """After losing a spend: a replay if another request spent it, else
        (a change undone, a step taken meanwhile) the request just retries."""
        loaded = await self._load(key)
        if loaded is not None and loaded[0]["spent"]:
            raise CodeReplayed(grant)


# -- the copy at the upgrade's boot (`server.core.pg_copy`) --------------------------------

# Each record type the copy moves, and what of it is live: a client registered within the
# last 90 days (ClickHouse's TTL), a refresh grant or an owed revocation not yet expired.
_LIVE = (
    "(record_type = 'client' AND consumed = 0 AND created_at > now() - toIntervalDay(90)) "
    "OR (record_type IN {expiring:Array(String)} AND expires_at > toUInt32(now()))"
)


async def _copy_page(ch: Any, after: list[str] | None, limit: int) -> list[dict[str, Any]]:
    """The next `limit` live rows after the key (record_type, id) `after`, in key order."""
    from server.core.ch import sequential_reads

    record_type, rid = after or ("", "")
    with sequential_reads():
        rows: list[dict[str, Any]] = await ch.query_all(
            "SELECT record_type, id, client_id, redirect_uris, client_name, subject, org, "
            "namespaces, roles, created_at, expires_at, family, generation, upstream_refresh, "
            f"verified_email, connection_id, connection_issuer FROM {_T} FINAL "
            "WHERE (record_type > {rt:String} OR (record_type = {rt:String} AND id > {id:String})) "
            f"AND ({_LIVE}) ORDER BY record_type, id LIMIT {{limit:UInt32}}",
            params={
                "rt": record_type,
                "id": rid,
                "expiring": [_REFRESH_TYPE, "revocation_owed"],
                "limit": limit,
            },
        )
    return rows


# Spelled out, so the mutation inventory test sees it.
DROP_REFRESH_PARTITION = (
    "ALTER TABLE loom.oauth_state DROP PARTITION 'session_refresh' "
    "SETTINGS max_partition_size_to_drop = 0"
)


async def _drop_refresh_partition(ch: Any) -> None:
    """Drop ClickHouse's refresh grants once copied, so no identity provider token sealed
    under a root a reseal retires stays there; metadata only, and a second run finds no
    partition. Nothing reads them there under the Postgres authority."""
    await ch.execute(DROP_REFRESH_PARTITION)


COPY = pg_copy.Copy(
    name="oauth_state",
    page=_copy_page,
    insert=pg_oauth_store.copy_rows,
    key=lambda r: [r["record_type"], r["id"]],
    after_copy=_drop_refresh_partition,
)
