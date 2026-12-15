"""A service account's creator, and whether the account reads through the
creator's grants.

A service-account token (`sa:` subject) carries no grants of its own. Its
`loom.service_accounts` row names who created it and whether it inherits
that creator's live grants (`inherit_creator_grants`: true for a token
minted from the dashboard's Settings, false for an agent-signup token). The gate
and every namespace listing read this one row through `inheriting_creator`, so
they agree on what the token may read. Under ClickHouse-only a revoke writes
a new version of the row (`revoked_row`), for a token's own revoke and for the
passes of `revoke_created_by`.

Under the Postgres authority the rows are the Postgres table's
(`server.auth.pg_service_accounts`, schemas/pg_migrations/054_service_accounts.sql),
updated in place, a revoke too, and copied from ClickHouse at the upgrade's boot
(`COPY`); ClickHouse-only keeps the ClickHouse table.
"""

from __future__ import annotations

import asyncio
import logging
import time
from dataclasses import dataclass
from datetime import datetime
from typing import Any

from server.auth import pg_service_accounts
from server.auth.fail_closed import note_unreadable
from server.core import pg, pg_copy
from server.core.ch import sequential_reads
from server.core.datetimes import as_aware_utc
from server.core.logging_config import log_value
from server.core.repo_base import _CHClient
from server.core.ttl_cache import TtlCache
from server.settings import settings

log = logging.getLogger(__name__)


@dataclass(frozen=True, slots=True)
class SACreator:
    """The unrevoked service account's `created_by`, and whether the account
    reads through that creator's grants."""

    subject: str
    inherits: bool
    # "agent" for an agent sign-up's account, whose creator is a namespace, not a person.
    kind: str = ""


# (org, sa_subject) -> its creator. Kept for the revocation refresh interval, as
# `delegation._creator_account` keeps the creator's account; a revoke also revokes the
# token by subject at once.
_creators: TtlCache[tuple[str, str], SACreator] = TtlCache(
    lambda: settings.jwt_revocation_cache_ttl_seconds, name="auth.sa_creators", maxsize=10_000
)


async def agent_signup_tokens(org: str, namespace: str, *, ch: Any | None = None) -> set[str]:
    """The `sa_subject`s agent sign-up stored for `namespace`: made by the
    namespace itself, under the agent name prefix no person's token can take."""
    from server.auth.self_signup import AGENT_CLIENT, AGENT_NAME_PREFIX

    if pg.enabled():
        return await pg_service_accounts.agent_signup_tokens(
            org, namespace, AGENT_CLIENT, AGENT_NAME_PREFIX
        )
    if ch is None:
        from server.core.ch import get_client

        ch = get_client()
    rows = await ch.query_all(
        """
        SELECT sa_subject FROM loom.service_accounts FINAL
        WHERE org = {org:String} AND created_by = {ns:String} AND client = {client:String}
          AND startsWith(name, {prefix:String})
        """,
        params={"org": org, "ns": namespace, "client": AGENT_CLIENT, "prefix": AGENT_NAME_PREFIX},
    )
    return {str(r["sa_subject"]) for r in rows}


class RegistryUnreadable(Exception):
    """The service-account registry could not be read."""


async def read_sa_creator(org: str, sa_subject: str, *, ch: Any | None = None) -> SACreator | None:
    """The creator of the unrevoked service account `sa_subject` in `org`; None for a
    subject that is not one or a row with no creator. Raises `RegistryUnreadable` where
    the read fails, for a caller that must not take a failed read for an account with no
    creator. A found row is cached for the revocation refresh interval; a miss or a failed
    read is not."""
    if not sa_subject.startswith("sa:"):
        return None
    key = (org, sa_subject)
    hit = _creators.get(key)
    if hit is not None:
        return hit
    try:
        row = await _creator_row(org, sa_subject, ch=ch)
    except Exception as e:  # every read failure reaches the caller as RegistryUnreadable
        log.warning(
            "service_accounts lookup failed for %s/%s: %s",
            log_value(org),
            log_value(sa_subject),
            log_value(e),
        )
        note_unreadable()
        raise RegistryUnreadable("the service-account registry could not be read") from e
    if row is not None and row["revoked_at"] is not None:
        return None
    creator = str((row or {}).get("created_by") or "")
    if not creator:
        return None
    found = SACreator(
        subject=creator,
        inherits=bool((row or {}).get("inherit_creator_grants")),
        kind=str((row or {}).get("kind") or ""),
    )
    _creators.put(key, found)
    return found


async def _creator_row(
    org: str,
    sa_subject: str,
    *,
    ch: Any | None = None,
    max_items: int = 1024,
    max_bytes: int = 65536,
) -> dict[str, Any] | None:
    """One current row, with ancestry projected only within the caller's budget."""
    if pg.enabled():
        return await pg_service_accounts.creator_row(
            org, sa_subject, max_items=max_items, max_bytes=max_bytes
        )
    if ch is None:
        from server.core.ch import get_client

        ch = get_client()
    row = await ch.query_one(
        """SELECT inherit_creator_grants, kind, revoked_at, expires_at,
                  length(lineage) AS lineage_count,
                  arraySum(arrayMap(s -> length(s), lineage)) + length(created_by) AS subject_bytes,
                  if(length(created_by) <= {bytes:UInt32}, created_by, '') AS bounded_creator,
                  if(lineage_count <= {items:UInt32} AND subject_bytes <= {bytes:UInt32},
                     lineage, []) AS bounded_lineage
           FROM loom.service_accounts FINAL
           WHERE org = {org:String} AND sa_subject = {sub:String} LIMIT 1""",
        params={"org": org, "sub": sa_subject, "items": max_items, "bytes": max_bytes},
    )
    if row is not None:
        row["created_by"] = row.pop("bounded_creator")
        row["lineage"] = row.pop("bounded_lineage")
    return row


# (org, person) -> the `sa:` subjects of the unrevoked tokens the person made that read
# through the person's grants. Kept as `_creators` is, for the revocation refresh interval.
_inheriting_tokens: TtlCache[tuple[str, str], frozenset[str]] = TtlCache(
    lambda: settings.jwt_revocation_cache_ttl_seconds,
    name="auth.inheriting_tokens",
    maxsize=10_000,
)
# not a setting: a person's own tokens; past it the newest are listed, never more
_INHERITING_TOKENS_MAX = 1000


async def inheriting_tokens_of(org: str, person: str, *, ch: Any | None = None) -> frozenset[str]:
    """The `sa:` subjects of the unrevoked tokens `person` made in `org` that read through
    the person's live grants (`inherit_creator_grants`): the person's own general tokens.
    Raises `RegistryUnreadable` where the read fails, which is not cached; an answer is."""
    key = (org, person)
    hit = _inheriting_tokens.get(key)
    if hit is not None:
        return hit
    if ch is None:
        from server.core.ch import get_client

        ch = get_client()
    try:
        if pg.enabled():
            subjects = await pg_service_accounts.inheriting_tokens(
                org, person, _INHERITING_TOKENS_MAX
            )
        else:
            rows = await ch.query_all(
                """
                SELECT sa_subject FROM loom.service_accounts FINAL
                WHERE org = {org:String} AND lowerUTF8(created_by) = lowerUTF8({person:String})
                  AND inherit_creator_grants AND revoked_at IS NULL
                ORDER BY created_at DESC
                LIMIT {n:UInt32}
                """,
                params={"org": org, "person": person, "n": _INHERITING_TOKENS_MAX},
            )
            subjects = [str(r["sa_subject"]) for r in rows]
    except Exception as e:  # every read failure reaches the caller as RegistryUnreadable
        log.warning(
            "service_accounts tokens of %s/%s unread: %s",
            log_value(org),
            log_value(person),
            log_value(e),
        )
        raise RegistryUnreadable("the service-account registry could not be read") from e
    found = frozenset(subjects)
    _inheriting_tokens.put(key, found)
    return found


async def inheriting_creator(org: str, sa_subject: str, *, ch: Any | None = None) -> str | None:
    """The creator whose live grants `sa_subject` reads through, or None: the
    account does not inherit, has no creator, or is its own creator, or the read
    failed (fail closed: no inheritance)."""
    try:
        return await read_inheriting_creator(org, sa_subject, ch=ch)
    except RegistryUnreadable:
        return None


async def read_inheriting_creator(
    org: str, sa_subject: str, *, ch: Any | None = None
) -> str | None:
    """`inheriting_creator`, raising `RegistryUnreadable` where the read fails, for a
    caller that writes on the answer."""
    sa = await read_sa_creator(org, sa_subject, ch=ch)
    if sa is None or not sa.inherits or sa.subject == sa_subject:
        return None
    return sa.subject


def revoked_row(row: dict[str, Any], *, revoked_at: datetime, revoked_by: str) -> dict[str, Any]:
    """A new version of the `loom.service_accounts` row `row`, revoked. Every
    column is carried forward: one left out reads as its default under FINAL.
    Its version outranks the row's, whichever host's clock wrote that one."""
    return {
        "org": row["org"],
        "name": row["name"],
        "sa_subject": row["sa_subject"],
        "namespaces": row["namespaces"],
        "roles": row["roles"],
        "ttl_days": row["ttl_days"],
        "created_by": row["created_by"],
        "created_at": row["created_at"],
        "expires_at": row["expires_at"],
        "revoked_at": revoked_at,
        "revoked_by": revoked_by,
        # The host's clock: the row was read under the name's claim, so passing
        # its version is enough to replace it.
        "version": max(time.time_ns(), int(row["version"]) + 1),
        "kind": row["kind"],
        "client": row["client"],
        "inherit_creator_grants": row["inherit_creator_grants"],
        "ns_roles": row["ns_roles"],
        "lineage": row["lineage"],
        "saves_to": row["saves_to"],
    }


async def hand_down_lineage(org: str, name: str) -> None:
    """Before a new token takes `name`, add to the lineage of the tokens its
    former holder made, directly or below a token gone already, every subject
    above them. Once the new token's row replaces the former one, no row names
    the subject they were made by, and a token listed before `lineage` would be
    found by neither column. Called under the name's claim; each token
    rewritten under its own (parent before child, so claims never wait in a
    cycle)."""
    from server.auth.grant_claims import NotClaimed
    from server.core.ch import get_client, own_write_reads
    from server.core.errors import GrantBusyError

    if pg.enabled():
        former = await pg_service_accounts.get(org, name)
    else:
        with own_write_reads():
            former = await get_client().query_one(
                "SELECT sa_subject, created_by, lineage FROM loom.service_accounts FINAL "
                "WHERE org = {org:String} AND name = {name:String}",
                params={"org": org, "name": name},
            )
    if former is None:
        return
    by = str(former["sa_subject"])
    above = sorted({by, str(former["created_by"]), *former["lineage"]} - {""})
    if pg.enabled():
        made = await pg_service_accounts.made_below(org, by, above)
    else:
        with own_write_reads():
            rows = await get_client().query_all(
                f"SELECT name {_BELOW}", params={"org": org, "by": by, "above": above}
            )
        made = [str(r["name"]) for r in rows]
    gate = asyncio.Semaphore(_CLAIMS_AT_ONCE)  # as `_revoke_all`: each its own claim

    async def add(child: str) -> None:
        async with gate:
            await _add_lineage(org, child, by, above)

    try:
        async with asyncio.TaskGroup() as tasks:
            for child in made:
                tasks.create_task(add(child))
    except ExceptionGroup as e:  # the failure itself, as `_revoke_all` raises it
        first = e.exceptions[0]
        # A claim's errors name its token, and it may be another person's.
        if isinstance(first, GrantBusyError):
            raise GrantBusyError(
                "a change to a token made under this name is running; retry shortly"
            ) from None
        if isinstance(first, NotClaimed):
            raise NotClaimed(
                "changes to the tokens made under this name cannot be claimed; retry shortly",
                operation="grant_change",
            ) from None
        raise first from e


async def _add_lineage(org: str, name: str, by: str, above: list[str]) -> None:
    """Add `above` to the lineage of the token `name`, read again under its claim, while it
    is still made by `by` and lacks a subject of `above`."""
    from server.auth.authz import identity_write
    from server.auth.grant_claims import service_account_change
    from server.core.ch import get_client, own_write_reads

    async with service_account_change(org, name):
        if pg.enabled():
            row = await pg_service_accounts.made_below_row(org, name, by, above)
            if row is not None:
                with identity_write(org):
                    lineage = sorted({*row["lineage"], *above})
                    await pg_service_accounts.set_lineage(org, name, lineage)
            return
        ch = get_client()
        with own_write_reads():
            row = await ch.query_one(
                f"SELECT * {_BELOW} AND name = {{name:String}}",
                params={"org": org, "by": by, "above": above, "name": name},
            )
        if row is None:
            return
        row = dict(row)
        lineage = sorted({*row["lineage"], *above})
        # Every column carried, past the version read, as `revoked_row` does.
        version = max(time.time_ns(), int(row["version"]) + 1)
        with identity_write(org):
            await ch.insert(
                "loom.service_accounts", [{**row, "lineage": lineage, "version": version}]
            )


# Names a pass revokes at once: each is a lease round trip and an insert.
_CLAIMS_AT_ONCE = 8
# Creators read at once: their keys are one array parameter, which ClickHouse
# refuses past its HTTP field size (128 KiB by default). 100 subjects of the
# longest names, three keys each, stay under a quarter of it.
_CREATORS_AT_ONCE = 100
_UNEXPIRED = "(expires_at IS NULL OR expires_at > now())"
# Made by one of the subjects, or below one: a token whose parent's name was
# reused is found by its lineage, as the row its parent held is gone.
_MADE_BY = "(created_by IN {subs:Array(String)} OR hasAny(lineage, {subs:Array(String)}))"
# Made by `by`, directly or below it, and not yet listing every subject of `above`, as the
# revoke pass walks them (`hand_down_lineage`); an expired token it never reaches.
_BELOW = (
    "FROM loom.service_accounts FINAL WHERE org = {org:String} "
    "AND (created_by = {by:String} OR has(lineage, {by:String})) "
    "AND NOT hasAll(lineage, {above:Array(String)}) AND " + _UNEXPIRED
)


async def revoke_created_by(subjects: list[str], *, revoked_by: str) -> set[str]:
    """Mark revoked each token any of `subjects` made, directly or through
    their tokens, whose token the revocations kill, so its name comes free;
    one made after a cutoff stays live. A retry finds only what an earlier
    try left. Returns the `sa:` subjects of every unexpired token found dead,
    those an earlier try marked included."""
    from server.auth import revocation
    from server.auth.delegation import MAX_CHAIN_DEPTH
    from server.core.ch import get_client, own_write_reads

    ch = get_client()
    seen = set(subjects)
    creators = sorted(seen)
    dead: set[str] = set()  # the `sa:` subjects of the dead tokens found so far
    # One pass per generation: the person's tokens, then the tokens those made.
    for _ in range(MAX_CHAIN_DEPTH + 1):
        if not creators:
            return dead
        made: set[str] = set()
        for i in range(0, len(creators), _CREATORS_AT_ONCE):
            chunk = creators[i : i + _CREATORS_AT_ONCE]
            if pg.enabled():
                rows = await pg_service_accounts.made_by(chunk)
            else:
                with own_write_reads():
                    rows = await ch.query_all(
                        "SELECT org, name, sa_subject, created_by, created_at, lineage, "
                        "revoked_at IS NULL AS live FROM loom.service_accounts FINAL "
                        f"WHERE {_MADE_BY} AND {_UNEXPIRED}",
                        params={"subs": chunk},
                    )
            # Read after the list, so it tells whether each token listed is dead.
            revoked = await revocation.cutoffs(chunk, permanent=True)
            # Only those still dead: a row listed revoked is judged again, as the gate would.
            dead |= {
                str(r["sa_subject"]) for r in rows if not r["live"] and _is_dead(r, revoked, dead)
            }
            live = [r for r in rows if r["live"]]
            dead |= await _revoke_all(live, chunk, revoked, dead, revoked_by)
            # Revoked ones too: a retry still reaches what their tokens made.
            made |= {str(r["sa_subject"]) for r in rows}
        made -= seen
        seen |= made
        creators = sorted(made)
    return dead


def _is_dead(row: dict[str, Any], revoked: dict[str, int | None], dead: set[str]) -> bool:
    """Whether the token `row` lists is dead: a token above it is, or a subject
    above it is revoked outright, or narrowed to a cutoff later than the row's
    `created_at`. Judged by the row's `created_at`, which is never earlier
    than the chain's oldest `iat`: a token this calls live may still be dead
    at the gate (a revocation landed between its mint's check and its save),
    never the reverse."""
    from server.auth import revocation

    above = _above(row)
    if above & dead:
        return True
    cutoffs = [revoked[s] for s in above if s in revoked]
    if not cutoffs:
        return False
    made_at = int(as_aware_utc(row["created_at"]).timestamp())
    return any(revocation.kills(cutoff, made_at) for cutoff in cutoffs)


def _above(row: dict[str, Any]) -> set[str]:
    """The subjects above the token `row` lists: its creator and its lineage."""
    return {str(row["created_by"]), *row["lineage"]}


async def _revoke_all(
    found: list[dict[str, Any]],
    creators: list[str],
    revoked: dict[str, int | None],
    dead: set[str],
    revoked_by: str,
) -> set[str]:
    """Revoke those of the rows `found` whose token is dead, each name claimed
    as a create claims it and read again under it: a revoked copy of a row
    read before must not replace a newer one with the name. A task holds one
    claim at a time, so two passes over the same names never wait on each
    other in a cycle, and each row that lands stays revoked for a retry.
    Returns the `sa:` subjects revoked."""
    from server.auth import revocation
    from server.auth.grant_claims import service_account_change
    from server.core.ch import get_client, own_write_reads
    from server.core.datetimes import naive_utc_now_seconds

    ch = get_client()
    gate = asyncio.Semaphore(_CLAIMS_AT_ONCE)
    listed = {str(r["sa_subject"]) for r in found}

    async def revoke(org: str, name: str) -> str | None:
        from server.auth.authz import identity_write

        async with gate, service_account_change(org, name):
            if pg.enabled():
                row = await pg_service_accounts.live_made_by(org, name, creators)
            else:
                with own_write_reads():
                    row = await ch.query_one(
                        "SELECT * FROM loom.service_accounts FINAL "
                        "WHERE org = {org:String} AND name = {name:String} "
                        f"AND {_MADE_BY} AND revoked_at IS NULL AND {_UNEXPIRED}",
                        params={"org": org, "name": name, "subs": creators},
                    )
            if row is None:
                return None
            row = dict(row)
            # A token made since the list may postdate `revoked` (a reactivation's).
            now_revoked = revoked
            if row["sa_subject"] not in listed:
                now_revoked = await revocation.cutoffs(sorted(_above(row)), permanent=True)
            if not _is_dead(row, now_revoked, dead):
                return None
            if pg.enabled():
                with identity_write(org):
                    await pg_service_accounts.revoke(
                        org, name, revoked_at=naive_utc_now_seconds(), revoked_by=revoked_by
                    )
                return str(row["sa_subject"])
            revoked_copy = revoked_row(
                row, revoked_at=naive_utc_now_seconds(), revoked_by=revoked_by
            )
            with identity_write(org):
                await ch.insert("loom.service_accounts", [revoked_copy])
            return str(row["sa_subject"])

    try:
        async with asyncio.TaskGroup() as tasks:
            done = [tasks.create_task(revoke(r["org"], r["name"])) for r in found]
    except ExceptionGroup as e:  # the failure itself, which the caller maps to a 503
        raise e.exceptions[0] from e
    return {subject for task in done if (subject := task.result()) is not None}


# -- the copy at the upgrade's boot (`server.core.pg_copy`) --------------------------------


async def _copy_page(ch: _CHClient, after: list[str] | None, limit: int) -> list[dict[str, Any]]:
    """The next `limit` rows after the key `after`, in (org, name) order: every row, a
    revoked or expired one too, since a revocation pass still reaches what it made."""
    org, name = after or ("", "")
    with sequential_reads():
        return await ch.query_all(
            f"SELECT {', '.join(pg_service_accounts.COLUMNS)} FROM loom.service_accounts FINAL "
            "WHERE org > {org:String} OR (org = {org:String} AND name > {name:String}) "
            "ORDER BY org, name LIMIT {limit:UInt32}",
            params={"org": org, "name": name, "limit": limit},
        )


COPY = pg_copy.Copy(
    name=pg_service_accounts.COPY_NAME,
    page=_copy_page,
    insert=pg_service_accounts.copy_rows,
    key=lambda r: [r["org"], r["name"]],
)


__all__ = [
    "RegistryUnreadable",
    "SACreator",
    "hand_down_lineage",
    "inheriting_creator",
    "read_inheriting_creator",
    "read_sa_creator",
    "revoke_created_by",
    "revoked_row",
]
