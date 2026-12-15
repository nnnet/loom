"""`loom secrets reseal`: after a root-secret rotation, seal every stored
credential and signing key again under the new LOOM_JWT_SECRET, so
LOOM_JWT_SECRET_PREVIOUS can be removed.
"""

from __future__ import annotations

import argparse
import asyncio
import contextlib
import json
import sys
from collections.abc import AsyncIterator
from datetime import UTC, datetime
from typing import Any

from server.cli._ch import OrgFree, reads, run_connected, writes

# Every place in ClickHouse a value `server.core.secrets_at_rest.seal` made is kept: (table,
# column, JSON path inside the column (() = the column itself), purpose, extra filter). A
# ReplacingMergeTree(version) each, so a row written at a higher version replaces the one
# read. Kid `default` holds the root's own record, which `loom signing-key record-root`
# writes. Under the Postgres authority a table of `_IN_POSTGRES` is read from PG_SEALED
# instead.
SEALED: tuple[tuple[str, str, tuple[str, ...], str, str], ...] = (
    ("loom.signing_keys", "sealed_key", (), "signing_key", "kid != 'default'"),
    ("loom.code_repos", "github_token_enc", (), "code_repos.token", ""),
    ("loom.qa_sources", "password_enc", (), "qa_sources.password", ""),
    ("loom.knowledge_sources", "credential_enc", (), "knowledge_sources.credential", ""),
    ("loom.knowledge_sources", "secret_enc", (), "knowledge_sources.secret", ""),
    ("loom.knowledge_sources", "approval_enc", (), "knowledge_crawl.approval", ""),
    ("loom.knowledge_source_push", "secret_enc", (), "knowledge_source_push.secret", ""),
    ("loom.connected_accounts", "credential_enc", (), "connected_accounts.credential", ""),
    ("loom.connected_accounts", "account_email_enc", (), "connected_accounts.email", ""),
    ("loom.provider_configuration", "envelope", (), "model-provider-configuration", ""),
    (
        "loom.provider_configuration",
        "progress",
        ("recipe", "views"),
        "provider-rebuild-views",
        "",
    ),
    ("loom.analysis_secrets", "sealed", (), "analysis.secrets", ""),
    ("loom.assistant_service", "sealed", (), "assistant.service", ""),
    # A live session's identity-provider refresh token. Sign-in state's sealed copies (a
    # code, a device grant, an approval or link in flight, in Keeper or under the Postgres
    # authority in Postgres) are not rewritten here, see `in_flight`; a `family:<id>` key
    # holds a session's state, nothing sealed.
    (
        "loom.oauth_state",
        "upstream_refresh",
        (),
        "oidc refresh token",
        "record_type = 'session_refresh' AND expires_at > toUnixTimestamp(now())",
    ),
)
# Postgres columns holding a sealed value, under the Postgres authority only: (table, its
# key columns, column, purpose, extra filter).
PG_SEALED: tuple[tuple[str, tuple[str, ...], str, str, str], ...] = (
    ("loom.signing_keys", ("kid",), "sealed_key", "signing_key", "kid <> 'default'"),
    # A live session's identity-provider refresh token.
    (
        "loom.oauth_state",
        ("org", "record_type", "id"),
        "upstream_refresh",
        "oidc refresh token",
        "record_type = 'session_refresh' AND expires_at > extract(epoch FROM clock_timestamp())",
    ),
    (
        "loom.org_oidc_connections",
        ("org", "connection_id"),
        "client_secret_sealed",
        "org_oidc_connections.client_secret",
        "",
    ),
)
# SEALED's tables that the Postgres authority holds in Postgres alone.
_IN_POSTGRES = frozenset({"loom.signing_keys", "loom.oauth_state"})
# not a setting: rows per transaction of a one-off operator command
_PG_BATCH = 500
# Each table's key, to name a row whose value opens with neither root.
_KEYS = {
    "loom.signing_keys": ("kid",),
    "loom.code_repos": ("org", "namespace"),
    "loom.qa_sources": ("org", "name"),
    "loom.knowledge_sources": ("org", "namespace", "name"),
    "loom.knowledge_source_push": ("org", "namespace", "source_id"),
    "loom.connected_accounts": ("org", "subject", "kind"),
    "loom.provider_configuration": ("config_id",),
    "loom.oauth_state": ("record_type", "id"),
    "loom.analysis_secrets": ("id",),
    "loom.assistant_service": ("id",),
}


def _analysis_lease(ch: Any) -> Any:
    from server.insights.app.analysis import lease

    return lease(ch)


@contextlib.asynccontextmanager
async def _assistant_lease(ch: Any) -> AsyncIterator[None]:
    from server.core import leases
    from server.core.ch import statement_timeout

    # Retained provisioning credentials still need root-key rotation. Taking the
    # same lease protects a mixed fleet without starting a retired runtime.
    async with leases.cluster_lease("assistant.service", ttl_s=60, wait_s=120, ch=ch):
        with statement_timeout(leases.statement_bound(60)):
            yield


# The rows a boot writes under a cluster lease, which the reseal takes too.
_LEASED = {"loom.analysis_secrets": _analysis_lease, "loom.assistant_service": _assistant_lease}


class NotTheRoot(RuntimeError):
    pass


async def _refuse_pending_model_change(ch: Any) -> None:
    """A pending model change, failed included, rewrites its configuration row from one
    read earlier (a rebuild step, a retry, a discard copying its parent's envelope),
    which would put back what the reseal replaced. Read in order: a replica that has not
    seen the pending row would let the reseal through."""
    from server.core.ch import sequential_reads
    from server.insights.domain.provider_setup import pending_configuration
    from server.insights.store.provider_configuration import configurations

    with sequential_reads():
        pending = pending_configuration(await configurations(ch=ch))
    if pending is None:
        return
    if pending["state"] == "failed":
        raise RuntimeError(
            "a failed model change is pending; retry or discard it in Admin > Models, then reseal"
        )
    raise RuntimeError("a model change is under way; reseal once it has finished")


def _resealed_value(raw: str, path: tuple[str, ...], purpose: str) -> tuple[str | None, bool]:
    """The column value sealed again under the root secret (None: nothing to
    rewrite), and whether its sealed value opens with either root."""
    from server.core.secrets_at_rest import resealed, unseal

    if not path:
        return resealed(purpose, raw), bool(unseal(purpose, raw, warn=False))
    try:
        doc = json.loads(raw or "{}")
    except ValueError:
        return None, True
    node = doc
    for key in path[:-1]:
        node = node.get(key) if isinstance(node, dict) else None
    if not isinstance(node, dict) or not isinstance(node.get(path[-1]), str) or not node[path[-1]]:
        return None, True
    sealed = node[path[-1]]
    new = resealed(purpose, sealed)
    if new is None:
        return None, bool(unseal(purpose, sealed, warn=False))
    node[path[-1]] = new
    return json.dumps(doc, sort_keys=True), True


async def _check_previous(ch: Any) -> bool:
    """LOOM_JWT_SECRET_PREVIOUS must be the root this deployment recorded (before
    the publish) or LOOM_JWT_SECRET (after it): a mistyped one would reseal
    nothing and let the old root be dropped with the values only it opens.
    False when no root is recorded, so nothing could be checked."""
    from server.auth import pg_keyring
    from server.auth.keyring import ROOT_KID, records_root
    from server.core import pg
    from server.settings import settings

    if pg.enabled():
        recorded = await pg_keyring.root_record(ROOT_KID)
    else:
        row = await ch.query_one(
            "SELECT sealed_key FROM loom.signing_keys FINAL WHERE kid = 'default'"
        )
        recorded = str(row["sealed_key"]) if row else ""
    if recorded and not any(
        records_root(recorded, str(s)) for s in (settings.jwt_secret, settings.jwt_secret_previous)
    ):
        raise NotTheRoot(
            "LOOM_JWT_SECRET_PREVIOUS is not the root this deployment recorded; nothing was written"
        )
    return bool(recorded)


async def reseal_all(
    ch: Any, *, dry_run: bool
) -> tuple[dict[str, int], dict[str, list[str]], bool]:
    """Per table and column: how many values opened only with the previous root
    (and were written again, unless `dry_run`), and the keys of the rows whose
    value opens with neither (lost before this rotation: re-enter them). The
    last item says whether the previous root was checked against the recorded
    one; without that, a value neither root opens may mean a wrong previous root."""
    from server.core import pg

    checked = await _check_previous(ch)
    await _refuse_pending_model_change(ch)
    counts: dict[str, int] = {}
    lost: dict[str, list[str]] = {}
    for table, column, path, purpose, where in SEALED:
        if pg.enabled() and table in _IN_POSTGRES:
            continue  # `reseal_postgres` reseals it
        registry = await _reseal_registry(table, column, purpose, dry_run=dry_run, ch=ch)
        if registry is not None:
            n, missing = registry
            counts[f"{table}.{column}"] = n
            if missing:
                lost[f"{table}.{column}"] = missing
            continue
        async with contextlib.AsyncExitStack() as held:
            if table in _LEASED:
                # One writer of the row at a time, reading the newest copy.
                from server.core.ch import own_write_reads

                await held.enter_async_context(_LEASED[table](ch))
                held.enter_context(own_write_reads())
            rows = await ch.query_all(
                f"SELECT * FROM {table} FINAL WHERE {column} != ''"
                + (f" AND {where}" if where else "")
            )
            out = []
            unopened: list[str] = []
            for row in rows:
                new, opens = _resealed_value(str(row[column]), path, purpose)
                if not opens:
                    unopened.append("/".join(str(row[k]) for k in _KEYS[table]))
                if new is not None:
                    # The lowest version above the one read: an edit written
                    # meanwhile (at the server's clock) stays the newer row.
                    out.append({**row, column: new, "version": int(row["version"]) + 1})
            counts[f"{table}.{column}"] = len(out)
            if unopened:
                lost[f"{table}.{column}"] = unopened
            if out and not dry_run:
                await ch.insert(table, out, settings={"async_insert": 0})
    return counts, lost, checked


async def reseal_postgres(*, dry_run: bool) -> tuple[dict[str, int], dict[str, list[str]]]:
    """`PG_SEALED`'s values that open only with the previous root, sealed again (unless
    `dry_run`): per table and column how many, and the keys of the rows neither root opens.
    Each table is walked in pages of `_PG_BATCH` rows in key order, each page read and its
    changes written in one transaction, so a run holds one page and one cut short redoes at
    most one. A row is written only while it still holds the value read, so an edit made
    meanwhile, sealed under the new root, stands. Nothing without the Postgres authority."""
    from server.core import pg

    counts: dict[str, int] = {}
    lost: dict[str, list[str]] = {}
    if not pg.enabled():
        return counts, lost
    for table, keys, column, purpose, where in PG_SEALED:
        n, unopened = await _reseal_pg_table(table, keys, column, purpose, where, dry_run)
        counts[f"{table}.{column}"] = n
        if unopened:
            lost[f"{table}.{column}"] = unopened
    return counts, lost


async def _reseal_pg_table(
    table: str, keys: tuple[str, ...], column: str, purpose: str, where: str, dry_run: bool
) -> tuple[int, list[str]]:
    from server.core import pg

    named = ", ".join(f"{k}::text AS {k}" for k in keys)
    # Each key as text, so '' is below every key (a uuid's text sorts as the uuid does).
    texts = ", ".join(f"{k}::text" for k in keys)
    cursor = ", ".join(f"${i}" for i in range(1, len(keys) + 1))
    page_sql = (
        f"SELECT {named}, {column} FROM {table} WHERE ({texts}) > ({cursor}) "
        f"AND {column} <> ''"
        + (f" AND {where}" if where else "")
        + f" ORDER BY {texts} LIMIT {_PG_BATCH}"
    )
    match = " AND ".join(f"{k}::text = ${i}" for i, k in enumerate(keys, start=1))
    n = len(keys)
    update = f"UPDATE {table} SET {column} = ${n + 1} WHERE {match} AND {column} = ${n + 2}"
    count = 0
    unopened: list[str] = []
    after: tuple[str, ...] = ("",) * len(keys)
    while True:
        async with pg.transaction() as conn:
            rows = await conn.fetch(page_sql, *after)
            changes: list[tuple[str, ...]] = []
            for row in rows:
                key = tuple(str(row[k]) for k in keys)
                new, opens = _resealed_value(str(row[column]), (), purpose)
                if not opens:
                    unopened.append("/".join(key))
                if new is not None:
                    changes.append((*key, new, str(row[column])))
            if changes and not dry_run:
                await conn.executemany(update, changes)
        count += len(changes)
        if len(rows) < _PG_BATCH:
            return count, unopened
        after = tuple(str(rows[-1][k]) for k in keys)


async def _reseal_registry(
    table: str, column: str, purpose: str, *, dry_run: bool, ch: Any
) -> tuple[int, list[str]] | None:
    """The tables a physical erasure can delete from are resealed row by row under their
    own leases: how many were resealed and the keys neither root opens, or None for a
    table resealed in one scan."""
    if table == "loom.knowledge_sources" and column == "approval_enc":
        # Every raw version, under each source's lease, bound to its exact scope.
        from server.knowledge.app import crawl_reseal

        return await crawl_reseal.approvals(dry_run=dry_run, ch=ch)
    if table == "loom.knowledge_sources":
        return await _reseal_sources(column, purpose, dry_run=dry_run, ch=ch)
    if table == "loom.connected_accounts":
        from server.knowledge.app.connected_accounts import reseal_registry as reseal_accounts

        return await reseal_accounts(column, purpose, dry_run=dry_run, ch=ch)
    if table == "loom.knowledge_source_push":
        # This registry is physically erased. Its writer fence and re-read
        # under the source lease prevent a scanned row from reviving it.
        from server.knowledge.app.source_push import reseal_registry

        return await reseal_registry(dry_run=dry_run, ch=ch)
    return None


async def _reseal_sources(
    column: str, purpose: str, *, dry_run: bool, ch: Any
) -> tuple[int, list[str]]:
    """Owner erasure deletes registry rows physically, so each row is resealed under its
    namespace's source lease from a re-read: a row erased since the scan is left, and any
    other is resealed from its newest version. A lease held past its wait answers
    `OVERLOADED` and stops the reseal; run it again. How many were resealed, and the keys
    of those neither root opens."""
    from server.core.ch import sequential_reads
    from server.knowledge.app.sources import sources_lease

    scanned = await ch.query_all(
        "SELECT org, namespace, name FROM loom.knowledge_sources FINAL "
        f"WHERE {column} != '' ORDER BY org, namespace, name"
    )
    count = 0
    lost: list[str] = []
    for seen in scanned:
        key = {"org": seen["org"], "ns": seen["namespace"], "name": seen["name"]}
        async with sources_lease(seen["org"], seen["namespace"], ch=ch):
            with sequential_reads():
                row = await ch.query_one(
                    "SELECT * FROM loom.knowledge_sources FINAL WHERE org = {org:String} "
                    "AND namespace = {ns:String} AND name = {name:String} LIMIT 1",
                    params=key,
                )
            # Under the lease this read is the newest row, so it is resealed whatever wrote
            # it since.
            if row is None or not row[column]:
                continue
            new, opens = _resealed_value(str(row[column]), (), purpose)
            if not opens:
                lost.append("/".join(str(row[k]) for k in _KEYS["loom.knowledge_sources"]))
            if new is None:
                continue
            count += 1
            if not dry_run:
                # The lease orders this write after every other write of the row.
                await ch.insert(
                    "loom.knowledge_sources",
                    [{**row, column: new, "version": int(row["version"]) + 1}],
                    settings={"async_insert": 0},
                )
    return count, lost


# The sign-in state keys that can hold a sealed IdP refresh token: a code, a device grant,
# an approval or a link (`oauth_store`); a session's key or a mark holds nothing sealed.
_SEALING_KEYS = ("code:", "device:", "pending:")


async def in_flight(ch: Any) -> tuple[int, int]:
    """Sign-ins in flight in Keeper (in Postgres under the Postgres authority) whose IdP
    refresh token opens only with the previous root: how many, and when the last expires
    (epoch seconds). Not resealed: the request holding the value it read would lose its
    own compare-and-set to the rewrite. They live minutes."""
    from server.core import pg

    if pg.enabled():
        rows = await _pg_in_flight()
    else:
        rows = await ch.query_all(
            "SELECT value, expires_at FROM loom.oauth_signin_state "
            "WHERE expires_at > toUInt32(now())"
        )
    n, last = 0, 0
    for row in rows:
        if _sealed_under_previous(row["value"]):
            n, last = n + 1, max(last, int(row["expires_at"]))
    return n, last


async def _pg_in_flight() -> list[Any]:
    """The unexpired keys of `_SEALING_KEYS`' kinds, read by key prefix a page at a time."""
    from server.auth import claims

    rows: list[Any] = []
    for prefix in _SEALING_KEYS:
        after = ""
        while True:
            page = await claims.live_under(prefix, after, _PG_BATCH)
            rows += page
            if len(page) < _PG_BATCH:
                break
            after = page[-1]["claim_key"]
    return rows


def _sealed_under_previous(value: str) -> bool:
    """Whether a sign-in state value holds an unspent IdP refresh token that opens only
    with the previous root."""
    from server.auth.oauth_store import UPSTREAM_PURPOSE
    from server.core.secrets_at_rest import resealed

    try:
        doc = json.loads(value)
    except ValueError:
        return False  # a session's state or a used mark: nothing sealed
    if not isinstance(doc, dict) or doc.get("spent"):
        return False  # a spent code or grant has no sign-in left to finish
    # A code's or a device grant's at the top, an approval's or a link's in its data.
    data = doc["data"] if isinstance(doc.get("data"), dict) else {}
    sealed = doc.get("upstream_refresh") or data.get("upstream_refresh")
    return isinstance(sealed, str) and resealed(UPSTREAM_PURPOSE, sealed) is not None


async def _copy_pending() -> str | None:
    """Under the Postgres authority, why a reseal refuses while the upgrade's copy of the
    keyring or of the sessions' refresh grants is pending: it would miss what ClickHouse
    still holds. None once both are done, and under ClickHouse-only."""
    from server.auth import keyring, oauth_store
    from server.core import pg, pg_copy

    refusal = await keyring.copy_pending()
    if refusal is None and pg.enabled():
        try:
            await pg_copy.require_copied(oauth_store.COPY.name)
        except pg_copy.CopyPending as e:
            return str(e)
    return refusal


def _cmd_reseal(args: argparse.Namespace) -> int:
    from server.settings import settings

    if not settings.jwt_secret_previous:
        print(
            "✗ set LOOM_JWT_SECRET_PREVIOUS to the root secret that was replaced", file=sys.stderr
        )
        return 2

    async def _go(ch: Any) -> int:
        from server.auth import keyring

        try:
            refusal = await _copy_pending()
        except Exception as e:  # noqa: BLE001 — reported with a failing exit
            print(f"✗ reseal failed: {e}", file=sys.stderr)
            return 1
        if refusal:
            # A publish hook runs `--dry-run` before any process of the new build copied.
            print(f"✗ {refusal}; {keyring.PUBLISH_LATER}", file=sys.stderr)
            return 1
        if not (args.dry_run or args.check):
            # A process on the old root seals under it until its next heartbeat
            # finds it drifted (then it refuses every write): let them all see it.
            await asyncio.sleep(2 * float(settings.instance_heartbeat_seconds))
        dry = args.dry_run or args.check
        try:
            counts, lost, checked = await reseal_all(ch, dry_run=dry)
            pg_counts, pg_lost = await reseal_postgres(dry_run=dry)
        except Exception as e:  # noqa: BLE001 — reported with a failing exit
            print(f"✗ reseal failed: {e}", file=sys.stderr)
            return 1
        counts |= pg_counts
        lost |= pg_lost
        try:
            pending, until = await in_flight(ch)
        except Exception as e:  # noqa: BLE001 — only the check needs it; a reseal goes on
            print(f"! cannot read the sign-ins in flight: {e}", file=sys.stderr)
            if args.check:
                return 1
            pending, until = 0, 0
        for where, n in counts.items():
            print(f"  {where}: {n} {'to reseal' if dry else 'resealed'}")
        if pending:
            last = datetime.fromtimestamp(until, UTC).strftime("%Y-%m-%dT%H:%M:%SZ")
            print(
                f"  loom.oauth_signin_state: {pending} sign-in{'s' * (pending > 1)} in flight "
                f"under the previous root, the last expiring at {last}"
            )
        for where, keys in lost.items():
            print(f"! {where}: opens with neither root, enter it again: {', '.join(keys)}")
        if lost and not checked:
            print("✗ no recorded root to check LOOM_JWT_SECRET_PREVIOUS against", file=sys.stderr)
            return 1
        if args.check and (any(counts.values()) or pending):
            print("✗ values still open only with LOOM_JWT_SECRET_PREVIOUS", file=sys.stderr)
            return 1
        print("✓ dry run, nothing written" if dry else "✓ resealed under LOOM_JWT_SECRET")
        return 0

    return run_connected(_go, org_free=_reseal_org_free(args))


def register_secrets_cli(sub: Any) -> None:
    p = sub.add_parser(
        "secrets", help="Credentials and signing keys stored sealed in the deployment's stores."
    )
    ssub = p.add_subparsers(dest="secrets_cmd", required=True)
    rs = ssub.add_parser(
        "reseal",
        help="Seal again under LOOM_JWT_SECRET what only LOOM_JWT_SECRET_PREVIOUS opens.",
    )
    rs.add_argument("--dry-run", action="store_true", help="Count, write nothing")
    rs.add_argument(
        "--check",
        action="store_true",
        help="Write nothing; exit 1 while a value, or a sign-in in flight, opens only with "
        "LOOM_JWT_SECRET_PREVIOUS",
    )
    rs.set_defaults(func=_cmd_reseal)


def _reseal_org_free(args: argparse.Namespace) -> OrgFree:
    """What this run does to the cell's stores: its read-only mode reads."""
    if args.dry_run or args.check:
        return reads("counts what a reseal would write")
    return writes("reseals this cell's stored credentials")
