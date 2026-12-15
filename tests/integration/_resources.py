"""Isolated tenants for the integration suite, their cleanup, and a snapshot of
their memory rows.

`unique_org` mints an org id no other run can hold. The suite purges every
row of every org it minted when the session ends, straight from ClickHouse
across every MergeTree table with an `org` column, then counts again to prove
nothing is left. Only ids of the minted shape are ever purged, so a shared
dev stack keeps every other tenant's rows. `memory_rows` reads a tenant's
memory rows for a check that an op wrote nothing. `minted_identity` gives a test a
fresh org and a writer token for it. `remove_worker_sources` deletes the source
registry rows a test wrote for a source worker, which the restore drills would verify,
remove or refuse, and `worker_history_orgs` names the orgs that hold one. `past_rate_limit`
sends a call again after a rate limit refuses it, the namespace's, the org's or the
credential's, and `past_rate_limit_sync` does so for a blocking client.
`past_admission_contention` sends a write again after a 503 `ADMISSION_CONTENDED`
refuses it as contended. `as_person` runs an in-process handler call as a person's token.
`letters_id` draws a random id of letters alone, for a value the server is to grade no
sensitivity.
"""

from __future__ import annotations

import asyncio
import os
import re
import secrets
import time
import uuid
from collections.abc import Awaitable, Callable, Iterable, Iterator
from contextlib import contextmanager
from typing import Any

import httpx
import pytest

_ORG_SHAPE = re.compile(r"^it-[a-z0-9][a-z0-9-]{0,40}-[0-9a-f]{8}$")
_minted: set[str] = set()
# The ten digits of a hexadecimal id as the ten letters after `f`.
_DIGITS_AS_LETTERS = str.maketrans("0123456789", "ghijklmnop")

# Server-side buffers flush every half second or so (namespace write marks
# every 5 s); a row flushed after the purge is retried once past this window.
_LATE_FLUSH_S = 6.0
_MUTATION_WAIT_S = 120.0


async def past_rate_limit(send: Callable[[], Awaitable[httpx.Response]]) -> httpx.Response:
    """The answer to `send()`. A call a rate limit refuses (429) waits the time the
    refusal names and is sent again, twenty sends in all: for a test about something
    other than the pace of its calls. The refusal may be the namespace's, the org's or
    the credential's: a call another gate refuses still draws the credential's bucket
    and, once authorized, the namespace's. Any other answer, a twentieth 429 included,
    is returned as it came."""
    for _ in range(19):
        r = await send()
        if r.status_code != 429:
            return r
        await asyncio.sleep(float(r.json()["detail"].get("retry_after_s") or 1))
    return await send()


def past_rate_limit_sync(send: Callable[[], httpx.Response]) -> httpx.Response:
    """`past_rate_limit` for a test that sends with a blocking client: the same twenty
    sends, the same wait, and the same refusals, the namespace's, the org's or the
    credential's."""
    for _ in range(19):
        r = send()
        if r.status_code != 429:
            return r
        time.sleep(float(r.json()["detail"].get("retry_after_s") or 1))
    return send()


async def past_admission_contention(
    send: Callable[[], Awaitable[httpx.Response]],
) -> httpx.Response:
    """The answer to `send()`. A write refused because a commit or a policy change landed
    in its scope while it was checked (503 `ADMISSION_CONTENDED`, under either storage
    authority) waits the time the refusal names and is sent again, ten sends in all: for
    a test about something other than the contention of its writes, on a write that is
    safe to send again after that refusal. The status and the code decide, not the
    answer's `retryable`, which is false on an op that is not idempotent. Any other
    answer, another 5xx, another code under 503 and a tenth refusal included, is returned
    as it came."""
    for _ in range(9):
        r = await send()
        try:
            detail = r.json()["detail"] if r.status_code == 503 else None
        except (ValueError, KeyError, TypeError):
            detail = None
        if not isinstance(detail, dict) or detail.get("code") != "ADMISSION_CONTENDED":
            return r
        await asyncio.sleep(float(detail.get("retry_after_s") or 1))
    return await send()


def unique_org(label: str) -> str:
    """A fresh org id `it-<label>-<8 hex>`, registered for the session purge."""
    org = f"it-{label}-{secrets.token_hex(4)}"
    if not _ORG_SHAPE.match(org):
        raise ValueError(f"org label {label!r} must be lowercase letters, digits and dashes")
    _minted.add(org)
    return org


def minted_identity(mint_test_token: Callable[..., str], label: str) -> dict[str, str]:
    """A fresh org (`unique_org`), a namespace named `label`, and a writer token for every
    namespace of the org, minted with the server's own secret."""
    org = unique_org(label)
    subject = f"{label}@loom.test"
    token = mint_test_token(org=org, namespaces=["*"], subject=subject)
    return {"org": org, "namespace": label, "subject": subject, "token": token}


def minted_orgs() -> frozenset[str]:
    return frozenset(_minted)


def letters_id() -> str:
    """A random id of 32 letters: a hexadecimal id with its digits written as the ten
    letters after `f`, so no run of digits in it reads as a card number."""
    return uuid.uuid4().hex.translate(_DIGITS_AS_LETTERS)


def worker_history_orgs(client: Any, orgs: Iterable[str] | None = None) -> dict[str, int]:
    """Raw source registry rows that carry the worker marker, counted by org and read
    without FINAL, as `loom reconcile` reads them after a ClickHouse restore; `orgs`
    narrows the count to those orgs."""
    from server.knowledge.domain.source_bindings import WORKER_HISTORY

    where, parameters = WORKER_HISTORY, {}
    if orgs is not None:
        where += " AND org IN {orgs:Array(String)}"
        parameters["orgs"] = sorted(set(orgs))
    rows = client.query(
        f"SELECT org, count() FROM loom.knowledge_sources WHERE {where} GROUP BY org ORDER BY org",
        parameters=parameters,
    ).result_rows
    return {str(org): int(n) for org, n in rows}


def remove_worker_sources(client: Any, orgs: Iterable[str]) -> None:
    """Delete every raw worker-marked source registry row of `orgs`, then fail unless
    none is left. After a ClickHouse restore `loom reconcile` verifies each against the
    worker accounts in Postgres: it removes a registration whose account is gone and
    refuses a row no account can vouch for. The session purge comes after the restore
    drills of the same run and never reaches an org `unique_org` did not mint."""
    from server.knowledge.domain.source_bindings import WORKER_HISTORY

    named = sorted(set(orgs))
    if not named:
        return
    client.command(
        "DELETE FROM loom.knowledge_sources WHERE org IN {orgs:Array(String)} "
        f"AND {WORKER_HISTORY}",
        parameters={"orgs": named},
        settings={"lightweight_deletes_sync": 2},
    )
    left = worker_history_orgs(client, named)
    if left:
        raise AssertionError(f"worker-marked source rows survived their removal: {left}")


NO_CH_TARGET = (
    "Set LOOM_CH_HOST (with LOOM_CH_PORT, LOOM_CH_USER, LOOM_CH_PASSWORD and "
    "LOOM_CH_DATABASE) to the disposable ClickHouse the server under test writes to; "
    "the integration suite never falls back to localhost, where a shared store may live."
)


def ch_target_configured() -> bool:
    return bool(os.environ.get("LOOM_CH_HOST"))


def ch_target() -> dict[str, Any]:
    """Connection arguments for the explicitly configured store; skips without one."""
    if not ch_target_configured():
        pytest.skip(NO_CH_TARGET)
    port = int(os.environ.get("LOOM_CH_PORT", "8123"))
    return {
        "host": os.environ["LOOM_CH_HOST"],
        "port": port,
        "username": os.environ.get("LOOM_CH_USER", "loom"),
        "password": os.environ.get("LOOM_CH_PASSWORD", ""),
        "database": os.environ.get("LOOM_CH_DATABASE", "loom"),
        "secure": port == 8443 or os.environ.get("LOOM_CH_SECURE", "").lower() == "true",
    }


def ch_client_from_env(**kwargs: Any) -> Any:
    """A ClickHouse client on the store the server under test writes to;
    `kwargs` add to or replace its arguments (another user, say). The only
    place the suite builds one; the unit gate test_integration_suite_targets
    holds every other module to that."""
    import clickhouse_connect

    return clickhouse_connect.get_client(**{**ch_target(), **kwargs})


def memory_rows(client: Any, org: str) -> list[tuple[Any, ...]]:
    """Each of the org's loom.memory rows at its latest version (FINAL), as its identity
    and the fields a write changes, for a "wrote nothing" check that compares two of
    these. A merge leaves it as it was, and so does the entity extractor, which
    rewrites only `version` and `entities`."""
    return [
        tuple(r)
        for r in client.query(
            "SELECT namespace, agent, user_id, session_id, memory_key, memory_id,"
            " content_sha256, status, pinned, tags, tombstoned_at, expires_at, on_expire,"
            " actor, source_class, reinforcement_count, updated_at"
            " FROM loom.memory FINAL WHERE org = {org:String}"
            " ORDER BY namespace, agent, user_id, session_id, memory_key",
            parameters={"org": org},
        ).result_rows
    ]


_REFRESH_TARGET = r"\bREFRESH\b[^(]*?\bTO\s+`?\w+`?\.`?(\w+)"
_REFRESH_APPEND = r"\bREFRESH\b[^(]*\bAPPEND\b"


def _org_tables(client: Any, database: str) -> list[str]:
    rows = client.query(
        """
        SELECT DISTINCT t.name
        FROM system.tables AS t
        INNER JOIN system.columns AS c ON c.database = t.database AND c.table = t.name
        WHERE t.database = %(db)s AND c.name = 'org' AND t.engine LIKE '%%MergeTree%%'
          AND t.name NOT IN (
            -- a table a refreshable view replaces whole: a mutation on it never
            -- finishes, and its rows are rebuilt from the tables purged here
            SELECT extract(v.create_table_query, %(target)s)
            FROM system.tables AS v
            WHERE v.database = %(db)s AND v.engine = 'MaterializedView'
              AND match(v.create_table_query, %(target)s)
              AND NOT match(v.create_table_query, %(append)s)
          )
        ORDER BY t.name
        """,
        parameters={"db": database, "target": _REFRESH_TARGET, "append": _REFRESH_APPEND},
    ).result_rows
    return [str(r[0]) for r in rows]


def residue(client: Any, database: str, orgs: frozenset[str]) -> dict[str, int]:
    """Rows still held for `orgs`, by table."""
    left: dict[str, int] = {}
    for table in _org_tables(client, database):
        n = client.query(
            f"SELECT count() FROM `{database}`.`{table}` WHERE org IN %(orgs)s",
            parameters={"orgs": sorted(orgs)},
        ).result_rows[0][0]
        if n:
            left[table] = int(n)
    return left


def purge(client: Any, database: str, orgs: frozenset[str]) -> dict[str, int]:
    """Delete every row of `orgs`; return the residue after a few late-flush retries."""
    foreign = sorted(o for o in orgs if not _ORG_SHAPE.match(o))
    if foreign:
        raise ValueError(f"refusing to purge orgs the suite did not mint: {foreign}")
    if not orgs:
        return {}
    _delete(client, database, _org_tables(client, database), orgs)
    left = residue(client, database, orgs)
    # A response's follow-up work can still be writing when the run ends, so
    # one retry isn't always past the last flush.
    for _ in range(3):
        if not left:
            break
        time.sleep(_LATE_FLUSH_S)
        _delete(client, database, sorted(left), orgs)
        left = residue(client, database, orgs)
    return left


def _delete(client: Any, database: str, tables: list[str], orgs: frozenset[str]) -> None:
    """One asynchronous DELETE mutation per table, then wait for all of them:
    issued one by one with mutations_sync they cost about three times as long."""
    started = client.query("SELECT now()").result_rows[0][0]
    for table in tables:
        client.command(
            f"ALTER TABLE `{database}`.`{table}` DELETE WHERE org IN %(orgs)s",
            parameters={"orgs": sorted(orgs)},
        )
    deadline = time.monotonic() + _MUTATION_WAIT_S
    while True:
        pending = client.query(
            """
            SELECT table, latest_fail_reason FROM system.mutations
            WHERE database = %(db)s AND NOT is_done AND create_time >= %(started)s
              AND command LIKE '%%DELETE WHERE org IN%%'
            """,
            parameters={"db": database, "started": started},
        ).result_rows
        if not pending:
            return
        failed = {str(t): str(why) for t, why in pending if why}
        if failed or time.monotonic() > deadline:
            raise AssertionError(f"purge mutations did not finish: {failed or pending}")
        time.sleep(0.1)


# The Postgres authority's tables that hold rows by org, children before parents.
_PG_TABLES = (
    "loom.knowledge_datasets",
    "loom.knowledge_jobs",
    "loom.knowledge_deliveries",
    "loom.knowledge_heads",
    "loom.memory_deliveries",
    "loom.memory_revisions",
    # A cell-wide read of the journal (a restore's `hold_for_republish`) would hold a
    # purged org's rows again, against the deliveries' foreign key to the revisions.
    "loom.memory_journal",
    "loom.memory_journal_floor",
    "loom.memory_redactions",
    "loom.memory_current",
    "loom.idempotency",
    "loom.scope_generations",
    "loom.erased_memories",
    "loom.erased_documents",
    "loom.audit_outbox",
    "loom.idempotency_fences",
)


async def purge_pg(dsn: str, orgs: frozenset[str]) -> dict[str, int]:
    """Delete every Postgres row of `orgs` (a server of the Postgres authority); return
    what is left."""
    import asyncpg

    foreign = sorted(o for o in orgs if not _ORG_SHAPE.match(o))
    if foreign:
        raise ValueError(f"refusing to purge orgs the suite did not mint: {foreign}")
    conn = await asyncpg.connect(dsn)
    try:
        if not await conn.fetchval("SELECT to_regclass('loom.memory_current') IS NOT NULL"):
            return {}
        left: dict[str, int] = {}
        for table in _PG_TABLES:
            await conn.execute(f"DELETE FROM {table} WHERE org = ANY($1::text[])", sorted(orgs))
            n = await conn.fetchval(
                f"SELECT count(*) FROM {table} WHERE org = ANY($1::text[])", sorted(orgs)
            )
            if n:
                left["pg:" + table] = int(n)
        return left
    finally:
        await conn.close()


@contextmanager
def as_person(subject: str, org: str, namespace: str) -> Iterator[None]:
    """In-process calls in this block act as a writer token for person `subject`: the name
    a `human:` decision is recorded under comes from the token. With no caller, a
    single-user server only this machine reaches takes one only from the user's own HTTP
    call (`server.auth.single_user`), which an in-process call is not."""
    from server.auth.context import current_auth, set_current_auth
    from server.auth.jwt import AuthInfo
    from server.operations.base import Role

    before = current_auth()
    set_current_auth(
        AuthInfo(
            subject=subject,
            org=org,
            namespaces=(namespace,),
            roles=(Role.WRITER,),
            is_service_account=False,
        )
    )
    try:
        yield
    finally:
        set_current_auth(before)


def decided_nothing_for_a_writer(r: httpx.Response, code: str = "not_writer") -> bool:
    """Whether `memory.proposal_decide` decided nothing for a caller with no reach of the
    keys it sent: refused whole with 403 where sign-in is on, and each key answered
    `code` where it is off, since every namespace is then the caller's own and a writer
    there decides the session memories it wrote. Read from this process's settings, as
    `decides_as_single_user` is."""
    from server.settings import settings

    if settings.auth_actually_required():
        return r.status_code == 403 and r.json()["detail"]["code"] == "AUTH_INSUFFICIENT"
    results = (r.json().get("results") or []) if r.status_code == 200 else []
    return bool(results) and all(not x["decided"] and x["code"] == code for x in results)


def decides_as_single_user(base_url: str) -> bool:
    """Whether an HTTP call with no token to `base_url` is the single user's own decision
    (`server.auth.single_user.single_user_person`): a single-user server only this machine
    reaches, called at a loopback address. Read from this process's settings and its
    LOOM_LISTEN_HOST and FORWARDED_ALLOW_IPS, which are the server's only when the suite
    runs in the environment the server was launched with, as CI's jobs run both. The
    server says it only in its dashboard page (`window.__LOOM_SINGLE_USER`), which needs
    a built frontend that these jobs do not build. Against a server launched with
    another environment the answer can be wrong."""
    from urllib.parse import urlsplit

    from server.auth.public_url import is_loopback_host
    from server.auth.single_user import reachable_only_locally
    from server.settings import settings

    return (
        settings.effective_identity_provider() == "single-user"
        and reachable_only_locally()
        and is_loopback_host(urlsplit(base_url).hostname or "")
    )
