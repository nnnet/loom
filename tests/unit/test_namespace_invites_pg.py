"""Invitations under the Postgres authority (`server/identity/store/invites.py` over
`server/identity/store/pg_invites.py`): a write, the reads by key, a namespace's open ones
and a person's are Postgres statements and send ClickHouse none, a user erasure takes the
user off theirs there, each refuses while the copy is pending, the upgrade's boot copies
the rows the ClickHouse TTL keeps, and the identity retention worker sweeps them a week
past expiry. Under ClickHouse-only the statements are main's and no Postgres statement is
sent. The Postgres statements run on a real Postgres in
tests/integration/test_namespace_invites_pg.py; here the Postgres module is faked."""

from __future__ import annotations

import ast
import contextlib
import inspect
from collections.abc import AsyncIterator
from datetime import UTC, datetime
from typing import Any

import pytest

from server import boot
from server.core import pg, pg_copy
from server.core.errors import ValidationError
from server.identity.app import invites as invites_app
from server.identity.domain.invites import Invite
from server.identity.store import invites, pg_invites
from server.identity.workers import pg_retention_sweep
from server.settings import settings
from tests.unit.schema_ddl import column_names, ttl

MADE = datetime(2026, 1, 1, tzinfo=UTC)
LATER = 1_900_000_000


def _invite(invite_id: str = "a" * 64, **fields: Any) -> Invite:
    row: dict[str, Any] = {
        "org": "acme",
        "namespace": "team",
        "invite_id": invite_id,
        "email": "m@example.com",
        "role": "writer",
        "created_by": "user:ann",
        "created_at": MADE,
        "expires_at": LATER,
        **fields,
    }
    return Invite(**row)


class _Recorder:
    """A ClickHouse client that records each statement; under Postgres any statement
    fails the test."""

    def __init__(self, *, strict: bool, rows: list[dict[str, Any]] | None = None) -> None:
        self.statements: list[str] = []
        self.strict = strict
        self.rows = rows or []

    def _note(self, sql: str) -> None:
        assert not self.strict, sql
        self.statements.append(sql)

    async def query_one(self, sql: str, params: Any = None, **_: Any) -> Any:
        self._note(sql)
        return {"v": 7} if "AS v" in sql else (self.rows[0] if self.rows else None)

    async def query_all(self, sql: str, params: Any = None, **_: Any) -> list[Any]:
        self._note(sql)
        return list(self.rows)

    async def insert(self, table: str, rows: list[dict[str, Any]], **_: Any) -> None:
        self._note(f"INSERT INTO {table}")


@pytest.fixture
def no_postgres(monkeypatch: pytest.MonkeyPatch) -> None:
    """ClickHouse-only: a Postgres statement fails the test."""
    monkeypatch.setattr(settings, "storage_authority", "clickhouse")

    def refuse(*_a: Any, **_k: Any) -> Any:
        raise AssertionError("a Postgres statement under ClickHouse-only")

    for name in ("fetch", "fetchrow", "fetchval", "execute", "transaction"):
        monkeypatch.setattr(pg, name, refuse)


class _Invites:
    """pg_invites in memory, by key."""

    def __init__(self) -> None:
        self.rows: dict[tuple[str, str, str], Invite] = {}

    def install(self, monkeypatch: pytest.MonkeyPatch) -> None:
        for name in ("put", "get", "open_on", "made_by"):
            monkeypatch.setattr(pg_invites, name, getattr(self, name))

    async def put(self, invite: Invite) -> None:
        self.rows[(invite.org, invite.namespace, invite.invite_id)] = invite

    async def get(self, org: str, namespace: str, invite_id: str) -> Invite | None:
        return self.rows.get((org, namespace, invite_id))

    async def open_on(
        self, org: str, namespace: str, now: int, limit: int, *, after: Any
    ) -> list[Invite]:
        found = [
            i
            for i in self.rows.values()
            if (i.org, i.namespace) == (org, namespace) and i.is_open(now)
        ]
        found.sort(key=lambda i: (i.created_at, i.invite_id), reverse=True)
        if after is not None:
            found = [i for i in found if (i.created_at, i.invite_id) < after]
        return found[:limit]

    async def made_by(self, org: str, maker: str) -> list[Invite]:
        return [i for i in self.rows.values() if (i.org, i.created_by) == (org, maker)]


@pytest.fixture
def copied(monkeypatch: pytest.MonkeyPatch) -> None:
    """The invitations' copy done, as the boot of this build leaves it."""
    monkeypatch.setattr(pg_copy, "_done", {pg_invites.COPY_NAME})


@pytest.fixture
def postgres(monkeypatch: pytest.MonkeyPatch) -> tuple[_Invites, _Recorder]:
    """The Postgres authority over the in-memory store, with a ClickHouse client that
    fails on any statement."""
    monkeypatch.setattr(settings, "storage_authority", "postgres")
    ch = _Recorder(strict=True)
    monkeypatch.setattr("server.core.ch.get_client", lambda: ch)
    store = _Invites()
    store.install(monkeypatch)
    return store, ch


# -- the table and its copy ----------------------------------------------------------------


def test_the_postgres_table_keeps_the_clickhouse_columns_but_the_version() -> None:
    assert list(pg_invites.COLUMNS) == [
        c for c in column_names("namespace_invites") if c != "version"
    ]


def test_a_row_is_kept_past_its_expiry_as_long_as_the_clickhouse_ttl_keeps_it() -> None:
    assert ttl("namespace_invites") == (
        f"toDateTime(expires_at) + toIntervalDay({pg_invites.KEPT_DAYS})"
    )


async def test_the_boot_copies_the_invitations(monkeypatch: pytest.MonkeyPatch) -> None:
    passed: list[pg_copy.Copy] = []

    async def copy_at_boot(ch: object, copies: list[pg_copy.Copy]) -> int:
        passed.extend(copies)
        return 0

    monkeypatch.setattr(pg_copy, "copy_at_boot", copy_at_boot)
    await boot.copy_tables(object())
    assert invites.COPY in passed
    assert invites.COPY.name == pg_invites.COPY_NAME


async def test_the_copy_pages_by_key_over_the_rows_the_ttl_keeps() -> None:
    ch = _Recorder(strict=False)
    await invites._copy_page(ch, ["acme", "team", "a" * 64], 5)
    (page,) = ch.statements
    assert (
        "WHERE (org > {org:String} OR (org = {org:String} AND (namespace > {ns:String} "
        "OR (namespace = {ns:String} AND invite_id > {id:String})))) "
        "AND toDateTime(expires_at) + INTERVAL 7 DAY > now() "
        "ORDER BY org, namespace, invite_id LIMIT {limit:UInt32}"
    ) in page
    assert invites.COPY.key({"org": "o", "namespace": "n", "invite_id": "i"}) == ["o", "n", "i"]


async def test_the_copy_stores_the_times_and_skips_a_row_postgres_cannot_store() -> None:
    class _Conn:
        rows: list[dict[str, Any]] = []

        async def execute(self, sql: str, rows: list[dict[str, Any]]) -> str:
            assert "ON CONFLICT DO NOTHING" in sql
            self.rows.extend(rows)
            return f"INSERT 0 {len(rows)}"

    conn = _Conn()
    stored = {**_invite().row(), "created_at": datetime(2026, 1, 1, 0, 0, 0, 123000)}
    inserted = await pg_invites.copy_rows(
        conn,
        [
            stored,
            {**_invite("b" * 64).row(), "email": "bad\x00@example.com"},
            {**_invite("c" * 64).row(), "accepted_by": "\ud800"},
        ],
    )
    assert inserted == 1
    assert [r["invite_id"] for r in conn.rows] == ["a" * 64]
    assert conn.rows[0]["created_at"] == "2026-01-01T00:00:00.123000+00:00"
    assert conn.rows[0]["expires_at"] == datetime.fromtimestamp(LATER, UTC).isoformat()
    # A page left whole out sends no statement.
    assert await pg_invites.copy_rows(_Conn(), [{**_invite().row(), "role": "\x00"}]) == 0


# -- ClickHouse-only keeps its statements --------------------------------------------------


async def test_clickhouse_only_sends_mains_statements_and_no_postgres_one(
    no_postgres: None,
) -> None:
    ch = _Recorder(strict=False)
    after = (MADE, "a" * 64)
    await invites.put(_invite(), ch=ch)  # type: ignore[arg-type]
    await invites.get("acme", "team", "a" * 64, ch=ch)  # type: ignore[arg-type]
    await invites.open_on("acme", "team", 1_700_000_000, 20, ch=ch)  # type: ignore[arg-type]
    await invites.open_on("acme", "team", 1_700_000_000, 20, after=after, ch=ch)  # type: ignore[arg-type]
    await invites.made_by("acme", "user:ann", ch=ch)  # type: ignore[arg-type]
    columns = (
        "org, namespace, invite_id, email, role, created_by, created_at, expires_at, state, "
        "accepted_by"
    )
    read = f"SELECT {columns} FROM loom.namespace_invites FINAL WHERE org = {{org:String}} "
    opened = (
        f"{read}AND namespace = {{ns:String}} AND state = 'open' AND expires_at > {{now:UInt32}} "
    )
    ordered = "ORDER BY created_at DESC, invite_id DESC LIMIT {limit:UInt32}"
    assert ch.statements == [
        "SELECT greatest(toUInt64(toUnixTimestamp64Nano(now64(9))), max(version) + 1) AS v "
        "FROM loom.namespace_invites WHERE org = {k0:String} AND namespace = {k1:String} "
        "AND invite_id = {k2:String}",
        "INSERT INTO loom.namespace_invites",
        f"{read}AND namespace = {{ns:String}} AND invite_id = {{id:String}} LIMIT 1",
        opened + ordered,
        opened
        + "AND (created_at, invite_id) < ({at:DateTime64(3, 'UTC')}, {id:String}) "
        + ordered,
        f"{read}AND created_by = {{maker:String}}",
    ]


# -- the Postgres authority ----------------------------------------------------------------


async def test_each_read_and_write_is_postgres_and_clickhouse_is_sent_nothing(
    postgres: tuple[_Invites, _Recorder],
) -> None:
    store, ch = postgres
    first = _invite("a" * 64)
    newer = _invite("b" * 64, created_at=datetime(2026, 1, 2, tzinfo=UTC))
    await invites.put(first)
    await invites.put(newer)
    await invites.put(first.accepted("user:lee"))
    assert await invites.get("acme", "team", "a" * 64) == first.accepted("user:lee")
    assert await invites.open_on("acme", "team", 1_700_000_000, 20) == [newer]
    assert await invites.made_by("acme", "user:ann") == [first.accepted("user:lee"), newer]
    assert ch.statements == []


async def test_a_user_erasure_takes_the_user_off_their_invitations_in_postgres(
    postgres: tuple[_Invites, _Recorder], monkeypatch: pytest.MonkeyPatch
) -> None:
    store, ch = postgres

    @contextlib.asynccontextmanager
    async def held(*_: Any) -> AsyncIterator[None]:
        yield

    monkeypatch.setattr(invites_app, "invite_change", held)
    accepted = _invite("b" * 64).accepted("user:lee")
    other = _invite("c" * 64, created_by="user:bea")
    for invite in (_invite("a" * 64), accepted, other):
        await store.put(invite)
    assert await invites_app.forget_maker("acme", "user:ann") == 2
    assert store.rows[("acme", "team", "a" * 64)] == _invite("a" * 64).forgotten()
    assert store.rows[("acme", "team", "b" * 64)] == accepted.forgotten()
    assert store.rows[("acme", "team", "c" * 64)] == other
    assert ch.statements == []


async def test_a_write_postgres_cannot_store_is_refused_and_such_a_read_finds_nothing(
    monkeypatch: pytest.MonkeyPatch, copied: None
) -> None:
    def refuse(*_a: Any, **_k: Any) -> Any:
        raise AssertionError("a statement for text Postgres cannot store")

    for name in ("fetch", "fetchrow", "execute"):
        monkeypatch.setattr(pg, name, refuse)
    with pytest.raises(ValidationError):
        await pg_invites.put(_invite(email="m\x00@example.com"))
    assert await pg_invites.get("acme", "team\x00", "a" * 64) is None
    assert await pg_invites.open_on("acme", "\ud800", 1, 5, after=None) == []
    assert await pg_invites.made_by("acme", "user:\x00") == []


async def test_the_postgres_statements_bind_every_value(
    monkeypatch: pytest.MonkeyPatch, copied: None
) -> None:
    sent: list[tuple[str, tuple[Any, ...]]] = []

    async def fetch(sql: str, *args: Any) -> list[Any]:
        sent.append((sql, args))
        return []

    async def execute(sql: str, *args: Any) -> str:
        sent.append((sql, args))
        return "INSERT 0 1"

    monkeypatch.setattr(pg, "fetch", fetch)
    monkeypatch.setattr(pg, "execute", execute)
    await pg_invites.put(_invite())
    await pg_invites.open_on("acme", "team", 1_700_000_000, 20, after=(MADE, "a" * 64))
    await pg_invites.made_by("acme", "user:ann")
    (upsert, put_args), (page, page_args), (made, made_args) = sent
    assert "ON CONFLICT (org, namespace, invite_id) DO UPDATE SET email = EXCLUDED.email" in upsert
    assert put_args == (
        "acme",
        "team",
        "a" * 64,
        "m@example.com",
        "writer",
        "user:ann",
        MADE,
        datetime.fromtimestamp(LATER, UTC),
        "open",
        "",
    )
    assert "state = 'open' AND expires_at > $3 AND (created_at, invite_id) < ($5, $6) " in page
    assert "ORDER BY created_at DESC, invite_id DESC LIMIT $4" in page
    assert page_args == (
        "acme",
        "team",
        datetime.fromtimestamp(1_700_000_000, UTC),
        20,
        MADE,
        "a" * 64,
    )
    assert "WHERE org = $1 AND created_by = $2" in made and made_args == ("acme", "user:ann")


# -- the copy pending ----------------------------------------------------------------------


def test_every_read_and_write_first_checks_the_copy() -> None:
    """Each public function but the copy's insert and the sweep's two first awaits
    `pg_copy.ready` (after its docstring)."""
    tree = ast.parse(inspect.getsource(pg_invites))
    guarded = {}
    for node in tree.body:
        if not isinstance(node, ast.AsyncFunctionDef) or node.name.startswith("_"):
            continue
        body = node.body[1:] if ast.get_docstring(node) else node.body
        guarded[node.name] = ast.unparse(body[0]).startswith("await pg_copy.ready(")
    assert guarded == {
        "put": True,
        "get": True,
        "open_on": True,
        "made_by": True,
        "copy_rows": False,
        "expire": False,
        "expired_age": False,
    }


async def test_a_user_erasure_refuses_while_the_copy_is_pending(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """`loom erasure-re-verify --resume` beside a booting server: the grant step fails
    and runs again, rather than taking the user off only the invitations copied so far."""
    monkeypatch.setattr(settings, "storage_authority", "postgres")
    monkeypatch.setattr(pg_copy, "_done", set())
    asked: list[str] = []

    async def require_copied(name: str) -> None:
        asked.append(name)
        raise pg_copy.CopyPending(name)

    def refuse(*_a: Any, **_k: Any) -> Any:
        raise AssertionError("a Postgres statement while the copy is pending")

    monkeypatch.setattr(pg_copy, "require_copied", require_copied)
    for name in ("fetch", "fetchrow", "fetchval", "execute", "transaction"):
        monkeypatch.setattr(pg, name, refuse)
    monkeypatch.setattr("server.core.ch.get_client", lambda: _Recorder(strict=True))
    with pytest.raises(pg_copy.CopyPending):
        await invites_app.forget_maker("acme", "user:ann")
    with pytest.raises(pg_copy.CopyPending):
        await invites.put(_invite())
    assert asked == [pg_invites.COPY_NAME, pg_invites.COPY_NAME]


# -- the identity retention worker ---------------------------------------------------------


async def test_the_sweep_deletes_a_week_past_expiry_from_its_cursor(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    sent: list[tuple[str, tuple[Any, ...]]] = []

    async def fetchrow(sql: str, *args: Any) -> Any:
        sent.append((sql, args))
        return (0, None)

    monkeypatch.setattr(pg, "fetchrow", fetchrow)
    (sweep,) = pg_retention_sweep.sweeps()
    assert (sweep.name, sweep.table) == ("expired_invites", "namespace_invites")
    after = datetime(2026, 1, 1, tzinfo=UTC)
    assert await sweep.delete(50, after) == (0, None)
    ((sql, args),) = sent
    assert "expires_at < now() - make_interval(days => 7)" in sql
    assert "expires_at >= coalesce($2::timestamptz, '-infinity')" in sql
    assert "ORDER BY expires_at LIMIT $1 FOR UPDATE SKIP LOCKED" in sql
    assert args == (50, after)
