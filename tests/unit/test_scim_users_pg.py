"""SCIM users under the Postgres authority (`server/auth/scim.py` over
`server/auth/pg_scim.py`): every read and write of `loom.scim_users` goes to Postgres and
sends ClickHouse no statement on it, every text is stored escaped and read back as written,
the person check and the export read the users there, `_held_by_another_inactive` reads the
accounts' emails in ClickHouse and the users in Postgres, the boot copies every row, and the
commands that read who SCIM deactivated refuse while the copy is pending. Under
ClickHouse-only the statements are main's and no Postgres statement is sent. The Postgres
statements run on a real Postgres in tests/integration/test_scim_users_pg.py; here `pg` is
faked."""

from __future__ import annotations

import time
from datetime import UTC, datetime
from typing import Any

import pytest

from server import boot
from server.auth import login, pg_scim, scim, scim_people
from server.cli import cell_scim, instance_export
from server.cli.instance_bundle import TransferRefused
from server.core import cell_ch, pg
from server.settings import settings

MOVED = "loom.scim_users"
NOW = datetime(2026, 1, 1, tzinfo=UTC)


class _Recorder:
    """A ClickHouse client that records each statement and answers from `answers`, the
    first whose marker is in the statement; `strict` fails a statement on the moved table."""

    def __init__(self, *, strict: bool, answers: dict[str, Any] | None = None) -> None:
        self.statements: list[str] = []
        self.params: list[Any] = []
        self.strict = strict
        self.answers = answers or {}

    def _note(self, sql: str, params: Any = None) -> Any:
        self.statements.append(sql)
        self.params.append(params)
        if self.strict:
            assert MOVED not in sql, sql
        return next((v for k, v in self.answers.items() if k in sql), None)

    async def query_one(self, sql: str, params: Any = None, **_: Any) -> Any:
        found = self._note(sql, params)
        return found[0] if isinstance(found, list) and found else found

    async def query_all(self, sql: str, params: Any = None, **_: Any) -> list[Any]:
        return list(self._note(sql, params) or [])

    async def insert(self, table: str, rows: list[dict[str, Any]], **_: Any) -> None:
        self._note(f"INSERT INTO {table}", rows)


class _Postgres:
    """`pg`'s statement functions: each statement and its arguments recorded, answered from
    `answers`, the first whose marker is in the statement."""

    def __init__(self) -> None:
        self.sent: list[tuple[str, tuple[Any, ...]]] = []
        self.answers: dict[str, Any] = {}

    def install(self, monkeypatch: pytest.MonkeyPatch) -> None:
        for name in ("fetch", "fetchrow", "fetchval", "execute"):
            monkeypatch.setattr(pg, name, getattr(self, name))

    def _answer(self, sql: str, args: tuple[Any, ...]) -> Any:
        self.sent.append((sql, args))
        answer = next((v for k, v in self.answers.items() if k in sql), None)
        if isinstance(answer, Exception):
            raise answer
        return answer

    async def fetch(self, sql: str, *args: Any) -> list[Any]:
        return list(self._answer(sql, args) or [])

    async def fetchrow(self, sql: str, *args: Any) -> Any:
        return self._answer(sql, args)

    async def fetchval(self, sql: str, *args: Any) -> Any:
        return self._answer(sql, args)

    async def execute(self, sql: str, *args: Any) -> str:
        self._answer(sql, args)
        return "OK"


@pytest.fixture
def no_postgres(monkeypatch: pytest.MonkeyPatch) -> _Recorder:
    """ClickHouse-only, with a recorder as the client: a Postgres statement fails the test."""
    monkeypatch.setattr(settings, "storage_authority", "clickhouse")

    def refuse(*_a: Any, **_k: Any) -> Any:
        raise AssertionError("a Postgres statement under ClickHouse-only")

    for name in ("fetch", "fetchrow", "fetchval", "execute", "transaction"):
        monkeypatch.setattr(pg, name, refuse)
    ch = _Recorder(strict=False, answers={"max(version)": {"v": 7}})
    monkeypatch.setattr("server.core.ch.get_client", lambda: ch)
    monkeypatch.setattr(scim, "get_client", lambda: ch)
    return ch


@pytest.fixture
def postgres(monkeypatch: pytest.MonkeyPatch) -> _Postgres:
    """The Postgres authority, with a strict ClickHouse recorder as every module's client."""
    monkeypatch.setattr(settings, "storage_authority", "postgres")
    ch = _Recorder(strict=True)
    monkeypatch.setattr("server.core.ch.get_client", lambda: ch)
    monkeypatch.setattr(scim, "get_client", lambda: ch)
    fake = _Postgres()
    fake.install(monkeypatch)
    return fake


def _user(email: str, **row: Any) -> dict[str, Any]:
    """A SCIM user's row as `scim` holds it."""
    return {
        "id": scim.user_id(email),
        "user_name": email,
        "email": email,
        "emails": "[]",
        "addresses": [],
        "work_addresses": [],
        "active": 1,
        "deleted": 0,
        "subjects": [],
        "created_at": NOW,
        "updated_at": NOW,
        **row,
    }


def _stored(email: str, **row: Any) -> dict[str, Any]:
    """`_user` as Postgres returns it: every text escaped."""
    user = _user(email, **row)
    for name in ("user_name", "email", "emails"):
        user[name] = pg.escape_text(user[name])
    for name in ("addresses", "work_addresses", "subjects"):
        user[name] = [pg.escape_text(v) for v in user[name]]
    return user


def _decision() -> scim_people._Decision:
    # Org '-' reads no account: the person's own email is the one checked.
    return scim_people._Decision("-", "alice@x.io", "alice@x.io", time.monotonic() + 30)


# -- ClickHouse-only keeps its statements ---------------------------------------------------

# Main's statements for the drive below, in order.
_MAIN = [
    "SELECT * FROM loom.scim_users FINAL "
    "WHERE lowerUTF8(user_name) = lowerUTF8({n:String}) AND deleted = 0 LIMIT 1",
    "SELECT count() AS n FROM loom.scim_users FINAL WHERE deleted = 0",
    "\n        SELECT * FROM loom.scim_users FINAL WHERE deleted = 0\n"
    "        ORDER BY user_name LIMIT {count:UInt32} OFFSET {skip:UInt32}\n        ",
    "SELECT count() AS n FROM loom.scim_users FINAL WHERE deleted = 0 "
    "AND has(work_addresses, {a:String})",
    "\n        SELECT * FROM loom.scim_users FINAL WHERE deleted = 0 "
    "AND has(work_addresses, {a:String})\n"
    "        ORDER BY user_name LIMIT {count:UInt32} OFFSET {skip:UInt32}\n        ",
    "SELECT 1 AS x FROM loom.scim_users FINAL WHERE id IN {ids:Array(String)} "
    "AND active = 0 LIMIT 1",
    "SELECT DISTINCT arrayJoin(arrayIntersect(subjects, {subjects:Array(String)})) "
    "AS subject FROM loom.scim_users FINAL "
    "WHERE deleted AND hasAny(subjects, {subjects:Array(String)})",
    "SELECT * FROM loom.scim_users FINAL WHERE id = {id:String}",
    """
            SELECT 1 AS x FROM loom.scim_users FINAL
            WHERE active = 0 AND id != {id:String} AND email IN (
                SELECT contact_email FROM loom.namespaces FINAL
                WHERE owner_email = {s:String} AND active = 1
                  AND (password_hash = '' OR (org, namespace, contact_email) IN (
                      SELECT org, namespace, email FROM loom.sso_links FINAL
                      WHERE linked = 1
                  ))
            )
            LIMIT 1
            """,
    "SELECT greatest(toUInt64(toUnixTimestamp64Nano(now64(9))), max(version) + 1) AS v "
    "FROM loom.scim_users WHERE id = {k0:String}",
    "INSERT INTO loom.scim_users",
    """SELECT id, active, deleted FROM loom.scim_users FINAL
               WHERE id IN {ids:Array(String)} LIMIT 1024""",
    """SELECT groupUniqArray(1025)(address) AS qualified FROM (
                SELECT arrayJoin(arrayIntersect(work_addresses, {missing:Array(String)})) AS address
                FROM loom.scim_users FINAL WHERE id IN {ids:Array(String)}
                  AND active = 1 AND deleted = 0 AND email IN {witnesses:Array(String)}
            ) LIMIT 1""",
    "SELECT id FROM loom.scim_users FINAL WHERE id IN {ids:Array(String)} AND active = 0",
]


async def test_clickhouse_only_sends_mains_statements_and_no_postgres_one(
    no_postgres: _Recorder,
) -> None:
    no_postgres.answers["groupUniqArray"] = {"qualified": []}
    await scim.find(" Alice@X.io ")
    await scim.page(1, 10)
    await scim.page(2, 10, email="Alice@X.io", work=True)
    await scim.any_deactivated(["alice@x.io"])
    await scim.deleted_subjects(["bob"])
    await scim._row(scim.user_id("alice@x.io"))
    await scim._held_by_another_inactive("uid-1", "bob")
    await scim._write(_user("alice@x.io", emails='[{"value": "Alice@X.io", "type": "work"}]'))
    assert await _decision().person_refused("alice@x.io")
    await instance_export._deactivated(no_postgres, [scim.user_id("alice@x.io")])
    assert no_postgres.statements == _MAIN
    written = no_postgres.params[_MAIN.index("INSERT INTO loom.scim_users")][0]
    assert written["version"] == 7 and written["work_addresses"] == ["alice@x.io"]
    assert set(written) == set(scim.COLUMNS)
    await scim.require_copied()  # reads no copy marker


# -- the Postgres authority ----------------------------------------------------------------


async def test_every_read_and_write_goes_to_postgres(postgres: _Postgres) -> None:
    alice = scim.user_id("alice@x.io")
    postgres.answers["FROM loom.scim_users WHERE org = $1 AND id = $2"] = _stored("alice@x.io")
    postgres.answers["lower(user_name) = lower($2)"] = _stored("alice@x.io")
    postgres.answers["SELECT count(*) FROM loom.scim_users"] = 1
    postgres.answers["ORDER BY user_name, id"] = [_stored("alice@x.io")]
    postgres.answers["SELECT DISTINCT s FROM"] = [{"s": "bob"}]
    postgres.answers["SELECT EXISTS"] = True
    assert (await scim.get(alice) or {})["email"] == "alice@x.io"
    assert (await scim.find(" Alice@X.io ") or {})["id"] == alice
    assert await scim.page(3, 10, email=" Alice@X.io ", work=True) == (1, [_user("alice@x.io")])
    assert await scim.page(1, 5) == (1, [_user("alice@x.io")])
    assert await scim.any_deactivated(["alice@x.io"])
    assert await scim.deleted_subjects(["bob", "carol", "bob"]) == {"bob"}
    sent = [(sql, args) for sql, args in postgres.sent]
    by_id, folded, count, page, count_all, page_all, deactivated, deleted = sent
    assert by_id[1] == ("", alice)
    assert "NOT deleted" in folded[0] and folded[1] == ("", "Alice@X.io")
    # The work entries' addresses, on their GIN index; the offset is startIndex less one.
    assert "work_addresses @> ARRAY[$2]::text[]" in count[0] and count[1] == ("", "alice@x.io")
    assert page[1] == ("", "alice@x.io", 10, 2) and "addresses @>" not in count_all[0]
    assert page_all[1] == ("", 5, 0)
    assert "NOT active" in deactivated[0] and deactivated[1] == ("", [alice])
    assert deleted[1] == ("", ["bob", "carol"])


async def test_a_write_stores_every_text_escaped_and_reads_it_back_as_written(
    postgres: _Postgres,
) -> None:
    created = datetime(2025, 6, 1, tzinfo=UTC)
    postgres.answers["INSERT INTO loom.scim_users"] = {"created_at": created, "updated_at": NOW}
    row = _user(
        "bob\x00@x.io",
        user_name="Bob\ud800",
        emails='[{"value": "Bob\\u0000@x.io", "type": "work"}]',
        subjects=["bob\x00", "sa:\x01"],
        active=0,
    )
    await scim._write(row)
    ((sql, args),) = postgres.sent
    assert "ON CONFLICT (org, id) DO UPDATE" in sql and "created_at = " not in sql
    org, uid, user_name, email, emails, addresses, work, subjects, active, deleted = args
    assert (org, uid, active, deleted) == ("", row["id"], False, False)
    assert user_name == pg.escape_text("Bob\ud800") and email == pg.escape_text("bob\x00@x.io")
    assert addresses == work == [pg.escape_text("bob\x00@x.io")]
    assert subjects == [pg.escape_text("bob\x00"), pg.escape_text("sa:\x01")]
    assert not pg.unstorable([user_name, email, emails, addresses, subjects])
    # The row as stored: the times are Postgres's, and no ClickHouse version.
    assert row["created_at"] == created and row["updated_at"] == NOW and "version" not in row
    postgres.answers["FROM loom.scim_users WHERE org = $1 AND id = $2"] = _stored(
        "bob\x00@x.io", user_name="Bob\ud800", subjects=["bob\x00", "sa:\x01"]
    )
    read = await scim._row(row["id"])
    assert read is not None and read["user_name"] == "Bob\ud800"
    assert read["email"] == "bob\x00@x.io" and read["subjects"] == ["bob\x00", "sa:\x01"]


async def test_a_push_that_changes_nothing_writes_nothing(postgres: _Postgres) -> None:
    postgres.answers["INSERT INTO loom.scim_users"] = {"created_at": NOW, "updated_at": NOW}
    stored = _user("alice@x.io")
    await scim._write_audited(stored, dict(stored))
    assert postgres.sent == []
    await scim._write_audited(stored, {**stored, "active": 0})
    assert [sql for sql, _ in postgres.sent if "INSERT INTO loom.scim_users" in sql]


async def test_a_lookup_escapes_its_parameters(postgres: _Postgres) -> None:
    await scim.find("Al\x00ice")
    await scim.page(1, 1, email="a\ud800@x.io")
    await scim.deleted_subjects(["b\x00ob"])
    assert await scim.get("not\x00an-id") is None  # an id from the path: no statement
    params = [args for _, args in postgres.sent]
    assert params[0][1] == pg.escape_text("Al\x00ice")
    assert params[1][1] == pg.escape_text("a\ud800@x.io")
    assert params[3][1] == [pg.escape_text("b\x00ob")]
    assert len(params) == 4
    assert not pg.unstorable([list(p) for p in params])


async def test_a_failed_deactivation_read_refuses_the_sign_in(postgres: _Postgres) -> None:
    postgres.answers["SELECT EXISTS"] = pg.PostgresUnavailableError("down")
    with pytest.raises(login.SignInUnavailable):
        await scim.any_deactivated(["alice@x.io"])


async def test_another_inactive_user_is_read_in_postgres_from_the_accounts_emails(
    postgres: _Postgres, monkeypatch: pytest.MonkeyPatch
) -> None:
    ch = _Recorder(strict=True, answers={"SELECT DISTINCT contact_email": []})
    monkeypatch.setattr(scim, "get_client", lambda: ch)
    assert not await scim._held_by_another_inactive("uid-1", "bob")
    assert postgres.sent == []  # no account reaches bob: nothing to ask Postgres
    ch.answers["SELECT DISTINCT contact_email"] = [{"contact_email": "Bob\x00@x.io"}]
    postgres.answers["SELECT EXISTS"] = True
    assert await scim._held_by_another_inactive("uid-1", "bob")
    assert ch.statements == [scim._REACHING, scim._REACHING]
    assert ch.params == [{"s": "bob"}, {"s": "bob"}]
    ((sql, args),) = postgres.sent
    assert "NOT active AND id <> $2 AND email = ANY($3::text[])" in sql
    assert args == ("", "uid-1", [pg.escape_text("Bob\x00@x.io")])


@pytest.mark.parametrize(
    "state,refused",
    [
        ({"active": 1, "deleted": 0}, False),
        ({"active": 0, "deleted": 0}, True),
        ({"active": 1, "deleted": 1}, True),
        (None, True),
    ],
)
async def test_the_person_check_reads_the_users_in_postgres(
    postgres: _Postgres, state: dict[str, Any] | None, refused: bool
) -> None:
    alice = scim.user_id("alice@x.io")
    postgres.answers["SELECT id, active"] = [] if state is None else [{"id": alice, **state}]
    assert await _decision().person_refused("alice@x.io") is refused
    assert postgres.sent[0][1] == ("", [alice], 1024)
    if state is None:  # missing: a live user's work entry may name the address
        sql, args = postgres.sent[1]
        assert "unnest(work_addresses)" in sql and args == (
            "",
            [alice],
            ["alice@x.io"],
            ["alice@x.io"],
            1025,
        )


async def test_a_missing_person_is_qualified_by_a_live_users_work_entry(
    postgres: _Postgres,
) -> None:
    postgres.answers["SELECT id, active"] = []
    postgres.answers["unnest(work_addresses)"] = [{"a": pg.escape_text("alice@x.io")}]
    assert not await _decision().person_refused("alice@x.io")


async def test_the_export_reads_who_scim_deactivated_from_postgres(
    postgres: _Postgres, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(instance_export, "PG_PAGE", 2)
    ids = ["a", "b", "c"]
    postgres.answers["AND NOT active"] = [{"id": "b"}]
    assert await instance_export._deactivated(_Recorder(strict=True), ids) == ["b", "b"]
    assert [args for _, args in postgres.sent] == [("", ["a", "b"]), ("", ["c"])]


async def test_the_export_and_the_scim_check_refuse_while_the_copy_is_pending(
    postgres: _Postgres, monkeypatch: pytest.MonkeyPatch
) -> None:
    postgres.answers["FROM loom.pg_copies"] = False
    with pytest.raises(TransferRefused, match="loom.scim_users"):
        await instance_export.revocations(_Recorder(strict=True), ["alice@x.io"])

    async def no_refusal() -> None:
        return None

    monkeypatch.setattr(cell_scim, "required", lambda *_: True)
    monkeypatch.setattr(cell_scim.revocation, "copy_pending", no_refusal)
    client = _Recorder(strict=True)
    monkeypatch.setattr(cell_scim.ch, "get_client", lambda: client)
    with pytest.raises(cell_ch.Refused) as refused:
        await cell_scim.check(client, None, {}, (None, None), seconds=5.0)
    assert "loom.scim_users" in str(refused.value)
    assert [args for sql, args in postgres.sent if "pg_copies" in sql] == [("scim_users",)] * 2


# -- the copy at the upgrade's boot ----------------------------------------------------------


def test_the_boot_copies_the_scim_users() -> None:
    assert {c.name: c for c in boot.table_copies()}["scim_users"] is scim.COPY
    assert scim.COPY.after_copy is None


async def test_the_copy_reads_every_row_in_id_order() -> None:
    ch = _Recorder(strict=False)
    await scim._copy_page(ch, None, 5)
    await scim._copy_page(ch, "6f1c", 5)
    assert (
        ch.statements
        == [
            "SELECT * FROM loom.scim_users FINAL WHERE id > {after:String} "
            "ORDER BY id LIMIT {limit:UInt32}"
        ]
        * 2
    )
    assert ch.params == [{"after": "", "limit": 5}, {"after": "6f1c", "limit": 5}]
    assert scim.COPY.key({"id": "6f1c"}) == "6f1c"


class _Conn:
    """A copy's connection: records each statement and its arguments, and finds `held` of
    a page's users stored (all of them by default)."""

    def __init__(self, held: int | None = None) -> None:
        self.sent: list[tuple[str, tuple[Any, ...]]] = []
        self.held = held

    async def execute(self, sql: str, *args: Any) -> None:
        self.sent.append((sql, args))

    async def fetchval(self, sql: str, *args: Any) -> int:
        self.sent.append((sql, args))
        return len(args[1]) if self.held is None else self.held


async def test_the_copy_keeps_every_row_under_the_cells_org_with_its_text_escaped() -> None:
    naive = datetime(2026, 1, 1)
    page = [
        {
            **_user("bob\x00@x.io", user_name="Bob\ud800", subjects=["bob\x00"], active=0),
            "created_at": naive,
            "updated_at": naive,
            "version": 9,
        },
        {**_user("carol@x.io", deleted=1, active=0), "version": 3},
    ]
    conn = _Conn()
    await pg_scim.copy_rows(conn, page)
    (sql, (rows,)), (counted, args) = conn.sent
    assert (
        "jsonb_populate_recordset(NULL::loom.scim_users" in sql and "ON CONFLICT DO NOTHING" in sql
    )
    assert "count(*)" in counted and args == ("", sorted(r["id"] for r in page))
    assert [r["org"] for r in rows] == ["", ""] and "version" not in rows[0]
    bob, carol = rows
    assert bob["user_name"] == pg.escape_text("Bob\ud800")
    assert bob["email"] == pg.escape_text("bob\x00@x.io")
    assert bob["subjects"] == [pg.escape_text("bob\x00")]
    assert (bob["active"], bob["deleted"], carol["deleted"]) == (False, False, True)
    assert bob["created_at"] == "2026-01-01T00:00:00+00:00"
    assert not pg.unstorable([list(r.values()) for r in rows])
    await pg_scim.copy_rows(conn, [])
    assert len(conn.sent) == 2
    # A page Postgres did not keep whole stops the boot.
    with pytest.raises(RuntimeError, match="stored 1 of a page's 2 users"):
        await pg_scim.copy_rows(_Conn(held=1), page)
