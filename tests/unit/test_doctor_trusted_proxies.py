"""The `trusted_proxies` doctor line: a default setting behind one balancer address."""

from __future__ import annotations

from collections.abc import Sequence
from types import SimpleNamespace

import pytest

from server.auth.attempts import _digest
from server.cli import doctor


def _rows(n: int, top_n: int, top: str) -> list[dict[str, object]]:
    return [{"n": str(n), "top_n": str(top_n), "top": top}]


def test_warns_when_every_attempt_comes_from_one_non_loopback_address(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    seen: dict[str, object] = {}

    def query(_s: object, sql: str, params: dict[str, object]) -> list[dict[str, object]]:
        seen.update(sql=sql, params=params)
        return _rows(40, 40, _digest("10.0.3.7"))

    monkeypatch.setattr(doctor, "_doctor_ch_query", query)
    name, grade, detail = doctor._doctor_trusted_proxies_check(
        SimpleNamespace(trusted_proxies="127.0.0.1")
    )
    assert (name, grade) == ("trusted_proxies", doctor.WARN)
    assert "LOOM_TRUSTED_PROXIES" in detail
    assert "loom.auth_attempts" in str(seen["sql"]) and "toIntervalHour(24)" in str(seen["sql"])
    assert seen["params"] == {"kinds": ["login.address", "signup.human", "signup.agent"]}


@pytest.mark.parametrize(
    ("trusted", "rows"),
    [
        ("10.0.0.0/8", _rows(40, 40, "a" * 64)),  # set: nothing to read
        ("127.0.0.1", _rows(40, 40, _digest("127.0.0.1"))),  # a local dev stack
        ("127.0.0.1", _rows(40, 30, "a" * 64)),  # several addresses
        ("127.0.0.1", _rows(5, 5, "a" * 64)),  # too few to judge
        ("127.0.0.1", []),
    ],
)
def test_passes_otherwise(
    monkeypatch: pytest.MonkeyPatch, trusted: str, rows: list[dict[str, object]]
) -> None:
    monkeypatch.setattr(doctor, "_doctor_ch_query", lambda *_: rows)
    name, grade, _ = doctor._doctor_trusted_proxies_check(SimpleNamespace(trusted_proxies=trusted))
    assert (name, grade) == ("trusted_proxies", doctor.PASS)


def test_read_failure_warns(monkeypatch: pytest.MonkeyPatch) -> None:
    def boom(*_: object) -> list[dict[str, object]]:
        raise RuntimeError("down")

    monkeypatch.setattr(doctor, "_doctor_ch_query", boom)
    line = doctor._doctor_trusted_proxies_check(SimpleNamespace(trusted_proxies="127.0.0.1"))
    assert line[1] == doctor.WARN and "could not read" in line[2]


def test_skipped_line_is_listed_when_clickhouse_is_down() -> None:
    names = [n for n, _, _ in doctor._doctor_ch_read_checks(None)]
    assert "trusted_proxies" in names


# -- under the Postgres authority ----------------------------------------------------------


def _postgres(
    monkeypatch: pytest.MonkeyPatch, spread: tuple[int, str, bool] | Exception
) -> list[str]:
    """The Postgres line's read answering `spread`; ClickHouse's read refuses."""
    from server.auth import pg_attempts
    from server.core import pg

    seen: list[str] = []

    async def address_spread(
        _conn: object, kinds: Sequence[str], cap: int
    ) -> tuple[int, str, bool]:
        seen.append(f"{list(kinds)} {cap}")
        if isinstance(spread, Exception):
            raise spread
        return spread

    class _Session:
        async def __aenter__(self) -> object:
            return object()

        async def __aexit__(self, *_: object) -> None:
            return None

    class _Client:
        async def connect(self) -> None:
            return None

    async def checked(_ch: object) -> None:
        return None

    async def disconnect(_ch: object) -> None:
        return None

    from server.cli import _ch
    from server.core import ch, pg_profile

    monkeypatch.setattr(pg, "enabled", lambda: True)
    monkeypatch.setattr(pg, "dedicated", lambda **_: _Session())
    monkeypatch.setattr(pg_attempts, "address_spread", address_spread)
    monkeypatch.setattr(ch, "get_client", _Client)
    monkeypatch.setattr(pg_profile, "check_configured", checked)
    monkeypatch.setattr(_ch, "disconnect", disconnect)
    monkeypatch.setattr(doctor, "_doctor_ch_query", lambda *_: pytest.fail("read ClickHouse"))
    return seen


def test_under_postgres_one_address_in_the_last_hour_warns(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    seen = _postgres(monkeypatch, (40, _digest("10.0.3.7"), False))
    name, grade, detail = doctor._doctor_trusted_proxies_check(
        SimpleNamespace(trusted_proxies="127.0.0.1")
    )
    assert (name, grade) == ("trusted_proxies", doctor.WARN)
    assert "last hour" in detail and "LOOM_TRUSTED_PROXIES" in detail
    assert seen == ["['login.address', 'signup.human', 'signup.agent'] 1000"]


@pytest.mark.parametrize(
    "spread",
    [
        (40, "a" * 64, True),  # another address
        (40, _digest("127.0.0.1"), False),  # a local dev stack
        (5, "a" * 64, False),  # too few to judge
        (0, "", False),
    ],
)
def test_under_postgres_passes_otherwise(
    monkeypatch: pytest.MonkeyPatch, spread: tuple[int, str, bool]
) -> None:
    _postgres(monkeypatch, spread)
    line = doctor._doctor_trusted_proxies_check(SimpleNamespace(trusted_proxies="127.0.0.1"))
    assert line[:2] == ("trusted_proxies", doctor.PASS)


def test_under_postgres_a_read_failure_warns(monkeypatch: pytest.MonkeyPatch) -> None:
    _postgres(monkeypatch, ConnectionError("down"))
    line = doctor._doctor_trusted_proxies_check(SimpleNamespace(trusted_proxies="127.0.0.1"))
    assert line[1] == doctor.WARN and "could not read loom.auth_attempts in Postgres" in line[2]
