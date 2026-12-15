"""The sign-in state section of docs/operations/sso.md states the key limit the
newest migration sets, its half, the count to read and the 30 days a session's key
lasts, refreshed or ended, and the ClickHouse-only known limit states the same
bound, so a change to any of them fails here until the others follow. Under the
Postgres authority it states the device starts' bound in place of the key limit."""

from __future__ import annotations

import re
import time
from pathlib import Path

from server.auth import oauth
from server.core.schema.journal import migration_number

ROOT = Path(__file__).resolve().parents[2]
MIGRATIONS = ROOT / "schemas" / "migrations"
SSO = ROOT / "docs" / "operations" / "sso.md"
LIMITS = ROOT / "docs" / "architecture" / "failure-and-recovery.md"
HEADING = "## Sign-in state"


def _section() -> str:
    text = SSO.read_text()
    assert HEADING in text, f"{SSO.name} has no section {HEADING!r}"
    body = text.split(HEADING + "\n", 1)[1]
    return body.split("\n## ", 1)[0]


def _key_limit() -> int:
    """The key limit of the newest migration that creates the table."""
    pattern = r"KeeperMap\('/loom/oauth_signin_state', (\d+)\)"
    files = sorted(MIGRATIONS.glob("*.sql"), key=lambda f: migration_number(f.name) or 0)
    found = [m for f in files for m in re.findall(pattern, f.read_text())]
    assert found, "no migration sets the KeeperMap key limit"
    return int(found[-1])


def test_the_section_states_the_limit_and_when_to_act() -> None:
    section = " ".join(_section().split())
    limit = _key_limit()
    assert f"{limit:,} keys" in section
    assert f"{limit // 2:,}" in section
    assert "SELECT count() FROM loom.oauth_signin_state" in section
    assert "`oauth_signin_state_full`" in section


def test_the_section_states_the_postgres_bound() -> None:
    from server.settings import Settings

    section = " ".join(_section().split())
    postgres = section.split("### Under the Postgres authority", 1)[1]
    default = Settings.model_fields["oauth_device_starts_per_window"].default
    assert f"`LOOM_OAUTH_DEVICE_STARTS_PER_WINDOW` ({default:,}) in 15 minutes" in postgres
    assert "429" in postgres and "`oauth_signin_state_full`" in postgres


def test_the_section_states_how_long_a_session_holds_its_key() -> None:
    days = oauth._REFRESH_TTL // 86400
    assert oauth._REFRESH_TTL == days * 86400
    # An ended session's key outlives the refresh window by less than a day.
    assert (oauth._ended_key_until() - int(time.time())) // 86400 == days
    assert f"{days} days after its last refresh or its end" in " ".join(_section().split())


def test_the_clickhouse_only_known_limit_states_the_bound() -> None:
    limits = " ".join(LIMITS.read_text().split())
    bullet = limits.split("**Sign-in state in a ClickHouse-only deployment**", 1)
    assert len(bullet) == 2, f"{LIMITS.name} lists no ClickHouse-only sign-in state limit"
    days = oauth._REFRESH_TTL // 86400
    assert (
        f"about {_key_limit():,} sessions signed in, refreshed or ended within {days} days"
        in (bullet[1].split(" - **", 1)[0])
    )
