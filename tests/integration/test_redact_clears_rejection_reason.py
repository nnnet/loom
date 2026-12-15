"""`memory.redact` clears the reason a version was rejected for with the version's text:
in `loom.memory` and in `loom.memory_versions`, and `memory.history` serves none. The
row stays `rejected`. Under the Postgres authority the heads and the revision journal,
which hold live memory there, are cleared too."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from typing import Any

import pytest

from server.memory.domain.redaction_lineage import REDACTED_VALUE
from tests.integration._resources import unique_org
from tests.integration.past_time_scenarios._harness import AGENT, Place, Store, insert_version
from tests.integration.test_pg_authority import pg_authority as pg_authority
from tests.integration.test_pg_authority import pg_conn as pg_conn

TEXT = "the travel budget is fifty thousand euros"
OTHER = "the travel budget is under review"
# A reviewer's reason is free text: each one quotes the value it rejects.
REASON = f"wrong: {TEXT}"
OTHER_REASON = f"also wrong: {OTHER}"
PLACE = Place("redact-reason", "reviewer")
KEY = "travel-budget"

Stored = dict[int, tuple[str, str, str, bool]]


def _stored(ch_client: Any, org: str) -> dict[str, Stored]:
    """Every stored row of `org` in the two version tables, as {version: (status,
    rejection reason, redaction reason, redacted)}. `loom.memory` is read without FINAL:
    a version a merge has not folded away is a stored row too."""
    columns = "version, status, rejection_reason, redaction_reason, redacted_at IS NOT NULL"
    statements = {
        "loom.memory": f"SELECT {columns} FROM loom.memory WHERE org = {{org:String}}",
        "loom.memory_versions": (
            f"SELECT {columns} FROM loom.memory_versions WHERE org = {{org:String}}"
        ),
    }
    return {
        table: {
            int(version): (status, reason, why, bool(redacted))
            for version, status, reason, why, redacted in ch_client.query(
                sql, parameters={"org": org}
            ).result_rows
        }
        for table, sql in statements.items()
    }


def _reasons(stored: dict[str, Stored]) -> dict[str, list[str]]:
    """The rejection reasons each table holds, in version order, empty ones left out."""
    return {
        table: [row[1] for _, row in sorted(rows.items()) if row[1]]
        for table, rows in stored.items()
    }


async def _authority_reasons(pg_conn: Any, org: str) -> dict[str, list[str]]:
    """The rejection reasons the org's heads and revision journal hold, in version order."""
    return {
        table: [
            row["reason"]
            for row in await pg_conn.fetch(
                f"SELECT {stored}->>'rejection_reason' AS reason FROM loom.{table} "
                f"WHERE org = $1 AND coalesce({stored}->>'rejection_reason', '') <> '' "
                "ORDER BY version",
                org,
            )
        ]
        for table, stored in (("memory_current", "row"), ("memory_journal", "payload->'row'"))
    }


async def _history(store: Store) -> dict[str, dict[str, Any]]:
    answer = await store.ok("memory.history", **store.key(PLACE, KEY))
    return {row["version_text"]: row for row in answer["rows"]}


def _rejected(history: dict[str, dict[str, Any]], value: str) -> dict[str, Any]:
    """The version that rejected `value`: the delete's copy of it is a tombstone."""
    return next(
        row
        for row in history.values()
        if row["status"] == "rejected" and not row["tombstoned_at"] and row["value"] == value
    )


async def test_a_redaction_clears_the_reason_of_the_rejection_it_reaches(
    control_plane_url: str, ch_client: Any
) -> None:
    """A key written, rejected with a reason that quotes its value, and deleted: the
    redaction of the first write reaches the rejection and the tombstone, which copy its
    text. No stored row then holds the reason, the rejection is still `rejected` and
    redacted, and `memory.history` serves no reason for it. Fails when either table keeps
    the reason on a redacted version or when the redaction changes a status."""
    store = Store(control_plane_url, unique_org("redact-reason"))
    wrote = await store.set(PLACE, KEY, TEXT)
    await store.ok("memory.reject", **store.key(PLACE, KEY), rejection_reason=REASON)
    # The live head is not redacted: the key is deleted first.
    await store.ok("memory.delete", **store.key(PLACE, KEY))
    rejected = _rejected(await _history(store), TEXT)
    assert rejected["rejection_reason"] == REASON, rejected
    held = _reasons(_stored(ch_client, store.org))
    # The rejection and the tombstone that copied it; a merge may have folded loom.memory.
    assert held["loom.memory_versions"] == [REASON, REASON], held
    assert REASON in held["loom.memory"], held

    named = {"memory_id": wrote["memory_id"], "version": str(wrote["version"])}
    redacted = await store.ok("memory.redact", **named, reason="quoted a figure")
    assert redacted["redacted"], redacted

    stored = _stored(ch_client, store.org)
    assert _reasons(stored) == {"loom.memory": [], "loom.memory_versions": []}, stored
    versions = stored["loom.memory_versions"]
    assert [(status, cleared) for status, _, _, cleared in map(versions.get, sorted(versions))] == [
        ("active", True),
        ("rejected", True),
        ("rejected", True),
    ], versions
    for row in stored["loom.memory"].values():
        assert row[3], stored

    history = await store.ok("memory.history", **store.key(PLACE, KEY))
    scrubbed = {row["version_text"]: row for row in history["rows"]}[rejected["version_text"]]
    assert scrubbed["redacted_at"] and scrubbed["status"] == "rejected", scrubbed
    assert scrubbed["rejection_reason"] is None, scrubbed


async def test_a_redaction_of_one_rejection_keeps_the_reason_of_another(
    control_plane_url: str, ch_client: Any
) -> None:
    """A key rejected twice, each time for other text and another reason. The redaction
    that names the first rejection clears that version's reason and leaves the second
    rejection its own, stored and served. The same call again rewrites the version it
    names: it carries the repeat's reason. Fails when the redaction of one version
    clears the reason of a version it does not redact, leaves the one it names, or when
    a repeat is a no-op."""
    store = Store(control_plane_url, unique_org("redact-reason"))
    wrote = await store.set(PLACE, KEY, TEXT)
    await store.ok("memory.reject", **store.key(PLACE, KEY), rejection_reason=REASON)
    await store.set(PLACE, KEY, OTHER)
    await store.ok("memory.reject", **store.key(PLACE, KEY), rejection_reason=OTHER_REASON)
    await store.ok("memory.delete", **store.key(PLACE, KEY))
    before = await _history(store)
    first, second = _rejected(before, TEXT), _rejected(before, OTHER)
    assert (first["rejection_reason"], second["rejection_reason"]) == (REASON, OTHER_REASON)

    named = {"memory_id": wrote["memory_id"], "version": first["version_text"]}
    redacted = await store.ok("memory.redact", **named, reason="quoted a figure")
    assert redacted["redacted"], redacted

    stored = _stored(ch_client, store.org)
    # The second rejection and the tombstone that copied it.
    assert _reasons(stored)["loom.memory_versions"] == [OTHER_REASON, OTHER_REASON], stored
    assert REASON not in _reasons(stored)["loom.memory"], stored
    version = int(first["version_text"])
    assert stored["loom.memory_versions"][version] == ("rejected", "", "quoted a figure|", True)
    after = await _history(store)
    scrubbed, kept = after[first["version_text"]], after[second["version_text"]]
    assert (scrubbed["status"], scrubbed["rejection_reason"]) == ("rejected", None), scrubbed
    assert scrubbed["redacted_at"] and scrubbed["value"] == "[REDACTED]", scrubbed
    assert (kept["value"], kept["rejection_reason"]) == (OTHER, OTHER_REASON), kept
    assert kept["redacted_at"] is None, kept

    again = await store.ok("memory.redact", **named, reason="named again")
    assert again["redacted"], again
    repeated = _stored(ch_client, store.org)["loom.memory_versions"]
    assert repeated[version] == ("rejected", "", "named again|", True), repeated


async def test_a_redaction_clears_the_reason_in_the_postgres_heads_and_journal(
    control_plane_url: str, pg_conn: Any
) -> None:
    """Under the Postgres authority the heads and the revision journal hold live memory:
    a redaction clears the reason of the versions it redacts in both and leaves the
    reason of the others. Fails when a redacted head or journal row keeps its reason,
    which no read of ClickHouse shows: its scrub is a statement of its own."""
    store = Store(control_plane_url, unique_org("redact-reason"))
    wrote = await store.set(PLACE, KEY, TEXT)
    await store.ok("memory.reject", **store.key(PLACE, KEY), rejection_reason=REASON)
    await store.set(PLACE, KEY, OTHER)
    await store.ok("memory.reject", **store.key(PLACE, KEY), rejection_reason=OTHER_REASON)
    await store.ok("memory.delete", **store.key(PLACE, KEY))
    history = await _history(store)
    first, second = _rejected(history, TEXT), _rejected(history, OTHER)
    assert await _authority_reasons(pg_conn, store.org) == {
        "memory_current": [OTHER_REASON],
        "memory_journal": [REASON, OTHER_REASON, OTHER_REASON],
    }

    named = {"memory_id": wrote["memory_id"], "version": first["version_text"]}
    assert (await store.ok("memory.redact", **named, reason="quoted a figure"))["redacted"]
    assert await _authority_reasons(pg_conn, store.org) == {
        "memory_current": [OTHER_REASON],
        "memory_journal": [OTHER_REASON, OTHER_REASON],
    }

    named["version"] = second["version_text"]
    assert (await store.ok("memory.redact", **named, reason="quoted a figure"))["redacted"]
    assert await _authority_reasons(pg_conn, store.org) == {
        "memory_current": [],
        "memory_journal": [],
    }


async def test_a_redacted_rejected_proposal_holds_no_reason(
    control_plane_url: str, ch_client: Any
) -> None:
    """A proposal a second person rejects through `memory.proposal_decide` stores the
    reviewer's reason on the rejected version. Once the proposal is redacted, no stored
    row holds the reason and the history lists the version as rejected with none. Fails
    when a decision's reason outlives the redaction of the proposal it was about."""
    store = Store(control_plane_url, unique_org("redact-reason"))
    filed = await store.ok(
        "memory.set", **store.key(PLACE, KEY), memory_type="semantic", value=TEXT, proposed=True
    )
    assert filed["status"] == "proposed", filed
    reviewer = store.token_for("second-reviewer", is_service_account=False)
    decided = await store.ok(
        "memory.proposal_decide",
        token=reviewer,
        namespace=PLACE.namespace,
        decision="reject",
        memory_keys=[KEY],
        approved_sha256={KEY: filed["content_sha256"]},
        reason=REASON,
    )
    assert decided["decided"] == 1, decided
    await store.ok("memory.delete", **store.key(PLACE, KEY))
    rejected = _rejected(await _history(store), TEXT)
    assert rejected["rejection_reason"] == REASON, rejected

    named = {"memory_id": filed["memory_id"], "version": str(filed["version"])}
    redacted = await store.ok("memory.redact", **named, reason="quoted a figure")
    assert redacted["redacted"], redacted

    stored = _stored(ch_client, store.org)
    assert _reasons(stored) == {"loom.memory": [], "loom.memory_versions": []}, stored
    answer = await store.ok("memory.history", **store.key(PLACE, KEY))
    scrubbed = {row["version_text"]: row for row in answer["rows"]}[rejected["version_text"]]
    assert (scrubbed["status"], scrubbed["rejection_reason"]) == ("rejected", None), scrubbed
    assert TEXT not in str(answer), answer


async def test_a_repeat_clears_a_reason_an_earlier_redaction_left(
    control_plane_url: str, ch_client: Any
) -> None:
    """A build one release behind redacts a version and leaves its rejection reason
    stored. The rows are written here as that build leaves them: a first write, the
    rejection and the tombstone that copy its text, all three redacted, the last two
    with their reason. The same redaction again clears both reasons: it names the first
    write and reaches the two copies, which a repeat otherwise leaves as they are. Fails
    when a repeat skips a redacted copy that still holds a reason."""
    store = Store(control_plane_url, unique_org("redact-reason"))
    if await store.authority() == "postgres":
        pytest.skip(
            "the rows are written to ClickHouse, which the Postgres authority does not read"
        )
    scope = {"org": store.org, "namespace": PLACE.namespace, "agent": AGENT}
    start = datetime.now(UTC) - timedelta(minutes=5)
    left = {
        "user_id": PLACE.user_id,
        "value": REDACTED_VALUE,
        "redacted_at": start.replace(microsecond=0, tzinfo=None),
        "redaction_reason": "first|",
    }
    rejection = {**left, "status": "rejected", "rejection_reason": REASON}
    first = insert_version(ch_client, scope, KEY, TEXT, start, **left)
    insert_version(ch_client, scope, KEY, TEXT, start + timedelta(seconds=10), **rejection)
    insert_version(
        ch_client,
        scope,
        KEY,
        TEXT,
        start + timedelta(seconds=20),
        **rejection,
        tombstoned_at=left["redacted_at"],
    )
    assert _reasons(_stored(ch_client, store.org))["loom.memory_versions"] == [REASON, REASON]
    memory_id = ch_client.query(
        "SELECT DISTINCT toString(memory_id) FROM loom.memory_versions WHERE org = {org:String}",
        parameters={"org": store.org},
    ).result_rows[0][0]

    named = {"memory_id": memory_id, "version": str(first)}
    redacted = await store.ok("memory.redact", **named, reason="named again")
    assert redacted["redacted"], redacted

    stored = _stored(ch_client, store.org)
    assert _reasons(stored) == {"loom.memory": [], "loom.memory_versions": []}, stored
    versions = stored["loom.memory_versions"]
    assert [versions[v][0] for v in sorted(versions)] == ["active", "rejected", "rejected"]
    assert TEXT not in str(await store.ok("memory.history", **store.key(PLACE, KEY)))
