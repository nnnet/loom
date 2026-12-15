"""The learnings queue's Postgres erasure step, `pg_learnings.delete`
(server/erasure/store/steps_pg.py), against a Postgres database of the test's own
(LOOM_PG_DSN): a namespace's and a user's erasure leave no row the census counts, a user's
supporter pages take their candidates' support counts down and remove the rules they
leave unbacked, a row committed behind a page's read is counted and taken by the step's
next run, the failover guard counts what the step would delete that was written after an
erasure, and each read the step sends reaches its rows through an index. The drafts whose
report is gone are checked against ClickHouse's `loom.knowledge_reports` (LOOM_CH_HOST)."""

from __future__ import annotations

import json
from collections.abc import AsyncIterator
from typing import Any
from uuid import UUID

import pytest

from server.core import pg
from server.erasure.store import steps_pg
from server.settings import settings
from tests.integration._in_process import stores
from tests.integration._pg_database import own_database
from tests.integration._resources import unique_org

pytestmark = pytest.mark.asyncio

ORG = "o"
TABLES = ("pg:loom.learning_candidates", "pg:loom.learning_supporters")


@pytest.fixture
async def admin(monkeypatch: pytest.MonkeyPatch) -> AsyncIterator[Any]:
    """The server's Postgres pool on a migrated database of this test's own, and an admin
    connection to it."""
    import asyncpg

    async with own_database() as dsn:
        monkeypatch.setattr(settings, "storage_authority", "postgres")
        monkeypatch.setattr(settings, "pg_dsn", dsn)
        monkeypatch.setattr(pg, "_expected", None)
        conn = await asyncpg.connect(dsn)
        try:
            yield conn
        finally:
            await conn.close()
            await pg.close_pool()


async def _candidate(conn: Any, org: str, ns: str, cid: int, **cols: Any) -> None:
    row = {
        "memory_key": "k",
        "memory_type": "rule",
        "proposed_value": '"rule"',
        "status": "pending",
        "version": 1,
        "source_kind": "assistant_turn",
        **cols,
    }
    names = ", ".join(row)
    values = ", ".join(f"${i + 4}" for i in range(len(row)))
    await conn.execute(
        f"INSERT INTO loom.learning_candidates (org, namespace, candidate_id, proposed_at, "
        f"{names}) VALUES ($1, $2, $3, now(), {values})",
        org,
        ns,
        UUID(int=cid),
        *row.values(),
    )


async def _supporter(
    conn: Any,
    ns: str,
    cid: int,
    user: str,
    session: str,
    actor: str,
    confidence: float,
    org: str = ORG,
) -> None:
    await conn.execute(
        "INSERT INTO loom.learning_supporters (org, namespace, candidate_id, user_id, "
        "session_id, actor, confidence, asked, said) VALUES ($1, $2, $3, $4, $5, $6, $7, "
        "'asked', 'said')",
        org,
        ns,
        UUID(int=cid),
        user,
        session,
        actor,
        confidence,
    )


async def _seed(conn: Any, ns: str, candidates: int, supporters: int) -> None:
    """Rows with random keys, as many as asked, in one namespace."""
    await conn.execute(
        "INSERT INTO loom.learning_candidates (org, namespace, candidate_id, memory_key, "
        "memory_type, proposed_value, status, proposed_at, version, source_kind) "
        "SELECT $1, $2, gen_random_uuid(), 'k' || i, 'rule', 'v', 'pending', now(), 1, "
        "'assistant_turn' FROM generate_series(1, $3) AS i",
        ORG,
        ns,
        candidates,
    )
    await conn.execute(
        "INSERT INTO loom.learning_supporters (org, namespace, candidate_id, user_id, "
        "session_id, confidence, asked, said) SELECT $1, $2, gen_random_uuid(), "
        "'u' || (i % 7), 's' || i, 0.5, 'q', 'a' FROM generate_series(1, $3) AS i",
        ORG,
        ns,
        supporters,
    )


async def _count(conn: Any, table: str, ns: str) -> int:
    return int(
        await conn.fetchval(
            f"SELECT count(*) FROM loom.{table} WHERE org = $1 AND namespace = $2", ORG, ns
        )
    )


async def test_a_namespace_erasure_walks_both_tables_to_zero_and_keeps_the_others(
    admin: Any,
) -> None:
    await _seed(admin, "a", 1234, 2345)
    await _seed(admin, "b", 10, 10)
    await _candidate(admin, ORG, "c", 1)
    assert await steps_pg.pg_holds_namespace(ORG, "c")

    assert await steps_pg.delete_pg_learnings_by_namespace(ORG, ["a", "c"]) == 1234 + 2345 + 1

    residue = await steps_pg.pg_residue(ORG, "namespace", ["a", "c"])
    assert {t: residue[t] for t in TABLES} == dict.fromkeys(TABLES, 0)
    assert not await steps_pg.pg_holds_namespace(ORG, "c")
    assert await _count(admin, "learning_candidates", "b") == 10
    assert await _count(admin, "learning_supporters", "b") == 10


async def test_a_row_committed_behind_a_read_is_counted_and_the_next_run_takes_it(
    admin: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A filing that commits a key the walk has passed is left to the census, which runs
    the step again; that run starts from the namespace's first key."""
    await _seed(admin, "a", 1500, 0)
    lock = steps_pg._lock_learnings
    behind: list[int] = []

    async def _lock_after_a_filing(conn: Any, org: str) -> None:
        if not behind:
            # Before the lowest key: the first page's read has passed it.
            await _candidate(admin, ORG, "a", 0)
            behind.append(0)
        await lock(conn, org)

    monkeypatch.setattr(steps_pg, "_lock_learnings", _lock_after_a_filing)
    assert await steps_pg.delete_pg_learnings_by_namespace(ORG, "a") == 1500
    residue = await steps_pg.pg_residue(ORG, "namespace", ["a"])
    assert residue["pg:loom.learning_candidates"] == 1

    assert await steps_pg.delete_pg_learnings_by_namespace(ORG, "a") == 1
    residue = await steps_pg.pg_residue(ORG, "namespace", ["a"])
    assert residue["pg:loom.learning_candidates"] == 0


async def _candidate_row(conn: Any, cid: int) -> dict[str, Any] | None:
    row = await conn.fetchrow(
        "SELECT * FROM loom.learning_candidates WHERE org = $1 AND candidate_id = $2",
        ORG,
        UUID(int=cid),
    )
    return None if row is None else dict(row)


# Every candidate's support counts as the aggregate of its supporter rows, the invariant
# the writers keep: set from it, or read against it.
_AGGREGATE = """
SELECT c.candidate_id, count(s.*)::int AS sessions, count(DISTINCT s.user_id)::int AS users,
    count(DISTINCT s.actor)::int AS writers, coalesce(sum(s.confidence), 0) AS confidence
FROM loom.learning_candidates c LEFT JOIN loom.learning_supporters s
    ON (s.org, s.namespace, s.candidate_id) = (c.org, c.namespace, c.candidate_id)
WHERE c.org = $1 GROUP BY c.candidate_id
"""


async def _counted(conn: Any) -> dict[int, tuple[int, int, int, float]]:
    rows = await conn.fetch(
        "SELECT candidate_id, support_users, support_sessions, support_writers, "
        "support_confidence FROM loom.learning_candidates WHERE org = $1",
        ORG,
    )
    return {r[0].int: (r[1], r[2], r[3], round(r[4], 6)) for r in rows}


async def _aggregated(conn: Any) -> dict[int, tuple[int, int, int, float]]:
    rows = await conn.fetch(_AGGREGATE, ORG)
    return {
        r["candidate_id"].int: (r["users"], r["sessions"], r["writers"], round(r["confidence"], 6))
        for r in rows
    }


async def test_a_user_erasure_takes_the_support_down_and_the_rules_left_unbacked(
    admin: Any,
) -> None:
    """The user's supporter pages: a rule another person still backs keeps its row with
    its counts lowered to what its rows still hold, a pending rule only the user backed is
    deleted, and a decided one keeps its decision, reason, rationale and evidence with its
    rule blanked."""
    # Backed by u1 in two sessions and by u2, all through one writer.
    await _candidate(admin, ORG, "a", 1)
    for session, confidence in (("s1", 0.5), ("s2", 0.25)):
        await _supporter(admin, "a", 1, "u1", session, "w1", confidence)
    await _supporter(admin, "a", 1, "u2", "s3", "w1", 0.75)
    # Only u1's: pending, then decided.
    await _candidate(admin, ORG, "a", 2)
    await _supporter(admin, "a", 2, "u1", "s1", "w1", 0.5)
    decided = {
        "status": "rejected",
        "version": 4,
        "rationale": "why",
        "decision_reason": "rewritten:fact-1",
        "evidence": json.dumps({"turns": 2}),
    }
    await _candidate(admin, ORG, "a", 3, **decided)
    await _supporter(admin, "a", 3, "u1", "s1", "w1", 0.5)
    # u1 through writer w2 and u2 through w1; then 1,200 sessions of u1, which span two
    # pages, beside one of u2.
    await _candidate(admin, ORG, "b", 4)
    await _supporter(admin, "b", 4, "u1", "s1", "w2", 0.5)
    await _supporter(admin, "b", 4, "u2", "s2", "w1", 0.5)
    await _candidate(admin, ORG, "b", 5)
    await admin.execute(
        "INSERT INTO loom.learning_supporters (org, namespace, candidate_id, user_id, "
        "session_id, actor, confidence, asked, said) SELECT $1, 'b', $2, 'u1', "
        "'s' || lpad(i::text, 5, '0'), 'w1', 0.5, 'q', 'a' FROM generate_series(1, 1200) AS i",
        ORG,
        UUID(int=5),
    )
    await _supporter(admin, "b", 5, "u2", "t", "w1", 0.5)
    await admin.execute(
        f"WITH a AS ({_AGGREGATE}) UPDATE loom.learning_candidates c SET "
        "support_users = a.users, support_sessions = a.sessions, "
        "support_writers = a.writers, support_confidence = a.confidence "
        "FROM a WHERE c.candidate_id = a.candidate_id",
        ORG,
    )

    removed = await steps_pg.delete_pg_learnings_by_user(ORG, "u1")
    assert removed == 1205 + 2  # u1's supporter rows, then the two unbacked rules

    counted = await _counted(admin)
    assert counted == await _aggregated(admin)
    assert counted == {
        1: (1, 1, 1, 0.75),
        3: (0, 0, 0, 0.0),
        4: (1, 1, 1, 0.5),
        5: (1, 1, 1, 0.5),
    }
    blanked = await _candidate_row(admin, 3)
    assert blanked is not None
    assert (blanked["proposed_value"], blanked["version"]) == ("", 5)
    assert {k: blanked[k] for k in decided if k != "version"} == {
        k: v for k, v in decided.items() if k != "version"
    }
    assert (await _candidate_row(admin, 1) or {})["proposed_value"] == '"rule"'
    residue = await steps_pg.pg_residue(ORG, "user_id", "u1")
    assert {t: residue[t] for t in TABLES} == dict.fromkeys(TABLES, 0)


@pytest.mark.parametrize("user", ["u1", "u\x00"])
async def test_a_user_erasure_takes_the_drafts_whose_report_is_gone(
    admin: Any, monkeypatch: pytest.MonkeyPatch, user: str
) -> None:
    """A draft whose report ClickHouse still holds is kept; one whose report the reports'
    step deleted is deleted when pending and blanked when decided, its status read again
    under the lock, so a draft decided after the read is blanked. The same holds for a user
    id Postgres cannot store, whose reports ClickHouse held."""
    org = unique_org("pg-learnings")
    draft = {"source_kind": "curator_draft", "memory_type": "definition"}
    for cid, report, status in (
        (1, "kept", "pending"),
        (2, "gone", "pending"),
        (3, "gone", "promoted"),
        (4, "late", "pending"),
    ):
        await _candidate(
            admin, org, "a", cid, source_resource_id=f"report:{report}", status=status, **draft
        )
    await _candidate(admin, org, "a", 5, source_resource_id="gap:x", **draft)
    held = steps_pg._held_reports

    async def _decided_meanwhile(o: str, pairs: list[tuple[str, str]]) -> set[tuple[str, str]]:
        found = await held(o, pairs)
        await admin.execute(
            "UPDATE loom.learning_candidates SET status = 'rejected' WHERE candidate_id = $1",
            UUID(int=4),
        )
        return found

    async with stores() as ch:
        await ch.execute(
            "INSERT INTO loom.knowledge_reports (org, namespace, report_id, version, kind, "
            "state, problem, reporter, created_at) "
            "VALUES ({org:String}, 'a', 'kept', 1, 'missing', 'open', 'p', 'r', now64(3))",
            {"org": org},
        )
        residue = await steps_pg.pg_residue(org, "user_id", user)
        assert residue["pg:loom.learning_candidates"] == 3

        monkeypatch.setattr(steps_pg, "_held_reports", _decided_meanwhile)
        assert await steps_pg.delete_pg_learnings_by_user(org, user) == 3
        monkeypatch.setattr(steps_pg, "_held_reports", held)
        residue = await steps_pg.pg_residue(org, "user_id", user)
        assert residue["pg:loom.learning_candidates"] == 0
    rows = await admin.fetch(
        "SELECT candidate_id, status, proposed_value, version FROM loom.learning_candidates "
        "WHERE org = $1 ORDER BY candidate_id",
        org,
    )
    assert [
        (r["candidate_id"].int, r["status"], r["proposed_value"], r["version"]) for r in rows
    ] == [
        (1, "pending", '"rule"', 1),
        (3, "promoted", "", 2),
        (4, "rejected", "", 2),
        (5, "pending", '"rule"', 1),
    ]


async def test_the_failover_guard_counts_the_learnings_written_after_an_erasure(
    admin: Any,
) -> None:
    """What the step run again would delete that was written after the erasure: in a
    namespace scope the candidates proposed or decided since and the supporter rows created
    since; in a user scope the user's supporter rows created since and the org's curator
    drafts proposed or decided since whose report is gone, whatever the user id."""
    org = unique_org("pg-learnings")
    draft = {"source_kind": "curator_draft", "memory_type": "definition"}
    for cid in (1, 2, 3):
        await _candidate(admin, org, "a", cid)
    for cid, report in ((4, "gone"), (5, "gone"), (6, "kept"), (7, "gone")):
        await _candidate(admin, org, "b", cid, source_resource_id=f"report:{report}", **draft)
    for user, session in (("u1", "s1"), ("u1", "s2"), ("u2", "s3")):
        await _supporter(admin, "a", 1, user, session, "w", 0.5, org=org)
    # Written before the erasure: candidates 1, 2, 5 and 7 and the row of s1; candidates 2
    # and 7 decided after it.
    await admin.execute(
        "UPDATE loom.learning_candidates SET proposed_at = now() - interval '2 hours' "
        "WHERE org = $1 AND candidate_id = ANY($2::uuid[])",
        org,
        [UUID(int=c) for c in (1, 2, 5, 7)],
    )
    await admin.execute(
        "UPDATE loom.learning_candidates SET status = 'rejected', decided_at = now() "
        "WHERE org = $1 AND candidate_id = ANY($2::uuid[])",
        org,
        [UUID(int=2), UUID(int=7)],
    )
    await admin.execute(
        "UPDATE loom.learning_supporters SET created_at = now() - interval '2 hours' "
        "WHERE org = $1 AND session_id = 's1'",
        org,
    )
    completed = await admin.fetchval("SELECT now() - interval '1 hour'")
    step = {"pg_learnings.delete"}
    async with stores() as ch:
        await ch.execute(
            "INSERT INTO loom.knowledge_reports (org, namespace, report_id, version, kind, "
            "state, problem, reporter, created_at) "
            "VALUES ({org:String}, 'b', 'kept', 1, 'missing', 'open', 'p', 'r', now64(3))",
            {"org": org},
        )
        assert await steps_pg.pg_written_after(org, "namespace", ["a"], completed, step) == 4
        assert await steps_pg.pg_written_after(org, "namespace", ["b"], completed, step) == 3
        assert await steps_pg.pg_written_after(org, "user_id", "u1", completed, step) == 1 + 2
        assert await steps_pg.pg_written_after(org, "user_id", "u\x00", completed, step) == 2
        other = {"pg_memory.delete"}
        assert await steps_pg.pg_written_after(org, "user_id", "u1", completed, other) == 0


def _plan(plan: dict[str, Any]) -> list[dict[str, Any]]:
    nodes, stack = [], [plan]
    while stack:
        node = stack.pop()
        nodes.append(node)
        stack.extend(node.get("Plans", []))
    return nodes


async def test_each_read_of_the_step_reaches_its_rows_through_an_index(admin: Any) -> None:
    """Over 100,000 rows of each table, most in one namespace, the page reads of the
    namespace walk, of a user's supporters and of the report drafts (all of them, or those
    written since a time), first and later pages, read through their index under a custom
    and a generic plan."""
    await _seed(admin, "big", 90_000, 90_000)
    for ns in range(100):
        await _seed(admin, f"n{ns}", 100, 100)
    await admin.execute(
        "UPDATE loom.learning_candidates SET source_kind = 'curator_draft', "
        "source_resource_id = 'report:r' || memory_key WHERE namespace = 'n1'"
    )
    await admin.execute("VACUUM ANALYZE loom.learning_candidates")
    await admin.execute("VACUUM ANALYZE loom.learning_supporters")
    first = str(UUID(int=0))
    reads: list[tuple[str, str, list[str], list[str]]] = []
    for table, cols in (
        ("loom.learning_supporters", steps_pg._SUPPORTER_ROW),
        ("loom.learning_candidates", ("candidate_id",)),
    ):
        index = f"{table.removeprefix('loom.')}_pkey"
        after = [first, "", ""][: len(cols)]
        types = ["uuid", "text", "text"][: len(cols)]
        for page, extra, extra_types in ((False, [], []), (True, after, types)):
            sql = steps_pg._page_sql(table, cols, "namespace", after=page)
            reads.append((index, sql, [ORG, "big", *extra], ["text", "text", *extra_types]))
    user = ("learning_supporters_by_user", "loom.learning_supporters", steps_pg._SUPPORTER_KEY)
    for page, extra, extra_types in (
        (False, [], []),
        (True, ["n1", first, ""], ["text", "uuid", "text"]),
    ):
        sql = steps_pg._page_sql(user[1], user[2], "user_id", after=page)
        reads.append((user[0], sql, [ORG, "u3", *extra], ["text", "text", *extra_types]))
    # And the failover guard's, of the drafts proposed or decided since a time.
    bounds = (([], []), (["2000-01-01T00:00:00Z"], ["timestamptz"]))  # every draft, or since a time
    for page, extra, extra_types in ((False, [], []), (True, ["n1", first], ["text", "uuid"])):
        for bound, bound_types in bounds:
            sql = steps_pg._drafts_page_sql(after=page, since=bool(bound))
            args, types = [ORG, *bound, *extra], ["text", *bound_types, *extra_types]
            reads.append(("learning_candidates_report_drafts", sql, args, types))
    for index, sql, args, types in reads:
        literals = ", ".join(f"'{a}'" for a in args)
        for mode in ("force_custom_plan", "force_generic_plan"):
            await admin.execute(f"SET plan_cache_mode = {mode}")
            await admin.execute(f"PREPARE q({', '.join(types)}) AS {sql}")
            plan = json.loads(await admin.fetchval(f"EXPLAIN (FORMAT JSON) EXECUTE q({literals})"))
            await admin.execute("DEALLOCATE q")
            nodes = _plan(plan[0]["Plan"])
            assert not [n for n in nodes if n["Node Type"] == "Seq Scan"], (index, mode, plan)
            assert index in {n.get("Index Name") for n in nodes}, (index, mode, plan)
