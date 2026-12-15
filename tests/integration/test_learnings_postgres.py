"""The learnings queue under the Postgres authority (server/memory/store/pg_learnings.py),
against a Postgres database of the test's own (LOOM_PG_DSN) and the test's ClickHouse
(LOOM_CH_HOST): every statement of the store runs, a candidate keeps its greater version,
an assistant rule's support counters equal the aggregate of its supporter rows and answer
what ClickHouse's statement answers over the same rows, a review's decision is a
compare-and-set, the rollups answer what ClickHouse's do, each read reaches its rows
through its index, a popular rule's counter updates are HOT, and the request reads stay
within their budgets at the target scale (10,000 namespaces, 1,000,000 candidates, a rule
with 100,000 supporters)."""

from __future__ import annotations

import asyncio
import json
import time
import uuid
from collections.abc import AsyncIterator, Awaitable, Callable
from datetime import datetime, timedelta
from typing import Any
from unittest.mock import AsyncMock
from uuid import UUID

import pytest

from server.core import pg
from server.core.datetimes import naive_utc_now
from server.erasure.store import steps_pg
from server.memory.api.models_learnings import (
    LearningsListInput,
    LearningsQualityInput,
    LearningsReviewInput,
)
from server.memory.app import definition_queue
from server.memory.app import learnings as learnings_app
from server.memory.domain.curator import REWRITTEN_PREFIX
from server.memory.domain.definitions import CURATOR_DRAFT_KIND
from server.memory.store import learnings as learnings_repo
from server.memory.store import pg_learnings
from server.settings import settings
from server.settings.catalog import OP_BUDGETS_P99_MS, OP_SHAPE_BUDGETS_P99_MS
from tests.integration._in_process import stores
from tests.integration._pg_database import own_database
from tests.integration._resources import unique_org

pytestmark = pytest.mark.asyncio

NS = "a"
AGENT = "support-bot"
KEY = "rule/escalate"
T0 = datetime(2026, 1, 5, 9, 0, 0)


@pytest.fixture
async def admin(monkeypatch: pytest.MonkeyPatch) -> AsyncIterator[Any]:
    """The server's Postgres pool on a migrated database of this test's own, the test's
    ClickHouse, and an admin connection to the database."""
    import asyncpg

    async with own_database() as dsn:
        monkeypatch.setattr(settings, "storage_authority", "postgres")
        monkeypatch.setattr(settings, "pg_dsn", dsn)
        monkeypatch.setattr(pg, "_expected", None)
        conn = await asyncpg.connect(dsn)
        # A VACUUM right after a seed marks its pages all-visible only once the seed's
        # commits are flushed, which a server run with asynchronous commits defers.
        await conn.execute("SET synchronous_commit = on")
        try:
            async with stores():
                yield conn
        finally:
            await conn.close()
            await pg.close_pool()


def _rule(org: str, cid: UUID, **cols: Any) -> dict[str, Any]:
    """An assistant rule's candidate row, as a filing writes it."""
    return {
        "org": org,
        "namespace": NS,
        "candidate_id": str(cid),
        "agent": AGENT,
        "memory_key": KEY,
        "memory_type": "semantic",
        "proposed_value": json.dumps("Escalate refunds over $500."),
        "source_kind": "assistant_turn",
        "status": "pending",
        "proposed_at": T0,
        "version": 1,
        **cols,
    }


def _supporter(
    org: str, cid: UUID, user: str, session: str, at: datetime, **cols: Any
) -> dict[str, Any]:
    return {
        "org": org,
        "namespace": NS,
        "agent": AGENT,
        "candidate_id": str(cid),
        "user_id": user,
        "session_id": session,
        "actor": "w1",
        "confidence": 0.5,
        "asked": f"asked by {user}",
        "said": f"said to {user}",
        "created_at": at,
        **cols,
    }


async def _file(org: str, cid: UUID, supporter: dict[str, Any]) -> bool:
    """A filing's transaction, as `assistant_learnings` runs it: whether its supporter row
    is new."""
    async with pg_learnings.locked(org) as conn:
        found = await pg_learnings.find_candidate(org, NS, str(cid), conn=conn)
        return await pg_learnings.file_rule(
            conn, _rule(org, cid), supporter, found=found is not None
        )


async def _counters(conn: Any, org: str, cid: UUID) -> tuple[int, int, int, float]:
    r = await conn.fetchrow(
        "SELECT support_users, support_sessions, support_writers, support_confidence "
        "FROM loom.learning_candidates WHERE org = $1 AND candidate_id = $2",
        org,
        cid,
    )
    return (r[0], r[1], r[2], round(r[3], 6))


async def _aggregate(conn: Any, org: str, cid: UUID) -> tuple[int, int, int, float]:
    r = await conn.fetchrow(
        "SELECT count(DISTINCT user_id)::int, count(*)::int, count(DISTINCT actor)::int, "
        "coalesce(sum(confidence), 0) FROM loom.learning_supporters "
        "WHERE org = $1 AND candidate_id = $2",
        org,
        cid,
    )
    return (r[0], r[1], r[2], round(r[3], 6))


async def _on_clickhouse[T](monkeypatch: pytest.MonkeyPatch, call: Callable[[], Awaitable[T]]) -> T:
    """`call` under the ClickHouse authority: the statements main sends."""
    with monkeypatch.context() as m:
        m.setattr(pg, "enabled", lambda: False)
        return await call()


def _comparable(stats: list[dict[str, Any]]) -> dict[str, tuple[Any, ...]]:
    return {
        str(s["candidate_id"]): (
            int(s["users"]),
            int(s["sessions"]),
            int(s["writers"]),
            round(float(s["confidence"]), 6),
            [tuple(p) for p in s["pairs"]],
            s["asked"],
            s["said"],
        )
        for s in stats
    }


async def test_a_candidate_keeps_its_greater_version_and_no_writer_clears_its_copy_mark(
    admin: Any,
) -> None:
    org, cid = unique_org("pg-learn"), uuid.uuid4()
    await learnings_repo.insert_row(_rule(org, cid, version=5, proposed_value='"five"'))
    await admin.execute("UPDATE loom.learning_candidates SET copied_at = now() WHERE org = $1", org)

    # A version no newer changes nothing: an older review's, or a refiling at version 1.
    for version, value in ((4, '"four"'), (5, '"again"'), (1, '"refiled"')):
        await learnings_repo.insert_row(_rule(org, cid, version=version, proposed_value=value))
    row = await learnings_repo.find_candidate(org, NS, str(cid))
    assert row is not None and (row["version"], row["proposed_value"]) == (5, '"five"')

    await learnings_repo.insert_row(_rule(org, cid, version=6, status="rejected"))
    row = await learnings_repo.find_candidate(org, NS, str(cid))
    assert row is not None and (row["version"], row["status"]) == (6, "rejected")
    copied = await admin.fetchval(
        "SELECT copied_at IS NOT NULL FROM loom.learning_candidates WHERE org = $1", org
    )
    assert copied is True


async def test_a_rules_support_is_what_clickhouse_answers_over_the_same_rows(
    admin: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    """60 sessions of 20 users through three writers, with a session filing again: the
    counters equal the aggregate of the supporter rows, and supporter_stats answers what
    ClickHouse's statement answers over the rows each store holds (the first 50 pairs,
    the earliest quotes), a session's second filing writing no row."""
    org, cid = unique_org("pg-learn"), uuid.uuid4()
    filed = []
    for i in range(60):
        row = _supporter(
            org,
            cid,
            f"u{i % 20:02d}",
            f"s{i:02d}",
            T0 + timedelta(milliseconds=7 * i),
            actor=f"w{i % 3}",
            confidence=(i % 10) / 10,
        )
        assert await _file(org, cid, row) is True
        filed.append(row)
    again = _supporter(org, cid, "u00", "s00", T0 + timedelta(seconds=5), asked="later")
    assert await _file(org, cid, again) is False
    assert await learnings_repo.supporter_exists(org, NS, str(cid), "u00", "s00")

    assert await _counters(admin, org, cid) == await _aggregate(admin, org, cid)
    assert (await _counters(admin, org, cid))[:3] == (20, 60, 3)

    # ClickHouse holds every filing's row, the repeat too; its statement keeps the earliest.
    for row in [*filed, again]:
        await learnings_repo.insert_supporter(row)
    served = _comparable(await learnings_repo.supporter_stats(org, NS, [str(cid)]))
    main = _comparable(
        await _on_clickhouse(
            monkeypatch, lambda: learnings_repo.supporter_stats(org, NS, [str(cid)])
        )
    )
    assert served == main
    assert len(served[str(cid)][4]) == 50


async def test_two_first_filings_of_a_rule_by_two_users_through_one_writer_count_both(
    admin: Any,
) -> None:
    """The second filing reads no candidate, waits for the first's row and sets the
    counters from every supporter row once the first has committed."""
    org, cid = unique_org("pg-learn"), uuid.uuid4()
    async with pg_learnings.locked(org) as conn:
        assert await pg_learnings.find_candidate(org, NS, str(cid), conn=conn) is None
        first = _supporter(org, cid, "u1", "s1", T0)
        assert await pg_learnings.file_rule(conn, _rule(org, cid), first, found=False)
        second = asyncio.create_task(_file(org, cid, _supporter(org, cid, "u2", "s2", T0)))
        await asyncio.sleep(0.5)  # it read no candidate, and waits for the first one's row
        assert not second.done()
    assert await second is True
    assert await _counters(admin, org, cid) == (2, 2, 1, 1.0)


async def test_a_supporter_copied_without_its_candidate_is_counted_once_it_is_filed_again(
    admin: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    """(u1, s1) backs a rule Postgres holds no candidate of. u1 filing it again in s1
    counts one user and one session, as learnings.list over ClickHouse's rows shows; u2
    filing it instead counts two, and u1's erasure then leaves one and keeps the rule."""
    orphan = """
        INSERT INTO loom.learning_supporters (org, namespace, agent, candidate_id, user_id,
            session_id, actor, confidence, asked, said, created_at)
        VALUES ($1, $2, $3, $4, 'u1', 's1', 'w1', 0.5, 'asked by u1', 'said to u1', $5)
    """
    for user, session, expected in (("u1", "s1", (1, 1, 1, 0.5)), ("u2", "s2", (2, 2, 1, 1.0))):
        org, cid = unique_org("pg-learn"), uuid.uuid4()
        await admin.execute(orphan, org, NS, AGENT, cid, T0)
        filing = _supporter(org, cid, user, session, T0 + timedelta(seconds=1))
        assert await _file(org, cid, filing) is (user != "u1")
        assert await _counters(admin, org, cid) == expected

        # ClickHouse over the same rows: the copied supporter, the filing's and its candidate.
        await learnings_repo.insert_supporter(
            _supporter(org, cid, "u1", "s1", T0, asked="asked by u1", said="said to u1")
        )
        if user != "u1":
            await learnings_repo.insert_supporter(filing)
        await _on_clickhouse(
            monkeypatch, lambda o=org, c=cid: learnings_repo.insert_row(_rule(o, c))
        )
        query = LearningsListInput(org=org, namespace=NS)
        served = (await learnings_app.handle_learnings_list(query)).rows
        main = (
            await _on_clickhouse(
                monkeypatch, lambda q=query: learnings_app.handle_learnings_list(q)
            )
        ).rows
        assert [r.model_dump() for r in served] == [r.model_dump() for r in main]
        assert served[0].supporter_count == expected[0]

    assert await steps_pg.delete_pg_learnings_by_user(org, "u1") == 1
    assert await _counters(admin, org, cid) == (1, 1, 1, 0.5)
    row = await learnings_repo.find_candidate(org, NS, str(cid))
    assert row is not None and row["status"] == "pending"


async def test_a_decision_is_a_compare_and_set_on_the_version_its_review_read(
    admin: Any,
) -> None:
    org, cid = unique_org("pg-learn"), uuid.uuid4()
    await learnings_repo.insert_row(_rule(org, cid, version=3))
    decide = {"status": "rejected", "decided_at": T0, "decided_by": "alice", "reason": "no"}

    assert await pg_learnings.decide(org, NS, str(cid), 3, version=4, **decide) == "decided"
    # A review that read version 3 meets a row another write moved past it.
    assert await pg_learnings.decide(org, NS, str(cid), 3, version=5, **decide) == "changed"
    row = await learnings_repo.find_candidate(org, NS, str(cid))
    assert row is not None and (row["status"], row["version"]) == ("rejected", 4)
    await admin.execute("DELETE FROM loom.learning_candidates WHERE org = $1", org)
    assert await pg_learnings.decide(org, NS, str(cid), 4, version=5, **decide) == "gone"


def _draft(org: str, cid: UUID, **cols: Any) -> dict[str, Any]:
    return {
        "org": org,
        "namespace": NS,
        "candidate_id": str(cid),
        "agent": "curator",
        "memory_key": f"curator/gap/{cid.hex[:6]}",
        "memory_type": "semantic",
        "proposed_value": json.dumps("Returns are accepted within 30 days."),
        "rationale": "drafted from the handbook",
        "source_kind": CURATOR_DRAFT_KIND,
        "source_resource_id": f"report:{cid.hex[:6]}",
        "status": "pending",
        "proposed_at": naive_utc_now().replace(microsecond=0),
        "version": 1,
        **cols,
    }


async def test_every_draft_statement_runs_on_the_queue(admin: Any) -> None:
    """The private writers' statements with their ledger check, and each read of the
    drafts, against the migrated tables."""
    org = unique_org("pg-learn")
    first, second, null, rewritten = (uuid.uuid4() for _ in range(4))

    assert await definition_queue.insert_first(_draft(org, first)) is True
    assert await definition_queue.insert_first(_draft(org, first, rationale="again")) is False
    await definition_queue.persist(_draft(org, second, version=2))
    placeholder = _draft(org, null, proposed_value="null")
    assert await definition_queue.insert_first(placeholder) is True
    text = {**placeholder, "proposed_value": '"Thirty days."', "rationale": "r", "version": 2}
    assert await definition_queue.rewrite_null_draft(text, 1) is True
    assert await definition_queue.rewrite_null_draft({**text, "version": 3}, 1) is False

    assert await learnings_repo.open_curator_drafts(org, NS, limit=10) == 3
    rows = await learnings_repo.open_curator_draft_rows(org, NS, limit=10)
    assert {r["candidate_id"] for r in rows} == {str(first), str(second), str(null)}
    pending = await learnings_repo.pending_curator_drafts(
        org, NS, limit=10, candidate_ids=[str(null), "not-an-id"]
    )
    assert [(r["proposed_value"], r["source_resource_id"]) for r in pending] == [
        ('"Thirty days."', f"report:{null.hex[:6]}")
    ]
    kinds = await learnings_repo.candidate_kinds(org, NS, [str(first), "not-an-id"])
    assert kinds == {str(first): CURATOR_DRAFT_KIND}

    # Decided: one promoted, one rejected as rewritten, and the promotion's lineage read.
    decided = naive_utc_now().replace(microsecond=0)
    reason = f"{REWRITTEN_PREFIX}{uuid.uuid4()}"
    await definition_queue.persist(_draft(org, rewritten))
    for cid, status, why in ((first, "promoted", ""), (rewritten, "rejected", reason)):
        outcome = await pg_learnings.decide(
            org,
            NS,
            str(cid),
            1,
            status=status,
            decided_at=decided,
            decided_by="a",
            reason=why,
            version=2,
        )
        assert outcome == "decided"
    assert await learnings_repo.curator_draft_decisions(org, NS) == {
        "accepted_30d": 1,
        "rejected_30d": 0,
        "rewritten_30d": 1,
    }
    lineage = await learnings_repo.find_candidate_for_promotion(
        org, NS, f"curator/gap/{first.hex[:6]}", decided + timedelta(seconds=3), 60
    )
    assert lineage is not None and str(lineage["candidate_id"]) == str(first)

    after = await learnings_repo.private_candidates_after(org, NS, "")
    assert [r["candidate_id"] for r in after] == sorted(
        str(c) for c in (first, second, null, rewritten)
    )
    await learnings_repo.scrub_private_candidate(org, NS, str(second))
    row = await learnings_repo.find_candidate(org, NS, str(second))
    assert row is not None and (row["proposed_value"], row["rationale"], row["version"]) == (
        "",
        "",
        3,
    )
    drafts = await pg_learnings.quality_counts(org, [NS], private_drafts=True)
    assert [(g["pending"], g["promoted"], g["rejected"]) for g in drafts] == [(1, 1, 1)]

    await learnings_repo.delete_candidate_through(org, NS, str(second), 2)
    assert await learnings_repo.find_candidate(org, NS, str(second)) is not None
    await learnings_repo.delete_candidate_through(org, NS, str(second), 3)
    assert await learnings_repo.find_candidate(org, NS, str(second)) is None


async def test_an_erasure_registered_before_a_private_write_refuses_it(admin: Any) -> None:
    org = unique_org("pg-learn")
    await admin.execute(
        "INSERT INTO loom.erasure_ledger (org, id, scope_type, scope_value, requested_at, "
        "requester) VALUES ($1, $2, 'namespace', $3, now(), 'ops')",
        org,
        uuid.uuid4(),
        NS,
    )
    with pytest.raises(definition_queue.EvidenceErased):
        await definition_queue.insert_first(_draft(org, uuid.uuid4()))
    assert await learnings_repo.open_curator_drafts(org, NS, limit=10) == 0


_RULE = "I always escalate any refund over $500 to a human."
_MESSAGES = [
    {"role": "user", "content": "Can you refund my $800 order?"},
    {"role": "assistant", "content": f"{_RULE} Someone will reply within a day."},
]
_FACT = {
    "key": "assistant_rule_refund_escalation",
    "value": "The assistant escalates any refund over $500 to a human.",
    "about": "agent",
    "source_message_indices": [1],
}


async def test_the_learnings_paths_send_clickhouse_no_queue_statement(
    admin: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A rule's filing, a curator draft's write, learnings.list, learnings.quality of a
    namespace and of the org, learnings.review of the rule and of a private draft, a
    redaction's blank of a draft and the Postgres erasure step of a user and of the
    namespace, each run here under its op's query tag. Over system.query_log none of
    their statements names `loom.learnings_queue`, `loom.learnings_supporters` or the
    KeeperMap lease table."""
    from server.core.ch import get_client, set_query_tag
    from server.core.leases import LOCK_TABLE
    from server.memory.app import assistant_learnings, curator_draft_review, definition_review
    from server.memory.app.pipeline_state import WorkflowState

    # This process registers no replica; no older build serves the namespace's drafts.
    monkeypatch.setattr(curator_draft_review, "fleet_ready", AsyncMock(return_value=True))

    org, tag = unique_org("pg-learn"), f"lrn{uuid.uuid4().hex[:12]}"
    state = WorkflowState(
        org=org,
        namespace=NS,
        agent=AGENT,
        rule_agent=AGENT,
        user_id="u1",
        session_id="s1",
        messages=list(_MESSAGES),
    )
    drafted, redacted = uuid.uuid4(), uuid.uuid4()

    async def file() -> None:
        assert await assistant_learnings.file_assistant_rules(state, [_FACT]) == 1, state.errors

    async def review(candidate: str) -> None:
        query = LearningsReviewInput(
            org=org, namespace=NS, candidate_id=candidate, decision="reject", reason="no"
        )
        assert (await learnings_app.handle_learnings_review(query)).new_status == "rejected"

    async def rule() -> str:
        (row,) = await learnings_repo.list_by_status(
            org, NS, "pending", limit=10, source_kind="assistant_turn", exclude_source_kinds=()
        )
        return str(row["candidate_id"])

    steps: list[tuple[str, Callable[[], Awaitable[Any]]]] = [
        ("memory.set_from_messages", file),
        ("curator.pass", lambda: definition_queue.insert_first(_draft(org, drafted))),
        ("curator.pass", lambda: definition_queue.insert_first(_draft(org, redacted))),
        (
            "learnings.list",
            lambda: learnings_app.handle_learnings_list(LearningsListInput(org=org, namespace=NS)),
        ),
        (
            "learnings.quality",
            lambda: learnings_app.handle_learnings_quality(
                LearningsQualityInput(org=org, namespace=NS, source_kind=None)
            ),
        ),
        (
            "learnings.quality",
            lambda: learnings_app.handle_learnings_quality(
                LearningsQualityInput(org=org, source_kind=None)
            ),
        ),
        ("learnings.review", lambda: rule()),
        ("learnings.review", lambda: review(str(drafted))),
        ("memory.redact", lambda: definition_review._scrub(org, NS, str(redacted))),
        ("erasure.request", lambda: steps_pg.delete_pg_learnings_by_user(org, "u1")),
        ("erasure.request", lambda: steps_pg.delete_pg_learnings_by_namespace(org, NS)),
    ]
    candidate = ""
    for op, call in steps:
        set_query_tag(f"{op} {tag}")
        try:
            answer = await call()
        finally:
            set_query_tag("")
        if op == "learnings.review" and isinstance(answer, str):
            candidate = answer
            set_query_tag(f"{op} {tag}")
            try:
                await review(candidate)
            finally:
                set_query_tag("")
    assert candidate
    assert await learnings_repo.find_candidate(org, NS, str(redacted)) is None

    ch = get_client()
    await ch.execute("SYSTEM FLUSH LOGS query_log")
    rows = await ch.query_all(
        "SELECT tables, log_comment FROM system.query_log "
        "WHERE event_time > now() - INTERVAL 30 MINUTE AND type != 'QueryStart' "
        "AND position(log_comment, {tag:String}) > 0",
        params={"tag": tag},
    )
    assert {str(r["log_comment"]).split(" ")[0] for r in rows} >= {
        "learnings.quality",  # the names the org's scope admits
    }
    named = {"loom.learnings_queue", "loom.learnings_supporters", LOCK_TABLE}
    sent = [(r["log_comment"], sorted(set(r["tables"]) & named)) for r in rows]
    assert [s for s in sent if s[1]] == []


async def test_a_rule_is_served_while_a_live_head_names_its_document(admin: Any) -> None:
    org, cid = unique_org("pg-learn"), uuid.uuid4()
    await learnings_repo.insert_row(_rule(org, cid, status="promoted", version=2))
    assert await learnings_repo.rule_promoted(org, NS, AGENT, KEY) is False

    head = (
        "INSERT INTO loom.knowledge_heads (org, namespace, source_uri, version, revision, "
        "deleted, user_id, row) VALUES ($1, $2, $3, 1, 1, $4, '-', '{}') "
        "ON CONFLICT (org, namespace, source_uri) DO UPDATE SET deleted = EXCLUDED.deleted"
    )
    await admin.execute(head, org, NS, f"learning://{cid}", False)
    assert await learnings_repo.rule_promoted(org, NS, AGENT, KEY) is True
    assert await learnings_repo.rule_promoted(org, NS, "another-bot", KEY) is False
    await admin.execute(head, org, NS, f"learning://{cid}", True)
    assert await learnings_repo.rule_promoted(org, NS, AGENT, KEY) is False

    # A decided rule the copy moved, whose document has no head: ClickHouse holds none.
    other = uuid.uuid4()
    await learnings_repo.insert_row(_rule(org, other, status="rejected", version=2))
    await admin.execute(
        "UPDATE loom.learning_candidates SET copied_at = now() WHERE candidate_id = $1", other
    )
    assert await pg_learnings.rule_promoted(org, NS, AGENT, KEY) == (False, [f"learning://{other}"])
    assert await learnings_repo.rule_promoted(org, NS, AGENT, KEY) is False


async def test_the_rollups_answer_what_clickhouse_answers_over_the_same_rows(
    admin: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Every kind, a private kind and the Health panel's kind, across the org and for one
    namespace, including a namespace that holds private rows alone."""
    org = unique_org("pg-learn")
    kinds = ("conversation_seeder", "assistant_turn", CURATOR_DRAFT_KIND, "knowledge_gap")
    rows = []
    for i in range(48):
        ns = "only-private" if i % 12 == 11 else f"n{i % 3}"
        kind = kinds[2 + (i // 12) % 2] if ns == "only-private" else kinds[i % 4]
        status = ("pending", "promoted", "rejected")[i % 3]
        rows.append(
            {
                **_rule(org, uuid.uuid4(), source_kind=kind, status=status, version=2),
                "namespace": ns,
            }
        )
    for row in rows:
        await learnings_repo.insert_row(row)
        await _on_clickhouse(monkeypatch, lambda r=row: learnings_repo.insert_row(r))

    for namespace in (None, "n1", "only-private"):
        for kind in (None, "conversation_seeder", CURATOR_DRAFT_KIND):
            query = LearningsQualityInput(org=org, namespace=namespace, source_kind=kind)
            served = (await learnings_app.handle_learnings_quality(query)).rows
            main = (
                await _on_clickhouse(
                    monkeypatch, lambda q=query: learnings_app.handle_learnings_quality(q)
                )
            ).rows
            assert served == main, (namespace, kind)
            assert served or kind == "conversation_seeder", (namespace, kind)


# --- plans ------------------------------------------------------------------------------


def _nodes(plan: dict[str, Any]) -> list[dict[str, Any]]:
    nodes, stack = [], [plan]
    while stack:
        node = stack.pop()
        nodes.append(node)
        stack.extend(node.get("Plans", []))
    return nodes


def _literal(value: Any) -> str:
    if isinstance(value, list):
        return "'{" + ",".join(str(v) for v in value) + "}'"
    if isinstance(value, int):
        return str(value)
    return "'" + str(value).replace("'", "''") + "'"


async def _sent(
    monkeypatch: pytest.MonkeyPatch, call: Callable[[], Awaitable[Any]]
) -> tuple[str, tuple[Any, ...]]:
    """The statement and the arguments `call` sends through `pg.fetch`."""
    seen: list[tuple[str, tuple[Any, ...]]] = []

    async def fetch(sql: str, *args: Any) -> list[Any]:
        seen.append((sql, args))
        return []

    with monkeypatch.context() as m:
        m.setattr(pg, "fetch", fetch)
        await call()
    return seen[0]


async def _plans(conn: Any, sql: str, args: tuple[Any, ...]) -> list[list[dict[str, Any]]]:
    """The custom and the generic plan of the statement, each as its nodes."""
    out = []
    for mode in ("force_custom_plan", "force_generic_plan"):
        await conn.execute(f"SET plan_cache_mode = {mode}")
        await conn.execute(f"PREPARE q AS {sql}")
        literals = ", ".join(_literal(a) for a in args)
        plan = json.loads(await conn.fetchval(f"EXPLAIN (FORMAT JSON) EXECUTE q({literals})"))
        await conn.execute("DEALLOCATE q")
        out.append(_nodes(plan[0]["Plan"]))
    await conn.execute("RESET plan_cache_mode")
    return out


_SEED = """
INSERT INTO loom.learning_candidates (org, namespace, candidate_id, memory_key, memory_type,
    proposed_value, status, proposed_at, version, source_kind)
SELECT $1, CASE WHEN i % 10 < $4 THEN $5 ELSE 'n' || lpad(n::text, 5, '0') END,
    gen_random_uuid(), 'k' || i, 'rule', 'v', (ARRAY['pending', 'promoted', 'rejected'])[1 + i % 3],
    now() - make_interval(secs => i), 1,
    CASE WHEN n < 100 AND i % 7 = 0 THEN 'conversation_seeder'
        WHEN i % 2 = 0 THEN 'assistant_turn' ELSE 'curator_draft' END
FROM generate_series($2::bigint, $6::bigint) AS i, LATERAL (SELECT (i / 10) % $3 AS n) AS ns
"""


async def _seed(conn: Any, org: str, rows: int, namespaces: int, crowded: int) -> None:
    """`rows` candidates over `namespaces` namespaces and, `crowded` tenths of them, the
    namespace 'crowded'; mostly assistant rules and curator drafts, the conversation
    seeder's in 100 namespaces. 100,000 rows a statement."""
    for start in range(0, rows, 100_000):
        end = min(start + 100_000, rows) - 1
        await conn.execute(_SEED, org, start, namespaces, crowded, "crowded", end)


async def _popular(conn: Any, org: str, ns: str, candidates: int, supporters: int) -> UUID:
    """`candidates` assistant rules in `ns`, the first backed by `supporters` sessions and
    each other by two, their counters set from their rows. Returns the first one's id."""
    await conn.execute(
        "INSERT INTO loom.learning_candidates (org, namespace, candidate_id, agent, memory_key, "
        "memory_type, proposed_value, status, proposed_at, version, source_kind) "
        "SELECT $1, $2, ('00000000-0000-0000-0000-' || lpad(to_hex(i), 12, '0'))::uuid, $4, "
        "'rule/' || i, 'semantic', '\"a rule\"', 'pending', now() - make_interval(secs => i), 1, "
        "'assistant_turn' FROM generate_series(1, $3) AS i",
        org,
        ns,
        candidates,
        AGENT,
    )
    await conn.execute(
        "INSERT INTO loom.learning_supporters (org, namespace, agent, candidate_id, user_id, "
        "session_id, actor, confidence, asked, said, created_at) "
        "SELECT $1, $2, $3, '00000000-0000-0000-0000-000000000001', 'u' || i, 's' || i, "
        "'w' || (i % 7), 0.5, 'asked', 'said', now() + make_interval(secs => i) "
        "FROM generate_series(1, $4) AS i",
        org,
        ns,
        AGENT,
        supporters,
    )
    await conn.execute(
        "INSERT INTO loom.learning_supporters (org, namespace, agent, candidate_id, user_id, "
        "session_id, actor, confidence, asked, said) "
        "SELECT $1, $2, $3, ('00000000-0000-0000-0000-' || lpad(to_hex(c), 12, '0'))::uuid, "
        "'u' || k, 's' || k, 'w1', 0.5, 'asked', 'said' "
        "FROM generate_series(2, $4) AS c, generate_series(1, 2) AS k",
        org,
        ns,
        AGENT,
        candidates,
    )
    await conn.execute(
        "UPDATE loom.learning_candidates c SET (support_users, support_sessions, "
        "support_writers, support_confidence) = (SELECT count(DISTINCT user_id), count(*), "
        "count(DISTINCT actor), sum(confidence) FROM loom.learning_supporters s "
        "WHERE (s.org, s.namespace, s.candidate_id) = (c.org, c.namespace, c.candidate_id)) "
        "WHERE c.org = $1 AND c.namespace = $2",
        org,
        ns,
    )
    return UUID(int=1)


async def test_each_rollup_and_support_read_reaches_its_rows_through_an_index(
    admin: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Over 100,000 candidates, most in one namespace, and a rule backed by 5,000
    sessions: a member's rollup reads the kinds index under `namespace = ANY`, the org's
    rollup of one kind the org-kind index and of every kind the kinds index, each an
    index-only scan under its custom plan. A generic plan, which Postgres runs only where
    it costs no more than the custom ones, reads an index too: the one-kind read's
    estimates a third of the org's rows, so it names the kinds index. supporter_stats
    reads at most 50 supporter entries a candidate."""
    org = unique_org("pg-learn")
    await _seed(admin, org, 100_000, 1_000, 6)
    popular = await _popular(admin, org, "popular", 50, 5_000)
    for table in ("learning_candidates", "learning_supporters"):
        await admin.execute(f"VACUUM ANALYZE loom.{table}")

    reads = (
        (
            "learning_candidates_by_kind",
            lambda: pg_learnings.quality_counts(org, ["n00001", "n00002"]),
        ),
        (
            "learning_candidates_org_kind",
            lambda: pg_learnings.quality_counts(org, None, source_kind="conversation_seeder"),
        ),
        ("learning_candidates_by_kind", lambda: pg_learnings.quality_counts(org, None)),
    )
    for index, call in reads:
        sql, args = await _sent(monkeypatch, call)
        custom, generic = await _plans(admin, sql, args)
        assert ("Index Only Scan", index) in {(n["Node Type"], n.get("Index Name")) for n in custom}
        for nodes in (custom, generic):
            assert {n["Node Type"] for n in nodes if "Scan" in n["Node Type"]} == {
                "Index Only Scan"
            }, (index, nodes)

    ids = [str(UUID(int=i)) for i in range(1, 51)]
    sql, args = await _sent(
        monkeypatch, lambda: learnings_repo.supporter_stats(org, "popular", ids)
    )
    literals = ", ".join(_literal(a) for a in args)
    await admin.execute(f"PREPARE q AS {sql}")
    plan = json.loads(await admin.fetchval(f"EXPLAIN (ANALYZE, FORMAT JSON) EXECUTE q({literals})"))
    await admin.execute("DEALLOCATE q")
    supporter_scans = [
        n for n in _nodes(plan[0]["Plan"]) if n.get("Relation Name") == "learning_supporters"
    ]
    assert supporter_scans, plan
    for node in supporter_scans:
        assert node["Actual Rows"] <= 50, node["Index Name"] if "Index Name" in node else node
    read = sum(n["Actual Rows"] * n["Actual Loops"] for n in supporter_scans)
    assert read <= 51 * len(ids), plan
    stats = await learnings_repo.supporter_stats(org, "popular", [str(popular)])
    assert (stats[0]["users"], stats[0]["sessions"], len(stats[0]["pairs"])) == (5_000, 5_000, 50)


async def test_a_popular_rules_counter_updates_are_hot(admin: Any) -> None:
    """1,000 filings of one rule by distinct users, each one counter update: at least 990
    of them are heap-only, so no index of the table grows with its support. The pool's
    sessions report their counts as they end."""
    org, cid = unique_org("pg-learn"), uuid.uuid4()
    for i in range(1_000):
        await _file(org, cid, _supporter(org, cid, f"u{i}", "s", T0 + timedelta(seconds=i)))
    await pg.close_pool()
    for _ in range(100):
        updated, hot = await admin.fetchrow(
            "SELECT n_tup_upd, n_tup_hot_upd FROM pg_stat_user_tables "
            "WHERE schemaname = 'loom' AND relname = 'learning_candidates'"
        )
        if updated >= 1_000:
            break
        await asyncio.sleep(0.1)
    assert updated == 1_000 and hot >= 990, (updated, hot)
    assert await _counters(admin, org, cid) == (1_000, 1_000, 1, 500.0)


# --- the target scale -------------------------------------------------------------------


async def _timed(
    call: Callable[[], Awaitable[Any]],
    after: Callable[[], Awaitable[Any]] | None = None,
    calls: int = 20,
) -> tuple[float, float]:
    """The median and the slowest of `calls` warm calls, in ms, each followed by `after`,
    untimed."""
    took = []
    for _ in range(calls + 1):
        started = time.perf_counter()
        await call()
        took.append((time.perf_counter() - started) * 1000)
        if after is not None:
            await after()
    took = took[1:]
    took.sort()
    return took[len(took) // 2], took[-1]


def _budget(op: str, shape: str | None = None) -> float:
    ms = OP_SHAPE_BUDGETS_P99_MS[op][shape] if shape else OP_BUDGETS_P99_MS[op]
    return ms * settings.latency_budget_multiplier


async def test_the_request_reads_stay_within_their_budgets_at_the_target_scale(
    admin: Any,
) -> None:
    """10,000 namespaces, 1,000,000 candidates and a namespace of 500 assistant rules, one
    backed by 100,000 sessions. The median of 20 warm calls of each read is within its
    op's budget: learnings.list of the 500, the review and the lineage reads of the
    popular rule, a named namespace's rollup and the org's (the `org_wide` shape), the
    org's again after 10,000 counter updates and decisions with the table's autovacuum
    off. A member of one namespace sends the named namespace's Postgres statement over
    the one name its scope lists, after the scope's own read of its grants."""
    org = unique_org("pg-learn")
    await _seed(admin, org, 1_000_000, 10_000, 0)
    popular = await _popular(admin, org, "popular", 500, 100_000)
    for table in ("learning_candidates", "learning_supporters"):
        await admin.execute(f"VACUUM ANALYZE loom.{table}")

    async def review() -> None:
        query = LearningsReviewInput(
            org=org, namespace="popular", candidate_id=str(popular), decision="reject"
        )
        assert (await learnings_app.handle_learnings_review(query)).new_status == "rejected"

    async def pending() -> None:
        await admin.execute(
            "UPDATE loom.learning_candidates SET status = 'pending', version = 1, "
            "decided_at = NULL WHERE org = $1 AND namespace = 'popular' AND candidate_id = $2",
            org,
            popular,
        )

    async def lineage() -> None:
        await learnings_repo.find_candidate(org, "popular", str(popular))
        await learnings_repo.supporter_stats(org, "popular", [str(popular)])

    def quality(namespace: str | None, kind: str | None) -> Callable[[], Awaitable[Any]]:
        query = LearningsQualityInput(org=org, namespace=namespace, source_kind=kind)
        return lambda: learnings_app.handle_learnings_quality(query)

    listing = LearningsListInput(org=org, namespace="popular", limit=500)
    reads: list[tuple[str, str, str | None, Callable[[], Awaitable[Any]], Any]] = [
        (
            "learnings.list",
            "500 rules",
            None,
            lambda: learnings_app.handle_learnings_list(listing),
            None,
        ),
        ("learnings.review", "the popular rule", None, review, pending),
        ("memory.lineage", "its reads", None, lineage, None),
        ("learnings.quality", "a named namespace", None, quality("n00042", None), None),
        (
            "learnings.quality",
            "the org, one kind",
            "org_wide",
            quality(None, "conversation_seeder"),
            None,
        ),
        ("learnings.quality", "the org", "org_wide", quality(None, None), None),
    ]
    report = []
    for op, what, shape, call, after in reads:
        median, slowest = await _timed(call, after)
        report.append(f"{op}, {what}: p50 {median:.1f} ms, max {slowest:.1f} ms")
        assert median <= _budget(op, shape), report

    # Pages whose rows changed since the vacuum: each entry there reads its heap row.
    await admin.execute("ALTER TABLE loom.learning_candidates SET (autovacuum_enabled = false)")
    await admin.execute(
        "UPDATE loom.learning_candidates SET support_sessions = support_sessions + 1 "
        "WHERE org = $1 AND memory_key = ANY($2::text[])",
        org,
        [f"k{i * 199}" for i in range(5_000)],
    )
    await admin.execute(
        "UPDATE loom.learning_candidates SET status = 'promoted', decided_at = now() "
        "WHERE org = $1 AND memory_key = ANY($2::text[])",
        org,
        [f"k{i * 199 + 97}" for i in range(5_000)],
    )
    for kind in ("conversation_seeder", None):
        median, slowest = await _timed(quality(None, kind))
        what = "one kind" if kind else "every kind"
        report.append(
            f"learnings.quality, the org, {what}, unvacuumed: p50 {median:.1f} ms, "
            f"max {slowest:.1f} ms"
        )
        assert median <= _budget("learnings.quality", "org_wide"), report
    print("\n" + "\n".join(report))
