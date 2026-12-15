"""The learnings queue under the Postgres authority (server/memory/store/pg_learnings.py):
what each path sends, in which transaction, under which lock and lease, against a
Postgres that records statements. A private write is one transaction of the org's
definition lock shared, the erasure ledger read and the write, with no lease; a private
review keeps its claim and the namespace's writer fence and decides by a compare-and-set;
a filing writes its candidate, supporter and counters in one transaction; the rollups
filter names through the org scope's one spelling. Under ClickHouse-only every path
sends the ClickHouse statements and opens no Postgres connection. What the statements do
to rows is in tests/integration/test_learnings_postgres.py."""

from __future__ import annotations

import asyncio
import json
from collections.abc import AsyncIterator, Callable
from contextlib import asynccontextmanager
from datetime import datetime
from typing import Any
from unittest.mock import AsyncMock

import asyncpg
import pytest
from fastapi import HTTPException

from server.auth import context
from server.core import lease_writes, leases, pg
from server.core.errors import PreconditionFailedError, ValidationError
from server.erasure.store import steps_ledgers
from server.memory.api.models_learnings import LearningsQualityInput, LearningsReviewInput
from server.memory.app import (
    assistant_learnings,
    blacklist_guard,
    curator_drafts,
    definition_queue,
    definition_review,
    learnings,
)
from server.memory.app import definition_drafts as drafts
from server.memory.app.pipeline_state import WorkflowState
from server.memory.domain import curator as codes
from server.memory.domain.definitions import PRIVATE_CANDIDATE_KINDS
from server.memory.store import learnings as learnings_repo
from server.memory.store import pg_learnings

ORG, NS = "o", "n"
CID = "00000000-0000-0000-0000-0000000000c1"
PROPOSED = datetime(2026, 1, 1)
LEDGER = "FROM loom.erasure_ledger"
FIND = "SELECT candidate_id, memory_key, memory_type"
LOCK = f"SELECT pg_advisory_xact_lock_shared({pg.DEFINITION_LOCK_KEY})"
FENCED_MANY = lease_writes.fenced_many


class _DB:
    """Each statement with the transaction it ran in (None outside one), the leases taken
    and let go among them, and answers scripted by a part of the statement."""

    def __init__(self) -> None:
        self.sent: list[tuple[str, tuple[Any, ...], int | None]] = []
        self.answers: dict[str, Any] = {}
        self.tx: int | None = None
        self.opened = 0
        self.lock_waits = 0
        self.drops: list[tuple[str, str]] = []

    def answer(self, sql: str, args: tuple[Any, ...]) -> Any:
        for part, value in self.answers.items():
            if part in sql:
                return value(*args) if callable(value) else value
        return None

    def statements(self) -> list[str]:
        return [sql for sql, _, _ in self.sent]


class _Conn:
    def __init__(self, db: _DB) -> None:
        self.db = db

    @asynccontextmanager
    async def transaction(self) -> AsyncIterator[None]:
        self.db.opened += 1
        self.db.tx = self.db.opened
        try:
            yield
        finally:
            self.db.tx = None

    def _log(self, sql: str, args: tuple[Any, ...]) -> None:
        self.db.sent.append((sql, args, self.db.tx))

    async def execute(self, sql: str, *args: Any, **_: Any) -> str:
        self._log(sql, args)
        if sql == LOCK and self.db.lock_waits:
            self.db.lock_waits -= 1
            raise asyncpg.exceptions.LockNotAvailableError("canceling statement")
        return "OK"

    async def fetch(self, sql: str, *args: Any, **_: Any) -> list[Any]:
        self._log(sql, args)
        return list(self.db.answer(sql, args) or [])

    async def fetchval(self, sql: str, *args: Any, **_: Any) -> Any:
        self._log(sql, args)
        return self.db.answer(sql, args)

    async def fetchrow(self, sql: str, *args: Any, **_: Any) -> Any:
        self._log(sql, args)
        return self.db.answer(sql, args)


class _CH:
    """ClickHouse: the statements it was sent."""

    def __init__(self) -> None:
        self.sent: list[tuple[str, dict[str, Any]]] = []
        self.answer: Callable[[str, dict[str, Any]], list[dict[str, Any]]] = lambda s, p: []

    async def query_all(self, sql: str, params: Any = None, **_: Any) -> list[dict[str, Any]]:
        self.sent.append((sql, dict(params or {})))
        return self.answer(sql, dict(params or {}))

    async def query_one(self, sql: str, params: Any = None, **_: Any) -> Any:
        rows = await self.query_all(sql, params)
        return rows[0] if rows else None

    async def insert(self, table: str, rows: Any, **_: Any) -> None:
        self.sent.append((f"INSERT INTO {table}", {"rows": rows}))

    async def execute(self, sql: str, params: Any = None, **_: Any) -> None:
        self.sent.append((sql, dict(params or {})))


@pytest.fixture
def ch(monkeypatch: pytest.MonkeyPatch) -> _CH:
    fake = _CH()
    monkeypatch.setattr("server.core.ch.get_client", lambda: fake)
    monkeypatch.setattr(learnings_repo, "_default_client", lambda: fake)
    return fake


@pytest.fixture
def db(monkeypatch: pytest.MonkeyPatch, ch: _CH) -> _DB:
    """The Postgres authority, with this Postgres; a lease is recorded among its
    statements (`TAKE <names>`, `LET GO <names> uncertain=<bool>`)."""
    state = _DB()

    @asynccontextmanager
    async def transaction() -> AsyncIterator[_Conn]:
        state.opened += 1
        state.tx = state.opened
        try:
            yield _Conn(state)
        finally:
            state.tx = None

    @asynccontextmanager
    async def connection() -> AsyncIterator[_Conn]:
        yield _Conn(state)

    async def fetch(sql: str, *args: Any) -> list[Any]:
        return await _Conn(state).fetch(sql, *args)

    async def fetchval(sql: str, *args: Any) -> Any:
        return await _Conn(state).fetchval(sql, *args)

    async def fetchrow(sql: str, *args: Any) -> Any:
        return await _Conn(state).fetchrow(sql, *args)

    @asynccontextmanager
    async def fenced_many(names: list[str], **_: Any) -> AsyncIterator[Any]:
        marks = [False]
        state.sent.append(("TAKE", tuple(names), state.tx))
        try:
            yield lambda value: marks.append(value)
        finally:
            state.sent.append(("LET GO", (*names, f"uncertain={marks[-1]}"), state.tx))

    @asynccontextmanager
    async def holding(name: str, **_: Any) -> AsyncIterator[bool]:
        state.sent.append(("TAKE", (name,), state.tx))
        yield True
        state.sent.append(("LET GO", (name,), state.tx))

    monkeypatch.setattr(pg, "enabled", lambda: True)
    monkeypatch.setattr(pg, "transaction", transaction)
    monkeypatch.setattr(pg, "connection", connection)
    monkeypatch.setattr(pg, "fetch", fetch)
    monkeypatch.setattr(pg, "fetchval", fetchval)
    monkeypatch.setattr(pg, "fetchrow", fetchrow)
    monkeypatch.setattr(lease_writes, "fenced_many", fenced_many)
    monkeypatch.setattr(leases, "holding", holding)
    return state


def _leases(db: _DB) -> list[tuple[str, tuple[Any, ...]]]:
    return [(sql, args) for sql, args, _ in db.sent if sql in ("TAKE", "LET GO")]


def _draft(**cols: Any) -> dict[str, Any]:
    return {
        "candidate_id": CID,
        "org": ORG,
        "namespace": NS,
        "memory_key": "definition/c",
        "memory_type": "definition",
        "proposed_value": json.dumps({"term": "Revenue"}),
        "supporter_count": 3,
        "confidence_avg": 0.0,
        "supporters": [],
        "rationale": "private SQL",
        "source_kind": "query_history",
        "status": "pending",
        "proposed_at": PROPOSED,
        "decided_at": None,
        "decided_by": "",
        "decision_reason": "",
        "version": 5,
        **cols,
    }


# --- a private write ---------------------------------------------------------------------


async def test_a_private_persist_is_one_transaction_of_the_lock_the_ledger_and_the_write(
    db: _DB, ch: _CH
) -> None:
    await definition_queue.persist(_draft())

    assert _leases(db) == [] and ch.sent == []
    (tx,) = {t for _, _, t in db.sent}
    assert tx is not None
    lock_timeout, lock, ledger, write = db.sent
    assert lock_timeout[0].startswith("SET LOCAL lock_timeout")
    assert lock[:2] == (LOCK, (ORG,))
    assert LEDGER in ledger[0] and ledger[0].endswith("LIMIT $6")
    # Every user's erasure counts (no candidate names its evidence's users), at most 100.
    assert ledger[1][0] == ORG and ledger[1][3:] == (NS, None, 100)
    assert write[0] == pg_learnings.UPSERT
    assert write[1][2] == CID and write[1][-1] == ""  # the key, and the default evidence


@pytest.mark.parametrize(
    "erasures",
    [
        [{"scope_type": "namespace", "scope_value": NS}],
        [{"scope_type": "user_id", "scope_value": "anyone"}],
        # A full page counts as reaching, whatever it names.
        [{"scope_type": "namespace_list", "scope_value": json.dumps(["other"])}] * 100,
    ],
)
async def test_an_erasure_that_may_reach_the_namespace_refuses_the_write(
    db: _DB, erasures: list[dict[str, str]]
) -> None:
    db.answers[LEDGER] = erasures
    with pytest.raises(definition_queue.EvidenceErased):
        await definition_queue.persist(_draft())
    assert pg_learnings.UPSERT not in db.statements()


async def test_a_page_short_of_full_that_names_other_namespaces_lets_the_write_through(
    db: _DB,
) -> None:
    db.answers[LEDGER] = [{"scope_type": "namespace_list", "scope_value": json.dumps(["x"])}] * 99
    await definition_queue.persist(_draft())
    assert db.statements()[-1] == pg_learnings.UPSERT


async def test_a_lock_wait_past_the_bound_answers_a_retryable_503_and_the_pass_store_busy(
    db: _DB,
) -> None:
    db.lock_waits = 2
    with pytest.raises(pg_learnings.LearningsBusy) as busy:
        await definition_queue.persist(_draft())
    assert busy.value.status_code == 503 and busy.value.extra["retry_after_s"] == 1
    draft = _draft(source_kind="curator_draft")
    assert await curator_drafts.write(draft, 0.0) == codes.QUESTION_STORE_BUSY
    assert pg_learnings.INSERT_FIRST not in db.statements()


@pytest.mark.parametrize("column", ["rationale", "evidence", "memory_key"])
async def test_text_postgres_cannot_store_is_refused_before_any_statement(
    db: _DB, column: str
) -> None:
    with pytest.raises(ValidationError, match=f"`{column}`"):
        await definition_queue.persist(_draft(**{column: "a\x00b"}))
    assert db.sent == []


async def test_a_curator_draft_is_the_inserts_key_conflict_with_no_claim(db: _DB) -> None:
    """No row back is a row already there: `already_drafted`, as a claim that found the
    candidate answers on ClickHouse-only."""
    draft = _draft(source_kind="curator_draft")
    db.answers[pg_learnings.INSERT_FIRST] = 1
    assert await curator_drafts.write(draft, 0.0) == codes.QUESTION_DRAFTED
    db.answers[pg_learnings.INSERT_FIRST] = None
    assert await curator_drafts.write(draft, 0.0) == codes.QUESTION_ALREADY_DRAFTED
    assert _leases(db) == []
    assert db.statements().count(pg_learnings.INSERT_FIRST) == 2


# --- a definition draft ----------------------------------------------------------------


@pytest.fixture
def drafting(monkeypatch: pytest.MonkeyPatch, db: _DB) -> dict[str, Any]:
    """`definition_drafts.draft` over one candidate row; the queue's two Postgres writes
    act on it as their statements do."""
    from server.llm import client, customer
    from server.llm.client import LLMResult

    state: dict[str, Any] = {"row": None, "first": [], "rewrites": [], "read": None}

    async def find(*_: Any, **__: Any) -> Any:
        # What a read before a concurrent change saw, once one is scripted.
        return state["read"] or state["row"]

    async def insert_first(row: dict[str, Any]) -> bool:
        state["first"].append(row["candidate_id"])
        if state["row"] is not None or state.get("taken"):
            return False
        state["row"] = dict(row)
        return True

    async def rewrite(row: dict[str, Any], read_version: int) -> bool:
        state["rewrites"].append(read_version)
        held = state["row"]
        if held is None or held["status"] != "pending" or held["version"] != read_version:
            return False
        state["row"] = dict(row)
        return True

    class Model:
        async def complete(self, *_: Any, **__: Any) -> LLMResult:
            if state.get("meanwhile"):
                state["meanwhile"]()
            text = '{"term":"Revenue","body":"Sum of sales."}'
            return LLMResult(text=text, tokens_in=1, tokens_out=1, provider="f", model="f")

    monkeypatch.setattr(drafts.learnings, "find_candidate", find)
    monkeypatch.setattr(drafts.definition_queue, "insert_first", insert_first)
    monkeypatch.setattr(drafts.definition_queue, "rewrite_null_draft", rewrite)
    monkeypatch.setattr(drafts, "namespace_over_cap", AsyncMock(return_value=False))
    monkeypatch.setattr(drafts, "require_draft_fleet", AsyncMock())
    monkeypatch.setattr(customer, "require", AsyncMock())
    monkeypatch.setattr(client, "get_llm_client", Model)
    return state


async def _draft_definition() -> str:
    return await drafts.draft(
        ORG,
        NS,
        kind="query_history",
        resource_id="source/hash",
        evidence={"sql": "SELECT 1"},
        rests_on={"sql": "SELECT 1"},
        supporters=3,
        still_valid=AsyncMock(return_value=True),
    )


async def test_a_definition_draft_takes_no_claim_and_writes_over_its_placeholder(
    drafting: dict[str, Any], db: _DB
) -> None:
    cid = await _draft_definition()
    assert _leases(db) == []
    assert drafting["first"] == [cid]
    first_version = drafting["rewrites"][0]
    assert json.loads(drafting["row"]["proposed_value"])["term"] == "Revenue"
    assert drafting["row"]["version"] > first_version


async def test_a_second_writer_of_a_definition_draft_gets_the_claimed_id_and_no_model_call(
    drafting: dict[str, Any],
) -> None:
    """Its insert met the first writer's row: it returns the id before any model call."""
    drafting["taken"] = True
    assert await _draft_definition() == drafts.candidate_id(ORG, NS, "query_history", "source/hash")
    assert drafting["rewrites"] == []


@pytest.mark.parametrize("change", ["decided", "moved"])
async def test_a_placeholder_decided_or_moved_after_its_read_is_not_overwritten(
    drafting: dict[str, Any], change: str
) -> None:
    """The model's text goes over the placeholder only at the version the writer read."""

    def meanwhile() -> None:
        row = drafting["row"]
        drafting["read"] = dict(row)
        row.update(
            {"status": "rejected"} if change == "decided" else {"version": row["version"] + 1}
        )

    drafting["meanwhile"] = meanwhile
    await _draft_definition()
    assert drafting["row"]["proposed_value"] == "null"
    assert drafting["rewrites"] == [drafting["read"]["version"]]


def test_the_placeholders_rewrite_is_guarded_by_its_status_text_and_version() -> None:
    assert pg_learnings.REWRITE_NULL_DRAFT.endswith(
        "AND status = 'pending' AND proposed_value = 'null' AND version = $7 RETURNING 1"
    )


# --- a private review --------------------------------------------------------------------

_FIND = "WHERE org = $1 AND namespace = $2 AND candidate_id = $3"
_DECIDE = "UPDATE loom.learning_candidates SET status = $5"


@pytest.fixture
def review(monkeypatch: pytest.MonkeyPatch, db: _DB) -> _DB:
    """A private query-history draft the caller administers, read from Postgres."""
    from server.memory.app import learning_access

    monkeypatch.setattr(learnings, "private_candidates_visible", AsyncMock(return_value=True))
    monkeypatch.setattr(learning_access, "private_candidates_visible", AsyncMock(return_value=True))
    monkeypatch.setattr(definition_review, "require_draft_fleet", AsyncMock())
    db.answers[FIND] = [_draft()]
    db.answers[_DECIDE] = 1
    return db


async def _reject(namespace: str = NS, reason: str = "") -> Any:
    return await learnings.handle_learnings_review(
        LearningsReviewInput(
            org=ORG, namespace=namespace, candidate_id=CID, decision="reject", reason=reason
        )
    )


async def test_a_private_review_holds_its_claim_and_the_namespaces_fence_around_its_decision(
    review: _DB, ch: _CH
) -> None:
    out = await _reject()
    assert out.new_status == "rejected"
    events: list[Any] = []
    for sql, args, _ in review.sent:
        if sql in ("TAKE", "LET GO"):
            events.append((sql, args))
        elif LEDGER in sql:
            events.append("ledger check")
        elif sql.startswith(_DECIDE):
            events.append("decided row")
    claim = f"definition.review/{ORG}/{NS}/{CID}"
    fence = f"definition.writer/{ORG}/{NS}"
    assert events == [
        ("TAKE", (claim,)),
        ("TAKE", (fence,)),
        "ledger check",
        "decided row",
        ("LET GO", (fence, "uncertain=False")),
        ("LET GO", (claim,)),
    ]
    # The ledger read is the bounded one, on no transaction; no ClickHouse statement.
    ledger = next(s for s in review.sent if LEDGER in s[0])
    assert ledger[1][-1] == 100 and ledger[2] is None
    assert ch.sent == []


async def test_a_namespace_erasure_waits_at_its_barrier_until_the_review_lets_the_fence_go(
    monkeypatch: pytest.MonkeyPatch, review: _DB
) -> None:
    """An erasure registered after the review's ledger check: its Postgres step fails at
    the namespace's fence while the review publishes and decides (the saga runs it again),
    and passes once the review let the fence go."""
    from server.erasure.store import steps_pg
    from tests.unit.definition_queue_fake import install

    monkeypatch.setattr(lease_writes, "fenced_many", FENCED_MANY)
    install(monkeypatch)
    entered, resume = asyncio.Event(), asyncio.Event()

    async def decide(*_: Any, **__: Any) -> str:
        entered.set()
        await resume.wait()
        return "decided"

    @asynccontextmanager
    async def dedicated(**_: Any) -> AsyncIterator[_Conn]:
        yield _Conn(review)

    monkeypatch.setattr(pg_learnings, "decide", decide)
    monkeypatch.setattr(pg, "dedicated", dedicated)
    monkeypatch.setattr(steps_pg, "_mark_step", AsyncMock())
    task = asyncio.create_task(_reject())
    try:
        await asyncio.wait_for(entered.wait(), 1)
        with pytest.raises(lease_writes.FenceUnavailableError):
            await steps_pg.delete_pg_learnings_by_namespace(ORG, NS)
    finally:
        resume.set()
        await task
    assert await steps_pg.delete_pg_learnings_by_namespace(ORG, NS) == 0


async def test_reviews_in_two_namespaces_of_an_org_take_two_fences(review: _DB) -> None:
    await _reject("n1")
    await _reject("n2")
    fences = [args[0] for sql, args in _leases(review) if sql == "TAKE" and "writer" in args[0]]
    assert fences == [f"definition.writer/{ORG}/n1", f"definition.writer/{ORG}/n2"]


async def test_the_decided_row_is_a_compare_and_set_on_the_version_read(review: _DB) -> None:
    await _reject(reason="not ours")
    ((sql, args, _),) = [s for s in review.sent if s[0].startswith(_DECIDE)]
    # The decision columns alone, never the text, over the version the review read.
    assert "proposed_value" not in sql and "WHERE org = $1" in sql and "version = $4" in sql
    assert args[:5] == (ORG, NS, CID, 5, "rejected")
    assert args[7] == "not ours" and args[8] > 5


@pytest.mark.parametrize(("held", "refusal"), [(None, HTTPException), (1, PreconditionFailedError)])
async def test_a_decision_over_a_row_erased_or_changed_is_refused_and_lets_the_fence_go(
    review: _DB, held: Any, refusal: type[Exception]
) -> None:
    """A user erasure deleted the draft since the read (404), or blanked it at a newer
    version (refused): nothing was written, so the fence is not left to expire."""
    review.answers[_DECIDE] = None
    review.answers["SELECT 1 FROM loom.learning_candidates"] = held
    with pytest.raises(refusal) as refused:
        await _reject()
    if isinstance(refused.value, HTTPException):
        assert refused.value.status_code == 404
    assert ("LET GO", (f"definition.writer/{ORG}/{NS}", "uncertain=False")) in _leases(review)


async def test_a_decision_that_waited_past_the_lock_bound_lets_the_fence_go(
    review: _DB,
) -> None:
    """The lock wait aborted the transaction before its write: the outcome is known."""
    review.lock_waits = 1
    with pytest.raises(pg_learnings.LearningsBusy):
        await _reject()
    assert not any(s.startswith(_DECIDE) for s in review.statements())
    assert ("LET GO", (f"definition.writer/{ORG}/{NS}", "uncertain=False")) in _leases(review)


def _cancelled(in_commit: bool) -> asyncio.CancelledError:
    e = asyncio.CancelledError()
    if in_commit:
        pg.mark_commit_in_flight(e)
    return e


@pytest.mark.parametrize(
    ("error", "may_have_committed"),
    [
        (pg.PgPoolBusyError("pool busy"), False),
        (pg.PostgresUnavailableError("down"), False),
        (_cancelled(in_commit=False), False),
        (pg.PostgresUnavailableError("commit lost", outcome_unknown=True), True),
        (_cancelled(in_commit=True), True),
    ],
)
async def test_a_failed_decision_leaves_the_fence_uncertain_only_when_it_may_have_committed(
    monkeypatch: pytest.MonkeyPatch,
    review: _DB,
    error: BaseException,
    may_have_committed: bool,
) -> None:
    monkeypatch.setattr(pg_learnings, "decide", AsyncMock(side_effect=error))
    with pytest.raises(type(error)):
        await _reject()
    fence = f"definition.writer/{ORG}/{NS}"
    assert ("LET GO", (fence, f"uncertain={may_have_committed}")) in _leases(review)


@pytest.mark.parametrize("field", ["reason", "approver", "decided_by"])
async def test_an_unstorable_reason_or_name_is_refused_before_anything_is_read(
    monkeypatch: pytest.MonkeyPatch, review: _DB, field: str
) -> None:
    """`decided_by`: the deciding person's name, which a private draft's decided row
    records."""
    if field == "decided_by":
        monkeypatch.setattr(learnings, "deciding_actor", lambda: "human:a\x00")
    named = {} if field == "decided_by" else {field: "a\x00"}
    with pytest.raises(ValidationError, match=f"`{field}`"):
        await learnings.handle_learnings_review(
            LearningsReviewInput(
                org=ORG, namespace=NS, candidate_id=CID, decision="reject", **named
            )
        )
    assert review.sent == []


async def test_a_redactions_scrub_holds_the_claim_and_no_fence(db: _DB) -> None:
    await definition_review._scrub(ORG, NS, CID)
    claim = f"definition.review/{ORG}/{NS}/{CID}"
    assert _leases(db) == [("TAKE", (claim,)), ("LET GO", (claim,))]
    ((sql, args, tx),) = [s for s in db.sent if s[0].startswith("UPDATE")]
    assert sql.startswith("UPDATE loom.learning_candidates SET proposed_value = ''")
    assert "version = version + 1" in sql and args == (ORG, NS, CID) and tx is not None
    assert all(f"'{k}'" in sql for k in PRIVATE_CANDIDATE_KINDS)


async def test_learnings_queue_delete_takes_no_fence_under_postgres_and_the_orgs_otherwise(
    monkeypatch: pytest.MonkeyPatch, db: _DB
) -> None:
    monkeypatch.setattr(steps_ledgers, "_delete_many", AsyncMock(return_value=2))
    taken: list[str] = []

    @asynccontextmanager
    async def fenced(name: str, **_: Any) -> AsyncIterator[Any]:
        taken.append(name)
        yield lambda _uncertain: None

    monkeypatch.setattr(steps_ledgers.lease_writes, "fenced", fenced)
    assert await steps_ledgers.delete_learnings_queue_by_namespace(ORG, NS) == 2
    assert taken == []
    monkeypatch.setattr(pg, "enabled", lambda: False)
    assert await steps_ledgers.delete_learnings_queue_by_namespace(ORG, NS) == 2
    assert taken == [f"definition.writer/{ORG}"]


# --- an assistant rule's filing ---------------------------------------------------------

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
_SUPPORTER_INSERT = "INSERT INTO loom.learning_supporters"
_SUPPORTER_EXISTS = "SELECT 1 FROM loom.learning_supporters"
_PENDING_RULE = _draft(source_kind="assistant_turn", version=1, proposed_value='"rule"')


def _state(user_id: str = "alice", session_id: str = "s1", **extra: Any) -> WorkflowState:
    fields: dict[str, Any] = {"messages": list(_MESSAGES), **extra}
    return WorkflowState(
        org=ORG,
        namespace=NS,
        agent="bot",
        rule_agent="bot",
        user_id=user_id,
        session_id=session_id,
        **fields,
    )


@pytest.fixture
def filing(monkeypatch: pytest.MonkeyPatch, db: _DB) -> _DB:
    drops: list[tuple[str, str]] = []

    def record_drop(org: str, ns: str, stage: str, reason: str, **_: Any) -> None:
        drops.append((stage, reason))

    monkeypatch.setattr(assistant_learnings, "record_drop", record_drop)
    monkeypatch.setattr(blacklist_guard, "find_match", AsyncMock(return_value=None))
    monkeypatch.setattr("server.core.pg.sleep", AsyncMock())
    db.answers[pg_learnings.RULE_PROMOTED] = {"live": False, "headless": []}
    db.drops = drops
    return db


async def _file(state: WorkflowState | None = None, fact: dict[str, Any] | None = None) -> int:
    return await assistant_learnings.file_assistant_rules(state or _state(), [fact or _FACT])


def _filing_tx(db: _DB) -> list[str]:
    txs = {t for _, _, t in db.sent if t is not None}
    assert len(txs) == 1
    return [sql for sql, _, t in db.sent if t is not None]


async def test_a_first_filing_writes_candidate_supporter_and_counters_from_the_aggregate(
    filing: _DB, ch: _CH
) -> None:
    filing.answers[_SUPPORTER_INSERT] = 1
    assert await _file() == 1
    lock_timeout, lock, find, upsert, supporter, counters = _filing_tx(filing)
    assert lock == LOCK and _FIND in find and upsert == pg_learnings.UPSERT
    assert supporter.startswith(_SUPPORTER_INSERT) and "DO NOTHING RETURNING 1" in supporter
    assert counters == pg_learnings._SUPPORT_SET
    # Read before it, on no transaction, as a ClickHouse-only filing reads them; no
    # ClickHouse statement.
    candidate, promoted, backed = filing.sent[:3]
    assert FIND in candidate[0] and promoted[0] == pg_learnings.RULE_PROMOTED
    assert backed[0].startswith(_SUPPORTER_EXISTS)
    assert {candidate[2], promoted[2], backed[2]} == {None}
    assert ch.sent == []


@pytest.mark.parametrize("new", [True, False])
async def test_a_filing_of_a_candidate_found_moves_its_counters_only_for_a_new_supporter_row(
    filing: _DB, new: bool
) -> None:
    """A supporter row a racing filing of the same session wrote between the read and the
    insert: the insert writes nothing and the counters stay."""
    filing.answers[FIND] = [_PENDING_RULE]
    filing.answers[_SUPPORTER_INSERT] = 1 if new else None
    assert await _file() == int(new)
    sent = _filing_tx(filing)
    assert sent[3] == pg_learnings.UPSERT
    assert (pg_learnings._SUPPORT_UP in sent) is new
    assert pg_learnings._SUPPORT_SET not in sent
    # The rule is filed, so whether it was promoted is not read.
    assert pg_learnings.RULE_PROMOTED not in filing.statements()


async def test_a_session_restating_a_rule_it_backs_writes_nothing_and_opens_no_transaction(
    filing: _DB,
) -> None:
    filing.answers[FIND] = [_PENDING_RULE]
    filing.answers[_SUPPORTER_EXISTS] = 1
    assert await _file() == 0
    assert {t for _, _, t in filing.sent} == {None}
    assert pg_learnings.RULE_PROMOTED not in filing.statements()


@pytest.mark.parametrize("case", ["decided", "already_promoted", "backed"])
async def test_a_filing_that_writes_no_supporter_checks_no_quote(
    monkeypatch: pytest.MonkeyPatch, filing: _DB, case: str
) -> None:
    """The user's quote matches a pattern, but no quote is stored: no hit is counted."""
    from types import SimpleNamespace

    async def find_match(*, value: str, **_: Any) -> Any:
        return SimpleNamespace(pattern_id="p", scope="global") if "refund my" in value else None

    note_hit = AsyncMock()
    monkeypatch.setattr(blacklist_guard, "find_match", find_match)
    monkeypatch.setattr(blacklist_guard, "note_hit", note_hit)
    if case == "decided":
        filing.answers[FIND] = [{**_PENDING_RULE, "status": "rejected"}]
    elif case == "already_promoted":
        filing.answers[pg_learnings.RULE_PROMOTED] = {"live": True, "headless": []}
    else:
        filing.answers[FIND] = [_PENDING_RULE]
        filing.answers[_SUPPORTER_EXISTS] = 1
    assert await _file() == 0
    note_hit.assert_not_awaited()
    assert filing.drops == ([] if case == "backed" else [("learnings.file", case)])
    # A new supporter's quote is checked, counted and stored blank.
    filing.answers[_SUPPORTER_EXISTS] = None
    filing.answers[FIND] = [_PENDING_RULE]
    filing.answers[_SUPPORTER_INSERT] = 1
    assert await _file() == 1
    note_hit.assert_awaited_once_with("p")
    ((_, args, _),) = [s for s in filing.sent if s[0].startswith(_SUPPORTER_INSERT)]
    assert args[8] == "" and args[9].startswith(_RULE)


async def test_a_filing_set_its_counters_even_when_its_supporter_row_was_there(
    filing: _DB,
) -> None:
    """A supporter the boot's copy moved with no candidate: the filing that creates the
    candidate counts it."""
    filing.answers[_SUPPORTER_EXISTS] = 1
    filing.answers[_SUPPORTER_INSERT] = None
    assert await _file() == 1
    assert _filing_tx(filing)[-1] == pg_learnings._SUPPORT_SET


async def test_four_lock_waits_then_a_success_file_the_rule_and_a_fifth_drops_it(
    filing: _DB,
) -> None:
    filing.answers[_SUPPORTER_INSERT] = 1
    filing.lock_waits = 4
    state = _state()
    assert await _file(state) == 1 and state.errors == []
    filing.lock_waits = 5
    state = _state()
    assert await _file(state) == 0
    assert state.errors == ["learnings_queue_failed:assistant_rule_refund_escalation"]


async def test_an_unstorable_quote_is_stored_blank(filing: _DB) -> None:
    messages = [{"role": "user", "content": "refund\x00 please"}, _MESSAGES[1]]
    filing.answers[_SUPPORTER_INSERT] = 1
    assert await _file(_state(messages=messages)) == 1
    ((_, args, _),) = [s for s in filing.sent if s[0].startswith(_SUPPORTER_INSERT)]
    asked, said = args[8], args[9]
    assert asked == "" and said.startswith(_RULE)


@pytest.mark.parametrize("field", ["user_id", "session_id", "key"])
async def test_an_unstorable_name_drops_the_rule_before_any_statement(
    filing: _DB, field: str
) -> None:
    state = _state(**{field: "u\x00"}) if field != "key" else _state()
    fact = {**_FACT, "key": "k\x00"} if field == "key" else _FACT
    assert await _file(state, fact) == 0
    assert filing.sent == [] and filing.drops == [("learnings.file", "unstorable")]


@pytest.mark.parametrize(
    ("live", "headless", "served", "expected"),
    [(True, [], False, True), (False, [], False, False), (False, ["learning://x"], True, True)],
)
async def test_rule_promoted_reads_postgres_and_clickhouse_only_for_a_copied_rule_with_no_head(
    db: _DB, ch: _CH, live: bool, headless: list[str], served: bool, expected: bool
) -> None:
    db.answers[pg_learnings.RULE_PROMOTED] = {"live": live, "headless": headless}
    ch.answer = lambda sql, params: [{"n": int(served)}]
    assert await learnings_repo.rule_promoted(ORG, NS, "bot", "k") is expected
    assert db.statements() == [pg_learnings.RULE_PROMOTED]
    if headless:
        ((sql, params),) = ch.sent
        assert "FROM loom.documents FINAL" in sql and params["uris"] == headless
    else:
        assert ch.sent == []


# --- the rollups --------------------------------------------------------------------------


def _group(ns: str, private: bool, pending: int, promoted: int, rejected: int) -> dict[str, Any]:
    return {
        "namespace": ns,
        "private": private,
        "pending": pending,
        "promoted": promoted,
        "rejected": rejected,
    }


@pytest.fixture
def rollup(monkeypatch: pytest.MonkeyPatch, db: _DB, ch: _CH) -> dict[str, Any]:
    """`context.admitted` answers through this ClickHouse the names it is asked about, but
    `hidden`; the caller administers `admin_of`."""
    from server.observability import budget_shape

    state: dict[str, Any] = {"hidden": set(), "admin_of": set(), "asked": [], "shape": []}

    def admit(sql: str, params: dict[str, Any]) -> list[dict[str, Any]]:
        assert "FROM loom." not in sql  # the fragment reads no table
        return [{"namespace": n} for n in params["admit_names"] if n not in state["hidden"]]

    async def visible_in(org: str, names: list[str]) -> list[str]:
        state["asked"].append(list(names))
        return [n for n in names if n in state["admin_of"]]

    ch.answer = admit
    monkeypatch.setattr(learnings, "private_candidates_visible_in", visible_in)
    monkeypatch.setattr(context, "current_auth", lambda: object())
    monkeypatch.setattr(learnings, "note_budget_shape", state["shape"].append)
    monkeypatch.setattr(budget_shape, "note_budget_shape", state["shape"].append)
    return state


async def test_a_members_rollup_reads_its_listed_namespaces_alone_with_no_clickhouse_statement(
    monkeypatch: pytest.MonkeyPatch, rollup: dict[str, Any], db: _DB, ch: _CH
) -> None:
    """A member's filter admits exactly the names it lists, so they are read as they are."""
    scope = context.OrgScopeFilter(
        accessible=True,
        where=" AND namespace IN {ns_list:Array(String)}",
        params={"ns_list": ["a", "b"]},
        names=("a", "b"),
    )
    monkeypatch.setattr(context, "resolve_org_scope", AsyncMock(return_value=scope))
    db.answers[pg_learnings._COUNTS] = [_group("a", False, 1, 2, 2)]
    out = await learnings.handle_learnings_quality(LearningsQualityInput(org=ORG))
    ((sql, args, _),) = db.sent
    assert "namespace = ANY($2::text[])" in sql and args[1] == ["a", "b"]
    assert ch.sent == []
    assert [(r.namespace, r.approve_ratio) for r in out.rows] == [("a", 0.5)]
    assert rollup["shape"] == []


async def test_an_org_wide_rollup_groups_the_org_then_keeps_the_admitted_names(
    monkeypatch: pytest.MonkeyPatch, rollup: dict[str, Any], db: _DB, ch: _CH
) -> None:
    scope = context.OrgScopeFilter(
        accessible=True, where=" AND namespace NOT IN {ns_hidden:Array(String)}", params={}
    )
    monkeypatch.setattr(context, "resolve_org_scope", AsyncMock(return_value=scope))
    rollup["hidden"] = {"secret"}
    rollup["admin_of"] = {"a"}
    db.answers[pg_learnings._COUNTS] = [
        _group("a", False, 1, 1, 0),
        _group("a", True, 3, 0, 1),
        _group("b", False, 5, 0, 0),
        _group("b", True, 7, 0, 0),
        _group("c", True, 2, 0, 0),  # every row private and hidden: no row
        _group("secret", False, 9, 0, 0),
    ]
    out = await learnings.handle_learnings_quality(LearningsQualityInput(org=ORG, source_kind=None))
    ((sql, args, _),) = db.sent
    assert "namespace" not in sql.split("WHERE")[1].split("GROUP BY")[0] and args == (ORG,)
    # The names it grouped, after the statement.
    assert [params for _, params in ch.sent] == [{"admit_names": ["a", "b", "c", "secret"]}]
    # One question about the admitted names that hold a private group; none per name.
    assert rollup["asked"] == [["a", "b", "c"]]
    assert [(r.namespace, r.pending, r.promoted, r.rejected) for r in out.rows] == [
        ("b", 5, 0, 0),
        ("a", 4, 1, 1),
    ]
    assert rollup["shape"] == ["org_wide"]


async def test_admitted_cuts_the_names_to_one_parameters_bound(
    monkeypatch: pytest.MonkeyPatch, ch: _CH
) -> None:
    from server.core import ch_params

    scope = context.OrgScopeFilter(accessible=True, where="", params={})
    ch.answer = lambda sql, params: [{"namespace": n} for n in params["admit_names"]]
    names = [f"{i:0>60}" for i in range(3000)]
    assert await context.admitted(scope, names) == names
    assert len(ch.sent) > 1 and all(ch_params.fits(p["admit_names"]) for _, p in ch.sent)


async def test_the_reminders_drafts_count_reads_the_private_drafts_that_hold_their_text(
    db: _DB,
) -> None:
    await pg_learnings.quality_counts(ORG, [NS], private_drafts=True)
    ((sql, args, _),) = db.sent
    assert "proposed_value <> ''" in sql and pg_learnings.PRIVATE_KINDS_SQL in sql
    assert args == (ORG, [NS])


# --- ClickHouse-only ------------------------------------------------------------------------


async def test_clickhouse_only_sends_clickhouse_statements_and_opens_no_postgres_connection(
    monkeypatch: pytest.MonkeyPatch, ch: _CH
) -> None:
    def refuse(*_: Any, **__: Any) -> Any:
        raise AssertionError("a Postgres statement under ClickHouse-only")

    for name in ("transaction", "connection", "fetch", "fetchval", "fetchrow", "dedicated"):
        monkeypatch.setattr(pg, name, refuse)
    monkeypatch.setattr(pg, "enabled", lambda: False)
    await learnings_repo.find_candidate(ORG, NS, CID)
    await learnings_repo.list_by_status(ORG, NS, "pending")
    await learnings_repo.supporter_stats(ORG, NS, [CID])
    await learnings_repo.rule_promoted(ORG, NS, "bot", "k")
    await learnings_repo.open_curator_drafts(ORG, NS, limit=20)
    await learnings_repo.curator_draft_decisions(ORG, NS)
    await learnings_repo.insert_row(_draft())
    await learnings_repo.find_candidate_for_promotion(ORG, NS, "k", PROPOSED, 60)
    tables = [sql for sql, _ in ch.sent]
    assert len(tables) == 8
    assert all("loom.learnings_queue" in sql or "learnings_supporters" in sql for sql in tables)
