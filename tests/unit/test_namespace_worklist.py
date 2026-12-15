"""namespace.worklist: kinds in the fixed order with each kind's whole count, a kind
above the caller's role named and never counted, a kind whose lister fails named as
unavailable, `kinds` choosing what is listed, the reviews that need a person as entries
in the stewardship list's order, the facts whose cited document changed or is gone as the
citing rule names them, the curator's drafted answers listed to an admin without their
text, the corrections that stopped or whose plan waits listed to an admin whole and to a
writer by opener, the served sum on every call, each item's steward from the one stewardship read,
the runs a key was served to with nulls where they were not read, the authority's head
check after the limit, every read inside the published barrier, and no partial answer
from the statements."""

from __future__ import annotations

import asyncio
import dataclasses
import inspect
import logging
import re
import uuid
from datetime import UTC, date, datetime, timedelta
from typing import Any, cast, get_args

import pytest
from clickhouse_connect.driver.binding import format_bind_value
from pydantic import ValidationError

from server.auth import agents
from server.core import ch_params
from server.core.ch import sequential_reads, sequential_reads_var, statement_timeout_var
from server.core.errors import BackendUnavailableError, OverloadedError
from server.core.naming import SENTINEL
from server.identity.api import models_worklist
from server.identity.api.models_worklist import (
    NamespaceWorklistInput,
    NamespaceWorklistOutput,
    WorklistItem,
)
from server.identity.app import namespace_validate, namespace_worklist, skill_worklist
from server.identity.app import skills as skills_app
from server.identity.app.request_scope import request_scope
from server.identity.domain.read_scope import WHOLE_NAMESPACE, ReadFilters, read_filters_bound
from server.identity.store import skills as skills_store
from server.knowledge.app import suite_stores
from server.knowledge.app import worklist as knowledge_worklist
from server.knowledge.domain.drafts import OpenCounts, OpenDraft, OpenRow
from server.knowledge.store import corrections as corrections_store
from server.knowledge.store import reports as reports_store
from server.memory.api.models_lifecycle import (
    DefinitionClaim,
    DefinitionDispute,
    MemoryDefinitionsDisputesOutput,
)
from server.memory.api.models_stewardship import StewardshipItem, StewardshipReview
from server.memory.app import curator_citing, upstream_worklist, user_corrections_worklist
from server.memory.app import definition_disputes as disputes_app
from server.memory.app import stewardship as stewardship_app
from server.memory.app import worklist as worklist_app
from server.memory.app.pg_admission import ProjectionBehindError
from server.memory.app.search import pg_validation
from server.memory.domain import curator as curator_codes
from server.memory.domain import stewardship as stewardship_rules
from server.memory.domain import trust
from server.memory.domain import worklist as worklist_rules
from server.memory.domain.definition_disputes import ALLOWED, ALTERNATIVES, BOTH_STAND, State
from server.memory.domain.definitions import CURATOR_DRAFT_KIND
from server.memory.domain.worklist import (
    EVIDENCE_CHANGED,
    GRADED_COVERS,
    KINDS,
    LISTING_ROLES,
    OWNER_SETTLES,
    RUNS_EXAMINED,
    Caller,
    Entry,
    Kind,
    run_numbers,
)
from server.memory.store import curator as curator_store
from server.memory.store import learnings as learnings_store
from server.memory.store import lifecycle, receipt_reads
from server.memory.store import user_corrections as user_corrections_store
from server.memory.store import worklist as worklist_store
from server.observability import degradations
from server.observability.consumer import INSPECTOR_CONSUMERS
from server.operations.registry import OPERATIONS_BY_NAME
from server.settings.catalog import OP_BUDGETS_P99_MS
from server.tasks.app import questions as questions_app
from server.tasks.domain.session_runs import SESSION_RUN_ID_SQL
from server.tasks.store import questions as questions_store
from server.transport import mcp_op
from tests.unit.ch_fake import RecordingCH

AT = datetime(2026, 1, 2, 3, 4, 5)
RANKING = "LIMIT {lim:UInt32} BY kind"
USAGE = "FROM loom.memory_usage_totals"
SERVED_SUM = "SELECT sum(served) AS served"
RUNS = "FROM loom.read_receipts"
DRAFTS = "FROM loom.learnings_queue FINAL"
# The citing rule and the two draft reads as the worklist imports them: every test runs
# with stand-ins in their place.
STALE_CITING = worklist_app.stale_citing
DRAFT_COUNT = learnings_store.open_curator_drafts
DRAFT_ROWS = learnings_store.open_curator_draft_rows
# The statement of the corrections that wait, which every test runs with a stand-in for.
WAITING_CORRECTIONS = corrections_store.waiting_corrections
CORRECTIONS = "FROM loom.corrections FINAL"


def _id(n: int) -> str:
    return f"00000000-0000-0000-0000-{n:012d}"


def _row(kind: str, n: int, *, total: int = 1, served: int = 0, **kw: Any) -> dict[str, Any]:
    """One row of the ranking statement, as ClickHouse answers it."""
    return {
        "kind": kind,
        "id": _id(n),
        "memory_key": f"k{n}",
        "agent": "bot",
        "user_id": "-",
        "session_id": "-",
        "version": 7,
        "redacted_at": None,
        "source_class": "agent",
        "sensitivity": "normal",
        "updated_at": AT,
        "verified_by": "",
        "verified_at": None,
        "served_count": served,
        "served_agents": 1 if served else 0,
        "last_served_at": AT if served else None,
        "total": total,
        **kw,
    }


def _ch(
    ranked: list[dict[str, Any]], *, usage: Any = (), served: int | None = None, runs: Any = ()
) -> RecordingCH:
    """The statements of one call. `served` is the namespace's served sum: the ranked
    rows' own counts when a test names none. `runs` are the run read's rows."""
    total = sum(r["served_count"] for r in ranked) if served is None else served
    return (
        RecordingCH()
        .on(RANKING, ranked)
        .on(USAGE, usage if callable(usage) else list(usage))
        .on(SERVED_SUM, [{"served": total}])
        .on(RUNS, runs if callable(runs) else list(runs))
    )


def _run(**kw: Any) -> NamespaceWorklistOutput:
    inp = NamespaceWorklistInput(org="o", namespace="n", **kw)
    return asyncio.run(namespace_worklist.handle_namespace_worklist(inp))


# The entry fields only an `upstream_changed` entry fills.
NOT_UPSTREAM = {
    "user_id": None,
    "session_id": None,
    "upstream": None,
    "upstream_changed_rows": None,
    "upstream_dependents_flagged": None,
}

# The order every answer keeps: what is served wrong first, then what waits unserved. A
# kind is added to the table at its place in this list.
FIXED_ORDER = [
    "conflict",
    "definition_dispute",
    "user_contradicted",
    "evidence_changed",
    "upstream_changed",
    "stale_section",
    "report",
    "stale_verification",
    "review",
    "proposal",
    "curator_draft",
    "skill_draft",
    "document_draft",
    "suite_draft",
    "question",
    "correction",
]


def _kind(name: str, listing_role: str = "viewer") -> Kind:
    """A kind that is not a memory row, for a test to add to the table."""
    return Kind(
        kind=name,
        reason=f"Why a {name} waits.",
        settle_op="memory.verify",
        settle_role="writer",
        row=False,
        listing_role=listing_role,
    )


def _entry(kind: str, n: int) -> Entry:
    return Entry(
        kind=kind,
        target_kind="document",
        target_key=f"doc/{n}",
        agent="-",
        ref=f"ref-{n}",
        revision=n,
        state="open",
        label=f"Document {n}",
        waiting_since=AT,
    )


class _Lister:
    """A lister that records the limit of each call and answers `total` entries' worth:
    at most `limit` entries, or raises `error`."""

    # The namespaces a test's calls name.
    reach: tuple[tuple[str, str], ...] = (("o", "n"),)

    def __init__(self, kind: str, total: int = 3, error: Exception | None = None) -> None:
        self.kind, self.total, self.error = kind, total, error
        self.limits: list[int] = []
        self.callers: list[Caller] = []
        self.inside: list[bool] = []
        # Each read's namespace, read scope and whether it read sequentially.
        self.asked: list[tuple[str, str]] = []
        self.scopes: list[ReadFilters] = []
        self.sequential: list[bool] = []

    async def __call__(
        self, org: str, namespace: str, limit: int, caller: Caller
    ) -> tuple[int, bool, list[Entry]]:
        assert (org, namespace) in self.reach
        self.asked.append((org, namespace))
        self.scopes.append(request_scope())
        self.sequential.append(sequential_reads_var.get())
        self.limits.append(limit)
        self.callers.append(caller)
        self.inside.append(pg_validation._published.get())
        if self.error is not None:
            raise self.error
        return self.total, True, [_entry(self.kind, n) for n in range(min(limit, self.total))]


# The kinds of memory rows, which the ranking statement reads.
ROW_KINDS = tuple(k for k in KINDS if k.row)
ROWS = [k.kind for k in ROW_KINDS]


def _table(monkeypatch: pytest.MonkeyPatch, *kinds: Kind, **listers: _Lister) -> dict[str, _Lister]:
    """The kinds of memory rows with `kinds` appended, each read by its lister: a test
    of the table's rules names its own kinds, whatever the table holds."""
    monkeypatch.setattr(worklist_app, "KINDS", (*ROW_KINDS, *kinds))
    monkeypatch.setattr(worklist_app, "LISTERS", dict(listers))
    return listers


def _as(monkeypatch: pytest.MonkeyPatch, role: str, subject: str = "ann") -> None:
    """The call is made by a caller with `role` on the namespace."""

    async def caller(org: str, namespace: str) -> Caller:
        return Caller(role, subject)

    monkeypatch.setattr(namespace_worklist, "caller_on", caller)


@pytest.fixture(autouse=True)
def under_stewardship(monkeypatch: pytest.MonkeyPatch) -> list[StewardshipItem]:
    """The namespace's items as the stewardship derivation answers them: none until a
    test adds one."""
    items: list[StewardshipItem] = []

    async def attention(org: str, namespace: str, now: datetime) -> stewardship_app.Attention:
        assert (org, namespace) == ("o", "n")
        return stewardship_app.Attention(items=tuple(items))

    monkeypatch.setattr(stewardship_app, "attention", attention)
    return items


class _DisputeRead:
    """The namespace's dispute read as `memory.definitions.disputes` makes it: what a
    test sets, or `error` raised. `sequential` holds whether each call read its own
    writes."""

    def __init__(self) -> None:
        self.disputes: list[DefinitionDispute] = []
        self.capped = False
        self.unread_names: list[str] = []
        self.error: Exception | None = None
        self.sequential: list[bool] = []

    async def __call__(
        self, org: str, namespace: str, only: str | None
    ) -> MemoryDefinitionsDisputesOutput:
        # The whole namespace at every call: no name narrows the worklist's read.
        assert (org, namespace, only) == ("o", "n", None)
        self.sequential.append(sequential_reads_var.get())
        if self.error is not None:
            raise self.error
        return MemoryDefinitionsDisputesOutput(
            disputes=self.disputes,
            compared=2 * len(self.disputes),
            skipped=0,
            capped=self.capped,
            unread_names=self.unread_names,
        )


@pytest.fixture(autouse=True)
def disputed(monkeypatch: pytest.MonkeyPatch) -> _DisputeRead:
    """The namespace's disputed names: none until a test adds one."""
    read = _DisputeRead()
    monkeypatch.setattr(disputes_app, "disputes", read)
    return read


class _CitingRead:
    """The citing rule's answer as `stale_citing` gives it: the findings a test sets
    and whether its scan was cut, or `error` raised. `asked` holds each call."""

    def __init__(self) -> None:
        self.findings: list[curator_citing.CitingFinding] = []
        self.cut = False
        self.error: Exception | None = None
        self.asked: list[tuple[str, str, int]] = []
        self.inside: list[bool] = []

    async def __call__(
        self, org: str, namespace: str, cap: int
    ) -> tuple[list[curator_citing.CitingFinding], bool]:
        self.asked.append((org, namespace, cap))
        self.inside.append(pg_validation._published.get())
        if self.error is not None:
            raise self.error
        return list(self.findings), self.cut

    def finds(self, n: int, code: str = curator_codes.SOURCE_CHANGED) -> None:
        """Row `n` cites a document that reads `code`."""
        self.findings.append(curator_citing.CitingFinding(_id(n), code, f"document:kb://{n}.md"))


class _StaleMarks:
    """The namespace's open marks that alarm, oldest first, as the open-mark table
    answers them: none until a test adds one."""

    def __init__(self) -> None:
        self.rows: list[dict[str, Any]] = []

    async def open_count(self, org: str, namespace: str, cap: int, **_: Any) -> int:
        return min(len(self.rows), cap)

    async def open_oldest(
        self, org: str, namespace: str, limit: int, **_: Any
    ) -> list[dict[str, Any]]:
        return self.rows[:limit]


@pytest.fixture(autouse=True)
def stale_marks(monkeypatch: pytest.MonkeyPatch) -> _StaleMarks:
    """The namespace's stale sections: none until a test adds one."""
    read = _StaleMarks()
    monkeypatch.setattr(knowledge_worklist.document_marks, "open_count", read.open_count)
    monkeypatch.setattr(knowledge_worklist.document_marks, "open_oldest", read.open_oldest)
    return read


class _WaitingDrafts:
    """The namespace's agent drafts waiting for a person, oldest first, as the drafts
    table answers them: none until a test adds one. `open_drafts` is what a writer's
    stale sections are told of their documents' drafts."""

    def __init__(self) -> None:
        self.rows: list[OpenRow] = []
        self.open_drafts: dict[tuple[str, str], list[OpenDraft]] = {}
        self.asked: list[list[tuple[str, str]]] = []

    async def open_counts(self, org: str, namespaces: list[str], **_: Any) -> dict[str, OpenCounts]:
        assert (org, namespaces) == ("o", ["n"])
        return {"n": OpenCounts(len(self.rows), 0, AT)} if self.rows else {}

    async def open_rows(
        self, org: str, namespaces: list[str], *, limit: int, **_: Any
    ) -> list[OpenRow]:
        assert (org, namespaces) == ("o", ["n"])
        return self.rows[:limit]

    async def open_drafts_for(
        self, org: str, docs: list[tuple[str, str]], *, writer_namespaces: set[str]
    ) -> dict[tuple[str, str], list[OpenDraft]]:
        assert (org, writer_namespaces) == ("o", {"n"})
        self.asked.append(docs)
        return {d: self.open_drafts[d] for d in docs if d in self.open_drafts}


@pytest.fixture(autouse=True)
def waiting_drafts(monkeypatch: pytest.MonkeyPatch) -> _WaitingDrafts:
    """The namespace's agent drafts waiting for a person: none until a test adds one."""
    read = _WaitingDrafts()
    monkeypatch.setattr(knowledge_worklist.document_drafts, "open_counts", read.open_counts)
    monkeypatch.setattr(knowledge_worklist.document_drafts, "open_rows", read.open_rows)
    monkeypatch.setattr(knowledge_worklist.drafts, "open_drafts_for", read.open_drafts_for)
    return read


def _open_row(n: int) -> OpenRow:
    return OpenRow(
        namespace="n",
        source_uri=f"guides/{n}.md",
        draft_id=str(uuid.UUID(int=n)),
        actor="process:ci-bot",
        session_id="s-1",
        base_revision=6,
        change_note="Says the new retry limit; the secret note stays out of the entry",
        created_at=AT + timedelta(minutes=n),
        bytes=900,
        live_bytes=600,
        clears=(("m-1", "k-1"),),
        keeps_open=(),
    )


@pytest.fixture(autouse=True)
def contradicted(monkeypatch: pytest.MonkeyPatch) -> list[dict[str, Any]]:
    """The namespace's user corrections that name a memory, as Q8 answers them: none
    until a test adds one."""
    rows: list[dict[str, Any]] = []

    async def read(org: str, namespace: str) -> list[dict[str, Any]]:
        assert (org, namespace) == ("o", "n")
        return list(rows)

    monkeypatch.setattr(user_corrections_store, "contradicted", read)
    return rows


def _contradiction(author: str, key: str = "policy/refunds", sha: str = "a" * 64) -> dict[str, Any]:
    """One author's corrections of the revision `sha` of `key`, as Q8 answers them."""
    return {
        "memory_key": key,
        "memory_sha256": sha,
        "author": author,
        "first_at": AT,
        "last_at": AT,
    }


async def _served_heads(
    org: str, namespace: str, said: list[tuple[str, str]]
) -> list[dict[str, Any]]:
    """The served rows holding `said`: every key's live row is at the revision
    `_contradiction` names by default."""
    return [
        {"memory_key": key, "content_sha256": sha, "agent": "bot", "memory_id": _id(9)}
        for key, sha in said
        if sha == "a" * 64
    ]


@pytest.fixture(autouse=True)
def citing(monkeypatch: pytest.MonkeyPatch) -> _CitingRead:
    """The facts whose cited document changed or is gone: none until a test adds one."""
    read = _CitingRead()
    monkeypatch.setattr(worklist_app, "stale_citing", read)
    return read


def _draft(n: int, **over: Any) -> dict[str, Any]:
    """One open drafted answer as the queue holds it, proposed `n` seconds after `AT`."""
    row = {
        "candidate_id": _id(n),
        "memory_key": f"curator/gap/question-{n}",
        "agent": "curator",
        "proposed_at": AT + timedelta(seconds=n),
        # What a draft holds that no worklist answer may carry.
        "proposed_value": f"Drafted answer text {n}.",
        "rationale": f"Drafted rationale {n}.",
        "evidence": f"Drafted evidence pointer {n}.",
        "source_resource_id": f"gap-of-question-{n}",
    }
    return {**row, **over}


class _DraftReads:
    """The namespace's open drafted answers as the two store reads answer them, the
    oldest proposed first: the rows a test sets. `counts` and `lists` hold the limit of
    each read."""

    def __init__(self) -> None:
        self.rows: list[dict[str, Any]] = []
        self.counts: list[int] = []
        self.lists: list[int] = []

    async def count(self, org: str, namespace: str, *, limit: int) -> int:
        assert (org, namespace) == ("o", "n")
        self.counts.append(limit)
        return min(len(self.rows), limit)

    async def listed(self, org: str, namespace: str, *, limit: int) -> list[dict[str, Any]]:
        assert (org, namespace) == ("o", "n")
        self.lists.append(limit)
        # The statement selects these four columns and no text.
        names = ("candidate_id", "memory_key", "agent", "proposed_at")
        return [{name: row[name] for name in names} for row in self.rows[:limit]]


@pytest.fixture(autouse=True)
def drafts(monkeypatch: pytest.MonkeyPatch) -> _DraftReads:
    """The curator's drafted answers that wait for review: none until a test adds one."""
    reads = _DraftReads()
    monkeypatch.setattr(learnings_store, "open_curator_drafts", reads.count)
    monkeypatch.setattr(learnings_store, "open_curator_draft_rows", reads.listed)
    return reads


@pytest.fixture(autouse=True)
def skill_acts(monkeypatch: pytest.MonkeyPatch) -> list[dict[str, Any]]:
    """The acts on the namespace's skills as the store answers them: none until a test
    adds one."""
    acts: list[dict[str, Any]] = []

    async def namespace_acts(org: str, namespaces: list[str]) -> list[dict[str, Any]]:
        # The addressed namespace alone, read after the caller's own save.
        assert (org, namespaces) == ("o", ["n"])
        assert sequential_reads_var.get()
        return sorted(acts, key=lambda r: (r["name"], r["seq"]))

    monkeypatch.setattr(skills_store, "namespace_acts", namespace_acts)
    return acts


@pytest.fixture(autouse=True)
def open_reports(monkeypatch: pytest.MonkeyPatch) -> list[dict[str, Any]]:
    """The namespace's open problem reports as the store answers them, oldest filed
    first: none until a test adds one."""
    rows: list[dict[str, Any]] = []

    async def open_counts(org: str, namespace: str) -> dict[str, Any]:
        assert (org, namespace) == ("o", "n")
        by_kind = [r["kind"] for r in rows]
        counts = {kind: by_kind.count(kind) for kind in ("missing", "incorrect", "outdated")}
        return {**counts, "oldest_at": min((r["created_at"] for r in rows), default=None)}

    async def list_reports(org: str, namespace: str, **kw: Any) -> list[dict[str, Any]]:
        assert (org, namespace, kw["oldest_first"]) == ("o", "n", True)
        return rows[: kw["limit"]]

    monkeypatch.setattr(reports_store, "open_counts", open_counts)
    monkeypatch.setattr(reports_store, "list_reports", list_reports)
    return rows


def _correction(n: int, **over: Any) -> dict[str, Any]:
    """One waiting correction as the statement answers it, last changed `n` seconds
    after `AT`."""
    row = {
        "correction_id": f"cor-{n:020x}-01",
        "plan_state": "",
        "plan_items": 0,
        "applied_items": 0,
        "updated_at": AT + timedelta(seconds=n),
        "interrupted": False,
    }
    return {**row, **over}


class _CorrectionReads:
    """The namespace's waiting corrections as the store answers them, the oldest change
    first: the rows a test sets, each with the whole count. `asked` holds the opener and
    the limit of each read."""

    def __init__(self) -> None:
        self.rows: list[dict[str, Any]] = []
        self.asked: list[tuple[str | None, int]] = []

    async def __call__(
        self, org: str, namespace: str, *, opened_by: str | None, limit: int
    ) -> list[dict[str, Any]]:
        assert (org, namespace) == ("o", "n")
        self.asked.append((opened_by, limit))
        return [{**row, "total": len(self.rows)} for row in self.rows[:limit]]


@pytest.fixture(autouse=True)
def corrections(monkeypatch: pytest.MonkeyPatch) -> _CorrectionReads:
    """The corrections that stopped or whose plan waits: none until a test adds one. A
    caller below admin is the principal `human:ann`."""
    reads = _CorrectionReads()
    monkeypatch.setattr(corrections_store, "waiting_corrections", reads)
    monkeypatch.setattr(knowledge_worklist, "acting_actor", lambda: "human:ann")
    return reads


@pytest.fixture(autouse=True)
def suites_with_drafts(monkeypatch: pytest.MonkeyPatch) -> list[dict[str, Any]]:
    """The namespace's regression suites that hold a pending draft as the store answers
    them, the oldest draft first, each row with the whole count: none until a test adds
    one."""
    rows: list[dict[str, Any]] = []

    async def pending_suites(org: str, namespace: str, *, limit: int) -> list[dict[str, Any]]:
        assert (org, namespace) == ("o", "n")
        return [{**row, "total": len(rows)} for row in rows[:limit]]

    monkeypatch.setattr(suite_stores, "pending_suites", pending_suites)
    return rows


@pytest.fixture(autouse=True)
def open_questions(monkeypatch: pytest.MonkeyPatch) -> list[dict[str, Any]]:
    """The namespace's open questions for the caller or anyone, oldest first: none until a
    test adds one."""
    rows: list[dict[str, Any]] = []

    async def me(org: str) -> list[str]:
        return ["human:ann"]

    async def listed(
        org: str, namespace: str, me: list[str], *, limit: int
    ) -> list[dict[str, Any]]:
        assert (org, namespace) == ("o", "n")
        return rows[:limit]

    monkeypatch.setattr(questions_app, "own_actor_spellings", me)
    monkeypatch.setattr(questions_store, "open_for_namespace", listed)
    return rows


ASSIGNED = datetime(2026, 1, 1, 9, tzinfo=UTC)
REVIEWED = datetime(2026, 2, 1, 9, tzinfo=UTC)
RAN_OUT = datetime(2026, 5, 2, 9, tzinfo=UTC)


def _steward_item(key: str, state: str | None, **over: Any) -> StewardshipItem:
    """An item as `stewardship.list` serves it, in `state`, whose steward can act."""
    fields: dict[str, Any] = {
        "target_kind": "memory",
        "target_key": key,
        "agent": "docs",
        "steward": "ana@example.com",
        "responsible": "ana@example.com",
        "review_every_days": 90,
        "assigned_by": "process:lead",
        "assigned_at": ASSIGNED,
        "state": state,
    }
    if state == "overdue":
        # Only a confirmed review that ran out makes an item overdue.
        fields |= {"last_review": _reviewed(), "next_review_at": RAN_OUT}
    return StewardshipItem(**{**fields, **over})


def _reviewed(result: str = "confirmed") -> StewardshipReview:
    return StewardshipReview(
        reviewed_by="human:ana@example.com",
        reviewed_at=REVIEWED,
        result=result,
        target_version=7,
        target_version_text="7",
    )


def _review_kind(out: NamespaceWorklistOutput) -> Any:
    return next(k for k in out.kinds if k.kind == "review")


def test_every_state_before_due_is_listed_and_due_and_current_are_not(
    monkeypatch: pytest.MonkeyPatch, under_stewardship: list[StewardshipItem]
) -> None:
    """Fails when a state before `due` is missing, or when `due`, `current` or an item
    whose stewardship ended is listed or counted."""
    # An admin lists every kind of the table.
    _as(monkeypatch, "admin")
    under_stewardship.extend(_steward_item(f"k/{s}", s) for s in stewardship_rules.STATES)
    under_stewardship.append(_steward_item("k/ended", None, review_every_days=0))
    _ch([]).install(monkeypatch)
    out = _run()
    waiting = [
        "missing",
        "never_reviewed",
        "out_of_date",
        "correction_requested",
        "needs_evidence",
        "overdue",
    ]
    assert [e.state for e in out.entries] == waiting
    review = _review_kind(out)
    assert (review.total, review.truncated, review.capped) == (len(waiting), False, False)
    assert out.not_listed == []
    # An entry names the item, its state and its steward, and nothing of its content.
    assert out.entries[1].model_dump() == {
        "kind": "review",
        "target_kind": "memory",
        "target_key": "k/never_reviewed",
        "agent": "docs",
        "ref": "",
        "revision": None,
        "state": "never_reviewed",
        "label": "k/never_reviewed",
        "waiting_since": ASSIGNED.replace(tzinfo=None),
        "steward": "ana@example.com",
        "responsible": "ana@example.com",
        "steward_problem": "",
    }
    # Counted without being listed, the kind keeps its whole count.
    out = _run(kinds=[])
    assert (_review_kind(out).total, out.entries) == (len(waiting), [])


def test_a_never_reviewed_target_waits_since_its_assignment(
    monkeypatch: pytest.MonkeyPatch, under_stewardship: list[StewardshipItem]
) -> None:
    """Fails when an entry waits since another time than the one its state names: the
    assignment with no review or no live item, the last review while that review asks
    for something or the content changed, and the end of a confirmed review."""
    under_stewardship.extend(
        [
            _steward_item("never", "never_reviewed"),
            # An unavailable item keeps its last review and waits since its assignment.
            _steward_item("gone", "missing", last_review=_reviewed()),
            _steward_item("edited", "out_of_date", last_review=_reviewed()),
            _steward_item(
                "wrong", "correction_requested", last_review=_reviewed("correction_requested")
            ),
            _steward_item("unproven", "needs_evidence", last_review=_reviewed("needs_evidence")),
            _steward_item("late", "overdue", last_review=_reviewed(), next_review_at=RAN_OUT),
        ]
    )
    _ch([]).install(monkeypatch)
    since = {e.target_key: e.waiting_since for e in _run().entries}
    assigned, reviewed, ran_out = (t.replace(tzinfo=None) for t in (ASSIGNED, REVIEWED, RAN_OUT))
    assert since == {
        "never": assigned,
        "gone": assigned,
        "edited": reviewed,
        "wrong": reviewed,
        "unproven": reviewed,
        "late": ran_out,
    }


def test_a_waiting_item_with_no_time_leaves_the_review_kind_unavailable(
    monkeypatch: pytest.MonkeyPatch, under_stewardship: list[StewardshipItem]
) -> None:
    """Fails when an entry is served with the time of the read as the time it waits
    since: an overdue item whose review names no end has no such time."""
    # An admin lists every kind of the table.
    _as(monkeypatch, "admin")
    under_stewardship.extend(
        [
            _steward_item("never", "never_reviewed"),
            _steward_item("late", "overdue", next_review_at=None),
        ]
    )
    _ch([_row("conflict", 1)]).install(monkeypatch)
    out = _run()
    assert out.entries == []
    assert [k.kind for k in out.kinds] == [
        "conflict",
        "definition_dispute",
        "user_contradicted",
        "evidence_changed",
        "upstream_changed",
        "stale_section",
        "report",
        "stale_verification",
        "proposal",
        "curator_draft",
        "skill_draft",
        "document_draft",
        "suite_draft",
        "question",
        "correction",
    ]
    assert [n.model_dump() for n in out.not_listed] == [
        {
            "kind": "review",
            "cause": "unavailable",
            "listing_role": "viewer",
            "code": "INTERNAL_ERROR",
        }
    ]


def test_review_entries_keep_the_stewardship_lists_order(
    monkeypatch: pytest.MonkeyPatch, under_stewardship: list[StewardshipItem]
) -> None:
    """Fails when the entries are ordered or cut by another rule than the list's: an
    item whose steward has a problem first, then by state, then the earliest next
    review, then the address."""
    later = RAN_OUT + timedelta(days=3)
    under_stewardship.extend(
        [
            _steward_item("b/late", "overdue", next_review_at=later, last_review=_reviewed()),
            _steward_item("a/late", "overdue", next_review_at=RAN_OUT, last_review=_reviewed()),
            _steward_item("z/never", "never_reviewed"),
            # A memory and a document can share a key: the kind ends the order.
            _steward_item("a/never", "never_reviewed"),
            _steward_item("a/never", "never_reviewed", target_kind="document", agent="-"),
            _steward_item("c/late", "overdue", problem="steward_no_grant", responsible=""),
            _steward_item("d/soon", "due", problem="steward_revoked", responsible=""),
        ]
    )
    _ch([]).install(monkeypatch)
    out = _run(limit=100)
    listed = [(e.target_key, e.target_kind, e.agent) for e in out.entries]
    assert listed == [
        ("c/late", "memory", "docs"),
        ("a/never", "document", "-"),
        ("a/never", "memory", "docs"),
        ("z/never", "memory", "docs"),
        ("a/late", "memory", "docs"),
        ("b/late", "memory", "docs"),
    ]
    waits = [i for i in under_stewardship if i.state != "due"]
    assert listed == [
        (i.target_key, i.target_kind, i.agent)
        for i in sorted(waits, key=stewardship_app.listing_key)
    ]
    # The cut keeps the head of that order, and the count stays whole.
    cut = _run(limit=2)
    assert [(e.target_key, e.target_kind) for e in cut.entries] == [
        ("c/late", "memory"),
        ("a/never", "document"),
    ]
    assert (_review_kind(cut).total, _review_kind(cut).truncated) == (6, True)


@pytest.mark.parametrize(
    ("failure", "code"),
    [
        (OverloadedError("a memory changed while its state was read; retry"), "OVERLOADED"),
        (stewardship_app.Attention(too_large=True), "INTERNAL_ERROR"),
    ],
    ids=("a moved head", "a state read at its cap"),
)
def test_a_stewardship_read_that_raises_makes_the_review_kind_unavailable(
    monkeypatch: pytest.MonkeyPatch, failure: Any, code: str
) -> None:
    """Fails when the call fails, when another kind is lost, or when the kind answers a
    count for a namespace whose items were not all read."""
    # An admin lists every kind of the table.
    _as(monkeypatch, "admin")

    async def attention(org: str, namespace: str, now: datetime) -> stewardship_app.Attention:
        if isinstance(failure, Exception):
            raise failure
        assert isinstance(failure, stewardship_app.Attention)
        return failure

    monkeypatch.setattr(stewardship_app, "attention", attention)
    _ch([_row("conflict", 1, total=4), _row("proposal", 2)]).install(monkeypatch)
    with degradations.scoped():
        out = _run()
        noted = degradations.current()
    assert [(k.kind, k.total) for k in out.kinds] == [
        ("conflict", 4),
        ("definition_dispute", 0),
        ("user_contradicted", 0),
        ("evidence_changed", 0),
        ("upstream_changed", 0),
        ("stale_section", 0),
        ("report", 0),
        ("stale_verification", 0),
        ("proposal", 1),
        ("curator_draft", 0),
        ("skill_draft", 0),
        ("document_draft", 0),
        ("suite_draft", 0),
        ("question", 0),
        ("correction", 0),
    ]
    assert [i.kind for i in out.items] == ["conflict", "proposal"]
    assert [n.model_dump() for n in out.not_listed] == [
        {"kind": "review", "cause": "unavailable", "listing_role": "viewer", "code": code}
    ]
    assert out.entries == []
    assert noted == ["namespace.worklist: kind_unavailable (review)"]


# The version of a definition written at `AT`, in the nanoseconds a memory version holds.
WRITTEN = int((AT - datetime(1970, 1, 1)).total_seconds()) * 10**9
# What a claim holds that an entry never repeats.
CLAIM_TEXT = ("definition/held-", "claim-id-", "sha-of-", "Written Term ", "Alias Of ", "Body of ")


def _claim(n: int, version: int = WRITTEN) -> DefinitionClaim:
    return DefinitionClaim(
        memory_key=f"definition/held-{n}",
        memory_id=f"claim-id-{n}",
        version=version,
        content_sha256=f"sha-of-{n}",
        term=f"Written Term {n}",
        aliases=[f"Alias Of {n}"],
        body=f"Body of {n}",
        applies_to={"team": f"team-{n}"},
    )


def _dispute(*names: str, state: str = "suspected", versions: tuple[int, ...] = ()) -> Any:
    """A dispute as the read serves it. Built without validation, so a state a later
    build adds can be served."""
    claims = [_claim(n, v) for n, v in enumerate(versions or (WRITTEN, WRITTEN))]
    return DefinitionDispute.model_construct(
        names=list(names), claims=claims, state=state, exceptions=[]
    )


def _dispute_kind(out: NamespaceWorklistOutput) -> Any:
    return next(k for k in out.kinds if k.kind == "definition_dispute")


def test_every_dispute_state_is_listed_except_the_two_that_let_both_stand(
    monkeypatch: pytest.MonkeyPatch, disputed: _DisputeRead
) -> None:
    """Fails when `alternatives` or `allowed` is listed, or when any other state, one
    added later included, is dropped."""
    assert BOTH_STAND == {ALTERNATIVES, ALLOWED}
    # `confirmed` records a disagreement, so it waits; `escalated` is no state yet.
    states = [*get_args(State), "escalated"]
    disputed.disputes = [_dispute(f"name-{s}", state=s) for s in states]
    _ch([]).install(monkeypatch)
    out = _run()
    waiting = [s for s in states if s not in ("alternatives", "allowed")]
    assert waiting == ["suspected", "confirmed", "escalated"]
    assert [(e.kind, e.target_key, e.state) for e in out.entries] == [
        ("definition_dispute", f"name-{s}", s) for s in waiting
    ]
    kind = _dispute_kind(out)
    assert (kind.total, kind.truncated, kind.capped) == (len(waiting), False, False)
    # The caller's own revision is compared: the read is made after its writes.
    assert disputed.sequential == [True]


@pytest.mark.parametrize(
    ("capped", "unread"),
    [(True, []), (False, ["metric"])],
    ids=("definitions past the cap", "names whose text was not read"),
)
def test_a_capped_dispute_read_marks_the_kind_capped(
    monkeypatch: pytest.MonkeyPatch, disputed: _DisputeRead, capped: bool, unread: list[str]
) -> None:
    """Fails when a read that did not compare every definition answers an exact total."""
    disputed.disputes = [_dispute("churn")]
    _ch([]).install(monkeypatch)
    assert _dispute_kind(_run()).capped is False
    disputed.capped, disputed.unread_names = capped, unread
    kind = _dispute_kind(_run())
    assert (kind.total, kind.capped) == (1, True)
    # A count-only call reads the same and answers the same floor.
    out = _run(kinds=[])
    assert (_dispute_kind(out).total, _dispute_kind(out).capped, out.entries) == (1, True, [])


def test_a_dispute_entry_names_the_names_and_state_and_holds_no_claim(
    monkeypatch: pytest.MonkeyPatch, disputed: _DisputeRead
) -> None:
    """Fails when the entry's JSON holds a claim's key, id, hash, body, alias or term
    as written, or when `ref` is not empty."""
    disputed.disputes = [_dispute("arr", "revenue")]
    _ch([]).install(monkeypatch)
    (entry,) = _run().entries
    assert entry.model_dump() == {
        "kind": "definition_dispute",
        "target_kind": "definition",
        "target_key": "arr",
        "agent": "-",
        "ref": "",
        "revision": None,
        "state": "suspected",
        "label": "arr, revenue",
        "waiting_since": AT,
        # A definition is no target of stewardship.
        "steward": "",
        "responsible": "",
        "steward_problem": "",
    }
    served = entry.model_dump_json()
    assert not [text for text in (*CLAIM_TEXT, "team-") if text in served]


def test_a_dispute_label_is_cut_at_120_characters(
    monkeypatch: pytest.MonkeyPatch, disputed: _DisputeRead
) -> None:
    names = [f"name-{n:02d}-{'x' * 20}" for n in range(6)]
    whole = ", ".join(names)
    assert len(whole) > 120
    exact = "y" * 120
    disputed.disputes = [_dispute(*names), _dispute(exact)]
    _ch([]).install(monkeypatch)
    cut, kept = _run().entries
    assert (len(cut.label), cut.label) == (120, whole[:119] + "…")
    # The address is the first name whole, whatever the label shows.
    assert cut.target_key == names[0]
    assert kept.label == exact


def test_a_dispute_waits_since_its_newest_definition_was_written(
    monkeypatch: pytest.MonkeyPatch, disputed: _DisputeRead
) -> None:
    hour = 3600 * 10**9
    disputed.disputes = [_dispute("churn", versions=(WRITTEN, WRITTEN + 2 * hour, WRITTEN + hour))]
    _ch([]).install(monkeypatch)
    (entry,) = _run().entries
    assert entry.waiting_since == AT + timedelta(hours=2)


@pytest.mark.parametrize(
    ("failure", "code"),
    [
        (BackendUnavailableError("the store is away"), "BACKEND_UNAVAILABLE"),
        (RuntimeError("text of a definition"), "INTERNAL_ERROR"),
    ],
    ids=("a refused read", "a failed read"),
)
def test_a_dispute_read_that_raises_makes_the_kind_unavailable_and_the_rest_answer(
    monkeypatch: pytest.MonkeyPatch, disputed: _DisputeRead, failure: Exception, code: str
) -> None:
    """Fails when the call fails, when another kind is lost, or when an unread namespace
    is served as holding no disputed name."""
    _as(monkeypatch, "admin")
    disputed.error = failure
    _ch([_row("conflict", 1, total=4)]).install(monkeypatch)
    with degradations.scoped():
        out = _run()
        noted = degradations.current()
    assert [(k.kind, k.total) for k in out.kinds] == [
        ("conflict", 4),
        ("user_contradicted", 0),
        ("evidence_changed", 0),
        ("upstream_changed", 0),
        ("stale_section", 0),
        ("report", 0),
        ("stale_verification", 0),
        ("review", 0),
        ("proposal", 0),
        ("curator_draft", 0),
        ("skill_draft", 0),
        ("document_draft", 0),
        ("suite_draft", 0),
        ("question", 0),
        ("correction", 0),
    ]
    assert [n.model_dump() for n in out.not_listed] == [
        {
            "kind": "definition_dispute",
            "cause": "unavailable",
            "listing_role": "viewer",
            "code": code,
        }
    ]
    assert out.entries == []
    assert noted == ["namespace.worklist: kind_unavailable (definition_dispute)"]


SAVED = datetime(2026, 3, 1, 9)


def _act(
    name: str, seq: int, act: str, revision: int, *, days: int = 0, sha: str | None = None
) -> dict[str, Any]:
    """One act on a skill of the namespace, as the listing's read answers it."""
    return {
        "namespace": "n",
        "name": name,
        "seq": seq,
        "act": act,
        "revision": revision,
        "content_sha256": f"sha-{name}-{revision}" if sha is None else sha,
        "description": f"Description of {name}",
        "listed": 1,
        "actor": "human:author@example.com",
        "source_class": "asserted",
        "at": SAVED + timedelta(days=days),
    }


def _skill_kind(out: NamespaceWorklistOutput) -> Any:
    return next(k for k in out.kinds if k.kind == "skill_draft")


def test_the_skill_lister_lists_what_a_writer_lists_with_an_open_draft(
    monkeypatch: pytest.MonkeyPatch, skill_acts: list[dict[str, Any]]
) -> None:
    """Fails when a skill whose latest revision is published, rejected or superseded, or
    a deleted skill, is an entry, or when the lister folds the acts by a rule other than
    the listing's."""
    skill_acts.extend(
        [
            # The latest revision is a draft, over a published one.
            _act("drafted", 1, "save", 1),
            _act("drafted", 2, "publish", 1),
            _act("drafted", 3, "save", 2, days=1),
            _act("published", 1, "save", 1),
            _act("published", 2, "publish", 1),
            _act("rejected", 1, "save", 1),
            _act("rejected", 2, "reject", 1),
            # Revision 1 is superseded and revision 2 is served: no draft.
            _act("superseded", 1, "save", 1),
            _act("superseded", 2, "publish", 1),
            _act("superseded", 3, "save", 2),
            _act("superseded", 4, "publish", 2),
            # Every revision is void.
            _act("deleted", 1, "save", 1),
            _act("deleted", 2, "delete", 1, sha=""),
        ]
    )
    asked: list[tuple[str, str, bool]] = []

    def listed_row(namespace: str, name: str, rows: Any, *, writer: bool) -> Any:
        asked.append((namespace, name, writer))
        return skills_app.listed_row(namespace, name, rows, writer=writer)

    monkeypatch.setattr(skill_worklist, "listed_row", listed_row)
    _as(monkeypatch, "writer")
    _ch([]).install(monkeypatch)
    out = _run()
    assert [(e.target_key, e.revision) for e in out.entries] == [("drafted", 2)]
    kind = _skill_kind(out)
    assert (kind.total, kind.truncated, kind.capped) == (1, False, False)
    # Each skill is taken as a writer of the addressed namespace lists it.
    assert sorted(asked) == [
        ("n", name, True) for name in ("deleted", "drafted", "published", "rejected", "superseded")
    ]
    # The listing's rule decides alone: a skill it does not list is no entry.
    monkeypatch.setattr(skill_worklist, "listed_row", lambda *a, **kw: None)
    out = _run()
    assert (_skill_kind(out).total, out.entries) == (0, [])


def test_a_skill_draft_entry_carries_no_file_text_description_author_or_hash(
    monkeypatch: pytest.MonkeyPatch, skill_acts: list[dict[str, Any]]
) -> None:
    skill_acts.extend([_act("deploy-notes", 1, "save", 1), _act("deploy-notes", 2, "save", 2)])
    _as(monkeypatch, "admin")
    _ch([]).install(monkeypatch)
    (entry,) = _run().entries
    assert entry.model_dump() == {
        "kind": "skill_draft",
        "target_kind": "skill",
        "target_key": "deploy-notes",
        "agent": "-",
        "ref": "deploy-notes",
        "revision": 2,
        "state": "draft",
        "label": "deploy-notes",
        "waiting_since": SAVED,
        # A skill is no target of stewardship.
        "steward": "",
        "responsible": "",
        "steward_problem": "",
    }
    served = entry.model_dump_json()
    assert not [t for t in ("Description of", "author@example.com", "sha-") if t in served]


def test_document_draft_entries_hold_no_text(
    monkeypatch: pytest.MonkeyPatch, waiting_drafts: _WaitingDrafts
) -> None:
    """Fails when a document draft's entry carries its author, its change note or its
    size, does not name the draft and the revision it builds on, or is listed to a
    caller below writer."""
    waiting_drafts.rows = [_open_row(1), _open_row(2)]
    _ch([]).install(monkeypatch)
    _as(monkeypatch, "writer")
    out = _run()
    drafted = [e for e in out.entries if e.kind == "document_draft"]
    assert [e.model_dump() for e in drafted] == [
        {
            "kind": "document_draft",
            "target_kind": "document",
            "target_key": f"guides/{n}.md",
            "agent": "-",
            "ref": str(uuid.UUID(int=n)),
            "revision": 6,
            "state": "open",
            "label": f"guides/{n}.md",
            "waiting_since": AT + timedelta(minutes=n),
            "steward": "",
            "responsible": "",
            "steward_problem": "",
        }
        for n in (1, 2)
    ]
    served = "".join(e.model_dump_json() for e in drafted)
    assert not [t for t in ("ci-bot", "secret note", "900", "s-1") if t in served]
    assert next(k for k in out.kinds if k.kind == "document_draft").total == 2
    _as(monkeypatch, "viewer")
    out = _run()
    assert all(e.kind != "document_draft" for e in out.entries)
    assert "document_draft" in [n.kind for n in out.not_listed]


def test_a_count_only_call_counts_the_kinds_it_names_and_reads_nothing_else(
    monkeypatch: pytest.MonkeyPatch, waiting_drafts: _WaitingDrafts, citing: _CitingRead
) -> None:
    """Fails when a count-only call answers another kind, lists an entry, or reads the
    citing rule, a statement (the ranking, the served sum) or another kind's lister: the
    Review queue badge would run the whole worklist once a minute per tab."""
    waiting_drafts.rows = [_open_row(1), _open_row(2)]
    ch = RecordingCH().install(monkeypatch)  # no route: any statement fails the call
    _as(monkeypatch, "writer")
    out = _run(kinds=["document_draft"], count_only=True)
    assert [(k.kind, k.total) for k in out.kinds] == [("document_draft", 2)]
    assert (out.items, out.entries, out.not_listed, out.served_total) == ([], [], [], 0)
    assert (citing.asked, ch.calls) == ([], [])
    _as(monkeypatch, "viewer")
    out = _run(kinds=["document_draft"], count_only=True)
    assert out.kinds == [] and [n.kind for n in out.not_listed] == ["document_draft"]


def test_a_stale_section_names_its_documents_open_drafts_to_a_writer_only(
    monkeypatch: pytest.MonkeyPatch, stale_marks: _StaleMarks, waiting_drafts: _WaitingDrafts
) -> None:
    """Fails when a writer's stale section does not carry the open drafts of its
    document with the sections each clears, another reader's carries any, or an entry
    of another kind carries the field at all."""
    stale_marks.rows = [
        {
            "source_uri": "guides/1.md",
            "mark_id": "m-1",
            "worst_state": "changed",
            "section_key": "k",
            "section_path": ["Retries"],
            "since": AT,
        }
    ]
    waiting = OpenDraft(
        namespace="n",
        source_uri="guides/1.md",
        draft_id=str(uuid.UUID(int=1)),
        author="process:ci-bot",
        session_id="s-1",
        age_s=7200,
        base_revision=6,
        change_note="Says the new retry limit",
        bytes_delta=312,
        clears=(("m-1", "Retries"),),
    )
    waiting_drafts.open_drafts = {("n", "guides/1.md"): [waiting]}
    monkeypatch.setattr(knowledge_worklist.document_parses, "section_index", _no_index)
    _ch([]).install(monkeypatch)
    _as(monkeypatch, "writer")
    (stale,) = [e for e in _run().entries if e.kind == "stale_section"]
    assert [d.model_dump() for d in stale.open_drafts or []] == [
        {
            "draft_id": str(uuid.UUID(int=1)),
            "author": "process:ci-bot",
            "author_kind": "agent",
            "age_s": 7200,
            "clears_marks": ["Retries"],
            "change_note": "Says the new retry limit",
            "base_revision": 6,
            "bytes_delta": 312,
        }
    ]
    assert waiting_drafts.asked == [[("n", "guides/1.md")]]
    _as(monkeypatch, "viewer")
    (stale,) = [e for e in _run().entries if e.kind == "stale_section"]
    assert stale.model_dump()["open_drafts"] is None
    assert waiting_drafts.asked == [[("n", "guides/1.md")]]
    # Another kind's entry pays no tokens for the field.
    entry = stale.model_copy(update={"kind": "report"})
    assert "open_drafts" not in entry.model_dump()


async def _no_index(org: str, keys: list[tuple[str, str]]) -> dict[tuple[str, str], Any]:
    return {}


def test_skill_drafts_are_listed_oldest_first_then_by_name(
    monkeypatch: pytest.MonkeyPatch, skill_acts: list[dict[str, Any]]
) -> None:
    skill_acts.extend(
        [
            _act("b-newest", 1, "save", 1, days=5),
            _act("d-same-day", 1, "save", 1, days=2),
            _act("c-same-day", 1, "save", 1, days=2),
            # The draft's own save time decides, not the skill's first save.
            _act("a-oldest-skill", 1, "save", 1, days=0),
            _act("a-oldest-skill", 2, "publish", 1, days=0),
            _act("a-oldest-skill", 3, "save", 2, days=3),
            _act("e-oldest-draft", 1, "save", 1, days=1),
        ]
    )
    _as(monkeypatch, "writer")
    _ch([]).install(monkeypatch)
    order = ["e-oldest-draft", "c-same-day", "d-same-day", "a-oldest-skill", "b-newest"]
    out = _run()
    assert [e.target_key for e in out.entries] == order
    assert [e.waiting_since for e in out.entries] == [
        SAVED + timedelta(days=d) for d in (1, 2, 2, 3, 5)
    ]
    # Under the limit the oldest are the ones listed, and the count stays whole.
    out = _run(limit=2)
    assert [e.target_key for e in out.entries] == order[:2]
    assert (_skill_kind(out).total, _skill_kind(out).truncated) == (5, True)
    # Counted only, no entry is built.
    out = _run(kinds=[])
    assert (_skill_kind(out).total, out.entries) == (5, [])


def test_a_viewer_never_reaches_the_skill_lister(monkeypatch: pytest.MonkeyPatch) -> None:
    """Fails when the skill read runs for a caller below writer, or when a viewer learns
    a draft or a count."""
    reads: list[str] = []

    async def namespace_acts(org: str, namespaces: list[str]) -> list[dict[str, Any]]:
        reads.append(org)
        return [_act("deploy-notes", 1, "save", 1)]

    monkeypatch.setattr(skills_store, "namespace_acts", namespace_acts)
    _ch([]).install(monkeypatch)
    _as(monkeypatch, "viewer")
    for asked in (None, ["skill_draft"], []):
        out = _run(kinds=asked)
        assert all(k.kind != "skill_draft" for k in out.kinds)
        assert [n.model_dump() for n in out.not_listed] == [
            {"kind": "report", "cause": "role", "listing_role": "admin", "code": ""},
            {"kind": "curator_draft", "cause": "role", "listing_role": "admin", "code": ""},
            {"kind": "skill_draft", "cause": "role", "listing_role": "writer", "code": ""},
            {"kind": "document_draft", "cause": "role", "listing_role": "writer", "code": ""},
            {"kind": "suite_draft", "cause": "role", "listing_role": "admin", "code": ""},
            {"kind": "correction", "cause": "role", "listing_role": "writer", "code": ""},
        ]
        assert out.entries == []
    assert reads == []
    # A writer is listed the skill drafts and not the reports, the curator's drafted
    # answers or the suites whose draft cases wait, which an admin lists.
    withheld_below_admin = ["report", "curator_draft", "suite_draft"]
    for role, withheld in (("writer", withheld_below_admin), ("admin", [])):
        _as(monkeypatch, role)
        out = _run()
        assert [e.target_key for e in out.entries] == ["deploy-notes"]
        assert [n.kind for n in out.not_listed] == withheld
    assert len(reads) == 2


def test_the_kinds_are_answered_in_the_fixed_order(monkeypatch: pytest.MonkeyPatch) -> None:
    # An admin lists every kind of the table.
    _as(monkeypatch, "admin")
    table = [k.kind for k in KINDS]
    assert set(table) <= set(FIXED_ORDER)
    assert table == [name for name in FIXED_ORDER if name in table]
    _ch([]).install(monkeypatch)
    assert [k.kind for k in _run().kinds] == table


def test_every_kind_names_a_registered_settling_op_a_listing_role_and_a_rule_version() -> None:
    for k in KINDS:
        # The op a kind names is a registered one that takes the role it names.
        assert OPERATIONS_BY_NAME[k.settle_op].required_role.name.lower() == k.settle_role
        assert k.listing_role in LISTING_ROLES == ("viewer", "writer", "admin")
        assert k.rule_version >= 1
    # The kinds of memory rows are listed to every reader of the namespace.
    assert [(k.row, k.listing_role, k.rule_version) for k in ROW_KINDS] == [(True, "viewer", 1)] * 4
    # A writer saves the text of a fact whose evidence changed.
    changed = next(k for k in KINDS if k.kind == EVIDENCE_CHANGED)
    assert (changed.settle_op, changed.settle_role) == ("memory.update_by_id", "writer")
    # A kind that is not a memory row has its lister.
    listed = {
        k.kind: (k.listing_role, k.settle_op, k.settle_role, k.rule_version)
        for k in KINDS
        if not k.row
    }
    assert set(listed) == set(worklist_app.LISTERS)
    assert listed == {
        # A correction is its writers' to list, each their own, and an admin's to accept.
        "correction": ("writer", "knowledge.corrections.apply", "admin", 1),
        # A drafted answer is its admins' to read and to decide.
        "curator_draft": ("admin", "learnings.review", "admin", 1),
        # A writer revises a disputed definition; an admin's record that both apply is in
        # the reason's words.
        "definition_dispute": ("viewer", "memory.update_by_id", "writer", 1),
        # An agent's document draft is its writers' to list, and a person's with writer
        # role to publish or reject.
        "document_draft": ("writer", "knowledge.draft_decide", "writer", 1),
        # A writer revises a memory the users contradicted; an admin dismisses the
        # corrections when it still holds, in the reason's words.
        "user_contradicted": ("viewer", "memory.update_by_id", "writer", 1),
        # The report queue is its admins' to list and to settle.
        "report": ("admin", "knowledge.reports.update", "admin", 1),
        "review": ("viewer", "stewardship.review", "writer", 1),
        # A draft is its writers' to read and an admin's to decide.
        "skill_draft": ("writer", "skill.decide", "admin", 1),
        # A suite and its draft cases are its admins' to read, and a draft leaves the
        # wait when an admin publishes a case under its id.
        "suite_draft": ("admin", "knowledge.suites.publish", "admin", 1),
        # A stale section is every reader's to see and a writer's to fix or confirm.
        "stale_section": ("viewer", "knowledge.update_metadata", "writer", 1),
        # A memory resting on a changed upstream is every reader's to see and a writer's
        # to settle by writing its link again.
        "upstream_changed": ("viewer", "memory.link", "writer", 1),
        # A question is every reader's to see, for them or for anyone, and a writer's to
        # answer.
        "question": ("viewer", "question.answer", "writer", 1),
    }
    assert worklist_app.LISTERS["upstream_changed"] is upstream_worklist.list_upstream_changed
    assert worklist_app.LISTERS["stale_section"] is knowledge_worklist.stale_sections
    assert worklist_app.LISTERS["skill_draft"] is skill_worklist.waiting_drafts
    assert worklist_app.LISTERS["suite_draft"] is knowledge_worklist.suite_drafts_waiting
    # The suite read names no caller: one read answers every admin's call.
    assert "suite_draft" in worklist_app.ANY_CALLER
    assert worklist_app.LISTERS["report"] is knowledge_worklist.open_reports
    assert worklist_app.LISTERS["curator_draft"] is worklist_app._curator_drafts
    assert worklist_app.LISTERS["correction"] is knowledge_worklist.corrections_waiting
    assert worklist_app.LISTERS["document_draft"] is knowledge_worklist.document_drafts_waiting
    # The kind is the table's last, and its lister reads its caller.
    assert KINDS[-1].kind == "correction"
    assert "correction" not in worklist_app.ANY_CALLER
    # A lister that reads its caller counts a caller below admin only its own, so the
    # stored count of its kind is shown to an admin alone. The upstream kind reads its
    # caller for an entry's count of other writers' rows alone: its total is the
    # namespace's whoever reads.
    assert "upstream_changed" not in worklist_app.ANY_CALLER
    assert worklist_rules.OWN_BELOW_ADMIN == (
        set(worklist_app.LISTERS) - worklist_app.ANY_CALLER - {"upstream_changed"}
    )


def test_a_reason_names_the_owning_agent_exactly_while_the_owner_rule_lists_its_settling_op() -> (
    None
):
    for k in KINDS:
        assert (OWNER_SETTLES in k.reason) == (k.settle_op in agents.OWNER_OPS), k.kind
    # The rule lists one kind's op and not another's, so the check above compares both directions.
    assert any(k.settle_op in agents.OWNER_OPS for k in KINDS)
    assert any(k.settle_op not in agents.OWNER_OPS for k in KINDS)


def test_the_conflict_kind_keeps_the_role_its_operation_declares() -> None:
    conflict = next(k for k in KINDS if k.kind == "conflict")
    declared = OPERATIONS_BY_NAME["conflicts.resolve"].required_role.name.lower()
    assert (conflict.settle_op, conflict.settle_role) == ("conflicts.resolve", declared)
    assert conflict.reason == (
        "The row contradicts another live row of the namespace; both stay marked as "
        "conflicted until the pair is settled. An admin of the namespace settles it; in an "
        "agent's own namespace that agent settles it too."
    )


def test_a_kind_above_the_callers_role_is_named_in_not_listed_with_no_total(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    listers = _table(
        monkeypatch,
        _kind("review", "admin"),
        _kind("report", "writer"),
        review=_Lister("review"),
        report=_Lister("report"),
    )
    _ch([_row("conflict", 1)]).install(monkeypatch)
    _as(monkeypatch, "writer")
    # Named or not, the kind is withheld.
    for asked in (None, ["review"], []):
        out = _run(kinds=asked)
        assert [k.kind for k in out.kinds] == [*ROWS, "report"]
        assert [n.model_dump() for n in out.not_listed] == [
            {"kind": "review", "cause": "role", "listing_role": "admin", "code": ""}
        ]
        assert all(e.kind != "review" for e in out.entries)
        assert "review" not in out.unknown_kinds
    assert listers["review"].limits == []
    # The kind at the caller's own role is read, and the lister is told who asks.
    assert listers["report"].limits == [10, 0, 0]
    assert listers["report"].callers[0] == Caller("writer", "ann")

    _as(monkeypatch, "admin")
    out = _run()
    assert out.not_listed == []
    review = next(k for k in out.kinds if k.kind == "review")
    assert (review.total, review.listing_role, review.capped) == (3, "admin", True)
    assert [e.kind for e in out.entries] == ["review"] * 3 + ["report"] * 3

    _as(monkeypatch, "viewer")
    assert [n.kind for n in _run().not_listed] == ["review", "report"]


def test_a_lister_that_raises_makes_its_kind_unavailable_and_the_rest_answer(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    _table(
        monkeypatch,
        _kind("report"),
        _kind("review"),
        _kind("correction"),
        report=_Lister("report", error=BackendUnavailableError("the store is away")),
        review=_Lister("review", total=2),
        correction=_Lister("correction", error=RuntimeError("secret text of a row")),
    )
    _ch([_row("conflict", 1, total=4)]).install(monkeypatch)
    with caplog.at_level(logging.WARNING, logger=worklist_app.log.name), degradations.scoped():
        out = _run()
        noted = degradations.current()
    # The response says it is smaller than the whole, by kind and with no error text.
    assert noted == [
        "namespace.worklist: kind_unavailable (report)",
        "namespace.worklist: kind_unavailable (correction)",
    ]
    assert [(k.kind, k.total) for k in out.kinds] == [
        ("conflict", 4),
        ("evidence_changed", 0),
        ("stale_verification", 0),
        ("proposal", 0),
        ("review", 2),
    ]
    assert [(n.kind, n.cause, n.code) for n in out.not_listed] == [
        ("report", "unavailable", "BACKEND_UNAVAILABLE"),
        ("correction", "unavailable", "INTERNAL_ERROR"),
    ]
    assert [i.kind for i in out.items] == ["conflict"]
    assert [e.kind for e in out.entries] == ["review", "review"]
    # One line a failed kind, with the kind and the error's class and not its text.
    logged = [r.getMessage() for r in caplog.records]
    assert logged == [
        "worklist kind report could not be read: BackendUnavailableError",
        "worklist kind correction could not be read: RuntimeError",
    ]


def test_a_call_reads_one_statement_at_a_time(monkeypatch: pytest.MonkeyPatch) -> None:
    """The memory-row statements, then each lister once the one before it answered or
    failed: a call holds one statement at a time, however many kinds the table has. A
    statement waits before it answers, as a real one does, so a lister started beside
    the row statements is reading when one answers."""
    order: list[str] = []
    running: list[str] = []
    most = [0]

    class _Waits(RecordingCH):
        async def query_all(self, *args: Any, **kw: Any) -> list[dict[str, Any]]:
            await asyncio.sleep(0)
            return await super().query_all(*args, **kw)

        async def query_one(self, *args: Any, **kw: Any) -> dict[str, Any] | None:
            await asyncio.sleep(0)
            return await super().query_one(*args, **kw)

    class _Slow(_Lister):
        async def __call__(
            self, org: str, namespace: str, limit: int, caller: Caller
        ) -> tuple[int, bool, list[Entry]]:
            order.append(self.kind)
            running.append(self.kind)
            most[0] = max(most[0], len(running))
            try:
                # A statement's wait: every other task that is ready runs meanwhile.
                for _ in range(3):
                    await asyncio.sleep(0)
                return await super().__call__(org, namespace, limit, caller)
            finally:
                running.remove(self.kind)

    def statement(name: str, rows: list[dict[str, Any]]) -> Any:
        def answer(sql: str, params: dict[str, Any]) -> list[dict[str, Any]]:
            # No lister reads while a memory-row statement does.
            assert not running
            order.append(name)
            return rows

        return answer

    listers = _table(
        monkeypatch,
        _kind("report"),
        _kind("review"),
        _kind("correction"),
        report=_Slow("report"),
        review=_Slow("review", error=BackendUnavailableError("the store is away")),
        correction=_Slow("correction"),
    )
    ch = _Waits().on(RANKING, statement("ranking", [_row("conflict", 1)]))
    ch.on(USAGE, statement("usage", [])).on(SERVED_SUM, statement("served", [{"served": 0}]))
    ch.on(RUNS, statement("runs", [])).install(monkeypatch)
    out = _run()
    assert order == ["ranking", "usage", "served", "runs", "report", "review", "correction"]
    assert most == [1]
    # Each lister ran once, and the one after a failed lister still answered.
    assert [len(lister.limits) for lister in listers.values()] == [1, 1, 1]
    assert [e.kind for e in out.entries] == ["report"] * 3 + ["correction"] * 3
    assert [n.kind for n in out.not_listed] == ["review"]


class _Numbered(_Lister):
    """A lister whose answer names its read: the total is the read's number. The first
    read waits for `gate`; `most` is the most reads that ran at once and `stopped` the
    reads that were cancelled."""

    def __init__(self, kind: str, fails: tuple[int, ...] = ()) -> None:
        super().__init__(kind)
        self.fails = fails
        self.stopped: list[int] = []
        self.reads = self.running = self.most = 0
        self.reading, self.gate = asyncio.Event(), asyncio.Event()

    async def __call__(
        self, org: str, namespace: str, limit: int, caller: Caller
    ) -> tuple[int, bool, list[Entry]]:
        self.reads += 1
        number = self.reads
        self.running += 1
        self.most = max(self.most, self.running)
        try:
            await super().__call__(org, namespace, limit, caller)
            if number == 1:
                self.reading.set()
                await self.gate.wait()
            # A statement's wait.
            await asyncio.sleep(0)
            if number in self.fails:
                raise OverloadedError("the pool is full")
            return number, False, []
        except asyncio.CancelledError:
            self.stopped.append(number)
            raise
        finally:
            self.running -= 1


async def _call(**kw: Any) -> NamespaceWorklistOutput:
    inp = NamespaceWorklistInput(**{"org": "o", "namespace": "n", **kw})
    return await namespace_worklist.handle_namespace_worklist(inp)


async def _asked() -> None:
    """Every task that is ready runs until it waits: a call started before reaches its
    lister, which answers no statement without waiting."""
    for _ in range(10):
        await asyncio.sleep(0)


def _read_number(out: NamespaceWorklistOutput, kind: str = "report") -> int:
    """The number of the read that answered `kind` in `out`."""
    (total,) = [k.total for k in out.kinds if k.kind == kind]
    return total


def test_calls_that_ask_while_a_lister_reads_share_the_read_after_it(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Fails when each of forty calls runs its own read of a lister, when two reads of
    one lister run at once, or when a call is answered by a read that had started
    before the call asked: that read may not hold what the caller wrote."""
    _ch([]).install(monkeypatch)

    async def scenario() -> tuple[NamespaceWorklistOutput, list[NamespaceWorklistOutput]]:
        (lister,) = _table(monkeypatch, _kind("report"), report=_Numbered("report")).values()
        first = asyncio.create_task(_call())
        await lister.reading.wait()
        later = [asyncio.create_task(_call()) for _ in range(39)]
        await _asked()
        lister.gate.set()
        answers = await first, await asyncio.gather(*later)
        assert (lister.reads, lister.most) == (2, 1)
        return answers

    first, later = asyncio.run(scenario())
    assert _read_number(first) == 1
    assert [_read_number(out) for out in later] == [2] * 39
    # Nothing is kept once the calls are answered: the next call reads again.
    assert (worklist_app._next, worklist_app._running) == ({}, {})


def test_calls_that_differ_share_no_read(monkeypatch: pytest.MonkeyPatch) -> None:
    """Fails when a call is answered by the read of another limit, another caller,
    another namespace, another org or another read scope: the last three would serve
    one reader what another may read."""
    _ch([]).install(monkeypatch)
    subjects = iter(["ann", "ann", "bob", "ann", "ann", "ann", "ann"])
    own = ReadFilters("own_user", "ann", None)

    async def caller(org: str, namespace: str) -> Caller:
        return Caller("viewer", next(subjects))

    monkeypatch.setattr(namespace_worklist, "caller_on", caller)
    monkeypatch.setattr(_Numbered, "reach", (("o", "n"), ("o", "m"), ("p", "n")))
    # The stand-in kind answers each caller its own: no read of it is shared by two.
    monkeypatch.setattr(worklist_app, "ANY_CALLER", frozenset())

    async def scenario() -> _Numbered:
        (lister,) = _table(monkeypatch, _kind("report"), report=_Numbered("report")).values()
        first = asyncio.create_task(_call(limit=5))
        await lister.reading.wait()
        # Another limit, another caller, a call that names no kind and so counts only,
        # another namespace and another org.
        later = [
            asyncio.create_task(_call(**kw))
            for kw in (
                {"limit": 6},
                {"limit": 5},
                {"limit": 5, "kinds": []},
                {"limit": 5, "namespace": "m"},
                {"limit": 5, "org": "p"},
            )
        ]
        # The first call's arguments under another read scope.
        with read_filters_bound(None, own):
            later.append(asyncio.create_task(_call(limit=5)))
        await _asked()
        # Each read its own and answered, with none waiting for the first to end.
        assert (lister.reads, lister.running) == (7, 1)
        lister.gate.set()
        await asyncio.gather(first, *later)
        return lister

    lister = asyncio.run(scenario())
    assert lister.limits == [5, 6, 5, 0, 5, 5, 5]
    assert [c.subject for c in lister.callers] == ["ann", "ann", "bob", "ann", "ann", "ann", "ann"]
    # Each read with the arguments and the scope of its own call.
    assert lister.asked == [("o", "n")] * 4 + [("o", "m"), ("p", "n"), ("o", "n")]
    assert lister.scopes == [WHOLE_NAMESPACE] * 6 + [own]


def test_calls_of_one_subject_under_two_principals_share_no_read(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Fails when a person's call is answered by the read of an agent's call that names
    the same subject: a lister that reads its caller would serve one principal what the
    other opened."""
    _ch([]).install(monkeypatch)
    _as(monkeypatch, "writer")
    principals = iter(["human:ann", "process:ann", "human:ann"])
    monkeypatch.setattr(worklist_app, "acting_actor", lambda: next(principals))
    monkeypatch.setattr(worklist_app, "ANY_CALLER", frozenset())

    async def scenario() -> _Numbered:
        (lister,) = _table(monkeypatch, _kind("report"), report=_Numbered("report")).values()
        first = asyncio.create_task(_call())
        await lister.reading.wait()
        agent = asyncio.create_task(_call())
        await _asked()
        # The agent's call reads at once; the person's second call waits for a read of
        # its own principal.
        again = asyncio.create_task(_call())
        await _asked()
        assert (lister.reads, lister.running) == (2, 1)
        lister.gate.set()
        answers = await asyncio.gather(first, agent, again)
        assert [_read_number(out) for out in answers] == [1, 2, 3]
        return lister

    assert asyncio.run(scenario()).reads == 3


def test_every_caller_shares_the_read_of_a_kind_that_answers_them_all_the_same(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Fails when forty callers of one namespace each run their own read of a kind
    whose lister answers them all the same."""
    _ch([]).install(monkeypatch)
    subjects = (f"member-{n}" for n in range(40))

    async def caller(org: str, namespace: str) -> Caller:
        return Caller("viewer", next(subjects))

    monkeypatch.setattr(namespace_worklist, "caller_on", caller)
    monkeypatch.setattr(worklist_app, "ANY_CALLER", frozenset({"report"}))

    async def scenario() -> list[NamespaceWorklistOutput]:
        (lister,) = _table(monkeypatch, _kind("report"), report=_Numbered("report")).values()
        first = asyncio.create_task(_call())
        await lister.reading.wait()
        later = [asyncio.create_task(_call()) for _ in range(39)]
        await _asked()
        lister.gate.set()
        answers = await asyncio.gather(first, *later)
        assert (lister.reads, lister.most) == (2, 1)
        return answers

    first, *later = asyncio.run(scenario())
    assert [_read_number(out) for out in (first, *later)] == [1] + [2] * 39


class _Unread:
    """A caller whose role and subject no lister may read."""

    def __getattr__(self, name: str) -> Any:
        raise AssertionError(f"the lister read its caller's {name}")


def test_a_lister_whose_read_every_caller_shares_never_reads_its_caller(
    monkeypatch: pytest.MonkeyPatch,
    under_stewardship: list[StewardshipItem],
    disputed: _DisputeRead,
    skill_acts: list[dict[str, Any]],
    open_reports: list[dict[str, Any]],
    drafts: _DraftReads,
    contradicted: list[dict[str, Any]],
    suites_with_drafts: list[dict[str, Any]],
) -> None:
    """Fails when a kind is named in `ANY_CALLER` and its lister reads the caller: the
    answer made for one caller would be served to another."""
    assert set(worklist_app.LISTERS) >= worklist_app.ANY_CALLER
    drafts.rows.append(_draft(1))
    suites_with_drafts.append({"suite": "billing", "pending": 2, "oldest_at": AT})
    contradicted.extend(_contradiction(who) for who in ("human:ann", "human:bo"))
    monkeypatch.setattr(user_corrections_worklist.reads, "served_heads_holding", _served_heads)
    under_stewardship.append(_steward_item("policy/refunds", "overdue"))
    disputed.disputes = [_dispute("refund")]
    skill_acts.append(_act("triage", 1, "save", 1))
    open_reports.append(
        {
            "report_id": "r-1",
            "kind": "incorrect",
            "state": "open",
            "target_kind": "memory",
            "target_key": "policy/refunds",
            "target_copy": "",
            "created_at": AT,
        }
    )

    async def scenario() -> dict[str, int]:
        return {
            kind: (await worklist_app.LISTERS[kind]("o", "n", 5, cast(Caller, _Unread())))[0]
            for kind in sorted(worklist_app.ANY_CALLER)
        }

    assert asyncio.run(scenario()) == {
        "curator_draft": 1,
        "definition_dispute": 1,
        "document_draft": 0,
        "report": 1,
        "review": 1,
        "skill_draft": 1,
        "stale_section": 0,
        "suite_draft": 1,
        "user_contradicted": 1,
    }


def test_a_call_that_reads_sequentially_shares_no_read_with_one_that_does_not(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Fails when a call that reads sequentially, as one that waited at the barrier
    does, is answered by the read of a call that does not: on a replica that has not
    received the write the call waited for, that read misses it."""
    _ch([]).install(monkeypatch)

    async def scenario() -> tuple[_Numbered, list[NamespaceWorklistOutput]]:
        (lister,) = _table(monkeypatch, _kind("report"), report=_Numbered("report")).values()
        first = asyncio.create_task(_call())
        await lister.reading.wait()
        # The same call twice: one beside the first, one that reads sequentially.
        plain = asyncio.create_task(_call())
        with sequential_reads():
            behind = asyncio.create_task(_call())
        await _asked()
        # The sequential call read at once; the plain one waits for the read after the first.
        assert (lister.reads, lister.running) == (2, 1)
        lister.gate.set()
        return lister, await asyncio.gather(first, plain, behind)

    lister, answers = asyncio.run(scenario())
    assert lister.sequential == [False, True, False]
    assert [_read_number(out) for out in answers] == [1, 3, 2]


def test_a_cancelled_call_leaves_the_read_to_the_calls_that_share_it(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Fails when a read is cancelled with one of the calls it answers, running or not
    yet started, or when the calls that share it are cancelled or never answered."""
    _ch([]).install(monkeypatch)

    async def scenario() -> list[NamespaceWorklistOutput]:
        (lister,) = _table(monkeypatch, _kind("report"), report=_Numbered("report")).values()
        # Two calls share the first read and three the read after it.
        pair = [asyncio.create_task(_call()) for _ in range(2)]
        await lister.reading.wait()
        later = [asyncio.create_task(_call()) for _ in range(3)]
        await _asked()
        left = [pair[0], later[0]]
        for call in left:
            call.cancel()
        await asyncio.wait(left)
        assert all(call.cancelled() for call in left)
        await _asked()
        # The first read still runs, and the next has not started beside it.
        assert (lister.reads, lister.running, lister.stopped) == (1, 1, [])
        lister.gate.set()
        return await asyncio.gather(pair[1], *later[1:])

    assert [_read_number(out) for out in asyncio.run(scenario())] == [1, 2, 2]
    assert (worklist_app._next, worklist_app._running) == ({}, {})
    assert worklist_app._waiting == {}


def test_a_read_every_call_has_left_is_cancelled_and_holds_no_later_call(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Fails when a read goes on after the only call it answers was cancelled, when the
    next call waits for it, or when a call that asks after the cancellation is
    cancelled with a read that had not started."""
    _ch([]).install(monkeypatch)

    async def scenario() -> list[NamespaceWorklistOutput]:
        (lister,) = _table(monkeypatch, _kind("report"), report=_Numbered("report")).values()
        lone = asyncio.create_task(_call())
        await lister.reading.wait()
        # A second call waits for the read after the lone call's, and leaves too.
        queued = asyncio.create_task(_call())
        await _asked()
        queued.cancel()
        lone.cancel()
        # Asked in the same turn of the loop as the cancellations, before either read
        # has stopped: neither read answers it.
        after = asyncio.create_task(_call())
        await asyncio.wait([lone, queued])
        assert lone.cancelled() and queued.cancelled()
        await _asked()
        # The lone call's read stopped with its gate still shut.
        assert lister.stopped == [1]
        return [await after, await _call()]

    assert [_read_number(out) for out in asyncio.run(scenario())] == [2, 3]
    assert (worklist_app._next, worklist_app._running) == ({}, {})
    assert worklist_app._waiting == {}


def test_a_shared_read_that_fails_is_unavailable_in_each_call_that_shared_it(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Fails when a call that shared a failed read is answered a count, when the failure
    fails a whole call, or when the read after a failed one is not run."""
    _ch([]).install(monkeypatch)

    async def scenario() -> list[NamespaceWorklistOutput]:
        listers = _table(monkeypatch, _kind("report"), report=_Numbered("report", fails=(1, 2)))
        first = asyncio.create_task(_call())
        await listers["report"].reading.wait()
        later = [asyncio.create_task(_call()) for _ in range(3)]
        await _asked()
        listers["report"].gate.set()
        return [*await asyncio.gather(first, *later), await _call()]

    *failed, after = asyncio.run(scenario())
    for out in failed:
        assert [(n.kind, n.cause, n.code) for n in out.not_listed] == [
            ("report", "unavailable", "OVERLOADED")
        ]
        assert [k.kind for k in out.kinds] == ROWS
    assert (_read_number(after), after.not_listed) == (3, [])


class _Noting(_Numbered):
    """A numbered lister whose every read notes that it could not read the stamps of
    the namespace's copies, as the report lister's read of them does."""

    async def __call__(
        self, org: str, namespace: str, limit: int, caller: Caller
    ) -> tuple[int, bool, list[Entry]]:
        degradations.partial("knowledge", "copy_stamps_unread")
        return await super().__call__(org, namespace, limit, caller)


UNREAD = "knowledge: copy_stamps_unread"


async def _noted_call() -> tuple[NamespaceWorklistOutput, list[str]]:
    """A call under a note list of its own, as a transport binds one a request: its
    answer and the notes its response carries."""
    degradations.begin()
    out = await _call()
    return out, degradations.current()


def test_every_call_a_shared_read_answers_carries_the_reads_notes(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Fails when a note a lister's read made reaches only the call the read was started
    for: a call that joined the read is answered its entries with no word that they are
    fewer than the whole."""
    _ch([]).install(monkeypatch)

    async def scenario() -> list[tuple[NamespaceWorklistOutput, list[str]]]:
        (lister,) = _table(monkeypatch, _kind("report"), report=_Noting("report")).values()
        # Two calls share the first read and two the read after it.
        pair = [asyncio.create_task(_noted_call()) for _ in range(2)]
        await lister.reading.wait()
        later = [asyncio.create_task(_noted_call()) for _ in range(2)]
        await _asked()
        lister.gate.set()
        answers = await asyncio.gather(*pair, *later)
        assert lister.reads == 2
        return answers

    answers = asyncio.run(scenario())
    assert [_read_number(out) for out, _notes in answers] == [1, 1, 2, 2]
    # Each call's own list names the note, once.
    assert [notes for _out, notes in answers] == [[UNREAD]] * 4


def test_a_call_gets_a_shared_reads_notes_after_the_call_that_started_it_was_cancelled(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Fails when the notes of a read stay with the request it was started under: that
    call was cancelled, and the call the read still answers gets none."""
    _ch([]).install(monkeypatch)

    async def scenario() -> tuple[NamespaceWorklistOutput, list[str]]:
        (lister,) = _table(monkeypatch, _kind("report"), report=_Noting("report")).values()
        started, joined = (asyncio.create_task(_noted_call()) for _ in range(2))
        await lister.reading.wait()
        started.cancel()
        await asyncio.wait([started])
        assert started.cancelled() and lister.stopped == []
        lister.gate.set()
        return await joined

    out, notes = asyncio.run(scenario())
    assert (_read_number(out), notes) == (1, [UNREAD])


def test_the_notes_of_a_shared_read_that_fails_are_dropped_with_it(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Fails when a call is answered a note of a read that gave it no entries: the kind
    is unavailable in each call the read answers, and that is the one note of each."""
    _ch([]).install(monkeypatch)

    async def scenario() -> list[tuple[NamespaceWorklistOutput, list[str]]]:
        listers = _table(monkeypatch, _kind("report"), report=_Noting("report", fails=(1,)))
        pair = [asyncio.create_task(_noted_call()) for _ in range(2)]
        await listers["report"].reading.wait()
        listers["report"].gate.set()
        return await asyncio.gather(*pair)

    for out, notes in asyncio.run(scenario()):
        assert [(n.kind, n.cause) for n in out.not_listed] == [("report", "unavailable")]
        assert notes == ["namespace.worklist: kind_unavailable (report)"]


def test_a_kind_with_no_lister_is_unavailable(monkeypatch: pytest.MonkeyPatch) -> None:
    _table(monkeypatch, _kind("report"))
    _ch([]).install(monkeypatch)
    out = _run()
    assert [(n.kind, n.cause, n.code) for n in out.not_listed] == [
        ("report", "unavailable", "INTERNAL_ERROR")
    ]
    assert [k.kind for k in out.kinds] == ROWS


def test_kinds_lists_only_the_named_kinds_and_counts_every_kind(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    listers = _table(
        monkeypatch,
        _kind("report"),
        _kind("review"),
        report=_Lister("report", total=7),
        review=_Lister("review", total=1),
    )
    ranked = [
        _row("conflict", 1, total=5, served=2),
        _row("proposal", 2, total=3),
        _row("proposal", 3, total=3),
    ]
    ch = _ch(ranked).install(monkeypatch)
    # A name given twice counts once.
    out = _run(kinds=["proposal", "report", "proposal"], limit=2)
    assert [(k.kind, k.total, k.truncated) for k in out.kinds] == [
        ("conflict", 5, True),
        ("evidence_changed", 0, False),
        ("stale_verification", 0, False),
        ("proposal", 3, True),
        ("report", 7, True),
        ("review", 1, False),
    ]
    assert [(i.kind, i.memory_id) for i in out.items] == [
        ("proposal", _id(2)),
        ("proposal", _id(3)),
    ]
    assert [e.kind for e in out.entries] == ["report", "report"]
    assert out.unknown_kinds == []
    # A row kind is listed, so the statement keeps the call's limit; the rows of the kind
    # that was not named are dropped before the usage read.
    assert ch.statements(RANKING)[0].params["lim"] == 2
    assert ch.statements(USAGE)[0].params["ids"] == [_id(2), _id(3)]
    # A kind that was not named is counted with a limit of 0.
    assert (listers["report"].limits, listers["review"].limits) == ([2], [0])
    # The conflict that was not listed was served: the namespace records served reads.
    assert (out.served_recorded, out.served_total) == (True, 2)
    # The run read names the keys of the listed rows alone.
    assert ch.statements(RUNS)[0].params["keys"] == ["k2", "k3"]


def test_an_empty_kinds_lists_nothing_and_counts_every_kind(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    listers = _table(monkeypatch, _kind("report"), report=_Lister("report", total=7))
    ranked = [_row("conflict", 1, total=5), _row("proposal", 2, total=3)]
    ch = _ch(ranked).install(monkeypatch)
    out = _run(kinds=[], limit=50)
    assert [(k.kind, k.total) for k in out.kinds] == [
        ("conflict", 5),
        ("evidence_changed", 0),
        ("stale_verification", 0),
        ("proposal", 3),
        ("report", 7),
    ]
    assert (out.items, out.entries, out.not_listed, out.unknown_kinds) == ([], [], [], [])
    # One row a kind carries the kind's whole count; no row is listed, so no usage read.
    assert ch.statements(RANKING)[0].params["lim"] == 1
    assert ch.statements(USAGE) == []
    assert listers["report"].limits == [0]
    # No ranked row was served: the sum still tells whether the namespace records any.
    assert len(ch.statements(SERVED_SUM)) == 1 and out.served_recorded is False


def test_an_unknown_kind_name_is_skipped_and_returned(monkeypatch: pytest.MonkeyPatch) -> None:
    # An admin lists every kind of the table.
    _as(monkeypatch, "admin")
    ch = _ch([_row("conflict", 1), _row("proposal", 2)]).install(monkeypatch)
    out = _run(kinds=["later_kind", "conflict", "later_kind", "other"])
    assert out.unknown_kinds == ["later_kind", "other"]
    assert [i.kind for i in out.items] == ["conflict"]
    assert [k.kind for k in out.kinds] == [k.kind for k in KINDS]
    # Only unknown names: nothing is listed and every kind is counted.
    out = _run(kinds=["later_kind"])
    assert (out.items, out.unknown_kinds) == ([], ["later_kind"])
    assert [(k.kind, k.total) for k in out.kinds] == [
        ("conflict", 1),
        ("definition_dispute", 0),
        ("user_contradicted", 0),
        ("evidence_changed", 0),
        ("upstream_changed", 0),
        ("stale_section", 0),
        ("report", 0),
        ("stale_verification", 0),
        ("review", 0),
        ("proposal", 1),
        ("curator_draft", 0),
        ("skill_draft", 0),
        ("document_draft", 0),
        ("suite_draft", 0),
        ("question", 0),
        ("correction", 0),
    ]
    assert ch.statements(RANKING)[1].params["lim"] == 1


def test_a_row_item_keeps_every_field_it_had_and_none_is_null() -> None:
    # The fields a released typed client requires of an item, with the two that may be
    # null. A field renamed, dropped or made nullable breaks that client.
    required = {
        "kind": str,
        "memory_key": str,
        "memory_id": str,
        "version": int,
        "agent": str,
        "user_id": str,
        "session_id": str,
        "source_class": str,
        "sensitivity": str,
        "updated_at": datetime,
        "served_count": int,
        "served_agents": int,
        "last_served_at": datetime | None,
        "used_count": int,
        "harm_count": int,
    }
    optional = {
        "verified_by": (str, ""),
        "verified_at": (datetime | None, None),
        "state": (str, ""),
        "steward": (str | None, ""),
        "responsible": (str | None, ""),
        "steward_problem": (str | None, ""),
        "runs": (int | None, None),
        "runs_examined": (int | None, None),
        "runs_readable": (int | None, None),
        "grades": (dict[str, int] | None, None),
        "runs_sampled": (bool | None, None),
    }
    fields = WorklistItem.model_fields
    assert set(fields) == set(required) | set(optional)
    for name, annotation in required.items():
        assert (fields[name].annotation, fields[name].is_required()) == (annotation, True), name
    for name, (annotation, default) in optional.items():
        assert (fields[name].annotation, fields[name].default) == (annotation, default), name
    # An answer of a build that names no entry, kind not listed or unknown name parses.
    old = {
        "org": "o",
        "namespace": "n",
        "computed_at": AT,
        "window_days": 30,
        "kinds": [
            {
                "kind": "conflict",
                "total": 0,
                "truncated": False,
                "reason": "r",
                "settle_op": "conflicts.resolve",
                "settle_role": "admin",
            }
        ],
        "items": [],
        "served_recorded": False,
        "served_covers": "c",
    }
    parsed = NamespaceWorklistOutput.model_validate(old)
    assert (parsed.entries, parsed.not_listed, parsed.unknown_kinds) == ([], [], [])
    assert (parsed.kinds[0].listing_role, parsed.kinds[0].capped) == ("viewer", False)
    # What that build did not read is absent, never a zero.
    assert (parsed.runs_evidence, parsed.served_total) == (None, None)


@pytest.mark.parametrize(("auth_required", "listed"), [(False, True), (True, False)])
def test_a_call_with_no_principal_lists_an_admin_kind_only_where_auth_is_off(
    monkeypatch: pytest.MonkeyPatch, auth_required: bool, listed: bool
) -> None:
    from server.settings import settings

    listers = _table(monkeypatch, _kind("review", "admin"), review=_Lister("review"))
    _ch([]).install(monkeypatch)
    monkeypatch.setattr(namespace_worklist, "current_auth", lambda: None)
    monkeypatch.setattr(type(settings), "auth_actually_required", lambda self: auth_required)
    out = _run()
    assert ("review" in [k.kind for k in out.kinds]) is listed
    assert ([n.cause for n in out.not_listed] == ["role"]) is not listed
    assert (listers["review"].limits == [10]) is listed


@pytest.mark.parametrize("held", ["viewer", "writer", "admin"])
def test_the_callers_role_is_the_highest_the_gate_admits(
    monkeypatch: pytest.MonkeyPatch, held: str
) -> None:
    from server.auth.authz import CachedGate
    from server.auth.jwt import AuthInfo
    from server.operations.base import Role

    auth = AuthInfo(
        subject="ann", org="o", namespaces=("n",), roles=(Role.VIEWER,), is_service_account=False
    )
    asked: list[tuple[str, str]] = []

    async def admits(self: Any, namespace: str, role: Role) -> bool:
        assert (self.auth, self.org) == (auth, "o")
        asked.append((namespace, role.name.lower()))
        return role <= Role[held.upper()]

    monkeypatch.setattr(namespace_worklist, "current_auth", lambda: auth)
    monkeypatch.setattr(CachedGate, "admits", admits)
    assert asyncio.run(namespace_worklist.caller_on("o", "n")) == Caller(held, "ann")
    # The gate is asked, the highest role first: a claim alone names no role.
    assert asked[0] == ("n", "admin") and all(ns == "n" for ns, _ in asked)


def test_sections_follow_the_kind_table_and_a_row_is_listed_once_per_kind(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # An admin lists every kind of the table.
    _as(monkeypatch, "admin")
    # The statement orders by served reads across kinds, so the kinds arrive mixed.
    verified = {"verified_by": "human:alice", "verified_at": AT}
    ranked = [
        _row("proposal", 1, total=2, served=9),
        _row("conflict", 2, total=2, served=5),
        # A conflicted row whose verification went stale is one row of each kind.
        _row("stale_verification", 2, total=2, served=5, **verified),
        _row("proposal", 3, total=2),
        _row("stale_verification", 5, total=2, **verified),
        _row("conflict", 4, total=2),
    ]
    _ch(ranked).install(monkeypatch)
    out = _run()
    table = [k.kind for k in KINDS]
    assert [k.kind for k in out.kinds] == table
    assert table == [
        "conflict",
        "definition_dispute",
        "user_contradicted",
        "evidence_changed",
        "upstream_changed",
        "stale_section",
        "report",
        "stale_verification",
        "review",
        "proposal",
        "curator_draft",
        "skill_draft",
        "document_draft",
        "suite_draft",
        "question",
        "correction",
    ]
    assert [(i.kind, i.memory_id) for i in out.items] == [
        ("conflict", _id(2)),
        ("conflict", _id(4)),
        ("stale_verification", _id(2)),
        ("stale_verification", _id(5)),
        ("proposal", _id(1)),
        ("proposal", _id(3)),
    ]
    assert len({(i.kind, i.memory_id) for i in out.items}) == len(out.items)
    # Who verified and when are the row's, under any kind; empty and null when never.
    assert [(i.verified_by, i.verified_at) for i in out.items] == [
        ("", None),
        ("", None),
        ("human:alice", AT),
        ("human:alice", AT),
        ("", None),
        ("", None),
    ]
    by_kind = {k.kind: k for k in out.kinds}
    assert (by_kind["conflict"].settle_op, by_kind["conflict"].settle_role) == (
        "conflicts.resolve",
        "admin",
    )
    # A writer decides the session memories it wrote where the namespace is its own.
    assert (by_kind["proposal"].settle_op, by_kind["proposal"].settle_role) == (
        "memory.proposal_decide",
        "writer",
    )
    stale = by_kind["stale_verification"]
    assert (stale.settle_op, stale.settle_role) == ("memory.verify", "writer")
    # "stale" alone names a stale code link elsewhere: the reason says what went stale.
    assert "verification" in stale.reason
    # No item is under stewardship here: none is an entry.
    assert (out.entries, out.not_listed, out.unknown_kinds) == ([], [], [])


def test_the_kind_table_and_its_predicates_name_the_same_kinds() -> None:
    # A predicate for each kind of memory rows but the changed-evidence kind, and for no
    # other, in the table's order.
    static = [k.kind for k in KINDS if k.row and k.kind != EVIDENCE_CHANGED]
    assert static == list(worklist_store.KIND_SQL)
    assert EVIDENCE_CHANGED in ROWS
    sql = worklist_store._statement("")
    for kind, predicate in worklist_store.KIND_SQL.items():
        assert f"if({predicate}, '{kind}', '')" in sql
        # A predicate that holds an OR of its own is one operand of the filter.
        assert f"({predicate})" in sql.split("tombstoned_at IS NULL", 1)[1]
    assert EVIDENCE_CHANGED not in sql
    # The changed-evidence kind's predicate is rendered from the lists of ids a call
    # binds: one operand of the filter, whatever the number of lists.
    sql = worklist_store._statement("", ["evidence_ids_0", "evidence_ids_1"])
    named = "memory_id IN {evidence_ids_0:Array(UUID)} OR memory_id IN {evidence_ids_1:Array(UUID)}"
    assert f"if({named}, '{EVIDENCE_CHANGED}', '')" in sql
    assert f"({named})" in sql.split("tombstoned_at IS NULL", 1)[1]


def test_validate_and_the_worklist_share_one_stale_predicate() -> None:
    hashes = (
        "verified_sha256 = '' OR content_sha256 IN ('', '0') OR verified_sha256 != content_sha256"
    )
    assert trust.STALE_SQL == f"verified_by != '' AND ({hashes})"
    kind = worklist_store.KIND_SQL["stale_verification"]
    assert kind == f"status IN ('active', 'conflicted') AND {trust.STALE_SQL}"
    check = namespace_validate._CHECKS["stale_verification"][2]
    assert f"AND {trust.STALE_SQL}" in " ".join(check.split())
    # Neither module spells a hash column of its own: a second copy of the predicate
    # would let the two reads disagree on which rows are stale.
    for module in (worklist_store, namespace_validate):
        assert "verified_sha256" not in inspect.getsource(module), module.__name__


def test_truncated_is_total_over_limit(monkeypatch: pytest.MonkeyPatch) -> None:
    # Two listed of five conflicts; two listed of two proposals.
    ranked = [
        _row("conflict", 1, total=5),
        _row("conflict", 2, total=5),
        _row("proposal", 3, total=2),
        _row("proposal", 4, total=2),
    ]
    ch = _ch(ranked).install(monkeypatch)
    out = _run(limit=2)
    by_kind = {k.kind: k for k in out.kinds}
    assert (by_kind["conflict"].total, by_kind["conflict"].truncated) == (5, True)
    # As many listed as the limit, and none left out.
    assert (by_kind["proposal"].total, by_kind["proposal"].truncated) == (2, False)
    assert ch.statements(RANKING)[0].params["lim"] == 2


def test_served_recorded_is_true_exactly_when_served_total_is_above_zero(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Fails when `served_recorded` is read from the listed rows, when the sum is skipped
    on a call that lists a served row or no row, or when `served_total` is a listed
    row's count."""
    # An admin lists every kind of the table.
    _as(monkeypatch, "admin")
    # The namespace's reads are more than the listed keys'.
    ranked = [_row("conflict", 1), _row("proposal", 2, served=3)]
    ch = _ch(ranked, served=40).install(monkeypatch)
    out = _run()
    assert (out.served_recorded, out.served_total) == (True, 40)
    assert len(ch.statements(SERVED_SUM)) == 1

    # No listed row was served, and the namespace recorded no served read.
    ch = _ch([_row("conflict", 1)]).install(monkeypatch)
    out = _run()
    assert (out.served_recorded, out.served_total) == (False, 0)
    assert len(ch.statements(SERVED_SUM)) == 1

    # No listed row was served, but another key of the namespace was.
    ch = _ch([_row("conflict", 1)], served=1).install(monkeypatch)
    out = _run()
    assert (out.served_recorded, out.served_total) == (True, 1)

    # An empty list is summed too, and reads no receipt.
    ch = _ch([]).install(monkeypatch)
    out = _run()
    assert (out.items, out.entries, out.served_recorded, out.served_total) == ([], [], False, 0)
    assert [k.total for k in out.kinds] == [0] * len(KINDS)
    assert len(ch.statements(SERVED_SUM)) == 1 and ch.statements(RUNS) == []
    assert (out.runs_evidence, out.graded_covers) == ("recorded", GRADED_COVERS)
    assert (out.fallback_steward, out.fallback_problem) == ("", "")


def test_the_window_is_bound_as_a_utc_day_and_the_usage_read_names_the_listed_ids(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(worklist_app, "naive_utc_now", lambda: datetime(2026, 3, 10, 23, 59, 59))
    usage = [{"mid": _id(1), "used": 4, "harm": 1}]
    ch = _ch([_row("conflict", 1), _row("conflict", 2)], usage=usage).install(monkeypatch)
    out = _run(window_days=7)
    # day > since: the seven days that end today.
    assert ch.statements(RANKING)[0].params["since"] == date(2026, 3, 3)
    assert ch.statements(SERVED_SUM)[0].params["since"] == date(2026, 3, 3)
    # The receipts cover the same days: from the first second of the day after `since`.
    assert ch.statements(RUNS)[0].params["since"] == datetime(2026, 3, 4)
    assert ch.statements(USAGE)[0].params["ids"] == [_id(1), _id(2)]
    assert [(i.used_count, i.harm_count) for i in out.items] == [(4, 1), (0, 0)]
    assert out.window_days == 7


@pytest.mark.parametrize("failing", [RANKING, USAGE, SERVED_SUM])
def test_a_failed_statement_fails_the_call(
    monkeypatch: pytest.MonkeyPatch, failing: str, disputed: _DisputeRead
) -> None:
    """Fails when a failed ranking, usage or served sum is answered: a served sum that
    failed would read as no read recorded."""

    def boom(sql: str, params: dict[str, Any]) -> list[dict[str, Any]]:
        raise RuntimeError(f"statement failed: {failing}")

    ch = RecordingCH()
    routes = ((RANKING, [_row("conflict", 1)]), (USAGE, []), (SERVED_SUM, [{"served": 0}]))
    for needle, rows in routes:
        ch.on(needle, boom if needle == failing else rows)
    ch.install(monkeypatch)
    with pytest.raises(RuntimeError, match="statement failed"):
        _run()
    # The call failed before the run read and before any lister read.
    assert ch.statements(RUNS) == []
    assert disputed.sequential == []


def test_a_row_the_authority_no_longer_serves_is_dropped_and_stays_in_total(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    order: list[str] = []
    ranked = [
        _row("conflict", 1, total=3),
        _row("conflict", 2, total=3),
        _row("proposal", 3, total=1),
    ]

    def ranking(sql: str, params: dict[str, Any]) -> list[dict[str, Any]]:
        order.append(f"ranked lim={params['lim']}")
        return ranked

    async def heads(keys: list[Any]) -> dict[Any, dict[str, Any]]:
        order.append(f"heads {len(keys)}")
        # k1 moved on to a newer version, k3 was deleted; k2 is at the version read.
        return {
            ("o", "n", "bot", "-", "-", "k1"): {"version": 8, "redacted_at": None},
            ("o", "n", "bot", "-", "-", "k2"): {"version": 7, "redacted_at": None},
        }

    async def admit(org: str, namespaces: Any) -> bool:
        return False

    monkeypatch.setattr(lifecycle.pg, "enabled", lambda: True)
    monkeypatch.setattr(lifecycle.pg_memory, "heads_by_keys", heads)
    monkeypatch.setattr(pg_validation, "admit", admit)
    ch = RecordingCH().on(RANKING, ranking).on(USAGE, []).on(SERVED_SUM, [{"served": 0}])
    ch.on(RUNS, []).install(monkeypatch)
    out = _run(limit=2)
    # The head check reads the rows the limit kept, after the statement.
    assert order == ["ranked lim=2", "heads 3"]
    assert [(i.kind, i.memory_id) for i in out.items] == [("conflict", _id(2))]
    by_kind = {k.kind: k for k in out.kinds}
    assert (by_kind["conflict"].total, by_kind["conflict"].truncated) == (3, True)
    assert (by_kind["proposal"].total, by_kind["proposal"].truncated) == (1, False)
    # The usage read names only what is still listed.
    assert ch.statements(USAGE)[0].params["ids"] == [_id(2)]


def test_every_statement_runs_inside_the_published_barrier(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    admitted: list[tuple[str, list[str]]] = []
    inside: list[bool] = []

    async def admit(org: str, namespaces: Any) -> bool:
        admitted.append((org, list(namespaces)))
        return False

    def read(rows: list[dict[str, Any]]) -> Any:
        def answer(sql: str, params: dict[str, Any]) -> list[dict[str, Any]]:
            inside.append(pg_validation._published.get())
            return rows

        return answer

    monkeypatch.setattr(pg_validation, "admit", admit)
    ch = RecordingCH()
    ch.on(RANKING, read([_row("conflict", 1)])).on(USAGE, read([]))
    ch.on(SERVED_SUM, read([{"served": 0}])).on(RUNS, read([]))
    ch.install(monkeypatch)
    _run()
    assert admitted == [("o", ["n"])]
    assert inside == [True, True, True, True]
    assert pg_validation._published.get() is False


def test_every_lister_runs_inside_the_read_barrier(monkeypatch: pytest.MonkeyPatch) -> None:
    admitted: list[tuple[str, list[str]]] = []

    async def admit(org: str, namespaces: Any) -> bool:
        admitted.append((org, list(namespaces)))
        return False

    monkeypatch.setattr(pg_validation, "admit", admit)
    listers = _table(
        monkeypatch,
        _kind("report"),
        _kind("review"),
        report=_Lister("report"),
        review=_Lister("review", error=RuntimeError("away")),
    )
    _ch([_row("conflict", 1)]).install(monkeypatch)
    _run(kinds=["report"])
    # One barrier for the call; a listed kind, a counted kind and a failing one read in it.
    assert admitted == [("o", ["n"])]
    assert (listers["report"].inside, listers["review"].inside) == ([True], [True])
    assert pg_validation._published.get() is False


def test_the_barriers_refusal_fails_the_call_before_any_read(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async def behind(org: str, namespaces: Any) -> bool:
        raise ProjectionBehindError("the projection is behind")

    monkeypatch.setattr(pg_validation, "admit", behind)
    ch = _ch([_row("conflict", 1)]).install(monkeypatch)
    with pytest.raises(ProjectionBehindError):
        _run()
    assert ch.calls == []


def test_computed_at_is_read_once_the_barrier_let_the_reads_start(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    now = [datetime(2026, 3, 10, 23, 59, 59)]

    async def admit(org: str, namespaces: Any) -> bool:
        # The wait for the projection crosses 00:00 UTC.
        now[0] = datetime(2026, 3, 11, 0, 0, 1)
        return False

    monkeypatch.setattr(pg_validation, "admit", admit)
    monkeypatch.setattr(namespace_worklist, "naive_utc_now_seconds", lambda: now[0])
    monkeypatch.setattr(worklist_app, "naive_utc_now", lambda: now[0])
    ch = _ch([_row("conflict", 1)]).install(monkeypatch)
    out = _run(window_days=7)
    assert out.computed_at == datetime(2026, 3, 11, 0, 0, 1)
    # The window counts back from the day of `computed_at`.
    since = ch.statements(RANKING)[0].params["since"]
    assert since == out.computed_at.date() - timedelta(days=7)


def test_window_and_limit_bounds() -> None:
    for bad in ({"window_days": 0}, {"window_days": 91}, {"limit": 0}, {"limit": 101}):
        with pytest.raises(ValidationError):
            NamespaceWorklistInput(org="o", namespace="n", **bad)
    for good in ({"window_days": 1}, {"window_days": 90}, {"limit": 1}, {"limit": 100}):
        NamespaceWorklistInput(org="o", namespace="n", **good)
    default = NamespaceWorklistInput(org="o", namespace="n")
    assert (default.window_days, default.limit, default.kinds) == (30, 10, None)
    # At most 20 names of at most 64 characters, so an echoed unknown name stays small.
    for bad in (["k"] * 21, ["k" * 65]):
        with pytest.raises(ValidationError):
            NamespaceWorklistInput(org="o", namespace="n", kinds=bad)
    NamespaceWorklistInput(org="o", namespace="n", kinds=["k" * 64] * 20)


def test_the_wire_text_names_no_op() -> None:
    """A field comment is a reference row and a docstring a tool or schema description:
    an op named there is renamed or marked by no listing. Op names travel as values."""
    handler_doc = namespace_worklist.handle_namespace_worklist.__doc__ or ""
    texts = {
        "models": inspect.getsource(models_worklist),
        "handler docstring": handler_doc,
    }
    for where, text in texts.items():
        named = sorted({m for m in re.findall(mcp_op.OP_MENTION, text) if m in OPERATIONS_BY_NAME})
        assert not named, f"{where} names {named}"
    # The built-in chat shows the handler docstring as the tool's text: one sentence.
    assert handler_doc.strip() == (
        "List what waits for a person's decision in one namespace, by kind."
    )
    assert (NamespaceWorklistInput.__doc__ or "").startswith(handler_doc.strip())


def test_the_call_is_read_only_and_listed_on_no_default_roster() -> None:
    from server.identity.domain.read_scope import honours_read_scope
    from server.operations.toolsets import listed_under_all

    op = OPERATIONS_BY_NAME["namespace.worklist"]
    assert op.read_only and op.maturity == "experimental"
    assert not listed_under_all(op)
    # A token narrowed below the namespace is refused: the served counts have no user
    # or session to narrow by.
    assert not honours_read_scope("namespace.worklist")


RUN_FIELDS = ("runs", "runs_examined", "runs_readable", "grades", "runs_sampled")
NO_GRADE = {"pass": 0, "fail": 0, "ungraded": 0}


def _run_row(
    key: str, runs: int, examined: int, readable: int, passed: int, failed: int
) -> dict[str, Any]:
    """One row of the run read, as ClickHouse answers it."""
    return {
        "memory_key": key,
        "runs": runs,
        "runs_examined": examined,
        "runs_readable": readable,
        "passed": passed,
        "failed": failed,
    }


def _run_fields(item: WorklistItem) -> tuple[Any, ...]:
    return tuple(getattr(item, name) for name in RUN_FIELDS)


def _stewards(row: Any) -> tuple[str | None, str | None, str | None]:
    return row.steward, row.responsible, row.steward_problem


def test_run_numbers_are_null_when_receipts_are_not_recorded(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Fails on a zero, a `false`, or a receipt statement sent with the switch off."""
    from server.settings import settings

    monkeypatch.setattr(settings, "read_receipts_enabled", False)
    runs = [_run_row("k1", 3, 3, 3, 1, 1)]
    ch = _ch([_row("conflict", 1, served=2)], runs=runs).install(monkeypatch)
    out = _run()
    assert out.runs_evidence == "not_recorded"
    assert _run_fields(out.items[0]) == (None, None, None, None, None)
    assert ch.statements(RUNS) == []
    # The served numbers come from the served rows, which the switch does not stop.
    assert (out.items[0].served_count, out.served_total) == (2, 2)
    # A call that lists no item answers from the switch too.
    _ch([]).install(monkeypatch)
    assert _run().runs_evidence == "not_recorded"


def test_run_numbers_are_null_and_the_call_answers_when_the_receipt_read_fails(
    monkeypatch: pytest.MonkeyPatch,
    under_stewardship: list[StewardshipItem],
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Fails when the call fails, `runs_evidence` is not `unavailable`, or any other
    field is missing."""
    # An admin lists every kind of the table.
    _as(monkeypatch, "admin")

    def boom(sql: str, params: dict[str, Any]) -> list[dict[str, Any]]:
        raise RuntimeError("the receipts are away: detail-of-the-failure")

    under_stewardship.append(_steward_item("k1", "overdue", agent="bot"))
    usage = [{"mid": _id(1), "used": 4, "harm": 1}]
    ranked = [_row("conflict", 1, served=2, total=3)]
    _ch(ranked, usage=usage, served=9, runs=boom).install(monkeypatch)
    with caplog.at_level(logging.WARNING), degradations.scoped():
        out = _run()
        noted = degradations.current()
    assert out.runs_evidence == "unavailable"
    item = out.items[0]
    assert _run_fields(item) == (None, None, None, None, None)
    assert (item.served_count, item.served_agents, item.last_served_at) == (2, 1, AT)
    assert (item.used_count, item.harm_count) == (4, 1)
    assert _stewards(item) == ("ana@example.com", "ana@example.com", "")
    assert (out.served_total, out.served_recorded, out.graded_covers) == (9, True, GRADED_COVERS)
    assert [k.kind for k in out.kinds] == [k.kind for k in KINDS]
    assert ([e.kind for e in out.entries], out.not_listed) == (["review"], [])
    assert noted == ["namespace.worklist: runs_unavailable"]
    # The log names the error's class and nothing of its text.
    said = [r.getMessage() for r in caplog.records if "run evidence" in r.getMessage()]
    assert said == ["worklist run evidence could not be read: RuntimeError"]


def test_a_read_outside_any_run_is_not_a_run(monkeypatch: pytest.MonkeyPatch) -> None:
    """Fails when the statement lacks the no-run parameter, the session form or the
    `SERVED` fragment, or writes any of them as a literal."""
    ch = _ch([_row("conflict", 1)]).install(monkeypatch)
    _run()
    sent = ch.statements(RUNS)[0]
    sql = " ".join(sent.sql.split())
    assert "run_id != {no_run:String}" in sql
    assert "NOT match(run_id, {session_form:String})" in sql
    assert receipt_reads.SERVED in sql
    assert (sent.params["no_run"], sent.params["session_form"]) == (SENTINEL, SESSION_RUN_ID_SQL)
    assert sent.params["inspectors"] == list(INSPECTOR_CONSUMERS)
    for literal in (f"'{SENTINEL}'", "mcp-", *INSPECTOR_CONSUMERS):
        assert literal not in sent.sql, literal
    # Both tables are read in the request's namespace alone.
    assert sql.count("org = {org:String} AND namespace = {ns:String}") == 2
    assert (sent.params["org"], sent.params["ns"], sent.params["kind"]) == ("o", "n", "memory")


def test_grades_sum_to_the_readable_runs_and_never_move_used_or_harm(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Fails when the three grades do not sum to `runs_readable`, when the map holds
    another key, or when a grade changes a served, used or harm number."""
    usage = [{"mid": _id(1), "used": 4, "harm": 1}]
    ranked = [_row("conflict", 1, served=6)]
    _ch(ranked, usage=usage).install(monkeypatch)
    before = _run().items[0]
    _ch(ranked, usage=usage, runs=[_run_row("k1", 7, 7, 6, 2, 3)]).install(monkeypatch)
    item = _run().items[0]
    assert item.grades == {"pass": 2, "fail": 3, "ungraded": 1}
    assert sum(item.grades.values()) == item.runs_readable == 6
    assert (item.runs, item.runs_examined, item.runs_sampled) == (7, 7, False)
    for name in ("served_count", "served_agents", "last_served_at", "used_count", "harm_count"):
        assert getattr(item, name) == getattr(before, name), name
    for readable, passed, failed in [(0, 0, 0), (5, 5, 0), (5, 0, 5), (9, 4, 2)]:
        grades = run_numbers(_run_row("k", readable, readable, readable, passed, failed))["grades"]
        assert list(grades) == ["pass", "fail", "ungraded"]
        assert sum(grades.values()) == readable


def test_a_run_stored_in_another_namespace_is_examined_and_not_readable(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Fails when a run with no run row in the namespace is readable or takes a grade,
    `ungraded` included."""
    _ch([_row("conflict", 1)], runs=[_run_row("k1", 3, 3, 2, 1, 1)]).install(monkeypatch)
    item = _run().items[0]
    assert (item.runs, item.runs_examined, item.runs_readable) == (3, 3, 2)
    assert item.grades == {"pass": 1, "fail": 1, "ungraded": 0}
    # Neither readable run graded: the third run is not a third ungraded one.
    assert run_numbers(_run_row("k", 3, 3, 2, 0, 0))["grades"] == NO_GRADE | {"ungraded": 2}


def test_runs_is_exact_and_runs_sampled_is_set_past_fifty_runs_of_a_key(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Fails when `runs` is cut to the examined runs, when `runs_sampled` is set at the
    bound, or when the statement counts a key's runs after the cut."""
    rows = [_run_row("k1", 51, 50, 50, 20, 10), _run_row("k2", 50, 50, 50, 50, 0)]
    ch = _ch([_row("conflict", 1), _row("conflict", 2)], runs=rows).install(monkeypatch)
    first, second = _run().items
    assert (first.runs, first.runs_examined, first.runs_sampled) == (51, 50, True)
    assert (second.runs, second.runs_examined, second.runs_sampled) == (50, 50, False)
    sent = ch.statements(RUNS)[0]
    assert sent.params["examined"] == RUNS_EXAMINED == 50
    sql = " ".join(sent.sql.split())
    counted = sql.index("count() OVER (PARTITION BY item_key) AS runs")
    assert counted < sql.index("LIMIT {examined:UInt32} BY item_key")


def test_a_key_with_no_run_answers_zeros_when_receipts_are_recorded(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Fails when a key the read answered no row for keeps null run numbers."""
    ranked = [_row("conflict", 1, served=4), _row("conflict", 2)]
    _ch(ranked, runs=[_run_row("k2", 1, 1, 1, 1, 0)]).install(monkeypatch)
    out = _run()
    assert out.runs_evidence == "recorded"
    assert _run_fields(out.items[0]) == (0, 0, 0, NO_GRADE, False)
    assert _run_fields(out.items[1]) == (1, 1, 1, NO_GRADE | {"pass": 1}, False)


def test_the_run_read_names_only_the_listed_keys_and_is_skipped_with_no_item(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Fails when the read names a key of a kind that was not listed, names a key twice,
    runs twice, or runs for a call that lists no memory row."""
    ranked = [
        _row("conflict", 1, total=2),
        # A user's copy of the same key.
        _row("conflict", 2, memory_key="k1", user_id="u1"),
        _row("proposal", 3),
    ]
    ch = _ch(ranked, runs=[_run_row("k1", 2, 2, 2, 1, 1)]).install(monkeypatch)
    out = _run(kinds=["conflict"])
    assert [s.params["keys"] for s in ch.statements(RUNS)] == [["k1"]]
    # The copies of a key share its numbers.
    assert [_run_fields(i) for i in out.items] == [
        (2, 2, 2, {"pass": 1, "fail": 1, "ungraded": 0}, False)
    ] * 2
    ch = _ch(ranked).install(monkeypatch)
    out = _run(kinds=[])
    assert (ch.statements(RUNS), out.items, out.runs_evidence) == ([], [], "recorded")


def test_the_run_read_runs_under_its_own_time_bound(monkeypatch: pytest.MonkeyPatch) -> None:
    """Fails when the run read is left to the read deadline, which is longer than the
    call's budget, or when its bound stays on the statements after it."""
    seen: list[float] = []

    def runs(sql: str, params: dict[str, Any]) -> list[dict[str, Any]]:
        seen.append(statement_timeout_var.get())
        return [_run_row("k1", 1, 1, 1, 1, 0)]

    _ch([_row("conflict", 1)], runs=runs).install(monkeypatch)

    async def call() -> tuple[NamespaceWorklistOutput, float]:
        out = await namespace_worklist.handle_namespace_worklist(
            NamespaceWorklistInput(org="o", namespace="n")
        )
        return out, statement_timeout_var.get()

    out, after = asyncio.run(call())
    assert seen == [receipt_reads.RUNS_MAX_SECONDS]
    # Inside the call's budget, so a slow read is `unavailable` before the call is late.
    assert 0 < receipt_reads.RUNS_MAX_SECONDS * 1000 < OP_BUDGETS_P99_MS["namespace.worklist"]
    assert (out.runs_evidence, out.items[0].runs, after) == ("recorded", 1, 0.0)


def test_stewards_are_null_when_the_stewardship_read_is_unavailable_and_empty_when_nobody_is_named(
    monkeypatch: pytest.MonkeyPatch, disputed: _DisputeRead
) -> None:
    """Fails when an unread steward reads as nobody, when a target with no assignment
    reads as unread, or when an entry stewardship does not address is null."""
    # An admin lists every kind of the table.
    _as(monkeypatch, "admin")
    disputed.disputes = [_dispute("refund")]
    # One open report on the document `doc/0`.
    monkeypatch.setitem(worklist_app.LISTERS, "report", _Lister("report", total=1))
    # A shared row, and a user's row.
    _ch([_row("conflict", 1), _row("conflict", 2, user_id="u1")]).install(monkeypatch)
    out = _run()
    # The read answered and names nobody.
    assert [_stewards(i) for i in out.items] == [("", "", ""), ("", "", "")]
    assert {e.kind: _stewards(e) for e in out.entries} == {
        "definition_dispute": ("", "", ""),
        "report": ("", "", ""),
    }
    assert (out.fallback_steward, out.fallback_problem) == ("", "")

    for failure in (OverloadedError("retry"), stewardship_app.Attention(too_large=True)):

        async def attention(
            org: str, namespace: str, now: datetime, failure: Any = failure
        ) -> stewardship_app.Attention:
            if isinstance(failure, Exception):
                raise failure
            return cast(stewardship_app.Attention, failure)

        monkeypatch.setattr(stewardship_app, "attention", attention)
        out = _run()
        assert [(n.kind, n.cause) for n in out.not_listed] == [("review", "unavailable")]
        # Stewardship never addresses a user's row: nothing about it was unread.
        assert [_stewards(i) for i in out.items] == [(None, None, None), ("", "", "")]
        assert {e.kind: _stewards(e) for e in out.entries} == {
            # A definition is no target of stewardship: nothing about it was unread.
            "definition_dispute": ("", "", ""),
            "report": (None, None, None),
        }
        assert (out.fallback_steward, out.fallback_problem) == (None, None)


def test_a_users_row_and_an_ended_stewardship_name_no_steward(
    monkeypatch: pytest.MonkeyPatch, under_stewardship: list[StewardshipItem]
) -> None:
    """Fails when a steward is named for a user's or a session's row, for a target whose
    stewardship was ended, for a row of another agent than the assignment's, or when a
    named steward's problem and the account that acts are not the derived item's."""
    under_stewardship.extend(
        [
            _steward_item(
                "k1",
                "current",
                agent="bot",
                steward="group:docs",
                responsible="lead@example.com",
                problem="group_inactive",
            ),
            # Ended: the assignment is stored, with no state.
            _steward_item("k2", None, agent="bot", review_every_days=0),
            _steward_item("k3", "overdue", agent="another"),
            _steward_item("k4", "current", agent="bot"),
            _steward_item("k5", "current", agent="bot"),
            _steward_item("k6", "current", agent="bot", responsible="", problem="steward_revoked"),
        ]
    )
    ranked = [
        _row("conflict", 1),
        _row("conflict", 2),
        _row("conflict", 3),
        _row("conflict", 4, user_id="u1"),
        _row("conflict", 5, session_id="s1"),
        _row("conflict", 6),
        _row("conflict", 7),
    ]
    _ch(ranked).install(monkeypatch)
    assert [_stewards(i) for i in _run().items] == [
        ("group:docs", "lead@example.com", "group_inactive"),
        ("", "", ""),
        ("", "", ""),
        ("", "", ""),
        ("", "", ""),
        ("ana@example.com", "", "steward_revoked"),
        ("", "", ""),
    ]


def test_the_stewardship_derivation_is_read_once_a_call(monkeypatch: pytest.MonkeyPatch) -> None:
    """Fails when the steward fill makes a second read: the read that lists the reviews
    names the steward of every item and entry and the fallback steward."""
    # An admin lists every kind of the table.
    _as(monkeypatch, "admin")
    reads: list[str] = []
    derived = stewardship_app.Attention(
        items=(
            _steward_item("k1", "overdue", agent="bot"),
            _steward_item("doc/0", "current", target_kind="document", agent="-"),
        ),
        fallback="lead@example.com",
        fallback_problem="steward_no_grant",
    )

    async def attention(org: str, namespace: str, now: datetime) -> stewardship_app.Attention:
        reads.append(namespace)
        return derived

    monkeypatch.setattr(stewardship_app, "attention", attention)

    class _AgentNamed(_Lister):
        """A lister whose entries name an agent: a document is one target whatever
        agent an entry carries."""

        async def __call__(
            self, org: str, namespace: str, limit: int, caller: Caller
        ) -> tuple[int, bool, list[Entry]]:
            total, capped, entries = await super().__call__(org, namespace, limit, caller)
            return total, capped, [dataclasses.replace(e, agent="bot") for e in entries]

    # One open report on the document `doc/0`.
    monkeypatch.setitem(worklist_app.LISTERS, "report", _AgentNamed("report", total=1))
    _ch([_row("conflict", 1)]).install(monkeypatch)
    out = _run()
    assert reads == ["n"]
    named = ("ana@example.com", "ana@example.com", "")
    assert [_stewards(i) for i in out.items] == [named]
    assert {(e.kind, e.target_kind): _stewards(e) for e in out.entries} == {
        ("report", "document"): named,
        ("review", "memory"): named,
    }
    assert (out.fallback_steward, out.fallback_problem) == ("lead@example.com", "steward_no_grant")
    # A call that counts the reviews without listing them reads once too.
    reads.clear()
    out = _run(kinds=["conflict"])
    assert (reads, [_stewards(i) for i in out.items]) == (["n"], [named])


def test_a_report_on_a_memory_names_the_steward_of_its_key_under_any_agent(
    monkeypatch: pytest.MonkeyPatch, under_stewardship: list[StewardshipItem]
) -> None:
    """A report names a memory by its key alone. Fails when its entry names nobody for a
    key whose row has a steward under an agent, names one steward where the key's rows
    under two agents have different ones, or names anybody for a key nobody looks
    after."""
    _as(monkeypatch, "admin")
    under_stewardship.extend(
        [
            _steward_item("billing/plan", "current", agent="bot"),
            _steward_item("deploy/window", "current", agent="bot"),
            _steward_item(
                "deploy/window",
                "current",
                agent="docs",
                steward="group:ops",
                responsible="lead@example.com",
            ),
        ]
    )

    class _OnMemory(_Lister):
        """A lister whose entries name memories by key, with no agent, as a report does."""

        keys = ("billing/plan", "deploy/window", "unheld/key")

        async def __call__(
            self, org: str, namespace: str, limit: int, caller: Caller
        ) -> tuple[int, bool, list[Entry]]:
            total, capped, entries = await super().__call__(org, namespace, limit, caller)
            return (
                total,
                capped,
                [
                    dataclasses.replace(e, target_kind="memory", target_key=key)
                    for e, key in zip(entries, self.keys, strict=False)
                ],
            )

    monkeypatch.setitem(worklist_app.LISTERS, "report", _OnMemory("report", total=3))
    _ch([]).install(monkeypatch)
    out = _run()
    assert {e.target_key: _stewards(e) for e in out.entries if e.kind == "report"} == {
        "billing/plan": ("ana@example.com", "ana@example.com", ""),
        # Two rows of the key, two stewards: no one steward is the report's.
        "deploy/window": (None, None, None),
        "unheld/key": ("", "", ""),
    }


def test_the_graded_sentence_names_the_examined_bound() -> None:
    """Fails when `GRADED_COVERS` and `RUNS_EXAMINED` disagree."""
    assert re.findall(r"[0-9]+", GRADED_COVERS) == [str(RUNS_EXAMINED)]
    assert GRADED_COVERS == (
        "A grade is its run's: a failed run that was served this key does not show the key "
        "caused the failure. Grades are read for the newest 50 runs of a key, and only for "
        "runs stored in this namespace."
    )


# ---------------------------------------------------------------- changed evidence


def _changed(out: NamespaceWorklistOutput) -> Any:
    return next(k for k in out.kinds if k.kind == EVIDENCE_CHANGED)


def _evidence_ids(statement: Any) -> list[str]:
    """Every id the ranking statement bound for the changed-evidence kind, in order."""
    names = sorted(
        (name for name in statement.params if name.startswith("evidence_ids_")),
        key=lambda name: int(name.rsplit("_", 1)[1]),
    )
    return [i for name in names for i in statement.params[name]]


def test_the_kind_calls_the_curators_citing_function_and_defines_no_rule(
    monkeypatch: pytest.MonkeyPatch, citing: _CitingRead
) -> None:
    """Fails when the kind's ids come from anything but `stale_citing`, or when a
    worklist module names a document hash column or compares one."""
    # The function the worklist imports is the curator's, asked at the curator's cap.
    assert STALE_CITING is curator_citing.stale_citing
    citing.finds(3)
    citing.finds(1, curator_codes.SOURCE_GONE)
    ch = _ch([_row(EVIDENCE_CHANGED, 3, total=2), _row(EVIDENCE_CHANGED, 1, total=2)])
    ch.install(monkeypatch)
    out = _run()
    assert citing.asked == [("o", "n", curator_store.SCAN_CAP)]
    # The statement lists the ids the rule named and no other row under the kind.
    (ranking,) = ch.statements(RANKING)
    assert _evidence_ids(ranking) == [_id(3), _id(1)]
    assert "memory_id IN {evidence_ids_0:Array(UUID)}" in ranking.sql
    assert (_changed(out).total, _changed(out).capped) == (2, False)
    # No module of the worklist restates the rule: none names a hash, a document's head
    # or the function that compares the two.
    for module in (worklist_rules, worklist_app, worklist_store):
        source = inspect.getsource(module)
        for word in ("sha256", "citation_state", "head_states", "loom.documents"):
            assert word not in source, (module.__name__, word)


def test_a_failed_citing_read_makes_the_kind_unavailable_and_the_other_row_kinds_answer(
    monkeypatch: pytest.MonkeyPatch, citing: _CitingRead, caplog: pytest.LogCaptureFixture
) -> None:
    """Fails when the call fails, when the kind has a row in `kinds`, or when a conflict
    seeded beside it is not listed."""
    citing.error = BackendUnavailableError("the document store is away")
    ch = _ch([_row("conflict", 1, total=4)]).install(monkeypatch)
    with caplog.at_level(logging.WARNING, logger=worklist_app.log.name), degradations.scoped():
        out = _run(kinds=["conflict", EVIDENCE_CHANGED])
        noted = degradations.current()
    assert all(k.kind != EVIDENCE_CHANGED for k in out.kinds)
    assert [n.model_dump() for n in out.not_listed if n.kind == EVIDENCE_CHANGED] == [
        {
            "kind": EVIDENCE_CHANGED,
            "cause": "unavailable",
            "listing_role": "viewer",
            "code": "BACKEND_UNAVAILABLE",
        }
    ]
    assert [(i.kind, i.memory_id) for i in out.items] == [("conflict", _id(1))]
    by_kind = {k.kind: k.total for k in out.kinds}
    assert (by_kind["conflict"], by_kind["stale_verification"], by_kind["proposal"]) == (4, 0, 0)
    # The statement ran without the kind.
    (ranking,) = ch.statements(RANKING)
    assert _evidence_ids(ranking) == [] and EVIDENCE_CHANGED not in ranking.sql
    assert f"namespace.worklist: kind_unavailable ({EVIDENCE_CHANGED})" in noted
    # The log line holds the error's class and not its text.
    assert [r.getMessage() for r in caplog.records] == [
        f"worklist kind {EVIDENCE_CHANGED} could not be read: BackendUnavailableError"
    ]


def test_a_failed_ranking_statement_still_fails_the_call_after_the_citing_read(
    monkeypatch: pytest.MonkeyPatch, citing: _CitingRead
) -> None:
    """Fails when the guard on the citing read also answers a failed ranking statement."""
    citing.finds(1)

    def boom(sql: str, params: dict[str, Any]) -> list[dict[str, Any]]:
        raise RuntimeError("statement failed")

    RecordingCH().on(RANKING, boom).install(monkeypatch)
    with pytest.raises(RuntimeError, match="statement failed"):
        _run()
    assert len(citing.asked) == 1


def test_a_cut_citing_scan_marks_the_kind_capped(
    monkeypatch: pytest.MonkeyPatch, citing: _CitingRead
) -> None:
    """Fails when a scan that stopped at its cap answers a total that reads as whole, or
    when another row kind is marked capped with it."""
    citing.finds(1)
    citing.cut = True
    _ch([_row(EVIDENCE_CHANGED, 1), _row("conflict", 2)]).install(monkeypatch)
    out = _run()
    assert {k.kind: k.capped for k in out.kinds if k.kind in ROWS} == {
        "conflict": False,
        EVIDENCE_CHANGED: True,
        "stale_verification": False,
        "proposal": False,
    }
    assert _changed(out).total == 1
    # A whole scan is not capped.
    citing.cut = False
    assert _changed(_run()).capped is False


def test_the_evidence_ids_are_bound_in_parameters_that_each_fit_one_field() -> None:
    """Fails when any bound list is longer than one form field carries, or an id is
    bound twice or not at all."""
    ids = [str(uuid.UUID(int=n)) for n in range(1, curator_store.SCAN_CAP + 1)]
    ch = RecordingCH().on(RANKING, [])
    asyncio.run(worklist_store.ranked("o", "n", date(2026, 1, 1), 10, scope=WHOLE_NAMESPACE, ch=ch))
    asyncio.run(
        worklist_store.ranked(
            "o", "n", date(2026, 1, 1), 10, scope=WHOLE_NAMESPACE, evidence_ids=ids, ch=ch
        )
    )
    without, bound = ch.statements(RANKING)
    assert _evidence_ids(without) == [] and "evidence_ids" not in without.sql
    names = [name for name in bound.params if name.startswith("evidence_ids_")]
    # The cap's ids do not fit one field: they travel in more than one list.
    assert len(names) > 1
    for name in names:
        assert len(format_bind_value(bound.params[name]).encode()) <= ch_params.FIELD_BYTES
        # Each list is a bound array of ids, named where a row is tagged with the kind
        # and where the rows are filtered.
        assert bound.sql.count(f"memory_id IN {{{name}:Array(UUID)}}") == 2
    assert _evidence_ids(bound) == ids
    # No id is formatted into the statement.
    assert ids[0] not in bound.sql and ids[-1] not in bound.sql


def test_an_item_carries_its_citing_code_as_state_and_other_kinds_carry_none(
    monkeypatch: pytest.MonkeyPatch, citing: _CitingRead
) -> None:
    """Fails when a row that is conflicted and cites a changed document is not an item
    under each kind, or when the state is on an item of another kind."""
    citing.finds(1)
    citing.finds(2, curator_codes.SOURCE_GONE)
    ranked = [
        _row("conflict", 1, total=1, served=3),
        _row(EVIDENCE_CHANGED, 1, total=2, served=3),
        _row(EVIDENCE_CHANGED, 2, total=2),
        _row("proposal", 4, total=1),
    ]
    _ch(ranked).install(monkeypatch)
    out = _run()
    assert [(i.kind, i.memory_id, i.state) for i in out.items] == [
        ("conflict", _id(1), ""),
        (EVIDENCE_CHANGED, _id(1), "source_changed"),
        (EVIDENCE_CHANGED, _id(2), "source_gone"),
        ("proposal", _id(4), ""),
    ]
    # The item is a memory row's, with every field one carries, and names no document.
    changed = out.items[1].model_dump()
    conflict = out.items[0].model_dump()
    assert set(changed) == set(conflict)
    assert {k: v for k, v in changed.items() if k not in ("kind", "state")} == {
        k: v for k, v in conflict.items() if k not in ("kind", "state")
    }
    assert "kb://" not in out.model_dump_json()
    kind = _changed(out)
    assert (kind.total, kind.settle_op, kind.settle_role, kind.listing_role) == (
        2,
        "memory.update_by_id",
        "writer",
        "viewer",
    )
    assert kind.reason == (
        "The fact cites a document whose title or text has changed since it was cited, or "
        "that was deleted. Read the document and save the fact's text, changed or not: the "
        "save stands behind the text as it is now."
    )


def test_no_citing_fact_leaves_the_kind_out_of_the_statement_with_a_total_of_zero(
    monkeypatch: pytest.MonkeyPatch, citing: _CitingRead
) -> None:
    """Fails when a namespace with no stale citing fact binds an empty list, or when the
    kind is missing from the answer. The citing read runs whatever `kinds` names."""
    ch = _ch([_row("conflict", 1)]).install(monkeypatch)
    for asked in (None, ["conflict"], [], [EVIDENCE_CHANGED]):
        out = _run(kinds=asked)
        assert (_changed(out).total, _changed(out).capped, _changed(out).truncated) == (
            0,
            False,
            False,
        )
        assert all(i.kind != EVIDENCE_CHANGED for i in out.items)
    assert len(citing.asked) == 4
    for ranking in ch.statements(RANKING):
        assert EVIDENCE_CHANGED not in ranking.sql
        assert not [name for name in ranking.params if name.startswith("evidence_ids")]


def test_the_citing_read_runs_inside_the_read_barrier_before_the_ranking_statement(
    monkeypatch: pytest.MonkeyPatch, citing: _CitingRead
) -> None:
    """Fails when the citing read is answered from a projection behind the authority, or
    runs after the statement that needs its ids."""
    order: list[str] = []

    async def admit(org: str, namespaces: Any) -> bool:
        return False

    def ranking(sql: str, params: dict[str, Any]) -> list[dict[str, Any]]:
        order.append(f"ranking after {len(citing.asked)} citing read")
        return []

    monkeypatch.setattr(pg_validation, "admit", admit)
    ch = RecordingCH().on(RANKING, ranking).on(SERVED_SUM, [{"served": 0}])
    ch.install(monkeypatch)
    _run()
    assert citing.inside == [True]
    assert order == ["ranking after 1 citing read"]


# ---------------------------------------------------------------- the curator's drafts


def _draft_kind(out: NamespaceWorklistOutput) -> Any:
    return next(k for k in out.kinds if k.kind == "curator_draft")


def _where(sql: str) -> str:
    """A statement's filter over the queue, with its whitespace folded."""
    after = " ".join(sql.split()).split("FROM loom.learnings_queue FINAL WHERE ", 1)[1]
    return re.split(r" (?:ORDER BY|LIMIT) ", after, maxsplit=1)[0]


def _draft_statements() -> tuple[Any, Any]:
    """The count and the list as the store issues them, read sequentially."""
    ch = RecordingCH().on("count() AS n", [{"n": 0}]).on(DRAFTS, [])
    sequential: list[bool] = []

    class _Reads(RecordingCH):
        def _read(self, kind: str, sql: str, params: dict[str, Any] | None) -> Any:
            sequential.append(sequential_reads_var.get())
            return ch._read(kind, sql, params)

    reads = _Reads()
    asyncio.run(DRAFT_COUNT("o", "n", limit=1001, ch=reads))
    asyncio.run(DRAFT_ROWS("o", "n", limit=10, ch=reads))
    # Both read what every landed write left: a draft just written or decided is seen.
    assert sequential == [True, True]
    count, rows = ch.calls
    return count, rows


def test_the_draft_rows_statement_selects_no_text() -> None:
    """Fails when the statement's select list names the proposed value, the rationale,
    the evidence, the supporters or the decision reason."""
    _, rows = _draft_statements()
    sql = " ".join(rows.sql.split())
    select = sql.split(" FROM loom.learnings_queue", 1)[0]
    assert select == (
        "SELECT toString(candidate_id) AS candidate_id, memory_key, agent, proposed_at"
    )
    for column in (
        "proposed_value",
        "rationale",
        "evidence",
        "supporters",
        "decision_reason",
        "source_resource_id",
    ):
        assert column not in select
    # The oldest proposed first, under the call's limit, of the one kind.
    assert sql.endswith("ORDER BY proposed_at ASC, candidate_id ASC LIMIT {lim:UInt32}")
    assert rows.params == {"org": "o", "ns": "n", "kind": CURATOR_DRAFT_KIND, "lim": 10}


def test_the_draft_list_and_the_count_share_one_predicate() -> None:
    """Fails when the two statements' `WHERE` clauses differ: the total and the list
    would disagree on a decided draft or on one an erasure blanked."""
    count, rows = _draft_statements()
    assert _where(count.sql) == _where(rows.sql)
    assert _where(rows.sql) == (
        "org = {org:String} AND namespace = {ns:String} AND source_kind = {kind:String} "
        "AND status = 'pending' AND proposed_value != ''"
    )
    assert count.params == {"org": "o", "ns": "n", "kind": CURATOR_DRAFT_KIND, "lim": 1001}


def test_the_draft_count_past_its_cap_marks_the_kind_capped(
    monkeypatch: pytest.MonkeyPatch, drafts: _DraftReads
) -> None:
    """Fails when 1,001 counted drafts answer a total that reads as whole."""
    _as(monkeypatch, "admin")
    assert worklist_app.DRAFT_COUNT_CAP == 1000
    drafts.rows = [_draft(n) for n in range(1001)]
    _ch([]).install(monkeypatch)
    out = _run(limit=5)
    kind = _draft_kind(out)
    assert (kind.total, kind.capped, kind.truncated) == (1000, True, True)
    # The count stops one past the cap, and the list reads the call's limit.
    assert (drafts.counts, drafts.lists) == ([1001], [5])
    # At the cap the total is exact.
    drafts.rows = drafts.rows[:1000]
    kind = _draft_kind(_run(kinds=[]))
    assert (kind.total, kind.capped) == (1000, False)
    # Counted only: no row is read.
    assert drafts.lists == [5]


def test_a_curator_draft_entry_names_the_candidate_and_key_and_no_text(
    monkeypatch: pytest.MonkeyPatch, drafts: _DraftReads
) -> None:
    """Fails when an entry carries a word of the draft, its question, its rationale or
    its evidence, or does not name what the review takes."""
    _as(monkeypatch, "admin")
    drafts.rows = [_draft(1), _draft(2, agent="")]
    _ch([]).install(monkeypatch)
    out = _run()
    unnamed = {"steward": "", "responsible": "", "steward_problem": ""}
    assert [e.model_dump() for e in out.entries] == [
        {
            "kind": "curator_draft",
            "target_kind": "memory",
            "target_key": "curator/gap/question-1",
            "agent": "curator",
            "ref": _id(1),
            "revision": None,
            "state": "pending",
            "label": "curator/gap/question-1",
            "waiting_since": AT + timedelta(seconds=1),
            **unnamed,
        },
        {
            "kind": "curator_draft",
            "target_kind": "memory",
            "target_key": "curator/gap/question-2",
            # A candidate stored with no agent names none.
            "agent": "-",
            "ref": _id(2),
            "revision": None,
            "state": "pending",
            "label": "curator/gap/question-2",
            "waiting_since": AT + timedelta(seconds=2),
            **unnamed,
        },
    ]
    served = out.model_dump_json()
    for word in ("Drafted answer text", "Drafted rationale", "Drafted evidence", "gap-of-question"):
        assert word not in served
    kind = _draft_kind(out)
    assert (kind.total, kind.capped, kind.listing_role) == (2, False, "admin")
    assert (kind.settle_op, kind.settle_role) == ("learnings.review", "admin")
    assert kind.reason == (
        "The curator drafted an answer to a repeated question or to a missing-knowledge "
        "report from a shared document. It is a candidate, not a fact, and no reader is "
        "served it until an admin accepts or rejects it."
    )


def test_a_caller_below_admin_never_reaches_the_draft_lister(
    monkeypatch: pytest.MonkeyPatch, drafts: _DraftReads
) -> None:
    """Fails when either draft statement runs for a writer or a viewer, or when one of
    them learns a candidate, a key or a count."""
    drafts.rows = [_draft(1)]
    _ch([]).install(monkeypatch)
    for role in ("writer", "viewer"):
        _as(monkeypatch, role)
        for asked in (None, ["curator_draft"], []):
            out = _run(kinds=asked)
            assert all(k.kind != "curator_draft" for k in out.kinds)
            assert [n.model_dump() for n in out.not_listed if n.kind == "curator_draft"] == [
                {"kind": "curator_draft", "cause": "role", "listing_role": "admin", "code": ""}
            ]
            assert all(e.kind != "curator_draft" for e in out.entries)
            assert "curator/gap" not in out.model_dump_json()
    assert (drafts.counts, drafts.lists) == ([], [])
    # An admin is listed the draft.
    _as(monkeypatch, "admin")
    assert [e.ref for e in _run().entries if e.kind == "curator_draft"] == [_id(1)]
    assert (drafts.counts, drafts.lists) == ([1001], [10])


def _correction_kind(out: NamespaceWorklistOutput) -> Any:
    return next(k for k in out.kinds if k.kind == "correction")


def _corrections(out: NamespaceWorklistOutput) -> list[Any]:
    return [e for e in out.entries if e.kind == "correction"]


def test_an_admin_binds_no_opener_and_a_writer_binds_its_own(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Fails when an admin's statement holds the opener predicate or a writer's lacks
    it, or when either reads outside the addressed namespace."""
    monkeypatch.setattr(corrections_store, "waiting_corrections", WAITING_CORRECTIONS)
    ch = _ch([]).on(CORRECTIONS, []).install(monkeypatch)
    _as(monkeypatch, "admin")
    _run()
    _as(monkeypatch, "writer")
    _run(kinds=[])
    admin, writer = ch.statements(CORRECTIONS)
    assert "opened_by" not in admin.sql
    assert "actor" not in admin.params
    assert " AND opened_by = {actor:String} AND " in writer.sql
    assert writer.params["actor"] == "human:ann"
    for statement in (admin, writer):
        assert "WHERE org = {org:String} AND namespace = {ns:String} AND " in statement.sql
        assert (statement.params["org"], statement.params["ns"]) == ("o", "n")
        # The plan states that wait are the correction record's own.
        assert statement.params["waiting"] == ["awaiting_review", "partly_applied"]
        assert "ORDER BY updated_at ASC, correction_id ASC LIMIT {n:UInt32}" in statement.sql
        assert "select_sequential_consistency = 1" in statement.sql
        # No JSON column is read.
        for column in ("inputs", "limits", "stages", "plan,", "outcomes", "reason"):
            assert column not in statement.sql
    # The call's limit, and one row for a call that only counts.
    assert (admin.params["n"], writer.params["n"]) == (10, 1)


def test_a_writer_with_no_principal_lists_no_correction_and_sends_no_statement(
    monkeypatch: pytest.MonkeyPatch, corrections: _CorrectionReads
) -> None:
    corrections.rows.append(_correction(1, interrupted=True))
    _ch([]).install(monkeypatch)
    monkeypatch.setattr(knowledge_worklist, "acting_actor", lambda: "")
    _as(monkeypatch, "writer", subject="")
    out = _run()
    kind = _correction_kind(out)
    assert (kind.total, kind.truncated, kind.capped) == (0, False, False)
    assert _corrections(out) == []
    assert all(n.kind != "correction" for n in out.not_listed)
    assert corrections.asked == []
    # With a principal the read is made, for that opener alone.
    monkeypatch.setattr(knowledge_worklist, "acting_actor", lambda: "process:bot")
    _as(monkeypatch, "writer", subject="bot")
    out = _run()
    assert (_correction_kind(out).total, len(_corrections(out))) == (1, 1)
    assert corrections.asked == [("process:bot", 10)]
    # An admin's read names no opener, with or without a principal.
    monkeypatch.setattr(knowledge_worklist, "acting_actor", lambda: "")
    _as(monkeypatch, "admin", subject="")
    assert _correction_kind(_run()).total == 1
    assert corrections.asked[-1] == (None, 10)


def test_a_writer_spelled_as_a_pipeline_actor_lists_no_correction(
    monkeypatch: pytest.MonkeyPatch, corrections: _CorrectionReads
) -> None:
    """Fails when a service account named as a pipeline is listed the corrections that
    pipeline opened, or their count."""
    corrections.rows.append(_correction(1))
    _ch([]).install(monkeypatch)
    monkeypatch.setattr(knowledge_worklist, "acting_actor", lambda: "process:curator")
    _as(monkeypatch, "writer", subject="curator")
    out = _run()
    kind = _correction_kind(out)
    assert (kind.total, kind.truncated, kind.capped) == (0, False, False)
    assert _corrections(out) == []
    assert corrections.asked == []


def test_a_partly_applied_plan_is_labelled_with_its_counts(
    monkeypatch: pytest.MonkeyPatch, corrections: _CorrectionReads
) -> None:
    """Fails when the label is not "2 of 5 plan items applied" or another state carries
    a label, or when an entry holds more than the id, the state and the two counts."""
    corrections.rows.extend(
        [
            _correction(1, plan_state="partly_applied", plan_items=5, applied_items=2),
            _correction(2, plan_state="awaiting_review", plan_items=5),
            _correction(3, interrupted=True),
        ]
    )
    _ch([]).install(monkeypatch)
    _as(monkeypatch, "admin")
    out = _run()
    assert [(e.state, e.label) for e in _corrections(out)] == [
        ("partly_applied", "2 of 5 plan items applied"),
        ("awaiting_review", ""),
        ("interrupted", ""),
    ]
    kind = _correction_kind(out)
    assert (kind.total, kind.truncated, kind.capped) == (3, False, False)
    assert (kind.settle_op, kind.settle_role, kind.listing_role) == (
        "knowledge.corrections.apply",
        "admin",
        "writer",
    )
    assert _corrections(out)[0].model_dump() == {
        "kind": "correction",
        "target_kind": "correction",
        "target_key": "cor-00000000000000000001-01",
        "agent": "-",
        "ref": "cor-00000000000000000001-01",
        "revision": None,
        "state": "partly_applied",
        "label": "2 of 5 plan items applied",
        "waiting_since": AT + timedelta(seconds=1),
        "steward": "",
        "responsible": "",
        "steward_problem": "",
    }
    # A call that does not name the kind counts it with one row read and lists nothing.
    out = _run(kinds=["report"])
    assert (_correction_kind(out).total, _corrections(out)) == (3, [])
    assert corrections.asked == [(None, 10), (None, 1)]
    # More wait than the limit: the oldest are listed and the kind says it is cut.
    out = _run(limit=2)
    assert [e.state for e in _corrections(out)] == ["partly_applied", "awaiting_review"]
    assert (_correction_kind(out).total, _correction_kind(out).truncated) == (3, True)


def test_an_interrupted_correction_reads_interrupted_whatever_its_plan_state(
    monkeypatch: pytest.MonkeyPatch, corrections: _CorrectionReads
) -> None:
    corrections.rows.extend(
        _correction(n, interrupted=True, plan_state=state, plan_items=4, applied_items=1)
        for n, state in enumerate(("", "awaiting_review", "partly_applied"))
    )
    _ch([]).install(monkeypatch)
    _as(monkeypatch, "admin")
    assert [(e.state, e.label) for e in _corrections(_run())] == [("interrupted", "")] * 3


def test_the_waiting_statement_uses_the_lists_interrupted_expression(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Fails when the two statements spell the expression apart: each selects and
    filters by the one constant, and reads the state and the idle limit nowhere else."""
    ch = RecordingCH().on(CORRECTIONS, []).install(monkeypatch)
    asyncio.run(corrections_store.list_corrections("o", "n", limit=5, interrupted=True))
    asyncio.run(WAITING_CORRECTIONS("o", "n", opened_by=None, limit=5))
    expression = corrections_store.INTERRUPTED
    listed, waiting = (s.sql for s in ch.statements(CORRECTIONS))
    for sql in (listed, waiting):
        assert f"{expression} AS interrupted" in sql
        assert sql.count(expression) == 2
        rest = sql.replace(expression, "")
        assert "'open'" not in rest
        assert "now64" not in rest
    assert f"({expression} OR plan_state IN {{waiting:Array(String)}})" in waiting
    assert "count() OVER () AS total" in waiting


def test_a_viewer_never_reaches_the_correction_lister(
    monkeypatch: pytest.MonkeyPatch, corrections: _CorrectionReads
) -> None:
    corrections.rows.append(_correction(1, interrupted=True))
    _ch([]).install(monkeypatch)
    _as(monkeypatch, "viewer")
    for asked in (None, ["correction"], []):
        out = _run(kinds=asked)
        assert all(k.kind != "correction" for k in out.kinds)
        assert _corrections(out) == []
        assert {"kind": "correction", "cause": "role", "listing_role": "writer", "code": ""} in [
            n.model_dump() for n in out.not_listed
        ]
    assert corrections.asked == []


def test_a_correction_read_that_raises_makes_the_kind_unavailable_and_the_rest_answer(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async def fails(org: str, namespace: str, **kw: Any) -> list[dict[str, Any]]:
        raise BackendUnavailableError("the store is away")

    monkeypatch.setattr(corrections_store, "waiting_corrections", fails)
    _ch([_row("conflict", 1)]).install(monkeypatch)
    _as(monkeypatch, "admin")
    out = _run()
    assert [n.model_dump() for n in out.not_listed] == [
        {
            "kind": "correction",
            "cause": "unavailable",
            "listing_role": "writer",
            "code": "BACKEND_UNAVAILABLE",
        }
    ]
    assert [k.kind for k in out.kinds] == [k.kind for k in KINDS if k.kind != "correction"]
    assert [i.kind for i in out.items] == ["conflict"]


def test_user_contradicted_kind_lists_two_author_keys(
    monkeypatch: pytest.MonkeyPatch, contradicted: list[dict[str, Any]]
) -> None:
    """Fails when a key one person contradicted is listed, when a key revised or deleted
    since is listed, or when the entry holds anything but the key, its writer and its id."""
    contradicted.extend(
        [
            _contradiction("human:ann", "deploy/target"),
            _contradiction("human:bo", "deploy/target"),
            _contradiction("human:ann", "build/tool"),
            # Two people, but the row was revised since: it holds another text.
            _contradiction("human:ann", "lint/rule", "b" * 64),
            _contradiction("human:bo", "lint/rule", "b" * 64),
            _contradiction("human:ann", "gone/key"),
            _contradiction("human:bo", "gone/key"),
        ]
    )
    asked: list[list[tuple[str, str]]] = []

    async def live(org: str, namespace: str, said: list[tuple[str, str]]) -> list[dict[str, Any]]:
        asked.append(sorted(said))
        rows = await _served_heads(org, namespace, said)
        return [r for r in rows if r["memory_key"] != "gone/key"]

    monkeypatch.setattr(user_corrections_worklist.reads, "served_heads_holding", live)
    total, capped, entries = asyncio.run(
        user_corrections_worklist.contradicted_by_users("o", "n", 5, Caller("viewer", "ann"))
    )
    assert (total, capped) == (1, False)
    assert asked == [[("deploy/target", "a" * 64), ("gone/key", "a" * 64), ("lint/rule", "b" * 64)]]
    assert [dataclasses.asdict(e) for e in entries] == [
        {
            "kind": "user_contradicted",
            "target_kind": "memory",
            "target_key": "deploy/target",
            "agent": "bot",
            "ref": _id(9),
            "revision": None,
            "state": "open",
            "label": "deploy/target",
            "waiting_since": AT,
            "steward": "",
            "responsible": "",
            "steward_problem": "",
            **NOT_UPSTREAM,
            "open_drafts": None,
        }
    ]
    contradicted.clear()
    asked.clear()
    assert asyncio.run(
        user_corrections_worklist.contradicted_by_users("o", "n", 5, Caller("viewer", "ann"))
    ) == (0, False, [])
    assert asked == [], "no key read when no memory was contradicted by two people"
