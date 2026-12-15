"""namespace.worklist over real rows: the conflicted rows, the rows whose verification
went stale and the proposed rows, by kind, ordered by the served reads of each row's key,
with each kind's whole count, and `kinds` choosing which kinds are listed. The items
under stewardship whose review needs a person are entries of the `review` kind, in the
order `stewardship.list` keeps; the names whose definitions disagree are entries of the
`definition_dispute` kind, and the skill drafts that wait for an admin are entries of
the `skill_draft` kind, listed to a writer; the open problem reports are entries of
the `report` kind, listed to an admin, the oldest filed first. The served facts whose
cited document holds other text or is gone are items of the `evidence_changed` kind,
each with which of the two as its `state`; the curator's drafted answers that wait for
review are entries of the `curator_draft` kind, listed to an admin, the oldest proposed
first and without their text; the corrections that stopped or whose change plan waits
are entries of the `correction` kind, listed to an admin whole and to a writer by
opener, the oldest change first; the regression suites whose draft cases wait are
entries of the `suite_draft` kind, one a suite, listed to an admin, the suite whose
oldest pending draft was filed first leading.

Rows that need no embedding are inserted directly; a read whose rule is under test is a
real `memory.search`. Served rows are background inserts, so a test that reads one
polls for it.

Skips without LOOM_BASE_URL (tests/integration/conftest.py).
"""

from __future__ import annotations

import asyncio
import json
import threading
import time
import uuid
from collections.abc import Awaitable, Callable
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, date, datetime, timedelta
from typing import Any

import httpx
import pytest

from server.knowledge.domain import citation_pointer
from server.knowledge.domain import suites as suite_rules
from server.knowledge.domain.reports import FINAL_STATES, OPEN_STATES
from server.memory.app.worklist import DRAFT_COUNT_CAP
from server.memory.domain import trust
from server.memory.domain.definitions import CURATOR_DRAFT_KIND
from server.memory.domain.stewardship import MAX_ITEMS
from server.memory.domain.worklist import (
    EVIDENCE_CHANGED,
    GRADED_COVERS,
    RUNS_EXAMINED,
    STALE_SECTION,
    UPSTREAM_CHANGED,
)
from server.memory.store.curator import SCAN_CAP
from server.memory.store.rows import version_time
from server.memory.store.sql import attested_sql
from server.settings import settings
from server.settings.catalog import OP_BUDGETS_P99_MS
from tests.integration._eventually import overrides_adopted_sync, wait_until
from tests.integration._resources import unique_org
from tests.integration._skills import folder
from tests.integration.test_stewardship import AGENT, _at_the_ceiling, _Team, _wording

NS = "worklist"
REVIEW = "review"
ANA = "ana@example.com"
BASE_AT = datetime(2026, 1, 1, tzinfo=UTC)
STALE = "stale_verification"
DISPUTE = "definition_dispute"
CONTRADICTED = "user_contradicted"
DRAFT = "skill_draft"
SUITE = "suite_draft"
DOC_DRAFT = "document_draft"
REPORT = "report"
CHANGED = EVIDENCE_CHANGED
UPSTREAM = UPSTREAM_CHANGED
SECTION = STALE_SECTION
ANSWER = "curator_draft"
CORRECTION = "correction"
QUESTION = "question"
# The plan states the correction list's Awaiting review filter names.
WAITING_PLANS = ["awaiting_review", "partly_applied"]
# What a drafted answer written directly holds that no worklist answer may carry.
ANSWER_WORDS = (
    "Returns are accepted within 30 days of delivery.",
    "A model wrote this answer from the cited document.",
    "handbook/returns",
    "gap-returns",
)
# A shared document that facts cite, its text, and other text for it.
CITED_DOC = "kb://refunds.md"
CITED_TEXT = "The refund window for annual plans is thirty days from the day of purchase."
OTHER_TEXT = "Annual plans are refunded within fourteen days of the day of purchase."
# What a report written directly holds that no worklist answer may carry.
REPORT_WORDS = ("The stored text is wrong.", "reporter@example.test")
# A draft case a writer files for a suite: no worklist answer may carry a word of it.
SUITE_DRAFT = {
    "kind": "expect",
    "prompt": "Can a customer ask for a refund after forty days?",
    "expectation": "No: the window is thirty days from delivery.",
}
# The steward fields of an entry stewardship names nobody for.
NO_STEWARD = {"steward": "", "responsible": "", "steward_problem": ""}
# The team each of two definitions of one name says it applies to.
SALES, SUPPORT = {"applies_to": {"team": "sales"}}, {"applies_to": {"team": "support"}}
# Two content hashes, as the columns hold one: 64 hex digits.
SHA_A, SHA_B = "a" * 64, "b" * 64
# The pointer a drafted answer holds to the passage it was written from.
ANSWER_POINTER = {
    "kind": "document",
    "key": ANSWER_WORDS[2],
    "version": 3,
    "sha256": SHA_A,
    "recheck": [f"0:24:{SHA_B}"],
    "run_id": "cur-0000000001",
    "redraft_of": "",
}


class _Tenant:
    """One fresh org with the namespace `ns`, an admin token and both clients."""

    def __init__(self, http: httpx.Client, ch: Any, mint: Callable[..., str], ns: str = NS) -> None:
        self.http, self.ch, self._mint, self.ns = http, ch, mint, ns
        self.org = unique_org("worklist")
        self.token = self.mint()
        self._written = 0

    def mint(self, **claims: Any) -> str:
        """An admin token on the namespace; `claims` narrow it."""
        return self._mint(org=self.org, namespaces=[self.ns], roles=["admin"], **claims)

    def call(self, op: str, body: dict[str, Any] | None = None, token: str = "") -> Any:
        r = self.post(op, body, token)
        assert r.status_code == 200, f"{op}: {r.status_code} {r.text[:400]}"
        return r.json()

    def post(self, op: str, body: dict[str, Any] | None = None, token: str = "") -> httpx.Response:
        return self.http.post(
            f"/v1/{op}",
            json={"org": self.org, "namespace": self.ns, **(body or {})},
            headers={"Authorization": f"Bearer {token or self.token}"},
        )

    def worklist(self, **body: Any) -> dict[str, Any]:
        return self.call("namespace.worklist", body)

    def token_for(self, role: str, subject: str) -> str:
        """A service account's token with `role` on the namespace."""
        return self._mint(org=self.org, namespaces=[self.ns], roles=[role], subject=subject)

    def definitions(self, count: int) -> None:
        """`count` namespace-wide definitions written directly in one insert, sharing
        names two by two with different bodies: each pair is a disputed name."""
        at = datetime.now(UTC).replace(tzinfo=None, microsecond=0)
        version = time.time_ns()
        self.ch.insert(
            "loom.memory",
            [
                [
                    self.org,
                    self.ns,
                    "-",
                    "-",
                    "-",
                    f"definition/metric-{n:04d}",
                    "definition",
                    json.dumps({"term": f"Metric {n // 2:04d}", "body": f"As source {n} counts."}),
                    version + n,
                    at,
                    at,
                    str(uuid.uuid4()),
                    "active",
                ]
                for n in range(count)
            ],
            column_names=[
                "org",
                "namespace",
                "agent",
                "user_id",
                "session_id",
                "memory_key",
                "memory_type",
                "value",
                "version",
                "created_at",
                "updated_at",
                "memory_id",
                "status",
            ],
        )

    def skill_acts(self, name: str, revisions: int, *, at: datetime) -> None:
        """One skill's `revisions` saves written directly, each a second after the one
        before from `at`: its latest revision is an open draft."""
        self._skill_rows([(name, at)], revisions)

    def skills(self, count: int, revisions: int) -> None:
        """`count` skills of `revisions` saves each, written directly in one insert."""
        self._skill_rows([(f"skill-{n:03d}", BASE_AT) for n in range(count)], revisions)

    def suites(self, count: int, revisions: int, drafts: int) -> None:
        """`count` regression suites of `revisions` revisions each, and `drafts` pending
        drafts of each suite whose ids no revision holds, written directly in one insert
        a table. The drafts of one suite are filed a second after those of the suite
        before."""
        written = BASE_AT
        self.ch.insert(
            "loom.knowledge_suites",
            [
                [
                    self.org,
                    self.ns,
                    f"suite-{n:03d}",
                    revision,
                    [f"area-{n:03d}/facts"],
                    [],
                    ["case-a", "case-b", "case-c"],
                    ["expect"] * 3,
                    "[]",
                    "human:maintainer",
                    written + timedelta(seconds=revision),
                ]
                for n in range(count)
                for revision in range(1, revisions + 1)
            ],
            column_names=[
                "org",
                "namespace",
                "suite",
                "revision",
                "memory_keys",
                "memory_key_prefixes",
                "case_ids",
                "case_kinds",
                "cases",
                "written_by",
                "written_at",
            ],
        )
        self.ch.insert(
            "loom.knowledge_suite_drafts",
            [
                [
                    self.org,
                    self.ns,
                    f"suite-{n:03d}",
                    case_id,
                    suite_rules.canonical_case(
                        {"case_id": case_id, **SUITE_DRAFT, "withdrawn": "", "origin": []}
                    ),
                    "process:sa:agent",
                    # Aware: the client reads a naive value as local time.
                    written + timedelta(days=1, seconds=n, milliseconds=d),
                ]
                for n in range(count)
                for d in range(drafts)
                for case_id in [f"draft-{n:04x}{d:08x}"]
            ],
            column_names=[
                "org",
                "namespace",
                "suite",
                "case_id",
                "content",
                "drafted_by",
                "drafted_at",
            ],
        )

    def _skill_rows(self, skills: list[tuple[str, datetime]], revisions: int) -> None:
        self.ch.insert(
            "loom.skills",
            [
                [
                    self.org,
                    self.ns,
                    name,
                    revision,
                    "save",
                    revision,
                    f"{revision:064x}",
                    f"What {name} is for.",
                    "process:sa:skill-author",
                    "asserted",
                    at + timedelta(seconds=revision - 1),
                ]
                for name, at in skills
                for revision in range(1, revisions + 1)
            ],
            column_names=[
                "org",
                "namespace",
                "name",
                "seq",
                "act",
                "revision",
                "content_sha256",
                "description",
                "actor",
                "source_class",
                "at",
            ],
        )

    def reports(self, count: int, **columns: Any) -> list[str]:
        """`count` waiting reports written directly in one insert, each about its own
        memory key and in the next of the three waiting states. Each is filed a second
        after the one before and last changed a second before it: the oldest filed is
        the newest changed. `columns` sets columns by name on every row; one left out
        takes its default. Returns the ids, the oldest filed first; an id says nothing
        of the order."""
        ids = [uuid.uuid4().hex for _ in range(count)]
        rows = [
            {
                "org": self.org,
                "namespace": self.ns,
                "report_id": report_id,
                "version": 1,
                "kind": "incorrect",
                "state": OPEN_STATES[n % len(OPEN_STATES)],
                "target_kind": "memory",
                "target_key": f"policy/{n:04d}",
                "problem": REPORT_WORDS[0],
                "reporter": REPORT_WORDS[1],
                "created_at": BASE_AT + timedelta(seconds=n),
                "updated_at": BASE_AT + timedelta(days=1, seconds=count - n),
                **columns,
            }
            for n, report_id in enumerate(ids)
        ]
        self.ch.insert(
            "loom.knowledge_reports",
            [list(row.values()) for row in rows],
            column_names=list(rows[0]),
        )
        return ids

    def corrections(self, count: int, **columns: Any) -> list[str]:
        """`count` corrections written directly in one insert, as the record's writer
        writes version 1: open, with an idle limit of 60 seconds and a last write an
        hour ago, so each reads as interrupted, and each last changed a second after the
        one before. `columns` sets columns by name on every row; a callable is given the
        correction's number. Returns the ids, the oldest change first; an id says
        nothing of the order."""
        changed = datetime.now(UTC) - timedelta(hours=1)
        ids = [f"cor-{uuid.uuid4().hex[:20]}-01" for _ in range(count)]
        rows = [
            {
                "org": self.org,
                "namespace": self.ns,
                "agent": "cli",
                "correction_id": correction_id,
                "version": 1,
                "attempt": 1,
                "opened_by": "process:sa:host",
                "people": ["host"],
                "max_idle_s": 60,
                "state": "open",
                "result": "",
                "plan_state": "",
                "plan_items": 0,
                "applied_items": 0,
                "actor": "process:sa:host",
                "source_class": "asserted",
                "opened_at": changed,
                "updated_at": changed + timedelta(seconds=n),
                **{name: value(n) if callable(value) else value for name, value in columns.items()},
            }
            for n, correction_id in enumerate(ids)
        ]
        self.ch.insert(
            "loom.corrections", [list(row.values()) for row in rows], column_names=list(rows[0])
        )
        return ids

    def correction_changed(self, ids: list[str], *, idle_s: int = 0, **columns: Any) -> None:
        """The next version of each stored correction in `ids`, as the record's writer
        writes a change: the whole row with `columns` set, last written `idle_s` seconds
        ago."""
        sets = "".join(
            f", {{set_{name}:{'UInt32' if isinstance(value, int) else 'String'}}} AS {name}"
            for name, value in columns.items()
        )
        self.ch.command(
            "INSERT INTO loom.corrections SELECT * REPLACE (version + 1 AS version,"
            f" now64(3) - toIntervalSecond({{idle:UInt32}}) AS updated_at{sets})"
            " FROM loom.corrections FINAL WHERE org = {org:String} AND namespace = {ns:String}"
            " AND correction_id IN {ids:Array(String)}",
            parameters={
                "org": self.org,
                "ns": self.ns,
                "ids": ids,
                "idle": idle_s,
                **{f"set_{name}": value for name, value in columns.items()},
            },
        )

    def answer_drafts(self, count: int, **columns: Any) -> list[str]:
        """`count` pending drafted answers of the curator written directly in one insert,
        as the queue's writer writes one, each under its own key and proposed a second
        after the one before. `columns` sets columns by name on every row; a callable is
        given the draft's number. Returns the candidate ids, the oldest proposed first;
        an id says nothing of the order."""
        ids = [str(uuid.uuid4()) for _ in range(count)]
        rows = [
            {
                "candidate_id": candidate_id,
                "org": self.org,
                "namespace": self.ns,
                "memory_key": f"curator/gap/question-{n:04d}",
                "memory_type": "semantic",
                "proposed_value": json.dumps(ANSWER_WORDS[0]),
                "supporter_count": 3,
                "confidence_avg": 0.0,
                "supporters": [],
                "rationale": ANSWER_WORDS[1],
                "status": "pending",
                "proposed_at": BASE_AT + timedelta(seconds=n),
                "version": 1,
                "source_kind": CURATOR_DRAFT_KIND,
                "source_resource_id": ANSWER_WORDS[3],
                "agent": "loom-curator",
                "evidence": json.dumps(ANSWER_POINTER),
            }
            for n, candidate_id in enumerate(ids)
        ]
        rows = [
            {**row, **{name: c(n) if callable(c) else c for name, c in columns.items()}}
            for n, row in enumerate(rows)
        ]
        self.ch.insert(
            "loom.learnings_queue",
            [list(row.values()) for row in rows],
            column_names=list(rows[0]),
        )
        return ids

    def citing(self, count: int, uri: str, *, prefix: str = "citing") -> list[str]:
        """`count` served, namespace-wide facts written directly in one insert, each
        graded `cited` with one stored reference to the document at `uri` under a
        document hash no revision of it holds: the citing rule reads each as changed
        while the namespace holds the document, and as gone when it does not. Returns
        the keys, the oldest write first."""
        reference = {
            "kind": "document",
            "key": uri,
            "version": 1,
            "sha256": SHA_A,
            "doc_sha256": SHA_B,
            "recheck": [],
            "missed": 0,
        }
        evidence = citation_pointer.wrap([reference])
        keys = [f"{prefix}/{n:05d}" for n in range(count)]
        stamp = time.time_ns()
        self.ch.insert(
            "loom.memory",
            [
                [
                    self.org,
                    self.ns,
                    "bot",
                    "-",
                    "-",
                    "semantic",
                    key,
                    json.dumps(f"Fact {n} of {prefix}."),
                    stamp + n,
                    "active",
                    "cited",
                    evidence,
                ]
                for n, key in enumerate(keys)
            ],
            column_names=[
                "org",
                "namespace",
                "agent",
                "user_id",
                "session_id",
                "memory_type",
                "memory_key",
                "value",
                "version",
                "status",
                "grounding",
                "evidence",
            ],
        )
        return keys

    def row(
        self,
        key: str,
        status: str,
        *,
        session: str = "-",
        tombstoned: bool = False,
        version: int = 1,
        memory_id: str = "",
        **columns: Any,
    ) -> str:
        """A row of `loom.memory` written directly, each a second after the one before
        (the order inside a kind falls back to the oldest write). `columns` sets further
        columns by name; one left out takes its default, so the stored content hash is
        unset. Returns its id."""
        self._written += 1
        at = BASE_AT + timedelta(seconds=self._written)
        mid = memory_id or str(uuid.uuid4())
        self.ch.insert(
            "loom.memory",
            [
                [
                    self.org,
                    self.ns,
                    "bot",
                    "-",
                    session,
                    key,
                    "semantic",
                    f"stored value of {key}",
                    version,
                    at,
                    at,
                    mid,
                    status,
                    at if tombstoned else None,
                    *columns.values(),
                ]
            ],
            column_names=[
                "org",
                "namespace",
                "agent",
                "user_id",
                "session_id",
                "memory_key",
                "memory_type",
                "value",
                "version",
                "created_at",
                "updated_at",
                "memory_id",
                "status",
                "tombstoned_at",
                *columns,
            ],
        )
        return mid

    def served(self, memory_id: str, n: int, *, day: date | None = None, agent: str = "r") -> None:
        """Served rows written directly: `n` reads by `agent` on `day` (today)."""
        at = datetime.now(UTC).replace(microsecond=0)
        self.ch.insert(
            "loom.memory_served_daily",
            [[self.org, self.ns, memory_id, agent, day or at.date(), n, at]],
            column_names=["org", "namespace", "memory_id", "agent", "day", "served", "last_at"],
        )

    def run_receipts(self, keys: list[str], runs: int, *, per_run: int = 1) -> None:
        """Read receipts written directly: each of `keys` served `per_run` times to each
        of `runs` runs, `run-<n>`, spread over the last hour."""
        self.ch.command(
            """
            INSERT INTO loom.read_receipts
                (ts, org, namespace, kind, item_key, operation, run_id, actor)
            SELECT now() - 60 - number % 3600, {org:String}, {ns:String}, 'memory',
                   {keys:Array(String)}[1 + number % {n:UInt32}], 'memory.search',
                   concat('run-', toString(intDiv(number, {n:UInt32}) % {runs:UInt32})),
                   'sa:reader'
            FROM numbers({rows:UInt64})
            """,
            parameters={
                "org": self.org,
                "ns": self.ns,
                "keys": keys,
                "n": len(keys),
                "runs": runs,
                "rows": len(keys) * runs * per_run,
            },
        )

    def graded_runs(self, runs: int) -> None:
        """Run rows written directly: `run-<n>` for each of `runs`, graded pass, fail
        and not at all in turn."""
        self.ch.command(
            """
            INSERT INTO loom.agent_runs (org, namespace, agent, run_id, goal, status, grade)
            SELECT {org:String}, {ns:String}, 'bot', concat('run-', toString(number)), 'g',
                   'completed', ['pass', 'fail', ''][1 + number % 3]
            FROM numbers({runs:UInt64})
            """,
            parameters={"org": self.org, "ns": self.ns, "runs": runs},
        )

    def stewarded(self, count: int) -> None:
        """`count` shared memories under stewardship, none reviewed: the memories in
        calls of 100, each value its own text, and the assignments in one insert."""
        keys = [f"glossary/term-{n:03d}" for n in range(count)]
        for start in range(0, count, 100):
            entries = [{"memory_key": k, "value": _wording()} for k in keys[start : start + 100]]
            self.call("memory.bulk_set", {"agent": "bot", "entries": entries})
        at = datetime.now(UTC).replace(tzinfo=None)
        self.ch.insert(
            "loom.stewardship_events",
            [
                [self.org, self.ns, "memory", key, "bot", at, "assign", ANA, 90, "process:lead"]
                for key in keys
            ],
            column_names=[
                "org",
                "namespace",
                "target_kind",
                "target_key",
                "agent",
                "at",
                "event",
                "steward",
                "review_every_days",
                "actor",
            ],
        )

    def remember(self, key: str, value: str, **extra: Any) -> dict[str, Any]:
        """A row written through the op, so a search can return it."""
        body = {"agent": "bot", "memory_key": key, "value": value, **extra}
        return self.call("memory.set", body)

    def search(self, query: str, **extra: Any) -> list[str]:
        """The keys one `memory.search` by the agent `bot` returned."""
        body = {"agent": "bot", "query": query, "top_k": 1, **extra}
        return [h["memory_key"] for h in self.call("memory.search", body)["results"]]

    def mark(self, key: str, status: str) -> None:
        """A newer version of the key's rows under `status`, as a decision writes one."""
        self.ch.command(
            "INSERT INTO loom.memory SELECT * REPLACE ({status:String} AS status, "
            "version + 1 AS version) FROM loom.memory FINAL "
            "WHERE org = {org:String} AND namespace = {ns:String} AND memory_key = {key:String}",
            parameters={"org": self.org, "ns": self.ns, "key": key, "status": status},
        )

    def served_total(self, memory_id: str = "") -> int:
        """The served reads the namespace recorded, or those on one row."""
        where = "org = {org:String} AND namespace = {ns:String}"
        params = {"org": self.org, "ns": self.ns}
        if memory_id:
            where += " AND memory_id = {mid:UUID}"
            params["mid"] = memory_id
        return int(
            self.ch.query(
                f"SELECT sum(served) FROM loom.memory_served_daily WHERE {where}",
                parameters=params,
            ).result_rows[0][0]
        )

    def read_until_served(self, key: str, query: str, memory_id: str, **extra: Any) -> None:
        """Search for `key` until the search returns it (its embedding lands in the
        background), then wait for that read's served row."""
        wait_until(
            lambda: self.search(query, **extra) == [key], description=f"a search returns {key}"
        )
        wait_until(
            lambda: self.served_total(memory_id) >= 1, description=f"the read of {key} is served"
        )


@pytest.fixture
def tenant(control_plane_url: str, ch_client: Any, mint_test_token: Callable[..., str]) -> Any:
    with httpx.Client(base_url=control_plane_url, timeout=60.0) as http:
        yield _Tenant(http, ch_client, mint_test_token)


@pytest.fixture
def lone_tenant(control_plane_url: str, ch_client: Any, mint_test_token: Callable[..., str]) -> Any:
    """A tenant on a namespace no other test names: an operator's rate-limit override is
    keyed by the namespace's name alone and reaches that name in every org."""
    with httpx.Client(base_url=control_plane_url, timeout=60.0) as http:
        yield _Tenant(http, ch_client, mint_test_token, ns=f"worklist-{uuid.uuid4().hex[:8]}")


def _items(out: dict[str, Any], kind: str) -> list[dict[str, Any]]:
    return [i for i in out["items"] if i["kind"] == kind]


def _kinds(out: dict[str, Any]) -> dict[str, dict[str, Any]]:
    return {k["kind"]: k for k in out["kinds"]}


def _totals(out: dict[str, Any]) -> dict[str, int]:
    """Each kind's whole count, by kind name."""
    return {k["kind"]: k["total"] for k in out["kinds"]}


def _verified(sha: str, by: str = "human:alice", at: datetime = BASE_AT) -> dict[str, Any]:
    """The attestation columns of a row `by` verified at `at`, over the content `sha`."""
    return {"verified_by": by, "verified_at": at, "verified_sha256": sha}


def _at(text: str | None) -> datetime | None:
    """A served timestamp as a naive UTC datetime to the second, which is what the
    `verified_at` column keeps; None stays None."""
    if text is None:
        return None
    return datetime.fromisoformat(text).replace(tzinfo=None, microsecond=0)


def test_the_most_served_conflict_is_listed_first(tenant: _Tenant) -> None:
    old = tenant.remember("deploy/window", "production deploys run on tuesday mornings only")
    new = tenant.remember("backup/schedule", "the orders database is backed up every night")
    tenant.read_until_served(
        "backup/schedule", "the orders database is backed up every night", new["memory_id"]
    )
    for key in ("deploy/window", "backup/schedule"):
        tenant.mark(key, "conflicted")
    out = tenant.worklist()
    first, second = _items(out, "conflict")
    # The older write would lead on the fallback order; the served key leads instead.
    assert (first["memory_key"], second["memory_key"]) == ("backup/schedule", "deploy/window")
    assert first["memory_id"] == new["memory_id"] and second["memory_id"] == old["memory_id"]
    assert first["served_count"] >= 1 and first["served_agents"] == 1
    assert first["last_served_at"] is not None
    assert (second["served_count"], second["served_agents"], second["last_served_at"]) == (
        0,
        0,
        None,
    )
    assert out["served_recorded"] is True
    assert (first["agent"], first["user_id"], first["session_id"]) == ("bot", "-", "-")
    assert "value" not in first and "stored value" not in str(out)


def test_a_key_lookup_and_a_dashboard_read_do_not_move_the_order(tenant: _Tenant) -> None:
    text = "the billing export is regenerated on the first of each month"
    # Written directly, so it is dated long before the row the op writes: `updated_at`
    # holds whole seconds, and two writes through the op can share one.
    tenant.row("deploy/window", "active")
    looked_at = tenant.remember("billing/export", text)
    sentinel = tenant.remember("oncall/rota", "the on-call rota changes hands on thursdays")
    wait_until(
        lambda: tenant.search(text, auto_touch=False) == ["billing/export"],
        description="the evaluation read returns the row",
    )
    # A key lookup, a dashboard read and an evaluation read: none is a served read.
    tenant.call("memory.get", {"agent": "bot", "memory_key": "billing/export"})
    assert tenant.search(text, consumer="loom-ui") == ["billing/export"]
    assert tenant.search(text, auto_touch=False) == ["billing/export"]
    # Served rows land after the answer: one counted read of another key is awaited, so
    # a row the reads above had written would have landed too.
    tenant.read_until_served(
        "oncall/rota", "the on-call rota changes hands on thursdays", sentinel["memory_id"]
    )
    for key in ("deploy/window", "billing/export"):
        tenant.mark(key, "conflicted")
    out = tenant.worklist()
    assert tenant.served_total(looked_at["memory_id"]) == 0
    assert [(i["memory_key"], i["served_count"]) for i in _items(out, "conflict")] == [
        ("deploy/window", 0),
        ("billing/export", 0),
    ]
    # No listed row was served, and the namespace did record a served read.
    assert out["served_recorded"] is True


def test_a_read_older_than_the_window_does_not_count(tenant: _Tenant) -> None:
    mid = tenant.row("deploy/window", "conflicted")
    today = datetime.now(UTC).date()
    # One row a day around the edge of a seven-day window, each a distinct power of two.
    by_day = {today - timedelta(days=back): 2**back for back in range(5, 10)}
    for day, n in by_day.items():
        tenant.served(mid, n, day=day)
    out = tenant.worklist(window_days=7)
    [item] = _items(out, "conflict")
    # The bound is taken from the answer, so the test holds across midnight.
    since = datetime.fromisoformat(out["computed_at"]).date() - timedelta(days=7)
    assert item["served_count"] == sum(n for day, n in by_day.items() if day > since)
    assert 0 < item["served_count"] < sum(by_day.values())
    assert out["window_days"] == 7


def test_copies_of_a_key_share_the_served_count(tenant: _Tenant) -> None:
    read = tenant.row("deploy/window", "conflicted", session="s1")
    tenant.row("deploy/window", "conflicted", session="s2")
    tenant.served(read, 3, agent="r1")
    tenant.served(read, 2, agent="r2")
    out = tenant.worklist()
    copies = _items(out, "conflict")
    assert sorted(i["session_id"] for i in copies) == ["s1", "s2"]
    assert [(i["served_count"], i["served_agents"]) for i in copies] == [(5, 2), (5, 2)]
    assert _kinds(out)["conflict"]["total"] == 2


def test_a_proposal_carries_the_reads_of_its_key(tenant: _Tenant) -> None:
    proposed = tenant.remember(
        "deploy/window", "production deploys run on wednesday mornings only", proposed=True
    )
    assert proposed["status"] == "proposed"
    # Another session states a fact under the same key; its reads are the key's.
    fact = tenant.remember(
        "deploy/window", "production deploys run on tuesday mornings only", session_id="s2"
    )
    assert fact["status"] == "active" and fact["memory_id"] != proposed["memory_id"]
    tenant.served(fact["memory_id"], 4)
    out = tenant.worklist()
    [item] = _items(out, "proposal")
    assert (item["memory_id"], item["session_id"]) == (proposed["memory_id"], "-")
    assert (item["served_count"], item["served_agents"]) == (4, 1)
    assert _items(out, "conflict") == []


def test_a_proposal_under_a_new_key_counts_zero(tenant: _Tenant) -> None:
    text = "the search cluster is resized before every quarterly load test"
    proposed = tenant.remember("search/resize", text, proposed=True)
    sentinel = tenant.remember("oncall/rota", "the on-call rota changes hands on thursdays")
    # A search for the proposal's own text, then a counted read of another key awaited:
    # a served row the first search had written would have landed too.
    assert tenant.search(text) != ["search/resize"]
    tenant.read_until_served(
        "oncall/rota", "the on-call rota changes hands on thursdays", sentinel["memory_id"]
    )
    out = tenant.worklist()
    [item] = _items(out, "proposal")
    assert item["memory_id"] == proposed["memory_id"]
    assert item["served_count"] == tenant.served_total(proposed["memory_id"]) == 0
    assert out["served_recorded"] is True
    assert "only when it asks for proposals" in _kinds(out)["proposal"]["reason"]


def test_a_read_that_asks_for_proposals_counts_on_the_proposal(tenant: _Tenant) -> None:
    text = "the search cluster is resized before every quarterly load test"
    proposed = tenant.remember("search/resize", text, proposed=True)
    tenant.read_until_served("search/resize", text, proposed["memory_id"], include_proposed=True)
    [item] = _items(tenant.worklist(), "proposal")
    assert item["served_count"] == tenant.served_total(proposed["memory_id"]) >= 1


def test_the_totals_add_up_to_the_review_badge(tenant: _Tenant) -> None:
    for i in range(3):
        tenant.row(f"conflict/{i}", "conflicted")
    for i in range(2):
        tenant.row(f"proposal/{i}", "proposed")
    for status in ("active", "rejected", "superseded", "duplicate"):
        tenant.row(f"other/{status}", status)
    tenant.row("conflict/gone", "conflicted", tombstoned=True)
    out = tenant.worklist()
    badge = tenant.call("conflicts.list", {"count_only": True, "fresh": True})
    kinds = _kinds(out)
    assert (kinds["conflict"]["total"], kinds["proposal"]["total"]) == (3, 2)
    assert (badge["total"], badge["proposals"]) == (3, 2)
    assert (kinds["conflict"]["settle_op"], kinds["conflict"]["settle_role"]) == (
        "conflicts.resolve",
        "admin",
    )
    assert (kinds["proposal"]["settle_op"], kinds["proposal"]["settle_role"]) == (
        "memory.proposal_decide",
        "writer",
    )


def test_limit_is_per_kind_and_total_is_exact(tenant: _Tenant) -> None:
    conflicts = [tenant.row(f"conflict/{i}", "conflicted") for i in range(3)]
    proposals = [tenant.row(f"proposal/{i}", "proposed") for i in range(2)]
    out = tenant.worklist(limit=2)
    kinds = _kinds(out)
    assert [k["kind"] for k in out["kinds"]] == [
        "conflict",
        DISPUTE,
        CONTRADICTED,
        CHANGED,
        UPSTREAM,
        SECTION,
        REPORT,
        STALE,
        REVIEW,
        "proposal",
        ANSWER,
        DRAFT,
        DOC_DRAFT,
        SUITE,
        QUESTION,
        CORRECTION,
    ]
    assert (kinds["conflict"]["total"], kinds["conflict"]["truncated"]) == (3, True)
    assert (kinds["proposal"]["total"], kinds["proposal"]["truncated"]) == (2, False)
    # Two of each kind, the conflicts first; with no served read, the oldest write first.
    assert [(i["kind"], i["memory_id"]) for i in out["items"]] == [
        ("conflict", conflicts[0]),
        ("conflict", conflicts[1]),
        ("proposal", proposals[0]),
        ("proposal", proposals[1]),
    ]


def test_a_resolved_or_deleted_row_leaves_the_list(tenant: _Tenant) -> None:
    resolved = tenant.row("conflict/resolved", "conflicted")
    tenant.row("conflict/deleted", "conflicted")
    kept = tenant.row("conflict/kept", "conflicted")
    unwanted = tenant.remember(
        "proposal/rejected", "the staging cluster is rebuilt weekly", proposed=True
    )
    tenant.remember("proposal/deleted", "invoices are archived after ninety days", proposed=True)
    waiting = tenant.remember(
        "proposal/kept", "release notes are drafted on fridays", proposed=True
    )
    assert _totals(tenant.worklist()) == {
        "conflict": 3,
        "proposal": 3,
        STALE: 0,
        REVIEW: 0,
        DISPUTE: 0,
        CONTRADICTED: 0,
        DRAFT: 0,
        SUITE: 0,
        DOC_DRAFT: 0,
        REPORT: 0,
        CHANGED: 0,
        UPSTREAM: 0,
        SECTION: 0,
        ANSWER: 0,
        QUESTION: 0,
        CORRECTION: 0,
    }

    # A settled conflict is a newer version under another status; a deleted one a tombstone.
    tenant.row("conflict/resolved", "active", version=2, memory_id=resolved)
    tenant.ch.command(
        "INSERT INTO loom.memory SELECT * REPLACE (now() AS tombstoned_at, version + 1 AS version) "
        "FROM loom.memory FINAL "
        "WHERE org = {org:String} AND namespace = {ns:String} AND memory_key = {key:String}",
        parameters={"org": tenant.org, "ns": NS, "key": "conflict/deleted"},
    )
    decided = tenant.call(
        "memory.proposal_decide",
        {
            "memory_keys": ["proposal/rejected"],
            "decision": "reject",
            "approved_sha256": {"proposal/rejected": unwanted["content_sha256"]},
            "reason": "not this team's",
        },
    )
    assert decided["decided"] == 1, decided
    tenant.call("memory.delete", {"agent": "bot", "memory_key": "proposal/deleted"})

    out = tenant.worklist()
    assert _totals(out) == {
        "conflict": 1,
        "proposal": 1,
        STALE: 0,
        REVIEW: 0,
        DISPUTE: 0,
        CONTRADICTED: 0,
        DRAFT: 0,
        SUITE: 0,
        DOC_DRAFT: 0,
        REPORT: 0,
        CHANGED: 0,
        UPSTREAM: 0,
        SECTION: 0,
        ANSWER: 0,
        QUESTION: 0,
        CORRECTION: 0,
    }
    assert [(i["kind"], i["memory_id"]) for i in out["items"]] == [
        ("conflict", kept),
        ("proposal", waiting["memory_id"]),
    ]


def test_an_empty_namespace_answers_every_kind_with_zero(tenant: _Tenant) -> None:
    out = tenant.worklist()
    assert [(k["kind"], k["total"], k["truncated"]) for k in out["kinds"]] == [
        ("conflict", 0, False),
        (DISPUTE, 0, False),
        (CONTRADICTED, 0, False),
        (CHANGED, 0, False),
        (UPSTREAM, 0, False),
        (SECTION, 0, False),
        (REPORT, 0, False),
        (STALE, 0, False),
        (REVIEW, 0, False),
        ("proposal", 0, False),
        (ANSWER, 0, False),
        (DRAFT, 0, False),
        (DOC_DRAFT, 0, False),
        (SUITE, 0, False),
        (QUESTION, 0, False),
        (CORRECTION, 0, False),
    ]
    assert out["items"] == [] and out["served_recorded"] is False
    # An admin lists every kind, and no item is under stewardship, no name is disputed
    # no skill has a draft and no report is open: nothing is an entry or withheld.
    assert (out["entries"], out["not_listed"], out["unknown_kinds"]) == ([], [], [])
    assert all(k["capped"] is False for k in out["kinds"])
    # Every reader lists every kind but the skill and document drafts and the corrections,
    # which are their writers', and the reports, the curator's drafted answers and the
    # suites whose draft cases wait, which are their admins'.
    assert {
        k["kind"]: k["listing_role"] for k in out["kinds"] if k["listing_role"] != "viewer"
    } == {
        DRAFT: "writer",
        DOC_DRAFT: "writer",
        SUITE: "admin",
        REPORT: "admin",
        ANSWER: "admin",
        CORRECTION: "writer",
    }
    assert (out["org"], out["namespace"], out["window_days"]) == (tenant.org, NS, 30)
    assert all(k["reason"] and k["settle_op"] for k in out["kinds"])
    assert "key lookups" in out["served_covers"]
    # With no item the answer still says what it could read: no served read, run numbers
    # recorded, what a grade covers, and no fallback steward.
    assert (out["served_total"], out["runs_evidence"]) == (0, "recorded")
    assert out["graded_covers"] == GRADED_COVERS
    assert (out["fallback_steward"], out["fallback_problem"]) == ("", "")


def test_served_recorded_is_false_when_the_namespace_served_nothing(tenant: _Tenant) -> None:
    tenant.row("deploy/window", "conflicted")
    old = tenant.row("backup/schedule", "active")
    # A read before the window is no read in it.
    tenant.served(old, 6, day=datetime.now(UTC).date() - timedelta(days=40))
    out = tenant.worklist(window_days=7)
    [item] = _items(out, "conflict")
    assert item["served_count"] == 0
    assert out["served_recorded"] is False


def test_used_and_harm_counts_are_the_rows_own(tenant: _Tenant) -> None:
    used = tenant.row("deploy/window", "conflicted", session="s1")
    tenant.row("deploy/window", "conflicted", session="s2")
    at = datetime.now(UTC).replace(microsecond=0)
    tenant.ch.insert(
        "loom.memory_usage_totals",
        [[used, tenant.org, NS, 0, 0, 3, 1, at, at], [used, tenant.org, NS, 0, 0, 2, 0, at, at]],
        column_names=[
            "memory_id",
            "org",
            "namespace",
            "evidence_count",
            "recall_count",
            "used_count",
            "harm_count",
            "last_recalled_at",
            "bumped_at",
        ],
    )
    by_session = {i["session_id"]: i for i in _items(tenant.worklist(), "conflict")}
    assert (by_session["s1"]["used_count"], by_session["s1"]["harm_count"]) == (5, 1)
    # The other copy of the key has totals of its own: none.
    assert (by_session["s2"]["used_count"], by_session["s2"]["harm_count"]) == (0, 0)


def test_a_verified_row_is_attested_or_stale_and_never_both(tenant: _Tenant) -> None:
    # Every pairing of an attested hash with a stored one. None leaves the stored column
    # out, so it holds its default.
    label = {None: "unset", "": "empty", "0": "0", SHA_A: "a", SHA_B: "b"}
    cases: dict[str, tuple[str, str | None]] = {}
    for attested in ("", "0", SHA_A, SHA_B):
        for stored in (None, "", "0", SHA_A, SHA_B):
            key = f"case/{label[attested]}/{label[stored]}"
            content = {} if stored is None else {"content_sha256": stored}
            tenant.row(key, "active", **_verified(attested), **content)
            cases[key] = (attested, stored)
    tenant.row("case/never-verified", "active", content_sha256=SHA_A)
    rows = tenant.ch.query(
        f"SELECT memory_key, toUInt8({trust.STALE_SQL}), toUInt8({attested_sql()}) "
        "FROM loom.memory FINAL WHERE org = {org:String} AND namespace = {ns:String}",
        parameters={"org": tenant.org, "ns": NS},
    ).result_rows
    found = {key: (bool(stale), bool(bound)) for key, stale, bound in rows}
    assert found.pop("case/never-verified") == (False, False)
    assert found.keys() == cases.keys()
    for key, (attested, stored) in cases.items():
        stale, bound = found[key]
        assert stale != bound, key
        # The state a read derives from the same two hashes.
        state = trust.verification_state("human:alice", attested, "0" if stored is None else stored)
        assert stale == (state == "stale"), key
    # Two pairings bind: the same set hash on both sides.
    assert sorted(key for key, (_, bound) in found.items() if bound) == ["case/a/a", "case/b/b"]
    out = tenant.worklist(limit=100)
    assert {i["memory_key"] for i in _items(out, STALE)} == {
        key for key, (stale, _) in found.items() if stale
    }
    assert _kinds(out)[STALE]["total"] == len(cases) - 2


def test_an_edited_verified_row_is_listed_and_leaves_when_verified_again(tenant: _Tenant) -> None:
    key = {"agent": "bot", "memory_key": "deploy/window"}
    written = tenant.remember("deploy/window", "production deploys run on tuesday mornings only")
    verified = tenant.call("memory.verify", key)
    assert verified["changed"] and verified["verified_by"]
    # A verification that binds the content waits for nobody.
    out = tenant.worklist()
    assert _kinds(out)[STALE]["total"] == 0 and out["items"] == []

    def edit(value: str) -> None:
        edited = tenant.call(
            "memory.update_by_id", {"memory_id": written["memory_id"], "value": value}
        )
        assert edited["updated"], edited

    edit("production deploys run on wednesday mornings only")
    out = tenant.worklist()
    [item] = out["items"]
    assert (item["kind"], item["memory_id"]) == (STALE, written["memory_id"])
    assert (item["memory_key"], item["agent"]) == ("deploy/window", "bot")
    assert item["verified_by"] == verified["verified_by"]
    assert _at(item["verified_at"]) == _at(verified["verified_at"])
    kind = _kinds(out)[STALE]
    assert (kind["total"], kind["truncated"]) == (1, False)
    assert (kind["settle_op"], kind["settle_role"]) == ("memory.verify", "writer")
    assert "verification" in kind["reason"]

    # Verifying again binds the content as it is.
    assert tenant.call("memory.verify", key)["changed"]
    out = tenant.worklist()
    assert _kinds(out)[STALE]["total"] == 0 and out["items"] == []

    # A second edit lists it again; a revoke withdraws the verification.
    edit("production deploys run on thursday mornings only")
    assert [i["kind"] for i in tenant.worklist()["items"]] == [STALE]
    revoked = tenant.call("memory.verify", {**key, "revoke": True})
    assert revoked["changed"] and revoked["verified_by"] == ""
    out = tenant.worklist()
    assert _kinds(out)[STALE]["total"] == 0 and out["items"] == []


def test_a_conflicted_stale_row_is_listed_under_both_kinds(tenant: _Tenant) -> None:
    stale = {**_verified(SHA_A), "content_sha256": SHA_B}
    both = tenant.row("deploy/window", "conflicted", **stale)
    # The same stale attestation on a proposal, on a deleted row and on a row that is
    # neither active nor conflicted: none is a stale verification.
    proposed = tenant.row("search/resize", "proposed", **stale)
    tenant.row("backup/schedule", "active", tombstoned=True, **stale)
    for status in ("rejected", "superseded", "duplicate"):
        tenant.row(f"other/{status}", status, **stale)
    out = tenant.worklist()
    assert [(i["kind"], i["memory_id"]) for i in out["items"]] == [
        ("conflict", both),
        (STALE, both),
        ("proposal", proposed),
    ]
    assert [(k["kind"], k["total"]) for k in out["kinds"]] == [
        ("conflict", 1),
        (DISPUTE, 0),
        (CONTRADICTED, 0),
        (CHANGED, 0),
        (UPSTREAM, 0),
        (SECTION, 0),
        (REPORT, 0),
        (STALE, 1),
        (REVIEW, 0),
        ("proposal", 1),
        (ANSWER, 0),
        (DRAFT, 0),
        (DOC_DRAFT, 0),
        (SUITE, 0),
        (QUESTION, 0),
        (CORRECTION, 0),
    ]


def test_a_row_with_an_unset_stored_hash_is_listed(tenant: _Tenant) -> None:
    # Written with no content hash: the column holds its default, which binds nothing.
    mid = tenant.row("deploy/window", "active", **_verified(SHA_A))
    # A row whose stored hash is the attested one, beside it, is listed by neither read.
    tenant.row("backup/schedule", "active", content_sha256=SHA_A, **_verified(SHA_A))
    [item] = tenant.worklist()["items"]
    assert (item["kind"], item["memory_id"]) == (STALE, mid)
    report = tenant.call("namespace.validate")
    finding = next(f for f in report["findings"] if f["check"] == STALE)
    assert finding["count"] == 1
    assert [s["memory_key"] for s in finding["samples"]] == ["deploy/window"]


def test_items_carry_who_verified_and_when(tenant: _Tenant) -> None:
    at = BASE_AT + timedelta(days=3)
    tenant.row("conflict/unverified", "conflicted")
    # Its verification binds its content: a conflict, and no stale verification.
    tenant.row("conflict/verified", "conflicted", content_sha256=SHA_A, **_verified(SHA_A, at=at))
    tenant.row("proposal/verified", "proposed", content_sha256=SHA_B, **_verified(SHA_A, at=at))
    tenant.row("fact/edited", "active", content_sha256=SHA_B, **_verified(SHA_A, "process:ci", at))
    out = tenant.worklist()
    when = at.replace(tzinfo=None)
    assert [
        (i["kind"], i["memory_key"], i["verified_by"], _at(i["verified_at"])) for i in out["items"]
    ] == [
        ("conflict", "conflict/unverified", "", None),
        ("conflict", "conflict/verified", "human:alice", when),
        (STALE, "fact/edited", "process:ci", when),
        ("proposal", "proposal/verified", "human:alice", when),
    ]


def test_a_narrowed_token_is_refused(tenant: _Tenant) -> None:
    tenant.row("deploy/window", "conflicted")
    r = tenant.post("namespace.worklist", token=tenant.mint(read_user_id="u1"))
    assert r.status_code == 403, r.text
    assert r.json()["detail"]["code"] == "AUTH_INSUFFICIENT"
    assert "deploy/window" not in r.text
    for bad in ({"window_days": 0}, {"window_days": 91}, {"limit": 0}, {"limit": 101}):
        assert tenant.post("namespace.worklist", bad).status_code == 422, bad


def test_the_call_writes_nothing(tenant: _Tenant) -> None:
    tenant.row("deploy/window", "conflicted")
    tenant.row("search/resize", "proposed")
    sentinel = tenant.remember("oncall/rota", "the on-call rota changes hands on thursdays")
    out = tenant.worklist()
    assert _totals(out) == {
        "conflict": 1,
        "proposal": 1,
        STALE: 0,
        REVIEW: 0,
        DISPUTE: 0,
        CONTRADICTED: 0,
        DRAFT: 0,
        SUITE: 0,
        DOC_DRAFT: 0,
        REPORT: 0,
        CHANGED: 0,
        UPSTREAM: 0,
        SECTION: 0,
        ANSWER: 0,
        QUESTION: 0,
        CORRECTION: 0,
    }
    # Background rows land after the answer: a counted read of the sentinel is awaited, so
    # a row the worklist call had written would have landed too.
    tenant.read_until_served(
        "oncall/rota", "the on-call rota changes hands on thursdays", sentinel["memory_id"]
    )
    scope = {"org": tenant.org, "ns": NS}
    where = "WHERE org = {org:String} AND namespace = {ns:String}"

    def rows(sql: str) -> list[tuple[Any, ...]]:
        return list(tenant.ch.query(f"{sql} {where}", parameters=scope).result_rows)

    served = rows("SELECT DISTINCT toString(memory_id) FROM loom.memory_served_daily")
    assert served == [(sentinel["memory_id"],)]
    receipts = rows("SELECT DISTINCT operation, item_key FROM loom.read_receipts")
    assert all(r == ("memory.search", "oncall/rota") for r in receipts), receipts
    for table in ("loom.memory_usage_events", "loom.memory_usage_totals"):
        used = rows(f"SELECT DISTINCT toString(memory_id) FROM {table}")
        assert all(r == (sentinel["memory_id"],) for r in used), (table, used)
    audited = rows("SELECT DISTINCT event_type FROM loom.audit_log")
    assert not [r for r in audited if "worklist" in str(r[0])], audited


def test_kinds_empty_answers_totals_and_no_item(tenant: _Tenant) -> None:
    conflicts = [tenant.row(f"conflict/{i}", "conflicted") for i in range(3)]
    proposals = [tenant.row(f"proposal/{i}", "proposed") for i in range(2)]
    whole = {"conflict": 3, "proposal": 2, STALE: 0, REVIEW: 0, DISPUTE: 0, DRAFT: 0, REPORT: 0}
    whole |= {CHANGED: 0, UPSTREAM: 0, SECTION: 0, ANSWER: 0, CORRECTION: 0, CONTRADICTED: 0}
    whole |= {SUITE: 0, DOC_DRAFT: 0, QUESTION: 0}
    # An empty list counts every kind and lists none.
    out = tenant.worklist(kinds=[], limit=2)
    assert _totals(out) == whole
    assert (out["items"], out["entries"], out["unknown_kinds"]) == ([], [], [])
    assert _kinds(out)["conflict"]["truncated"] is True
    # A named kind is listed under the limit; the others are counted.
    out = tenant.worklist(kinds=["proposal"], limit=1)
    assert _totals(out) == whole
    assert [(i["kind"], i["memory_id"]) for i in out["items"]] == [("proposal", proposals[0])]
    # A name the server does not know is skipped and returned, once.
    out = tenant.worklist(kinds=["later_kind", "conflict", "later_kind"])
    assert out["unknown_kinds"] == ["later_kind"]
    assert [i["memory_id"] for i in out["items"]] == conflicts
    assert _totals(out) == whole
    # Omitted, every kind is listed.
    assert len(tenant.worklist()["items"]) == 5
    for bad in ({"kinds": ["k"] * 21}, {"kinds": ["k" * 65]}, {"kinds": "conflict"}):
        assert tenant.post("namespace.worklist", bad).status_code == 422, bad


def test_forty_parallel_reads_during_writes_stay_inside_the_budget(tenant: _Tenant) -> None:
    seeded, readers, stewarded, drafted, reported = 200, 40, MAX_ITEMS, 200, 200
    stopped = 100
    statuses = ("conflicted", "proposed")
    writing = threading.Event()
    # A namespace at the stewardship ceiling: every read derives each item's state.
    tenant.stewarded(stewarded)
    # One definition past the dispute read's cap, sharing names two by two, and the
    # skill acts the draft read is held to: every read compares and folds them.
    tenant.definitions(settings.memory_shared_definitions_max + 1)
    tenant.skills(drafted, 20)
    # The open reports every read counts and lists the oldest of.
    tenant.reports(reported)
    # More facts that cite a changed document than the citing rule scans, and one more
    # drafted answer than a read counts: every read judges the newest of the first and
    # stops its count of the second, and both kinds answer a floor.
    tenant.call("knowledge.add", {"source_uri": CITED_DOC, "content": CITED_TEXT})
    changed = set(tenant.citing(SCAN_CAP + 100, CITED_DOC))
    tenant.answer_drafts(DRAFT_COUNT_CAP + 1)
    # The corrections that stopped: every read counts them and lists the oldest.
    tenant.corrections(stopped)
    # Every listed key was served to more runs than one read examines, each with a run
    # row: every read counts the runs and looks for the newest run rows of each key.
    served_runs = RUNS_EXAMINED + 10
    tenant.run_receipts([f"stress/{n}" for n in range(seeded)], served_runs)
    tenant.graded_runs(served_runs)
    # Forty members of the namespace, each with a token of its own: no two reads are
    # one caller's.
    members = [tenant.token_for("admin", f"member-{n}") for n in range(readers)]

    def write() -> None:
        for n in range(seeded):
            tenant.row(f"stress/{n}", statuses[n % 2])
            writing.set()

    def read(member: str) -> tuple[httpx.Response, float]:
        started = time.perf_counter()
        r = tenant.post("namespace.worklist", {"limit": 100}, member)
        return r, (time.perf_counter() - started) * 1000

    with ThreadPoolExecutor(max_workers=readers + 1) as pool:
        writer = pool.submit(write)
        # The reads start once the first row landed, all at once, while the rest land.
        assert writing.wait(timeout=60)
        answers = [f.result() for f in [pool.submit(read, member) for member in members]]
        writer.result()
    assert [r.status_code for r, _ in answers] == [200] * readers
    per_kind = seeded // len(statuses)
    for r, _ in answers:
        totals = _totals(r.json())
        # A read during the writes counts the rows that landed, never more than were written.
        assert 0 <= totals["conflict"] <= per_kind and 0 <= totals["proposal"] <= per_kind
        assert totals[STALE] == 0
        assert len(r.json()["items"]) <= 3 * 100
    timings = sorted(ms for _, ms in answers)
    p99 = timings[min(len(timings) - 1, round(0.99 * len(timings)))]
    # Once the writes are done the count is exact.
    out = tenant.worklist(limit=100)
    totals = _totals(out)
    # The dispute read stopped at its cap: its count is a floor, and says so.
    assert 1 <= totals.pop(DISPUTE) <= settings.memory_shared_definitions_max // 2
    assert _kinds(out)[DISPUTE]["capped"] is True
    assert totals == {
        "conflict": per_kind,
        "proposal": per_kind,
        STALE: 0,
        REVIEW: stewarded,
        DRAFT: drafted,
        DOC_DRAFT: 0,
        # No suite holds a draft: the kind's one statement runs in every call all the same.
        SUITE: 0,
        REPORT: reported,
        # The newest facts the citing rule scanned, and the drafts counted up to the cap.
        CHANGED: SCAN_CAP,
        UPSTREAM: 0,
        SECTION: 0,
        ANSWER: DRAFT_COUNT_CAP,
        QUESTION: 0,
        CORRECTION: stopped,
        CONTRADICTED: 0,
    }
    assert (_kinds(out)[CHANGED]["capped"], _kinds(out)[ANSWER]["capped"]) == (True, True)
    listed_changed = _items(out, CHANGED)
    assert len(listed_changed) == 100 and {i["memory_key"] for i in listed_changed} <= changed
    assert {i["state"] for i in listed_changed} == {"source_changed"}
    assert len([e for e in out["entries"] if e["kind"] == ANSWER]) == 100
    written = [i for i in out["items"] if i["kind"] != CHANGED]
    assert len(written) == seeded
    # Every item counts its key's runs whole and grades the newest of them.
    assert out["runs_evidence"] == "recorded"
    for item in written:
        assert (item["runs"], item["runs_examined"], item["runs_readable"]) == (
            served_runs,
            RUNS_EXAMINED,
            RUNS_EXAMINED,
        ), item
        assert item["runs_sampled"] is True
        assert sum(item["grades"].values()) == RUNS_EXAMINED
    # One read of every kind alone is held to OP_BUDGETS_P99_MS as declared. Forty at once
    # wait for each other's reads and for the cores: they are held to it times
    # latency_budget_multiplier.
    alone = []
    for _ in range(5):
        r, ms = read(members[0])
        # A read that was refused, or that left a kind out, is not a read to time.
        assert r.status_code == 200, r.text
        assert r.json()["not_listed"] == [], r.json()["not_listed"]
        listed = _totals(r.json())
        assert (listed[REVIEW], listed[DRAFT]) == (stewarded, drafted) and listed[DISPUTE] >= 1
        alone.append(ms)
    alone.sort()
    median = alone[len(alone) // 2]
    budget = OP_BUDGETS_P99_MS["namespace.worklist"]
    print(
        "\nworklist-load "
        f"one caller p50={median:.0f}ms max={alone[-1]:.0f}ms; forty callers "
        f"p50={timings[len(timings) // 2]:.0f}ms max={timings[-1]:.0f}ms"
    )
    assert median < budget, alone
    assert p99 <= budget * settings.latency_budget_multiplier, timings


def _since(text: str) -> datetime:
    """A served time as aware UTC: the worklist serves naive UTC, stewardship aware."""
    at = datetime.fromisoformat(text)
    return at if at.tzinfo else at.replace(tzinfo=UTC)


def _reviewed_ago(ch: Any, team: _Team, key: str, sha: str, days: int) -> None:
    """A confirmed review of the content `sha`, recorded `days` ago."""
    ch.insert(
        "loom.stewardship_events",
        [
            [
                team.org,
                team.ns,
                "memory",
                key,
                AGENT,
                datetime.now(UTC).replace(tzinfo=None) - timedelta(days=days),
                "review",
                "confirmed",
                sha,
                f"human:{ANA}",
            ]
        ],
        column_names=[
            "org",
            "namespace",
            "target_kind",
            "target_key",
            "agent",
            "at",
            "event",
            "result",
            "sha256",
            "actor",
        ],
    )


def _reviews(team: _Team, token: str | None = None, **body: Any) -> dict[str, Any]:
    return team.call("namespace.worklist", token, kinds=[REVIEW], **body)


def test_a_late_review_is_listed_and_leaves_when_reviewed(
    control_plane_url: str, mint_test_token: Callable[..., str], ch_client: Any
) -> None:
    """Fails when an item whose confirmed review ran out is not an entry, when the entry
    carries anything but the item's address, state, time and steward, or when it stays listed
    after a person confirmed the content again."""
    team = _Team(control_plane_url, mint_test_token, "worklist-review")
    late, never = "glossary/sla", "glossary/slo"
    for key in (late, never):
        team.remember(key)
    team.grant(ANA)
    for key in (late, never):
        team.assign(key, steward=ANA, review_every_days=90)
    sha = team.read(late)["content_sha256"]
    _reviewed_ago(ch_client, team, late, sha, 190)

    # Every viewer of the namespace reads the kind.
    viewer = mint_test_token(org=team.org, namespaces=[team.ns], roles=["viewer"], subject="reader")
    out = _reviews(team, viewer)
    kind = _kinds(out)[REVIEW]
    assert (kind["total"], kind["truncated"], kind["capped"]) == (2, False, False)
    assert (kind["settle_op"], kind["settle_role"], kind["listing_role"]) == (
        "stewardship.review",
        "writer",
        "viewer",
    )
    assert out["items"] == []
    # A viewer reads every kind but the three an admin lists and the three a writer lists.
    assert [(n["kind"], n["cause"]) for n in out["not_listed"]] == [
        (REPORT, "role"),
        (ANSWER, "role"),
        (DRAFT, "role"),
        (DOC_DRAFT, "role"),
        (SUITE, "role"),
        (CORRECTION, "role"),
    ]
    # The list's order: by state, so the item with no review comes before the late one.
    first, second = out["entries"]
    assert (first["target_key"], first["state"]) == (never, "never_reviewed")
    item = team.item(late)
    waiting_since = second.pop("waiting_since")
    assert second == {
        "kind": REVIEW,
        "target_kind": "memory",
        "target_key": late,
        "agent": AGENT,
        "ref": "",
        "revision": None,
        "state": "overdue",
        "label": late,
        # Its steward holds a grant, so the steward is the one who should act.
        "steward": ANA,
        "responsible": ANA,
        "steward_problem": "",
    }
    # It waits since its confirmed review ran out, 100 days ago; the other since its
    # assignment.
    assert _since(waiting_since) == _since(item["next_review_at"])
    assert _since(waiting_since) < datetime.now(UTC) - timedelta(days=99)
    assert _since(first["waiting_since"]) == _since(team.item(never)["assigned_at"])
    # No entry carries the value or its hash.
    assert sha not in str(out) and "is defined by note" not in str(out)

    assert team.review(team.person(ANA), late, sha).status_code == 200
    out = _reviews(team)
    assert [(e["target_key"], e["state"]) for e in out["entries"]] == [(never, "never_reviewed")]
    assert _kinds(out)[REVIEW]["total"] == 1


def test_more_reviews_than_the_limit_are_truncated_in_the_lists_order(
    control_plane_url: str, mint_test_token: Callable[..., str]
) -> None:
    """Fails when the entries under the limit are not the head of `stewardship.list`,
    or when the count is the listed entries and not every waiting item."""
    team = _Team(control_plane_url, mint_test_token, "worklist-cut")
    keys = [f"glossary/term-{n}" for n in range(6)]
    for key in keys:
        team.remember(key)
    team.grant(ANA)
    for key in keys:
        team.assign(key, steward=ANA, review_every_days=90)
    # An item with no steward has a problem, which leads the list whatever its key.
    team.assign(keys[4], steward="")
    listed = team.call("stewardship.list", limit=3)
    head = [(i["target_key"], i["agent"]) for i in listed["items"]]
    assert head[0] == (keys[4], AGENT) and listed["truncated"] is True

    out = _reviews(team, limit=3)
    assert [(e["target_key"], e["agent"]) for e in out["entries"]] == head
    kind = _kinds(out)[REVIEW]
    assert (kind["total"], kind["truncated"]) == (len(keys), True)
    # Under a limit that holds them all the kind is whole.
    whole = _reviews(team, limit=len(keys))
    assert len(whole["entries"]) == len(keys) and _kinds(whole)[REVIEW]["truncated"] is False


def test_parallel_reads_during_reviews_never_fail(
    control_plane_url: str, mint_test_token: Callable[..., str], ch_client: Any
) -> None:
    """Forty reads at once while a person confirms 200 items one after another. Fails on
    a read that is not answered 200, on an answer where the kind is neither counted nor
    named as unavailable with the retryable code of a head that moved, or on a count
    above what was seeded."""
    seeded, readers = 200, 40
    team = _Team(control_plane_url, mint_test_token, "worklist-reviews")
    # The reads and the reviews share the namespace's `default` bucket, and the seed's
    # writes its `memory` one: the operator's override raises both on this namespace.
    platform = mint_test_token(org="*", roles=["platform_admin"], subject="worklist-operator")
    for op_class in ("default", "memory"):
        raised = httpx.post(
            f"{control_plane_url}/v1/admin/ratelimit.set",
            json={"namespace": team.ns, "op_class": op_class, "capacity": 2000, "rate": 200},
            headers={"Authorization": f"Bearer {platform}"},
            timeout=30.0,
        )
        assert raised.status_code == 200, raised.text
    overrides_adopted_sync()
    keys = [f"glossary/term-{n:03d}" for n in range(seeded)]
    _at_the_ceiling(team, ch_client, keys)
    listed = team.call("memory.list", agent=AGENT, limit=seeded)
    hashes = {m["memory_key"]: m["content_sha256"] for m in listed["entries"]}
    assert len(hashes) == seeded and all(hashes.values())
    ana = team.person(ANA)
    reviewing = threading.Event()

    def review() -> list[int]:
        answered = []
        for key in keys:
            answered.append(team.review(ana, key, hashes[key]).status_code)
            reviewing.set()
        return answered

    def read() -> httpx.Response:
        return team.refused("namespace.worklist", kinds=[REVIEW], limit=100)

    with ThreadPoolExecutor(max_workers=readers + 1) as pool:
        reviewer = pool.submit(review)
        # The reads start once the first review landed, all at once, while the rest land.
        assert reviewing.wait(timeout=120)
        answers = [f.result() for f in [pool.submit(read) for _ in range(readers)]]
        reviewed = reviewer.result()
    assert [r.status_code for r in answers] == [200] * readers
    for r in answers:
        out = r.json()
        if REVIEW in _kinds(out):
            # A read during the reviews counts the items still waiting, never more than
            # were put under stewardship.
            assert 0 <= _kinds(out)[REVIEW]["total"] <= seeded
            assert len(out["entries"]) <= 100
        else:
            # A confirm writes the memory's attestation: a read that found the head
            # moving says so and counts nothing.
            assert [(n["kind"], n["cause"], n["code"]) for n in out["not_listed"]] == [
                (REVIEW, "unavailable", "OVERLOADED")
            ]
            assert out["entries"] == []
    assert reviewed == [200] * seeded
    # Once every item is confirmed, the kind is listed and holds nothing.
    out = _reviews(team)
    assert (_kinds(out)[REVIEW]["total"], out["entries"], out["not_listed"]) == (0, [], [])


THIRTY = {"term": "Active user", "body": "Signed in during the last 30 days."}
NINETY = {"term": "active  USER", "aliases": ["AU"], "body": "Signed in during the last 90 days."}


def _define(tenant: _Tenant, key: str, value: dict[str, Any], **more: Any) -> None:
    """A definition saved for the whole namespace: agent, user and session `-`."""
    body = {"agent": "-", "memory_key": key, "value": value, "memory_type": "definition"}
    tenant.call("memory.set", {**body, **more})


def _claims(tenant: _Tenant, term: str) -> dict[str, dict[str, Any]]:
    """The claims of the one dispute that holds `term`, by key."""
    (dispute,) = tenant.call("memory.definitions.disputes", {"term": term})["disputes"]
    return {c["memory_key"]: c for c in dispute["claims"]}


def _disputes(tenant: _Tenant, token: str = "", **body: Any) -> dict[str, Any]:
    out: dict[str, Any] = tenant.call("namespace.worklist", {"kinds": [DISPUTE], **body}, token)
    return out


def test_a_suspected_dispute_is_listed_and_leaves_when_one_claim_is_revised(
    tenant: _Tenant,
) -> None:
    """Fails when the name is not an entry with `state: "suspected"`, when the entry
    carries anything of a definition, or when the name is still listed after one
    definition's text is made equal to the other's."""
    _define(tenant, "definition/active-user", THIRTY)
    assert (_kinds(_disputes(tenant))[DISPUTE]["total"], _disputes(tenant)["entries"]) == (0, [])
    _define(tenant, "definition/active-user-finance", NINETY)
    # A definition that disagrees with none is no entry.
    _define(tenant, "definition/churn", {"term": "Churn", "body": "Cancelled."})

    out = _disputes(tenant)
    kind = _kinds(out)[DISPUTE]
    assert (kind["total"], kind["truncated"], kind["capped"]) == (1, False, False)
    assert (kind["settle_op"], kind["settle_role"], kind["listing_role"]) == (
        "memory.update_by_id",
        "writer",
        "viewer",
    )
    assert (out["items"], out["not_listed"]) == ([], [])
    (entry,) = out["entries"]
    waiting_since = entry.pop("waiting_since")
    assert entry == {
        "kind": DISPUTE,
        "target_kind": "definition",
        "target_key": "active user",
        "agent": "-",
        "ref": "",
        "revision": None,
        "state": "suspected",
        "label": "active user",
        **NO_STEWARD,
    }
    claims = _claims(tenant, "active user")
    assert set(claims) == {"definition/active-user", "definition/active-user-finance"}
    # It waits since its newest definition was written.
    newest = max(c["version"] for c in claims.values())
    assert datetime.fromisoformat(waiting_since) == version_time(newest)
    # No entry carries a claim: its key, id, hash, body or names as written.
    served = str(out)
    for claim in claims.values():
        for held in ("memory_key", "memory_id", "content_sha256", "body", "term"):
            assert claim[held] not in served, held

    # A writer revises the definition that is wrong, by its id.
    finance = claims["definition/active-user-finance"]
    revised = tenant.http.post(
        "/v1/memory.update_by_id",
        json={
            "org": tenant.org,
            "memory_id": finance["memory_id"],
            "value": {**NINETY, "body": THIRTY["body"]},
        },
        headers={"Authorization": f"Bearer {tenant.token}"},
    )
    assert revised.status_code == 200, revised.text
    out = _disputes(tenant)
    assert (_kinds(out)[DISPUTE]["total"], out["entries"]) == (0, [])


def test_a_dispute_recorded_as_both_standing_is_not_listed(tenant: _Tenant) -> None:
    """Fails when a name whose definitions declare different teams is listed, when a
    pair an admin allowed is listed, or when an edit to an allowed definition does not
    list its name again."""
    _define(tenant, "definition/churn-sales", {"term": "Churn", "body": "Cancelled."} | SALES)
    _define(tenant, "definition/churn-support", {"term": "Churn", "body": "Went quiet."} | SUPPORT)
    _define(tenant, "definition/active-user", THIRTY)
    _define(tenant, "definition/active-user-finance", NINETY)
    out = _disputes(tenant)
    assert [(e["target_key"], e["state"]) for e in out["entries"]] == [("active user", "suspected")]

    plain, finance = _claims(tenant, "active user").values()
    allowed = tenant.call(
        "conflicts.resolve",
        {
            "memory_id": plain["memory_id"],
            "peer_id": finance["memory_id"],
            "decision": "allow",
            "reason": "finance counts a longer window",
            "approved_sha256": plain["content_sha256"],
            "peer_approved_sha256": finance["content_sha256"],
        },
    )
    assert allowed["resolved"] is True
    states = {
        d["names"][0]: d["state"] for d in tenant.call("memory.definitions.disputes")["disputes"]
    }
    assert states == {"active user": "allowed", "churn": "alternatives"}
    out = _disputes(tenant)
    assert (_kinds(out)[DISPUTE]["total"], out["entries"]) == (0, [])

    # The decision held for the two texts it was recorded on: an edit to either opens
    # the name again.
    _define(tenant, "definition/active-user-finance", {**NINETY, "body": "Signed in this week."})
    out = _disputes(tenant)
    assert [(e["target_key"], e["state"]) for e in out["entries"]] == [("active user", "suspected")]
    assert _kinds(out)[DISPUTE]["total"] == 1


def test_a_viewer_lists_disputes_and_a_high_definition_is_never_named(tenant: _Tenant) -> None:
    """Fails when a viewer of the namespace is not listed the kind, or when a name held
    only by a definition labelled `high` reaches an entry."""
    _define(tenant, "definition/active-user", THIRTY)
    _define(tenant, "definition/active-user-finance", NINETY)
    # Two definitions of a name that only they hold, one labelled high: never compared.
    _define(tenant, "definition/door-code", {"term": "Door code", "body": "Ask the front desk."})
    vault = {"term": "door CODE", "body": "The door code is quartz-heron."}
    _define(tenant, "definition/door-code-vault", vault, sensitivity="high")
    viewer = tenant.token_for("viewer", "sa:reader")
    for token in (viewer, tenant.token):
        out = _disputes(tenant, token)
        assert [e["target_key"] for e in out["entries"]] == ["active user"]
        assert _kinds(out)[DISPUTE]["total"] == 1
        # The kind is every reader's: a viewer is withheld the skill drafts alone.
        assert all(n["kind"] != DISPUTE for n in out["not_listed"])
        assert "door" not in str(out).lower() and "quartz" not in str(out)


def test_a_namespace_at_the_dispute_reads_cap_answers_capped_inside_the_budget(
    tenant: _Tenant,
) -> None:
    """One definition more than the dispute read compares, sharing names two by two.
    Fails on an error status, on a kind that answers an exact total for definitions it
    did not all compare, or on a call slower than the op's budget."""
    tenant.definitions(settings.memory_shared_definitions_max + 1)
    took = []
    for _ in range(20):
        started = time.perf_counter()
        r = tenant.post("namespace.worklist", {"kinds": [DISPUTE]})
        took.append((time.perf_counter() - started) * 1000)
        assert r.status_code == 200, r.text
        out = r.json()
        kind = _kinds(out)[DISPUTE]
        assert (kind["capped"], out["not_listed"]) == (True, [])
        # A floor: the names compared inside the read's bounds, never more than the pairs.
        assert 1 <= kind["total"] <= settings.memory_shared_definitions_max // 2
        assert len(out["entries"]) == 10 and kind["truncated"] is True
        assert {e["state"] for e in out["entries"]} == {"suspected"}
    assert max(took) <= OP_BUDGETS_P99_MS["namespace.worklist"], sorted(took)


def _drafts(tenant: _Tenant, token: str = "", **body: Any) -> dict[str, Any]:
    out: dict[str, Any] = tenant.call("namespace.worklist", {"kinds": [DRAFT], **body}, token)
    return out


def test_an_open_skill_draft_is_listed_to_a_writer_and_leaves_when_decided(
    tenant: _Tenant,
) -> None:
    """Fails when either draft is not an entry with its revision for a writer, when an
    entry carries anything of the draft but its name, revision and save time, or when
    one is still listed after an admin published it and the other after an admin
    rejected it."""
    author = tenant.token_for("writer", "sa:skill-author")
    reviewer = tenant.mint(subject="reviewer@example.test", is_service_account=False)
    first, second = "deploy-notes", "rollback-notes"
    saved = {
        name: tenant.call("skill.save", {"files": folder(name, f"Body of {name}.")}, author)
        for name in (first, second)
    }
    # A second save over the open draft of one: the entry names the latest revision.
    saved[second] = tenant.call(
        "skill.save",
        {"files": folder(second, "A second cut."), "expected_revision": 1},
        author,
    )
    assert [saved[n]["revision"] for n in (first, second)] == [1, 2]

    out = _drafts(tenant, author)
    kind = _kinds(out)[DRAFT]
    assert (kind["total"], kind["truncated"], kind["capped"]) == (2, False, False)
    assert (kind["settle_op"], kind["settle_role"], kind["listing_role"]) == (
        "skill.decide",
        "admin",
        "writer",
    )
    # A writer reads every kind but the reports, the curator's drafted answers and the
    # suites whose draft cases wait, which an admin lists.
    assert out["items"] == []
    assert [(n["kind"], n["cause"]) for n in out["not_listed"]] == [
        (REPORT, "role"),
        (ANSWER, "role"),
        (SUITE, "role"),
    ]
    listed = {
        s["name"]: s["open_draft"]
        for s in tenant.call("skill.list", {"kind": "team", "state": "all"}, author)["skills"]
    }
    entries = {e["target_key"]: e for e in out["entries"]}
    assert set(entries) == {first, second}
    for name, entry in entries.items():
        waiting_since = entry.pop("waiting_since")
        assert entry == {
            "kind": DRAFT,
            "target_kind": "skill",
            "target_key": name,
            "agent": "-",
            "ref": name,
            "revision": saved[name]["revision"],
            "state": "draft",
            "label": name,
            **NO_STEWARD,
        }
        assert _since(waiting_since) == _since(listed[name]["saved_at"])
    # The oldest save first.
    assert [e["target_key"] for e in out["entries"]] == sorted(
        entries, key=lambda n: (_since(listed[n]["saved_at"]), n)
    )
    # No entry carries the draft's text, description, author or hash.
    served = str(out)
    for held in ("Body of", "A second cut", "How this team deploys", "skill-author"):
        assert held not in served, held
    assert all(s["content_sha256"] not in served for s in saved.values())

    published = tenant.post(
        "skill.decide",
        {
            "name": first,
            "decision": "publish",
            "revision": 1,
            "approved_sha256": saved[first]["content_sha256"],
        },
        reviewer,
    )
    assert published.status_code == 200, published.text
    out = _drafts(tenant, author)
    assert [(e["target_key"], e["revision"]) for e in out["entries"]] == [(second, 2)]
    rejected = tenant.post(
        "skill.decide",
        {"name": second, "decision": "reject", "revision": 2, "note": "not this cut"},
        reviewer,
    )
    assert rejected.status_code == 200, rejected.text
    out = _drafts(tenant, reviewer)
    assert (_kinds(out)[DRAFT]["total"], out["entries"], out["not_listed"]) == (0, [], [])


def test_a_viewer_gets_the_skill_draft_kind_in_not_listed(tenant: _Tenant) -> None:
    """Fails when a viewer gets a row in `kinds`, a total or an entry for a draft."""
    name = "deploy-notes"
    tenant.call("skill.save", {"files": folder(name)}, tenant.token_for("writer", "sa:author"))
    viewer = tenant.token_for("viewer", "sa:reader")
    for asked in ({}, {"kinds": [DRAFT]}, {"kinds": []}):
        out = tenant.call("namespace.worklist", asked, viewer)
        assert DRAFT not in _kinds(out)
        assert out["not_listed"] == [
            {"kind": REPORT, "cause": "role", "listing_role": "admin", "code": ""},
            {"kind": ANSWER, "cause": "role", "listing_role": "admin", "code": ""},
            {"kind": DRAFT, "cause": "role", "listing_role": "writer", "code": ""},
            {"kind": DOC_DRAFT, "cause": "role", "listing_role": "writer", "code": ""},
            {"kind": SUITE, "cause": "role", "listing_role": "admin", "code": ""},
            {"kind": CORRECTION, "cause": "role", "listing_role": "writer", "code": ""},
        ]
        assert out["entries"] == [] and name not in str(out)
    # The writer who saved it is listed it.
    assert [e["target_key"] for e in _drafts(tenant)["entries"]] == [name]


def test_a_published_skill_without_a_draft_is_not_listed(tenant: _Tenant) -> None:
    author = tenant.token_for("writer", "sa:skill-author")
    reviewer = tenant.mint(subject="reviewer@example.test", is_service_account=False)
    name = "deploy-notes"
    saved = tenant.call("skill.save", {"files": folder(name)}, author)
    decision = {"name": name, "decision": "publish", "revision": 1}
    tenant.call("skill.decide", {**decision, "approved_sha256": saved["content_sha256"]}, reviewer)
    out = _drafts(tenant, author)
    assert (_kinds(out)[DRAFT]["total"], out["entries"]) == (0, [])
    # A save over the published revision is a new draft, listed with its own revision.
    tenant.call(
        "skill.save", {"files": folder(name, "A second cut."), "expected_revision": 1}, author
    )
    assert [(e["target_key"], e["revision"]) for e in _drafts(tenant, author)["entries"]] == [
        (name, 2)
    ]


def test_the_oldest_skill_draft_is_listed_when_more_wait_than_the_limit(tenant: _Tenant) -> None:
    """Fails when the draft that waited longest is cut by the limit, or when a kind
    that holds more than it lists does not say so."""
    limit = 2
    # The oldest draft has the name that sorts last, and two share a save time.
    saved = {"zz-oldest": 0, "bb-same": 1, "aa-same": 1}
    for name, minutes in saved.items():
        tenant.skill_acts(name, 1, at=BASE_AT + timedelta(minutes=minutes))
    out = _drafts(tenant, limit=limit)
    assert [e["target_key"] for e in out["entries"]] == ["zz-oldest", "aa-same"]
    kind = _kinds(out)[DRAFT]
    assert (kind["total"], kind["truncated"]) == (limit + 1, True)
    whole = _drafts(tenant, limit=limit + 1)
    assert [e["target_key"] for e in whole["entries"]] == ["zz-oldest", "aa-same", "bb-same"]
    assert _kinds(whole)[DRAFT]["truncated"] is False


def test_a_draft_saved_during_the_read_never_fails_it(
    lone_tenant: _Tenant, control_plane_url: str, mint_test_token: Callable[..., str]
) -> None:
    """Fifty saves, one after another, while twenty reads run at once. Fails on a read
    or a save that is not answered 200, on a read where the kind is not listed, or on
    an entry that names a revision that was never a draft."""
    saves, readers, skills = 50, 20, 5
    tenant = lone_tenant
    # The saves and the reads share the namespace's `default` bucket: the operator's
    # override raises it on this namespace, which no other test holds.
    platform = mint_test_token(org="*", roles=["platform_admin"], subject="worklist-operator")
    raised = httpx.post(
        f"{control_plane_url}/v1/admin/ratelimit.set",
        json={"namespace": tenant.ns, "op_class": "default", "capacity": 2000, "rate": 200},
        headers={"Authorization": f"Bearer {platform}"},
        timeout=30.0,
    )
    assert raised.status_code == 200, raised.text
    overrides_adopted_sync()
    author = tenant.token_for("writer", "sa:skill-author")
    saving = threading.Event()

    def save() -> list[tuple[int, str, int]]:
        answered = []
        for n in range(saves):
            name, after = f"notes-{n % skills}", n // skills
            body = {"files": folder(name, f"Cut {n}."), "expected_revision": after}
            r = tenant.post("skill.save", body, author)
            answered.append((r.status_code, name, after + 1))
            saving.set()
        return answered

    def read() -> httpx.Response:
        return tenant.post("namespace.worklist", {"kinds": [DRAFT], "limit": 100}, author)

    with ThreadPoolExecutor(max_workers=readers + 1) as pool:
        writer = pool.submit(save)
        # The reads start once the first save landed, all at once, while the rest land.
        assert saving.wait(timeout=120)
        answers = [f.result() for f in [pool.submit(read) for _ in range(readers)]]
        saved = writer.result()
    assert [status for status, _, _ in saved] == [200] * saves
    assert [r.status_code for r in answers] == [200] * readers
    drafted = {(name, revision) for _, name, revision in saved}
    for r in answers:
        out = r.json()
        # No read failed: the kinds not listed are the three above a writer's role.
        assert [(n["kind"], n["cause"]) for n in out["not_listed"]] == [
            (REPORT, "role"),
            (ANSWER, "role"),
            (SUITE, "role"),
        ]
        assert 1 <= _kinds(out)[DRAFT]["total"] <= skills
        assert {(e["target_key"], e["revision"]) for e in out["entries"]} <= drafted
    # Once the saves are done each skill's last save is its draft.
    out = _drafts(tenant, author)
    assert {(e["target_key"], e["revision"]) for e in out["entries"]} == {
        (f"notes-{n}", saves // skills) for n in range(skills)
    }


def test_two_hundred_skills_with_twenty_revisions_answer_inside_the_budget(
    tenant: _Tenant,
) -> None:
    """4,000 acts of 200 skills, each skill's twentieth revision an open draft. Fails on
    an error status, on a count that is not every skill, or on a call slower than the
    op's budget."""
    skills, revisions = 200, 20
    tenant.skills(skills, revisions)
    took = []
    for _ in range(20):
        started = time.perf_counter()
        r = tenant.post("namespace.worklist", {"kinds": [DRAFT], "limit": 100})
        took.append((time.perf_counter() - started) * 1000)
        assert r.status_code == 200, r.text
        out = r.json()
        kind = _kinds(out)[DRAFT]
        assert (kind["total"], kind["truncated"], kind["capped"]) == (skills, True, False)
        assert {e["revision"] for e in out["entries"]} == {revisions}
        assert len(out["entries"]) == 100 and out["not_listed"] == []
    assert max(took) <= OP_BUDGETS_P99_MS["namespace.worklist"], sorted(took)


def _suite_drafts(tenant: _Tenant, token: str = "", **body: Any) -> dict[str, Any]:
    out: dict[str, Any] = tenant.call("namespace.worklist", {"kinds": [SUITE], **body}, token)
    return out


def _suite(name: str, key: str, cases: list[dict[str, Any]], expected: int = 0) -> dict[str, Any]:
    """A publish of the suite `name` covering the memory key `key`."""
    return {
        "suite": name,
        "expected_revision": expected,
        "memory_keys": [key],
        "memory_key_prefixes": [],
        "cases": cases,
    }


def test_a_suite_with_pending_drafts_is_listed_to_an_admin_until_they_are_taken_or_dismissed(
    tenant: _Tenant, mint_test_token: Callable[..., str]
) -> None:
    """Fails when the suite a writer's drafts were filed for is not one entry for an
    admin, when a suite with no draft is listed, when an entry carries a draft's id or a
    word of it, when a writer or a viewer learns the suite's name or a count, when a
    dismissed or a taken draft still counts, or when another namespace's admin is
    answered this one's suite."""
    writer = tenant.token_for("writer", "sa:agent")
    viewer = tenant.token_for("viewer", "sa:reader")
    case = {
        "case_id": "refund-window",
        "kind": "expect",
        "prompt": "How long is the refund window?",
        "expectation": "Thirty days from delivery.",
    }
    tenant.call("knowledge.suites.publish", _suite("billing", "billing/refunds", [case]))
    tenant.call("knowledge.suites.publish", _suite("shipping", "shipping/rates", [case]))
    drafted = {"memory_key": "billing/refunds", "case": SUITE_DRAFT}
    first = tenant.call("knowledge.suites.add_draft", drafted, writer)["case_id"]
    second = tenant.call("knowledge.suites.add_draft", drafted, writer)["case_id"]

    out = _suite_drafts(tenant)
    kind = _kinds(out)[SUITE]
    assert (kind["total"], kind["truncated"], kind["capped"]) == (1, False, False)
    assert (kind["settle_op"], kind["settle_role"], kind["listing_role"]) == (
        "knowledge.suites.publish",
        "admin",
        "admin",
    )
    (entry,) = out["entries"]
    waiting_since = entry.pop("waiting_since")
    assert entry == {
        "kind": SUITE,
        "target_kind": "suite",
        "target_key": "billing",
        "agent": "-",
        "ref": "billing",
        "revision": None,
        "state": "pending",
        "label": "2 draft cases",
        **NO_STEWARD,
    }
    # The suite waits since its oldest pending draft was filed.
    read = tenant.call("knowledge.suites.get", {"suite": "billing"})
    assert _since(waiting_since) == min(_since(d["drafted_at"]) for d in read["drafts"])
    # Neither draft id, no word of a draft, and not who filed it.
    served = json.dumps(out)
    for held in (first, second, "forty days", "thirty days from delivery", "sa:agent"):
        assert held not in served, held
    assert (out["items"], out["not_listed"], out["unknown_kinds"]) == ([], [], [])

    # A writer, the agent the suite grades, and a viewer get the kind's name and no more.
    for token in (writer, viewer):
        for asked in ({}, {"kinds": [SUITE]}, {"kinds": []}):
            below = tenant.call("namespace.worklist", asked, token)
            assert SUITE not in _kinds(below)
            assert (SUITE, "role", "admin", "") in [
                (n["kind"], n["cause"], n["listing_role"], n["code"]) for n in below["not_listed"]
            ]
            assert [e for e in below["entries"] if e["kind"] == SUITE] == []
            assert "billing" not in json.dumps(below["entries"] + below["not_listed"])

    # A dismissed draft leaves the count on the admin's next read.
    gone = tenant.call("knowledge.suites.dismiss_drafts", {"suite": "billing", "case_ids": [first]})
    assert gone["dismissed"] == 1
    out = _suite_drafts(tenant)
    assert [(e["ref"], e["label"]) for e in out["entries"]] == [("billing", "1 draft case")]
    # A publish that takes the other under its id leaves no suite waiting.
    taken = {**case, **SUITE_DRAFT, "case_id": second}
    tenant.call("knowledge.suites.publish", _suite("billing", "billing/refunds", [case, taken], 1))
    out = _suite_drafts(tenant)
    assert (_kinds(out)[SUITE]["total"], out["entries"], out["not_listed"]) == (0, [], [])

    # A new draft lists the suite again, and only to an admin of its own namespace.
    tenant.call("knowledge.suites.add_draft", drafted, writer)
    assert [e["ref"] for e in _suite_drafts(tenant)["entries"]] == ["billing"]
    elsewhere = "worklist-elsewhere"
    neighbour = mint_test_token(org=tenant.org, namespaces=[elsewhere], roles=["admin"])
    out = _suite_drafts(tenant, neighbour, namespace=elsewhere)
    assert (_kinds(out)[SUITE]["total"], out["entries"], out["not_listed"]) == (0, [], [])


def _suite_read_rows(org: str, ns: str, limit: int) -> tuple[int, int, int]:
    """The rows the read of the suites with pending drafts answers, and the rows and
    milliseconds its statement took."""
    from server.knowledge.store import suite_drafts

    answered, logged = _logged_read(
        "loom.knowledge_suite_drafts",
        lambda ch: suite_drafts.pending_suites(org, ns, limit=limit, ch=ch),
    )
    assert len(logged) == 1, "the suite read is one statement in the query log"
    return len(answered), int(logged[0]["read_rows"]), int(logged[0]["query_duration_ms"])


@pytest.mark.usefixtures("ch_target_required")
def test_two_hundred_suites_at_the_draft_ceiling_answer_inside_the_budget(
    tenant: _Tenant,
) -> None:
    """The most suites a namespace holds, each of 20 revisions and with the most pending
    drafts a suite takes: 4,000 revision rows and 40,000 draft rows. Fails on an error
    status, on a count that is not every suite, on a suite that is not labelled with its
    drafts, on a read that covers more than about the namespace's rows, or on a call
    slower than the op's budget."""
    suites, revisions, drafts = suite_rules.MAX_SUITES, 20, suite_rules.MAX_PENDING_DRAFTS
    tenant.suites(suites, revisions, drafts)
    took = []
    for _ in range(20):
        started = time.perf_counter()
        r = tenant.post("namespace.worklist", {"kinds": [SUITE], "limit": 100})
        took.append((time.perf_counter() - started) * 1000)
        assert r.status_code == 200, r.text
        out = r.json()
        kind = _kinds(out)[SUITE]
        assert (kind["total"], kind["truncated"], kind["capped"]) == (suites, True, False)
        # The suite whose drafts were filed first leads, and each names its own count.
        assert [e["ref"] for e in out["entries"]] == [f"suite-{n:03d}" for n in range(100)]
        assert {e["label"] for e in out["entries"]} == {f"{drafts} draft cases"}
        assert out["not_listed"] == []
    took.sort()
    median = took[len(took) // 2]
    answered, read_rows, statement_ms = _suite_read_rows(tenant.org, tenant.ns, 100)
    seeded = suites * (revisions + drafts)
    print(
        "\nworklist-suite-drafts "
        f"call p50={median:.0f}ms max={took[-1]:.0f}ms; statement read_rows={read_rows} "
        f"of {seeded} seeded in {statement_ms}ms"
    )
    assert answered == 100
    # The statement reads the namespace's key range of the two tables, whatever else
    # they hold: the rows seeded here and the granules at the range's ends.
    assert seeded <= read_rows < 2 * seeded, read_rows
    # Twenty calls of one caller: the slowest stands for the p99.
    assert took[-1] <= OP_BUDGETS_P99_MS["namespace.worklist"], took


def _open_reports(tenant: _Tenant, token: str = "", **body: Any) -> dict[str, Any]:
    out: dict[str, Any] = tenant.call("namespace.worklist", {"kinds": [REPORT], **body}, token)
    return out


def test_open_reports_are_listed_to_an_admin_oldest_first(tenant: _Tenant) -> None:
    """One report more than the limit, the oldest filed being the newest changed. Fails
    when the oldest is not listed, when the newest is, when `truncated` is false, when
    the order follows the last change, or when an entry carries a word of its report."""
    limit = 3
    ids = tenant.reports(limit + 1)
    out = _open_reports(tenant, limit=limit)
    kind = _kinds(out)[REPORT]
    assert (kind["total"], kind["truncated"], kind["capped"]) == (limit + 1, True, False)
    assert (kind["settle_op"], kind["settle_role"], kind["listing_role"]) == (
        "knowledge.reports.update",
        "admin",
        "admin",
    )
    assert (out["items"], out["not_listed"]) == ([], [])
    assert [e["ref"] for e in out["entries"]] == ids[:limit]
    for n, entry in enumerate(out["entries"]):
        waiting_since = entry.pop("waiting_since")
        assert entry == {
            "kind": REPORT,
            "target_kind": "memory",
            "target_key": f"policy/{n:04d}",
            "agent": "-",
            "ref": ids[n],
            "revision": None,
            "state": OPEN_STATES[n % len(OPEN_STATES)],
            "label": "incorrect",
            # The reported key has no assignment.
            **NO_STEWARD,
        }
        # Since the report was filed, not since it last changed.
        assert _since(waiting_since) == BASE_AT + timedelta(seconds=n)
    served = str(out)
    assert not [word for word in REPORT_WORDS if word in served]
    # Counted only, no report is listed.
    counted = tenant.worklist(kinds=[], limit=limit)
    assert (_totals(counted)[REPORT], counted["entries"]) == (limit + 1, [])
    whole = _open_reports(tenant, limit=limit + 1)
    assert [e["ref"] for e in whole["entries"]] == ids
    assert _kinds(whole)[REPORT]["truncated"] is False


def test_a_writer_and_a_viewer_get_the_report_kind_in_not_listed(tenant: _Tenant) -> None:
    """Fails when a caller below admin gets a total, an entry, a report id or a reported
    key anywhere in the answer, or when a reporter no longer reads their own report."""
    writer = tenant.token_for("writer", "sa:reporter")
    ids = tenant.reports(2)
    filed = tenant.call(
        "knowledge.reports.submit", {"kind": "missing", "problem": "No refund policy."}, writer
    )["report_id"]
    withheld = {"kind": REPORT, "cause": "role", "listing_role": "admin", "code": ""}
    for token in (writer, tenant.token_for("viewer", "sa:reader")):
        for asked in ({}, {"kinds": [REPORT]}, {"kinds": []}):
            out = tenant.call("namespace.worklist", asked, token)
            assert REPORT not in _kinds(out)
            assert withheld in out["not_listed"]
            assert out["entries"] == []
            served = str(out)
            assert not [held for held in (*ids, filed, "policy/0", "refund") if held in served]
    # The reporter reads their own report through the report operations.
    got = tenant.call("knowledge.reports.get", {"report_id": filed}, writer)
    assert got["found"] is True and got["report"]["report_id"] == filed
    # An admin is listed all three.
    out = _open_reports(tenant)
    assert _kinds(out)[REPORT]["total"] == 3 and out["not_listed"] == []
    assert {e["ref"] for e in out["entries"]} == {*ids, filed}


def test_a_resolved_or_dismissed_report_leaves_the_list(tenant: _Tenant) -> None:
    """Three reports of missing knowledge filed through the operation. Fails when the
    one an admin resolved or the one an admin dismissed is still counted or listed, or
    when the one an admin took is not."""
    resolved, dismissed, taken = (
        tenant.call("knowledge.reports.submit", {"kind": "missing", "problem": f"No {what}."})[
            "report_id"
        ]
        for what in ("refund policy", "returns policy", "pricing page")
    )
    out = _open_reports(tenant)
    assert [(e["ref"], e["target_kind"], e["target_key"], e["state"]) for e in out["entries"]] == [
        (report_id, "report", "", "open") for report_id in (resolved, dismissed, taken)
    ]
    assert {e["label"] for e in out["entries"]} == {"missing"}
    tenant.remember("policy/refunds", "Refunds are paid within 14 days.")
    for report_id, change in (
        (
            resolved,
            {
                "action": "resolve",
                "resolution_kind": "memory",
                "resolution_key": "policy/refunds",
                "resolution_agent": "bot",
            },
        ),
        (dismissed, {"action": "dismiss", "reason": "The returns policy is on the wiki."}),
        (taken, {"action": "take"}),
    ):
        tenant.call("knowledge.reports.update", {"report_id": report_id, **change})
    out = _open_reports(tenant)
    assert _kinds(out)[REPORT]["total"] == 1
    assert [(e["ref"], e["state"]) for e in out["entries"]] == [(taken, "taken")]
    tenant.call(
        "knowledge.reports.update",
        {"report_id": taken, "action": "dismiss", "reason": "Not ours to write."},
    )
    out = _open_reports(tenant)
    assert (_kinds(out)[REPORT]["total"], out["entries"], out["not_listed"]) == (0, [], [])


def test_a_report_on_a_mirrored_document_names_no_address(tenant: _Tenant) -> None:
    """Fails when the address of a mirrored copy, or of a document the namespace does
    not hold, is anywhere in the answer, or when the address of a document the namespace
    holds is not named."""
    held, never_held, mirrored = "wiki://runbook", "wiki://never-held", "drive://plan"
    tenant.call("knowledge.add", {"source_uri": held, "content": "Restart the worker."})
    document = {"target_kind": "document"}
    (own,) = tenant.reports(1, **document, target_key=held, target_copy="")
    (gone,) = tenant.reports(1, **document, target_key=never_held, target_copy="")
    copy = f"acl-0123456789abcdef01234567/{uuid.uuid4()}"
    (copied,) = tenant.reports(1, **document, target_key=mirrored, target_copy=copy)
    # A mirrored copy at the address of a document the namespace holds.
    (shadow,) = tenant.reports(1, **document, target_key=held, target_copy=copy)
    out = _open_reports(tenant)
    assert _kinds(out)[REPORT]["total"] == 4
    named = {e["ref"]: (e["target_kind"], e["target_key"]) for e in out["entries"]}
    assert named == {
        own: ("document", held),
        gone: ("document", ""),
        copied: ("document", ""),
        shadow: ("document", ""),
    }
    served = str(out)
    assert not [held_back for held_back in (never_held, mirrored, copy) if held_back in served]


def test_reports_filed_and_resolved_during_the_read_never_fail_it(
    lone_tenant: _Tenant, control_plane_url: str, mint_test_token: Callable[..., str]
) -> None:
    """Fifty reports filed, each then taken or dismissed, one call after another, while
    twenty reads run at once. Fails on a call that is not answered 200, on a read where
    the kind is not listed, or on an entry in a final state or of a report never filed."""
    filings, readers = 50, 20
    tenant = lone_tenant
    # The reads draw from the namespace's `default` bucket and the report writes from
    # its `knowledge.add` bucket: the operator's override raises both on this namespace,
    # which no other test holds. A report write also draws from the org's `knowledge.add`
    # bucket, whose default does not cover a hundred writes on a fast host: the override
    # raises that one bucket on the org, which is this tenant's alone.
    platform = mint_test_token(org="*", roles=["platform_admin"], subject="worklist-operator")
    for scope, op_class in (
        ({"namespace": tenant.ns}, "default"),
        ({"namespace": tenant.ns}, "knowledge.add"),
        ({"org": tenant.org}, "knowledge.add"),
    ):
        raised = httpx.post(
            f"{control_plane_url}/v1/admin/ratelimit.set",
            json={**scope, "op_class": op_class, "capacity": 2000, "rate": 200},
            headers={"Authorization": f"Bearer {platform}"},
            timeout=30.0,
        )
        assert raised.status_code == 200, raised.text
    overrides_adopted_sync()
    dismissed = threading.Event()

    def write() -> tuple[list[int], dict[str, str]]:
        """Each call's status, and each filed report's last state."""
        statuses, states = [], {}
        for n in range(filings):
            body = {"kind": "missing", "problem": f"No page on topic {n}."}
            filed = tenant.post("knowledge.reports.submit", body)
            statuses.append(filed.status_code)
            if filed.status_code != 200:
                continue
            report_id = filed.json()["report_id"]
            change = (
                {"action": "dismiss", "reason": "Out of scope."} if n % 2 else {"action": "take"}
            )
            changed = tenant.post("knowledge.reports.update", {"report_id": report_id, **change})
            statuses.append(changed.status_code)
            states[report_id] = "dismissed" if n % 2 else "taken"
            if n % 2:
                dismissed.set()
        return statuses, states

    def read() -> httpx.Response:
        return tenant.post("namespace.worklist", {"kinds": [REPORT], "limit": 100})

    with ThreadPoolExecutor(max_workers=readers + 1) as pool:
        writer = pool.submit(write)
        # The reads start once a report is dismissed, all at once, while the rest land:
        # each read finds a report in a final state in the table.
        assert dismissed.wait(timeout=120)
        answers = [f.result() for f in [pool.submit(read) for _ in range(readers)]]
        statuses, states = writer.result()
    assert statuses == [200] * (2 * filings)
    assert [r.status_code for r in answers] == [200] * readers
    for r in answers:
        out = r.json()
        assert out["not_listed"] == []
        assert 0 <= _kinds(out)[REPORT]["total"] <= filings
        assert not [e for e in out["entries"] if e["state"] in FINAL_STATES], out["entries"]
        assert {e["state"] for e in out["entries"]} <= set(OPEN_STATES)
    # Once the writes are done the taken reports are the ones that wait.
    out = _open_reports(tenant, limit=100)
    taken = {report_id for report_id, state in states.items() if state == "taken"}
    assert {e["ref"] for e in out["entries"]} == taken
    assert (_kinds(out)[REPORT]["total"], {e["state"] for e in out["entries"]}) == (
        filings // 2,
        {"taken"},
    )


def _search(tenant: _Tenant, query: str, *, run: str = "", **extra: Any) -> list[str]:
    """The keys one `memory.search` by the agent `bot` returned, read under `run`."""
    headers = {"Authorization": f"Bearer {tenant.token}"}
    if run:
        headers["X-Loom-Run-Id"] = run
    body = {"org": tenant.org, "namespace": tenant.ns, "agent": "bot", "query": query, "top_k": 1}
    r = tenant.http.post("/v1/memory.search", json={**body, **extra}, headers=headers)
    assert r.status_code == 200, r.text[:400]
    return [h["memory_key"] for h in r.json()["results"]]


def _run(tenant: _Tenant, run_id: str, *, grade: str = "", ns: str = "", token: str = "") -> None:
    """Open and close a run under `run_id`, in the tenant's namespace or in `ns`, and
    grade it when `grade` is given."""
    scope = {"namespace": ns} if ns else {}
    calls: list[tuple[str, dict[str, Any]]] = [
        ("run.begin", {"agent": "bot", "goal": "answer a billing question"}),
        ("run.complete", {"status": "completed"}),
    ]
    if grade:
        calls.append(("run.grade", {"grade": grade, "source": "ci"}))
    for op, body in calls:
        tenant.call(op, {"run_id": run_id, **scope, **body}, token)


def _receipts(tenant: _Tenant, key: str) -> tuple[int, int]:
    """The receipts the record holds of a memory key, and the run labels among them."""
    rows = tenant.ch.query(
        "SELECT count(), uniqExactIf(run_id, run_id != '-') FROM loom.read_receipts"
        " WHERE org = {org:String} AND namespace = {ns:String} AND kind = 'memory'"
        " AND item_key = {key:String}",
        parameters={"org": tenant.org, "ns": tenant.ns, "key": key},
    ).result_rows
    return int(rows[0][0]), int(rows[0][1])


RUN_FIELDS = ("runs", "runs_examined", "runs_readable", "grades", "runs_sampled")


def test_three_runs_one_passed_one_failed_one_ungraded_are_counted_apart(tenant: _Tenant) -> None:
    """Fails unless the key's runs are the three runs it was served to, a read under no
    run and a dashboard read under a run of its own left out, each run's grade is counted
    once, and the served, used and harm numbers are what they were before the grades."""
    key, text = "billing/export", "the billing export is regenerated on the first of each month"
    mid = tenant.remember(key, text)["memory_id"]
    # One read under no run.
    tenant.read_until_served(key, text, mid)
    tag = uuid.uuid4().hex[:8]
    runs = {grade: f"run-{grade or 'ungraded'}-{tag}" for grade in ("pass", "fail", "")}
    for run_id in runs.values():
        tenant.call("run.begin", {"run_id": run_id, "agent": "bot", "goal": "answer"})
        assert _search(tenant, text, run=run_id) == [key]
        tenant.call("run.complete", {"run_id": run_id, "status": "completed"})
    # The dashboard looks at the row under a run label of its own.
    assert _search(tenant, text, run=f"run-inspect-{tag}", consumer="loom-ui") == [key]
    wait_until(lambda: _receipts(tenant, key) == (5, 4), description="five receipts land")
    wait_until(lambda: tenant.served_total(mid) == 4, description="four served reads land")
    at = datetime.now(UTC).replace(microsecond=0)
    tenant.ch.insert(
        "loom.memory_usage_totals",
        [[mid, tenant.org, NS, 0, 0, 1, 1, at, at]],
        column_names=[
            "memory_id",
            "org",
            "namespace",
            "evidence_count",
            "recall_count",
            "used_count",
            "harm_count",
            "last_recalled_at",
            "bumped_at",
        ],
    )
    tenant.mark(key, "conflicted")

    out = tenant.worklist()
    [before] = _items(out, "conflict")
    assert (out["runs_evidence"], out["served_total"]) == ("recorded", 4)
    assert [before[f] for f in RUN_FIELDS] == [
        3,
        3,
        3,
        {"pass": 0, "fail": 0, "ungraded": 3},
        False,
    ]
    assert (before["served_count"], before["used_count"], before["harm_count"]) == (4, 1, 1)

    for grade in ("pass", "fail"):
        tenant.call("run.grade", {"run_id": runs[grade], "grade": grade, "source": "ci"})
    out = tenant.worklist()
    [after] = _items(out, "conflict")
    assert after["runs"] == 3
    assert after["grades"] == {"pass": 1, "fail": 1, "ungraded": 1}
    counts = ("served_count", "served_agents", "last_served_at", "used_count", "harm_count")
    assert {f: after[f] for f in counts} == {f: before[f] for f in counts}
    # The answer holds counts only: no run is named.
    assert tag not in json.dumps(out)


def test_a_run_stored_in_another_namespace_takes_no_grade(tenant: _Tenant) -> None:
    """Fails unless a run whose row is in another namespace is examined and not
    readable, takes no grade, and is named nowhere in the answer."""
    key = "deploy/window"
    tenant.row(key, "conflicted")
    tenant.run_receipts([key], 2)
    other = f"elsewhere-{uuid.uuid4().hex[:8]}"
    elsewhere = tenant._mint(org=tenant.org, namespaces=[other], roles=["writer"])
    _run(tenant, "run-0", grade="pass")
    # The other run was served the key from this namespace and is stored, and failed,
    # in a namespace this call does not address.
    _run(tenant, "run-1", grade="fail", ns=other, token=elsewhere)
    out = tenant.worklist()
    [item] = _items(out, "conflict")
    assert [item[f] for f in RUN_FIELDS] == [
        2,
        2,
        1,
        {"pass": 1, "fail": 0, "ungraded": 0},
        False,
    ]
    assert item["runs_readable"] < item["runs_examined"]
    said = json.dumps(out)
    assert "run-0" not in said and "run-1" not in said and other not in said


def _conflicted(ch: Any, team: _Team, key: str) -> None:
    """A newer version of the team's row under `key`, marked as conflicted."""
    ch.command(
        "INSERT INTO loom.memory SELECT * REPLACE ('conflicted' AS status, "
        "version + 1 AS version) FROM loom.memory FINAL "
        "WHERE org = {org:String} AND namespace = {ns:String} AND memory_key = {key:String}",
        parameters={"org": team.org, "ns": team.ns, "key": key},
    )


BO = "bo@example.com"


def test_an_item_names_its_steward_and_the_one_who_should_act(
    control_plane_url: str, mint_test_token: Callable[..., str], ch_client: Any
) -> None:
    """Fails unless a waiting row and its review entry name the assigned steward, what
    keeps it from acting once its grant is revoked, and the fallback steward as the one
    who should act; and unless a row with no assignment names nobody."""
    team = _Team(control_plane_url, mint_test_token, "worklist-steward")
    assigned, plain = "glossary/sla", "glossary/slo"
    for key in (assigned, plain):
        team.remember(key)
        _conflicted(ch_client, team, key)
    for person in (ANA, BO):
        team.grant(person)
    team.assign(assigned, steward=ANA, review_every_days=90)
    team.call("stewardship.assign", target_kind="namespace", steward=BO)

    def stewards(row: dict[str, Any]) -> tuple[Any, Any, Any]:
        return row["steward"], row["responsible"], row["steward_problem"]

    out = team.call("namespace.worklist")
    by_key = {i["memory_key"]: i for i in _items(out, "conflict")}
    assert stewards(by_key[assigned]) == (ANA, ANA, "")
    assert stewards(by_key[plain]) == ("", "", "")

    team.call("grants.revoke", subject=ANA)
    # Every viewer of the namespace reads the stewards, as `stewardship.list` serves them.
    viewer = mint_test_token(org=team.org, namespaces=[team.ns], roles=["viewer"], subject="reader")
    out = team.call("namespace.worklist", viewer)
    by_key = {i["memory_key"]: i for i in _items(out, "conflict")}
    assert stewards(by_key[assigned]) == (ANA, BO, "steward_no_grant")
    assert stewards(by_key[plain]) == ("", "", "")
    [entry] = [e for e in out["entries"] if e["kind"] == REVIEW]
    assert (entry["target_key"], stewards(entry)) == (assigned, (ANA, BO, "steward_no_grant"))
    listed = team.item(assigned)
    assert stewards(by_key[assigned]) == (
        listed["steward"],
        listed["responsible"],
        listed["problem"],
    )


def test_the_answer_names_the_fallback_steward(
    control_plane_url: str, mint_test_token: Callable[..., str]
) -> None:
    """Fails unless the answer names the namespace's fallback steward, with an empty
    problem while it can act and the problem's word once it cannot, on a namespace
    where nothing waits."""
    team = _Team(control_plane_url, mint_test_token, "worklist-fallback")
    out = team.call("namespace.worklist")
    assert (out["fallback_steward"], out["fallback_problem"]) == ("", "")
    team.grant(BO)
    team.call("stewardship.assign", target_kind="namespace", steward=BO)
    out = team.call("namespace.worklist")
    assert (out["fallback_steward"], out["fallback_problem"]) == (BO, "")
    assert (out["items"], out["entries"]) == ([], [])
    team.call("grants.revoke", subject=BO)
    out = team.call("namespace.worklist")
    assert (out["fallback_steward"], out["fallback_problem"]) == (BO, "steward_no_grant")
    listed = team.call("stewardship.list")
    assert (listed["fallback_steward"], listed["fallback_problem"]) == (BO, "steward_no_grant")


def test_served_total_is_the_namespaces_reads_in_the_window(tenant: _Tenant) -> None:
    """Fails unless `served_total` is the sum of the daily served rows over the window,
    of listed and unlisted keys alike, a read older than the window left out."""
    listed = tenant.row("deploy/window", "conflicted")
    unlisted = tenant.row("backup/schedule", "active")
    today = datetime.now(UTC).date()
    tenant.served(listed, 3)
    tenant.served(unlisted, 5, agent="s")
    tenant.served(unlisted, 2, day=today - timedelta(days=6))
    # The seventh day before today is outside a window of seven days, today included.
    tenant.served(unlisted, 6, day=today - timedelta(days=7))
    tenant.served(listed, 9, day=today - timedelta(days=40))
    out = tenant.worklist(window_days=7)
    [item] = _items(out, "conflict")
    assert (item["served_count"], out["served_total"], out["served_recorded"]) == (3, 10, True)
    in_window = tenant.ch.query(
        "SELECT sum(served) FROM loom.memory_served_daily WHERE org = {org:String}"
        " AND namespace = {ns:String} AND day > {since:Date}",
        parameters={"org": tenant.org, "ns": tenant.ns, "since": today - timedelta(days=7)},
    ).result_rows[0][0]
    assert out["served_total"] == int(in_window)
    assert tenant.worklist(window_days=90)["served_total"] == 25


# What the stress test seeds: the receipts of the listed keys and of the namespace's
# other keys, which the run read must not reach.
_HOT_KEYS, _HOT_RUNS, _HOT_PER_RUN = 100, RUNS_EXAMINED + 10, 40
_COLD_RECEIPTS = 1_000_000 - _HOT_KEYS * _HOT_RUNS * _HOT_PER_RUN


def _logged_read[T](
    table: str, read: Callable[[Any], Awaitable[T]]
) -> tuple[T, list[dict[str, Any]]]:
    """What `read` answers on a client of its own, and the `read_rows` and
    `query_duration_ms` of each statement it ran on `table`, by `system.query_log`."""
    from server.core.ch import CHClient, set_query_tag

    async def measured() -> tuple[T, list[dict[str, Any]]]:
        ch = CHClient()
        await ch.connect()
        tag = f"it.worklist_read.{uuid.uuid4().hex[:8]}"
        set_query_tag(tag)
        try:
            answered = await read(ch)
            await ch.execute("SYSTEM FLUSH LOGS query_log")
            logged = await ch.query_all(
                """
                SELECT read_rows, query_duration_ms
                FROM system.query_log
                WHERE type = 'QueryFinish' AND has(tables, {table:String})
                  AND (log_comment = {tag:String} OR startsWith(log_comment, {tag_sp:String}))
                """,
                # A statement digest may follow the tag.
                params={"table": table, "tag": tag, "tag_sp": f"{tag} "},
            )
        finally:
            set_query_tag("")
            await ch.disconnect()
        return answered, logged

    return asyncio.run(measured())


def _run_read_rows(org: str, ns: str, keys: list[str], since: datetime) -> tuple[int, int]:
    """The rows the run read answers for `keys`, and the rows its statements read."""
    from server.memory.store import receipt_reads

    answered, logged = _logged_read(
        "loom.read_receipts",
        lambda ch: receipt_reads.runs_behind_keys(
            org, ns, keys, since=since, examined=RUNS_EXAMINED, ch=ch
        ),
    )
    assert logged, "the run read is not in the query log"
    return len(answered), sum(int(q["read_rows"]) for q in logged)


@pytest.mark.usefixtures("ch_target_required")
def test_a_hundred_keys_over_ninety_days_of_receipts_answer_inside_the_budget(
    lone_tenant: _Tenant,
) -> None:
    """One million receipts of one namespace over 85 days: 100 listed keys served to 60
    runs each, the rest of other keys. Fails on an error status, on a run count that is
    not exact, on a call above the op's budget, or when the run read reads as many
    rows as the namespace's receipts."""
    tenant = lone_tenant
    keys = [f"hot/key-{n:03d}" for n in range(_HOT_KEYS)]
    at = BASE_AT
    tenant.ch.insert(
        "loom.memory",
        [
            [tenant.org, tenant.ns, "bot", "-", "-", key, "semantic", "v", 1, at, at, mid, status]
            for key, mid, status in ((k, str(uuid.uuid4()), "conflicted") for k in keys)
        ],
        column_names=[
            "org",
            "namespace",
            "agent",
            "user_id",
            "session_id",
            "memory_key",
            "memory_type",
            "value",
            "version",
            "created_at",
            "updated_at",
            "memory_id",
            "status",
        ],
    )
    params = {"org": tenant.org, "ns": tenant.ns, "keys": keys, "n": _HOT_KEYS}
    spread = "now() - 60 - (number * 7919) % (85 * 86400)"
    tenant.ch.command(
        f"""
        INSERT INTO loom.read_receipts
            (ts, org, namespace, kind, item_key, operation, run_id, actor)
        SELECT {spread}, {{org:String}}, {{ns:String}}, 'memory',
               {{keys:Array(String)}}[1 + number % {{n:UInt32}}], 'memory.search',
               concat('run-', toString(intDiv(number, {{n:UInt32}}) % {_HOT_RUNS})), 'sa:reader'
        FROM numbers({_HOT_KEYS * _HOT_RUNS * _HOT_PER_RUN})
        """,
        parameters=params,
    )
    # The other keys sort on both sides of the listed ones.
    tenant.ch.command(
        f"""
        INSERT INTO loom.read_receipts
            (ts, org, namespace, kind, item_key, operation, run_id, actor)
        SELECT {spread}, {{org:String}}, {{ns:String}}, 'memory',
               concat(if(number % 2 = 0, 'cold/', 'warm/'), 'item-', toString(number % 5000)),
               'memory.search', concat('other-', toString(number % 300)), 'sa:reader'
        FROM numbers({_COLD_RECEIPTS})
        """,
        parameters=params,
    )
    tenant.graded_runs(_HOT_RUNS)

    took = []
    for _ in range(5):
        started = time.perf_counter()
        r = tenant.post("namespace.worklist", {"kinds": ["conflict"], "limit": 100})
        took.append((time.perf_counter() - started) * 1000)
        assert r.status_code == 200, r.text
        out = r.json()
        assert (out["runs_evidence"], len(out["items"])) == ("recorded", _HOT_KEYS)
        for item in out["items"]:
            assert (item["runs"], item["runs_examined"], item["runs_readable"]) == (
                _HOT_RUNS,
                RUNS_EXAMINED,
                RUNS_EXAMINED,
            ), item
            assert item["runs_sampled"] is True
            assert sum(item["grades"].values()) == RUNS_EXAMINED
    took.sort()
    since = datetime.now(UTC).replace(tzinfo=None, microsecond=0) - timedelta(days=90)
    answered, read_rows = _run_read_rows(tenant.org, tenant.ns, keys, since)
    print(
        f"\nworklist-runs p50={took[len(took) // 2]:.0f}ms max={took[-1]:.0f}ms "
        f"read_rows={read_rows} of 1,000,000 receipts"
    )
    assert answered == _HOT_KEYS
    # The listed keys' ranges, never the namespace's receipts.
    assert read_rows < 1_000_000, read_rows
    budget = OP_BUDGETS_P99_MS["namespace.worklist"]
    # Five calls of one caller: the slowest stands for the p99.
    assert took[-1] <= budget, took


def test_run_rows_deleted_during_the_read_never_fail_it(tenant: _Tenant) -> None:
    """Twenty reads while the run rows of the listed keys are deleted. Fails on an error
    status, on run numbers that were not read, on a grade total that is not the readable
    runs, or when a deleted run still counts as readable once the deletes are done."""
    keys, runs, readers = [f"served/{n}" for n in range(10)], 30, 20
    for key in keys:
        tenant.row(key, "conflicted")
    tenant.run_receipts(keys, runs)
    tenant.graded_runs(runs)
    deleting = threading.Event()

    def delete() -> None:
        for start in range(0, runs, 5):
            gone = [f"run-{n}" for n in range(start, start + 5)]
            deadline = time.monotonic() + 120
            while True:
                try:
                    tenant.ch.command(
                        "DELETE FROM loom.agent_runs WHERE org = {org:String}"
                        " AND namespace = {ns:String} AND run_id IN {runs:Array(String)}",
                        parameters={"org": tenant.org, "ns": tenant.ns, "runs": gone},
                    )
                    break
                except Exception:  # noqa: BLE001 — a merge beside the delete refuses it; retry
                    assert time.monotonic() < deadline, "the delete was refused for two minutes"
            deleting.set()

    def read() -> httpx.Response:
        return tenant.post("namespace.worklist", {"kinds": ["conflict"]})

    with ThreadPoolExecutor(max_workers=readers + 1) as pool:
        deleter = pool.submit(delete)
        # The reads start once the first run rows are gone, while the rest are deleted.
        assert deleting.wait(timeout=120)
        answers = [f.result() for f in [pool.submit(read) for _ in range(readers)]]
        deleter.result()
    assert [r.status_code for r in answers] == [200] * readers
    for r in [*answers, read()]:
        out = r.json()
        assert (out["runs_evidence"], len(out["items"])) == ("recorded", len(keys))
        for item in out["items"]:
            # A deleted run is still a run the key was served to, and is examined.
            assert (item["runs"], item["runs_examined"]) == (runs, runs), item
            assert 0 <= item["runs_readable"] <= runs - 5
            assert sum(item["grades"].values()) == item["runs_readable"], item
    # Once the deletes are done no run is readable and none has a grade.
    for item in read().json()["items"]:
        assert (item["runs_readable"], item["grades"]) == (
            0,
            {"pass": 0, "fail": 0, "ungraded": 0},
        )


# ---------------------------------------------------------------- changed evidence

ANNUAL = "An annual plan is refunded within thirty days of the day it was bought."
ROTA_DOC = "kb://oncall.md"
ROTA_TEXT = "The on-call rota is handed to the next engineer every Thursday at noon."
HANDOVER = "The on-call engineer changes on Thursdays at noon."


def _changed(tenant: _Tenant, token: str = "", **body: Any) -> dict[str, Any]:
    out: dict[str, Any] = tenant.call("namespace.worklist", {"kinds": [CHANGED], **body}, token)
    return out


def _document(tenant: _Tenant, uri: str, content: str, **more: Any) -> None:
    """Write the shared document at `uri`: its first text, or other text over it."""
    tenant.call("knowledge.add", {"source_uri": uri, "content": content, **more})


def _cited(tenant: _Tenant, key: str, value: str, uri: str, quote: str) -> str:
    """A served fact that an accepted proposal wrote with a citation that quotes the
    document at `uri` as it stands; the fact's id."""
    ((revision,),) = tenant.ch.query(
        "SELECT revision FROM loom.documents FINAL WHERE org = {org:String} "
        "AND namespace = {ns:String} AND source_uri = {uri:String}",
        parameters={"org": tenant.org, "ns": tenant.ns, "uri": uri},
    ).result_rows
    proposed = tenant.call(
        "memory.set",
        {
            "agent": "bot",
            "memory_key": key,
            "value": value,
            "proposed": True,
            "citations": [{"ref": {"key": uri, "version": revision}, "quote": quote}],
        },
    )
    assert proposed["status"] == "proposed", proposed
    # A person accepts: an acceptance by a service account is refused.
    reviewer = tenant.mint(subject="reviewer@example.test", is_service_account=False)
    (proposal,) = tenant.call("memory.proposals", {"memory_keys": [key]}, reviewer)["proposals"]
    decided = tenant.call(
        "memory.proposal_decide",
        {
            "memory_keys": [key],
            "decision": "accept",
            "approved_sha256": {key: proposal["content_sha256"]},
        },
        reviewer,
    )
    assert decided["decided"] == 1, decided
    return str(proposal["memory_id"])


def test_a_fact_citing_a_replaced_revision_is_listed_as_source_changed(tenant: _Tenant) -> None:
    """Fails when a fact is not an item with that state once its document holds other
    text, when it is listed before, when an item names the document, or when a second
    such fact that was served is not listed before one that was not."""
    _document(tenant, CITED_DOC, CITED_TEXT)
    _document(tenant, ROTA_DOC, ROTA_TEXT)
    unserved = _cited(tenant, "refunds/annual", ANNUAL, CITED_DOC, CITED_TEXT)
    served = _cited(tenant, "oncall/handover", HANDOVER, ROTA_DOC, ROTA_TEXT)
    out = _changed(tenant)
    assert (_kinds(out)[CHANGED]["total"], out["items"]) == (0, [])

    _document(tenant, CITED_DOC, OTHER_TEXT)
    _document(tenant, ROTA_DOC, "The on-call rota is handed over every Monday morning.")
    tenant.served(served, 4)
    out = _changed(tenant)
    kind = _kinds(out)[CHANGED]
    assert (kind["total"], kind["truncated"], kind["capped"]) == (2, False, False)
    assert (kind["settle_op"], kind["settle_role"], kind["listing_role"]) == (
        "memory.update_by_id",
        "writer",
        "viewer",
    )
    listed = [
        (i["kind"], i["memory_key"], i["memory_id"], i["state"], i["served_count"])
        for i in out["items"]
    ]
    assert listed == [
        (CHANGED, "oncall/handover", served, "source_changed", 4),
        (CHANGED, "refunds/annual", unserved, "source_changed", 0),
    ]
    assert (out["entries"], out["not_listed"]) == ([], [])
    # An item names a memory row and no document: no address, text or hash of one.
    shown = str(out)
    for held in (CITED_DOC, ROTA_DOC, "fourteen days", "Monday morning", ANNUAL):
        assert held not in shown, held
    # Every reader of the namespace lists the kind.
    viewer = tenant.token_for("viewer", "sa:reader")
    assert [i["memory_id"] for i in _changed(tenant, viewer)["items"]] == [served, unserved]
    # Not named, the kind is counted and lists nothing; no other kind's item has a state.
    tenant.row("deploy/window", "conflicted")
    out = tenant.worklist(kinds=["conflict"])
    assert _totals(out)[CHANGED] == 2
    assert [(i["kind"], i["state"]) for i in out["items"]] == [("conflict", "")]


def test_a_fact_citing_a_deleted_document_is_listed_as_source_gone(tenant: _Tenant) -> None:
    """Fails when a fact whose cited document was deleted is not listed, or reads as
    changed."""
    _document(tenant, CITED_DOC, CITED_TEXT)
    fact = _cited(tenant, "refunds/annual", ANNUAL, CITED_DOC, CITED_TEXT)
    tenant.call("knowledge.delete", {"source_uri": CITED_DOC})
    out = _changed(tenant)
    assert [(i["memory_id"], i["memory_key"], i["state"]) for i in out["items"]] == [
        (fact, "refunds/annual", "source_gone")
    ]
    assert (_kinds(out)[CHANGED]["total"], _kinds(out)[CHANGED]["capped"]) == (1, False)
    assert CITED_DOC not in str(out)


def test_a_fact_citing_the_current_revision_is_not_listed(tenant: _Tenant) -> None:
    """Fails when a fact is listed while its document holds the title and text it cited,
    also after the same title and text were written again."""
    _document(tenant, CITED_DOC, CITED_TEXT, title="Refunds")
    _cited(tenant, "refunds/annual", ANNUAL, CITED_DOC, CITED_TEXT)
    out = tenant.worklist()
    assert (_totals(out)[CHANGED], _items(out, CHANGED), out["not_listed"]) == (0, [], [])
    # A later revision with the title and text the fact cited.
    _document(tenant, CITED_DOC, CITED_TEXT, title="Refunds")
    out = tenant.worklist()
    assert (_totals(out)[CHANGED], _items(out, CHANGED)) == (0, [])
    # Other text lists the fact, and the first text written back takes it off the list.
    _document(tenant, CITED_DOC, OTHER_TEXT, title="Refunds")
    assert [i["state"] for i in _changed(tenant)["items"]] == ["source_changed"]
    _document(tenant, CITED_DOC, CITED_TEXT, title="Refunds")
    out = _changed(tenant)
    assert (_totals(out)[CHANGED], out["items"]) == (0, [])


def test_changed_evidence_leaves_the_list_when_the_facts_text_is_saved(tenant: _Tenant) -> None:
    """Fails when a save of the unchanged text leaves the item listed, or when a save of
    the tags alone removes it."""
    _document(tenant, CITED_DOC, CITED_TEXT)
    fact = _cited(tenant, "refunds/annual", ANNUAL, CITED_DOC, CITED_TEXT)
    _document(tenant, CITED_DOC, OTHER_TEXT)
    assert [i["memory_id"] for i in _changed(tenant)["items"]] == [fact]

    tagged = tenant.call("memory.update_by_id", {"memory_id": fact, "tags": ["reviewed"]})
    assert tagged["updated"] is True
    out = _changed(tenant)
    assert [(i["memory_id"], i["state"]) for i in out["items"]] == [(fact, "source_changed")]

    saved = tenant.call("memory.update_by_id", {"memory_id": fact, "value": ANNUAL})
    assert saved["updated"] is True
    out = _changed(tenant)
    assert (_kinds(out)[CHANGED]["total"], out["items"], out["not_listed"]) == (0, [], [])


def test_more_citing_rows_than_the_scan_cap_answer_capped_inside_the_budget(
    tenant: _Tenant,
) -> None:
    """One hundred more facts that cite a changed document than the citing rule scans.
    Fails on an error status, on a kind that answers an exact total for facts it did not
    all judge, on a listed row that is not one of the newest seeded, or on a call slower
    than the op's budget."""
    _document(tenant, CITED_DOC, CITED_TEXT)
    keys = tenant.citing(SCAN_CAP + 100, CITED_DOC)
    took = []
    for _ in range(20):
        started = time.perf_counter()
        r = tenant.post("namespace.worklist", {"kinds": [CHANGED], "limit": 100})
        took.append((time.perf_counter() - started) * 1000)
        assert r.status_code == 200, r.text
        out = r.json()
        kind = _kinds(out)[CHANGED]
        assert (kind["capped"], kind["truncated"], out["not_listed"]) == (True, True, [])
        # A floor: the facts the scan judged, every one of them stale.
        assert kind["total"] == SCAN_CAP
        listed = [i["memory_key"] for i in out["items"]]
        # The scan reads the last written: the hundred oldest are outside it.
        assert len(listed) == 100 and set(listed) <= set(keys[100:])
        assert {i["state"] for i in out["items"]} == {"source_changed"}
    took.sort()
    median = took[len(took) // 2]
    print(f"\nworklist-citing-cap p50={median:.0f}ms max={took[-1]:.0f}ms")
    budget = OP_BUDGETS_P99_MS["namespace.worklist"]
    # Twenty calls of one caller: the slowest stands for the p99.
    assert took[-1] <= budget, took


# ---------------------------------------------------------------- the curator's drafts


def _answers(tenant: _Tenant, token: str = "", **body: Any) -> dict[str, Any]:
    out: dict[str, Any] = tenant.call("namespace.worklist", {"kinds": [ANSWER], **body}, token)
    return out


def test_a_pending_curator_draft_is_listed_to_an_admin_only(tenant: _Tenant) -> None:
    """Fails when the admin does not get the entry with its candidate id and key, when
    an entry carries a word of the draft, or when a writer or a viewer of the namespace
    gets a row in `kinds`, a total or an entry."""
    (cid,) = tenant.answer_drafts(1)
    key = "curator/gap/question-0000"
    out = _answers(tenant)
    kind = _kinds(out)[ANSWER]
    assert (kind["total"], kind["truncated"], kind["capped"]) == (1, False, False)
    assert (kind["settle_op"], kind["settle_role"], kind["listing_role"]) == (
        "learnings.review",
        "admin",
        "admin",
    )
    (entry,) = out["entries"]
    waiting_since = entry.pop("waiting_since")
    assert entry == {
        "kind": ANSWER,
        "target_kind": "memory",
        "target_key": key,
        "agent": "loom-curator",
        "ref": cid,
        "revision": None,
        "state": "pending",
        "label": key,
        **NO_STEWARD,
    }
    assert _since(waiting_since) == BASE_AT
    assert (out["items"], out["not_listed"]) == ([], [])
    # No entry carries the draft's text, rationale, evidence or question.
    shown = str(out)
    assert not [held for held in ANSWER_WORDS if held in shown]

    withheld = {"kind": ANSWER, "cause": "role", "listing_role": "admin", "code": ""}
    for token in (tenant.token_for("writer", "sa:author"), tenant.token_for("viewer", "sa:reader")):
        for asked in ({}, {"kinds": [ANSWER]}, {"kinds": []}):
            out = tenant.call("namespace.worklist", asked, token)
            assert ANSWER not in _kinds(out)
            assert withheld in out["not_listed"]
            assert out["entries"] == []
            shown = str(out)
            assert not [held for held in (cid, "curator/gap", *ANSWER_WORDS) if held in shown]


def test_a_decided_draft_leaves_the_list(tenant: _Tenant) -> None:
    """One draft accepted by its hash, one rejected with a reason. Fails when either is
    still listed or counted."""
    accepted, rejected, waiting = tenant.answer_drafts(3)
    out = _answers(tenant)
    assert [e["ref"] for e in out["entries"]] == [accepted, rejected, waiting]
    # A person accepts a draft, by the hash the review queue served.
    reviewer = tenant.mint(subject="reviewer@example.test", is_service_account=False)
    pending = tenant.call("learnings.list", {"status": "pending"}, reviewer)["rows"]
    sha = {r["candidate_id"]: r["content_sha256"] for r in pending}
    done = tenant.call(
        "learnings.review",
        {"candidate_id": accepted, "decision": "promote", "approved_sha256": sha[accepted]},
        reviewer,
    )
    assert done["new_status"] == "promoted", done
    out = _answers(tenant)
    assert [e["ref"] for e in out["entries"]] == [rejected, waiting]
    assert _kinds(out)[ANSWER]["total"] == 2
    # The accepted draft is a fact now, and is not listed as changed evidence: its
    # reference holds no document hash to compare.
    assert _totals(out)[CHANGED] == 0

    done = tenant.call(
        "learnings.review",
        {"candidate_id": rejected, "decision": "reject", "reason": "not what the handbook says"},
        reviewer,
    )
    assert done["new_status"] == "rejected", done
    out = _answers(tenant)
    assert [e["ref"] for e in out["entries"]] == [waiting]
    assert (_kinds(out)[ANSWER]["total"], out["not_listed"]) == (1, [])


def test_the_oldest_curator_draft_is_listed_when_more_wait_than_the_limit(
    tenant: _Tenant,
) -> None:
    """Fails when the draft that waited longest is cut by the limit, or when a kind that
    holds more than it lists does not say so."""
    limit = 2
    # The draft written last was proposed first.
    ids = tenant.answer_drafts(
        limit + 1, proposed_at=lambda n: BASE_AT + timedelta(minutes=limit - n)
    )
    oldest_first = ids[::-1]
    out = _answers(tenant, limit=limit)
    assert [e["ref"] for e in out["entries"]] == oldest_first[:limit]
    kind = _kinds(out)[ANSWER]
    assert (kind["total"], kind["truncated"], kind["capped"]) == (limit + 1, True, False)
    whole = _answers(tenant, limit=limit + 1)
    assert [e["ref"] for e in whole["entries"]] == oldest_first
    assert _kinds(whole)[ANSWER]["truncated"] is False
    # Counted only: no entry.
    counted = tenant.worklist(kinds=[])
    assert (_totals(counted)[ANSWER], counted["entries"]) == (limit + 1, [])


def test_a_draft_whose_text_an_erasure_blanked_is_neither_listed_nor_counted(
    tenant: _Tenant,
) -> None:
    """Fails when a pending draft that holds no text is an entry or is counted: nothing
    of it is left to review."""
    blanked, held = tenant.answer_drafts(2)
    assert _kinds(_answers(tenant))[ANSWER]["total"] == 2
    # The row an erasure of the draft's text leaves: pending, with every text blank.
    tenant.answer_drafts(
        1, candidate_id=blanked, version=2, proposed_value="", rationale="", evidence=""
    )
    out = _answers(tenant)
    assert [e["ref"] for e in out["entries"]] == [held]
    assert (_kinds(out)[ANSWER]["total"], out["not_listed"]) == (1, [])
    assert blanked not in str(out)


def test_a_draft_written_during_the_read_never_fails_it(
    lone_tenant: _Tenant, control_plane_url: str, mint_test_token: Callable[..., str]
) -> None:
    """Fifty drafts written one after another, every second one then rejected, while
    twenty reads run at once. Fails on a read or a decision that is not answered 200, on
    a read where the kind is not listed, or on an entry for a draft that was decided
    before the read began."""
    drafts, readers = 50, 20
    tenant = lone_tenant
    # The decisions and the reads share the namespace's `default` bucket: the operator's
    # override raises it on this namespace, which no other test holds.
    platform = mint_test_token(org="*", roles=["platform_admin"], subject="worklist-operator")
    raised = httpx.post(
        f"{control_plane_url}/v1/admin/ratelimit.set",
        json={"namespace": tenant.ns, "op_class": "default", "capacity": 2000, "rate": 200},
        headers={"Authorization": f"Bearer {platform}"},
        timeout=30.0,
    )
    assert raised.status_code == 200, raised.text
    overrides_adopted_sync()
    writing = threading.Event()
    written: list[str] = []
    # Candidate id → when its rejection was answered.
    decided: dict[str, float] = {}

    def write() -> list[int]:
        answered = []
        for n in range(drafts):
            (cid,) = tenant.answer_drafts(
                1,
                memory_key=f"curator/gap/question-{n:04d}",
                proposed_at=BASE_AT + timedelta(seconds=n),
            )
            written.append(cid)
            if n % 2:
                body = {"candidate_id": cid, "decision": "reject", "reason": "not this answer"}
                answered.append(tenant.post("learnings.review", body).status_code)
                decided[cid] = time.monotonic()
            writing.set()
        return answered

    def read() -> tuple[float, httpx.Response]:
        started = time.monotonic()
        return started, tenant.post("namespace.worklist", {"kinds": [ANSWER], "limit": 100})

    with ThreadPoolExecutor(max_workers=readers + 1) as pool:
        writer = pool.submit(write)
        # The reads start once the first draft landed, all at once, while the rest land.
        assert writing.wait(timeout=120)
        answers = [f.result() for f in [pool.submit(read) for _ in range(readers)]]
        answered = writer.result()
    assert answered == [200] * (drafts // 2)
    assert [r.status_code for _, r in answers] == [200] * readers
    for started, r in answers:
        out = r.json()
        assert out["not_listed"] == [], out["not_listed"]
        refs = [e["ref"] for e in out["entries"]]
        assert set(refs) <= set(written)
        assert 0 <= _kinds(out)[ANSWER]["total"] <= drafts
        # A draft whose rejection was answered before the read was sent is not listed.
        assert not [ref for ref in refs if decided.get(ref, started) < started]
    # Once the writes are done the drafts nobody decided wait, the oldest first.
    out = _answers(tenant, limit=100)
    assert [e["ref"] for e in out["entries"]] == written[::2]
    assert _kinds(out)[ANSWER]["total"] == drafts // 2


def _waiting_corrections(tenant: _Tenant, token: str = "", **body: Any) -> dict[str, Any]:
    out: dict[str, Any] = tenant.call("namespace.worklist", {"kinds": [CORRECTION], **body}, token)
    return out


def _refs(out: dict[str, Any]) -> list[str]:
    return [e["ref"] for e in out["entries"] if e["kind"] == CORRECTION]


def _opened(tenant: _Tenant, token: str, run_id: str) -> str:
    """A correction `token` opens over HTTP on a run of its own, with the shortest idle
    limit; its id."""
    scope = {"agent": "cli", "run_id": run_id}
    tenant.call("run.begin", {**scope, "goal": "Check a doubtful fact."}, token)
    opened = tenant.call(
        "knowledge.corrections.open",
        {"agent": "cli", "inputs": [f"run:{run_id}"], "limits": {"max_idle_s": 60}},
        token,
    )
    return str(opened["correction"]["correction_id"])


def test_an_interrupted_correction_is_listed_and_opens_its_record(tenant: _Tenant) -> None:
    """A host opens two corrections over HTTP and falls silent on one past its idle
    limit. Fails unless the entry's `ref` is an id `knowledge.corrections.get` finds,
    its state is `interrupted`, and the correction still inside its idle limit is not
    listed."""
    host = tenant.token_for("writer", "sa:host")
    stopped = _opened(tenant, host, f"run-{uuid.uuid4().hex[:8]}")
    live = _opened(tenant, host, f"run-{uuid.uuid4().hex[:8]}")
    assert stopped != live
    # Both are inside their idle limit: nothing waits.
    out = _waiting_corrections(tenant)
    assert (_kinds(out)[CORRECTION]["total"], out["entries"], out["not_listed"]) == (0, [], [])
    # The record of a host that has written nothing for two minutes.
    tenant.correction_changed([stopped], idle_s=120)
    for token in (tenant.token, host):
        out = _waiting_corrections(tenant, token)
        kind = _kinds(out)[CORRECTION]
        assert (kind["total"], kind["truncated"], kind["capped"]) == (1, False, False)
        assert (kind["settle_op"], kind["settle_role"], kind["listing_role"]) == (
            "knowledge.corrections.apply",
            "admin",
            "writer",
        )
        (entry,) = out["entries"]
        waiting_since = entry.pop("waiting_since")
        assert entry == {
            "kind": CORRECTION,
            "target_kind": "correction",
            "target_key": stopped,
            "agent": "-",
            "ref": stopped,
            "revision": None,
            "state": "interrupted",
            "label": "",
            **NO_STEWARD,
        }
        # The id opens the record, which reports the same state and the same last change.
        record = tenant.call("knowledge.corrections.get", {"correction_id": entry["ref"]}, token)
        assert record["found"] is True
        assert (record["correction"]["correction_id"], record["correction"]["interrupted"]) == (
            stopped,
            True,
        )
        assert _since(waiting_since) == _since(record["correction"]["updated_at"])
        assert live not in str(out)
    # A call that does not name the kind counts it and lists nothing.
    counted = tenant.worklist(kinds=[])
    assert (_totals(counted)[CORRECTION], counted["entries"]) == (1, [])


def test_a_plan_awaiting_review_is_listed_until_applied_or_rejected(tenant: _Tenant) -> None:
    """Fails when a correction stays after its plan is accepted whole or rejected, or
    leaves while the plan is partly applied."""
    plan = {"state": "closed", "result": "awaiting_review", "plan_state": "awaiting_review"}
    accepted, rejected = tenant.corrections(2, max_idle_s=3600, plan_items=3, **plan)
    # A closed correction with no plan, and one cancelled, wait for nobody.
    tenant.corrections(1, state="closed", result="no_correction_needed")
    tenant.corrections(1, state="cancelled")
    out = _waiting_corrections(tenant)
    assert [(e["ref"], e["state"], e["label"]) for e in out["entries"]] == [
        (accepted, "awaiting_review", ""),
        (rejected, "awaiting_review", ""),
    ]
    assert _kinds(out)[CORRECTION]["total"] == 2
    # One of three items is published: the plan still waits, now the newest change.
    tenant.correction_changed([accepted], plan_state="partly_applied", applied_items=1)
    out = _waiting_corrections(tenant)
    assert [(e["ref"], e["state"], e["label"]) for e in out["entries"]] == [
        (rejected, "awaiting_review", ""),
        (accepted, "partly_applied", "1 of 3 plan items applied"),
    ]
    # Accepted whole, and rejected: neither waits.
    tenant.correction_changed([accepted], plan_state="applied", applied_items=3)
    out = _waiting_corrections(tenant)
    assert (_refs(out), _kinds(out)[CORRECTION]["total"]) == ([rejected], 1)
    tenant.correction_changed([rejected], plan_state="rejected")
    out = _waiting_corrections(tenant)
    assert (out["entries"], _kinds(out)[CORRECTION]["total"], out["not_listed"]) == ([], 0, [])
    # A stale plan is decided too.
    (stale,) = tenant.corrections(1, max_idle_s=3600, **{**plan, "plan_state": "stale"})
    assert stale not in str(_waiting_corrections(tenant))


def test_a_writer_sees_only_the_corrections_they_opened(tenant: _Tenant) -> None:
    """Fails when a writer is listed or counted a correction another principal opened,
    when an admin is not listed the namespace's, or when an entry names its opener."""
    ann, ben = tenant.token_for("writer", "sa:ann"), tenant.token_for("writer", "sa:ben")
    as_ann = trust.actor_for("sa:ann", is_service_account=True)
    hers = tenant.corrections(2, opened_by=as_ann)
    his = tenant.corrections(1, opened_by=trust.actor_for("sa:ben", is_service_account=True))
    hosts = tenant.corrections(1)
    for token, own in ((ann, hers), (ben, his)):
        out = _waiting_corrections(tenant, token)
        assert _refs(out) == own
        assert _kinds(out)[CORRECTION]["total"] == len(own)
        counted = tenant.call("namespace.worklist", {"kinds": []}, token)
        assert (_totals(counted)[CORRECTION], counted["entries"]) == (len(own), [])
        assert not [other for other in {*hers, *his, *hosts} - set(own) if other in str(out)]
    out = _waiting_corrections(tenant)
    assert sorted(_refs(out)) == sorted([*hers, *his, *hosts])
    assert _kinds(out)[CORRECTION]["total"] == 4
    # No entry names who opened it.
    assert not [who for who in ("sa:ann", "sa:ben", "sa:host") if who in str(out)]


def test_a_viewer_gets_the_correction_kind_in_not_listed(tenant: _Tenant) -> None:
    """Fails on a total or an entry of the kind in a viewer's answer."""
    (stopped,) = tenant.corrections(1)
    assert _refs(_waiting_corrections(tenant)) == [stopped]
    viewer = tenant.token_for("viewer", "sa:reader")
    withheld = {"kind": CORRECTION, "cause": "role", "listing_role": "writer", "code": ""}
    for asked in ({}, {"kinds": [CORRECTION]}, {"kinds": []}):
        out = tenant.call("namespace.worklist", asked, viewer)
        assert CORRECTION not in _kinds(out)
        assert withheld in out["not_listed"]
        assert out["entries"] == [] and stopped not in str(out)


def test_the_oldest_waiting_correction_is_listed_when_more_wait_than_the_limit(
    tenant: _Tenant,
) -> None:
    """Fails when the correction that waited longest is cut by the limit, or when a kind
    that holds more than it lists does not say so."""
    limit = 2
    newest = datetime.now(UTC) - timedelta(hours=1)
    # The correction written last changed first.
    ids = tenant.corrections(limit + 1, updated_at=lambda n: newest - timedelta(minutes=n))
    oldest_first = ids[::-1]
    out = _waiting_corrections(tenant, limit=limit)
    assert _refs(out) == oldest_first[:limit]
    kind = _kinds(out)[CORRECTION]
    assert (kind["total"], kind["truncated"], kind["capped"]) == (limit + 1, True, False)
    whole = _waiting_corrections(tenant, limit=limit + 1)
    assert _refs(whole) == oldest_first
    assert _kinds(whole)[CORRECTION]["truncated"] is False


def test_the_worklist_and_the_correction_list_agree_on_what_waits(tenant: _Tenant) -> None:
    """For an admin and for a writer, the ids the worklist lists equal those of the
    correction list's interrupted filter joined with its two waiting plan states. Fails
    when the two reads disagree on a state, an idle limit or an opener."""
    ann = tenant.token_for("writer", "sa:ann")
    closed = {"state": "closed", "max_idle_s": 3600}
    for opener in (trust.actor_for("sa:ann", is_service_account=True), "process:sa:host"):
        by = {"opened_by": opener}
        tenant.corrections(2, **by)
        # Open and written a second ago; idle for an hour under a day's limit.
        tenant.corrections(1, updated_at=datetime.now(UTC) - timedelta(seconds=1), **by)
        tenant.corrections(1, max_idle_s=86400, **by)
        tenant.corrections(1, state="cancelled", **by)
        tenant.corrections(1, result="no_correction_needed", **closed, **by)
        for plan_state in ("awaiting_review", "partly_applied", "applied", "rejected", "stale"):
            tenant.corrections(
                1, result="awaiting_review", plan_state=plan_state, plan_items=2, **closed, **by
            )
    sizes = []
    for token in (tenant.token, ann):
        listed: set[str] = set()
        for asked in ({"states": ["open"], "interrupted": True}, {"plan_states": WAITING_PLANS}):
            page = tenant.call("knowledge.corrections.list", {**asked, "limit": 100}, token)
            assert page["next_cursor"] == ""
            listed |= {i["correction_id"] for i in page["items"]}
        out = _waiting_corrections(tenant, token, limit=100)
        assert set(_refs(out)) == listed
        assert _kinds(out)[CORRECTION]["total"] == len(listed) == len(_refs(out))
        sizes.append(len(listed))
    # Four wait for each opener: the admin lists both openers' and the writer her own.
    assert sizes == [8, 4]


def test_a_correction_cancelled_during_the_read_never_fails_it(tenant: _Tenant) -> None:
    """A hundred waiting corrections are cancelled, ten at a time, while twenty reads
    run at once. Fails on a read that is not answered 200, on a read where the kind is
    not listed, on a total above what was seeded, on an entry for a correction whose
    cancel was written before the read began, or on any entry once the writes are
    done."""
    seeded, readers, batch = 100, 20, 10
    ids = tenant.corrections(seeded)
    assert _kinds(_waiting_corrections(tenant))[CORRECTION]["total"] == seeded
    writing = threading.Event()
    # Correction id -> when its cancelled version was written.
    cancelled: dict[str, float] = {}

    def write() -> None:
        for start in range(0, seeded, batch):
            some = ids[start : start + batch]
            tenant.correction_changed(some, state="cancelled")
            done = time.monotonic()
            cancelled.update(dict.fromkeys(some, done))
            writing.set()

    def read() -> tuple[float, httpx.Response]:
        started = time.monotonic()
        return started, tenant.post("namespace.worklist", {"kinds": [CORRECTION], "limit": 100})

    with ThreadPoolExecutor(max_workers=readers + 1) as pool:
        writer = pool.submit(write)
        # The reads start once the first cancels landed, all at once, while the rest land.
        assert writing.wait(timeout=120)
        answers = [f.result() for f in [pool.submit(read) for _ in range(readers)]]
        writer.result()
    assert [r.status_code for _, r in answers] == [200] * readers
    for started, r in answers:
        out = r.json()
        assert out["not_listed"] == [], out["not_listed"]
        refs = _refs(out)
        assert set(refs) <= set(ids)
        assert len(refs) <= _kinds(out)[CORRECTION]["total"] <= seeded
        # A correction whose cancel was written before the read was sent is not listed.
        assert not [ref for ref in refs if cancelled.get(ref, started) < started]
    # Once the writes are done every correction is final: none waits.
    out = _waiting_corrections(tenant, limit=100)
    assert (out["entries"], _kinds(out)[CORRECTION]["total"], out["not_listed"]) == ([], 0, [])
