"""A curator's draft in the review queue, against a running server: only a namespace
administrator lists and decides it, a person accepts it by the hash served, the fact is
the reviewer's and is graded `cited` with a reference to the document the draft names, a
refused write leaves the draft pending, and it leaves with its namespace."""

from __future__ import annotations

import asyncio
import json
import uuid
from collections.abc import Awaitable, Callable
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime
from typing import Any

import asyncpg
import httpx

from server.core import pg
from server.knowledge.domain import citation_pointer
from server.memory.domain.definitions import CURATOR_DRAFT_KIND
from server.memory.store import pg_learnings
from server.settings import settings
from tests.integration._resources import unique_org

VALUE = "Returns are accepted within 30 days of delivery."
KEY = "curator/gap/returns"
POINTER = {
    "kind": "document",
    "key": "handbook/returns",
    "version": 3,
    "sha256": "a" * 64,
    "recheck": [f"0:24:{'b' * 64}"],
    "run_id": "cur-0000000001",
    "redraft_of": "",
}
_COLUMNS = [
    "candidate_id",
    "org",
    "namespace",
    "memory_key",
    "memory_type",
    "proposed_value",
    "supporter_count",
    "confidence_avg",
    "supporters",
    "rationale",
    "status",
    "proposed_at",
    "version",
    "source_kind",
    "source_resource_id",
    "evidence",
]
_CANDIDATE = (
    "SELECT status, decided_by, proposed_value, evidence FROM loom.learnings_queue FINAL "
    "WHERE org = {org:String} AND namespace = {ns:String} AND candidate_id = {cid:UUID}"
)
# The same read of the Postgres authority's queue.
_PG_CANDIDATE = (
    "SELECT status, decided_by, proposed_value, evidence FROM loom.learning_candidates "
    "WHERE org = $1 AND namespace = $2 AND candidate_id = $3"
)
_FACT = (
    "SELECT agent, user_id, session_id, memory_type, tags, actor, source_class, source_trace, "
    "source_resource_id, grounding, evidence FROM loom.memory FINAL "
    "WHERE org = {org:String} AND namespace = {ns:String} AND memory_key = {key:String} "
    "AND tombstoned_at IS NULL"
)


def _token(org: str, ns: str, subject: str, role: str, *, person: bool) -> str:
    from server.auth.jwt import mint_token

    return mint_token(
        subject=subject,
        org=org,
        namespaces=[ns],
        roles=[role],
        ttl_seconds=600,
        is_service_account=not person,
    )


def _on_postgres[T](call: Callable[[Any], Awaitable[T]]) -> T:
    """`call(conn)` on a Postgres connection of its own, on a loop of its own: these tests
    are not async, and a pool opened on another loop than the tests' shared one could not
    be closed while that loop holds its own (conftest.py)."""

    async def inside() -> T:
        conn = await asyncpg.connect(settings.pg_dsn)
        try:
            return await call(conn)
        finally:
            await conn.close()

    return asyncio.run(inside())


def _seed(ch_client: Any, org: str, ns: str, *, key: str = KEY, value: str = VALUE) -> str:
    """One pending draft, written as the queue's writer would write it, in the queue the
    storage authority keeps."""
    cid = str(uuid.uuid4())
    row = [
        cid,
        org,
        ns,
        key,
        "semantic",
        json.dumps(value),
        3,
        0.0,
        [],
        "A model wrote this answer from the cited document.",
        "pending",
        datetime(2026, 1, 1),
        1,
        CURATOR_DRAFT_KIND,
        "gap-returns",
        json.dumps(POINTER),
    ]
    if pg.enabled():
        _on_postgres(lambda conn: pg_learnings.upsert(conn, dict(zip(_COLUMNS, row, strict=True))))
    else:
        ch_client.insert("loom.learnings_queue", [row], column_names=_COLUMNS)
    return cid


class _Namespace:
    """One fresh namespace with a token per kind of caller."""

    def __init__(self, base_url: str, label: str) -> None:
        self.url, self.org, self.ns = base_url, unique_org(label), "support"
        self.scope = {"org": self.org, "namespace": self.ns}
        self.alice = _token(self.org, self.ns, "alice", "admin", person=True)
        self.robot = _token(self.org, self.ns, "sa:curation-bot", "admin", person=False)
        self.writer = _token(self.org, self.ns, "wendy", "writer", person=True)
        self.viewer = _token(self.org, self.ns, "vik", "viewer", person=True)

    def post(self, token: str, op: str, **body: Any) -> httpx.Response:
        with httpx.Client(base_url=self.url, timeout=120.0) as c:
            return c.post(
                f"/v1/{op}",
                json={**self.scope, **body},
                headers={"Authorization": f"Bearer {token}"},
            )

    def ok(self, token: str, op: str, **body: Any) -> dict[str, Any]:
        r = self.post(token, op, **body)
        assert r.status_code == 200, f"{op}: {r.status_code} {r.text[:300]}"
        return dict(r.json())

    def drafts(self, token: str, status: str = "pending") -> list[dict[str, Any]]:
        rows = self.ok(token, "learnings.list", status=status)["rows"]
        return [r for r in rows if r["source_kind"] == CURATOR_DRAFT_KIND]

    def candidate(self, ch_client: Any, cid: str) -> tuple[Any, ...]:
        if pg.enabled():
            found = _on_postgres(
                lambda conn: conn.fetchrow(_PG_CANDIDATE, self.org, self.ns, uuid.UUID(cid))
            )
            return tuple(found) if found else ()
        rows = ch_client.query(
            _CANDIDATE, parameters={"org": self.org, "ns": self.ns, "cid": cid}
        ).result_rows
        return tuple(rows[0]) if rows else ()

    def facts(self, ch_client: Any, key: str = KEY) -> list[tuple[Any, ...]]:
        return list(
            ch_client.query(
                _FACT, parameters={"org": self.org, "ns": self.ns, "key": key}
            ).result_rows
        )


def test_only_an_admin_lists_and_reviews_a_draft(control_plane_url: str, ch_client: Any) -> None:
    """Fails when a viewer or writer sees the row, a count of it, or anything but the
    answer a candidate that does not exist gets."""
    space = _Namespace(control_plane_url, "draft-readers")
    cid = _seed(ch_client, space.org, space.ns)

    (entry,) = space.drafts(space.alice)
    assert (entry["candidate_id"], entry["proposed_value"]) == (cid, VALUE)
    assert entry["evidence"] == POINTER and len(entry["content_sha256"]) == 64
    assert entry["source_resource_id"] == "gap-returns"
    counted = space.ok(space.alice, "learnings.quality", source_kind=CURATOR_DRAFT_KIND)
    assert [r["pending"] for r in counted["rows"]] == [1]

    for token in (space.viewer, space.writer):
        for kind in (None, CURATOR_DRAFT_KIND):
            listed = space.ok(token, "learnings.list", source_kind=kind)
            assert listed["rows"] == [], listed
            counts = space.ok(token, "learnings.quality", source_kind=kind)
            assert counts["rows"] == [], counts
        for decision in ("promote", "reject"):
            body = {"decision": decision, "approved_sha256": entry["content_sha256"]}
            refused = space.post(token, "learnings.review", candidate_id=cid, **body)
            missing = space.post(token, "learnings.review", candidate_id=str(uuid.uuid4()), **body)
            assert refused.status_code == missing.status_code >= 400, refused.text
            assert refused.json()["detail"]["code"] == missing.json()["detail"]["code"], (
                refused.text
            )
            assert VALUE not in refused.text and "handbook" not in refused.text
    assert space.candidate(ch_client, cid)[0] == "pending"


def test_a_human_admin_promotes_by_hash_and_the_fact_is_served(
    control_plane_url: str, ch_client: Any
) -> None:
    """Fails when a service account or a wrong hash promotes, when the right one leaves
    no served row, or when the row is not the reviewer's derived fact."""
    space = _Namespace(control_plane_url, "draft-accept")
    cid = _seed(ch_client, space.org, space.ns)
    sha = space.drafts(space.alice)[0]["content_sha256"]
    review = {"candidate_id": cid, "decision": "promote"}

    by_robot = space.post(space.robot, "learnings.review", **review, approved_sha256=sha)
    assert by_robot.status_code == 403, by_robot.text
    for wrong in ("", "b" * 64):
        refused = space.post(space.alice, "learnings.review", **review, approved_sha256=wrong)
        assert refused.status_code == 409, refused.text
        assert refused.json()["detail"]["code"] == "PRECONDITION_FAILED" and sha not in refused.text
    assert space.candidate(ch_client, cid)[0] == "pending" and space.facts(ch_client) == []

    done = space.ok(space.alice, "learnings.review", **review, approved_sha256=sha, approver="x")
    assert (done["new_status"], done["promoted_to_shared"]) == ("promoted", True)
    status, decided_by, _, evidence = space.candidate(ch_client, cid)
    assert (status, decided_by, json.loads(evidence)) == ("promoted", "human:alice", POINTER)
    (fact,) = space.facts(ch_client)
    assert fact[:5] == ("loom-curator", "-", "-", "semantic", [])
    assert fact[5:9] == ("human:alice", "derived", f"curator:{cid}", POINTER["key"])
    # The fact keeps the pointer's reference: the namespace is the candidate's, and a
    # pointer without the document's hash leaves none. The pass stays on the candidate.
    assert fact[9] == "cited" and "run_id" not in fact[10]
    assert citation_pointer.parse(fact[9], fact[10], space.ns) == [
        {
            "kind": "document",
            "namespace": space.ns,
            "key": POINTER["key"],
            "version": 3,
            "sha256": "a" * 64,
            "doc_sha256": "",
            "recheck": POINTER["recheck"],
            "missed": 0,
        }
    ]

    # A viewer reads the accepted fact as any other, with the hash the reviewer approved.
    got = space.ok(space.viewer, "memory.get", agent="loom-curator", memory_key=KEY)
    assert (got["value"], got["content_sha256"]) == (VALUE, sha)
    # The decided draft is listed to administrators under its status, and a repeat of
    # the promotion answers it without a second write.
    assert [r["candidate_id"] for r in space.drafts(space.alice, "promoted")] == [cid]
    again = space.ok(space.alice, "learnings.review", **review, approved_sha256=sha)
    assert again["new_status"] == "promoted" and len(space.facts(ch_client)) == 1

    # No `memory.set` body reaches the two columns the review set. A `memory.bulk_set`
    # entry sets both, so neither column proves that a review accepted a row.
    space.ok(
        space.writer,
        "memory.set",
        agent="support-bot",
        memory_key="forged",
        value="A fact a writer states.",
        grounding="verbatim",
        evidence="forged",
        _grounding="verbatim",
        _evidence="forged",
    )
    assert [(f[9], f[10]) for f in space.facts(ch_client, "forged")] == [("", "")]


def test_a_key_that_now_holds_a_row_refuses_and_the_draft_stays_pending(
    control_plane_url: str, ch_client: Any
) -> None:
    """Fails when the candidate is decided after a refused write, the row under the key
    is replaced by the draft, or the refusal keeps the next review of a private
    candidate in the org out."""
    space = _Namespace(control_plane_url, "draft-taken")
    cid = _seed(ch_client, space.org, space.ns)
    sha = space.drafts(space.alice)[0]["content_sha256"]
    space.ok(
        space.writer,
        "memory.set",
        agent="loom-curator",
        memory_key=KEY,
        value="Returns need a receipt.",
    )

    refused = space.post(
        space.alice, "learnings.review", candidate_id=cid, decision="promote", approved_sha256=sha
    )
    assert refused.status_code == 409, refused.text
    assert refused.json()["detail"]["code"] == "PRECONDITION_FAILED"
    assert space.candidate(ch_client, cid)[0] == "pending"
    got = space.ok(space.viewer, "memory.get", agent="loom-curator", memory_key=KEY)
    assert got["value"] == "Returns need a receipt."
    (fact,) = space.facts(ch_client)
    assert (fact[5], fact[9]) == ("human:wendy", "")
    # The refusal released the org's writer lease, so the draft is rejected at once.
    done = space.ok(space.robot, "learnings.review", candidate_id=cid, decision="reject")
    assert done["new_status"] == "rejected"


def test_a_locked_row_under_the_key_refuses_and_the_draft_stays_pending(
    control_plane_url: str, ch_client: Any
) -> None:
    """Fails when a draft replaces a locked row under its key, or the lock's refusal
    keeps the next review of a private candidate in the org out."""
    space = _Namespace(control_plane_url, "draft-locked")
    cid = _seed(ch_client, space.org, space.ns)
    sha = space.drafts(space.alice)[0]["content_sha256"]
    held = {"agent": "loom-curator", "memory_key": KEY}
    space.ok(space.writer, "memory.set", value="Returns need a receipt.", **held)
    assert space.ok(space.writer, "memory.lock", reason="legal hold", **held)["locked"]

    refused = space.post(
        space.alice, "learnings.review", candidate_id=cid, decision="promote", approved_sha256=sha
    )
    assert refused.status_code == 423, refused.text
    assert refused.json()["detail"]["code"] == "LOCKED"
    assert space.candidate(ch_client, cid)[0] == "pending"
    got = space.ok(space.viewer, "memory.get", **held)
    assert got["value"] == "Returns need a receipt."
    done = space.ok(space.robot, "learnings.review", candidate_id=cid, decision="reject")
    assert done["new_status"] == "rejected"


def test_a_redraft_of_a_deleted_fact_refuses_and_the_draft_stays_pending(
    control_plane_url: str, ch_client: Any
) -> None:
    """Fails when a draft that restates a fact deleted in the namespace is written, or
    the deletion's refusal keeps the next review of a private candidate in the org out."""
    space = _Namespace(control_plane_url, "draft-forgotten")
    first = _seed(ch_client, space.org, space.ns)
    sha = space.drafts(space.alice)[0]["content_sha256"]
    space.ok(
        space.alice, "learnings.review", candidate_id=first, decision="promote", approved_sha256=sha
    )
    space.ok(space.writer, "memory.delete", agent="loom-curator", memory_key=KEY)
    assert space.facts(ch_client) == []
    again = _seed(ch_client, space.org, space.ns)

    refused = space.post(
        space.alice, "learnings.review", candidate_id=again, decision="promote", approved_sha256=sha
    )
    assert refused.status_code == 422, refused.text
    detail = refused.json()["detail"]
    assert (detail["code"], detail["reason"]) == ("VALIDATION_FAILED", "forgotten")
    assert space.candidate(ch_client, again)[0] == "pending" and space.facts(ch_client) == []
    done = space.ok(space.robot, "learnings.review", candidate_id=again, decision="reject")
    assert done["new_status"] == "rejected"


def test_a_text_another_row_states_refuses_and_the_draft_stays_pending(
    control_plane_url: str, ch_client: Any
) -> None:
    """Fails when a draft whose text a row of the namespace already states is recorded
    as promoted: `memory.set` merges it into that row and stores nothing under the
    draft's key, so no row is the reviewer's fact."""
    space = _Namespace(control_plane_url, "draft-stated")
    cid = _seed(ch_client, space.org, space.ns)
    sha = space.drafts(space.alice)[0]["content_sha256"]
    space.ok(
        space.writer,
        "memory.set",
        agent="support-bot",
        memory_key="policy/returns",
        memory_type="semantic",
        value=VALUE,
    )

    refused = space.post(
        space.alice, "learnings.review", candidate_id=cid, decision="promote", approved_sha256=sha
    )
    assert refused.status_code == 409, refused.text
    assert refused.json()["detail"]["code"] == "PRECONDITION_FAILED"
    # The refusal names the row that states the text, which the reviewer may read.
    assert "policy/returns" in refused.json()["detail"]["message"]
    assert space.candidate(ch_client, cid)[0] == "pending" and space.facts(ch_client) == []
    done = space.ok(space.robot, "learnings.review", candidate_id=cid, decision="reject")
    assert done["new_status"] == "rejected"


def test_namespace_erasure_removes_a_draft(control_plane_url: str, ch_client: Any) -> None:
    """Fails when the value or the pointer is selectable after the erasure, for a
    pending draft or a decided one."""
    space = _Namespace(control_plane_url, "draft-erase")
    pending = _seed(ch_client, space.org, space.ns)
    rejected = _seed(ch_client, space.org, space.ns, key="curator/gap/refunds")
    space.ok(space.robot, "learnings.review", candidate_id=rejected, decision="reject")
    # A rejection copies the text and the pointer into its status row.
    assert space.candidate(ch_client, rejected)[2:] == (json.dumps(VALUE), json.dumps(POINTER))

    erased = space.ok(
        space.alice,
        "erasure.request",
        scope_type="namespace",
        scope_value=space.ns,
        requester="ops",
    )
    assert erased["status"] == "completed", erased
    left = ch_client.query(
        "SELECT count() FROM loom.learnings_queue WHERE org = {org:String} "
        "AND (proposed_value != '' OR evidence != '')",
        parameters={"org": space.org},
    ).result_rows
    assert left == [(0,)]
    assert space.candidate(ch_client, pending) == () == space.candidate(ch_client, rejected)


def test_two_reviews_of_one_draft_leave_one_decision(
    control_plane_url: str, ch_client: Any
) -> None:
    """A promotion and a rejection sent at once: fails when both answer success, or the
    fact and the candidate's status disagree."""
    space = _Namespace(control_plane_url, "draft-race")
    cid = _seed(ch_client, space.org, space.ns)
    sha = space.drafts(space.alice)[0]["content_sha256"]

    def send(decision: str) -> httpx.Response:
        return space.post(
            space.alice,
            "learnings.review",
            candidate_id=cid,
            decision=decision,
            approved_sha256=sha,
        )

    with ThreadPoolExecutor(max_workers=2) as pool:
        promote, reject = pool.map(send, ("promote", "reject"))
    codes = sorted((promote.status_code, reject.status_code))
    # The loser met the reviewer's claim (503) or the decision already made (409).
    assert codes[0] == 200 and codes[1] in (409, 503), (promote.text, reject.text)
    status = space.candidate(ch_client, cid)[0]
    assert status == ("promoted" if promote.status_code == 200 else "rejected")
    assert len(space.facts(ch_client)) == (1 if status == "promoted" else 0)
    # Once it is decided, the other decision is refused whoever asks again.
    other = "reject" if status == "promoted" else "promote"
    assert send(other).status_code == 409
    assert space.candidate(ch_client, cid)[0] == status
