"""Review records of decisions on the real schema: each person's memory.verify of a
decision is a record, `confirmation` is folded from the records on every read and
`verified_by` is their projection (the earliest person other than the writer, at the
newest confirmation's time); a repeat writes no record; a revoke clears what stands; a
steward's review is recorded the same way; `include_reviews` serves the records in order
with a correction's texts; decision.review confirms and withdraws, read back with the
review actions it offers; a service account's confirm is a process check it cannot
withdraw; and the record store's keyset pages and pair reads name each decision once.

The decisions are written and read over HTTP; the records a test needs that no op writes
yet (a correction) and the store's statements run in-process. Skips without
LOOM_BASE_URL and LOOM_CH_HOST.
"""

from __future__ import annotations

import random
import uuid
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime, timedelta
from typing import Any

import httpx
import pytest

from tests.integration._eventually import wait_until
from tests.integration._resources import unique_org

AGENT = "planner"
DECISION = {
    "agent": AGENT,
    "category": "deploy",
    "scenario": "which runner image the deploy job uses",
    "reasoning": "The runner image drifted twice this month.",
    "alternatives": ["float on the latest tag"],
}
ANA, BO, WRITER = "ana@loom.test", "bo@loom.test", "wren@loom.test"


def _person(org: str, ns: str, subject: str, role: str = "writer") -> str:
    """A signed-in person's token: a service account's verify is a process check."""
    from server.auth.jwt import mint_token

    return mint_token(
        subject=subject,
        org=org,
        namespaces=[ns],
        roles=[role],
        ttl_seconds=600,
        is_service_account=False,
    )


class _Team:
    def __init__(self, url: str, label: str) -> None:
        self.url = url
        self.org, self.ns = unique_org(label), f"rev-{uuid.uuid4().hex[:8]}"
        self.base = {"org": self.org, "namespace": self.ns}
        self.lead = _person(self.org, self.ns, "lead@loom.test", "admin")
        self.tokens = {s: _person(self.org, self.ns, s) for s in (ANA, BO, WRITER)}

    def post(self, op: str, who: str | None = None, **body: Any) -> httpx.Response:
        token = self.tokens[who] if who else self.lead
        with httpx.Client(base_url=self.url, timeout=120.0) as c:
            return c.post(
                f"/v1/{op}",
                json={**self.base, **body},
                headers={"Authorization": f"Bearer {token}"},
            )

    def call(self, op: str, who: str | None = None, **body: Any) -> dict[str, Any]:
        r = self.post(op, who, **body)
        assert r.status_code == 200, f"{op}: {r.status_code} {r.text[:400]}"
        return dict(r.json())

    def record(self, outcome: str) -> dict[str, Any]:
        """The writer's decision of DECISION's scenario, as memory.get serves it."""
        out = self.call("decision.record", WRITER, **DECISION, outcome=outcome)
        got = self.call("memory.get", WRITER, agent=AGENT, memory_key=out["memory_key"])
        return {**got, "memory_key": out["memory_key"]}

    def by_id(self, memory_id: str, **body: Any) -> dict[str, Any]:
        got = self.call("memory.get_by_id", ANA, memory_id=memory_id, **body)
        assert got["found"], got
        return got

    def review(self, who: str, row: dict[str, Any], action: str, **body: Any) -> dict[str, Any]:
        if action == "confirm":
            body.setdefault("if_match_sha256", row["content_sha256"])
        return self.call("decision.review", who, memory_id=row["memory_id"], action=action, **body)

    def verify(self, who: str, row: dict[str, Any], **body: Any) -> dict[str, Any]:
        return self.call(
            "memory.verify",
            who,
            memory_id=row["memory_id"],
            if_match_sha256=row["content_sha256"],
            **body,
        )


def _at(text: str) -> datetime:
    at = datetime.fromisoformat(text)
    return at if at.tzinfo else at.replace(tzinfo=UTC)


def test_two_people_confirm_and_the_first_is_projected(control_plane_url: str) -> None:
    """Fails when a second confirmation moves `verified_by`, when `confirmation.by` is not
    newest first, when `verified_at` is not the newest confirmation's second, when a
    repeat writes a record, or when a revoke leaves anything standing."""
    team = _Team(control_plane_url, "decision-review")
    row = team.record("pin the runner image by digest")
    assert row["confirmation"] == {
        "state": "unconfirmed",
        "by": [],
        "process_checked": False,
        "stale_review": False,
        "needs_evidence": False,
        "marked_wrong": None,
    }

    first = team.verify(ANA, row)
    assert (first["changed"], first["verified_by"]) == (True, f"human:{ANA}")
    second = team.verify(BO, row)
    assert second["verified_by"] == f"human:{ANA}"

    got = team.by_id(row["memory_id"], include_reviews=True)
    assert (got["verification"], got["verified_by"]) == ("human", f"human:{ANA}")
    confirmation = got["confirmation"]
    assert confirmation["state"] == "confirmed"
    assert [b["actor"] for b in confirmation["by"]] == [f"human:{BO}", f"human:{ANA}"]
    reviews = got["reviews"]
    assert [(r["action"], r["via"], r["actor"]) for r in reviews] == [
        ("confirm", "memory.verify", f"human:{ANA}"),
        ("confirm", "memory.verify", f"human:{BO}"),
    ]
    for r in reviews:
        assert (r["fields"], r["before"], r["after"], r["withdraws"]) == ([], None, None, "")
    assert [b["at"] for b in confirmation["by"]] == [reviews[1]["at"], reviews[0]["at"]]
    newest = _at(reviews[1]["at"]).replace(microsecond=0)
    assert _at(got["verified_at"]) == newest

    # The same person again: no record, and the attestation's time moves past every record.
    team.verify(ANA, row)
    again = team.by_id(row["memory_id"], include_reviews=True)
    assert len(again["reviews"]) == 2
    assert again["verified_by"] == f"human:{ANA}"
    assert _at(again["verified_at"]) > _at(reviews[1]["at"])

    def hit() -> dict[str, Any] | None:
        found = team.call("memory.search", ANA, query="runner image digest", agent=AGENT)
        hits = [h for h in found["results"] if h.get("memory_key") == row["memory_key"]]
        return hits[0] if hits else None

    assert wait_until(hit, description="the decision found")["use_guidance"]["review"] == "human"

    revoked = team.verify(BO, row, revoke=True)
    assert revoked["changed"] and revoked["verified_by"] == ""
    after = team.by_id(row["memory_id"], include_reviews=True)
    assert after["confirmation"]["state"] == "unconfirmed" and after["verified_by"] == ""
    assert [r["action"] for r in after["reviews"]] == ["confirm", "confirm", "cleared"]
    assert after["reviews"][2]["actor"] == f"human:{BO}"
    # Nothing stands now: a second revoke writes nothing.
    assert team.verify(BO, row, revoke=True)["changed"] is False
    assert len(team.by_id(row["memory_id"], include_reviews=True)["reviews"]) == 3


def test_two_people_confirming_at_once_both_stand(control_plane_url: str) -> None:
    """Fails when the confirmation that waited for the decision's review lease answers an
    error after its record is stored: it writes over the version the first wrote."""
    team = _Team(control_plane_url, "decision-review-race")
    row = team.record("pin the runner image by digest")
    with ThreadPoolExecutor(max_workers=2) as pool:
        answers = list(
            pool.map(
                lambda who: team.post(
                    "memory.verify",
                    who,
                    memory_id=row["memory_id"],
                    if_match_sha256=row["content_sha256"],
                ),
                (ANA, BO),
            )
        )
    assert [a.status_code for a in answers] == [200, 200], [a.text[:300] for a in answers]
    got = team.by_id(row["memory_id"], include_reviews=True)
    first = got["reviews"][0]["actor"]
    assert sorted(r["actor"] for r in got["reviews"]) == [f"human:{ANA}", f"human:{BO}"]
    assert got["verified_by"] == first
    assert _at(got["verified_at"]) == _at(got["reviews"][1]["at"]).replace(microsecond=0)


def test_a_stewards_review_of_a_decision_is_recorded(control_plane_url: str) -> None:
    """Fails when stewardship.review `confirmed` writes no `confirm` record or projects it
    at another time than its own second, when a repeat writes another, or when
    `needs_evidence` is not recorded and read."""
    team = _Team(control_plane_url, "decision-steward")
    row = team.record("pin the runner image by digest")
    team.call("namespace.register", owner_email="lead@loom.test")
    team.call("grants.create", subject=ANA, role="writer")
    target = {"target_kind": "memory", "target_key": row["memory_key"], "agent": AGENT}
    team.call("stewardship.assign", **target, steward=ANA, review_every_days=90)

    def review(result: str) -> None:
        team.call(
            "stewardship.review",
            ANA,
            **target,
            result=result,
            if_match_sha256=row["content_sha256"],
        )

    review("confirmed")
    got = team.by_id(row["memory_id"], include_reviews=True)
    assert _at(got["verified_at"]) == _at(got["reviews"][0]["at"]).replace(microsecond=0)
    review("confirmed")
    got = team.by_id(row["memory_id"], include_reviews=True)
    assert [(r["action"], r["via"], r["actor"]) for r in got["reviews"]] == [
        ("confirm", "stewardship.review", f"human:{ANA}")
    ]
    assert got["confirmation"]["state"] == "confirmed" and got["verified_by"] == f"human:{ANA}"

    review("needs_evidence")
    got = team.by_id(row["memory_id"], include_reviews=True)
    assert [r["action"] for r in got["reviews"]] == ["confirm", "cleared", "needs_evidence"]
    assert got["confirmation"]["state"] == "unconfirmed"
    assert got["confirmation"]["needs_evidence"] is True
    assert got["verified_by"] == ""


def test_people_confirm_and_withdraw_and_each_read_says_what_they_may_do(
    control_plane_url: str,
) -> None:
    """Fails when a withdraw does not hand `verified_by` to the next person who stands, when
    a read serves another set of review actions than the caller's, or when a repeat writes a
    record."""
    team = _Team(control_plane_url, "decision-review-op")
    row = team.record("pin the runner image by digest")
    offered = team.call("memory.get_by_id", ANA, memory_id=row["memory_id"])
    assert (offered["review_actions"], offered["review_refusals"]) == (["confirm"], {})
    assert (offered["caller_participant"], offered["caller_review"]) == (False, "")

    a = team.review(ANA, row, "confirm", note="matches the runbook")
    assert (a["changed"], a["actor"], a["participant"]) == (True, f"human:{ANA}", False)
    assert a["confirmation"]["state"] == "confirmed"
    b = team.review(BO, row, "confirm")
    assert b["changed"] and team.by_id(row["memory_id"])["verified_by"] == f"human:{ANA}"
    again = team.review(BO, row, "confirm")
    assert (again["changed"], again["review_id"]) == (False, b["review_id"])

    mine = team.call("memory.get_by_id", BO, memory_id=row["memory_id"])
    assert (mine["review_actions"], mine["caller_review"]) == (["withdraw"], "confirm")

    team.review(ANA, row, "withdraw")
    got = team.by_id(row["memory_id"], include_reviews=True)
    assert got["verified_by"] == f"human:{BO}"
    assert [b["actor"] for b in got["confirmation"]["by"]] == [f"human:{BO}"]
    assert [(r["action"], r["via"]) for r in got["reviews"]] == [
        ("confirm", "decision.review"),
        ("confirm", "decision.review"),
        ("withdraw", "decision.review"),
    ]
    assert got["reviews"][2]["withdraws"] == a["review_id"]
    assert got["reviews"][0]["note"] == "matches the runbook"  # Ana writes the namespace
    assert team.review(ANA, row, "withdraw")["changed"] is False

    withdrawn = team.review(BO, row, "withdraw")
    assert withdrawn["confirmation"]["state"] == "unconfirmed"
    assert team.by_id(row["memory_id"])["verified_by"] == ""
    refused = team.post("decision.review", BO, memory_id=row["memory_id"], action="withdraw")
    assert refused.status_code == 200 and refused.json()["changed"] is False


def test_a_service_accounts_confirm_is_a_process_check_it_cannot_withdraw(
    control_plane_url: str,
) -> None:
    """Fails when a service account's confirm is recorded as a person's, when its repeat
    writes another record, or when it may withdraw."""
    from server.auth.jwt import mint_token

    team = _Team(control_plane_url, "decision-review-bot")
    row = team.record("pin the runner image by digest")
    team.tokens["ci-bot"] = mint_token(
        "ci-bot", team.org, [team.ns], ["writer"], ttl_seconds=600, is_service_account=True
    )
    checked = team.review("ci-bot", row, "confirm")
    assert (checked["actor"], checked["confirmation"]["process_checked"]) == (
        "process:ci-bot",
        True,
    )
    assert checked["confirmation"]["state"] == "unconfirmed"
    assert team.review("ci-bot", row, "confirm")["changed"] is False
    got = team.by_id(row["memory_id"], include_reviews=True)
    assert [(r["action"], r["actor"]) for r in got["reviews"]] == [
        ("process_checked", "process:ci-bot")
    ]
    seen = team.call("memory.get_by_id", "ci-bot", memory_id=row["memory_id"])
    assert seen["review_refusals"] == {"withdraw": "person_required"}
    refused = team.post("decision.review", "ci-bot", memory_id=row["memory_id"], action="withdraw")
    assert refused.status_code == 403, refused.text
    detail = refused.json()["detail"]
    assert detail["reason"] == "person_required" and "@" not in detail["message"]


@pytest.mark.asyncio
async def test_a_correction_serves_its_texts_in_order(control_plane_url: str, ch_client) -> None:
    """Fails when the records are not served in time order, or when a correction's texts
    are not the decision's own versions at its two hashes."""
    from server.core.ch import get_client
    from server.memory.store import decision_reviews as store

    await get_client().connect()
    team = _Team(control_plane_url, "decision-correct")
    v1 = team.record("float on the latest tag")
    v2 = team.record("pin the runner image by digest")
    assert v1["memory_id"] == v2["memory_id"] and v1["content_sha256"] != v2["content_sha256"]
    corrected_at = datetime.now(UTC) - timedelta(seconds=5)
    identity = {"namespace": team.ns, "agent": AGENT, "memory_key": v2["memory_key"]}
    await store.insert_records(
        [
            store.record_row(
                team.org,
                identity,
                v2["memory_id"],
                at=corrected_at,
                review_id=uuid.uuid4().hex,
                action="correct",
                via="decision.review",
                actor=f"human:{BO}",
                sha_before=v1["content_sha256"],
                sha_after=v2["content_sha256"],
                fields=["outcome"],
                note="the outcome was misheard",
            )
        ]
    )
    team.verify(ANA, v2)

    def corrected() -> dict[str, Any] | None:
        got = team.by_id(v2["memory_id"], include_reviews=True)
        fix = got["reviews"][0]
        return got if fix["before"] is not None and fix["after"] is not None else None

    got = wait_until(corrected, max_wait=30, description="the correction's texts")
    fix, confirm = got["reviews"]
    assert (fix["action"], fix["actor"], fix["fields"]) == ("correct", f"human:{BO}", ["outcome"])
    assert (fix["before"], fix["after"]) == (v1["value"], v2["value"])
    assert fix["note"] == "the outcome was misheard"  # Ana writes the namespace
    assert (confirm["action"], confirm["actor"]) == ("confirm", f"human:{ANA}")
    assert _at(fix["at"]) < _at(confirm["at"])


@pytest.mark.asyncio
async def test_pages_and_pair_reads_name_each_decision_once(ch_client) -> None:
    """Fails when the keyset pages of `reviewed_since` skip or repeat a decision, or when
    `records_of` answers a record of a decision it was not asked for."""
    from server.core.ch import get_client
    from server.memory.store import decision_reviews as store

    await get_client().connect()
    org = unique_org("review-pages")
    since = datetime.now(UTC) - timedelta(minutes=1)
    actors: dict[tuple[str, str], str] = {}
    rows = []
    for i in range(120):
        pair = ("east" if i % 2 else "west", str(uuid.uuid4()))
        actors[pair] = f"human:p{i}@loom.test"
        rows.append(
            store.record_row(
                org,
                {"namespace": pair[0], "agent": AGENT, "memory_key": f"k{i}"},
                pair[1],
                at=datetime.now(UTC),
                review_id=uuid.uuid4().hex,
                action="confirm",
                via="memory.verify",
                actor=actors[pair],
                sha_before="s" * 64,
                sha_after="s" * 64,
            )
        )
    await store.insert_records(rows)

    seen: list[tuple[str, str]] = []
    after: tuple[str, str] | None = None
    while True:
        page = await store.reviewed_since(org, since, after=after, limit=50)
        seen += page
        if len(page) < 50:
            break
        after = page[-1]
    assert len(seen) == len(set(seen)) == 120 and set(seen) == set(actors)

    asked = random.Random(7).sample(sorted(actors), 30)
    read = await store.records_of(org, asked)
    assert read.over_cap == frozenset()
    assert set(read.by_id) == {mid for _ns, mid in asked}
    for pair in asked:
        (record,) = read.get(pair[1])
        assert (record.memory_id, record.actor, record.action) == (
            pair[1],
            actors[pair],
            "confirm",
        )
