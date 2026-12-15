"""A meeting's participant confirms its decision with read access, on the real schema: a
person whose token's email is on the meeting's recorded participant list is offered
confirm on `memory.get_by_id` and confirms through decision.review as a participant; a
person not on the list is refused `not_participant`, and the read names the email they
are signed in as; a meeting that recorded no emails refuses `no_participant_emails`. An
error message never names an email.

A defect these fail on: a participant matched on anything but the token's own spellings
and the item's emails, a list served on a read, an email leaked into an error, a viewer
admitted to confirm a decision whose item named nobody.

The meetings are written and mined in-process; the reads and reviews go to the server.
Skips without LOOM_BASE_URL and LOOM_CH_HOST.
"""

from __future__ import annotations

from collections.abc import Callable
from typing import Any

import httpx
import pytest

from server.knowledge.domain.discussion import Participant
from tests.integration import _lineage as lineage
from tests.integration._resources import unique_org

pytestmark = pytest.mark.asyncio

ANA = "ana@acme.com"
CY = "cy@acme.com"


@pytest.fixture
async def org(ch_client: Any, monkeypatch: pytest.MonkeyPatch) -> str:
    """A fresh org, with this process's client connected and the fake model chosen on
    purpose (the extractor refuses one it fell back to)."""
    from server.core.ch import get_client
    from server.settings import Settings, settings

    await get_client().connect()
    monkeypatch.setattr(settings, "llm_provider", "fake")
    monkeypatch.setattr(Settings, "llm_provider_inferred", lambda self: False)
    return unique_org("decision-participant")


async def _meeting_decision(org: str, ns: str, *participants: Participant) -> str:
    """The memory id of the decision mined from a meeting listing `participants`."""
    uri = await lineage.add_meeting(org, ns, participants)
    (key,) = await lineage.mine(org, ns, uri)
    return str((await lineage.rows(org, ns))[key]["memory_id"])


class _Viewers:
    """Calls over HTTP as a person with read access to the namespace."""

    def __init__(self, url: str, org: str, ns: str, mint: Callable[..., str]) -> None:
        self.url, self.org, self.ns, self.mint = url, org, ns, mint

    async def post(self, who: str, op: str, **body: Any) -> httpx.Response:
        token = self.mint(
            org=self.org,
            namespaces=[self.ns],
            roles=["viewer"],
            subject=who,
            is_service_account=False,
        )
        async with httpx.AsyncClient(
            base_url=self.url, headers={"Authorization": f"Bearer {token}"}, timeout=120
        ) as client:
            return await client.post(
                f"/v1/{op}", json={"org": self.org, "namespace": self.ns, **body}
            )

    async def call(self, who: str, op: str, **body: Any) -> dict[str, Any]:
        r = await self.post(who, op, **body)
        assert r.status_code == 200, f"{op}: {r.status_code} {r.text[:500]}"
        out: dict[str, Any] = r.json()
        return out


async def test_a_participant_confirms_and_a_person_not_on_the_list_is_told_why(
    org: str, control_plane_url: str, mint_test_token: Callable[..., str]
) -> None:
    """Fails when the meeting's participant is not offered confirm, when their confirm is
    not recorded as a participant's, when a person not on the list may confirm, or when a
    refusal's error message names an email."""
    ns = "planning"
    memory_id = await _meeting_decision(org, ns, Participant("Ana Ruiz", ANA, "zoom-user-1"))
    people = _Viewers(control_plane_url, org, ns, mint_test_token)

    seen = await people.call(ANA, "memory.get_by_id", memory_id=memory_id)
    assert seen["origin"] == "meeting", seen
    assert (seen["review_actions"], seen["caller_participant"]) == (["confirm"], True)
    assert seen["review_refusals"] == {} and seen["review_refusal_text"] == {}
    assert ANA not in str(seen)  # the list is matched, never served

    out = await people.call(
        ANA,
        "decision.review",
        memory_id=memory_id,
        action="confirm",
        if_match_sha256=seen["content_sha256"],
    )
    assert (out["changed"], out["participant"], out["actor"]) == (True, True, f"human:{ANA}")
    assert out["confirmation"]["state"] == "confirmed"
    again = await people.call(ANA, "memory.get_by_id", memory_id=memory_id)
    assert (again["review_actions"], again["caller_review"]) == (["withdraw"], "confirm")

    other = await people.call(CY, "memory.get_by_id", memory_id=memory_id)
    assert (other["review_actions"], other["caller_participant"]) == ([], False)
    assert other["review_refusals"] == {"confirm": "not_participant"}
    said = other["review_refusal_text"]["confirm"]
    assert CY in said and ANA not in said, said
    refused = await people.post(
        CY,
        "decision.review",
        memory_id=memory_id,
        action="confirm",
        if_match_sha256=seen["content_sha256"],
    )
    assert refused.status_code == 403, refused.text
    detail = refused.json()["detail"]
    assert detail["reason"] == "not_participant" and "@" not in detail["message"], detail

    withdrawn = await people.call(ANA, "decision.review", memory_id=memory_id, action="withdraw")
    assert withdrawn["changed"] and withdrawn["confirmation"]["state"] == "unconfirmed"


async def test_a_meeting_that_recorded_no_emails_leaves_confirming_to_writers(
    org: str, control_plane_url: str, mint_test_token: Callable[..., str]
) -> None:
    """Fails when a viewer may confirm a decision whose meeting listed no emails, or when
    the refusal is not `no_participant_emails`."""
    ns = "standup"
    memory_id = await _meeting_decision(org, ns)
    people = _Viewers(control_plane_url, org, ns, mint_test_token)

    seen = await people.call(ANA, "memory.get_by_id", memory_id=memory_id)
    assert seen["review_refusals"] == {"confirm": "no_participant_emails"}, seen
    assert seen["review_actions"] == [] and seen["caller_participant"] is False
    refused = await people.post(
        ANA,
        "decision.review",
        memory_id=memory_id,
        action="confirm",
        if_match_sha256=seen["content_sha256"],
    )
    assert refused.status_code == 403, refused.text
    detail = refused.json()["detail"]
    assert detail["reason"] == "no_participant_emails" and "@" not in detail["message"]
