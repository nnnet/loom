"""A meeting's or Slack thread's participant confirms its decision with read access, on
the real schema: a person whose token's email is on the item's recorded participant list
is offered confirm on `memory.get_by_id` and confirms through decision.review as a
participant; a person not on the list is refused `not_participant`, and the read names
the email they are signed in as; a name on the list never matches; an item that recorded
no emails refuses `no_participant_emails`. A Slack thread's sentences name the Slack
conversation, never a meeting. An error message never names an email.

A defect these fail on: a participant matched on anything but the token's own spellings
and the item's emails (a display name), a list served on a read, an email leaked into an
error, a viewer admitted to confirm a decision whose item named nobody, a chat decision
refused in a meeting's words.

The meetings and threads are written (and the meetings mined) in-process; the reads and
reviews go to the server. Skips without LOOM_BASE_URL and LOOM_CH_HOST.
"""

from __future__ import annotations

import json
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
# A token whose only spelling is the name a meeting listed: Loom finds no email of hers.
CY_BY_NAME = "Cy Lee"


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


async def test_a_name_on_the_attendee_list_never_matches(
    org: str, control_plane_url: str, mint_test_token: Callable[..., str]
) -> None:
    """Fails when a caller is matched to the meeting by a display name: Cy is listed by
    name with no email. Signed in under that name she has no verified email, and the
    read says so; signed in as cy@acme.com she is not on the list, and the read names
    that email and no attendee's."""
    ns = "review"
    memory_id = await _meeting_decision(
        org,
        ns,
        Participant("Ana Ruiz", ANA, "zoom-user-1"),
        Participant(CY_BY_NAME, "", "zoom-user-2"),
    )
    people = _Viewers(control_plane_url, org, ns, mint_test_token)

    by_name = await people.call(CY_BY_NAME, "memory.get_by_id", memory_id=memory_id)
    assert by_name["review_refusals"] == {"confirm": "not_participant"}, by_name
    assert by_name["caller_participant"] is False and by_name["review_actions"] == []
    assert by_name["review_refusal_text"]["confirm"].startswith(
        "You have no verified email in Loom, so Loom can't find you on this meeting's"
        " attendee list."
    ), by_name["review_refusal_text"]
    by_email = await people.call(CY, "memory.get_by_id", memory_id=memory_id)
    assert by_email["review_refusals"] == {"confirm": "not_participant"}, by_email
    said = by_email["review_refusal_text"]["confirm"]
    assert said.startswith(f"You aren't on this meeting's attendee list as {CY}."), said
    assert ANA not in json.dumps(by_name) + json.dumps(by_email)
    refused = await people.post(
        CY_BY_NAME,
        "decision.review",
        memory_id=memory_id,
        action="confirm",
        if_match_sha256=by_name["content_sha256"],
    )
    assert refused.status_code == 403, refused.text
    assert refused.json()["detail"]["reason"] == "not_participant"


async def test_a_slack_threads_participant_confirms_and_others_read_the_chat_words(
    org: str, control_plane_url: str, mint_test_token: Callable[..., str]
) -> None:
    """Fails when a Slack thread's participant is not offered confirm, or when a refusal
    of a chat decision names a meeting, an attendee or a thread instead of the Slack
    conversation."""
    ns = "eng-chat"
    listed = await lineage.add_thread(org, ns, [Participant("Ana Ruiz", ANA, "U0ANA")])
    unlisted = await lineage.add_thread(org, ns, [Participant("Ben", "", "U0BEN")])
    memory_id = await lineage.thread_decision(org, ns, listed)
    nameless_id = await lineage.thread_decision(org, ns, unlisted)
    people = _Viewers(control_plane_url, org, ns, mint_test_token)

    seen = await people.call(ANA, "memory.get_by_id", memory_id=memory_id)
    assert seen["origin"] == "chat", seen
    assert (seen["review_actions"], seen["caller_participant"]) == (["confirm"], True), seen
    out = await people.call(
        ANA,
        "decision.review",
        memory_id=memory_id,
        action="confirm",
        if_match_sha256=seen["content_sha256"],
    )
    assert (out["changed"], out["participant"]) == (True, True), out

    other = await people.call(CY, "memory.get_by_id", memory_id=memory_id)
    nameless = await people.call(CY, "memory.get_by_id", memory_id=nameless_id)
    assert other["review_refusals"] == {"confirm": "not_participant"}, other
    assert nameless["review_refusals"] == {"confirm": "no_participant_emails"}, nameless
    assert other["review_refusal_text"]["confirm"].startswith(
        f"You aren't among the people of this Slack conversation as {CY}."
    ), other["review_refusal_text"]
    assert nameless["review_refusal_text"]["confirm"].startswith(
        "Loom has no emails for the people of this Slack conversation, so only people"
    ), nameless["review_refusal_text"]
    for said in (
        other["review_refusal_text"]["confirm"],
        nameless["review_refusal_text"]["confirm"],
    ):
        lowered = said.lower()
        assert not any(w in lowered for w in ("meeting", "attend", "thread", "transcript")), said
