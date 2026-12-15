"""knowledge.citations.check after an erasure, against a live server: a citation of a
document that was erased answers exactly as a citation of a key that was never written,
so the check never confirms that an erased document was there.

Skips without LOOM_BASE_URL, and without the test end-user issuer: a document belongs to
a user only when an end user's token wrote it.
"""

from __future__ import annotations

import json
import uuid
from collections.abc import Callable
from typing import Any

import httpx
import pytest

from tests import end_user_issuer
from tests.integration._eventually import wait_until
from tests.integration._resources import unique_org

OP = "knowledge.citations.check"
# Every field of one citation's answer.
FIELDS = {"verdict", "reason", "recheck", "text_sha256", "discussion"}
MISSING = {
    "verdict": "unchecked",
    "reason": "missing",
    "recheck": "",
    "text_sha256": "",
    "discussion": None,
}


def test_an_erased_source_answers_as_a_key_that_never_existed(
    control_plane_url: str, mint_test_token: Callable[..., str]
) -> None:
    if not end_user_issuer.configured():
        pytest.skip("no test end-user issuer: run `python -m tests.end_user_issuer <dir>`")
    org = unique_org("cite-erased")
    user = f"u{uuid.uuid4().hex[:8]}"
    admin = mint_test_token(org=org, namespaces=["*"], roles=["org_admin", "admin"], subject="ops")

    def call(op: str, body: dict[str, Any], token: str) -> dict[str, Any]:
        r = httpx.post(
            f"{control_plane_url}/v1/{op}",
            json={"org": org, **body},
            headers={"Authorization": f"Bearer {token}"},
            timeout=180,
        )
        assert r.status_code == 200, f"{op}: {r.status_code} {r.text}"
        return r.json()

    def as_user(op: str, body: dict[str, Any]) -> dict[str, Any]:
        return call(op, {"namespace": "@me", **body}, end_user_issuer.mint(org, user))

    nonce = f"zqerased{uuid.uuid4().hex[:10]}"
    written, never = "notes/handover.md", "notes/never-written.md"
    quote = f"keeps every pinned row of {nonce}"
    as_user(
        "knowledge.upsert",
        {"source_uri": written, "content": f"Handover.\n\nThe sweep {quote}.\n"},
    )
    # The first write of a key is its revision 1.
    found = as_user(OP, {"citations": [{"ref": {"key": written, "version": 1}, "quote": quote}]})
    (before,) = found["citations"]
    assert before["verdict"] == "found" and before["recheck"] and before["text_sha256"], before

    requested = call(
        "erasure.request",
        {"scope_type": "user_id", "scope_value": user, "requester": "ops@loom.test"},
        admin,
    )
    assert requested["status"] != "failed", requested
    wait_until(
        lambda: (
            call("erasure.status", {"erasure_id": requested["erasure_id"]}, admin)["status"]
            == "completed"
        ),
        max_wait=120,
        description="the erasure to complete",
    )

    # Each key is cited both ways a client cites: by revision with the quote, and by
    # the text hash and token the answer before the erasure returned.
    def both(key: str) -> list[dict[str, Any]]:
        return [
            {"ref": {"key": key, "version": 1}, "quote": quote},
            {"ref": {"key": key, "sha256": before["text_sha256"]}, "recheck": before["recheck"]},
        ]

    after = as_user(OP, {"citations": [*both(written), *both(never)]})
    erased, unwritten = after["citations"][:2], after["citations"][2:]
    for was_there, never_was in zip(erased, unwritten, strict=True):
        assert set(was_there) == set(never_was) == FIELDS
        assert was_there == never_was == MISSING
    assert after["verdict_counts"] == {"found": 0, "not_in_cited_revision": 0, "unchecked": 4}
    assert after["reason_counts"] == {"missing": 4}
    assert nonce not in json.dumps(after)
