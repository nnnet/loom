"""Where a regression suite is required, a promotion to shared memory and the approval of
a definition draft are refused while the suite holds no passing results for the text
under the key the shared row is served under, against a running server. Each is written
once results are recorded under the hash the refusal names.

Every call carries a token. The runner is scripted: every case passes. No model is
called.

Skips without LOOM_BASE_URL (tests/integration/conftest.py). The server may enforce auth
or not, and run under either storage authority; the in-process case runs under the
authority this process is configured for.
"""

from __future__ import annotations

import json
import statistics
import time
import uuid
from collections.abc import AsyncIterator, Iterator
from concurrent.futures import ThreadPoolExecutor
from typing import Any

import httpx
import pytest

from server.core import pg
from server.core.ch import get_client, set_query_tag, write_limit_s
from server.core.hashing import sha256_value
from server.memory.api.models_lifecycle import MemoryPromoteInput
from server.memory.app.promote import handle_memory_promote
from server.memory.domain.suite_gate import SuiteAnswer
from server.memory.store import learnings as learnings_repo
from server.memory.store import shared as shared_repo
from server.memory.store import suite_gate
from server.memory.store.rows import next_version
from server.settings import settings
from server.settings.catalog import OP_BUDGETS_P99_MS
from tests.integration._eventually import wait_until
from tests.integration._suite_reads import SuiteReads
from tests.integration.test_proposal_checks_requirement import (
    KEY,
    NS,
    PREFIX,
    SUITE,
    TEXT,
    _Queue,
)

AGENT = "release-bot"
SOURCE = "notes/net_revenue"
DEFINITION_KEY = "definition/net-revenue"
DEFINITION = {
    "term": "Net revenue",
    "aliases": [],
    "body": "Gross revenue minus refunds and chargebacks.",
}


@pytest.fixture
def queue(control_plane_url: str) -> Iterator[_Queue]:
    with httpx.Client(base_url=control_plane_url, timeout=120) as http:
        yield _Queue(http)


@pytest.fixture
async def connected() -> AsyncIterator[Any]:
    ch = get_client()
    await ch.connect()
    if pg.enabled():
        await pg.open_pool()
    try:
        yield ch
    finally:
        if pg.enabled():
            await pg.close_pool()
        await ch.disconnect()


def _held_entry(key: str, value: Any, *, state: str = "missing", revision: int = 1) -> dict:
    """What a refused publication lists for the key it would be served under."""
    passed = 2 if state == "outdated" else 0
    return {
        "memory_key": key,
        "suite": SUITE,
        "revision": revision,
        "state": state,
        "passed": passed,
        "failed": 0,
        "unavailable": 0,
        "content_sha256": sha256_value(value),
    }


def _unlike() -> str:
    """A text close to no other: a promotion is refused when another shared key holds a
    close text."""
    return f"{uuid.uuid4().hex} {uuid.uuid4().hex} {uuid.uuid4().hex}"


def _past_rate_limit(send: Any) -> httpx.Response:
    """The answer to `send()`, sent again after the wait a 429 names, twenty sends in all."""
    for _ in range(19):
        r: httpx.Response = send()
        if r.status_code != 429:
            return r
        time.sleep(float(r.json()["detail"].get("retry_after_s") or 1))
    last: httpx.Response = send()
    return last


def _source(queue: _Queue, key: str = SOURCE, value: Any = TEXT) -> None:
    """A private row the release bot wrote, served before it is promoted."""
    body = {"agent": AGENT, "memory_key": key, "value": value, "memory_type": "semantic"}
    r = _past_rate_limit(lambda: queue.post("memory.set", body, "writer"))
    assert r.status_code == 200, r.text[:400]

    def _served() -> bool:
        got = queue.call("memory.get", {"agent": AGENT, "memory_key": key}, "reviewer")
        return bool(got["found"] and got["value"] == value)

    wait_until(_served, max_wait=15, description=f"{key} to be served")


def _promote(queue: _Queue, target: str, key: str = SOURCE) -> httpx.Response:
    body = {"agent": AGENT, "memory_key": key, "target_key": target, "rationale": "reviewed"}
    return _past_rate_limit(lambda: queue.post("memory.promote", body, "reviewer"))


def _refusal(r: httpx.Response) -> dict[str, Any]:
    assert r.status_code == 409, f"{r.status_code} {r.text[:400]}"
    detail: dict[str, Any] = r.json()["detail"]
    assert detail["code"] == "CHECKS_REQUIRED", detail
    return detail


async def _shared(ch: Any, queue: _Queue, key: str) -> Any:
    """The value the shared layer serves under `key`; None when it serves none."""
    row = await shared_repo.fetch_shared(queue.org, NS, key, strong=True, ch=ch)
    if row is None or row["tombstoned_at"] is not None:
        return None
    return json.loads(row["value"])


async def _shared_vectors(ch: Any, queue: _Queue) -> list[str]:
    """The keys of the organization's live shared vectors."""
    rows = await ch.query_all(
        "SELECT memory_key FROM loom.memory_embeddings FINAL "
        "WHERE org = {org:String} AND namespace = {ns:String} AND scope = 'shared' "
        "AND tombstoned_at IS NULL ORDER BY memory_key "
        "SETTINGS select_sequential_consistency = 1",
        params={"org": queue.org, "ns": NS},
    )
    return [str(r["memory_key"]) for r in rows]


async def _draft(ch: Any, queue: _Queue, key: str = DEFINITION_KEY, value: Any = None) -> str:
    """A pending definition draft of the review queue. Returns its candidate id."""
    candidate_id = str(uuid.uuid4())
    await learnings_repo.insert_row(
        {
            "org": queue.org,
            "namespace": NS,
            "candidate_id": candidate_id,
            "memory_key": key,
            "memory_type": "definition",
            "proposed_value": json.dumps(DEFINITION if value is None else value),
            "supporter_count": 0,
            "confidence_avg": 1.0,
            "supporters": [],
            "rationale": "three people asked what net revenue means",
            "source_kind": "query_history",
            "agent": "-",
            "status": "pending",
            "version": next_version(),
        },
        ch=ch,
    )
    return candidate_id


def _review(queue: _Queue, candidate_id: str, **headers: str) -> httpx.Response:
    body = {**queue.scope, "candidate_id": candidate_id, "decision": "promote", "reason": "ok"}
    auth = {"Authorization": f"Bearer {queue.tokens['reviewer']}", **headers}
    return _past_rate_limit(
        lambda: queue.http.post("/v1/learnings.review", json=body, headers=auth)
    )


async def _status(queue: _Queue, candidate_id: str) -> str:
    row = await learnings_repo.find_candidate(queue.org, NS, candidate_id)
    assert row is not None
    return str(row["status"])


def _namespace_wide_definition(queue: _Queue, key: str = DEFINITION_KEY) -> None:
    """The namespace-wide row a definition is promoted from, holding the draft's text."""
    body = {"agent": "-", "memory_key": key, "memory_type": "definition", "value": DEFINITION}
    queue.call("memory.set", body, "reviewer")

    def _served() -> bool:
        got = queue.call("memory.get", {"agent": "-", "memory_key": key}, "reviewer")
        return bool(got["found"] and got["value"] == DEFINITION)

    wait_until(_served, max_wait=15, description=f"{key} to be served")


async def test_a_promotion_of_unchecked_text_is_refused(queue: _Queue, connected: Any) -> None:
    """Fails when a promotion publishes text under a key a required suite covers with no
    results recorded for it, leaves a shared row or a shared vector behind its refusal,
    or names another key or hash than the one the shared row would be served under."""
    queue.publish(required=True)
    _source(queue)
    _source(queue, "notes/owner", "The finance team owns the revenue metrics.")
    sentinel = _promote(queue, "notes/owner", "notes/owner")
    assert sentinel.status_code == 200, sentinel.text[:400]

    detail = _refusal(_promote(queue, KEY))

    assert (detail["held"], detail["held_total"]) == ([_held_entry(KEY, TEXT)], 1)
    assert f"'{KEY}' is held by required regression suite '{SUITE}'" in detail["message"]
    # Read after the sentinel's row and vector are served: the refusal left neither.
    assert await _shared(connected, queue, "notes/owner") is not None
    assert await _shared(connected, queue, KEY) is None
    assert await _shared_vectors(connected, queue) == ["notes/owner"]


async def test_a_definition_approval_is_refused_and_the_draft_stays_pending(
    queue: _Queue, connected: Any
) -> None:
    """Fails when the approval of a definition draft publishes the shared definition
    under a covered key with no results recorded, decides the draft, or leaves the
    review's writer fence held: a second approval must be answered at once."""
    _namespace_wide_definition(queue)
    candidate = await _draft(connected, queue)
    queue.publish(required=True, prefixes=("definition/",))

    detail = _refusal(_review(queue, candidate))

    assert (detail["held_total"], detail["held"][0]["memory_key"]) == (1, DEFINITION_KEY)
    assert (detail["held"][0]["suite"], detail["held"][0]["state"]) == (SUITE, "missing")
    assert await _status(queue, candidate) == "pending"
    assert await _shared(connected, queue, DEFINITION_KEY) is None
    # No fence is left: the same approval is refused again by the suite, not by a fence.
    assert _refusal(_review(queue, candidate))["held"] == detail["held"]


async def test_both_are_written_after_results(queue: _Queue, connected: Any) -> None:
    """Fails when a promotion or a definition approval stays refused after passing
    results were recorded under the hash its refusal named, or when the shared row
    holds another text than the one checked."""
    _namespace_wide_definition(queue)
    candidate = await _draft(connected, queue)
    queue.publish(required=True, prefixes=(PREFIX, "definition/"))
    _source(queue)
    promotion = _refusal(_promote(queue, KEY))["held"][0]
    approval = _refusal(_review(queue, candidate))["held"][0]

    queue.record(promotion["content_sha256"])
    queue.record(approval["content_sha256"], key=DEFINITION_KEY)

    promoted = _promote(queue, KEY)
    assert promoted.status_code == 200, promoted.text[:400]
    assert promoted.json()["shared_memory_key"] == KEY
    approved = _review(queue, candidate)
    assert approved.status_code == 200, approved.text[:400]
    assert approved.json()["promoted_to_shared"] is True
    assert await _shared(connected, queue, KEY) == TEXT
    assert await _shared(connected, queue, DEFINITION_KEY) == DEFINITION
    assert await _status(queue, candidate) == "promoted"
    assert await _shared_vectors(connected, queue) == sorted([KEY, DEFINITION_KEY])


async def test_a_refused_promotion_retried_at_once_after_results_is_written(
    queue: _Queue, connected: Any
) -> None:
    """Fails when a refused promotion leaves the admission fence of its source key
    held: the retry sent right after the results would wait for it or be refused."""
    queue.publish(required=True)
    _source(queue)
    held = _refusal(_promote(queue, KEY))["held"][0]
    queue.record(held["content_sha256"])

    started = time.monotonic()
    retried = _promote(queue, KEY)

    assert retried.status_code == 200, retried.text[:400]
    # A fence left held is waited for as long as a write may run, and outlives that wait.
    assert time.monotonic() - started < write_limit_s()
    assert await _shared(connected, queue, KEY) == TEXT


def test_another_write_of_the_source_key_between_the_two_is_not_refused_by_a_fence(
    queue: _Queue,
) -> None:
    """Fails when a refused promotion fences its source key: a write of that key right
    after the refusal would be refused or delayed."""
    queue.publish(required=True)
    _source(queue)
    _refusal(_promote(queue, KEY))

    revised = "Net revenue is gross revenue minus refunds."
    body = {"agent": AGENT, "memory_key": SOURCE, "value": revised}
    wrote = queue.post("memory.set", body, "writer")

    assert wrote.status_code == 200, wrote.text[:400]
    # The promotion of the revised text is held under its own hash.
    wait_until(
        lambda: (
            queue.call("memory.get", {"agent": AGENT, "memory_key": SOURCE}, "reviewer")["value"]
            == revised
        ),
        max_wait=15,
        description="the revised source to be served",
    )
    assert _refusal(_promote(queue, KEY))["held"] == [_held_entry(KEY, revised)]


async def test_a_demotion_of_a_covered_key_is_written(queue: _Queue, connected: Any) -> None:
    """Fails when a required suite holds the demotion of a shared row: a demotion
    publishes no text."""
    _source(queue)
    assert _promote(queue, KEY).status_code == 200
    queue.publish(required=True)

    out = queue.call("memory.demote", {"memory_key": KEY, "rationale": "withdrawn"}, "reviewer")

    assert out["demoted"] is True
    assert await _shared(connected, queue, KEY) is None
    # The text is new to the shared layer again: its promotion is held.
    assert _refusal(_promote(queue, KEY))["held"] == [_held_entry(KEY, TEXT)]


async def test_a_promotion_of_text_already_shared_under_the_key_is_written(
    queue: _Queue, connected: Any
) -> None:
    """Fails when a promotion of the text the shared row already holds is refused once
    the suite's results for it are outdated: it publishes no new text."""
    queue.publish(required=True)
    _source(queue)
    queue.record(_refusal(_promote(queue, KEY))["held"][0]["content_sha256"])
    assert _promote(queue, KEY).status_code == 200
    # A new revision: the recorded results are outdated.
    queue.publish(required=True, prefixes=(PREFIX, "notes/reviewed/"))
    other_text = _unlike()
    _source(queue, "notes/other", other_text)
    other = _refusal(_promote(queue, KEY, "notes/other"))["held"][0]
    assert (other["revision"], other["content_sha256"]) == (2, sha256_value(other_text))

    again = _promote(queue, KEY)

    assert again.status_code == 200, again.text[:400]
    assert await _shared(connected, queue, KEY) == TEXT


async def test_a_candidate_with_supporters_stays_pending_when_its_promotion_is_held(
    queue: _Queue, connected: Any
) -> None:
    """Fails when the review of a candidate with supporters publishes its text under a
    covered key with no results, or marks the candidate promoted on the refusal."""
    queue.publish(required=True)
    # A supporter is named `org/namespace/agent/user/session/key`: a key with no slash.
    source = "net_revenue_note"
    _source(queue, source)
    candidate = str(uuid.uuid4())
    await learnings_repo.insert_row(
        {
            "org": queue.org,
            "namespace": NS,
            "candidate_id": candidate,
            "memory_key": KEY,
            "memory_type": "semantic",
            "proposed_value": json.dumps(TEXT),
            "supporter_count": 3,
            "confidence_avg": 0.9,
            "supporters": [f"{queue.org}/{NS}/{AGENT}/-/-/{source}"],
            "rationale": "three writers stated it",
            "source_kind": "memory_supporters",
            "agent": AGENT,
            "status": "pending",
            "version": next_version(),
        },
        ch=connected,
    )

    detail = _refusal(_review(queue, candidate))

    assert detail["held"] == [_held_entry(KEY, TEXT)]
    assert await _status(queue, candidate) == "pending"
    assert await _shared(connected, queue, KEY) is None
    queue.record(detail["held"][0]["content_sha256"])
    approved = _review(queue, candidate)
    assert approved.status_code == 200, approved.text[:400]
    assert await _status(queue, candidate) == "promoted"
    assert await _shared(connected, queue, KEY) == TEXT


async def test_a_promotion_under_an_uncovered_target_key_is_written(
    queue: _Queue, connected: Any
) -> None:
    """Fails when the suites are asked about the source's key and not the key the shared
    row is served under: a source under a covered key is promoted to an uncovered one."""
    queue.publish(required=False)
    _source(queue, KEY, TEXT)
    queue.publish(required=True)

    promoted = _promote(queue, "notes/shared", KEY)

    assert promoted.status_code == 200, promoted.text[:400]
    assert await _shared(connected, queue, "notes/shared") == TEXT


def test_a_refused_promotion_names_the_state_and_the_counts_of_the_deciding_set(
    queue: _Queue,
) -> None:
    """Fails when the refusal of a promotion does not carry the state and the counts of
    the deciding result set."""
    queue.publish(required=True)
    _source(queue)
    sha = _refusal(_promote(queue, KEY))["held"][0]["content_sha256"]
    queue.record(sha, gross_is_not_net="fail")

    detail = _refusal(_promote(queue, KEY))

    entry = detail["held"][0]
    assert (entry["state"], entry["passed"], entry["failed"]) == ("failed", 1, 1)
    assert "failed" in detail["message"]


async def _none_covered(org: str, namespace: str, pairs: Any, _ch: Any) -> SuiteAnswer:
    return SuiteAnswer(answered=frozenset((org, namespace, k, sha) for k, sha in pairs))


async def _statements(ch: Any, reads: SuiteReads, tag: str) -> dict[str, int]:
    """How many reads tagged `tag` read the suites and their result sets, and how many
    statements read the shared row of a target key."""
    counts = await reads.of(ch, tag)  # flushes the query log first
    rows = await ch.query_all(
        "SELECT countIf(positionCaseInsensitive(query, 'FROM loom.shared FINAL') > 0) AS shared "
        "FROM system.query_log WHERE type = 'QueryFinish' AND query_kind = 'Select' "
        "AND (log_comment = {tag:String} OR startsWith(log_comment, {tag_sp:String}))",
        params={"tag": tag, "tag_sp": f"{tag} "},
    )
    return {**counts, "shared": int(rows[0]["shared"])}


async def test_the_promotion_budgets_hold_with_and_without_a_required_suite(
    control_plane_url: str, connected: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fails when the suite check takes a promotion past the budget of memory.promote,
    reads the suites more than once, reads result sets for a target key no required
    suite covers, or reads the shared row for a promotion the suites pass."""
    rounds = 5
    budget = OP_BUDGETS_P99_MS["memory.promote"] * settings.latency_budget_multiplier
    tag = f"suite-shared-{uuid.uuid4().hex}"
    reads = SuiteReads(monkeypatch)

    async def _timed(
        queue: _Queue, label: str, target: str, texts: list[str]
    ) -> tuple[list[float], dict[str, int]]:
        took: list[float] = []
        for n in range(rounds):
            key = f"notes/{label}/{n}"
            _source(queue, key, texts[n])
            asked = MemoryPromoteInput(
                org=queue.org, namespace=NS, agent=AGENT, memory_key=key, target_key=f"{target}{n}"
            )
            set_query_tag(f"{tag}-{label}-{n}")
            started = time.perf_counter()
            await handle_memory_promote(asked)
            took.append((time.perf_counter() - started) * 1000)
        set_query_tag("")
        return took, await _statements(connected, reads, f"{tag}-{label}-{rounds - 1}")

    with httpx.Client(base_url=control_plane_url, timeout=120) as http:
        queue = _Queue(http)
        texts = [_unlike() for _ in range(4 * rounds)]
        # The same build with a reader that reads nothing: what the check adds is the
        # difference to the legs below.
        with monkeypatch.context() as stubbed:
            stubbed.setattr(suite_gate, "_reader", _none_covered)
            stub_ms, stub_read = await _timed(queue, "stub", "shared/stub/", texts[3 * rounds :])
        none_ms, none_read = await _timed(queue, "none", "shared/none/", texts[:rounds])
        queue.publish(required=True)
        free_ms, free_read = await _timed(
            queue, "uncovered", "shared/uncovered/", texts[rounds : 2 * rounds]
        )
        covered = texts[2 * rounds :]
        for n in range(rounds):
            queue.record(sha256_value(covered[n]), key=f"{PREFIX}{n}")
        held_ms, held_read = await _timed(queue, "covered", PREFIX, covered)

    print(
        f"\nmemory.promote: p50 {statistics.median(stub_ms):.0f} ms with a reader that reads "
        f"nothing, {statistics.median(none_ms):.0f} ms with no suite, "
        f"{statistics.median(free_ms):.0f} ms under a required suite that does not cover the "
        f"target key, {statistics.median(held_ms):.0f} ms under one that covers it with "
        f"passing results (budget {budget:.0f} ms); statements a promotion adds: "
        f"{none_read}, {free_read}, {held_read}"
    )
    # One selections statement; result sets only for a covered target key; the shared
    # row of the target key is not read for a promotion the suites pass.
    assert (none_read["suites"], none_read["results"]) == (1, 0)
    assert (free_read["suites"], free_read["results"]) == (1, 0)
    assert (held_read["suites"], held_read["results"]) == (1, 1)
    assert (stub_read["suites"], stub_read["results"]) == (0, 0)
    assert [r["shared"] for r in (stub_read, none_read, free_read, held_read)] == [0, 0, 0, 0]
    stub = statistics.median(stub_ms)
    for took in (none_ms, free_ms, held_ms):
        assert statistics.median(took) < budget, (took, budget)
        # What the check adds over the same build with a reader that reads nothing.
        assert statistics.median(took) - stub <= 20 * settings.latency_budget_multiplier, (
            took,
            stub_ms,
        )


def test_a_promotion_racing_a_publish_is_held_at_the_next_write(queue: _Queue) -> None:
    """Eight promotions under covered keys run while the suite is published as required.
    A promotion whose read of the suites ran before the publish answered may land;
    fails when one that began after the publish answered is written without results,
    when a promotion answers anything but written or held, or when a source key is left
    fenced."""
    queue.publish(required=False)
    targets = [f"{PREFIX}race/{n}" for n in range(8)]
    for n in range(8):
        _source(queue, f"notes/race/{n}", _unlike())

    with ThreadPoolExecutor(max_workers=9) as pool:
        publish = pool.submit(queue.publish, required=True)
        racing = [pool.submit(_promote, queue, targets[n], f"notes/race/{n}") for n in range(8)]
        publish.result()
        first = [r.result().status_code for r in racing]

    assert set(first) <= {200, 409}, first
    # After the publish answered: text that landed is restated and written, and text
    # that did not is held. No promotion is written unchecked from here on.
    second = [_promote(queue, targets[n], f"notes/race/{n}").status_code for n in range(8)]
    assert second == first
    for n in range(8):
        fresh = _unlike()
        _source(queue, f"notes/race/{n}", fresh)  # answered at once: no fence is left
        held = _refusal(_promote(queue, targets[n], f"notes/race/{n}"))["held"]
        assert held == [_held_entry(targets[n], fresh, revision=2)]


async def test_an_approval_retried_after_results_writes_once(queue: _Queue, connected: Any) -> None:
    """An approval refused at its promotion leg, then sent again with the same
    idempotency key once results exist, then once more without one. Fails when the
    refusal is replayed for the key, or when the repeats leave a second live shared
    row, a second decision or a second `memory.promote` audit row."""
    _namespace_wide_definition(queue)
    candidate = await _draft(connected, queue)
    queue.publish(required=True, prefixes=("definition/",))
    key = {"Idempotency-Key": uuid.uuid4().hex}
    held = _refusal(_review(queue, candidate, **key))["held"][0]
    queue.record(held["content_sha256"], key=DEFINITION_KEY)

    again = _review(queue, candidate, **key)
    once_more = _review(queue, candidate)

    assert again.status_code == 200, again.text[:400]
    assert again.json()["promoted_to_shared"] is True
    assert once_more.status_code == 200, once_more.text[:400]
    assert once_more.json()["promoted_to_shared"] is False
    assert await _shared(connected, queue, DEFINITION_KEY) == DEFINITION
    assert await _shared_vectors(connected, queue) == [DEFINITION_KEY]
    scope = {"org": queue.org, "ns": NS, "cid": candidate}
    if pg.enabled():
        # The Postgres authority's queue keeps one row a candidate.
        decided = await pg.fetch(
            "SELECT status FROM loom.learning_candidates WHERE org = $1 AND namespace = $2 "
            "AND candidate_id = $3 AND status <> 'pending'",
            queue.org,
            NS,
            uuid.UUID(candidate),
        )
    else:
        decided = await connected.query_all(
            "SELECT status FROM loom.learnings_queue "
            "WHERE org = {org:String} AND namespace = {ns:String} "
            "AND toString(candidate_id) = {cid:String} AND status != 'pending' "
            "SETTINGS select_sequential_consistency = 1",
            params=scope,
        )
    assert [str(r["status"]) for r in decided] == ["promoted"]

    def _promotions() -> list[dict[str, Any]] | None:
        out = queue.call("audit.list", {"event_type": "memory.promote"}, "reviewer")
        return out["rows"] or None

    rows = wait_until(_promotions, max_wait=15, description="the promotion's audit row")
    assert len(rows) == 1 and json.loads(rows[0]["subject"])["memory_key"] == DEFINITION_KEY
