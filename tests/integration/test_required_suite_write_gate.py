"""Where a regression suite is required, every write of new served text under a key the
suite covers is refused with 409 `CHECKS_REQUIRED` until the suite holds satisfied
checks for that exact text, against a running server: a direct write, an update, a
restore, a copy, a move, an accepted proposal and a promoted draft. A write that serves
no new text (a delete, a pin, a tag, a lock) is written.

Every call carries a token. The runner is scripted: every case passes. No model is called.

Skips without LOOM_BASE_URL (tests/integration/conftest.py). The server may enforce auth
or not, and run under either storage authority; the in-process cases run under the
authority this process is configured for.
"""

from __future__ import annotations

import asyncio
import json
import statistics
import time
import uuid
from collections.abc import AsyncIterator, Iterator
from pathlib import Path
from typing import Any

import httpx
import pytest

from server.auth.jwt import mint_token
from server.core import pg
from server.core.ch import get_client, set_query_tag
from server.core.errors import BackendUnavailableError, ChecksRequiredError
from server.core.hashing import sha256_value
from server.memory.api.models_crud import MemoryDeleteInput, MemorySetInput
from server.memory.app.write import handle_memory_set
from server.memory.domain.suite_gate import SuiteAnswer
from server.memory.store import suite_gate
from server.settings import settings
from tests.integration._eventually import wait_until
from tests.integration._memory import retire_reversibly
from tests.integration._resources import unique_org
from tests.integration._suite_reads import SuiteReads
from tests.integration.test_curator_draft_candidate import KEY as DRAFT_KEY
from tests.integration.test_curator_draft_candidate import _Namespace, _seed
from tests.integration.test_proposal_checks_requirement import (
    CASES,
    KEY,
    NS,
    PREFIX,
    SUITE,
    TEXT,
    _Queue,
)

AGENT = "release-bot"
FREE_KEY = "notes/free"
REVISED = "Net revenue is gross revenue minus refunds, chargebacks and discounts."
ACTS = "an administrator of the namespace records passing results for content hash"


@pytest.fixture
def queue(control_plane_url: str) -> Iterator[_Queue]:
    with httpx.Client(base_url=control_plane_url, timeout=120) as http:
        yield _Queue(http)


def _held(r: httpx.Response, key: str = KEY, *, state: str = "missing") -> dict[str, Any]:
    """The detail of a suite's refusal that holds `key` alone."""
    assert r.status_code == 409, f"{r.status_code} {r.text[:400]}"
    detail: dict[str, Any] = r.json()["detail"]
    assert detail["code"] == "CHECKS_REQUIRED", detail
    assert (detail["category"], detail["retryable"]) == ("input", False), detail
    assert detail["held_total"] == 1 and len(detail["held"]) == 1, detail
    entry = detail["held"][0]
    assert (entry["memory_key"], entry["suite"], entry["state"]) == (key, SUITE, state), entry
    return detail


def _set(queue: _Queue, key: str, value: Any, who: str = "writer", **more: Any) -> httpx.Response:
    return queue.post(
        "memory.set", {"agent": AGENT, "memory_key": key, "value": value, **more}, who
    )


def _served(queue: _Queue, key: str = KEY) -> dict[str, Any]:
    return queue.call("memory.get", {"agent": AGENT, "memory_key": key}, "reviewer")


def _serves(queue: _Queue, value: Any, key: str = KEY) -> dict[str, Any]:
    """The read of `key` once it serves `value`: under the Postgres authority a write
    reaches the read after it answers."""

    def _read() -> dict[str, Any] | None:
        got = _served(queue, key)
        return got if got["found"] and got["value"] == value else None

    return wait_until(_read, max_wait=15, description=f"{key} to serve the written value")


def _landed(queue: _Queue) -> None:
    """A write of an uncovered key lands, so a later "nothing was written" is read after
    a write through the same path was stored."""
    stamp = f"a free note {uuid.uuid4().hex}"
    assert _set(queue, FREE_KEY, stamp).status_code == 200
    _serves(queue, stamp, FREE_KEY)


def _retired(queue: _Queue) -> None:
    """Polls with a sleep: an async test runs it in a thread, off the shared loop."""
    wait_until(lambda: not _served(queue)["found"], description="the retirement to be read")


async def _retire(org: str, key: str) -> None:
    """Tombstone `key` as an expiry does, so `memory.restore` can serve it again.

    A test awaits this on the loop the tests share: the store client and the Postgres
    pool belong to the loop that opened them. On a loop of its own, the pool it opened
    could not be closed while the shared loop held one, and stayed registered, so
    every later close in the process was refused."""
    if pg.enabled():
        await pg.open_pool()
    try:
        await retire_reversibly(
            MemoryDeleteInput(org=org, namespace=NS, agent=AGENT, memory_key=key)
        )
    finally:
        if pg.enabled():
            await pg.close_pool()


def test_set_update_and_update_by_id_are_refused_then_written_after_results(
    queue: _Queue,
) -> None:
    """Fails when a direct write, an update by key or an update by id stores new text
    under a covered key without satisfied checks, or is still refused once an
    administrator recorded passing results for that text."""
    queue.publish(required=True)
    detail = _held(_set(queue, KEY, TEXT))
    assert detail["held"][0] == {
        "memory_key": KEY,
        "suite": SUITE,
        "revision": 1,
        "state": "missing",
        "passed": 0,
        "failed": 0,
        "unavailable": 0,
        "content_sha256": sha256_value(TEXT),
    }
    _landed(queue)
    assert _served(queue)["found"] is False

    queue.record(sha256_value(TEXT))
    wrote = _set(queue, KEY, TEXT)
    assert wrote.status_code == 200, wrote.text
    memory_id = _serves(queue, TEXT)["memory_id"]

    second, third = REVISED, REVISED + " Taxes are excluded."
    # Results exist for the key under another text: this text's state is `outdated`.
    update = queue.post("memory.update", {"memory_key": KEY, "value": second}, "writer")
    assert _held(update, state="outdated")["held"][0]["content_sha256"] == sha256_value(second)
    by_id = {"memory_id": memory_id, "value": third}
    _held(queue.post("memory.update_by_id", by_id, "writer"), state="outdated")
    _landed(queue)
    assert _served(queue)["value"] == TEXT

    queue.record(sha256_value(second))
    updated = queue.call("memory.update", {"memory_key": KEY, "value": second}, "writer")
    assert updated["updated"] is True, updated
    _serves(queue, second)
    queue.record(sha256_value(third))
    assert queue.call("memory.update_by_id", by_id, "writer")["updated"] is True
    _serves(queue, third)


async def test_a_restore_of_unchecked_text_is_refused(queue: _Queue) -> None:
    """Fails when a restore of a retired key serves text the suite never checked: the
    text was written and retired before the suite was required. The retirement is the
    restorable kind; an explicit delete refuses its value for good."""
    assert _set(queue, KEY, TEXT).status_code == 200
    await asyncio.to_thread(_serves, queue, TEXT)
    await _retire(queue.org, KEY)
    await asyncio.to_thread(_retired, queue)
    queue.publish(required=True)

    restore = {"agent": AGENT, "memory_key": KEY}
    detail = _held(queue.post("memory.restore", restore, "writer"))
    assert detail["held"][0]["content_sha256"] == sha256_value(TEXT)
    await asyncio.to_thread(_landed, queue)
    assert _served(queue)["found"] is False

    queue.record(sha256_value(TEXT))
    assert queue.call("memory.restore", restore, "writer")["restored"] is True
    await asyncio.to_thread(_serves, queue, TEXT)


@pytest.mark.parametrize(
    "value",
    [TEXT, {"window": "Tue and Thu", "owner": None}],
    ids=["text", "object_with_a_null_field"],
)
async def test_a_refused_restore_of_a_high_row_names_the_read_that_serves_its_hash(
    queue: _Queue, value: Any
) -> None:
    """Fails when the refusal of a restore of a retired `high` row serves the hash to a
    request that carried no value, or names a read that has no hash for the key: it holds
    no live row, so its history alone serves the version the restore brings back. The
    writer follows the refusal to the end. An object with a null field can be served
    without the field, and the hash its key serves is then not the hash of the value
    sent: the history must answer the served one, or the results recorded under it
    admit nothing."""
    assert _set(queue, KEY, value, sensitivity="high").status_code == 200

    def _found() -> dict[str, Any] | None:
        got = _served(queue)
        return got if got["found"] else None

    # What the key serves, which for the object need not be the value sent.
    before = await asyncio.to_thread(
        wait_until, _found, max_wait=15, description="the written row to be served"
    )
    if isinstance(value, str):
        assert before["content_sha256"] == sha256_value(value)
    await _retire(queue.org, KEY)
    await asyncio.to_thread(_retired, queue)
    queue.publish(required=True)

    restore = {"agent": AGENT, "memory_key": KEY}
    detail = _held(queue.post("memory.restore", restore, "writer"))
    assert detail["held"][0]["content_sha256"] == ""
    assert before["content_sha256"] not in detail["message"]
    assert sha256_value(value) not in detail["message"]
    assert (
        "read the key's newest version with memory.history for its content hash"
        in detail["message"]
    )
    # The read by id has nothing for a key with no live row.
    by_id = {"memory_id": before["memory_id"]}
    assert queue.call("memory.get_by_id", by_id, "writer")["found"] is False
    newest = queue.call("memory.history", restore, "writer")["rows"][0]
    assert newest["tombstoned_at"] is not None, newest
    assert newest["content_sha256"] == before["content_sha256"]

    queue.record(newest["content_sha256"])
    assert queue.call("memory.restore", restore, "writer")["restored"] is True
    served = await asyncio.to_thread(_serves, queue, before["value"])
    assert served["content_sha256"] == before["content_sha256"]


def test_a_copy_and_a_move_onto_a_covered_key_are_refused_and_change_nothing(
    queue: _Queue,
) -> None:
    """Fails when a copy from another namespace or a move from an uncovered key puts
    unchecked text under a covered key, or when a refused move retires its source."""
    staging = "staging"
    both = mint_token(
        subject="mover",
        org=queue.org,
        namespaces=[NS, staging],
        roles=["writer"],
        ttl_seconds=600,
        is_service_account=True,
    )
    headers = {"Authorization": f"Bearer {both}"}

    def post(op: str, **body: Any) -> httpx.Response:
        return queue.http.post(f"/v1/{op}", json=body, headers=headers)

    source = {"org": queue.org, "namespace": staging, "agent": AGENT, "memory_key": "draft"}
    assert post("memory.set", **source, value=TEXT).status_code == 200
    scratch = "scratch/definition"
    # A type the write path compares with no peer: the move's destination is a new row.
    assert _set(queue, scratch, TEXT, memory_type="episodic").status_code == 200
    _serves(queue, TEXT, scratch)
    queue.publish(required=True)

    copy = {
        "from_org": queue.org,
        "from_namespace": staging,
        "memory_key": "draft",
        "from_agent": AGENT,
        "to_namespace": NS,
        "target_key": KEY,
        "target_agent": AGENT,
    }
    detail = _held(post("memory.copy_to", **copy))
    assert detail["held"][0]["content_sha256"] == sha256_value(TEXT)
    move = {"agent": AGENT, "from_key": scratch, "to_key": KEY}
    _held(queue.post("memory.move", move, "writer"))
    _landed(queue)
    assert _served(queue)["found"] is False
    # The refused move left its source served under its own key, with no redirect.
    kept = _served(queue, scratch)
    assert kept["found"] and kept["value"] == TEXT and "canonical_key" not in kept, kept

    queue.record(sha256_value(TEXT))
    copied = post("memory.copy_to", **copy)
    assert copied.status_code == 200 and copied.json()["copied"] is True, copied.text
    _serves(queue, TEXT)


def test_a_delete_a_pin_a_tag_and_a_lock_of_a_covered_key_are_written(queue: _Queue) -> None:
    """Fails when a write that serves no new text is held: the key's text was written
    before the suite was required and has no results."""
    assert _set(queue, KEY, TEXT).status_code == 200
    _serves(queue, TEXT)
    queue.publish(required=True)
    ident = {"agent": AGENT, "memory_key": KEY}

    pinned = queue.post("memory.pin", {**ident, "value": TEXT}, "writer")
    assert pinned.status_code == 200, pinned.text
    tagged = queue.call("memory.update", {"memory_key": KEY, "tags": ["reviewed"]}, "writer")
    assert tagged["updated"] is True, tagged
    locked = queue.call("memory.lock", {**ident, "mode": "no_delete", "reason": "audit"}, "author")
    assert locked["locked"] is True, locked
    assert queue.call("memory.unlock", ident, "author")["unlocked"] is True

    def _marked() -> bool:
        got = _served(queue)
        return bool(got["found"] and got["pinned"] and "reviewed" in got["tags"])

    wait_until(_marked, description="the pin and the tag to be read")
    assert _served(queue)["value"] == TEXT
    # New text under the same key is still held, by a pin with a new value too.
    _held(queue.post("memory.pin", {**ident, "value": REVISED}, "writer"))
    queue.call("memory.delete", ident, "writer")
    wait_until(lambda: not _served(queue)["found"], description="the delete to be read")


def test_the_refusal_names_the_hash_results_are_recorded_under(queue: _Queue) -> None:
    """Fails when the hash a refusal names is not the one `knowledge.suites.results`
    and `knowledge.suites.submit_results` key the text by: a pipeline that records
    results under the refusal's hash would never be let through."""
    queue.publish(required=True)
    value = {"definition": TEXT, "unit": "USD", "excludes": ["tax", "shipping"]}
    sha = _held(_set(queue, KEY, value))["held"][0]["content_sha256"]
    assert queue.results(sha)["state"] == "missing"
    queue.record(sha)
    assert queue.results(sha)["state"] == "satisfied"
    wrote = _set(queue, KEY, value)
    assert wrote.status_code == 200, wrote.text
    assert _serves(queue, value)["content_sha256"] == sha


def test_an_accept_still_answers_checks_required_per_key(queue: _Queue) -> None:
    """Fails when an acceptance of a covered key answers the write's 409 for the whole
    call, or a proposal, which serves nothing, is held when it is written."""
    queue.publish(required=True)
    free = queue.propose(key="notes/proposed", value="A note no suite covers.")
    sha = queue.propose()
    results = queue.accept({KEY: sha, "notes/proposed": free})
    assert (results[KEY]["decided"], results[KEY]["code"], results[KEY]["status"]) == (
        False,
        "checks_required",
        "proposed",
    ), results[KEY]
    assert results["notes/proposed"]["decided"] is True
    queue.record(sha)
    accepted = queue.accept({KEY: sha})[KEY]
    assert (accepted["decided"], accepted["status"]) == (True, "active"), accepted
    _serves(queue, TEXT)


def test_a_curator_draft_promotion_of_a_covered_key_leaves_the_draft_pending(
    control_plane_url: str, ch_client: Any
) -> None:
    """Fails when a draft is decided although its write was held, a fact is stored, or
    the refusal keeps the org's writer fence, which refuses the next review."""
    space = _Namespace(control_plane_url, "draft-held")
    cid = _seed(ch_client, space.org, space.ns)
    sha = space.drafts(space.alice)[0]["content_sha256"]
    published = space.ok(
        space.robot,
        "knowledge.suites.publish",
        suite="support",
        expected_revision=0,
        memory_keys=[],
        memory_key_prefixes=["curator/"],
        cases=CASES,
        required=True,
    )
    assert published["written"] is True and published["required"] is True, published

    promote = {"candidate_id": cid, "decision": "promote", "approved_sha256": sha}
    refused = space.post(space.alice, "learnings.review", **promote)
    assert refused.status_code == 409, refused.text
    detail = refused.json()["detail"]
    assert detail["code"] == "CHECKS_REQUIRED" and detail["held_total"] == 1, detail
    held = detail["held"][0]
    assert (held["memory_key"], held["suite"], held["state"]) == (DRAFT_KEY, "support", "missing")
    assert space.candidate(ch_client, cid)[0] == "pending"
    assert space.facts(ch_client) == []

    # The refusal released the org's writer fence: results are recorded under the hash
    # it named and the same review promotes the draft at once.
    outcomes = [{"case_id": c["case_id"], "candidate": "pass"} for c in CASES]
    space.ok(
        space.robot,
        "knowledge.suites.submit_results",
        suite="support",
        revision=1,
        memory_key=DRAFT_KEY,
        content_sha256=held["content_sha256"],
        outcomes=outcomes,
        config={"model": "scripted", "grader": "table"},
    )
    done = space.ok(space.alice, "learnings.review", **promote)
    assert done["new_status"] == "promoted", done
    # Under the Postgres authority the fact reaches ClickHouse after the review answers.
    wait_until(lambda: len(space.facts(ch_client)) == 1, description="the fact to be published")


def test_a_refused_write_retried_with_the_same_idempotency_key_is_written_after_results(
    queue: _Queue,
) -> None:
    """Fails when the refusal is stored under the request's idempotency key and
    replayed: the same request must be written once results exist."""
    queue.publish(required=True)
    body = {**queue.scope, "agent": AGENT, "memory_key": KEY, "value": TEXT}
    headers = {
        "Authorization": f"Bearer {queue.tokens['writer']}",
        "Idempotency-Key": uuid.uuid4().hex,
    }
    _held(queue.http.post("/v1/memory.set", json=body, headers=headers))
    queue.record(sha256_value(TEXT))
    again = queue.http.post("/v1/memory.set", json=body, headers=headers)
    assert again.status_code == 200, again.text
    _serves(queue, TEXT)


def test_the_message_carries_the_hash_and_the_role_over_http_mcp_and_loom_call(
    queue: _Queue,
    control_plane_url: str,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    tmp_path: Path,
) -> None:
    """Fails when a writer on any transport is refused without the hash to record
    results under, or without who records them."""
    from loom import cli

    queue.publish(required=True)
    sha = sha256_value(TEXT)
    expected = (
        f"'{KEY}' is held by required regression suite '{SUITE}' (revision 1, missing): "
        f"{ACTS} {sha} with knowledge.suites.submit_results, then send the same write again."
    )
    assert _held(_set(queue, KEY, TEXT))["message"] == expected

    call = {
        "jsonrpc": "2.0",
        "id": 1,
        "method": "tools/call",
        "params": {
            "name": "loom_memory_set",
            "arguments": {**queue.scope, "agent": AGENT, "memory_key": KEY, "value": TEXT},
        },
    }
    headers = {
        "Authorization": f"Bearer {queue.tokens['writer']}",
        "Mcp-Session-Id": uuid.uuid4().hex,
        "Accept": "application/json, text/event-stream",
    }
    answer = queue.http.post("/mcp", json=call, headers=headers)
    assert answer.status_code == 200 and "error" not in answer.json(), answer.text[:400]
    result = answer.json()["result"]
    assert result["isError"] is True, result
    assert expected in "".join(part.get("text", "") for part in result["content"])
    structured = result["structuredContent"]
    assert structured["code"] == "CHECKS_REQUIRED" and structured["held_total"] == 1, structured
    assert structured["held"][0]["content_sha256"] == sha
    queue.http.delete("/mcp", headers=headers)

    monkeypatch.setenv("HOME", str(tmp_path))
    monkeypatch.setenv("LOOM_API_KEY", queue.tokens["writer"])
    scope = ["--org", queue.org, "--namespace", NS, "--server", control_plane_url]
    sent = ["call", "memory.set", f"agent={AGENT}", f"memory_key={KEY}", f"value={TEXT}"]
    capsys.readouterr()
    assert cli.main([*sent, *scope]) != 0
    printed = capsys.readouterr()
    assert expected in printed.err + printed.out
    _landed(queue)
    assert _served(queue)["found"] is False


# ---------------------------------------------------------------- in this process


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


@pytest.fixture
def reader() -> Iterator[None]:
    """Whatever reader a test hands to the seam, the wired one is back after it."""
    wired = suite_gate._reader
    yield
    suite_gate.use_reader(wired)


async def _stored(ch: Any, org: str, key: str) -> list[dict[str, Any]]:
    """The rows of `key` in ClickHouse and, under the Postgres authority, its heads there."""
    rows: list[dict[str, Any]] = await ch.query_all(
        "SELECT value, pinned FROM loom.memory FINAL "
        "WHERE org = {org:String} AND memory_key = {key:String}",
        params={"org": org, "key": key},
    )
    if pg.enabled():
        async with pg.transaction() as conn:
            heads = await conn.fetch(
                "SELECT memory_key FROM loom.memory_current WHERE org = $1 AND memory_key = $2",
                org,
                key,
            )
        rows += [dict(h) for h in heads]
    return rows


async def test_a_suite_read_that_fails_refuses_the_write_and_commits_nothing(
    connected: Any, reader: None
) -> None:
    """Fails when a write of new served text is committed although the suites could not
    be read, or when a pin of text already served fails with the read."""
    org = unique_org("suite-read-fails")

    def _input(key: str, value: str, **more: Any) -> MemorySetInput:
        return MemorySetInput(
            org=org, namespace=NS, agent=AGENT, memory_key=key, value=value, **more
        )

    await handle_memory_set(_input("kept", "A fact written while the suites were readable."))

    async def _down(*_a: Any) -> SuiteAnswer:
        raise RuntimeError("the suites cannot be read")

    suite_gate.use_reader(_down)
    with pytest.raises(BackendUnavailableError, match="could not be read; nothing was written"):
        await handle_memory_set(_input("fresh", "A fact nobody checked."))
    with pytest.raises(BackendUnavailableError):
        await handle_memory_set(_input("kept", "A revision nobody checked."))
    assert await _stored(connected, org, "fresh") == []
    pinned = await handle_memory_set(
        _input("kept", "A fact written while the suites were readable.", pinned=True)
    )
    assert pinned.pinned is True

    async def _kept() -> bool:
        rows = await _stored(connected, org, "kept")
        return any(r.get("pinned") for r in rows) and not any(
            "nobody checked" in str(r.get("value")) for r in rows
        )

    for _ in range(100):
        if await _kept():
            break
        await asyncio.sleep(0.1)
    assert await _kept()


@pytest.mark.slow
async def test_writers_race_a_requirement_published_midway(
    control_plane_url: str, connected: Any, reader: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fails when a write that began after the publish of a requirement answered stores
    unchecked text under a covered key, when a write of an uncovered key is lost, when a
    write reads the suites more than once or reads result sets for an uncovered key, or
    when the read adds more than 20 ms to the median write."""
    writers, each = 16, 200
    with httpx.Client(base_url=control_plane_url, timeout=120) as http:
        queue = _Queue(http)
        org = queue.org
        queue.publish(required=False)
        done = 0
        midway = asyncio.Event()
        published_at: list[float] = []
        # (key, covered, started, written)
        sent: list[tuple[str, bool, float, bool]] = []

        async def publish() -> None:
            await midway.wait()
            await asyncio.to_thread(queue.publish, required=True)
            published_at.append(time.monotonic())

        async def writer(n: int) -> None:
            nonlocal done
            for i in range(each):
                covered = i % 2 == 0
                key = f"{PREFIX if covered else 'notes/'}w{n}/{i}"
                started = time.monotonic()
                try:
                    await handle_memory_set(
                        MemorySetInput(
                            org=org,
                            namespace=NS,
                            agent=AGENT,
                            memory_key=key,
                            memory_type="episodic",
                            value=f"text {n}/{i} {uuid.uuid4().hex}",
                        )
                    )
                    written = True
                except ChecksRequiredError:
                    written = False
                sent.append((key, covered, started, written))
                done += 1
                if done >= writers * each // 3:
                    midway.set()

        await asyncio.gather(publish(), *(writer(n) for n in range(writers)))
        (after,) = published_at

    assert len(sent) == writers * each
    assert all(written for _, covered, _, written in sent if not covered)
    late = [key for key, covered, started, written in sent if covered and started > after]
    assert late, "no covered write began after the publish answered"
    assert not [
        k for k, covered, started, written in sent if covered and started > after and written
    ]
    refused = {key for key, covered, _, written in sent if covered and not written}
    in_flight = [k for k, covered, started, written in sent if covered and started <= after]
    let_through = [k for k in in_flight if k not in refused]
    print(
        f"\nrace: {len(sent)} writes, {len(late)} covered writes began after the publish and "
        f"were refused, {len(let_through)} of {len(in_flight)} covered writes that began "
        f"before it were written"
    )
    # The keys the authority holds: a write that answered is committed there.
    if pg.enabled():
        async with pg.transaction() as conn:
            heads = await conn.fetch(
                "SELECT memory_key FROM loom.memory_current WHERE org = $1 AND namespace = $2",
                org,
                NS,
            )
        keys = {str(h["memory_key"]) for h in heads}
    else:
        stored = await connected.query_all(
            "SELECT DISTINCT memory_key FROM loom.memory FINAL "
            "WHERE org = {org:String} AND namespace = {ns:String}",
            params={"org": org, "ns": NS},
        )
        keys = {str(r["memory_key"]) for r in stored}
    assert keys == {key for key, _, _, written in sent if written}
    assert not keys & refused

    def _free(n: int) -> MemorySetInput:
        return MemorySetInput(
            org=org,
            namespace=NS,
            agent=AGENT,
            memory_key=f"notes/measured/{n}",
            memory_type="episodic",
            value=f"measured {n} {uuid.uuid4().hex}",
        )

    # One read of the suites for a write of an uncovered key and no read of the result
    # sets; one of each for a covered key.
    tag = f"suite-gate-{uuid.uuid4().hex}"
    reads = SuiteReads(monkeypatch)
    set_query_tag(f"{tag}-free")
    await handle_memory_set(_free(-1))
    set_query_tag(f"{tag}-covered")
    with pytest.raises(ChecksRequiredError):
        await handle_memory_set(_free(-2).model_copy(update={"memory_key": f"{PREFIX}measured"}))
    set_query_tag("")
    assert await reads.of(connected, f"{tag}-free") == {"suites": 1, "results": 0}
    assert await reads.of(connected, f"{tag}-covered") == {"suites": 1, "results": 1}

    # The added median: the same writes with a reader that reads nothing, interleaved.
    wired = suite_gate._reader

    async def _none(org_: str, ns: str, pairs: Any, _ch: Any) -> SuiteAnswer:
        return SuiteAnswer(frozenset((org_, ns, k, sha) for k, sha in pairs))

    timed: dict[bool, list[float]] = {True: [], False: []}
    for n in range(120):
        real = n % 2 == 0
        suite_gate.use_reader(wired if real else _none)
        started = time.perf_counter()
        await handle_memory_set(_free(n))
        timed[real].append((time.perf_counter() - started) * 1000)
    suite_gate.use_reader(wired)
    with_read, without = statistics.median(timed[True]), statistics.median(timed[False])
    added = with_read - without
    print(
        f"write p50 with the suite read {with_read:.1f} ms, without {without:.1f} ms, "
        f"added {added:.1f} ms"
    )
    assert added <= 20 * settings.latency_budget_multiplier, json.dumps(timed)
