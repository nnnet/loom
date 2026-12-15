"""`memory.proposals` answers each returned proposal's own preview, whatever page is cut:
the text is read after the page is located, by the located row. `order` names the end of
the queue the listing and its page start from. Each row names the source its writer
stated and whether the caller can still read it, and the other keys whose pending
proposal holds the same text. A cursor reads a queue past the scan cap a page at a time,
each pending proposal once, while proposals are filed and decided."""

from __future__ import annotations

import asyncio
import json
import math
import time
import uuid
from collections import Counter
from collections.abc import AsyncIterator, Callable, Sequence
from datetime import UTC, datetime, timedelta
from itertools import pairwise
from typing import Any

import httpx
import pytest

from server.core import pg
from server.memory.store import learnings as learnings_repo
from server.settings import settings
from server.settings.catalog import OP_BUDGETS_P99_MS
from tests.integration._eventually import eventually
from tests.integration._in_process import stores
from tests.integration._resources import minted_identity, past_rate_limit, unique_org

_TEXTS = {
    "deploy_window": "Deploys run on Tuesday mornings before ten",
    "standup_time": "The weekly planning call starts at half past nine",
    # Longer than the preview: the listing answers its first 400 bytes as stored.
    "runbook": "Restart the ingest workers one zone at a time. " * 20,
}


async def test_each_page_carries_the_previews_of_its_own_rows(
    control_plane_url: str, mint_test_token: Callable[..., str]
) -> None:
    """Fails when a page of one or two holds other rows than the newest, or when a page's
    preview is another row's, is missing, or is cut elsewhere than the first 400 bytes of
    the stored value."""
    who = minted_identity(mint_test_token, "proposals-listing")
    scope = {"org": who["org"], "namespace": who["namespace"]}
    headers = {"Authorization": f"Bearer {who['token']}"}
    # The value is stored as JSON, and the preview is cut from what is stored.
    previews = {key: json.dumps(text)[:400] for key, text in _TEXTS.items()}
    assert len(json.dumps(_TEXTS["runbook"])) > 400

    async with httpx.AsyncClient(base_url=control_plane_url, timeout=120) as client:

        async def post(op: str, body: dict[str, Any]) -> dict[str, Any]:
            r = await client.post(f"/v1/{op}", json=body, headers=headers)
            assert r.status_code == 200, r.text
            answer: dict[str, Any] = r.json()
            return answer

        for key, text in _TEXTS.items():
            wrote = await post(
                "memory.set",
                {
                    **scope,
                    "agent": "release-bot",
                    "memory_key": key,
                    "value": text,
                    "proposed": True,
                },
            )
            assert wrote["status"] == "proposed", wrote

        async def every_proposal_listed() -> bool:
            counted = await post("memory.proposals", {**scope, "count_only": True})
            return bool(counted["total"] == len(_TEXTS))

        # Under the Postgres authority a proposal is listed once its write is published.
        # Under the ClickHouse authority the write stored it, and the listing is read once.
        if (await client.get("/v1/health")).json()["storage_authority"] == "postgres":
            await eventually(every_proposal_listed, description="the three proposals listed")

        every = await post("memory.proposals", scope)
        assert every["total"] == 3
        assert {p["memory_key"]: p["value_preview"] for p in every["proposals"]} == previews

        # Newest first; the proposals written within one second go by id.
        assert _in_written_order(every["proposals"][::-1], list(_TEXTS))
        # A page of one or two rows from the newest end, each with its own text.
        for limit in (1, 2):
            page = await post("memory.proposals", {**scope, "limit": limit})
            assert page["total"] == 3
            assert [p["memory_key"] for p in page["proposals"]] == [
                p["memory_key"] for p in every["proposals"][:limit]
            ]
            for p in page["proposals"]:
                assert p["value_preview"] == previews[p["memory_key"]]

        named = await post("memory.proposals", {**scope, "memory_keys": ["runbook"]})
        assert [(p["memory_key"], p["value_preview"]) for p in named["proposals"]] == [
            ("runbook", previews["runbook"])
        ]


async def test_order_oldest_lists_the_longest_waiting_first(
    control_plane_url: str, mint_test_token: Callable[..., str]
) -> None:
    """Fails when `order="oldest"` answers another end of the queue than its oldest rows,
    cuts a page from the newest end, or changes what `count_only` counts."""
    who = minted_identity(mint_test_token, "proposals-order")
    scope = {"org": who["org"], "namespace": who["namespace"]}
    headers = {"Authorization": f"Bearer {who['token']}"}
    written = list(_TEXTS)

    async with httpx.AsyncClient(base_url=control_plane_url, timeout=120) as client:

        async def post(op: str, body: dict[str, Any]) -> dict[str, Any]:
            r = await client.post(f"/v1/{op}", json=body, headers=headers)
            assert r.status_code == 200, r.text
            answer: dict[str, Any] = r.json()
            return answer

        # Written within a second or so: `created_at` counts seconds, and the ids order
        # the ones it ties.
        for key in written:
            wrote = await post(
                "memory.set",
                {
                    **scope,
                    "agent": "release-bot",
                    "memory_key": key,
                    "value": _TEXTS[key],
                    "proposed": True,
                },
            )
            assert wrote["status"] == "proposed", wrote

        async def every_proposal_listed() -> bool:
            counted = await post("memory.proposals", {**scope, "count_only": True})
            return bool(counted["total"] == len(written))

        # Under the Postgres authority a proposal is listed once its write is published.
        await eventually(every_proposal_listed, description="the three proposals listed")

        oldest = await post("memory.proposals", {**scope, "order": "oldest"})
        assert _in_written_order(oldest["proposals"], written)
        assert oldest["total"] == 3 and "ignored_args" not in oldest
        newest = await post("memory.proposals", {**scope, "order": "newest"})
        # The same rows either way, and the default is the newest end.
        assert newest["proposals"] == oldest["proposals"][::-1]
        assert (await post("memory.proposals", scope))["proposals"] == newest["proposals"]

        # A page is cut from the end the order names, each row with its own text.
        page = await post("memory.proposals", {**scope, "order": "oldest", "limit": 2})
        assert page["total"] == 3
        assert page["proposals"] == oldest["proposals"][:2]

        for order in ("newest", "oldest"):
            counted = await post("memory.proposals", {**scope, "count_only": True, "order": order})
            assert counted["total"] == 3 and counted["proposals"] == []

        unknown = await client.post(
            "/v1/memory.proposals", json={**scope, "order": "key"}, headers=headers
        )
        assert unknown.status_code == 422, unknown.text


def _in_written_order(proposals: list[dict[str, Any]], written: list[str]) -> bool:
    """Whether `proposals`, listed oldest first, hold each key of `written` once, by
    `created_at`, and those written in different seconds in the order written. Within
    one second the listing goes by id, which no write order names."""
    place = {key: n for n, key in enumerate(written)}
    return (
        sorted(p["memory_key"] for p in proposals) == sorted(written)
        and all(a["created_at"] <= b["created_at"] for a, b in pairwise(proposals))
        and all(
            place[a["memory_key"]] < place[b["memory_key"]]
            for a, b in pairwise(proposals)
            if a["created_at"] != b["created_at"]
        )
    )


class _Desk:
    """One namespace of a fresh org, with a call as each of its people: `admin` (a
    namespace administrator), `writer`, and `narrowed`, a writer whose token reads the
    rows of user `u-1` alone."""

    def __init__(
        self, client: httpx.AsyncClient, mint: Callable[..., str], label: str, authority: str
    ) -> None:
        self.client = client
        # The storage authority of the server under test.
        self.postgres = authority == "postgres"
        self.org, self.namespace = unique_org(label), label
        self.scope = {"org": self.org, "namespace": self.namespace}
        self.tokens = {
            "admin": mint(org=self.org, namespaces=[label], roles=["admin"], subject="avery"),
            "writer": mint(org=self.org, namespaces=[label], roles=["writer"], subject="wren"),
            "narrowed": mint(
                org=self.org,
                namespaces=[label],
                roles=["writer"],
                subject="nico",
                read_scope="own_user",
                read_user_id="u-1",
            ),
        }

    async def call(self, op: str, body: dict[str, Any], *, who: str = "writer") -> dict[str, Any]:
        r = await past_rate_limit(
            lambda: self.client.post(
                f"/v1/{op}",
                json={**self.scope, **body},
                headers={"Authorization": f"Bearer {self.tokens[who]}"},
            )
        )
        assert r.status_code == 200, f"{op}: {r.status_code} {r.text[:400]}"
        answer: dict[str, Any] = r.json()
        return answer

    async def propose(self, key: str, trace: str, **fields: Any) -> None:
        """A pending proposal under `key` whose writer states `trace` as its source."""
        wrote = await self.call(
            "memory.set",
            {
                "agent": "release-bot",
                "memory_key": key,
                "value": f"What the team agreed about {key}",
                "proposed": True,
                "source_trace": trace,
                **fields,
            },
        )
        assert wrote["status"] == "proposed", wrote

    async def published(self, n: int) -> None:
        """The `n` proposals a case wrote are in ClickHouse, which the listing and a run's
        close read. Under the Postgres authority a write of a new key answers at its
        commit and is published afterwards, so this waits until the namespace counts
        them. Under the ClickHouse authority the write stored the row: nothing waits,
        and a row that lands late fails the case."""
        if self.postgres:
            await _counted(self, n)

    async def listed(self, *, who: str = "writer") -> dict[str, dict[str, Any]]:
        """Every listed proposal by key, as `who` reads it."""
        answer = await self.call("memory.proposals", {}, who=who)
        return {p["memory_key"]: p for p in answer["proposals"]}

    async def source(self, key: str, *, who: str = "writer") -> dict[str, Any]:
        source: dict[str, Any] = (await self.listed(who=who))[key]["source"]
        return source

    async def say(self, thread: str, text: str, *, user: str = "-") -> None:
        """One recorded turn of `thread`, in a namespace that records conversations."""
        await self.call("conversation.set_logging", {"enabled": True}, who="admin")
        await self.call(
            "conversation.append",
            {
                "agent": "release-bot",
                "thread_id": thread,
                "role": "user",
                "content": text,
                "user_id": user,
            },
        )


@pytest.fixture
async def desk(
    control_plane_url: str, mint_test_token: Callable[..., str], request: pytest.FixtureRequest
) -> AsyncIterator[_Desk]:
    label = "src-" + request.node.name.removeprefix("test_").replace("_", "-")[:24].strip("-")
    async with httpx.AsyncClient(base_url=control_plane_url, timeout=120) as client:
        authority = str((await client.get("/v1/health")).json()["storage_authority"])
        yield _Desk(client, mint_test_token, label, authority)


def _reasons(proposal: dict[str, Any]) -> list[str]:
    return [reason["code"] for reason in proposal["advice_reasons"]]


_UNAVAILABLE = {"kind": "conversation", "refs": [], "state": "unavailable"}


async def test_a_deleted_source_reads_unavailable_with_no_ref(desk: _Desk) -> None:
    """Fails when a proposal that names a stored conversation does not serve the thread
    as readable, or when, once the conversation is deleted, it keeps the reference, a
    readable state, or carries no `source_unavailable` reason."""
    await desk.say("thr-standup", "We deploy on Tuesday mornings")
    await desk.propose("deploy_day", "conversation:thr-standup")
    await desk.propose("typed_in", "")
    await desk.published(2)

    async def readable() -> bool:
        return (await desk.source("deploy_day"))["state"] == "readable"

    await eventually(readable, description="the stored conversation read as the source")
    listed = await desk.listed()
    assert listed["deploy_day"]["source"] == {
        "source_class": "extracted",
        "kind": "conversation",
        "refs": ["thr-standup"],
        "state": "readable",
    }
    assert "source_unavailable" not in _reasons(listed["deploy_day"])
    # A row with no trace is not one whose source cannot be read.
    assert listed["typed_in"]["source"] == {
        "source_class": "asserted",
        "kind": "manual",
        "refs": [],
        "state": "not_recorded",
    }
    # memory.provenance names the same kind and reads the same thread.
    asked = {"agent": "release-bot", "memory_key": "deploy_day"}
    told = await desk.call("memory.provenance", asked)
    assert (told["source_kind"], told["thread_id"], told["thread_exists"]) == (
        "conversation",
        "thr-standup",
        True,
    )

    await desk.call(
        "conversation.delete",
        {"agent": "release-bot", "thread_id": "thr-standup", "confirm_thread_id": "thr-standup"},
        who="admin",
    )

    async def unavailable() -> bool:
        return (await desk.source("deploy_day"))["state"] == "unavailable"

    await eventually(unavailable, description="the deleted conversation read as unavailable")
    after = (await desk.listed())["deploy_day"]
    assert after["source"] == {"source_class": "extracted", **_UNAVAILABLE}
    assert _reasons(after)[-1] == "source_unavailable"
    assert after["advice_reasons"][-1]["title"] == "Source cannot be read"
    assert (await desk.call("memory.provenance", asked))["thread_exists"] is False


async def test_a_source_outside_the_callers_scope_reads_the_same_as_a_deleted_one(
    desk: _Desk,
) -> None:
    """Fails when a token narrowed to one user can tell, from any field of `source`, a
    conversation of another user from one that does not exist, or is served the thread
    of its own user's conversation, which `conversation.get` refuses it."""
    await desk.say("thr-theirs", "Their private planning notes", user="u-2")
    await desk.say("thr-mine", "My own planning notes", user="u-1")
    await desk.propose("names_theirs", "conversation:thr-theirs", user_id="u-1")
    await desk.propose("names_nothing", "conversation:thr-never-written", user_id="u-1")
    await desk.propose("names_mine", "conversation:thr-mine", user_id="u-1")
    await desk.published(3)

    async def stored() -> bool:
        listed = await desk.listed()
        return {listed[key]["source"]["state"] for key in ("names_theirs", "names_mine")} == {
            "readable"
        }

    # The whole namespace reads both threads: the other user's does exist.
    await eventually(stored, description="both conversations stored")
    narrowed = await desk.listed(who="narrowed")
    assert sorted(narrowed) == ["names_mine", "names_nothing", "names_theirs"]
    assert narrowed["names_theirs"]["source"] == narrowed["names_nothing"]["source"]
    assert narrowed["names_theirs"]["source"] == {"source_class": "extracted", **_UNAVAILABLE}
    # No op that opens a thread serves a narrowed token, so its own user's thread reads the same.
    assert narrowed["names_mine"]["source"] == narrowed["names_nothing"]["source"]
    asked = {"agent": "release-bot", "user_id": "u-1", "memory_key": "names_mine"}
    assert (await desk.call("memory.provenance", asked))["thread_exists"] is True
    told = await desk.call("memory.provenance", asked, who="narrowed")
    assert (told["thread_id"], told["thread_exists"], told["thread_title"]) == (
        "thr-mine",
        False,
        "",
    )


async def test_a_private_candidate_reads_unavailable_to_a_writer(desk: _Desk) -> None:
    """Fails when a writer learns from `source` that a private review candidate exists,
    or an administrator, who reads the candidate, is not served it."""
    from server.core.ch import get_client
    from server.memory.store import learnings as repository
    from server.memory.store.rows import next_version

    private, ordinary = str(uuid.uuid4()), str(uuid.uuid4())
    store = get_client()
    await store.connect()
    try:
        for candidate, kind in ((private, "query_history"), (ordinary, "conversation_seeder")):
            await repository.insert_row(
                dict(
                    org=desk.org,
                    namespace=desk.namespace,
                    candidate_id=candidate,
                    memory_key=f"definition/{candidate}",
                    memory_type="definition",
                    proposed_value=json.dumps({"term": "ARR", "body": "a draft"}),
                    supporter_count=0,
                    confidence_avg=1.0,
                    supporters=[],
                    rationale="a draft",
                    source_kind=kind,
                    agent="-",
                    status="pending",
                    proposed_at=datetime(2026, 1, 1),
                    version=next_version(),
                ),
                ch=store,
            )
    finally:
        await store.disconnect()
    await desk.propose("from_private", f"learning:{private}")
    await desk.propose("from_ordinary", f"learning:{ordinary}")
    await desk.propose("from_none", f"learning:{uuid.uuid4()}")
    await desk.published(3)

    writer = await desk.listed(who="writer")
    hidden = {"source_class": "extracted", "kind": "learning", "refs": [], "state": "unavailable"}
    assert writer["from_private"]["source"] == hidden
    # The same answer as for a candidate that does not exist.
    assert writer["from_none"]["source"] == hidden
    assert writer["from_ordinary"]["source"] == {**hidden, "refs": [ordinary], "state": "readable"}
    admin = await desk.listed(who="admin")
    assert admin["from_private"]["source"] == {**hidden, "refs": [private], "state": "readable"}
    assert admin["from_none"]["source"] == hidden


async def test_a_contrast_proposal_names_both_sessions(desk: _Desk) -> None:
    """Fails when a contrast whose two sessions each hold a run is not served both
    sessions in the trace's order, or one with an unknown session serves the other."""
    for session in ("sess-bad", "sess-good"):
        await desk.call(
            "run.begin", {"agent": "release-bot", "goal": "ship it", "session_id": session}
        )
    await desk.propose("both_known", "contrast:sess-bad<sess-good")
    await desk.propose("one_unknown", "contrast:sess-bad<sess-never-run")
    await desk.published(2)

    async def both() -> bool:
        return (await desk.source("both_known"))["state"] == "readable"

    await eventually(both, description="both sessions' runs read")
    listed = await desk.listed()
    assert listed["both_known"]["source"] == {
        "source_class": "derived",
        "kind": "contrast",
        "refs": ["sess-bad", "sess-good"],
        "state": "readable",
    }
    assert listed["one_unknown"]["source"] == {
        "source_class": "derived",
        "kind": "contrast",
        "refs": [],
        "state": "unavailable",
    }


async def test_a_document_source_reads_the_namespaces_own_document(
    desk: _Desk, mint_test_token: Callable[..., str]
) -> None:
    """Fails when a proposal that names a live document of its namespace does not serve
    the address, or one that names an address only another namespace holds does."""
    await desk.call(
        "knowledge.add",
        {
            "content": "Deploys run on Tuesday.",
            "source_uri": "runbooks/deploy.md",
            "title": "Deploy",
        },
    )
    # The same org, another namespace: its document is not this namespace's source.
    elsewhere = mint_test_token(org=desk.org, namespaces=["other-desk"], roles=["writer"])
    r = await desk.client.post(
        "/v1/knowledge.add",
        json={
            "org": desk.org,
            "namespace": "other-desk",
            "content": "Invoices close on Friday.",
            "source_uri": "runbooks/invoices.md",
            "title": "Invoices",
        },
        headers={"Authorization": f"Bearer {elsewhere}"},
    )
    assert r.status_code == 200, r.text
    await desk.propose(
        "from_own", "curated_doc://runbooks/deploy.md#Deploys#Windows", user_id="u-1"
    )
    await desk.propose("from_theirs", "curated_doc://runbooks/invoices.md#Close", user_id="u-1")
    await desk.published(2)

    async def own() -> bool:
        return (await desk.source("from_own"))["state"] == "readable"

    await eventually(own, description="the namespace's document read as the source")
    # A document is the namespace's under any read scope: a token narrowed to the
    # proposals' user reads the same sources as the whole namespace.
    for who in ("writer", "narrowed"):
        listed = await desk.listed(who=who)
        assert listed["from_own"]["source"] == {
            "source_class": "imported",
            "kind": "document",
            "refs": ["runbooks/deploy.md"],
            "state": "readable",
        }, who
        assert listed["from_theirs"]["source"] == {
            "source_class": "imported",
            "kind": "document",
            "refs": [],
            "state": "unavailable",
        }, who


async def test_a_namespace_that_keeps_no_transcripts_still_advises_accept(desk: _Desk) -> None:
    """Fails when a proposal whose conversation was never kept loses the `accept` its
    graded runs earned, or is listed without the reason that says so."""
    await desk.propose("lesson_kept", "conversation:thr-not-recorded")
    # A run's close keeps the keys of `memories_used` that ClickHouse holds.
    await desk.published(1)
    for _ in range(2):
        began = await desk.call(
            "run.begin", {"agent": "release-bot", "goal": "review", "session_id": "pr-7"}
        )
        await desk.call(
            "run.complete",
            {"run_id": began["run_id"], "status": "completed", "memories_used": ["lesson_kept"]},
        )
    await desk.call(
        "run.grade",
        {"session_id": "pr-7", "grade": "pass", "source": "maintainer", "ref": "review-7"},
        who="admin",
    )

    async def graded() -> bool:
        return (await desk.listed())["lesson_kept"]["graded_passes"] == 2

    await eventually(graded, description="both graded runs counted")
    row = (await desk.listed())["lesson_kept"]
    assert row["source"]["state"] == "unavailable"
    assert (row["ready"], row["advice"]) == ("accept", "accept")
    assert _reasons(row) == ["policy_ready", "source_unavailable"]


_STRESS_ROWS = 500
_STRESS_READS = 20


async def _seed_stress(ch_client: Any, org: str, namespace: str) -> None:
    """500 pending proposals over the five kinds, a hundred a kind, each naming a source
    of its own that exists: rows written straight to the store, as no op writes 500
    proposals inside this test's time. The learnings go to the queue the storage
    authority keeps."""
    now = datetime.now(UTC).replace(tzinfo=None, microsecond=0)
    version = int(now.timestamp() * 1_000_000_000)
    kinds = ("conversation", "learning", "run", "contrast", "document")
    candidates = [str(uuid.uuid4()) for _ in range(_STRESS_ROWS)]
    traces = {
        "conversation": lambda i: f"conversation:thr-{i}",
        "learning": lambda i: f"learning:{candidates[i]}",
        "run": lambda i: f"run:run-{i}",
        "contrast": lambda i: f"contrast:bad-{i}<good-{i}",
        "document": lambda i: f"curated_doc://stress/{i % 10}.md#Section",
    }
    of_kind = {kind: [i for i in range(_STRESS_ROWS) if kinds[i % 5] == kind] for kind in kinds}
    ch_client.insert(
        "loom.memory",
        [
            [
                org,
                namespace,
                "release-bot",
                str(uuid.uuid4()),
                f"stress_{i:03d}",
                "lesson",
                json.dumps(f"lesson {i}"),
                "proposed",
                "process:seed",
                "ab" * 32,
                traces[kinds[i % 5]](i),
                "derived",
                now,
                version + i,
            ]
            for i in range(_STRESS_ROWS)
        ],
        column_names=[
            "org",
            "namespace",
            "agent",
            "memory_id",
            "memory_key",
            "memory_type",
            "value",
            "status",
            "actor",
            "content_sha256",
            "source_trace",
            "source_class",
            "created_at",
            "version",
        ],
    )
    ch_client.insert(
        "loom.conversations",
        [
            [org, namespace, "release-bot", f"thr-{i}", f"msg-{i}", "user", "a turn"]
            for i in of_kind["conversation"]
        ],
        column_names=["org", "namespace", "agent", "thread_id", "msg_id", "role", "content"],
    )
    learnings = [
        {
            "org": org,
            "namespace": namespace,
            "candidate_id": candidates[i],
            "memory_key": f"lesson/{i}",
            "memory_type": "lesson",
            "proposed_value": "a rule",
            "source_kind": "review",
            "proposed_at": now,
            "version": version + i,
        }
        for i in of_kind["learning"]
    ]
    if pg.enabled():
        async with stores():
            for row in learnings:
                await learnings_repo.insert_row({**row, "status": "pending"})
    else:
        ch_client.insert(
            "loom.learnings_queue",
            [list(row.values()) for row in learnings],
            column_names=list(learnings[0]),
        )
    runs = [(f"run-{i}", "-") for i in of_kind["run"]]
    runs += [
        (f"run-{side}-{i}", f"{side}-{i}") for i in of_kind["contrast"] for side in ("bad", "good")
    ]
    ch_client.insert(
        "loom.agent_runs",
        [
            [org, namespace, "release-bot", session, run, "completed", version]
            for run, session in runs
        ],
        column_names=["org", "namespace", "agent", "session_id", "run_id", "status", "version"],
    )


async def test_a_page_of_500_proposals_with_sources_stays_inside_the_budget(
    desk: _Desk, ch_client: Any
) -> None:
    """Fails when a listing of 500 proposals whose sources are read is over the op's
    budget at the 95th percentile of 20 calls, or when a source of the page is not
    read."""
    for i in range(10):
        await desk.call(
            "knowledge.add",
            {"content": f"Section {i} of the runbook.", "source_uri": f"stress/{i}.md"},
        )
    await _seed_stress(ch_client, desk.org, desk.namespace)

    async def page() -> dict[str, Any]:
        return await desk.call("memory.proposals", {"limit": _STRESS_ROWS})

    async def every_source_read() -> bool:
        states = [p["source"]["state"] for p in (await page())["proposals"]]
        return states == ["readable"] * _STRESS_ROWS

    await eventually(every_source_read, max_wait=60, description="500 readable sources listed")
    took = []
    for _ in range(_STRESS_READS):
        started = time.perf_counter()
        answer = await page()
        took.append(time.perf_counter() - started)
        assert len(answer["proposals"]) == _STRESS_ROWS and "degraded" not in answer
    p95 = sorted(took)[math.ceil(len(took) * 0.95) - 1]
    budget = OP_BUDGETS_P99_MS["memory.proposals"] * settings.latency_budget_multiplier / 1000
    print(
        f"\nmemory.proposals, {_STRESS_ROWS} proposals with sources, {_STRESS_READS} calls:"
        f" p50 {sorted(took)[len(took) // 2] * 1000:.0f} ms, p95 {p95 * 1000:.0f} ms,"
        f" budget {budget * 1000:.0f} ms"
    )
    assert p95 <= budget, (
        f"a page of 500 took {p95 * 1000:.0f} ms at p95, budget {budget * 1000:.0f} ms"
    )


_SAME = "Refunds are paid within fourteen days of the request"


def _same_text(proposal: dict[str, Any]) -> tuple[list[str], int]:
    return proposal["same_text_keys"], proposal["same_text_total"]


async def _propose_a_pair(desk: _Desk) -> None:
    """Two pending proposals of one text, `refund_window` then `refund_window_copy`, and
    one of another text, each listed."""
    for key in ("refund_window", "refund_window_copy"):
        await desk.propose(key, "", value=_SAME)
    await desk.propose("standup_time", "")

    async def listed() -> bool:
        return len(await desk.listed()) == 3

    # Under the Postgres authority a proposal is listed once its write is published.
    await eventually(listed, description="the three proposals listed")


async def test_a_key_filter_still_names_the_other_key(desk: _Desk) -> None:
    """Fails when a listing narrowed to one key of a pair, which returns no row of the
    other key, does not name that key, or when a proposal of another text is marked."""
    await _propose_a_pair(desk)
    pair = {"refund_window": "refund_window_copy", "refund_window_copy": "refund_window"}
    for narrowed in ({"memory_keys": ["refund_window"]}, {"prefix": "refund_window", "limit": 1}):
        answer = await desk.call("memory.proposals", {"order": "oldest", **narrowed})
        [row] = answer["proposals"]
        # The key filter returns the key named; the page of one, either key of the pair,
        # as two proposals written within one second go by id.
        assert row["memory_key"] in (["refund_window"] if "memory_keys" in narrowed else pair)
        assert _same_text(row) == ([pair[row["memory_key"]]], 1), narrowed
        assert _reasons(row)[-1] == "same_text_pending" and "degraded" not in answer
        assert row["advice_reasons"][-1]["title"] == "Same text also proposed"
    alone = (await desk.listed())["standup_time"]
    assert _same_text(alone) == ([], 0) and "same_text_pending" not in _reasons(alone)
    # A count compares nothing and answers no row.
    counted = await desk.call("memory.proposals", {"count_only": True})
    assert counted["total"] == 3 and counted["proposals"] == []


async def test_a_pair_split_by_the_limit_is_named_on_both_rows(desk: _Desk) -> None:
    """Fails when a page that holds one row of a pair does not name the key of the row
    on the other page."""
    await _propose_a_pair(desk)
    pages = {}
    for order in ("oldest", "newest"):
        answer = await desk.call(
            "memory.proposals", {"prefix": "refund_window", "order": order, "limit": 1}
        )
        [pages[order]] = answer["proposals"]
    # The two ends of a queue of two are its two rows, whichever second each was written in.
    assert {pages["oldest"]["memory_key"], pages["newest"]["memory_key"]} == {
        "refund_window",
        "refund_window_copy",
    }
    assert _same_text(pages["oldest"]) == ([pages["newest"]["memory_key"]], 1)
    assert _same_text(pages["newest"]) == ([pages["oldest"]["memory_key"]], 1)


_ONE_TEXT_KEYS = 2000


async def test_a_queue_at_the_scan_cap_with_one_text_lists_five_keys_and_the_total(
    desk: _Desk, ch_client: Any
) -> None:
    """Fails when a row of a page of 500, in a queue of 2,000 pending proposals that hold
    one text under 2,000 keys, lists more than five keys or a total short of the other
    1,999, when one call compares the hashes in more than one statement, or when the
    listing is over the op's budget at the 95th percentile of 20 calls."""
    assert _ONE_TEXT_KEYS == settings.memory_proposals_scan_cap
    now = datetime.now(UTC).replace(tzinfo=None, microsecond=0)
    version = int(now.timestamp() * 1_000_000_000)
    keys = [f"same_{i:04d}" for i in range(_ONE_TEXT_KEYS)]
    # Written straight to the store, as no op writes 2,000 proposals inside this test's time.
    ch_client.insert(
        "loom.memory",
        [
            [desk.org, desk.namespace, "release-bot", str(uuid.uuid4()), key, "lesson"]
            + [json.dumps(_SAME), "proposed", "process:seed", "cd" * 32, now, version + i]
            for i, key in enumerate(keys)
        ],
        column_names=[
            "org",
            "namespace",
            "agent",
            "memory_id",
            "memory_key",
            "memory_type",
            "value",
            "status",
            "actor",
            "content_sha256",
            "created_at",
            "version",
        ],
    )

    async def page() -> httpx.Response:
        r = await past_rate_limit(
            lambda: desk.client.post(
                "/v1/memory.proposals",
                json={**desk.scope, "limit": 500},
                headers={"Authorization": f"Bearer {desk.tokens['writer']}"},
            )
        )
        assert r.status_code == 200, r.text[:400]
        return r

    async def every_key_counted() -> bool:
        answer = (await page()).json()
        return answer["total"] == _ONE_TEXT_KEYS and all(
            p["same_text_total"] == _ONE_TEXT_KEYS - 1 for p in answer["proposals"]
        )

    await eventually(every_key_counted, max_wait=60, description="2,000 keys of one text counted")
    took, requests = [], []
    for _ in range(_STRESS_READS):
        started = time.perf_counter()
        r = await page()
        took.append(time.perf_counter() - started)
        requests.append(r.headers["X-Request-Id"])
        answer = r.json()
        assert len(answer["proposals"]) == 500 and "degraded" not in answer
        for p in answer["proposals"]:
            # The first five keys in key order, without the row's own.
            assert p["same_text_keys"] == [k for k in keys[:6] if k != p["memory_key"]][:5]
            assert p["same_text_total"] == _ONE_TEXT_KEYS - 1
            assert _reasons(p)[-1] == "same_text_pending"
    ch_client.command("SYSTEM FLUSH LOGS query_log")
    compared = ch_client.query(
        "SELECT count() FROM system.query_log WHERE type = 'QueryFinish'"
        " AND position(log_comment, {rid:String}) > 0"
        " AND position(query, {needle:String}) > 0",
        parameters={"rid": requests[-1], "needle": "groupArraySorted"},
    ).result_rows
    assert compared == [(1,)], "one call compares its page's hashes in one statement"
    p95 = sorted(took)[math.ceil(len(took) * 0.95) - 1]
    budget = OP_BUDGETS_P99_MS["memory.proposals"] * settings.latency_budget_multiplier / 1000
    print(
        f"\nmemory.proposals, a page of 500 of {_ONE_TEXT_KEYS} proposals of one text,"
        f" {_STRESS_READS} calls: p50 {sorted(took)[len(took) // 2] * 1000:.0f} ms,"
        f" p95 {p95 * 1000:.0f} ms, budget {budget * 1000:.0f} ms"
    )
    assert p95 <= budget, (
        f"a page of 500 took {p95 * 1000:.0f} ms at p95, budget {budget * 1000:.0f} ms"
    )


# ---------------------------------------------------------------- the cursor

_QUEUE = 2500
_PAGE = 50
_MEMORY_COLUMNS = [
    "org",
    "namespace",
    "agent",
    "memory_id",
    "memory_key",
    "memory_type",
    "value",
    "status",
    "actor",
    "content_sha256",
    "created_at",
    "version",
]


def _seed_queue(ch_client: Any, desk: _Desk, keys: list[str], *, ready: Sequence[str] = ()) -> None:
    """A pending proposal under each key of `keys`, written straight to the store as no
    op writes thousands inside a test's time: 25 to a `created_at` second, so every page
    of 50 ends inside a second and the next starts by id; the first key is the newest. Each
    key of `ready` is relied
    on by two graded runs that passed, which is the default policy's threshold."""
    now = datetime.now(UTC).replace(tzinfo=None, microsecond=0)
    version = int(now.timestamp() * 1_000_000_000)
    ch_client.insert(
        "loom.memory",
        [
            [desk.org, desk.namespace, "release-bot", str(uuid.uuid4()), key, "lesson"]
            + [json.dumps(f"What the team agreed about {key}"), "proposed", "process:seed"]
            + [uuid.uuid4().hex * 2, now - timedelta(seconds=3600 + i // 25), version + i]
            for i, key in enumerate(keys)
        ],
        column_names=_MEMORY_COLUMNS,
    )
    if ready:
        ch_client.insert(
            "loom.agent_runs",
            [
                [desk.org, desk.namespace, "release-bot", f"run-{n}", "completed"]
                + [list(ready), "pass", now, version + n]
                for n in range(2)
            ],
            column_names=["org", "namespace", "agent", "run_id", "status"]
            + ["memories_used", "grade", "graded_at", "version"],
        )


async def _counted(desk: _Desk, n: int) -> None:
    """Waits until the namespace counts `n` pending proposals."""

    async def counted() -> bool:
        return (await desk.call("memory.proposals", {"count_only": True}))["total"] == n

    await eventually(counted, max_wait=60, description=f"{n} pending proposals counted")


async def _pages(desk: _Desk, asked: dict[str, Any]) -> list[dict[str, Any]]:
    """Each answer of a listing read until one carries no cursor."""
    answers: list[dict[str, Any]] = []
    cursor = ""
    for _ in range(4 * _QUEUE // _PAGE):
        answer = await desk.call("memory.proposals", asked | ({"cursor": cursor} if cursor else {}))
        assert "ignored_args" not in answer
        answers.append(answer)
        cursor = answer["next_cursor"]
        if not cursor:
            return answers
    raise AssertionError("the listing never ended")


def _keys(answers: list[dict[str, Any]]) -> list[str]:
    return [p["memory_key"] for answer in answers for p in answer["proposals"]]


async def test_paging_reads_every_pending_proposal_once_past_the_scan_cap(
    desk: _Desk, ch_client: Any
) -> None:
    """Fails when a key of a queue of 2,500, which is past the scan cap, is missing from
    the pages of 50 or listed twice, in either order, with or without `only`."""
    assert _QUEUE > settings.memory_proposals_scan_cap
    keys = [f"queue_{i:04d}" for i in range(_QUEUE)]
    # A hundred ready keys, all among the newest 500: from the oldest end the first
    # locate, of 2,000, keeps no ready row.
    ready = keys[:500:5]
    _seed_queue(ch_client, desk, keys, ready=ready)
    await _counted(desk, _QUEUE)

    listed = {}
    for order in ("newest", "oldest"):
        answers = await _pages(desk, {"order": order, "limit": _PAGE})
        listed[order] = _keys(answers)
        assert Counter(listed[order]) == Counter(keys), order
        assert all(len(a["proposals"]) == _PAGE for a in answers), order
        # Each call locates up to the scan cap from its position on.
        assert answers[0]["total"] == settings.memory_proposals_scan_cap
        assert answers[-1]["total"] == _PAGE
    assert listed["newest"] == listed["oldest"][::-1]
    # Second after second: the oldest page holds the 25 keys of the two oldest seconds.
    assert set(listed["oldest"][:_PAGE]) == set(keys[-_PAGE:])

    for order in ("newest", "oldest"):
        answers = await _pages(desk, {"order": order, "limit": _PAGE, "only": "ready"})
        assert Counter(_keys(answers)) == Counter(ready), order
        assert all(p["ready"] == "accept" for a in answers for p in a["proposals"]), order
    # From the oldest end the first 2,000 located hold no ready row: an empty answer
    # that carries a cursor, then the ready rows a page at a time.
    assert [len(a["proposals"]) for a in answers] == [0, _PAGE, _PAGE]


async def test_a_decision_between_two_pages_repeats_and_skips_nothing(desk: _Desk) -> None:
    """Fails when a rejection of a row of the first page, made before the second is
    read, moves the rows under the cursor: a pending row is skipped or listed twice."""
    keys = [f"between_{i}" for i in range(5)]
    for key in keys:
        await desk.propose(key, "")
    await _counted(desk, len(keys))
    first = await desk.call("memory.proposals", {"order": "oldest", "limit": 2})
    rejected = first["proposals"][0]
    decided = await desk.call(
        "memory.proposal_decide",
        {
            "memory_keys": [rejected["memory_key"]],
            "decision": "reject",
            "approved_sha256": {rejected["memory_key"]: rejected["content_sha256"]},
        },
        who="admin",
    )
    assert decided["decided"] == 1, decided
    await _counted(desk, len(keys) - 1)
    rest = await _pages(desk, {"order": "oldest", "limit": 2, "cursor": first["next_cursor"]})
    assert Counter(_keys([first, *rest])) == Counter(keys)
    assert [len(a["proposals"]) for a in rest] == [2, 1]
    # A cursor of the other order, or one sent with a count, reads nothing.
    for other in ({"order": "newest"}, {"count_only": True}):
        r = await past_rate_limit(
            lambda other=other: desk.client.post(
                "/v1/memory.proposals",
                json={**desk.scope, "order": "oldest", "cursor": first["next_cursor"], **other},
                headers={"Authorization": f"Bearer {desk.tokens['writer']}"},
            )
        )
        assert r.status_code == 422, r.text[:300]


async def test_a_pair_on_two_pages_is_named_on_both(desk: _Desk) -> None:
    """Fails when two keys that hold one text, read on two pages of one row, do not each
    name the other."""
    await _propose_a_pair(desk)
    first, second = await _pages(desk, {"prefix": "refund_window", "limit": 1})
    [one], [two] = first["proposals"], second["proposals"]
    assert {one["memory_key"], two["memory_key"]} == {"refund_window", "refund_window_copy"}
    assert _same_text(one) == ([two["memory_key"]], 1)
    assert _same_text(two) == ([one["memory_key"]], 1)
    assert (first["total"], second["total"]) == (2, 1)


async def test_paging_while_proposals_are_filed_and_decided(desk: _Desk, ch_client: Any) -> None:
    """Fails when a proposal that stays pending while four writers file proposals and two
    deciders reject others is missing from the pages of 50 or listed twice, when a page
    late in the queue sends more statements than the first, or when a page is over the
    op's budget at the 95th percentile."""
    stay = [f"stay_{i:04d}" for i in range(_QUEUE)]
    leave = [f"leave_{i:02d}" for i in range(20)]
    # The rows to reject lie among the others, at every part of the queue.
    keys = [
        key
        for i, key in enumerate(stay)
        for key in ([leave[i // 125], key] if i % 125 == 0 else [key])
    ]
    _seed_queue(ch_client, desk, keys)
    await _counted(desk, len(keys))
    hashes = {
        p["memory_key"]: p["content_sha256"]
        for p in (await desk.call("memory.proposals", {"memory_keys": leave, "limit": 500}))[
            "proposals"
        ]
    }
    assert sorted(hashes) == leave

    async def file(writer: int) -> None:
        for i in range(5):
            await desk.propose(f"filed_{writer}_{i}", "")

    async def decide(decider: int) -> None:
        # Under the Postgres authority the seeded rows are not the authority's: each
        # decision answers `not_found` and rejects nothing, so only the filing races the pages.
        for key in leave[decider::2]:
            await desk.call(
                "memory.proposal_decide",
                {"memory_keys": [key], "decision": "reject", "approved_sha256": {key: hashes[key]}},
                who="admin",
            )

    took: list[float] = []
    requests: list[str] = []
    listed: list[str] = []

    async def read() -> None:
        cursor = ""
        for _ in range(4 * _QUEUE // _PAGE):
            started = time.perf_counter()
            r = await past_rate_limit(
                lambda at=cursor: desk.client.post(
                    "/v1/memory.proposals",
                    json={**desk.scope, "limit": _PAGE} | ({"cursor": at} if at else {}),
                    headers={"Authorization": f"Bearer {desk.tokens['writer']}"},
                )
            )
            took.append(time.perf_counter() - started)
            assert r.status_code == 200, r.text[:400]
            requests.append(r.headers["X-Request-Id"])
            listed.extend(p["memory_key"] for p in r.json()["proposals"])
            cursor = r.json()["next_cursor"]
            if not cursor:
                return
        raise AssertionError("the listing never ended")

    await asyncio.gather(read(), *(file(w) for w in range(4)), *(decide(d) for d in range(2)))
    counts = Counter(listed)
    assert not [key for key in stay if counts[key] != 1], "a pending proposal missing or twice"
    assert max(counts.values()) == 1, "a proposal listed twice"

    ch_client.command("SYSTEM FLUSH LOGS query_log")

    def statements(page: int) -> int:
        """How many statements page `page` and the page after it both sent, counted for
        each set of tables and columns a statement reads. A statement only one of the
        two sent is not the listing's: a process reads a registry again (the org's
        restricted namespaces, the caller's grants, a namespace's settings) under the
        request that comes first once its copy is older than a period, and two pages
        sent one after the other are closer than any such period. Each web process
        keeps its own copies, so with several this holds while one process answers
        both pages; the reader's pages keep one connection and so one process. The
        first page locates its rows with another text than a page read from a
        cursor, over the same tables and columns."""
        [(n,)] = ch_client.query(
            "SELECT sum(least(one, next)) FROM (SELECT"
            " countIf(position(log_comment, {one:String}) > 0) AS one,"
            " countIf(position(log_comment, {next:String}) > 0) AS next"
            " FROM system.query_log WHERE type = 'QueryFinish'"
            " AND (position(log_comment, {one:String}) > 0"
            " OR position(log_comment, {next:String}) > 0) GROUP BY tables, columns)",
            parameters={"one": requests[page], "next": requests[page + 1]},
        ).result_rows
        return int(n)

    # The late pages stand 2,400 and 2,450 proposals into the queue; both are full.
    first, late = statements(0), statements(_QUEUE // _PAGE - 2)
    assert 0 < late <= first, f"a late page sent {late} statements, the first {first}"
    p95 = sorted(took)[math.ceil(len(took) * 0.95) - 1]
    budget = OP_BUDGETS_P99_MS["memory.proposals"] * settings.latency_budget_multiplier / 1000
    print(
        f"\nmemory.proposals, {len(took)} pages of {_PAGE} of {len(keys)} proposals while 20 are"
        f" filed and 20 rejected: p50 {sorted(took)[len(took) // 2] * 1000:.0f} ms,"
        f" p95 {p95 * 1000:.0f} ms, budget {budget * 1000:.0f} ms;"
        f" statements a page: first {first}, late {late}"
    )
    assert p95 <= budget, f"a page took {p95 * 1000:.0f} ms at p95, budget {budget * 1000:.0f} ms"
