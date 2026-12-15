"""Semantic conflict detection on memory.set.

Six scenarios pinned at the SDK level — exercises the full HTTP path
through transport, auth, RBAC, embedding, conflict detection, and the
conflicts.list / conflicts.resolve wire ops:

  1. Semantic conflict: two close-but-different memories → both rows
     flagged status='conflicted', cross-linked via conflict_with.
  2. Canonical merge: a write whose canonical-normalized text matches
     an existing peer's returns that peer's memory_id (no INSERT).
  3. Another user's restatement: written as that user's own row, and each
     user's search finds their own.
  4. Pinned short-circuit: a non-pinned write conflicting with a
     pinned peer is rejected with 409 PINNED_CONFLICT.
  5. Resolve via revise: the chosen memory wins, peers superseded behind
     it, conflicts.list returns empty.
  6. Resolve via allow: both rows return to active and the key pair is
     allowlisted once; a resolve that decides nothing allowlists no pair.

The last four tests are the allow of two definitions of one name: `conflicts.resolve`
records that both apply with the content hash of each, `memory.definitions.disputes`
reads the pair as allowed until either text changes, and a pair without hashes allows
nothing.

Each conflict-triggering write first waits until the prior write's embedding
is searchable (`_wait_for_embedding`), because conflict detection reads the
asynchronously inserted memory_embeddings rows.
"""

from __future__ import annotations

import asyncio
import sys
import uuid
from pathlib import Path
from typing import Any

import pytest

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "sdk" / "python"))
sys.path.insert(0, str(ROOT))

from tests.integration._eventually import eventually  # noqa: E402
from tests.integration._resources import unique_org  # noqa: E402

ORG = unique_org("conflicts")


async def _wait_for_embedding(agent, query: str, expected_key: str) -> None:
    """Block until `agent.memory.search(query)` surfaces `expected_key`.

    Conflict detection runs the next memory.set against memory_embeddings
    (server/memory/app/conflicts.py); if the prior write's embedding hasn't flushed
    yet (V3 async_insert=1 on the embeddings table) conflict detection
    misses the peer and the test fails for the wrong reason. Probing
    through search uses the same query path conflict detection does.
    """

    async def probe():
        hits = await agent.memory.search(query, memory_type="semantic", top_k=5)
        return hits if any(h.memory_key == expected_key for h in hits) else None

    await eventually(probe, description=f"embedding for {expected_key!r} to be visible")


@pytest.fixture(autouse=True)
async def _ch_connected():
    from server.core.ch import get_client
    from server.embedding import embedder as _embedder_mod

    _embedder_mod.reset()
    ch = get_client()
    await ch.connect()
    yield
    await ch.disconnect()


@pytest.mark.asyncio
async def test_semantic_conflict_flags_both_rows(
    control_plane_url,
    mint_test_token,
) -> None:
    from loom import Agent

    ns = f"conf-{uuid.uuid4().hex[:6]}"
    tok = mint_test_token(org=ORG, namespaces=[ns], roles=["admin"])
    async with Agent(
        org=ORG, namespace=ns, agent="t", base_url=control_plane_url, api_key=tok
    ) as a:
        # Loosen the per-namespace conflict_threshold so this test is
        # robust to embedder choice. fake-ngram-1024 (the CI embedder)
        # produces ~0.27 cosine distance for the test strings; the
        # default 0.85 threshold (distance ≤ 0.15) excludes them.
        # 0.60 (distance ≤ 0.40) covers both fake-ngram and OpenAI.
        await a.namespaces.register(
            owner_email="itest@loom",
            conflict_threshold=0.60,
        )
        await a.memory.set("style", "Always use 2-space indentation", memory_type="semantic")
        await _wait_for_embedding(a, "2-space indentation", "style")
        await a.memory.set(
            "style_v2",
            "Always use 2-space indentation throughout the project",
            memory_type="semantic",
        )
        result = await a.conflicts.list()
    assert len(result["rows"]) == 2, result
    # Each row's conflict_with points at the other
    keys_to_peers = {r["memory_key"]: set(r["conflict_with"]) for r in result["rows"]}
    keys_to_ids = {r["memory_key"]: r["memory_id"] for r in result["rows"]}
    assert keys_to_peers["style"] == {keys_to_ids["style_v2"]}
    assert keys_to_peers["style_v2"] == {keys_to_ids["style"]}


@pytest.mark.asyncio
async def test_canonical_match_returns_existing_id(
    control_plane_url,
    mint_test_token,
) -> None:
    """A write whose canonical-normalized text matches an active peer
    returns the peer's memory_id without inserting a new row."""
    from loom import Agent

    ns = f"canon-{uuid.uuid4().hex[:6]}"
    tok = mint_test_token(org=ORG, namespaces=[ns], roles=["admin"])
    async with Agent(
        org=ORG, namespace=ns, agent="t", base_url=control_plane_url, api_key=tok
    ) as a:
        first = await a.memory.set(
            "style",
            "Always use 2-space indentation",
            memory_type="semantic",
        )
        await _wait_for_embedding(a, "2-space indentation", "style")
        # Punctuation + case difference only — canonical form matches
        second = await a.memory.set(
            "style_v2",
            "always use 2-SPACE indentation.",
            memory_type="semantic",
        )
        assert second["memory_id"] == first["memory_id"], (
            f"canonical-match should return first's id "
            f"{first['memory_id']!r}, got {second['memory_id']!r}"
        )


@pytest.mark.asyncio
async def test_a_restatement_by_another_user_keeps_its_own_row(
    control_plane_url,
    mint_test_token,
) -> None:
    """A namespace-wide token writing for two users: the second user's
    restatement is written as that user's row, and each user's search finds
    their own. Merged into the first user's row, it would be invisible to the
    second user's reads."""
    from loom import Agent

    ns = f"canon-users-{uuid.uuid4().hex[:6]}"
    tok = mint_test_token(org=ORG, namespaces=[ns], roles=["admin"])
    async with Agent(
        org=ORG, namespace=ns, agent="t", base_url=control_plane_url, api_key=tok
    ) as a:
        alice = await a.memory.set(
            "seat_a", "Prefers aisle seats", memory_type="semantic", user_id="alice"
        )
        await _wait_for_embedding(a, "aisle seats", "seat_a")
        bob = await a.memory.set(
            "seat_b", "prefers AISLE seats.", memory_type="semantic", user_id="bob"
        )
        assert bob["conflict_verdict"] == "clear" and not bob.get("noop"), bob
        assert bob["memory_id"] != alice["memory_id"]
        row = await a.memory.get("seat_b", user_id="bob")
        assert row is not None
        fields = ("value", "agent", "user_id", "session_id", "memory_type", "status", "pinned")
        assert [row[f] for f in fields] == [
            "prefers AISLE seats.",
            "t",
            "bob",
            "-",
            "semantic",
            "active",
            False,
        ]
        assert row["memory_id"] == bob["memory_id"]
        assert (row["duplicate_of"], row.get("conflict_with") or []) == ("", [])
        # The same user's restatement still merges.
        again = await a.memory.set(
            "seat_a2", "Prefers aisle seats", memory_type="semantic", user_id="alice"
        )
        assert again["memory_id"] == alice["memory_id"], again

        async def own(user: str) -> list[str] | None:
            hits = await a.memory.search("aisle seats", user_id=user, top_k=5)
            keys = [h.memory_key for h in hits]
            return keys or None

        assert await eventually(lambda: own("bob"), description="bob's row") == ["seat_b"]
        assert await own("alice") == ["seat_a"]


@pytest.mark.asyncio
async def test_pinned_short_circuits_conflicting_write(
    control_plane_url,
    mint_test_token,
) -> None:
    """A non-pinned write that would conflict with a pinned peer is
    rejected with 409 PINNED_CONFLICT. Caller must explicitly
    update_by_id the pinned row to change its value."""
    from loom import Agent, LoomError

    ns = f"pinned-{uuid.uuid4().hex[:6]}"
    tok = mint_test_token(org=ORG, namespaces=[ns], roles=["admin"])
    async with Agent(
        org=ORG, namespace=ns, agent="t", base_url=control_plane_url, api_key=tok
    ) as a:
        # Loosen per-namespace threshold so fake-ngram embeddings on
        # near-paraphrase test strings still trigger the conflict
        # path under test. See test_semantic_conflict_flags_both_rows
        # for the rationale.
        await a.namespaces.register(
            owner_email="itest@loom",
            conflict_threshold=0.60,
        )
        pinned = await a.memory.pin(
            "style",
            "Always use 2-space indentation",
            memory_type="semantic",
        )
        await _wait_for_embedding(a, "2-space indentation", "style")
        with pytest.raises(LoomError) as excinfo:
            await a.memory.set(
                "style_v2",
                "Always use 2-space indentation throughout the project",
                memory_type="semantic",
            )
        msg = str(excinfo.value)
        assert "PINNED_CONFLICT" in msg, msg
        # Pinned row is still readable + unmodified
        got = await a.memory.get("style")
        assert got is not None
        assert got["value"] == "Always use 2-space indentation"
        assert got["memory_type"] == "semantic"
        # And the pinned row's memory_id is what the caller saw
        assert got["pinned"] is True
        del pinned  # variable referenced for debugging if the assertion fails


@pytest.mark.asyncio
async def test_resolve_revise_supersedes_peers(
    control_plane_url,
    mint_test_token,
) -> None:
    """resolve(memory_id, decision='revise') supersedes every peer
    in the chosen memory's conflict_with set behind it, as the conflict
    resolver retires a row; chosen stays active; subsequent conflicts.list
    returns empty for the namespace."""
    from loom import Agent

    ns = f"resolve-{uuid.uuid4().hex[:6]}"
    tok = mint_test_token(org=ORG, namespaces=[ns], roles=["admin"])
    async with Agent(
        org=ORG, namespace=ns, agent="t", base_url=control_plane_url, api_key=tok
    ) as a:
        # Loosen per-namespace threshold; see top test for rationale.
        await a.namespaces.register(
            owner_email="itest@loom",
            conflict_threshold=0.60,
        )
        await a.memory.set("style", "Always use 2-space indentation", memory_type="semantic")
        await _wait_for_embedding(a, "2-space indentation", "style")
        winner = await a.memory.set(
            "style_v2",
            "Always use 2-space indentation throughout the project",
            memory_type="semantic",
        )
        # Both flagged before resolve
        pre = await a.conflicts.list()
        assert len(pre["rows"]) == 2
        # Resolve in favor of style_v2
        resolved = await a.conflicts.resolve(
            winner["memory_id"],
            "revise",
            reason="v2 is the complete statement",
        )
        assert resolved["resolved"] is True
        # No remaining conflicts
        post = await a.conflicts.list()
        assert len(post["rows"]) == 0
        lost = await a.memory.get("style")
        kept = await a.memory.get("style_v2")
    assert (lost["status"], lost["superseded_by"]) == ("superseded", winner["memory_id"])
    assert lost["value"] == "Always use 2-space indentation"
    assert kept["status"] == "active"


@pytest.mark.asyncio
async def test_resolve_allow_allowlists_the_pair_of_an_accepted_settlement_only(
    control_plane_url,
    mint_test_token,
) -> None:
    """resolve(memory_id, decision='allow') returns both rows to active and records
    the key pair once, under the token's actor and with why. An allow that decides
    nothing, on a row that is not flagged or on the pair once it is settled, records no
    pair."""
    from loom import Agent

    ns = f"allow-{uuid.uuid4().hex[:6]}"
    tok = mint_test_token(org=ORG, namespaces=[ns], roles=["admin"])
    async with Agent(
        org=ORG, namespace=ns, agent="t", base_url=control_plane_url, api_key=tok
    ) as a:
        # Loosen per-namespace threshold; see top test for rationale.
        await a.namespaces.register(
            owner_email="itest@loom",
            conflict_threshold=0.60,
        )
        plain = await a.memory.set("on_call", "The on-call shift starts on Monday")
        await a.memory.set("style", "Always use 2-space indentation", memory_type="semantic")
        await _wait_for_embedding(a, "2-space indentation", "style")
        flagged = await a.memory.set(
            "style_v2",
            "Always use 2-space indentation throughout the project",
            memory_type="semantic",
        )
        assert len((await a.conflicts.list())["rows"]) == 2

        nothing = await a.conflicts.resolve(plain["memory_id"], "allow", reason="not flagged")
        assert (nothing["resolved"], nothing["affected_memory_ids"]) == (False, [])
        assert await a.conflicts.allowlist_list() == []

        settled = await a.conflicts.resolve(
            flagged["memory_id"], "allow", reason="both rules stand", resolved_by="itest"
        )
        assert settled["resolved"] is True and len(settled["affected_memory_ids"]) == 2
        assert settled["ignored_args"] == ["resolved_by"]
        assert (await a.conflicts.list())["rows"] == []
        for key in ("style", "style_v2"):
            assert (await a.memory.get(key))["status"] == "active"
        pairs = await a.conflicts.allowlist_list()
        assert [
            (p["memory_key_a"], p["memory_key_b"], p["allowed_by"], p["reason"]) for p in pairs
        ] == [("style", "style_v2", "process:test-suite", "both rules stand")]

        again = await a.conflicts.resolve(flagged["memory_id"], "allow", reason="twice")
        assert (again["resolved"], again["affected_memory_ids"]) == (False, [])
        assert await a.conflicts.allowlist_list() == pairs


@pytest.mark.asyncio
async def test_list_conflicted_only_lists_each_conflicted_row_as_its_own(
    control_plane_url,
    mint_test_token,
) -> None:
    """`memory.list` with `conflicted_only` returns the conflicted rows themselves: a newer,
    unrelated row another agent wrote under a conflicted key is not listed in its place."""
    from loom import Agent

    ns = f"confl-{uuid.uuid4().hex[:6]}"
    tok = mint_test_token(org=ORG, namespaces=[ns], roles=["admin"])
    async with (
        Agent(org=ORG, namespace=ns, agent="a1", base_url=control_plane_url, api_key=tok) as a1,
        Agent(org=ORG, namespace=ns, agent="a2", base_url=control_plane_url, api_key=tok) as a2,
    ):
        # The threshold test_semantic_conflict_flags_both_rows uses, for the same strings.
        await a1.namespaces.register(owner_email="itest@loom", conflict_threshold=0.60)
        await a1.memory.set("style", "Always use 2-space indentation", memory_type="semantic")
        await _wait_for_embedding(a1, "2-space indentation", "style")
        await a1.memory.set(
            "shared",
            "Always use 2-space indentation throughout the project",
            memory_type="semantic",
        )
        await a2.memory.set(
            "shared", "The office plants are watered on Fridays.", memory_type="semantic"
        )

        body = {"org": ORG, "namespace": ns, "agent": "*", "limit": 50}
        listed = await a1.transport.post("/v1/memory.list", {**body, "conflicted_only": True})

    rows = {(e["memory_key"], e["agent"]): e for e in listed["entries"]}
    assert set(rows) == {("style", "a1"), ("shared", "a1")}, listed["entries"]
    assert all(e["status"] == "conflicted" for e in rows.values())
    assert listed["total"] == 2


THIRTY = {"term": "Active user", "body": "Signed in during the last 30 days."}
NINETY = {"term": "active  USER", "body": "Signed in during the last 90 days."}
WEEK = {"term": "Active user", "body": "Signed in this week."}
# The two keys in the order an allowed pair stores them.
FINANCE_KEY, PLAIN_KEY = "definition/active-user-finance", "definition/zz-active-user"


async def _define(agent: Any, key: str, value: Any) -> None:
    """A definition saved for the whole namespace: agent, user and session `-`."""
    body = {"memory_key": key, "value": value, "memory_type": "definition"}
    await agent.call("memory.set", body, agent_id="-")


async def _dispute(agent: Any) -> dict[str, Any]:
    """The namespace's one dispute, with its claims by key."""
    (dispute,) = (await agent.client.memory.definitions_disputes())["disputes"]
    return {**dispute, "by_key": {c["memory_key"]: c for c in dispute["claims"]}}


async def _allow_both(
    agent: Any, first: dict[str, Any], second: dict[str, Any], **more: Any
) -> Any:
    """`conflicts.resolve` deciding that the two claims both apply, on the hashes read."""
    body = {
        "memory_id": first["memory_id"],
        "peer_id": second["memory_id"],
        "decision": "allow",
        "reason": "finance counts a longer window",
        "approved_sha256": first["content_sha256"],
        "peer_approved_sha256": second["content_sha256"],
    }
    return await agent.call("conflicts.resolve", {**body, **more})


@pytest.mark.asyncio
async def test_an_edit_reopens_an_allowed_pair(control_plane_url, mint_test_token) -> None:
    """Fails when an allow of two definitions changes a memory, is recorded under the
    body's name, leaves the dispute suspected, or still allows it after either text
    changed; and when a decision on the text as it was is accepted after the edit."""
    from loom import Agent
    from loom.errors import PreconditionFailed

    ns = f"allow-{uuid.uuid4().hex[:6]}"
    tok = mint_test_token(org=ORG, namespaces=[ns], roles=["admin"], subject="lead")
    async with Agent(
        org=ORG, namespace=ns, agent="t", base_url=control_plane_url, api_key=tok
    ) as a:
        await _define(a, PLAIN_KEY, THIRTY)
        await _define(a, FINANCE_KEY, NINETY)
        before = await _dispute(a)
        assert (before["state"], before["exceptions"]) == ("suspected", [])
        plain, finance = before["by_key"][PLAIN_KEY], before["by_key"][FINANCE_KEY]

        out = await _allow_both(a, plain, finance, resolved_by="somebody else")
        assert (out["resolved"], out["affected_memory_ids"], out["total"]) == (True, [], None)
        assert out["ignored_args"] == ["resolved_by"]

        allowed = await _dispute(a)
        assert allowed["state"] == "allowed"
        (exception,) = allowed["exceptions"]
        assert (exception["memory_key_a"], exception["memory_key_b"]) == (FINANCE_KEY, PLAIN_KEY)
        # The actor of the token that decided, whatever name the body carried.
        assert (exception["allowed_by"], exception["reason"], exception["current"]) == (
            "process:lead",
            "finance counts a longer window",
            True,
        )
        # No memory changed: both definitions are the rows the decision was read from.
        assert allowed["claims"] == before["claims"]
        for key in (PLAIN_KEY, FINANCE_KEY):
            row = await a.memory.get(key, agent_id="-")
            assert (row["status"], row["version"]) == ("active", before["by_key"][key]["version"])
        (listed,) = await a.conflicts.allowlist_list()
        assert (listed["memory_key_a"], listed["memory_key_b"]) == (FINANCE_KEY, PLAIN_KEY)

        # An edit to either definition reopens the dispute; the decision stays, as changed.
        await _define(a, FINANCE_KEY, {**NINETY, "body": "Signed in during the last 60 days."})
        reopened = await _dispute(a)
        assert reopened["state"] == "suspected"
        assert [e["current"] for e in reopened["exceptions"]] == [False]
        edited = reopened["by_key"][FINANCE_KEY]
        assert edited["content_sha256"] != finance["content_sha256"]

        # A decision made on the text as it was is refused, with both current hashes.
        with pytest.raises(PreconditionFailed) as refused:
            await _allow_both(a, plain, finance)
        assert refused.value.status == 409
        assert refused.value.current_sha256 == plain["content_sha256"]
        assert refused.value.detail["peer_current_sha256"] == edited["content_sha256"]
        assert (await _dispute(a))["state"] == "suspected"

        # Decided again on the edited text, in the other order: allowed again, one row.
        assert (await _allow_both(a, edited, plain))["resolved"] is True
        again = await _dispute(a)
        assert (again["state"], [e["current"] for e in again["exceptions"]]) == ("allowed", [True])

        # Removing the pair on the allowlist reopens it with no decision left.
        removed = await a.conflicts.allowlist_remove(FINANCE_KEY, PLAIN_KEY, reason="rethink")
        assert removed["removed"] is True
        gone = await _dispute(a)
        assert (gone["state"], gone["exceptions"]) == ("suspected", [])


@pytest.mark.asyncio
async def test_another_claim_under_the_name_reads_suspected(
    control_plane_url, mint_test_token
) -> None:
    """Fails when a decision about two of three differing definitions settles the name,
    or when deciding every pair does not."""
    from loom import Agent, LoomError

    ns = f"allow3-{uuid.uuid4().hex[:6]}"
    tok = mint_test_token(org=ORG, namespaces=[ns], roles=["admin"], subject="lead")
    async with Agent(
        org=ORG, namespace=ns, agent="t", base_url=control_plane_url, api_key=tok
    ) as a:
        await _define(a, PLAIN_KEY, THIRTY)
        await _define(a, FINANCE_KEY, NINETY)
        both = (await _dispute(a))["by_key"]
        assert (await _allow_both(a, both[PLAIN_KEY], both[FINANCE_KEY]))["resolved"] is True
        assert (await _dispute(a))["state"] == "allowed"

        await _define(a, "definition/active-user-weekly", WEEK)
        three = await _dispute(a)
        assert len(three["claims"]) == 3 and three["state"] == "suspected"
        assert [e["current"] for e in three["exceptions"]] == [True]

        weekly = three["by_key"]["definition/active-user-weekly"]
        for other in (PLAIN_KEY, FINANCE_KEY):
            assert (await _allow_both(a, weekly, three["by_key"][other]))["resolved"] is True
        settled = await _dispute(a)
        assert settled["state"] == "allowed" and len(settled["exceptions"]) == 3

        # A definition of another name shares none with these: there is nothing to allow.
        await _define(a, "definition/churn", {"term": "Churn", "body": "Cancelled."})
        churn = await a.memory.get("definition/churn", agent_id="-")
        with pytest.raises(LoomError) as refused:
            await _allow_both(a, weekly, churn)
        assert refused.value.status == 422 and "share no name" in str(refused.value)
        # An id no live row has reads as an unknown memory.
        unknown = {**churn, "memory_id": str(uuid.uuid4())}
        assert (await _allow_both(a, weekly, unknown))["resolved"] is False


@pytest.mark.asyncio
async def test_a_pair_without_hashes_allows_nothing(control_plane_url, mint_test_token) -> None:
    """Fails when an allowed pair that holds no hash, as an allow of conflicted rows and
    a build without the columns write it, allows a definition dispute or is served as a
    decision about it. A decision recorded after it replaces it."""
    from loom import Agent

    from server.core.datetimes import naive_utc_now
    from server.memory.store import conflicts as conflicts_repo

    ns = f"allow0-{uuid.uuid4().hex[:6]}"
    tok = mint_test_token(org=ORG, namespaces=[ns], roles=["admin"], subject="lead")
    async with Agent(
        org=ORG, namespace=ns, agent="t", base_url=control_plane_url, api_key=tok
    ) as a:
        await _define(a, PLAIN_KEY, THIRTY)
        await _define(a, FINANCE_KEY, NINETY)
        await conflicts_repo.allowlist_insert(
            [
                {
                    "org": ORG,
                    "namespace": ns,
                    "memory_key_a": FINANCE_KEY,
                    "memory_key_b": PLAIN_KEY,
                    "allowed_at": naive_utc_now(),
                    "allowed_by": "human:lead",
                    "reason": "resolve:allow::human:lead",
                    "tombstoned_at": None,
                }
            ]
        )
        # The pair is on the allowlist, and the dispute read counts it for nothing.
        (listed,) = await a.conflicts.allowlist_list()
        assert (listed["memory_key_a"], listed["memory_key_b"]) == (FINANCE_KEY, PLAIN_KEY)
        dispute = await _dispute(a)
        assert (dispute["state"], dispute["exceptions"]) == ("suspected", [])

        by_key = dispute["by_key"]
        assert (await _allow_both(a, by_key[PLAIN_KEY], by_key[FINANCE_KEY]))["resolved"] is True
        decided = await _dispute(a)
        assert (decided["state"], [e["current"] for e in decided["exceptions"]]) == (
            "allowed",
            [True],
        )
        assert len(await a.conflicts.allowlist_list()) == 1


@pytest.mark.asyncio
async def test_two_allows_of_one_pair_at_once_leave_one_exception(
    control_plane_url, mint_test_token
) -> None:
    """Eight concurrent allows of one pair, half naming the definitions in the other
    order. Fails when two rows are live for the pair, or when a stored row holds a hash
    under the key of the other definition."""
    from loom import Agent

    from server.core.ch import get_client

    ns = f"allow8-{uuid.uuid4().hex[:6]}"
    tok = mint_test_token(org=ORG, namespaces=[ns], roles=["admin"], subject="lead")
    async with Agent(
        org=ORG, namespace=ns, agent="t", base_url=control_plane_url, api_key=tok
    ) as a:
        await _define(a, PLAIN_KEY, THIRTY)
        await _define(a, FINANCE_KEY, NINETY)
        by_key = (await _dispute(a))["by_key"]
        plain, finance = by_key[PLAIN_KEY], by_key[FINANCE_KEY]
        reasons = [f"decision {i}" for i in range(8)]
        outs = await asyncio.gather(
            *(
                _allow_both(a, *((plain, finance) if i % 2 else (finance, plain)), reason=reason)
                for i, reason in enumerate(reasons)
            )
        )
        assert [o["resolved"] for o in outs] == [True] * 8

        params = {"org": ORG, "ns": ns}
        where = "WHERE org = {org:String} AND namespace = {ns:String}"
        fields = "memory_key_a, memory_key_b, content_sha256_a, content_sha256_b, reason"
        ch = get_client()
        stored = await ch.query_all(
            f"SELECT {fields} FROM loom.conflict_allowlist {where}", params=params
        )
        # Every row a call wrote, merged or not, holds each hash under its own key.
        assert stored and {r["reason"] for r in stored} <= set(reasons)
        for row in stored:
            assert (row["memory_key_a"], row["content_sha256_a"]) == (
                FINANCE_KEY,
                finance["content_sha256"],
            )
            assert (row["memory_key_b"], row["content_sha256_b"]) == (
                PLAIN_KEY,
                plain["content_sha256"],
            )
        live = await ch.query_all(
            f"SELECT {fields} FROM loom.conflict_allowlist FINAL {where} AND tombstoned_at IS NULL",
            params=params,
        )
        assert len(live) == 1
        assert len(await a.conflicts.allowlist_list()) == 1
        dispute = await _dispute(a)
        assert (dispute["state"], [e["current"] for e in dispute["exceptions"]]) == (
            "allowed",
            [True],
        )
