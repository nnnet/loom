"""memory.move against a live ClickHouse keeps a row's upstream notes: the watched edges out
of the old key are copied to the new key with their write times and authors, and the
edges into it are followed to the moved row, so the move neither raises nor settles a
note; a revision at the new key flags the rows resting on it; another writer's row at the
old key keeps the edges there; a version written between two moves keeps the chain.

Handlers run in-process; skips without LOOM_CH_HOST (house rule).
"""

from __future__ import annotations

import asyncio
import os
import uuid
from datetime import UTC, datetime
from typing import Any

import pytest

from tests.integration._resources import unique_org

pytestmark = pytest.mark.asyncio

ORG = unique_org("move-edges")
AGENT = "claude-code"
DECISION = "decisions/ledger-locking"
ASSUMPTION = "assumption/pg-row-locks"
RENAMED = "assumption/postgres-row-locks"
CLAIM = "Billing uses Postgres row locks for ledger writes."
REVISED = "Billing moved to Postgres advisory locks for ledger writes."


@pytest.fixture
async def ns() -> str:
    os.environ.get("LOOM_CH_HOST") or pytest.skip("needs LOOM_CH_HOST")
    from server.core.ch import get_client

    await get_client().connect()
    return f"move-edges-{uuid.uuid4().hex[:8]}"


async def _set(namespace: str, key: str, value: str, agent: str = AGENT, **more: Any) -> Any:
    """A `memory.set`, returned once its row is in ClickHouse: under Postgres a write
    answers at its commit, and the notes read ClickHouse's history."""
    from server.memory.api.models_crud import MemorySetInput
    from server.memory.app.write import handle_memory_set
    from tests.integration._lineage import projected

    out = await handle_memory_set(
        MemorySetInput(
            org=ORG, namespace=namespace, agent=agent, memory_key=key, value=value, **more
        )
    )
    await projected(ORG, namespace)
    return out


async def _link(namespace: str, from_key: str, to_key: str, **more: Any) -> None:
    from server.memory.api.models_graph import MemoryLinkInput
    from server.memory.app.ops import handle_memory_link

    out = await handle_memory_link(
        MemoryLinkInput(
            org=ORG,
            namespace=namespace,
            from_key=from_key,
            to_key=to_key,
            relation="depends_on",
            **more,
        )
    )
    assert out.linked or more.get("tombstone")


async def _move(namespace: str, from_key: str, to_key: str, agent: str = AGENT, **more: Any) -> Any:
    from server.memory.api.models_move import MemoryMoveInput
    from server.memory.app.move import handle_memory_move

    return await handle_memory_move(
        MemoryMoveInput(
            org=ORG, namespace=namespace, agent=agent, from_key=from_key, to_key=to_key, **more
        )
    )


async def _verify(namespace: str, key: str, agent: str = AGENT) -> None:
    from server.memory.api.models_crud import MemoryVerifyInput
    from server.memory.app.verify import handle_memory_verify

    out = await handle_memory_verify(
        MemoryVerifyInput(
            org=ORG, namespace=namespace, agent=agent, memory_key=key, actor="process:you"
        )
    )
    assert out.found and out.changed


async def _changes(
    namespace: str, key: str = DECISION, agent: str = AGENT
) -> list[tuple[str, str]]:
    """The (changed key, change) pairs memory.get lists for `agent`'s row at `key`, read
    with a slice no cold first read outruns."""
    from server.identity.domain.read_scope import WHOLE_NAMESPACE
    from server.memory.app import upstream

    ref = upstream.RowRef(namespace, agent, "-", "-", key)
    found = await upstream.notes_for_rows(
        ORG, [ref], scope=WHOLE_NAMESPACE, slice_s=5.0, with_others=True, op="memory.get"
    )
    notes = found.get(ref)
    assert notes is None or notes.state != "unknown"
    entries, _ = upstream.change_entries(notes, namespace) if notes else ([], 0)
    return sorted((e.key, e.change) for e in entries)


async def _edges(namespace: str, from_key: str) -> dict[str, dict[str, Any]]:
    """The newest row of each watched edge out of `from_key`, by its to_key."""
    from server.memory.store import operator_edges

    rows = await operator_edges.watched_edge_rows(ORG, namespace, from_key)
    return {str(r["to_key"]): r for r in rows}


async def _trace(namespace: str, key: str, agent: str = AGENT) -> str:
    from server.core.ch import get_client

    row = await get_client().query_one(
        "SELECT source_trace FROM loom.memory FINAL WHERE org = {org:String}"
        " AND namespace = {ns:String} AND agent = {a:String} AND memory_key = {k:String}",
        params={"org": ORG, "ns": namespace, "a": agent, "k": key},
    )
    return str((row or {}).get("source_trace") or "")


async def _rested(namespace: str) -> None:
    """The assumption, the decision resting on it, and the second the edge was written
    passed."""
    await _set(namespace, ASSUMPTION, CLAIM)
    await _set(namespace, DECISION, "Ledger writers take a row lock first.")
    await _link(namespace, DECISION, ASSUMPTION)
    await asyncio.sleep(1.1)


async def test_a_moved_upstream_raises_nothing_until_revised_at_its_new_key(ns: str) -> None:
    await _rested(ns)
    out = await _move(ns, ASSUMPTION, RENAMED)
    assert out.edges_carried == [] and "\nmoved:" in await _trace(ns, RENAMED)
    assert await _changes(ns) == []
    await _set(ns, RENAMED, REVISED)
    assert await _changes(ns) == [(RENAMED, "revised")]


async def test_without_a_redirect_and_moved_twice_the_row_is_followed(ns: str) -> None:
    await _rested(ns)
    await _move(ns, ASSUMPTION, RENAMED, keep_redirect=False)
    last = "assumption/postgres-locks"
    await _move(ns, RENAMED, last)
    assert await _changes(ns) == []
    await _set(ns, last, REVISED)
    assert await _changes(ns) == [(last, "revised")]


async def test_a_version_between_two_moves_keeps_the_chain(ns: str) -> None:
    """A verify of the moved row writes a version without the marker; the second move
    reads the row's history and still names the row it moves."""
    await _rested(ns)
    await _move(ns, ASSUMPTION, RENAMED)
    await _verify(ns, RENAMED)
    assert "\nmoved:" not in await _trace(ns, RENAMED)
    last = "assumption/postgres-locks"
    await _move(ns, RENAMED, last)
    assert "\nmoved:" in await _trace(ns, last)
    assert await _changes(ns) == []
    await _set(ns, last, REVISED)
    assert await _changes(ns) == [(last, "revised")]


async def test_a_pending_note_moves_with_its_upstream_and_names_the_new_key(ns: str) -> None:
    await _rested(ns)
    await _set(ns, ASSUMPTION, REVISED)
    await _move(ns, ASSUMPTION, RENAMED)
    assert await _changes(ns) == [(RENAMED, "revised")]


async def test_a_value_override_reads_revised_upstream(ns: str) -> None:
    await _rested(ns)
    await _move(ns, ASSUMPTION, RENAMED, value=REVISED)
    assert await _changes(ns) == [(RENAMED, "revised")]


async def test_a_flagged_dependent_keeps_its_notes_at_its_new_key(ns: str) -> None:
    await _rested(ns)
    written = (await _edges(ns, DECISION))[ASSUMPTION]
    await _set(ns, ASSUMPTION, REVISED)
    moved = "decisions/ledger-lock-order"
    out = await _move(ns, DECISION, moved)
    assert [(e.from_key, e.to_key, e.already_present) for e in out.edges_carried] == [
        (moved, ASSUMPTION, False)
    ]
    assert out.old_edges_kept is False
    assert await _changes(ns, moved) == [(ASSUMPTION, "revised")]
    copy = (await _edges(ns, moved))[ASSUMPTION]
    assert (copy["created_at"], copy["author"]) == (written["created_at"], written["author"])
    assert copy["tombstoned_at"] is None
    assert (await _edges(ns, DECISION))[ASSUMPTION]["tombstoned_at"] is not None
    # a new text on the move is a revision of the row: it settles its notes
    await _move(ns, moved, DECISION, value="Ledger writers lock advisory first.")
    assert await _changes(ns, DECISION) == []


async def test_a_shared_key_keeps_its_edges_until_its_last_row_moves(ns: str) -> None:
    shared, upstream, renamed = "facts/k", "facts/u", "facts/k2"
    await _set(ns, upstream, CLAIM)
    await _set(ns, shared, "Alice's reading of the lock.", agent="alice")
    await _set(ns, shared, "Bob's reading of the lock.", agent="bob")
    await _set(ns, DECISION, "Ledger writers take a row lock first.")
    await _link(ns, shared, upstream)
    await _link(ns, DECISION, shared)
    await asyncio.sleep(1.1)
    written = (await _edges(ns, shared))[upstream]

    out = await _move(ns, shared, renamed, agent="bob")
    assert [(e.from_key, e.to_key) for e in out.edges_carried] == [(renamed, upstream)]
    assert out.old_edges_kept is True and out.rows_sharing_edges == 0
    copy = (await _edges(ns, renamed))[upstream]
    assert (copy["created_at"], copy["author"]) == (written["created_at"], written["author"])
    assert (await _edges(ns, shared))[upstream]["tombstoned_at"] is None
    assert await _changes(ns) == []
    assert await _changes(ns, renamed, agent="bob") == []

    # bob's row at the new key and alice's at the old one each flag the decision
    await _set(ns, renamed, "Bob's revised reading.", agent="bob")
    await _set(ns, shared, "Alice's revised reading.", agent="alice")
    assert await _changes(ns) == [(shared, "revised"), (renamed, "revised")]
    # both rows still rest on the upstream
    await asyncio.sleep(1.1)
    await _set(ns, upstream, REVISED)
    assert await _changes(ns, shared, agent="alice") == [(upstream, "revised")]
    assert await _changes(ns, renamed, agent="bob") == [(upstream, "revised")]

    out = await _move(ns, shared, "facts/k3", agent="alice")
    assert out.old_edges_kept is False
    assert (await _edges(ns, shared))[upstream]["tombstoned_at"] is not None


async def test_onto_a_key_holding_the_edge_its_write_time_stays(ns: str) -> None:
    shared, upstream, there = "facts/k", "facts/u", "facts/k2"
    await _set(ns, upstream, CLAIM)
    await _set(ns, there, "Carol's reading of the lock.", agent="carol")
    await _link(ns, there, upstream)
    await asyncio.sleep(1.1)
    await _set(ns, shared, "Bob's reading of the lock.", agent="bob")
    await _link(ns, shared, upstream)
    before = (await _edges(ns, there))[upstream]

    out = await _move(ns, shared, there, agent="bob")
    assert [(e.to_key, e.already_present) for e in out.edges_carried] == [(upstream, True)]
    assert out.rows_sharing_edges == 1 and out.edges_refreshed == []
    assert (await _edges(ns, there))[upstream]["created_at"] == before["created_at"]


async def test_onto_a_key_that_removed_the_edge_the_copy_outranks_the_removal(ns: str) -> None:
    shared, upstream, there = "facts/k", "facts/u", "facts/k2"
    await _set(ns, upstream, CLAIM)
    await _set(ns, shared, "Bob's reading of the lock.", agent="bob")
    await _link(ns, shared, upstream)
    await _link(ns, there, upstream)
    await _link(ns, there, upstream, tombstone=True)
    removal = (await _edges(ns, there))[upstream]
    assert removal["tombstoned_at"] is not None

    out = await _move(ns, shared, there, agent="bob")
    assert [e.to_key for e in out.edges_refreshed] == [upstream]
    copy = (await _edges(ns, there))[upstream]
    assert copy["tombstoned_at"] is None and copy["created_at"] > removal["created_at"]


async def test_a_row_with_no_watched_edge_moves_without_the_marker(ns: str) -> None:
    await _set(ns, ASSUMPTION, CLAIM, source_trace="observed://runbook")
    await _move(ns, ASSUMPTION, RENAMED)
    assert await _trace(ns, RENAMED) == "observed://runbook"


async def test_a_marked_row_matches_its_trace_and_its_profile_redaction(ns: str) -> None:
    from server.memory.api.models_crud import MemoryGetInput, MemoryListInput
    from server.memory.app.handlers import handle_memory_get
    from server.memory.app.query import handle_memory_list
    from server.memory.store import redaction

    await _set(ns, ASSUMPTION, CLAIM, source_trace="observed://runbook")
    await _set(ns, DECISION, "Ledger writers take a row lock first.")
    await _link(ns, DECISION, ASSUMPTION)
    await _move(ns, ASSUMPTION, RENAMED)
    assert await _trace(ns, RENAMED) != "observed://runbook"
    listed = await handle_memory_list(
        MemoryListInput(org=ORG, namespace=ns, agent=AGENT, source_trace="observed://runbook")
    )
    assert [(e.memory_key, e.source_trace) for e in listed.entries] == [
        (RENAMED, "observed://runbook")
    ]
    # a read of another time matches it the same way
    now = datetime.now(UTC)
    for at in ({"known_as_of": now}, {"as_of": now}):
        past = await handle_memory_list(
            MemoryListInput(
                org=ORG, namespace=ns, agent=AGENT, source_trace="observed://runbook", **at
            )
        )
        assert [(e.memory_key, e.source_trace) for e in past.entries] == [
            (RENAMED, "observed://runbook")
        ], at
    # the answer serves the trace its writer stored, which a write accepts back
    got = await handle_memory_get(
        MemoryGetInput(org=ORG, namespace=ns, agent=AGENT, memory_key=RENAMED)
    )
    assert got.source_trace == "observed://runbook"

    # a profile row built from a memory is found again after a marked move
    built = await _set(ns, "facts/source", "Prefers advisory locks.", agent="-", user_id="u1")
    profile, renamed = "profile/locks", "profile/lock-choice"
    trace = f"profile.fold:locks:{built.memory_id}"
    await _set(
        ns,
        profile,
        "Uses advisory locks.",
        agent="-",
        user_id="u1",
        memory_type="profile",
        source_trace=trace,
    )
    await _link(ns, DECISION, profile)
    await _move(ns, profile, renamed, agent="-", user_id="u1")
    keys = await redaction.profile_keys_built_from(ORG, ns, "u1", str(built.memory_id))
    assert renamed in {str(k["memory_key"]) for k in keys}
