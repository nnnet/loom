"""Static guard for ClickHouse mutation callsites in server code."""

from __future__ import annotations

import re
from collections import Counter
from pathlib import Path

from server.erasure.store.mutations import LIGHTWEIGHT_PURGE_TABLES
from tests.unit.schema_ddl import ddl, tables

_MUTATION_RE = re.compile(
    r"ALTER\s+TABLE\s+loom\.(?P<table>[A-Za-z_]+)\s+"
    r"(?P<operation>UPDATE|DELETE|DROP\s+PARTITION)\b",
    re.MULTILINE,
)
_LIGHTWEIGHT_DELETE_RE = re.compile(
    r"DELETE\s+FROM\s+(?:loom\.(?P<table>[A-Za-z_]+)\b|\{(?P<name>\w+)\})"
)
_TABLE_NAME_RE = re.compile(r'^(?P<name>\w+) = "loom\.(?P<table>\w+)"$', re.MULTILINE)
_PROJECTION_RE = re.compile(r"^\s+PROJECTION \w+$", re.MULTILINE)


def _lightweight_delete_tables(text: str) -> set[str]:
    """The table of each `DELETE FROM` in a module's text: named in the statement, or
    through a constant the module assigns a `loom.<table>` string. A name the module
    assigns no such string (a parameter, another module's constant) reads as `""`."""
    named = {match["name"]: match["table"] for match in _TABLE_NAME_RE.finditer(text)}
    return {
        match["table"] or named.get(match["name"], "")
        for match in _LIGHTWEIGHT_DELETE_RE.finditer(text)
    }


# Every statically visible ALTER UPDATE/DELETE/DROP PARTITION in server/*.py must be
# listed here and explained in docs/architecture/clickhouse.md ("Deletes and
# mutations"). This count-based guard keeps
# the inventory honest without trying to parse Python string concatenation.
_EXPECTED_MUTATIONS = Counter(
    {
        # An offline restore clears every raw crawl version's approval, so no restored
        # history reactivates delegated source authority; a root-secret reseal rewrites
        # every raw version's sealed approval, so no old part keeps the retired seal.
        ("server/knowledge/store/sources.py", "knowledge_sources", "UPDATE"): 2,
        # The contradiction repair's edge close, end_edges, which ends a dropped fact's
        # edge with its triples (only when no live row keeps the pair), and the undo of
        # a close's own ends (reopen_closed_by).
        ("server/memory/app/projections.py", "entity_edges", "UPDATE"): 3,
        # One folded UPDATE per table per write (close_triples serves
        # both the deterministic repair and the LLM judgement), and
        # reopen_triples, which undoes a follow's close for a triple a row
        # written meanwhile holds (rare: only in that race), and end_triples_now,
        # which ends now a dropped fact that ends later (only when one does).
        ("server/memory/app/projections.py", "entity_triples", "UPDATE"): 3,
        # In-place retries and refusal termination never copy an erased transcript.
        ("server/memory/app/extraction_queue.py", "memory_extraction_queue", "UPDATE"): 2,
        ("server/memory/store/blacklist.py", "blacklist", "UPDATE"): 1,
        ("server/memory/store/conflicts.py", "conflict_allowlist", "UPDATE"): 1,
        # conversation.compact's tombstone_messages.
        ("server/knowledge/store/conversations.py", "conversations", "UPDATE"): 1,
        # conversation.undo_import tombstones one page of an import batch per call (<=10 threads,
        # keys in one bound parameter) and waits, so the next page's read does not return it again.
        ("server/knowledge/store/conversation_batches.py", "conversations", "UPDATE"): 1,
        # The first boot under the Postgres authority empties the uploads table once
        # its unexpired rows are in Postgres, not waited for: no path of that authority
        # reads it.
        ("server/knowledge/store/ingestions.py", "knowledge_uploads", "DELETE"): 1,
        # tombstone_by_id writes a versioned row + embeddings cascade, not an
        # ALTER UPDATE.
        # Task inbox plane: the lease table is KeeperMap, so
        # these address a Keeper znode (a compare-and-swap under strict mode
        # and the terminal-state key drop), not a MergeTree part; the third UPDATE moves
        # an idle row at an older fence to a reopen's fence, and the fourth gives a
        # row back idle (a claim that backs out, the lease reconcile); the second DELETE
        # is the reconcile's, guarded on the holder and fence it read.
        ("server/tasks/store/repo.py", "task_leases", "UPDATE"): 4,
        ("server/tasks/store/repo.py", "task_leases", "DELETE"): 2,
        # run.complete drops a run id claim, also a KeeperMap key (the erasure saga's
        # drop goes through erasure.store.mutations.run_keeper_delete).
        ("server/tasks/store/runs.py", "agent_run_claims", "DELETE"): 1,
        # KeeperMap keys only (elsewhere an end is a row): a projection's end drops its
        # slot key, a begin clears a slot a dead process left, and a graph write raises
        # its namespace's write key (a version-checked UPDATE).
        ("server/memory/store/graph_projections.py", "graph_projections", "DELETE"): 2,
        ("server/memory/store/graph_projections.py", "graph_projections", "UPDATE"): 1,
        # The leader's hourly sweep of the slot keys of projections that died.
        ("server/core/leases.py", "graph_projections", "DELETE"): 1,
        # The leader's sweep, every ten minutes, of the heartbeat keys of processes gone an hour:
        # KeeperMap keys, not a MergeTree part.
        ("server/core/instances.py", "instances", "DELETE"): 1,
        ("server/core/instances.py", "cell_heartbeats", "DELETE"): 1,
        # Sign-in state, a KeeperMap key per pending login: a compare-and-swap
        # on the key's value under strict mode, its drop when the login ends,
        # and the sweep of expired keys.
        ("server/auth/claims.py", "oauth_signin_state", "UPDATE"): 1,
        ("server/auth/claims.py", "oauth_signin_state", "DELETE"): 2,
        # Conditional Keeper key recovery, only after a kernel death proof and
        # a server-side quiescence check; not a MergeTree data mutation.
        # memory.redact scrubs the named historical version and the profile
        # versions built from it in one statement per table, on loom.memory and
        # on the append-only mirror (ALTER UPDATE does not flow through
        # memory_versions_mv).
        ("server/memory/store/redaction.py", "memory", "UPDATE"): 1,
        ("server/memory/store/redaction.py", "memory_versions", "UPDATE"): 1,
        # a deleted code link's suggestion, a rewrite of the redacted text
        ("server/memory/store/redaction.py", "memory_code_links", "UPDATE"): 1,
        # a shared copy promoted from the key that holds the redacted text
        ("server/memory/store/redaction.py", "shared", "UPDATE"): 1,
        # ... and the same version in the history of shared copies, which the view
        # fills from inserts alone
        ("server/memory/store/redaction.py", "shared_versions", "UPDATE"): 1,
        # Historical definition redaction scrubs every private candidate version,
        # including status copies; a replacement row leaves the copied text in history.
        ("server/memory/store/learnings.py", "learnings_queue", "UPDATE"): 1,
        # Expiry sweep `demote`: clears expires_at and lowers
        # confidence on the key's embedding rows in place — the same mirror
        # memory.touch performs; the memory-table side is a version row.
        # memory.apply label / demote: tags or confidence
        # mirrored onto the key's embedding rows; the memory-table side is a
        # version row. One helper, one UPDATE statement, ALTER fallback inline.
        # The repair's operator queue, narrow by failure id: one UPDATE resolves, one
        # abandons a failure no retry can repair, one carries a failed replay's closes.
        ("server/memory/app/projection_failures.py", "memory_projection_failures", "UPDATE"): 3,
        # A row's edge links, by link and by the values of rows with the entities each
        # keeps: after the write's response, in the sensitivity sweep and in the replay
        # of an owed drop, where `ops.projection_failures.retry` waits for it in its
        # request. The table carries the `by_fact` projection, so the delete is a
        # mutation and not a lightweight delete
        # (test_no_lightweight_delete_names_a_table_that_carries_a_projection).
        ("server/memory/store/edge_row_links.py", "entity_edge_rows", "DELETE"): 2,
        # The one-time identity pass deletes the link rows it re-derived under another
        # name, once their replacements are inserted: a full mutation, waited for on every
        # replica, at most one per table per pass and none while one is unfinished.
        ("server/memory/store/entity_repair.py", "entity_edge_rows", "DELETE"): 1,
        ("server/memory/store/entity_repair.py", "entity_triple_rows", "DELETE"): 1,
        # The decision purge (server/memory/app/decision_purge.py) deletes a group's rows of
        # the tables that carry a projection: each sent once per group of 500 keys, only
        # when the table holds a row of the group and runs no mutation, never waited on;
        # the history's only once no entity row of the keys' ids is left.
        ("server/memory/store/decision_purge.py", "memory_versions", "DELETE"): 1,
        ("server/memory/store/decision_purge.py", "entity_edge_rows", "DELETE"): 1,
        ("server/memory/store/decision_purge.py", "entity_triple_rows", "DELETE"): 1,
        # skill.delete removes text an administrator asked to remove; not waited on.
        ("server/identity/store/skills.py", "skills", "DELETE"): 1,
        # Not a mutation: an erasure drops whole partitions of the index table, because
        # ClickHouse stops searching the graph of a part that holds a deleted row. The
        # drop is done when the statement returns; nothing waits on system.mutations.
        ("server/erasure/store/steps_index_vectors.py", "chunk_vectors", "DROP PARTITION"): 1,
        # The same for the memory index table.
        ("server/erasure/store/steps_index_vectors.py", "memory_vectors", "DROP PARTITION"): 1,
    }
)


def test_clickhouse_mutation_inventory_is_classified() -> None:
    """New server-side CH mutations must be consciously classified."""

    root = Path("server")
    observed: Counter[tuple[str, str, str]] = Counter()
    for path in root.rglob("*.py"):
        rel = path.as_posix()
        text = path.read_text()
        for match in _MUTATION_RE.finditer(text):
            observed[(rel, match.group("table"), match.group("operation"))] += 1

    assert observed == _EXPECTED_MUTATIONS


def test_no_lightweight_delete_names_a_table_that_carries_a_projection() -> None:
    # A lightweight delete keeps the rows in their part behind a mask, and ClickHouse
    # 26.4 builds the projection of a masked part with the masked rows in it: a read
    # ClickHouse answers from the projection then returns deleted rows. Fails when a
    # statement under server/ sends `DELETE FROM` to a table whose dump declares a
    # projection, named in the statement or through a constant of the same module, or
    # when `LIGHTWEIGHT_PURGE_TABLES` names one; a table passed in by a caller or named
    # by another module's constant is not seen. Such a table is deleted from with
    # `ALTER TABLE … DELETE`, which rewrites the part and its projection without the
    # rows.
    projected = {table for table in tables() if _PROJECTION_RE.search(ddl(table))}
    assert {"entity_edge_rows", "entity_triple_rows"} <= projected
    lightweight = {
        (path.as_posix(), table)
        for path in Path("server").rglob("*.py")
        for table in _lightweight_delete_tables(path.read_text())
    }
    assert lightweight, "the scan found no lightweight delete"
    assert sorted(hit for hit in lightweight if hit[1] in projected) == []
    assert sorted(projected & {t.removeprefix("loom.") for t in LIGHTWEIGHT_PURGE_TABLES}) == []


def test_the_scan_reads_a_table_named_through_a_module_constant() -> None:
    # Most store modules name their table in a constant. Fails when the scan sees only
    # a table written in the statement: a projection added to such a table would pass.
    module = (
        'TABLE = "loom.entity_edge_rows"\n\n\n'
        "async def drop(ch):\n"
        '    await ch.execute(f"DELETE FROM {TABLE} WHERE org = {{org:String}}")\n'
        '    await ch.execute("DELETE FROM loom.skills WHERE org = {org:String}")\n'
    )
    assert _lightweight_delete_tables(module) == {"entity_edge_rows", "skills"}
    # A table the module does not name is read as no table.
    assert _lightweight_delete_tables('f"DELETE FROM {table} WHERE {where}"') == {""}
