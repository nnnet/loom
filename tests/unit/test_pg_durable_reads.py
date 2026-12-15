"""Rows go to ClickHouse only once the synchronous standbys hold them.

A commit whose standby wait was cancelled is visible on the primary alone; a failover
loses it. A ClickHouse send fed by a Postgres read must therefore send only what the
caller committed or claimed, or read durably first (`pg.durable_transaction`,
`pg_memory._read`). These tests pin who reads what, and the gate's placement.
"""

from __future__ import annotations

import ast
import asyncio
import pathlib
from typing import Any

import pytest

from server.core import pg
from server.memory.app import pg_delivery
from server.memory.store import pg_batch, pg_memory
from server.settings import settings
from tests.unit.clock_fake import ManualClock

ROOT = pathlib.Path(__file__).resolve().parents[2]

# The functions of the journal stores that write, claim, complete, sweep or only
# encode: everything else is a read.
_NOT_READS = {
    "pg_memory": {
        "encode_row", "sparse_row", "decode_row", "encode_audit", "decode_audit", "protection",
        "heads_unchanged", "write_recheck",
        "unchanged", "policy_scopes", "policy_part", "deleted_decision",
        "embedded", "newer_copy", "commit_versions", "complete", "complete_each", "hand_over",
        "claim_due", "defer_audits", "release", "renew", "sweep_settled", "claim_outbox",
        "drop_outbox", "fail_outbox", "sweep_erasure_evidence", "record_failure", "redact",
        "fold_usage", "republish_targets", "hold_for_republish", "hold", "release_held",
        "clear_payloads", "release_unanswered", "hold_back", "release_parked", "sweep_staged",
        "bfloat16_floats",
    },
    "pg_documents": {
        "refuse_unstorable_keys", "encode_row", "decode_row", "commit", "complete",
        "complete_own", "drop_unbacked", "claim_due", "failed", "release", "drop_version",
        "sweep_erasure_evidence", "sweep_settled", "keep_text", "restore_text",
        "hold_for_republish", "hold_heads", "release_held",
    },
    # Writes, each in its own transaction, and the ClickHouse projection; `take` commits
    # the token it returns; `expire` is one autocommit delete.
    "pg_jobs": {"project", "insert", "adopt", "take", "save", "request_cancel", "expire"},
    # Writes, each in its own transaction (an upsert returns the rows it wrote, a delete
    # what it removed, `forget_published` also the snapshots later rows serve, which only
    # keep rows from a ClickHouse delete), and the check of what Postgres can store.
    "pg_datasets": {"storable", "upsert", "approve", "forget", "forget_published"},
}  # fmt: skip

_STORES = {
    "pg_memory": "server/memory/store/pg_memory.py",
    "pg_documents": "server/knowledge/store/pg_documents.py",
    "pg_jobs": "server/knowledge/store/pg_jobs.py",
    "pg_datasets": "server/knowledge/store/pg_datasets.py",
}

# Every module that calls a read of the journal stores, and why what it reads reaches
# ClickHouse only durably. A new caller is classified here before it ships.
_CALLERS = {
    "server/health.py": "counts for the health report; sends nothing",
    "server/cli/deliveries.py": "counts the parked deliveries for the operator; sends nothing",
    "server/cli/instance_export.py": "a bundle to the operator; sends nothing, and an "
    "import's writes from it commit",
    "server/cli/instance_import.py": "what a resumed import must not write again; the "
    "writes it decides commit",
    "server/knowledge/workers/pg_delivery.py": "counts the backlog for a gauge; sends nothing",
    "server/memory/workers/pg_delivery.py": "counts the backlogs for gauges; sends nothing",
    "server/knowledge/workers/pg_retention_sweep.py": "reads a sweep's backlog age for a "
    "gauge; sends nothing",
    "server/memory/workers/pg_retention_sweep.py": "reads a sweep's backlog age for a gauge; "
    "sends nothing",
    "server/knowledge/app/ingest_jobs.py": "a job's status to the caller and the worker's "
    "queue, and the versions knowledge.inspect compares (sends nothing); a job reaches "
    "ClickHouse from `ingest_run._take`'s durable read or a save",
    "server/knowledge/app/ingest_run.py": "a job is projected from a durable read or its own "
    "save; a run's read under its token decides a save, which commits",
    "server/knowledge/app/grep.py": "filters what a knowledge.grep page serves; sends nothing",
    "server/knowledge/app/covering.py": "drops documents deleted at the head from what a "
    "knowledge.covering page serves; sends nothing",
    "server/knowledge/app/inspect.py": "a report to the caller; sends nothing",
    "server/knowledge/app/restore_reconcile.py": "the reconcile's heads, held sources and "
    "lost dataset sources decide holds and print commands; a held head reaches ClickHouse "
    "through a claim",
    "server/knowledge/app/pg_serving.py": "filters what a knowledge search serves; sends nothing",
    "server/knowledge/store/blobs.py": "keeps originals a commit owes; deletes none of them",
    "server/knowledge/store/datasets.py": "catalog rows to the caller; a write it decides "
    "(a carry, an approval) projects only its own commit",
    "server/knowledge/store/documents.py": "reads beside the writer's own commit; "
    "the worker's sends are its durable claims; a read receipt of `knowledge.get` sends "
    "the served revision and version, never content, and may name a revision a failover "
    "loses; a document review's row names the head's version and hash, never content, "
    "and may name a revision a failover loses",
    "server/memory/app/blacklist_guard.py": "captures a value guard; each resulting write "
    "commits with its policy generations rechecked",
    "server/memory/app/blacklist_sweep.py": "tombstones through its own commit",
    "server/memory/app/bulk_set.py": "decides a write, which commits; a dedup against "
    "an undelivered keeper answers the caller, and its usage event may name an id a "
    "failover leaves unheld (a first version) or on the key's older revision, which it "
    "then reinforces",
    "server/memory/app/code_link_cursors.py": "the code-link worker's generations and "
    "watermarks are read durably, and no cursor is set above them",
    "server/memory/app/code_unlinked.py": "the heads' seqs tell a read memory from an "
    "unread one for a report; sends nothing",
    "server/memory/app/conflicts.py": "refuses a write before its commit",
    "server/memory/app/curation.py": "scrubs delete; a row kept for a head a failover "
    "loses is residue the reconcile removes; the versions a history lists answer the "
    "caller and send nothing",
    "server/memory/app/edge_links.py": "reads durably which rows are still 'high' before "
    "ClickHouse deletes their links",
    "server/memory/app/finding_evidence.py": "which samples a report lists; sends nothing",
    "server/memory/app/graph_holders.py": "a fence's head only decides whether committed "
    "rows still stand (storage-authority.md)",
    "server/memory/app/graph_relink.py": "the oldest owed row's commit only moves a sweep's "
    "start earlier; sends nothing",
    "server/memory/app/high_fence.py": "the outcome of the caller's own commit",
    "server/memory/app/key_supersession.py": "decides a write, which commits",
    "server/memory/app/namespace_rollback.py": "plans a rollback, which commits",
    "server/memory/app/period_digest.py": "decides a write, which commits",
    "server/memory/app/pg_admission.py": "the barrier and the admission; a write commits",
    "server/memory/app/pg_delivery.py": "a head that is not the claimed revision is read again "
    "durably, and the document built or settled from that read; the owed audit read only "
    "holds the audit verifier back and sends nothing",
    "server/memory/app/restore_reconcile.py": "the reconcile's heads decide holds, its "
    "redactions run through a commit; a held revision reaches ClickHouse through a claim",
    "server/memory/app/restore.py": "the outcome of the caller's own commit",
    "server/memory/app/retrieval/chunks.py": "drops the chunks of a parent a search would "
    "not serve, and dates the rest; sends nothing",
    "server/memory/app/retrieval/pool.py": "the values a search matches its set chunks "
    "against; sends nothing",
    "server/memory/app/search/payload.py": "a search's usage rows to the caller; sends nothing",
    "server/memory/app/search/pg_validation.py": "filters what a search serves; sends nothing",
    "server/memory/app/sensitivity_sweep.py": "closes facts only of a version ClickHouse holds",
    "server/memory/app/served_duplicates.py": "hides the duplicates a search pooled; sends nothing",
    "server/memory/app/snapshot_rows.py": "a snapshot to the caller; a restore commits",
    "server/memory/app/stewardship.py": "tells a head ClickHouse trails from an absent one, "
    "which only asks the caller to retry; sends nothing",
    "server/memory/app/update.py": "a write's guard; the write commits",
    "server/memory/app/write.py": "a write's guard; the write commits",
    "server/memory/store/code_links.py": "the code-link worker's heads and linkable ids "
    "are read durably before it writes or deletes ClickHouse links",
    "server/memory/store/conflicts.py": "reads durably whether a writer still holds the "
    "texts an allowed pair records before `conflicts.resolve` writes the pair again",
    "server/memory/store/dedup.py": "the canonicals, successors and ids a read names; sends "
    "nothing but `memory.dedup_collapse`'s restamp of a duplicate's mirror to the status "
    "`loom.memory` already holds",
    "server/memory/store/embeddings.py": "filters rows ClickHouse already holds; a vector "
    "copy's head check reads durably before it tombstones the copy",
    "server/memory/store/history.py": "history to the caller; sends nothing",
    "server/memory/store/lifecycle.py": "decides a delete, which commits",
    "server/memory/store/past_time.py": "the heads decide whether a read at another time "
    "serves a key's history; sends nothing",
    "server/memory/store/pg_batch.py": "a newer head copy is read again durably",
    "server/memory/store/pg_publish.py": "live decision writers are read durably",
    "server/memory/store/reads.py": "point reads to the caller; a read receipt sends the "
    "served version and hash, never content, and may name a revision a failover loses; "
    "the heads read for use guidance filter what a search, a file lookup and a stack "
    "serve and feed the guidance on the answer, and send nothing; "
    "the pending heads of a proposal decision feed a write, which commits over the "
    "versions read",
    "server/memory/store/records.py": "a retirement reads its writers durably; "
    "`live_writer_record` filters a request's read, which commits through `memory.set`",
    "server/memory/store/redaction.py": "decides a redaction, which commits",
    "server/memory/store/refusals.py": "reads durable sources before publication, then "
    "rechecks their heads on the admission transaction's connection",
    "server/memory/store/shared.py": "qualifies a durable source before its fenced promotion",
    "server/memory/store/summary_sources.py": "reads durable source proofs before publication, "
    "then rechecks them under the same transaction's admission locks",
    "server/memory/store/sweeps.py": "withholds the orphan scan's stub from a key whose "
    "search document a delivery owes; a revision a failover loses is queued by a later "
    "pass; sends nothing",
    "server/memory/store/upstream_reads.py": "the heads tell a history that trails them "
    "from a caught-up one for the upstream notes a read serves; sends nothing",
    "server/memory/store/usage.py": "names the row a usage event or served row lands on "
    "(an id, never content); the id may name a first version a failover loses, or a row "
    "whose newest revision a failover loses",
    "server/memory/workers/pg_payload_clear.py": "clears through its own commit, and only "
    "revisions delivered a horizon ago that ClickHouse holds",
}


def _reads() -> dict[str, set[str]]:
    out = {}
    for alias, path in _STORES.items():
        tree = ast.parse((ROOT / path).read_text())
        public = {
            n.name
            for n in tree.body
            if isinstance(n, ast.FunctionDef | ast.AsyncFunctionDef) and not n.name.startswith("_")
        }
        assert _NOT_READS[alias] <= public, f"{alias}: listed but gone"
        out[alias] = public - _NOT_READS[alias]
    return out


def test_every_caller_of_a_journal_read_is_classified() -> None:
    reads = _reads()
    modules = {f"{path[:-3].replace('/', '.')}": alias for alias, path in _STORES.items()}
    callers = set()
    for path in (ROOT / "server").rglob("*.py"):
        rel = str(path.relative_to(ROOT))
        if rel in _STORES.values():
            continue
        for node in ast.walk(ast.parse(path.read_text())):
            # The scan sees `pg_memory.<read>`: every other way to reach a read is refused.
            if isinstance(node, ast.ImportFrom):
                assert not (node.level and node.module and node.module.split(".")[-1] in _STORES), (
                    f"{rel}: import the store absolutely"
                )
                if node.module in modules:
                    named = {a.name for a in node.names} & reads[modules[node.module]]
                    assert not named, f"{rel}: call {sorted(named)} through the module"
                for a in node.names:
                    assert a.name not in _STORES or a.asname in (None, a.name), f"{rel}: {a.asname}"
            if isinstance(node, ast.Import):
                for a in node.names:
                    assert a.name not in modules, f"{rel}: import {a.name} with from"
            if (
                isinstance(node, ast.Attribute)
                and isinstance(node.value, ast.Name)
                and node.attr in reads.get(node.value.id, ())
            ):
                callers.add(rel)
    assert callers - _CALLERS.keys() == set(), "classify the new caller in _CALLERS"
    assert _CALLERS.keys() - callers == set(), "a classified caller reads no more: drop it"


class _Conn:
    def __init__(self, log: list[str]) -> None:
        self.log = log

    async def fetch(self, sql: str, *args: Any) -> list[Any]:
        self.log.append("read")
        return []

    async def execute(self, sql: str, *args: Any) -> str:
        assert "pg_logical_emit_message(true" in sql
        self.log.append("message")
        return "SELECT 1"


def _fake_transaction(monkeypatch: pytest.MonkeyPatch, log: list[str]) -> None:
    from contextlib import asynccontextmanager

    @asynccontextmanager
    async def transaction():  # type: ignore[no-untyped-def]
        log.append("begin")
        yield _Conn(log)
        log.append("commit")

    monkeypatch.setattr(pg, "transaction", transaction)


def test_durable_transaction_writes_its_message_last_before_the_commit(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    log: list[str] = []
    _fake_transaction(monkeypatch, log)

    async def run() -> None:
        async with pg.durable_transaction() as conn:
            await conn.fetch("SELECT 1")

    asyncio.run(run())
    assert log == ["begin", "read", "message", "commit"]


def test_the_heads_a_clickhouse_write_checks_are_read_durably(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Which rows are still 'high' decides a links delete, a head's sensitivity the
    tombstones over copied vectors, and which writer still holds an allowed pair's texts
    the hashes the pair is written with."""
    log: list[str] = []
    _fake_transaction(monkeypatch, log)
    mid = "00000000-0000-0000-0000-000000000001"
    asyncio.run(pg_memory.high_entities_by_ids("o", "n", [mid]))
    asyncio.run(pg_memory.head_sensitivities([("o", "n", "a", "u", "s", "k")]))
    asyncio.run(pg_memory.pair_still_held("o", "n", "a", "1" * 64, "b", "2" * 64))
    assert log == ["begin", "read", "message", "commit"] * 3


def _claim(version: int, sha: str = "a") -> pg_memory.Claimed:
    row = {
        "org": "o",
        "namespace": "n",
        "agent": "a",
        "user_id": "u",
        "session_id": "s",
        "memory_key": "k",
        "version": version,
        "content_sha256": sha,
        "memory_id": "m",
        "memory_type": "semantic",
        "sensitivity": "",
    }
    return pg_memory.Claimed("o", "n", 1, 2, 1, 0, row, {}, deadline=1e18)


def _head(version: int, sha: str = "a" * 64) -> dict[str, Any]:
    return {**_claim(version, sha).row, "embedding_status": "embedded"}


@pytest.mark.parametrize(
    "first, durable_reads",
    [
        pytest.param(lambda c: c.row, 0, id="own revision: no durable read"),
        pytest.param(lambda c: _head(9), 1, id="newer copy: read again durably"),
        pytest.param(
            lambda c: None, 1, id="no head (an erasure): settled only from a durable read"
        ),
        pytest.param(
            lambda c: {**c.row, "redacted_at": "2026-01-01 00:00:00"},
            1,
            id="redacted in place: settled only from a durable read",
        ),
        pytest.param(
            lambda c: {**_head(9), "tombstoned_at": "2026-01-01 00:00:00"},
            1,
            id="newer delete: settled unsent only from a durable read",
        ),
    ],
)
def test_still_heads_reads_durably_only_for_another_commit(
    monkeypatch: pytest.MonkeyPatch, first: Any, durable_reads: int
) -> None:
    claim = _claim(5, "a" * 64)
    calls: list[bool] = []

    async def heads_by_keys(keys, *, include_tombstoned=False, durable=False):  # type: ignore[no-untyped-def]
        calls.append(durable)
        head = first(claim)
        return {} if head is None else {pg_memory.identity_key(claim.row): head}

    monkeypatch.setattr(pg_memory, "heads_by_keys", heads_by_keys)
    asyncio.run(pg_delivery._still_heads([claim], deadline=1e18))
    assert calls.count(True) == durable_reads


@pytest.mark.parametrize(
    "plain, again, built",
    [
        pytest.param("delete", "own", [5], id="a delete only on the primary: the claim's own"),
        pytest.param("copy", "delete", [], id="a copy deleted since: nothing built"),
        pytest.param("delete", "copy", [9], id="a delete read again as a copy: built onto it"),
    ],
)
def test_still_heads_decides_from_the_durable_read(
    monkeypatch: pytest.MonkeyPatch, plain: str, again: str, built: list[int]
) -> None:
    claim = _claim(5, "a" * 64)
    heads = {
        "own": claim.row,
        "copy": _head(9),
        "delete": {**_head(9), "tombstoned_at": "2026-01-01 00:00:00"},
    }

    async def heads_by_keys(keys, *, include_tombstoned=False, durable=False):  # type: ignore[no-untyped-def]
        return {pg_memory.identity_key(claim.row): heads[again if durable else plain]}

    monkeypatch.setattr(pg_memory, "heads_by_keys", heads_by_keys)
    out = asyncio.run(pg_delivery._still_heads([claim], deadline=1e18))
    assert [int(c.row["version"]) for c in out] == built


def _lease_clock(monkeypatch: pytest.MonkeyPatch) -> ManualClock:
    """`pg_lease`'s clock, at 0 until a fake advances it."""
    from server.core import pg_lease

    clock = ManualClock()
    monkeypatch.setattr(pg_lease, "time", clock)
    return clock


def test_still_heads_gives_back_claims_a_standby_wait_left_no_lease(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    claim = _claim(5, "a" * 64)
    clock = _lease_clock(monkeypatch)

    async def heads_by_keys(keys, *, include_tombstoned=False, durable=False):  # type: ignore[no-untyped-def]
        if durable:
            clock.advance(100)  # the standby wait outlasts the lease
        return {pg_memory.identity_key(claim.row): _head(9)}

    monkeypatch.setattr(pg_memory, "heads_by_keys", heads_by_keys)
    # An outage, which the pass releases uncounted, not an attempt.
    with pytest.raises(pg.PostgresUnavailableError):
        asyncio.run(pg_delivery._still_heads([claim], deadline=10.0))


def test_flush_decides_again_from_the_durable_read(monkeypatch: pytest.MonkeyPatch) -> None:
    """A copy the first read showed and the durable read no longer holds (it was on the
    primary alone, or deleted since) sends nothing; its delivery goes to `stale`."""
    doc = {**_claim(5, "a" * 64).row}
    reads: list[bool] = []

    async def heads_owing(keys, *, durable=False):  # type: ignore[no-untyped-def]
        reads.append(durable)
        return {} if durable else {pg_memory.identity_key(doc): (_head(9), 0)}

    entry = _flush_entry(doc)
    monkeypatch.setattr(pg_memory, "heads_owing", heads_owing)
    sent = asyncio.run(pg_batch._served_documents([entry]))  # type: ignore[list-item]
    assert reads == [False, True]
    assert sent[id(entry)] == {}
    assert entry.stale == [("o", "n", 1)]


def test_a_decision_read_for_a_request_waits_for_no_standby(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Only a record retirement reads its writers durably: a request reading the live
    decision writers stays up while the standby is down."""
    from server.memory.store import records

    seen: list[bool] = []

    async def live_decision_writers(org, namespace, keys, *, durable=False):  # type: ignore[no-untyped-def]
        seen.append(durable)
        return []

    monkeypatch.setattr(pg_memory, "live_decision_writers", live_decision_writers)
    monkeypatch.setattr(pg, "enabled", lambda: True)

    class _CH:
        async def query_all(self, *a: Any, **k: Any) -> list[Any]:
            return []

        async def query_one(self, *a: Any, **k: Any) -> None:
            return None

    asyncio.run(records.live_writer_record("o", "n", "k", ch=_CH()))  # type: ignore[arg-type]
    assert seen == [False]


def test_the_pending_heads_of_a_decision_are_the_authoritys(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Under Postgres a decision picks among the authority's live heads of its keys that
    are still proposed, whole as the authority holds them, so a proposal ClickHouse has
    not published is decided and one it still shows as pending is not. The statement
    keeps the proposed heads, so the rows of a key in another status are not fetched.
    Fails when the read asks ClickHouse, or filters the status after the fetch."""
    from server.memory.store import reads

    sent: list[tuple[str, tuple[Any, ...]]] = []

    def head(memory_id: str, key: str, user: str) -> dict[str, Any]:
        row = {
            "memory_id": memory_id,
            "org": "o",
            "namespace": "n",
            "agent": "a",
            "user_id": user,
            "session_id": "-",
            "memory_key": key,
            "memory_type": "semantic",
            "value": "the text",
            "status": "proposed",
            "version": 3,
            "confidence": 0.5,
            "pinned": 0,
            "created_at": "2026-01-01T00:00:00",
            "content_sha256": "ab" * 32,
        }
        counters = {"folded_evidence": None, "folded_recall": None, "folded_recalled_at": None}
        return {**row, "row": row, **counters}  # the typed columns beside the stored row

    async def fetch(sql: str, *args: Any) -> list[dict[str, Any]]:
        sent.append((sql, args))
        return [head("m1", "k1", "u1"), head("m2", "k1", "u2")]

    class _NoClickHouse:
        async def query_all(self, *a: Any, **k: Any) -> list[Any]:
            raise AssertionError("the authority answers, not ClickHouse")

    monkeypatch.setattr(pg, "fetch", fetch)
    monkeypatch.setattr(pg, "enabled", lambda: True)
    ch: Any = _NoClickHouse()
    heads = asyncio.run(reads.pending_heads_by_keys("o", "n", ["k2", "k1", "k1"], cap=10, ch=ch))
    ((sql, args),) = sent
    # Every identity of the namespace, and only the heads still proposed.
    assert args == ("o", "n", ["k1", "k2"], "proposed")
    assert "coalesce(row->>'status', 'active') = $4" in sql
    assert [(h["memory_id"], h["memory_key"], h["content_sha256"]) for h in heads] == [
        ("m1", "k1", "ab" * 32),
        ("m2", "k1", "ab" * 32),
    ]
    # The heads are whole, so the rows a decision writes from are not read a second time.
    whole = asyncio.run(reads.whole_rows("o", "n", heads[:1], ch=ch))
    assert [(mid, row.user_id, row.value, row.version) for mid, row in whole.items()] == [
        ("m1", "u1", "the text", 3)
    ]


def test_a_retirement_gives_back_claims_a_standby_wait_left_no_lease(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from server.memory.store import pg_publish

    clock = _lease_clock(monkeypatch)

    async def live_decision_writers(org, namespace, keys, *, durable=False):  # type: ignore[no-untyped-def]
        assert durable
        clock.advance(100)  # the standby wait outlasts the lease
        return []

    monkeypatch.setattr(pg_memory, "live_decision_writers", live_decision_writers)
    owed = pg_publish.OwedRecord({"memory_key": "k"}, ("o", "n", 1), 1)
    error = asyncio.run(pg_publish.retire_decision_records([owed], deadline=10.0, ch=None))  # type: ignore[arg-type]
    # An outage: the pass releases its claims uncounted.
    assert isinstance(error, pg.PostgresUnavailableError)


def _a_lease() -> float:
    """A claim's deadline as the worker's lease sets it, from now."""
    import time

    return time.monotonic() + settings.pg_delivery_lease_seconds


def test_a_copy_read_durably_within_its_lease_is_sent(monkeypatch: pytest.MonkeyPatch) -> None:
    claim = _claim(5, "a" * 64)

    async def heads_by_keys(keys, *, include_tombstoned=False, durable=False):  # type: ignore[no-untyped-def]
        return {pg_memory.identity_key(claim.row): _head(9)}

    monkeypatch.setattr(pg_memory, "heads_by_keys", heads_by_keys)
    built = asyncio.run(pg_delivery._still_heads([claim], deadline=_a_lease()))
    assert [c.row["version"] for c in built] == [9]


def test_a_retirement_read_durably_within_its_lease_is_sent(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from server.memory.store import pg_publish

    sent: list[str] = []

    async def live_decision_writers(org, namespace, keys, *, durable=False):  # type: ignore[no-untyped-def]
        return []

    async def tombstone(org, namespace, keys, *, version, ch, live):  # type: ignore[no-untyped-def]
        sent.append("retired")

    async def complete(*a: Any, **k: Any) -> None:
        sent.append("cleared")

    monkeypatch.setattr(pg_memory, "live_decision_writers", live_decision_writers)
    monkeypatch.setattr(pg_publish, "tombstone_decision_records", tombstone)
    monkeypatch.setattr(pg_memory, "complete", complete)
    owed = pg_publish.OwedRecord({"memory_key": "k"}, ("o", "n", 1), 1)
    error = asyncio.run(
        pg_publish.retire_decision_records([owed], deadline=_a_lease(), ch=None)  # type: ignore[arg-type]
    )
    assert error is None and sent == ["retired", "cleared"]


def test_a_retirement_that_reads_its_own_writers_reads_them_durably(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from server.memory.store import records

    seen: list[bool] = []

    async def live_decision_writers(org, namespace, keys, *, durable=False):  # type: ignore[no-untyped-def]
        seen.append(durable)
        raise RuntimeError("stop before ClickHouse")

    monkeypatch.setattr(pg_memory, "live_decision_writers", live_decision_writers)
    monkeypatch.setattr(pg, "enabled", lambda: True)
    with pytest.raises(RuntimeError):
        asyncio.run(records.tombstone_decision_records("o", "n", ["k"], version=1, ch=object()))  # type: ignore[arg-type]
    assert seen == [True]


def test_boot_refuses_a_role_that_may_not_write_the_message(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import asyncpg

    from server.core import pg_profile

    async def refused() -> None:
        raise asyncpg.InsufficientPrivilegeError("permission denied for function")

    monkeypatch.setattr(pg, "check_durable_message", refused)
    with pytest.raises(pg_profile.DurabilityRefused, match="GRANT EXECUTE"):
        asyncio.run(pg_profile.check_durability())


def test_a_lease_spent_before_the_durable_read_counts_as_the_attempt(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A lease gone before the durable read is the send's own (PublicationPending,
    counted), not a standby outage."""
    from server.core import pg_lease

    claim = _claim(5, "a" * 64)
    reads: list[bool] = []

    async def heads_by_keys(keys, *, include_tombstoned=False, durable=False):  # type: ignore[no-untyped-def]
        reads.append(durable)
        return {pg_memory.identity_key(claim.row): _head(9)}

    monkeypatch.setattr(pg_memory, "heads_by_keys", heads_by_keys)
    with pytest.raises(pg_lease.PublicationPending):
        asyncio.run(pg_delivery._still_heads([claim], deadline=0.0))
    assert reads == [False]  # no durable read was made


@pytest.mark.parametrize(
    "head",
    [
        pytest.param({"redacted_at": "2026-01-01 00:00:00"}, id="a redacted copy"),
        pytest.param({"tombstoned_at": "2026-01-01 00:00:00"}, id="a deleted copy"),
    ],
)
def test_the_flush_builds_no_document_onto_a_redacted_or_deleted_head(
    monkeypatch: pytest.MonkeyPatch, head: dict[str, str]
) -> None:
    """A redaction keeps the content hash: a redacted head is not a copy to build the
    writer's document onto, or the redacted text would be searchable again."""
    doc = {**_claim(5, "a" * 64).row}

    async def heads_owing(keys, *, durable=False):  # type: ignore[no-untyped-def]
        return {pg_memory.identity_key(doc): ({**_head(9), **head}, 0)}

    entry = _flush_entry(doc)
    monkeypatch.setattr(pg_memory, "heads_owing", heads_owing)
    sent = asyncio.run(pg_batch._served_documents([entry]))  # type: ignore[list-item]
    assert sent[id(entry)] == {}
    assert entry.stale == [("o", "n", 1)]


def _flush_entry(doc: dict[str, Any]) -> Any:
    class _Committed:
        seqs = [("o", "n", 1)]
        rows = [doc]

    class _Entry:
        documents_sent = False
        documents = [doc]
        committed = _Committed()
        stale: list[Any] = []

    return _Entry()


def test_the_flush_builds_onto_a_copy_it_read_durably(monkeypatch: pytest.MonkeyPatch) -> None:
    doc = {**_claim(5, "a" * 64).row}
    reads: list[bool] = []

    async def heads_owing(keys, *, durable=False):  # type: ignore[no-untyped-def]
        reads.append(durable)
        return {pg_memory.identity_key(doc): (_head(9), 0)}

    monkeypatch.setattr(pg_memory, "heads_owing", heads_owing)
    monkeypatch.setattr(pg_batch, "_onto", lambda d, head: dict(head))  # the head's row
    entry = _flush_entry(doc)
    sent = asyncio.run(pg_batch._served_documents([entry]))
    assert reads == [False, True]
    assert [int(d["version"]) for d in sent[id(entry)].values()] == [9]


def test_a_flush_whose_durable_read_fails_is_unanswered(monkeypatch: pytest.MonkeyPatch) -> None:
    """The standby away: the whole group is left to the delivery worker, with no resends
    one by one."""

    assert pg_batch._unanswered(pg.PostgresUnavailableError("x", outcome_unknown=True))
    doc = {**_claim(5, "a" * 64).row}

    async def heads_owing(keys, *, durable=False):  # type: ignore[no-untyped-def]
        if durable:
            raise pg.PostgresUnavailableError("the commit's answer was lost", outcome_unknown=True)
        return {pg_memory.identity_key(doc): (_head(9), 0)}

    monkeypatch.setattr(pg_memory, "heads_owing", heads_owing)
    with pytest.raises(pg.PostgresUnavailableError):
        asyncio.run(pg_batch._served_documents([_flush_entry(doc)]))


def test_the_usual_flush_reads_no_head_durably(monkeypatch: pytest.MonkeyPatch) -> None:
    """The writer's own revision is the head: its document is sent from the plain read,
    with no standby round trip."""
    doc = {**_claim(5, "a" * 64).row}
    reads: list[bool] = []

    async def heads_owing(keys, *, durable=False):  # type: ignore[no-untyped-def]
        reads.append(durable)
        return {pg_memory.identity_key(doc): (dict(doc), pg_memory.SEARCH_DOC)}

    monkeypatch.setattr(pg_memory, "heads_owing", heads_owing)
    entry = _flush_entry(doc)
    sent = asyncio.run(pg_batch._served_documents([entry]))
    assert reads == [False]
    assert list(sent[id(entry)].values()) == [doc]


def test_a_retirement_stops_at_a_postgres_outage(monkeypatch: pytest.MonkeyPatch) -> None:
    """One namespace's durable read waits out the outage; the next namespaces stay owed
    rather than each waiting it out again."""
    from server.memory.store import pg_publish

    reads: list[str] = []

    async def live_decision_writers(org, namespace, keys, *, durable=False):  # type: ignore[no-untyped-def]
        reads.append(namespace)
        raise pg.PostgresUnavailableError("the commit's answer was lost", outcome_unknown=True)

    monkeypatch.setattr(pg_memory, "live_decision_writers", live_decision_writers)
    owing = [pg_publish.OwedRecord({"memory_key": "k"}, ("o", ns, 1), 1) for ns in ("a", "b", "c")]
    error = asyncio.run(pg_publish.retire_decision_records(owing, deadline=_a_lease(), ch=None))  # type: ignore[arg-type]
    assert isinstance(error, pg.PostgresUnavailableError)
    assert reads == ["a"]


@pytest.mark.parametrize("durable_version, projected", [(3, [3]), (2, [])])
def test_a_job_is_projected_again_only_from_a_durable_read(
    monkeypatch: pytest.MonkeyPatch, durable_version: int, projected: list[int]
) -> None:
    """A job version ClickHouse lacks is read again durably first: one only the primary
    holds (a save whose commit wait was cut off) is not sent, or a failover that lost it
    would bring it back through `adopt`."""
    from datetime import UTC, datetime

    from server.knowledge.app import ingest_jobs, ingest_run
    from server.knowledge.store import pg_jobs

    now = datetime.now(UTC).replace(tzinfo=None)
    job = {"org": "o", "namespace": "n", "ingestion_id": "i"}

    def row(version: int) -> dict[str, Any]:
        return {**job, "version": version, "state": "done", "updated_at": now}

    sent: list[int] = []

    async def both(*key: Any) -> tuple[dict[str, Any], dict[str, Any]]:
        return row(3), row(2)

    async def get(*key: Any, durable: bool = False) -> dict[str, Any]:
        assert durable
        return row(durable_version)

    async def project(r: dict[str, Any]) -> None:
        sent.append(int(r["version"]))

    monkeypatch.setattr(pg, "enabled", lambda: True)
    monkeypatch.setattr(ingest_jobs, "both", both)
    monkeypatch.setattr(pg_jobs, "get", get)
    monkeypatch.setattr(pg_jobs, "project", project)
    asyncio.run(ingest_run._take(job))
    assert sent == projected
