"""Expiry has a post-action.

The plan for each action, the sweep with the repo stubbed (one batched
insert, locks honoured, dry run writes nothing), and update_by_id's
EXPIRED refusal with revive.
"""

from __future__ import annotations

import json
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from typing import Any

import pytest
from fastapi import HTTPException

from server.core.ch import sequential_reads_active
from server.memory.api.models_crud import MemoryUpdateByIdInput
from server.memory.app import expiry as X
from server.memory.app import handlers as mem_handlers
from server.memory.app import restore as _restore_mod
from server.memory.app import stack as _stack_mod
from server.memory.app import update as update_mod
from server.memory.domain.expire_reasons import ANONYMIZED_SHA
from server.memory.store import MemoryRow, build_memory_version_row, identity_key
from tests.unit.memory_store import one_holder

_NOW = datetime(2026, 9, 12, 12, 0, 0)
# A row the handlers see as expired has to be expired by the wall clock.
_REAL_NOW = datetime.now(UTC).replace(tzinfo=None)


def _row(**overrides: Any) -> MemoryRow:
    base: dict[str, Any] = {
        "memory_id": "22222222-2222-2222-2222-222222222222",
        "org": "test",
        "namespace": "personal",
        "agent": "cursor",
        "user_id": "-",
        "session_id": "-",
        "memory_key": "churn_note",
        "memory_type": "semantic",
        "value": "Customer churned after the outage",
        "confidence": 0.8,
        "version": 100,
        "pinned": False,
        "created_at": _NOW - timedelta(days=30),
        "expires_at": _REAL_NOW - timedelta(minutes=5),
        "entities": ["acme"],
    }
    base.update(overrides)
    return MemoryRow(**base)


def test_effective_action_defaults_to_tombstone() -> None:
    assert X.effective_action(_row()) == "tombstone"
    assert X.effective_action(_row(on_expire="tombstone")) == "tombstone"
    assert X.effective_action(_row(on_expire="demote")) == "demote"
    assert X.effective_action(_row(on_expire="bogus")) == "tombstone"


def test_plans() -> None:
    cfg = X.ExpiryConfig(demote_factor=0.5, demote_floor=0.05)
    t = X.plan(_row(), now=_NOW, cfg=cfg)
    assert t["tombstoned_at"] == _NOW and t["expires_at"] is None
    d = X.plan(_row(on_expire="demote", expire_reason="stale runbook"), now=_NOW, cfg=cfg)
    assert d["expires_at"] is None and d["confidence"] == 0.4 and d["on_expire"] == ""
    assert d["expire_reason"] == "demoted on expiry: stale runbook"
    # the floor holds
    d2 = X.plan(_row(on_expire="demote", confidence=0.05), now=_NOW, cfg=cfg)
    assert d2["confidence"] == 0.05
    a = X.plan(_row(on_expire="anonymize", expire_reason="gdpr"), now=_NOW, cfg=cfg)
    assert a["value"] == '"[EXPIRED]"' and a["entities"] == [] and a["expires_at"] is None
    assert a["redacted_at"] == _NOW and a["redaction_reason"] == "expired:anonymize|gdpr"
    assert a["content_sha256"] and a["on_expire"] == ""


class _CH:
    def __init__(self) -> None:
        self.inserts: list[tuple[str, list[dict[str, Any]]]] = []
        self.executes: list[str] = []
        self.heads: dict[Any, dict[str, Any]] = {}

    async def query_all(self, sql: str, params: Any = None) -> list[dict[str, Any]]:
        assert sequential_reads_active() or "select_sequential_consistency = 1" in sql
        if "FROM loom.memory_refusals" in sql:
            return []
        return [self.heads[tuple(k)] for k in params["keys"] if tuple(k) in self.heads]

    async def insert(self, table: str, rows: list[dict[str, Any]], **_: Any) -> None:
        self.inserts.append((table, rows))
        if table == "loom.memory":
            for row in rows:
                key = identity_key(row)
                if row["version"] >= self.heads.get(key, {}).get("version", 0):
                    self.heads[key] = row

    async def execute(self, sql: str, **_: Any) -> None:
        self.executes.append(sql)


_DEMOTE_REEMITS: list[tuple[str, dict[str, Any]]] = []
reemit_calls: list[int] = []
retired: list[tuple[str, int]] = []
retired_bare: dict[str, bool] = {}


def _stub(monkeypatch: pytest.MonkeyPatch, rows: list[MemoryRow]) -> tuple[_CH, list[str]]:
    ch = _CH()
    ch.heads = {identity_key(r): build_memory_version_row(r) for r in rows}
    tombstoned_keys: list[str] = []
    _DEMOTE_REEMITS.clear()

    async def _reemit(org, ns, agent, uid, sid, key, *, ch=None, **overrides) -> int:
        # The demote mirror is a versioned re-emit, never an UPDATE.
        _DEMOTE_REEMITS.append((key, overrides))
        return 1

    async def _find(**_: Any) -> list[MemoryRow]:
        return rows

    async def _tomb_emb(org, ns, agent, uid, sid, key, *, ts, version, ch=None) -> int:
        tombstoned_keys.append(key)
        return 1

    monkeypatch.setattr("server.memory.store.find_expired_candidates", _find)
    monkeypatch.setattr("server.memory.store.tombstone_embeddings_for_key", _tomb_emb)
    monkeypatch.setattr("server.memory.store.reemit_embedding_rows_for_key", _reemit)
    reemit_calls.clear()

    async def _reemit_many(items, *, ch=None, batch=500) -> int:
        # The pass's mirrors arrive as ONE call; each key keeps
        # its own overrides (tombstone/anonymize vs demote).
        reemit_calls.append(len(items))
        for (_o, _n, _a, _u, _s, key), overrides in items:
            if "tombstoned_at" in overrides:
                tombstoned_keys.append(key)
            else:
                _DEMOTE_REEMITS.append((key, overrides))
        return len(items)

    monkeypatch.setattr("server.memory.store.reemit_embedding_rows_for_keys", _reemit_many)
    retired.clear()
    retired_bare.clear()

    async def _retire_many(items, *, ch=None, bare=False) -> int:
        # Tombstone and anonymize retire memory_embeddings AND entity_vectors.
        for (_o, _n, _a, _u, _s, key), version in items:
            retired_bare[key] = bare
            tombstoned_keys.append(key)
            retired.append((key, version))
        return len(items)

    monkeypatch.setattr("server.memory.store.retire_vectors_for_keys", _retire_many)
    monkeypatch.setattr("server.core.ch.get_client", lambda: ch)
    return ch, tombstoned_keys


@pytest.mark.asyncio
async def test_sweep_writes_one_batched_insert_and_mirrors(monkeypatch: pytest.MonkeyPatch) -> None:
    rows = [
        _row(memory_key="a"),
        _row(memory_key="b", on_expire="demote", confidence=0.9),
        _row(memory_key="c", on_expire="anonymize"),
        _row(memory_key="d", lock_mode="read_only", lock_reason="hold"),  # tombstone refused
        _row(memory_key="e", lock_mode="no_delete", on_expire="demote"),  # value write allowed
    ]
    ch, tomb_keys = _stub(monkeypatch, rows)
    res = await X.run_pass(X.ExpiryConfig())
    assert (res.scanned, res.tombstoned, res.demoted, res.anonymized, res.locked_skipped) == (
        5,
        1,
        2,
        1,
        1,
    )
    assert len(ch.inserts) == 1 and ch.inserts[0][0] == "loom.memory"
    written = {r["memory_key"]: r for r in ch.inserts[0][1]}
    assert set(written) == {"a", "b", "c", "e"}
    assert written["a"]["tombstoned_at"] is not None
    assert written["b"]["expires_at"] is None and written["b"]["confidence"] == 0.45
    assert written["c"]["value"] == '"[EXPIRED]"' and written["c"]["redacted_at"] is not None
    assert written["e"]["lock_mode"] == "no_delete"  # the lock rides the version row
    assert all(r["version"] > 100 for r in written.values())
    assert sorted(tomb_keys) == ["a", "c"]  # tombstone + anonymize drop the embeddings
    assert ch.executes == []  # no UPDATE on the vector table
    assert sorted(_DEMOTE_REEMITS) == [  # demote mirror: expiry cleared, confidence lowered
        ("b", {"expires_at": None, "confidence": 0.45, "version": written["b"]["version"]}),
        ("e", {"expires_at": None, "confidence": 0.4, "version": written["e"]["version"]}),
    ]
    assert res.failures == [] and len(res.sample) == 4
    # One batched retire per action and one batched demote copy for the pass, never one
    # per key; each retire carries its memory row's version.
    assert reemit_calls == [2]
    assert sorted(retired) == sorted((k, written[k]["version"]) for k in ("a", "c"))
    # Only the anonymize retires bare: a tombstone keeps its vector for memory.restore.
    assert retired_bare == {"a": False, "c": True}


@pytest.mark.asyncio
async def test_dry_run_counts_but_writes_nothing(monkeypatch: pytest.MonkeyPatch) -> None:
    ch, tomb_keys = _stub(
        monkeypatch, [_row(memory_key="a"), _row(memory_key="b", on_expire="demote")]
    )
    res = await X.run_pass(X.ExpiryConfig(dry_run=True))
    assert res.dry_run and res.tombstoned == 1 and res.demoted == 1
    assert ch.inserts == [] and ch.executes == [] and tomb_keys == []


@pytest.mark.asyncio
async def test_update_by_id_refuses_an_expired_row_unless_revived(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    class _StubCH:
        def __init__(self) -> None:
            self.inserts: list[Any] = []

        async def insert(self, table: str, rows: list[dict[str, Any]], **_: Any) -> None:
            self.inserts.append((table, rows))

        async def query_all(self, sql: str, *_: Any, **__: Any) -> list[dict[str, Any]]:
            # The revision goes in over the head it read: the key's head is that row.
            return [row.model_dump()] if "PREWHERE (org, namespace" in sql else []

        async def execute(self, *_: Any, **__: Any) -> None:
            return None

    ch = _StubCH()
    monkeypatch.setattr(mem_handlers, "get_client", lambda: ch)
    monkeypatch.setattr(_stack_mod, "get_client", lambda: ch)
    monkeypatch.setattr(_restore_mod, "get_client", lambda: ch)
    monkeypatch.setattr("server.memory.app.write.get_client", mem_handlers.get_client)
    monkeypatch.setattr("server.memory.app.update.get_client", mem_handlers.get_client)
    row = _row(on_expire="demote")

    async def _get_by_id(*_: Any, **__: Any) -> MemoryRow:
        return row

    monkeypatch.setattr("server.memory.store.get_by_id", _get_by_id)

    monkeypatch.setattr("server.memory.store.namespaces_of_id", one_holder)

    async def _enforce(**_: Any) -> None:
        return None

    monkeypatch.setattr("server.memory.app.blacklist_guard.enforce_on_insert", _enforce)

    # The shared write path checks the new value for conflicts
    # and runs same-key supersession; both need ClickHouse, so keep them inert.
    from server.memory.app import conflicts as _cf
    from server.memory.app import key_supersession as _ks
    from server.memory.domain.conflicts import ConflictResult as _CR

    async def _clear(**_: Any) -> _CR:
        return _CR(verdict="clear", peers=[])

    async def _zero(**_: Any) -> int:
        return 0

    monkeypatch.setattr(_cf, "check_on_commit", _clear)
    monkeypatch.setattr(_ks, "supersede_same_key_rows", _zero)
    with pytest.raises(HTTPException) as e:
        await update_mod.handle_memory_update_by_id(
            MemoryUpdateByIdInput(org="test", memory_id=row.memory_id, value="edited")
        )
    assert e.value.status_code == 409
    d = e.value.detail
    assert d["code"] == "EXPIRED" and d["on_expire"] == "demote" and d["memory_key"] == "churn_note"
    assert ch.inserts == []
    out = await update_mod.handle_memory_update_by_id(
        MemoryUpdateByIdInput(org="test", memory_id=row.memory_id, value="edited", revive=True)
    )
    assert out.updated
    written = ch.inserts[0][1][0]
    assert written["expires_at"] is None and written["value"] == '"edited"'


def test_sweep_op_is_admin_and_worker_is_registered() -> None:
    from server.operations.base import Role
    from server.operations.registry import ALL_OPERATIONS
    from server.settings import Settings

    by_name = {o.name: o for o in ALL_OPERATIONS}
    assert by_name["memory.sweep_expired"].required_role == Role.ADMIN
    s = Settings()
    assert s.memory_expiry_sweep_enabled is True and s.memory_expiry_sweep_interval_seconds == 300


@pytest.mark.parametrize(
    "body",
    [
        {"org": "acme"},
        {"org": "acme", "namespace": ""},
        {"org": "acme", "namespace": "-"},
        {"org": "acme", "namespace": "  "},
    ],
)
def test_sweep_op_names_the_namespace_it_sweeps(body: dict[str, str]) -> None:
    """With no namespace the gate checked the caller's role only, and an admin of
    one namespace swept, and sampled, every namespace of the org. The op sweeps
    one named namespace, which the gate checks; the worker sweeps them all."""
    from pydantic import ValidationError

    from server.memory.api.models_crud import MemorySweepExpiredInput

    with pytest.raises(ValidationError):
        MemorySweepExpiredInput(**body)
    assert MemorySweepExpiredInput(org="acme", namespace="ns").namespace == "ns"


@pytest.mark.parametrize("named", ["ns-a", "ns-b"])
def test_the_gate_holds_a_sweep_to_the_namespace_the_admin_token_covers(
    monkeypatch: pytest.MonkeyPatch, named: str
) -> None:
    """Through the transport gate: an admin token of ns-a sweeps ns-a, and naming
    ns-b (where it holds no grant) is refused before the handler runs."""
    import asyncio

    from server.auth import authz
    from server.auth.jwt import AuthInfo
    from server.operations.base import Role
    from server.operations.registry import ALL_OPERATIONS
    from server.transport import gates

    async def no_cap(*a: object, **k: object) -> None:
        return None

    async def standard(org: str, namespace: str) -> bool:
        return False

    async def no_grant(org: str, namespace: str, subject: str) -> None:
        return None

    async def admitted(*a: object, **k: object) -> None:
        return None

    monkeypatch.setattr(authz, "claim_cap", no_cap)
    monkeypatch.setattr(authz, "may_be_restricted", standard)
    monkeypatch.setattr(authz, "grant_role_for", no_grant)
    # What an admitted call leaves (the restricted-access audit, first-write
    # registration) writes to ClickHouse; the gate's decision is what is tested.
    monkeypatch.setattr(gates, "admitted", admitted)
    op = next(o for o in ALL_OPERATIONS if o.name == "memory.sweep_expired")
    token = AuthInfo(
        subject="sa:ops",
        org="acme",
        namespaces=("ns-a",),
        roles=(Role.ADMIN,),
        is_service_account=True,
    )
    target = gates.authz_target(op, org="acme", namespace=named, auth=token)

    async def run() -> None:
        await gates.authorize(op, token, target, transport="http")

    if named == "ns-a":
        asyncio.run(run())
    else:
        with pytest.raises(PermissionError):
            asyncio.run(run())


# --- a namespace's table TTL owns its rows; loom sets no expiry ---


def test_there_is_no_age_based_sweep() -> None:
    """Loom keeps a memory until its writer asked otherwise: the sweep acts on
    an expiry a writer set, never on a row's age."""
    from server.memory import store as memory_repo
    from server.settings import settings as s

    assert not hasattr(memory_repo, "find_retention_candidates")
    assert "memory_retention_sweep_enabled" not in type(s).model_fields
    assert s.memory_sensitive_retention_days == 0 and s.memory_run_complete_retain == "keep"


@pytest.mark.asyncio
@pytest.mark.parametrize("postgres", [False, True])
async def test_expired_candidates_leave_ttl_managed_namespaces_to_their_ttl(
    monkeypatch: pytest.MonkeyPatch, postgres: bool
) -> None:
    """Under the ClickHouse authority a version row written in a namespace with
    `retention_days` is past that namespace's table TTL at birth and the next merge
    drops it: the live row stays, and a pass that read it would rewrite it in a loop.
    Both reads skip them. Under the Postgres authority loom.memory has no retention TTL,
    so every expired row is the sweep's."""
    from server.core import pg
    from server.memory import store as memory_repo

    monkeypatch.setattr(pg, "enabled", lambda: postgres)
    seen: list[str] = []

    class _CH:
        async def query_all(
            self, sql: str, params: dict[str, Any] | None = None, **_: Any
        ) -> list[dict[str, Any]]:
            seen.append(sql)
            return [{"1": 1}] if "SELECT 1" in sql else []

    await memory_repo.find_expired_candidates(batch_size=5, ch=_CH(), refused=())
    assert len(seen) == 2
    ttl_managed = (
        "NOT IN (SELECT org, namespace FROM loom.namespaces FINAL WHERE retention_days > 0)"
    )
    for sql in seen:
        assert (ttl_managed in sql) is not postgres
        assert "lock_mode" in sql


@pytest.mark.asyncio
async def test_expired_candidates_probe_before_the_final_read() -> None:
    """An empty narrow probe ends the expiry read before the
    sixty-column FINAL projection is touched; a hit lets it run."""
    from server.memory import store as memory_repo

    class _ECH:
        def __init__(self, hit: bool) -> None:
            self.hit = hit
            self.sqls: list[str] = []

        async def query_all(
            self, sql: str, params: dict[str, Any] | None = None, **_: Any
        ) -> list[dict[str, Any]]:
            self.sqls.append(sql)
            if "SELECT 1" in sql:
                assert "loom.memory FINAL" not in sql
                assert params is not None and "lim" not in params
                return [{"1": 1}] if self.hit else []
            return []

    quiet = _ECH(hit=False)
    assert await memory_repo.find_expired_candidates(batch_size=5, ch=quiet, refused=()) == []
    assert len(quiet.sqls) == 1 and "SELECT 1" in quiet.sqls[0]

    due = _ECH(hit=True)
    await memory_repo.find_expired_candidates(batch_size=5, ch=due, org_filter="o", refused=())
    assert len(due.sqls) == 2
    assert "FINAL" in due.sqls[1] and "expires_at <= now()" in due.sqls[1]
    assert "org = {org_filter:String}" in due.sqls[0]  # the probe keeps the scope


@pytest.mark.asyncio
async def test_the_batch_statement_reads_the_projection_of_its_own_keys() -> None:
    """The batch statement names its keys before it reads the sixty columns: the keys
    that hold a qualifying physical row (no FINAL), of their heads the ones still due,
    oldest first and at most the batch (FINAL), then the projection of those (FINAL).
    Each level is restricted by the full sort key of the one inside it and repeats the
    probe's whole predicate, the scope and the refused orgs included."""
    from server.memory import store as memory_repo

    seen: list[tuple[str, dict[str, Any]]] = []

    class _CH:
        async def query_all(
            self, sql: str, params: dict[str, Any] | None = None, **_: Any
        ) -> list[dict[str, Any]]:
            seen.append((" ".join(sql.split()), dict(params or {})))
            return [{"1": 1}] if "SELECT 1" in sql else []

    await memory_repo.find_expired_candidates(
        batch_size=7, ch=_CH(), org_filter="o", namespace_filter="n", refused=("held",)
    )
    (probe, _), (batch, params) = seen
    due = probe[probe.index("WHERE ") + len("WHERE ") : probe.index(" LIMIT 1")]
    for term in (
        "expires_at <= now()",
        "AND NOT (lock_mode",
        "org = {org_filter:String}",
        "namespace = {ns_filter:String}",
        "org NOT IN {refused:Array(String)}",
    ):
        assert due.count(term) == 1, term
    key = "org, namespace, agent, user_id, session_id, memory_key"
    holders = f"({key}) IN ( SELECT {key} FROM loom.memory WHERE {due} )"
    heads = (
        f"({key}) IN ( SELECT {key} FROM loom.memory FINAL WHERE {holders} AND {due} "
        "ORDER BY expires_at ASC LIMIT {lim:UInt32} )"
    )
    assert batch.endswith(
        f"FROM loom.memory FINAL WHERE {heads} AND {due} ORDER BY expires_at ASC "
        "LIMIT {lim:UInt32} SETTINGS select_sequential_consistency = 1"
    ), batch
    assert params == {"lim": 7, "org_filter": "o", "ns_filter": "n", "refused": ["held"]}


@pytest.mark.asyncio
@pytest.mark.parametrize(("batch_size", "bound"), [(7, 10_000), (10_000, 10_000), (25_000, 25_000)])
async def test_the_batch_statement_bounds_the_keys_it_hands_the_primary_index(
    batch_size: int, bound: int
) -> None:
    """ClickHouse prepares a subquery's keys for the primary index at a cost that grows
    faster than their number, so the batch statement lets it do that for at most
    `_INDEX_SET_MAX_KEYS` of them: past it the keys that hold a qualifying row filter
    the read of their heads unpruned. The bound never falls below the batch, whose own
    keys must prune the read of its rows. The probe carries no setting."""
    from server.memory import store as memory_repo
    from server.memory.store.sweeps import _INDEX_SET_MAX_KEYS

    assert _INDEX_SET_MAX_KEYS == 10_000
    sent: list[dict[str, Any] | None] = []

    class _CH:
        async def query_all(
            self,
            sql: str,
            params: dict[str, Any] | None = None,
            *,
            settings: dict[str, Any] | None = None,
        ) -> list[dict[str, Any]]:
            sent.append(settings)
            return [{"1": 1}] if "SELECT 1" in sql else []

    await memory_repo.find_expired_candidates(batch_size=batch_size, ch=_CH(), refused=())
    assert sent == [None, {"use_index_for_in_with_subqueries_max_values": bound}]


class _BatchCH:
    """Answers the batched keyed read with one live row per requested key."""

    def __init__(self) -> None:
        self.reads: list[dict[str, Any]] = []
        self.inserts: list[list[dict[str, Any]]] = []

    async def query_all(
        self, sql: str, params: dict[str, Any] | None = None
    ) -> list[dict[str, Any]]:
        assert "IN arrayZip(" in sql and "FINAL" in sql and "tombstoned_at IS NULL" in sql
        self.reads.append(params or {})
        p = params or {}
        return [
            {
                "org": o,
                "namespace": n,
                "agent": a,
                "user_id": u,
                "session_id": s_,
                "memory_key": k,
                "scope": "private",
                "embedding_model": "m",
                "embedding": [0.1],
                "embedding_dim": 1,
                "confidence": 0.9,
                "expires_at": None,
                "tombstoned_at": None,
                "version": 1,
            }
            for o, n, a, u, s_, k in zip(
                p["o"], p["n"], p["a"], p["u"], p["s"], p["k"], strict=True
            )
        ]


@pytest.mark.asyncio
async def test_batched_reemit_reads_and_inserts_once_per_batch(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """1,200 keys = 3 keyed reads and 3 inserts at batch 500,
    each key re-emitted with its own overrides and a fresh version."""
    from server.memory import store as memory_repo
    from server.memory.store import embeddings

    ch = _BatchCH()

    async def _insert(rows, *, ch=None):
        ch_.inserts.append(rows)
        return list(rows)

    ch_ = ch
    monkeypatch.setattr(embeddings, "insert_embedding_rows", _insert)
    items = [
        (
            ("o", "n", "a", "u", "s", f"k{i}"),
            {"tombstoned_at": _NOW} if i % 2 else {"confidence": 0.4},
        )
        for i in range(1200)
    ]
    n = await memory_repo.reemit_embedding_rows_for_keys(items, ch=ch)
    assert n == 1200
    assert len(ch.reads) == 3 and [len(r) for r in ch.inserts] == [500, 500, 200]
    flat = {r["memory_key"]: r for batch in ch.inserts for r in batch}
    assert flat["k1"]["tombstoned_at"] == _NOW and flat["k2"]["confidence"] == 0.4
    assert all(r["version"] > 1 for r in flat.values())


@pytest.mark.asyncio
async def test_rows_whose_lock_refuses_their_expiry_are_left_out_before_the_limit() -> None:
    """The sweep skips a row whose lock refuses its post-action; if the batch
    held 500 of them it would re-read them every pass and never reach anyone
    else's expiries. Both reads exclude them, the lock rules mirrored."""
    from server.memory import store as memory_repo
    from server.memory.app.expiry import _LOCK_CLASS, ACTIONS, DEFAULT_ACTION
    from server.memory.domain import lock as memory_lock

    seen: list[str] = []

    class _CH:
        async def query_all(self, sql: str, params: Any = None, **_: Any) -> list[dict[str, Any]]:
            seen.append(" ".join(sql.split()))
            return [{"1": 1}] if "SELECT 1" in sql else []

    await memory_repo.find_expired_candidates(batch_size=5, ch=_CH(), refused=())
    assert len(seen) == 2, seen
    probe, batch = seen
    assert probe.index("AND NOT (lock_mode") < probe.index("LIMIT")
    # The batch statement takes its LIMIT twice, on the batch's keys and on their rows:
    # each read applies the lock rule before its own.
    *reads, _ = batch.split("LIMIT")
    assert len(reads) == 2
    for read in reads:
        assert "AND NOT (lock_mode" in read
    for sql in seen:
        assert "(lock_until IS NULL OR lock_until > now())" in sql
    # the SQL's refusal table is memory_lock's: read_only refuses every action,
    # no_delete only the tombstone (the default action)
    assert DEFAULT_ACTION == "tombstone" and set(ACTIONS) == {"tombstone", "demote", "anonymize"}
    for action in ACTIONS:
        assert _LOCK_CLASS[action] in memory_lock.REFUSES["read_only"]
        assert (_LOCK_CLASS[action] in memory_lock.REFUSES["no_delete"]) == (action == "tombstone")


@pytest.mark.asyncio
async def test_a_candidate_is_expired_from_the_authoritys_head(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Under the Postgres authority each candidate is expired from the head Postgres
    holds: one renewed or deleted since is left alone and counted as moved, one only
    rewritten is still expired (its newer head past its expiry too), so a key whose
    delivery is parked is not passed over on every run."""
    rows = [_row(memory_key=k, version=100) for k in ("same", "renewed", "deleted", "rewritten")]
    _stub(monkeypatch, rows)
    heads = {
        "same": rows[0],
        "renewed": _row(
            memory_key="renewed", version=101, expires_at=_REAL_NOW + timedelta(days=1)
        ),
        "deleted": None,
        "rewritten": _row(memory_key="rewritten", version=101, value="newer"),
    }

    async def _authority(found: list[MemoryRow]) -> list[MemoryRow | None]:
        return [heads[r.memory_key] for r in found]

    monkeypatch.setattr("server.memory.store.lifecycle.authority_heads", _authority)
    res = await X.run_pass(X.ExpiryConfig(dry_run=True))
    assert (res.scanned, res.moved_skipped, res.tombstoned) == (4, 2, 2)
    assert sorted(s["memory_key"] for s in res.sample) == ["rewritten", "same"]
    events: list[Any] = []
    monkeypatch.setattr(
        "server.observability.events.get_emitter", lambda: SimpleNamespace(emit=events.append)
    )
    X.emit_sweep_event(res, latency_ms=1)
    assert events[0].args["moved_skipped"] == "2"


@pytest.mark.parametrize("action", X.ACTIONS)
@pytest.mark.parametrize(
    "changes,outcome",
    [
        pytest.param({"expires_at": None}, "moved", id="same-version-cleared"),
        pytest.param({"expires_at": _NOW + timedelta(days=1)}, "moved", id="same-version-future"),
        pytest.param({"version": 101, "expires_at": None}, "moved", id="newer-cleared"),
        pytest.param(
            {"version": 101, "expires_at": _NOW + timedelta(days=1)}, "moved", id="newer-future"
        ),
        pytest.param({}, "applied", id="same-version-rewrite"),
        pytest.param({"version": 101}, "applied", id="newer-rewrite"),
        pytest.param({"lock_mode": "read_only"}, "locked", id="read-only"),
        pytest.param({"lock_mode": "no_delete"}, "no-delete", id="no-delete"),
        pytest.param(
            {"lock_mode": "read_only", "lock_until": _NOW - timedelta(seconds=1)},
            "applied",
            id="lapsed-lock",
        ),
        pytest.param({"pinned": True}, "applied", id="pinned"),
    ],
)
async def test_expiry_rechecks_every_authoritative_head_before_planning(
    monkeypatch: pytest.MonkeyPatch, action: str, changes: dict[str, Any], outcome: str
) -> None:
    from unittest.mock import AsyncMock

    from server.core import pg
    from server.memory import store as memory_repo
    from server.memory.store import pg_memory
    from server.memory.store.rows import _hydrate

    source = _row(on_expire=action, expires_at=_NOW - timedelta(minutes=1))
    ch, _ = _stub(monkeypatch, [source])
    refreshed = source.model_copy(
        update={"value": '"authoritative"', "tags": ["refreshed"], **changes}
    )
    stored = pg_memory.decode_row(pg_memory.encode_row(build_memory_version_row(refreshed)))
    authoritative = _hydrate(stored)
    admitted: list[MemoryRow] = []
    announce = AsyncMock()

    async def heads(keys: Any, **_: Any) -> dict[Any, Any]:
        return {identity_key(source): stored}

    async def insert(
        rows: Any,
        reads: list[MemoryRow],
        *,
        ch: Any,
        exact: bool,
        on_commit: Any,
        landed: Any,
        carry_held: bool,
    ) -> None:
        # A write held over an expired head keeps its turn.
        assert exact and carry_held
        check = pg_memory.heads_unchanged({identity_key(r): r for r in reads})
        for row in rows:
            check(identity_key(row), stored)
        admitted.extend(reads)
        await ch.insert("loom.memory", rows)
        on_commit()
        await landed()

    monkeypatch.setattr(pg, "enabled", lambda: True)
    monkeypatch.setattr(pg_memory, "heads_by_keys", heads)
    monkeypatch.setattr(memory_repo, "insert_versions_over_heads", insert)
    monkeypatch.setattr(X, "naive_utc_now", lambda: _NOW)
    monkeypatch.setattr(X.webhooks, "announce", announce)
    res = await X.run_pass()
    moved = outcome == "moved"
    locked = outcome == "locked" or (outcome == "no-delete" and action == "tombstone")
    assert not res.failures and res.scanned == 1
    assert res.moved_skipped == int(moved) and res.locked_skipped == int(locked)
    assert sum((res.tombstoned, res.demoted, res.anonymized)) == int(not (moved or locked))
    if moved or locked:
        assert not res.sample and not admitted and not ch.inserts
        assert not retired and not _DEMOTE_REEMITS
        announce.assert_not_awaited()
    else:
        assert admitted == [authoritative]
        written = ch.inserts[0][1][0]
        assert written == build_memory_version_row(
            authoritative,
            version=written["version"],
            **X.plan(authoritative, now=_NOW, cfg=X.ExpiryConfig()),
        )
        assert ch.heads[identity_key(source)] == written
        announce.assert_awaited_once_with(
            [("memory.tombstoned" if action == "tombstone" else "memory.revised", written)]
        )
        assert len(_DEMOTE_REEMITS if action == "demote" else retired) == 1


async def test_a_failed_scan_records_the_error_class_for_the_registry(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # The sweep covers every org and an org admin reads the registry's kind: a Loom
    # error's message can name another org, so the kind is the class.
    import server.memory.store as memory_repo
    from server.core.errors import NotFoundError
    from server.workers.status import get_registry

    async def _boom(**_kw: Any) -> list[MemoryRow]:
        raise NotFoundError("namespace other-org/secret is not configured")

    monkeypatch.setattr(memory_repo, "find_expired_candidates", _boom)
    await X.run_pass(X.ExpiryConfig())
    got = get_registry().snapshot()["memory_expiry_sweep"]
    assert got["last_error_kind"] == "NotFoundError"


@pytest.mark.asyncio
async def test_a_failed_mirror_is_recorded_per_writer_and_the_repair_applies_it(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # The next pass never selects a key the sweep wrote, so the mirror it missed is
    # recorded as a projection failure and replayed from there.
    from server.memory.app import projection_failures as pf
    from tests.unit.claims_fake import no_erasure

    rows = [
        _row(memory_key="a"),
        _row(memory_key="b", on_expire="demote", confidence=0.9),
        _row(memory_key="c", on_expire="demote", sensitivity="high"),  # keeps no vector
        _row(memory_key="d", user_id="u2"),  # another writer: its own failure
    ]
    ch, _ = _stub(monkeypatch, rows)

    async def _down(items, *, ch=None, bare=False) -> int:
        raise ConnectionError("insert refused")

    monkeypatch.setattr("server.memory.store.retire_vectors_for_keys", _down)
    recorded: list[dict[str, Any]] = []

    async def _record(rows, *, ch=None) -> None:
        recorded.extend(rows)

    monkeypatch.setattr(pf, "insert_projection_failures", _record)
    res = await X.run_pass(X.ExpiryConfig())

    assert res.failures == ["mirror:3 keys: ConnectionError"]
    written = {r["memory_key"]: r["version"] for r in ch.inserts[0][1]}
    # One failure per writer, its keys' items in the payload.
    failure, other = recorded
    assert (failure["projection"], failure["memory_keys"]) == (pf.EXPIRY_MIRROR, ["a", "b"])
    assert (other["memory_keys"], json.loads(other["payload"])["user_id"]) == (["d"], "u2")
    assert json.loads(failure["payload"]) == {
        "items": [
            [["test", "personal", "cursor", "-", "-", "a"], written["a"], "tombstone"],
            [["test", "personal", "cursor", "-", "-", "b"], written["b"], "demote"],
        ],
        "user_id": "-",
    }

    # The repair retires each tombstone at the memory row's version and copies the
    # demoted key's head.
    retired.clear()
    _DEMOTE_REEMITS.clear()
    clients: list[Any] = []

    async def _retire_ok(items, *, ch=None, bare=False) -> int:
        assert bare  # a late copy of the text could land after a redaction's purge
        assert sequential_reads_active()  # sees a copy that landed on another replica
        clients.append(ch)
        for (_o, _n, _a, _u, _s, key), version in items:
            retired.append((key, version))
        return len(items)

    monkeypatch.setattr("server.memory.store.retire_vectors_for_keys", _retire_ok)
    heads = {r["memory_key"]: r for r in ch.inserts[0][1]}

    async def _heads(keys, *, ch=None) -> dict[Any, Any]:
        return {k: SimpleNamespace(**heads[k[5]]) for k in keys}

    monkeypatch.setattr("server.memory.store.memory_rows_by_identity_keys", _heads)
    no_erasure(monkeypatch)
    results = await pf.retry_failures([pf._row_from_ch(r) for r in recorded], ch=ch)

    assert [r.resolved for r in results] == [True, True]
    assert retired == [("a", written["a"]), ("d", written["d"])]
    assert clients == [ch, ch]  # the repair's client, not the default
    # The replayed demote is a metadata copy of the head (read + 1), never pinned.
    assert _DEMOTE_REEMITS == [("b", {"expires_at": None, "confidence": 0.45})]


def _emb(key: str, version: int) -> dict[str, Any]:
    return {
        "org": "o",
        "namespace": "n",
        "agent": "a",
        "user_id": "-",
        "session_id": "-",
        "scope": "agent",
        "embedding_model": "m",
        "memory_key": key,
        "content_excerpt": "the original text",
        "embedding": [0.1],
        "version": version,
        "created_at": _NOW,
    }


def _key(k: str) -> tuple[str, str, str, str, str, str]:
    return ("o", "n", "a", "-", "-", k)


def _real_embeddings(
    monkeypatch: pytest.MonkeyPatch, live: list[dict[str, Any]]
) -> tuple[list[dict[str, Any]], list[Any]]:
    """The embeddings store's own copy and retire code over `live` rows: the rows it
    inserts, and the entity_vectors cutoffs it passes on."""
    from server.memory.store import embeddings

    async def _live(ch, keys, **_: Any) -> list[dict[str, Any]]:
        wanted = set(keys)
        return [r for r in live if embeddings.identity_key(r) in wanted]

    inserted: list[dict[str, Any]] = []

    async def _insert(rows, *, ch=None, delivered=False):
        assert not delivered  # a sweep's retirement keeps its fence
        inserted.extend(rows)
        return list(rows)

    async def _none(*_a: Any, **_k: Any) -> int:
        return 0

    cutoffs: list[Any] = []

    async def _entity_retire(keys, *, ts, ch=None, created_by=None) -> int:
        cutoffs.append(created_by)
        return 0

    monkeypatch.setattr(embeddings, "_live_rows_for_keys", _live)
    monkeypatch.setattr(embeddings, "insert_embedding_rows", _insert)
    monkeypatch.setattr(embeddings, "retire_copies_under_unembedded_heads", _none)
    monkeypatch.setattr(embeddings, "tombstone_entity_vectors_for_keys", _entity_retire)
    monkeypatch.setattr(embeddings, "_default_client", lambda: object())
    return inserted, cutoffs


@pytest.mark.asyncio
async def test_the_sweeps_mirror_leaves_a_later_writes_vectors_alone(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # The sweep's mirror copies or retires only vector rows below its pin, never one a
    # write since the read landed at or above it.
    from server.memory.store import embeddings

    inserted, cutoffs = _real_embeddings(
        monkeypatch,
        [
            _emb("old", 100),
            _emb("new", 300),
            _emb("gone", 100),
            _emb("kept", 300),
            _emb("deleted", 100),
            _emb("pinned", 351),  # below a pin of 352
        ],
    )
    key = _key

    demote = {"expires_at": None, "confidence": 0.4}
    await X.apply_mirror(
        [
            (key("old"), 200, "demote"),
            (key("new"), 200, "demote"),
            (key("gone"), 200, "anonymize"),
            (key("kept"), 200, "anonymize"),
            (key("deleted"), 200, "tombstone"),
            (key("pinned"), 352, "anonymize"),
        ],
        {key("old"): demote, key("new"): demote},
    )

    got = {r["memory_key"]: r for r in inserted}
    assert set(got) == {"old", "gone", "deleted", "pinned"}
    assert got["pinned"]["version"] == 352 and not got["pinned"]["content_excerpt"]
    assert got["old"]["version"] == 200 and got["old"]["confidence"] == 0.4
    assert got["old"]["expires_at"] is None and got["old"]["tombstoned_at"] is None
    assert got["gone"]["version"] == 200 and got["gone"]["tombstoned_at"] is not None
    # An anonymize's tombstone is bare: no text or vector for a redaction to miss. A
    # tombstone keeps its vector, which memory.restore brings back; a copy keeps its text.
    assert not got["gone"]["content_excerpt"] and not got["gone"]["embedding"]
    assert got["deleted"]["embedding"] == [0.1] and got["deleted"]["tombstoned_at"] is not None
    assert got["old"]["content_excerpt"] == "the original text"
    # entity_vectors has no version: a retired key keeps the rows created after the
    # second of the memory row's version, a later write's.
    second = embeddings.version_second(200)
    assert cutoffs == [
        {key("deleted"): second},
        {
            key("gone"): second,
            key("kept"): second,
            key("pinned"): embeddings.version_second(352),
        },
    ]


@pytest.mark.asyncio
async def test_a_malformed_expiry_mirror_failure_is_abandoned(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from server.memory.app import projection_failures as pf
    from tests.unit.claims_fake import no_erasure

    no_erasure(monkeypatch)

    def failure(item: list[Any]) -> Any:
        return pf.ProjectionFailureRow(
            failure_id="f1",
            org="o",
            namespace="n",
            agent="a",
            projection=pf.EXPIRY_MIRROR,
            source_operation="memory.sweep_expired",
            source_resource_id="",
            memory_keys=["k"],
            error_type="ConnectionError",
            error_message="insert refused",
            payload={"items": [item]},
        )

    for item in (
        [["o", "n", "k"], 200, None],  # not an identity key
        [["o", "n", "a", "-", "-", "k"], 200, "erase"],  # not an on_expire action
        ["abcdef", 200, "tombstone"],  # a string, not an identity key
        [["o", "n", "a", "-", "-", "k"], True, "tombstone"],  # not a version
    ):
        result = await pf._retry(failure(item), ch=object())
        assert (result.abandoned, result.reason) == (True, "malformed_payload")


@pytest.mark.asyncio
async def test_a_replay_mirrors_the_heads_as_they_are_now(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # Writes since the sweep moved the heads: a touch set a new expiry, a lock changed
    # neither expiry nor confidence, and one key was deleted. Each demote copies its
    # head's expiry and confidence as a metadata copy (read + 1, no pinned version, so a
    # row a later set or update lands is newer); the deleted key, and the one relabelled
    # 'high' (no vector), have nothing to copy. Anonymize and tombstone retire (below).
    applied: list[Any] = []
    copied: list[Any] = []

    async def _retire(items, *, ch=None, bare=False) -> int:
        assert bare  # every replayed retire is bare
        applied.append(items)
        return 0

    async def _reemit(items, *, ch=None) -> int:
        copied.append(items)
        return 0

    later = _REAL_NOW + timedelta(hours=1)
    touched, locked, deleted, relabelled, shell, rewritten, marker, gone = (
        ("o", "n", "a", "-", "-", k)
        for k in (
            "touched",
            "locked",
            "deleted",
            "relabelled",
            "shell",
            "rewritten",
            "marker",
            "gone",
        )
    )

    def head(version: int, *, sha: str = "c" * 64, **kw: Any) -> SimpleNamespace:
        base = {"expires_at": None, "confidence": 0.4, "sensitivity": "", "redaction_reason": ""}
        return SimpleNamespace(version=version, content_sha256=sha, **(base | kw))

    live = {
        touched: head(300, expires_at=later),
        locked: head(310),
        relabelled: head(320, sensitivity="high"),
        # Still the anonymized shell, its head moved by a supersede at 350.
        shell: head(350, sha=ANONYMIZED_SHA, redaction_reason="expired:anonymize|gdpr"),
        # Rewritten by a memory.set since: its vectors hold the new text.
        rewritten: head(360),
        # A memory.set of the marker text itself is not the sweep's shell.
        marker: head(370, sha=ANONYMIZED_SHA),
    }

    async def _heads(keys, *, ch=None) -> dict[Any, Any]:
        assert sequential_reads_active()
        return {k: live[k] for k in keys if k in live}

    monkeypatch.setattr("server.memory.store.retire_vectors_for_keys", _retire)
    monkeypatch.setattr("server.memory.store.reemit_embedding_rows_for_keys", _reemit)
    monkeypatch.setattr("server.memory.store.memory_rows_by_identity_keys", _heads)
    await X.replay_mirror(
        [(k, 200, "demote") for k in (touched, locked, deleted, relabelled)]
        + [(k, 200, "anonymize") for k in (shell, rewritten, marker)]
        + [(gone, 200, "tombstone")]
    )
    # The shell's vectors are retired through head + 1 (a supersede may have copied the
    # old text above 200, and an entity heal that copy one above the head); the
    # rewritten key's only below the recorded version.
    assert applied == [[(shell, 352), (rewritten, 200), (marker, 200), (gone, 200)]]
    assert copied == [
        [
            (touched, {"expires_at": later, "confidence": 0.4}),
            (locked, {"expires_at": None, "confidence": 0.4}),
        ]
    ]


@pytest.mark.asyncio
async def test_a_mirror_failure_that_cannot_be_recorded_still_reports(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from server.memory.app import projection_failures as pf

    _stub(monkeypatch, [_row(memory_key="a")])

    async def _down(*_a: Any, **_k: Any) -> int:
        raise ConnectionError("insert refused")

    monkeypatch.setattr("server.memory.store.retire_vectors_for_keys", _down)
    monkeypatch.setattr(pf, "insert_projection_failures", _down)
    res = await X.run_pass(X.ExpiryConfig())
    assert (res.tombstoned, res.failures) == (1, ["mirror:1 keys: ConnectionError"])


@pytest.mark.asyncio
async def test_a_replay_retires_bare_and_copies_the_head_unpinned(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # Through the store's own code: a replayed tombstone leaves no text or vector, an
    # anonymized shell's copy at head + 1 is retired, and a demote copies the head at
    # read + 1.
    inserted, _ = _real_embeddings(
        monkeypatch,
        [_emb("deleted", 100), _emb("shell", 351), _emb("demoted", 250)],
    )
    later = _REAL_NOW + timedelta(hours=1)
    heads = {
        _key("shell"): SimpleNamespace(
            version=350,
            content_sha256=ANONYMIZED_SHA,
            redaction_reason="expired:anonymize",
            sensitivity="",
        ),
        _key("demoted"): SimpleNamespace(
            version=300, expires_at=later, confidence=0.4, sensitivity=""
        ),
    }

    async def _heads(keys, *, ch=None) -> dict[Any, Any]:
        return {k: heads[k] for k in keys if k in heads}

    monkeypatch.setattr("server.memory.store.memory_rows_by_identity_keys", _heads)
    await X.replay_mirror(
        [
            (_key("deleted"), 200, "tombstone"),
            (_key("shell"), 200, "anonymize"),
            (_key("demoted"), 200, "demote"),
        ]
    )
    got = {r["memory_key"]: r for r in inserted}
    assert got["deleted"]["version"] == 200 and got["deleted"]["tombstoned_at"] is not None
    assert not got["deleted"]["content_excerpt"] and not got["deleted"]["embedding"]
    assert got["shell"]["version"] == 352 and not got["shell"]["content_excerpt"]
    assert got["demoted"]["version"] == 251 and got["demoted"]["expires_at"] == later
    assert got["demoted"]["content_excerpt"] == "the original text"


@pytest.mark.parametrize("action", X.ACTIONS)
@pytest.mark.parametrize("renewed", [False, True])
@pytest.mark.parametrize("updated_version", [100, 200])
async def test_clickhouse_sweep_cannot_replace_a_concurrent_update(
    monkeypatch: pytest.MonkeyPatch, action: str, renewed: bool, updated_version: int
) -> None:
    from server.memory.store import rows as memory_rows
    from server.settings import settings

    scanned = _row(on_expire=action)
    updated = memory_rows.build_memory_version_row(
        scanned,
        version=updated_version,
        value='"rejected"',
        expires_at=None if renewed else scanned.expires_at,
    )
    ch, _ = _stub(monkeypatch, [scanned])
    ch.heads[identity_key(scanned)] = updated
    monkeypatch.setattr(settings, "storage_authority", "clickhouse")
    monkeypatch.setattr(memory_rows, "next_version", lambda: 300)
    # The update completed on another replica after the scan. Model FINAL's version
    # ordering independently of the sweep, including ties (the last insert wins).
    versions = [updated]
    insert = ch.insert

    async def record(table: str, batch: list[dict[str, Any]], **kwargs: Any) -> None:
        await insert(table, batch, **kwargs)
        if table == "loom.memory":
            versions.extend(batch)

    monkeypatch.setattr(ch, "insert", record)
    res = await X.run_pass()
    head = sorted(versions, key=lambda r: r["version"])[-1]
    assert head == updated
    assert not res.failures
    assert res.moved_skipped == 1
    assert (res.tombstoned, res.demoted, res.anonymized) == (0, 0, 0)
    assert not ch.inserts and not retired and not _DEMOTE_REEMITS


async def test_clickhouse_expiry_dry_run_still_plans_actions(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from server.settings import settings

    ch, _ = _stub(monkeypatch, [_row(on_expire=a, memory_key=a) for a in X.ACTIONS])
    monkeypatch.setattr(settings, "storage_authority", "clickhouse")
    res = await X.run_pass(X.ExpiryConfig(dry_run=True))
    assert (res.tombstoned, res.demoted, res.anonymized) == (1, 1, 1)
    assert not res.failures and not ch.inserts


async def test_clickhouse_expiry_with_no_candidates_writes_nothing(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    ch, _ = _stub(monkeypatch, [])
    res = await X.run_pass()
    assert res.scanned == 0 and not res.failures and not ch.inserts


@pytest.mark.parametrize("action", X.ACTIONS)
async def test_expiry_holds_the_common_fence_between_head_check_and_insert(
    monkeypatch: pytest.MonkeyPatch, action: str
) -> None:
    import asyncio

    from server.core.lease_writes import FenceUnavailableError
    from server.memory.store.inserts import insert_memory_versions
    from server.memory.store.rows import next_version

    source = _row(on_expire=action)
    reader, _ = _stub(monkeypatch, [source])
    writer = _CH()
    writer.heads = reader.heads
    checked, resume = asyncio.Event(), asyncio.Event()
    query = reader.query_all

    async def pause(sql: str, params: Any = None) -> list[dict[str, Any]]:
        heads = await query(sql, params)
        checked.set()
        await resume.wait()
        return heads

    monkeypatch.setattr(reader, "query_all", pause)
    update = build_memory_version_row(source, version=next_version(), value='"rejected"')
    task = asyncio.create_task(X.run_pass())
    try:
        async with asyncio.timeout(5):
            await checked.wait()
            with pytest.raises(FenceUnavailableError):
                await insert_memory_versions([update], ch=writer)
            assert not writer.inserts
            resume.set()
            res = await task
        assert not res.failures and res.moved_skipped == 0
        assert sum((res.tombstoned, res.demoted, res.anonymized)) == 1
        update["version"] = next_version()
        await insert_memory_versions([update], ch=writer)
        assert writer.heads[identity_key(source)] == update
    finally:
        if not task.done():
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)


async def test_clickhouse_expiry_retries_only_the_unmoved_candidates(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    rows = [_row(memory_key=a, on_expire=a) for a in X.ACTIONS]
    ch, _ = _stub(monkeypatch, rows)
    moved = rows[1]
    updated = build_memory_version_row(moved, version=200, value='"rewritten"')
    ch.heads[identity_key(moved)] = updated
    res = await X.run_pass()
    assert not res.failures and res.moved_skipped == 1 and res.scanned == 3
    assert (res.tombstoned, res.demoted, res.anonymized) == (1, 0, 1)
    assert [r["memory_key"] for _, batch in ch.inserts for r in batch] == ["tombstone", "anonymize"]
    assert {r["memory_key"] for r in res.sample} == {"tombstone", "anonymize"}
    assert ch.heads[identity_key(moved)] == updated
    assert not _DEMOTE_REEMITS


async def test_clickhouse_expiry_refuses_a_head_that_moves_during_the_retry(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    rows = [_row(memory_key=a, on_expire=a) for a in X.ACTIONS]
    ch, _ = _stub(monkeypatch, rows)
    updated = [build_memory_version_row(row, version=200, value='"rewritten"') for row in rows[:2]]
    ch.heads[identity_key(rows[0])] = updated[0]
    retry = X._retry_heads

    async def moved_again(reads: list[MemoryRow], *, ch: Any) -> list[MemoryRow | None]:
        heads = await retry(reads, ch=ch)
        ch.heads[identity_key(rows[1])] = updated[1]
        return heads

    monkeypatch.setattr(X, "_retry_heads", moved_again)
    res = await X.run_pass()
    assert not res.failures and res.moved_skipped == 3
    assert (res.tombstoned, res.demoted, res.anonymized) == (0, 0, 0)
    assert not res.sample and not ch.inserts and not retired and not _DEMOTE_REEMITS
    assert [ch.heads[identity_key(row)] for row in rows] == [
        *updated,
        build_memory_version_row(rows[2]),
    ]


@pytest.mark.parametrize("action", X.ACTIONS)
async def test_committed_expiry_keeps_followups_when_holder_cleanup_is_cancelled(
    monkeypatch: pytest.MonkeyPatch, action: str
) -> None:
    import asyncio
    from unittest.mock import AsyncMock

    from server.core import leases

    ch, _ = _stub(monkeypatch, [_row(on_expire=action)])
    releasing, finish = asyncio.Event(), asyncio.Event()
    release = leases.release_shielded
    announce = AsyncMock()
    monkeypatch.setattr(X.webhooks, "announce", announce)

    async def held_release(lease: Any) -> None:
        releasing.set()
        await finish.wait()
        await release(lease)

    monkeypatch.setattr(leases, "release_shielded", held_release)
    task = asyncio.create_task(X.run_pass())
    try:
        async with asyncio.timeout(5):
            await releasing.wait()
            task.cancel()
            finish.set()
            with pytest.raises(asyncio.CancelledError):
                await task
        assert len(ch.inserts) == 1
        announce.assert_awaited_once()
        if action == "demote":
            assert len(_DEMOTE_REEMITS) == 1
        else:
            assert len(retired) == 1
    finally:
        finish.set()
        if not task.done():
            task.cancel()
        await asyncio.gather(task, return_exceptions=True)


@pytest.mark.parametrize("action", X.ACTIONS)
@pytest.mark.parametrize(
    "metadata", [{"lock_mode": "read_only"}, {"pinned": True}, {"tags": ["held"]}]
)
async def test_expiry_leaves_authored_metadata_changed_at_the_same_version(
    monkeypatch: pytest.MonkeyPatch, action: str, metadata: dict[str, Any]
) -> None:
    source = _row(on_expire=action)
    ch, _ = _stub(monkeypatch, [source])
    updated = build_memory_version_row(source, **metadata)
    ch.heads[identity_key(source)] = updated
    res = await X.run_pass()
    assert not res.failures and res.moved_skipped == 1
    assert (res.tombstoned, res.demoted, res.anonymized) == (0, 0, 0)
    assert ch.heads[identity_key(source)] == updated
    assert not ch.inserts and not retired and not _DEMOTE_REEMITS


@pytest.mark.parametrize("action", X.ACTIONS)
@pytest.mark.parametrize("suspended", ["announcement", "mirror"])
async def test_committed_expiry_finishes_followups_after_repeated_cancellation(
    monkeypatch: pytest.MonkeyPatch, action: str, suspended: str
) -> None:
    import asyncio

    from server.core import leases

    source = _row(on_expire=action)
    ch, _ = _stub(monkeypatch, [source])
    releasing, finish_release = asyncio.Event(), asyncio.Event()
    following, finish_followup = asyncio.Event(), asyncio.Event()
    release, mirror = leases.release_shielded, X.apply_mirror
    announced: list[Any] = []

    async def held_release(lease: Any) -> None:
        releasing.set()
        await finish_release.wait()
        await release(lease)

    async def pause(stage: str) -> None:
        if suspended == stage:
            following.set()
            await finish_followup.wait()

    async def announce(events: list[Any]) -> None:
        await pause("announcement")
        announced.extend(events)

    async def apply_mirror(items: Any, demoted: Any, *, ch: Any) -> None:
        await pause("mirror")
        await mirror(items, demoted, ch=ch)

    monkeypatch.setattr(leases, "release_shielded", held_release)
    monkeypatch.setattr(X.webhooks, "announce", announce)
    monkeypatch.setattr(X, "apply_mirror", apply_mirror)
    task = asyncio.create_task(X.run_pass())
    try:
        async with asyncio.timeout(5):
            await releasing.wait()
            task.cancel("original cancellation")
            finish_release.set()
            await following.wait()
            task.cancel("repeated cancellation")
            finish_followup.set()
            with pytest.raises(asyncio.CancelledError) as error:
                await task
        assert len(ch.inserts) == 1
        written = ch.inserts[0][1][0]
        assert ch.heads[identity_key(source)] == written
        assert announced == [
            ("memory.tombstoned" if action == "tombstone" else "memory.revised", written)
        ]
        if action == "demote":
            assert _DEMOTE_REEMITS == [
                (
                    source.memory_key,
                    X._demote_overrides(source, X.ExpiryConfig()) | {"version": written["version"]},
                )
            ]
        else:
            assert retired == [(source.memory_key, written["version"])]
            assert retired_bare[source.memory_key] == (action == "anonymize")
        assert error.value.args == ("original cancellation",)
    finally:
        finish_release.set()
        finish_followup.set()
        if not task.done():
            task.cancel()
        await asyncio.gather(task, return_exceptions=True)


@pytest.mark.parametrize("action", X.ACTIONS)
async def test_cancelled_expiry_admission_leaves_no_followups(
    monkeypatch: pytest.MonkeyPatch, action: str
) -> None:
    import asyncio
    from unittest.mock import AsyncMock

    ch, _ = _stub(monkeypatch, [_row(on_expire=action)])
    checking = asyncio.Event()
    announce = AsyncMock()
    monkeypatch.setattr(X.webhooks, "announce", announce)

    async def held_read(sql: str, params: Any = None) -> list[dict[str, Any]]:
        checking.set()
        await asyncio.Event().wait()
        return []

    monkeypatch.setattr(ch, "query_all", held_read)
    task = asyncio.create_task(X.run_pass())
    try:
        async with asyncio.timeout(5):
            await checking.wait()
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await task
        assert not ch.inserts and not retired and not _DEMOTE_REEMITS
        announce.assert_not_awaited()
    finally:
        if not task.done():
            task.cancel()
        await asyncio.gather(task, return_exceptions=True)
