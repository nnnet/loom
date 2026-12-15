"""An erasure beside legal holds, against fakes: the request gate, the filter every
document statement carries in each mode, how a document step runs beside held documents
(`beside_holds`), the record of the documents it skipped (`record_waits`), unread holds
failing a step so the saga runs it again, the document index of a held namespace rebuilt
rather than dropped with its state, the people scrubs keeping a held document's names, a
release leaving the rows that are not its documents', and the hold fields of an erasure:
counted per group, attributed to the hold that keeps them, for the admins of their
namespaces."""

from __future__ import annotations

import asyncio
import uuid
from collections.abc import Iterator
from typing import Any

import pytest

from server.core.errors import HoldsUnreadableError, OverloadedError
from server.erasure.app import hold_waits, saga, saga_steps
from server.erasure.domain.held_scope import DocFilter, HeldScope
from server.erasure.store import hold_waits as wait_store
from server.erasure.store import mutations, steps_held
from server.knowledge.domain.legal_holds import HoldsUnreadable

ERASURE = "00000000-0000-0000-0000-0000000000e1"


class _CH:
    """Counts answer `n`; every statement is recorded."""

    def __init__(self, n: int = 3) -> None:
        self.n = n
        self.counts: list[tuple[str, dict[str, Any]]] = []
        self.executed: list[tuple[str, dict[str, Any]]] = []

    async def query_one(self, sql: str, params: dict[str, Any] | None = None) -> dict[str, int]:
        self.counts.append((sql, params or {}))
        return {"n": self.n}

    async def execute(self, sql: str, params: dict[str, Any] | None = None) -> None:
        self.executed.append((sql, params or {}))

    async def query_all(self, sql: str, params: dict[str, Any] | None = None) -> list[Any]:
        if "system.mutations" in sql:
            return [{"mutation_id": "m", "is_done": 1, "parts_to_do": 0, "latest_fail_reason": ""}]
        return []


def _delete_chunks(ch: _CH) -> int:
    return asyncio.run(
        mutations.count_then_mutate(
            "loom.chunks",
            count_where="org = {org:String} AND namespace = {ns:String}",
            mutation="DELETE",
            mutation_where="org = {org:String} AND namespace = {ns:String}",
            params={"org": "o", "ns": "legal"},
            final=False,
            ch=ch,  # type: ignore[arg-type]
        )
    )


EXCLUDE = DocFilter(mode="exclude", doc_keys=((11, 12),), namespaces=("legal",))
INCLUDE = DocFilter(mode="include", doc_keys=((13,),), docs=(("legal", "doc://free"),))
OUTSIDE = DocFilter(mode="outside", namespaces=("legal",))


@pytest.mark.parametrize(
    ("f", "fragment", "bound"),
    [
        (None, "", {}),
        (
            EXCLUDE,
            " AND cityHash64(namespace, source_uri) NOT IN {f_d0:Array(UInt64)}",
            {"f_d0": [11, 12]},
        ),
        (
            INCLUDE,
            " AND (cityHash64(namespace, source_uri) IN {f_d0:Array(UInt64)})",
            {"f_d0": [13]},
        ),
        (OUTSIDE, " AND namespace NOT IN {f_ns:Array(String)}", {"f_ns": ["legal"]}),
    ],
)
def test_a_document_statement_carries_the_filter_in_its_count_and_its_delete(
    f: DocFilter | None, fragment: str, bound: dict[str, Any]
) -> None:
    ch = _CH()
    with mutations.doc_filter_scope(f):
        _delete_chunks(ch)
    ((count_sql, count_params),) = ch.counts
    ((delete_sql, delete_params),) = ch.executed
    assert fragment in count_sql if fragment else "f_" not in count_sql
    assert fragment in delete_sql
    for k, v in bound.items():
        assert count_params[k] == v and delete_params[k] == v


def test_the_filter_changes_the_mutation_tag() -> None:
    """A resumed step finds its own filtered mutation, never another filter's."""
    plain, held = _CH(), _CH()
    _delete_chunks(plain)
    with mutations.doc_filter_scope(EXCLUDE):
        _delete_chunks(held)
    assert plain.executed[0][0] != held.executed[0][0]


@pytest.mark.parametrize("table", ["loom.document_rules", "loom.decision_sources", "loom.memory"])
def test_include_touches_only_document_rows(table: str) -> None:
    with mutations.doc_filter_scope(INCLUDE):
        assert mutations.doc_filter_sql(table) == (" AND 0", {})
    for f in (EXCLUDE, OUTSIDE):
        with mutations.doc_filter_scope(f):
            assert mutations.doc_filter_sql(table) == ("", {})


def test_a_pending_table_is_left_whole_under_include_only() -> None:
    with mutations.doc_filter_scope(INCLUDE):
        assert mutations.doc_filter_sql("loom.knowledge_uploads") == (" AND 0", {})
    with mutations.doc_filter_scope(EXCLUDE):
        assert mutations.doc_filter_sql("loom.knowledge_uploads") == ("", {})


# ---- beside_holds ----


@pytest.fixture
def scope(monkeypatch: pytest.MonkeyPatch) -> Iterator[dict[str, Any]]:
    """What `held_scope` answers, and the pages of a held namespace's erasable documents."""
    state: dict[str, Any] = {"held": HeldScope(namespaces=()), "pages": [], "fits": True}

    async def held_namespaces(*_a: Any, **_k: Any) -> list[str]:
        if isinstance(state["held"], Exception):
            raise state["held"]
        return list(state["held"].namespaces)

    async def held_scope(*_a: Any, **_k: Any) -> HeldScope:
        if isinstance(state["held"], Exception):
            raise state["held"]
        return state["held"]

    def exclusion(held: HeldScope) -> DocFilter | None:
        return held.exclusion(lambda v: [v]) if state["fits"] else None

    async def pages(*_a: Any, **_k: Any) -> Any:
        for p in state["pages"]:
            yield p

    async def spellings(_org: str, user: str) -> list[str]:
        return [user]

    monkeypatch.setattr(steps_held, "held_namespaces", held_namespaces)
    monkeypatch.setattr(steps_held, "held_scope", held_scope)
    monkeypatch.setattr(steps_held, "exclusion", exclusion)
    monkeypatch.setattr(steps_held, "erasable_pages", pages)
    monkeypatch.setattr(saga_steps, "folded_spellings", spellings)
    yield state


def _run_beside(scope_type: str = "namespace") -> list[DocFilter | None]:
    seen: list[DocFilter | None] = []

    async def step() -> int:
        seen.append(mutations.current_doc_filter())
        return 1

    asyncio.run(saga_steps.beside_holds("o", scope_type, "legal", step, user_id="u"))
    return seen


def test_with_nothing_held_a_step_runs_as_it_always_did(scope: dict[str, Any]) -> None:
    assert _run_beside() == [None]


def test_held_keys_that_fit_run_the_step_once_under_exclude(scope: dict[str, Any]) -> None:
    scope["held"] = HeldScope(namespaces=("legal",), doc_keys=(11,))
    (f,) = _run_beside("user_id")
    assert f is not None and f.mode == "exclude" and f.doc_keys == ((11,),)


def test_held_keys_that_do_not_fit_run_outside_then_a_page_at_a_time(
    scope: dict[str, Any],
) -> None:
    scope["held"] = HeldScope(namespaces=("legal",), doc_keys=(11,))
    scope["fits"] = False
    scope["pages"] = [INCLUDE, DocFilter(mode="include", doc_keys=((14,),))]
    seen = _run_beside()
    assert [f.mode for f in seen if f is not None] == ["outside", "include", "include"]
    assert seen[0] == DocFilter(mode="outside", namespaces=("legal",))


def test_unread_holds_fail_the_step_so_the_saga_runs_it_again(scope: dict[str, Any]) -> None:
    scope["held"] = HoldsUnreadable("ValueError")
    with pytest.raises(HoldsUnreadable):
        _run_beside()

    async def step() -> int:
        return await saga_steps.beside_holds("o", "namespace", "legal", _one)

    row = type("Row", (), {"id": uuid.UUID(ERASURE), "org": "o"})()
    with pytest.raises(saga_steps.ErasureStepError) as e:
        asyncio.run(
            saga._do_step(
                step_name="chunks.supersede",
                step_fn=step,
                completed=set(),
                row=row,  # type: ignore[arg-type]
            )
        )
    assert isinstance(e.value.cause, HoldsUnreadableError)
    assert e.value.step == "chunks.supersede"
    assert isinstance(e.value.cause, saga._TRANSIENT_FAILURES)
    assert saga._gives_back_attempt(e.value)


async def _one() -> int:
    return 1


def test_document_steps_name_both_discussion_turn_steps() -> None:
    assert {"discussion_turns.delete", "discussion_turns.delete_by_user"} <= (
        saga_steps.DOCUMENT_STEPS
    )


# ---- the document index of a held namespace ----


def test_a_held_namespace_keeps_its_index_state_and_rebuilds(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    calls: list[tuple[str, Any]] = []

    async def held_namespaces(_org: str, _t: str, names: Any, **_k: Any) -> list[str]:
        return [n for n in names if n == "legal"]

    async def rebuild(_org: str, names: Any, **_k: Any) -> int:
        calls.append(("rebuild", sorted(names)))
        return 2

    async def drop(_spec: Any, _org: str, names: Any, _sleep: Any) -> int:
        calls.append(("drop", names))
        return 3

    monkeypatch.setattr(steps_held, "held_namespaces", held_namespaces)
    monkeypatch.setattr(saga_steps, "rebuild_document_index", rebuild)
    monkeypatch.setattr(saga_steps, "_drop_index_by_ns", drop)
    n = asyncio.run(saga_steps._step_drop_chunk_vectors_by_ns("o", ["legal", "free"]))
    assert n == 5 and calls == [("rebuild", ["legal"]), ("drop", ["free"])]
    calls.clear()
    assert asyncio.run(saga_steps._step_drop_chunk_vectors_by_ns("o", "free")) == 3
    assert calls == [("drop", "free")]
    calls.clear()
    # A release page (`include`) rebuilds whatever it names, held or not.
    with mutations.doc_filter_scope(INCLUDE):
        asyncio.run(saga_steps._step_drop_chunk_vectors_by_ns("o", "free"))
    assert calls == [("rebuild", ["free"])]


# ---- the record of what an erasure skipped ----


class _WaitStore:
    def __init__(self, stored: dict[str, dict[str, Any]]) -> None:
        self.stored = stored
        self.written: list[dict[str, Any]] = []

    async def stored_rows(self, *_a: Any, **_k: Any) -> dict[str, dict[str, Any]]:
        return self.stored

    async def write(self, rows: list[dict[str, Any]], **_k: Any) -> None:
        self.written.extend(rows)


@pytest.fixture
def waits(monkeypatch: pytest.MonkeyPatch) -> _WaitStore:
    store = _WaitStore({})
    monkeypatch.setattr(wait_store, "stored_rows", store.stored_rows)
    monkeypatch.setattr(wait_store, "write", store.write)
    return store


def _record(**kw: Any) -> None:
    held = kw.pop("held", {"doc://a": (1,), "doc://b": (2, 1)})
    asyncio.run(
        hold_waits.record_waits(
            "o",
            "legal",
            ERASURE,
            "namespace",
            held,
            reference="",
            source_names={"doc://a": "planning"},
            turns={"doc://b": 4},
            **kw,
        )
    )


def test_a_fresh_address_waits_with_its_source_turns_and_holds(waits: _WaitStore) -> None:
    _record()
    by_uri = {r["source_uri"]: r for r in waits.written}
    assert by_uri["doc://a"]["state"] == "waiting"
    assert by_uri["doc://a"]["source_name"] == "planning"
    assert by_uri["doc://b"]["hold_ids"] == [1, 2] and by_uri["doc://b"]["turns"] == 4
    assert by_uri["doc://a"]["finished_at"] is None


def test_a_waiting_row_is_rewritten_above_its_version_keeping_its_creation(
    waits: _WaitStore,
) -> None:
    created = hold_waits._now().replace(year=2026, month=1, day=2)
    far = 2**62
    waits.stored = {
        "doc://a": {"state": "waiting", "version": far, "created_at": created},
    }
    _record(held={"doc://a": (3,)})
    (row,) = waits.written
    assert row["version"] == far + 1 and row["created_at"] == created
    assert row["hold_ids"] == [3]


def test_a_done_row_stays_done_unless_reopened(waits: _WaitStore) -> None:
    far = 2**62
    waits.stored = {"doc://a": {"state": "done", "version": far, "created_at": None}}
    _record()
    assert [r["source_uri"] for r in waits.written] == ["doc://b"]
    waits.written.clear()
    _record(held={"doc://a": (5,)}, reopen_done=True)
    (row,) = waits.written
    assert (row["state"], row["finished_at"], row["hold_ids"]) == ("waiting", None, [5])
    assert row["version"] == far + 1


# ---- the request gate ----


@pytest.fixture
def gate(monkeypatch: pytest.MonkeyPatch) -> dict[str, Any]:
    state: dict[str, Any] = {"held": True, "fleet": True, "fleet_reads": 0}

    async def has_held(*_a: Any, **_k: Any) -> bool:
        if isinstance(state["held"], Exception):
            raise state["held"]
        return bool(state["held"])

    async def fleet_at(_ch: Any, migration: int) -> bool:
        state["fleet_reads"] += 1
        return bool(state["fleet"])

    async def spellings(_org: str, user: str) -> list[str]:
        return [user]

    monkeypatch.setattr(steps_held, "scope_has_held_documents", has_held)
    monkeypatch.setattr(hold_waits.machines, "fleet_at", fleet_at)
    monkeypatch.setattr(saga_steps, "folded_spellings", spellings)
    return state


def test_a_held_scope_waits_for_the_fleet(gate: dict[str, Any]) -> None:
    gate["fleet"] = False
    with pytest.raises(OverloadedError) as e:
        asyncio.run(hold_waits.require_holds_rollout("o", "namespace", "legal"))
    assert e.value.extra["retry_after_s"] == 30
    gate["fleet"] = True
    asyncio.run(hold_waits.require_holds_rollout("o", "user_id", "u"))


def test_a_scope_with_nothing_held_is_not_gated(gate: dict[str, Any]) -> None:
    gate["held"], gate["fleet"] = False, False
    asyncio.run(hold_waits.require_holds_rollout("o", "namespace", "free"))
    asyncio.run(hold_waits.require_holds_rollout("o", "session", "s"))
    assert gate["fleet_reads"] == 0


def test_unread_holds_refuse_the_request(gate: dict[str, Any]) -> None:
    gate["held"] = HoldsUnreadable("ValueError")
    with pytest.raises(HoldsUnreadableError):
        asyncio.run(hold_waits.require_holds_rollout("o", "namespace", "legal"))


# ---- the people of documents, under each filter ----


def test_the_people_scrub_carries_the_filter_so_a_held_document_keeps_the_name() -> None:
    """A held document another writer wrote that names the user as its publisher,
    protector or hidden-passage reviewer is left as it is (`exclude`), and a release
    blanks the name on its documents alone (`include`)."""
    from server.erasure.store import steps_living_documents as living

    for f, fragment in (
        (EXCLUDE, " AND cityHash64(namespace, source_uri) NOT IN {f_d0:Array(UInt64)}"),
        (INCLUDE, " AND (cityHash64(namespace, source_uri) IN {f_d0:Array(UInt64)})"),
    ):
        ch = _CH()
        with mutations.doc_filter_scope(f):
            asyncio.run(living.scrub_document_people("o", ["ana"], ch=ch))  # type: ignore[arg-type]
        ((count_sql, _),) = ch.counts
        ((update_sql, params),) = ch.executed
        assert fragment in count_sql and fragment in update_sql
        assert "UPDATE published_by" in update_sql and params["f_d0"] == list(f.doc_keys[0])


class _PgConn:
    def __init__(self) -> None:
        self.statements: list[tuple[str, tuple[Any, ...]]] = []

    async def execute(self, sql: str, *args: Any) -> None:
        self.statements.append((sql, args))

    async def fetchval(self, sql: str, *args: Any) -> int:
        self.statements.append((sql, args))
        return 0

    async def fetch(self, sql: str, *args: Any) -> list[Any]:
        self.statements.append((sql, args))
        return []


def test_the_postgres_people_scrub_keeps_a_held_documents_head(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import re
    from contextlib import asynccontextmanager

    from server.erasure.store import steps_pg

    conn = _PgConn()

    @asynccontextmanager
    async def dedicated(**_k: Any) -> Any:
        yield conn

    @asynccontextmanager
    async def transaction() -> Any:
        yield

    async def wait_out(_leases: Any) -> None:
        return None

    conn.transaction = transaction  # type: ignore[attr-defined]
    monkeypatch.setattr(steps_pg.pg, "enabled", lambda: True)
    monkeypatch.setattr(steps_pg.pg, "dedicated", dedicated)
    monkeypatch.setattr(steps_pg.pg, "wait_out", wait_out)
    held = DocFilter(mode="exclude", docs=(("legal", "doc://held"),), namespaces=("legal",))
    with mutations.doc_filter_scope(held):
        asyncio.run(steps_pg.scrub_pg_document_people("o", ["ana"], before=None))
    assert len(conn.statements) == 7  # the lock, then a head and an owed update per column
    for sql, args in conn.statements:
        assert "AND NOT (namespace, source_uri) IN (SELECT * FROM unnest(" in sql
        # Every placeholder has its argument, the held addresses last.
        assert max(int(n) for n in re.findall(r"\$(\d+)", sql)) == len(args)
        assert args[-2:] == (["legal"], ["doc://held"])


# ---- a release runner leaves the rows that are not its documents' ----


def test_a_user_release_rewrites_no_setter_and_scrubs_no_other_page(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from server.erasure.store import steps_living_documents as living

    called: list[str] = []

    def recorded(name: str) -> Any:
        async def run(*_a: Any, **_k: Any) -> Any:
            called.append(name)
            return set()

        return run

    for name in ("scrub_rules", "scrub_repository_setters", "scrub_link_targets"):
        monkeypatch.setattr(living, name, recorded(name))
    monkeypatch.setattr(living, "scrub_anchor_cursors", recorded("scrub_anchor_cursors"))

    class _Empty(_CH):
        async def query_all(self, sql: str, params: dict[str, Any] | None = None) -> list[Any]:
            return []

    for f, expected in (
        (INCLUDE, ["scrub_anchor_cursors"]),
        (
            EXCLUDE,
            [
                "scrub_link_targets",
                "scrub_anchor_cursors",
                "scrub_rules",
                "scrub_repository_setters",
            ],
        ),
    ):
        called.clear()
        with mutations.doc_filter_scope(f):
            asyncio.run(living.delete_by_user("o", ["ana"], ch=_Empty(n=0)))  # type: ignore[arg-type]
        assert called == expected, f.mode


def test_a_release_step_is_not_recorded_as_the_sagas(monkeypatch: pytest.MonkeyPatch) -> None:
    from server.erasure.store import pg_ledger, steps_pg

    marked: list[str] = []

    async def mark_step(_conn: Any, _org: str, _saga: str, step: str) -> None:
        marked.append(step)

    monkeypatch.setattr(pg_ledger, "mark_step", mark_step)
    with mutations.saga_scope(ERASURE):
        for step in ("release:pg_knowledge.delete", "pg_knowledge.delete"):
            with mutations.step_scope(step):
                asyncio.run(steps_pg._mark_step(None, "o"))
    assert marked == ["pg_knowledge.delete"]


# ---- the record step counts what it wrote ----


def test_the_record_step_counts_the_rows_it_wrote(
    monkeypatch: pytest.MonkeyPatch, waits: _WaitStore
) -> None:
    from server.knowledge.app import legal_holds
    from server.knowledge.domain.legal_holds import HeldSet

    held = HeldScope(
        namespaces=("legal",),
        docs=(("legal", "doc://a", "planning"), ("legal", "doc://b", "")),
    )

    async def held_namespaces(*_a: Any, **_k: Any) -> list[str]:
        return ["legal"]

    async def held_scope(*_a: Any, **_k: Any) -> HeldScope:
        return held

    async def held_set(*_a: Any, **_k: Any) -> HeldSet:
        return HeldSet(sources={"planning": (1,)}, docs={"doc://b": (2,)})

    async def by_tags(*_a: Any, **_k: Any) -> dict[str, tuple[int, ...]]:
        return {}

    monkeypatch.setattr(steps_held, "held_namespaces", held_namespaces)
    monkeypatch.setattr(steps_held, "held_scope", held_scope)
    monkeypatch.setattr(legal_holds, "held_set", held_set)
    monkeypatch.setattr(legal_holds, "held_documents", by_tags)
    waits.stored = {"doc://a": {"state": "done", "version": 1, "created_at": None}}
    n = asyncio.run(saga_steps.record_held_waits("o", "namespace", "legal", erasure_id=ERASURE))
    assert n == 1 and [r["source_uri"] for r in waits.written] == ["doc://b"]


# ---- the hold fields of erasure.status and erasure.list ----


E2 = "00000000-0000-0000-0000-0000000000e2"


@pytest.fixture
def fields(monkeypatch: pytest.MonkeyPatch) -> dict[str, Any]:
    """The grouped counts, the waiting rows at a document target, the holds of each
    namespace ("lost" unreadable) and the reads made."""
    from server.knowledge.app import legal_holds
    from server.knowledge.domain.legal_holds import HeldSet

    state: dict[str, Any] = {
        "counts": [],
        "targeted": [],
        "sets": {"legal": HeldSet(sources={"planning": (1,)}, docs={"doc://x": (3,)})},
        "asked": [],
    }

    async def hold_counts(_org: str, ids: Any, **_k: Any) -> list[dict[str, Any]]:
        state["asked"].append(("counts", list(ids)))
        return state["counts"]

    async def waiting_rows_at(_org: str, ids: Any, addresses: Any, **_k: Any) -> list[Any]:
        state["asked"].append(("targeted", list(addresses)))
        return [r for r in state["targeted"] if (r["namespace"], r["source_uri"]) in addresses]

    async def held_set(_org: str, ns: str) -> HeldSet:
        if ns not in state["sets"]:
            raise HoldsUnreadable("ValueError")
        return state["sets"][ns]

    monkeypatch.setattr(wait_store, "hold_counts", hold_counts)
    monkeypatch.setattr(wait_store, "waiting_rows_at", waiting_rows_at)
    monkeypatch.setattr(legal_holds, "held_set", held_set)
    return state


def _group(eid: str, ns: str, state: str, name: str, holds: list[int], n: int) -> dict[str, Any]:
    return {
        "erasure_id": eid,
        "namespace": ns,
        "state": state,
        "source_name": name,
        "hold_ids": holds,
        "documents": n,
        "turns": 0,
    }


def test_hold_fields_count_groups_and_attribute_each_by_the_hold_that_keeps_it(
    fields: dict[str, Any],
) -> None:
    fields["counts"] = [
        _group(ERASURE, "legal", "waiting", "planning", [1], 3),
        _group(ERASURE, "legal", "waiting", "", [2], 2),
        _group(ERASURE, "legal", "done", "", [2], 4),
        _group(ERASURE, "lost", "waiting", "", [5, 4], 1),
        _group(E2, "legal", "done", "planning", [1], 1),
    ]
    # One of the two rows recorded under H-2 sits at H-3's document target.
    fields["targeted"] = [
        {
            "erasure_id": ERASURE,
            "namespace": "legal",
            "source_uri": "doc://x",
            "source_name": "",
            "hold_ids": [2],
            "turns": 0,
        }
    ]
    out = asyncio.run(
        hold_waits.hold_fields(
            "o", [(ERASURE, "namespace_list", '["legal", "lost"]'), (E2, "namespace", "legal")]
        )
    )
    assert out[ERASURE].held_skipped == 10
    assert out[ERASURE].waiting_on_holds == [
        {"hold_id": "H-1", "namespace": "legal", "documents": 3, "turns": 0},
        {"hold_id": "H-3", "namespace": "legal", "documents": 1, "turns": 0},
        # Recorded under H-2, which no longer covers it: released, the leg erases it next.
        {"hold_id": None, "namespace": "legal", "documents": 1, "turns": 0},
        # The namespace's holds are unread: the lowest hold it recorded.
        {"hold_id": "H-4", "namespace": "lost", "documents": 1, "turns": 0},
    ]
    assert out[E2].held_skipped == 1 and out[E2].waiting_on_holds is None
    # One grouped read; the rows read one by one are those at a document target only.
    assert fields["asked"] == [
        ("counts", [ERASURE, E2]),
        ("targeted", [("legal", "doc://x")]),
    ]


def test_hold_fields_leave_out_a_namespace_the_caller_does_not_administer(
    fields: dict[str, Any], monkeypatch: pytest.MonkeyPatch
) -> None:
    fields["counts"] = [
        _group(ERASURE, "legal", "waiting", "planning", [1], 2),
        _group(ERASURE, "other", "waiting", "", [7], 5),
    ]

    async def admitted(_org: str, _names: Any) -> set[str]:
        return {"legal"}

    async def partial(_org: str, _t: str, _v: str, admitted: set[str], **_k: Any) -> bool:
        return "other" not in admitted

    monkeypatch.setattr(hold_waits, "admin_namespaces", admitted)
    monkeypatch.setattr(hold_waits, "holds_partial", partial)
    out = asyncio.run(
        hold_waits.hold_fields("o", [(ERASURE, "namespace_list", '["legal", "other"]')])
    )
    assert out[ERASURE].held_skipped == 2 and out[ERASURE].holds_partial is True
    assert out[ERASURE].waiting_on_holds == [
        {"hold_id": "H-1", "namespace": "legal", "documents": 2, "turns": 0}
    ]
    assert "H-7" not in str(out)


# ---- a released document's residue ----


def test_a_released_documents_residue_counts_its_versions_and_its_originals() -> None:
    """A chunk-term row counts against the document of its version (a posting row stores
    no address), a catalog row against every document whose head names the original."""
    from server.erasure.store import census

    keys = steps_held.ReleaseKeys(
        filter=DocFilter(
            mode="include",
            doc_keys=((1, 2),),
            version_ids=((101, 102),),
            blobs=((("legal", "sha-b"),),),
            docs=(("legal", "doc://a"), ("legal", "doc://b")),
        ),
        versions={101: "doc://a", 102: "doc://b"},
        originals={("legal", "sha-b"): ("doc://b",)},
    )

    class _Left:
        def __init__(self) -> None:
            self.reads: list[str] = []

        async def query_all(self, sql: str, params: dict[str, Any] | None = None) -> list[Any]:
            self.reads.append(sql)
            if "FROM loom.chunk_terms" in sql:
                return [{"version_id": 101, "n": 3}, {"version_id": 999, "n": 5}]
            if "FROM loom.document_blobs" in sql:
                return [{"namespace": "legal", "sha": "sha-b", "n": 1}]
            if "FROM loom.chunks WHERE" in sql:
                return [{"source_uri": "doc://b", "n": 2}, {"source_uri": "doc://other", "n": 4}]
            return []

    ch = _Left()
    out = asyncio.run(
        census.document_residue(
            "o",
            "namespace",
            "legal",
            keys,
            skip=("loom.chunk_vectors",),
            ch=ch,  # type: ignore[arg-type]
        )
    )
    assert out == {"doc://a": 3, "doc://b": 3}
    assert not any("loom.chunk_vectors" in sql for sql in ch.reads)
