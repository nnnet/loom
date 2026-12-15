"""The five knowledge.legal_hold.* handlers against an in-memory hold store: the placement
gate, numbering, the limits, the target checks, the table-TTL refusals, the confirm and
hash of a change that lets something run, release, the erasure mark and get's pages."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from datetime import timedelta
from typing import Any

import pytest

from server.core.ch import sequential_reads_active
from server.core.cursors import encode_bound_key
from server.core.errors import (
    BadConfigError,
    HoldsUnreadableError,
    NotFoundError,
    OverloadedError,
    PreconditionFailedError,
    ValidationError,
    error_class,
)
from server.erasure.domain.scopes import HOLD_WAITS_MIGRATION
from server.identity.api.models import NamespaceRegisterInput
from server.knowledge.api.models_legal_holds import (
    HoldTargetInput,
    KnowledgeLegalHoldGetInput,
    KnowledgeLegalHoldListInput,
    KnowledgeLegalHoldPlaceInput,
    KnowledgeLegalHoldReleaseInput,
    KnowledgeLegalHoldUpdateInput,
    WouldRun,
)
from server.knowledge.app import legal_holds
from server.knowledge.domain.legal_holds import (
    LEGAL_HOLDS_MIGRATION,
    Target,
    target_key,
    would_run_sha256,
)
from server.settings import settings
from tests.unit.legal_holds_fake import ADMIN, NS, ORG, PLACED, HoldsWorld
from tests.unit.legal_holds_fake import world as world  # the fixture


def _src(name: str) -> HoldTargetInput:
    return HoldTargetInput(kind="source", value=name)


def _doc(uri: str) -> HoldTargetInput:
    return HoldTargetInput(kind="document", value=uri)


def place(*targets: HoldTargetInput, dry_run: bool = False, ns: str = NS) -> Any:
    body = KnowledgeLegalHoldPlaceInput(
        org=ORG, namespace=ns, reason="Matter 2026-14", targets=list(targets), dry_run=dry_run
    )
    return asyncio.run(legal_holds.handle_knowledge_legal_hold_place(body))


def update(hold_id: str = "H-7", **kw: Any) -> Any:
    body = KnowledgeLegalHoldUpdateInput(org=ORG, namespace=NS, hold_id=hold_id, **kw)
    return asyncio.run(legal_holds.handle_knowledge_legal_hold_update(body))


def release(hold_id: str = "H-7", **kw: Any) -> Any:
    body = KnowledgeLegalHoldReleaseInput(org=ORG, namespace=NS, hold_id=hold_id, **kw)
    return asyncio.run(legal_holds.handle_knowledge_legal_hold_release(body))


@pytest.fixture
def placing(monkeypatch: pytest.MonkeyPatch) -> None:
    """A fleet that is ready."""

    async def ready() -> bool:
        return True

    monkeypatch.setattr(legal_holds, "place_ready", ready)


@pytest.fixture
def corpus(world: HoldsWorld) -> HoldsWorld:
    world.source("a")
    world.source("b")
    for n in range(31):
        world.doc(f"docs://a/{n}", "a", title=f"A {n}")
    world.doc("docs://b/0", "b", title="B 0")
    world.doc("docs://contract.pdf", title="Acme MSA")
    return world


# ---- the placement gate ----


def test_update_adding_targets_is_refused_like_a_placement(corpus: HoldsWorld) -> None:
    corpus.seed(7, ("source", "a"))
    corpus.fleet = False
    with pytest.raises(OverloadedError) as e:
        update(add_targets=[_src("b")])
    assert e.value.extra["reason"] == "holds_not_ready"
    assert corpus.writes == []


def test_list_answers_the_placement(corpus: HoldsWorld) -> None:
    def listed() -> Any:
        return asyncio.run(
            legal_holds.handle_knowledge_legal_hold_list(
                KnowledgeLegalHoldListInput(org=ORG, namespace=NS)
            )
        )

    corpus.fleet = False
    out = listed()
    assert out.placement == "rolling_out" and out.holds == []
    corpus.fleet = True
    assert listed().placement == "open"


def test_removing_a_target_and_release_are_not_refused_by_the_gate(corpus: HoldsWorld) -> None:
    corpus.seed(7, ("source", "a"), ("source", "b"))
    assert update(remove_targets=[_src("b")]).changed
    assert release().released


def test_a_place_dry_run_is_answered_without_lease_gate_or_write(corpus: HoldsWorld) -> None:
    corpus.fleet = False
    out = place(_src("a"), _doc("docs://contract.pdf"), dry_run=True)
    assert out.placed is False and out.hold.hold_id == ""
    assert out.hold.documents == 32
    assert {c.target: c.documents for c in out.hold.coverage} == {
        "source:a": 31,
        "document:docs://contract.pdf": 1,
    }
    assert corpus.leases_taken == [] and corpus.writes == [] and corpus.fleet_reads == []


def test_placement_rolling_out_answers_holds_not_ready(corpus: HoldsWorld) -> None:
    corpus.fleet = False
    with pytest.raises(OverloadedError) as e:
        place(_src("a"))
    assert e.value.extra == {"retry_after_s": 30, "reason": "holds_not_ready"}
    assert e.value.message == legal_holds.PLACE_NOT_READY
    assert error_class(e.value.code, e.value.status_code)[1] is True
    assert corpus.fleet_reads == [HOLD_WAITS_MIGRATION]
    assert corpus.leases_taken == [] and corpus.writes == []
    assert asyncio.run(legal_holds.placement()) == "rolling_out"


def test_placement_open_once_the_fleet_is_ready(corpus: HoldsWorld, placing: None) -> None:
    assert asyncio.run(legal_holds.placement()) == "open"


# ---- numbering and limits ----


def test_numbers_grow_per_namespace_and_are_never_reused(corpus: HoldsWorld, placing: None) -> None:
    corpus.source("a", ns="other")
    assert place(_src("a")).hold.hold_id == "H-1"
    assert place(_src("b")).hold.hold_id == "H-2"
    assert place(_src("a"), ns="other").hold.hold_id == "H-1"
    release("H-2")
    assert place(_src("b")).hold.hold_id == "H-3"
    assert corpus.leases_taken[0] == f"legal_holds:{ORG}:{NS}"
    assert (ORG, NS) in corpus.directory_rows


def test_the_201st_active_hold_is_refused(corpus: HoldsWorld, placing: None) -> None:
    for n in range(1, 201):
        corpus.seed(n, ("source", "a"))
    for dry_run in (True, False):
        with pytest.raises(BadConfigError) as e:
            place(_src("b"), dry_run=dry_run)
        assert e.value.extra["reason"] == "hold_limit"


def test_a_request_past_1000_targets_is_refused_before_it_is_read() -> None:
    from pydantic import ValidationError as ModelError

    many = [_doc(f"docs://a/{n % 3}") for n in range(1001)]
    with pytest.raises(ModelError):
        KnowledgeLegalHoldPlaceInput(org=ORG, namespace=NS, reason="Matter", targets=many)
    with pytest.raises(ModelError):
        KnowledgeLegalHoldUpdateInput(org=ORG, namespace=NS, hold_id="H-7", remove_targets=many)


def test_501_targets_are_refused(corpus: HoldsWorld) -> None:
    with pytest.raises(BadConfigError) as e:
        place(*[_doc(f"docs://x/{n}") for n in range(501)], dry_run=True)
    assert e.value.extra["reason"] == "target_limit"


@pytest.mark.parametrize(
    ("target", "reason"),
    [
        (_src("nope"), "unknown_source"),
        (_src("mirror"), "source_not_held"),
        (_src("worker"), "source_not_held"),
        (_doc("docs://missing"), "unknown_document"),
    ],
)
def test_targets_are_checked(corpus: HoldsWorld, target: HoldTargetInput, reason: str) -> None:
    corpus.source("mirror", access="mirrored")
    corpus.source("worker", mode="worker")
    with pytest.raises(BadConfigError) as e:
        place(target, dry_run=True)
    assert e.value.extra["reason"] == reason


def test_a_missing_document_names_up_to_twenty(corpus: HoldsWorld) -> None:
    with pytest.raises(BadConfigError) as e:
        place(*[_doc(f"docs://missing/{n}") for n in range(25)], dry_run=True)
    assert len(e.value.extra["missing"]) == 20


# ---- table TTLs ----


def test_a_namespace_retention_refuses_a_hold(
    corpus: HoldsWorld, monkeypatch: pytest.MonkeyPatch
) -> None:
    from server.storage import retention_overrides

    monkeypatch.setattr(retention_overrides, "namespace_retention_applies", lambda t: True)
    corpus.retention[(ORG, NS)] = 30
    with pytest.raises(BadConfigError) as e:
        place(_src("a"), dry_run=True)
    assert e.value.extra == {"reason": "table_ttl", "ttl": "namespace", "retention_days": 30}


@pytest.mark.parametrize("field", ["retention_documents_days", "retention_chunks_days"])
def test_a_deployment_ttl_refuses_a_hold(
    corpus: HoldsWorld, monkeypatch: pytest.MonkeyPatch, field: str
) -> None:
    monkeypatch.setattr(settings, field, 7)
    with pytest.raises(BadConfigError) as e:
        place(_src("a"), dry_run=True)
    assert e.value.extra == {"reason": "table_ttl", "ttl": "deployment"}


def test_a_retention_set_while_place_waited_is_seen_under_the_directory_row(
    corpus: HoldsWorld, placing: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    from contextlib import asynccontextmanager

    from server.storage import retention_overrides

    monkeypatch.setattr(retention_overrides, "namespace_retention_applies", lambda t: True)

    @asynccontextmanager
    async def register_wins(org: str, ns: str, **_: Any) -> Any:
        corpus.retention[(org, ns)] = 30  # namespace.register committed first
        yield

    monkeypatch.setattr(legal_holds, "account_change", register_wins)
    with pytest.raises(BadConfigError) as e:
        place(_src("a"))
    assert e.value.extra["reason"] == "table_ttl" and corpus.writes == []


def test_an_org_default_never_reaches_documents_or_chunks(monkeypatch: pytest.MonkeyPatch) -> None:
    """org.set_retention has no hold check: its default exists only under Postgres, where
    a retention reaches neither table."""
    from server.core import pg
    from server.storage import retention_overrides

    monkeypatch.setattr(pg, "enabled", lambda: True)
    assert not retention_overrides.namespace_retention_applies("loom.documents")
    assert not retention_overrides.namespace_retention_applies("loom.chunks")


# ---- namespace.register's half of the table-TTL lock ----


@pytest.fixture
def directory(monkeypatch: pytest.MonkeyPatch) -> Any:
    """`namespace.register` over one stored loom.namespaces row of `NS`, by its admin, on a
    deployment where a namespace's retention reaches documents and chunks."""
    from server.identity.app import namespace as h
    from server.storage import retention_overrides
    from tests.unit.test_namespace_register_preserve import _CH, _existing

    monkeypatch.setattr(retention_overrides, "namespace_retention_applies", lambda t: True)
    monkeypatch.setattr(h, "resolve_subject", lambda *_a, **_k: ADMIN)

    async def is_admin(*_a: Any, **_k: Any) -> None:
        return None

    async def no_estimate(*_a: Any, **_k: Any) -> None:
        return None

    @asynccontextmanager
    async def admitted(*_a: Any, **_k: Any) -> AsyncIterator[None]:
        yield

    monkeypatch.setattr(h, "require_admin_of_existing", is_admin)
    monkeypatch.setattr(h, "retention_admitted", admitted)
    monkeypatch.setattr(h, "_applies_by", no_estimate)

    def register(*, stored: int, days: int) -> tuple[Any, list[Any]]:
        ch = _CH(_existing(retention_days=stored, warm_days=0, active=True))
        monkeypatch.setattr(h, "get_client", lambda: ch)
        body = NamespaceRegisterInput(
            org=ORG, namespace=NS, owner_email="ana@acme.com", retention_days=days
        )
        return asyncio.run(h.handle_namespace_register(body)), ch.inserts

    return register


def test_register_turning_retention_on_under_an_active_hold_is_refused(
    corpus: HoldsWorld, directory: Any
) -> None:
    corpus.seed(7, ("source", "a"))
    with pytest.raises(BadConfigError) as e:
        directory(stored=0, days=30)
    assert e.value.extra == {"reason": "table_ttl", "ttl": "namespace", "retention_days": 30}
    with pytest.raises(BadConfigError):
        directory(stored=30, days=60)  # a changed value, too


def test_register_without_an_active_hold_sets_retention(corpus: HoldsWorld, directory: Any) -> None:
    corpus.seed(7, ("source", "a"), state="released")
    out, inserts = directory(stored=0, days=30)
    assert out.registered and inserts[0][1][0]["retention_days"] == 30


@pytest.mark.parametrize(("stored", "days"), [(30, 30), (30, 0)])
def test_register_keeping_or_clearing_retention_reads_no_hold(
    corpus: HoldsWorld, directory: Any, stored: int, days: int
) -> None:
    corpus.seed(7, ("source", "a"))
    corpus.unreadable = True  # a read would refuse
    out, _ = directory(stored=stored, days=days)
    assert out.registered


def test_register_with_unreadable_holds_answers_503(corpus: HoldsWorld, directory: Any) -> None:
    corpus.unreadable = True
    with pytest.raises(HoldsUnreadableError):
        directory(stored=0, days=30)


def test_a_hold_placed_first_refuses_the_register_after_it(
    corpus: HoldsWorld, placing: None, directory: Any
) -> None:
    assert place(_src("a")).placed
    with pytest.raises(BadConfigError) as e:
        directory(stored=0, days=30)
    assert e.value.extra["reason"] == "table_ttl"


# ---- the fleet and the lease ----


def test_update_and_release_wait_for_the_fleet(corpus: HoldsWorld) -> None:
    corpus.seed(7, ("source", "a"), ("source", "b"))
    corpus.fleet = False
    for call in (lambda: update(remove_targets=[_src("b")]), lambda: release()):
        with pytest.raises(OverloadedError) as e:
            call()
        assert e.value.extra == {"retry_after_s": 30}
    assert corpus.writes == []
    assert corpus.fleet_reads == [LEGAL_HOLDS_MIGRATION, LEGAL_HOLDS_MIGRATION]


def test_a_busy_lease_answers_503(corpus: HoldsWorld) -> None:
    corpus.seed(7, ("source", "a"))
    corpus.lease_busy = True
    with pytest.raises(OverloadedError) as e:
        release()
    assert e.value.extra == {"retry_after_s": 2}


def test_dry_runs_take_no_lease_and_read_no_fleet(corpus: HoldsWorld) -> None:
    corpus.seed(7, ("source", "a"), ("source", "b"))
    corpus.lease_busy, corpus.fleet = True, False
    place(_src("a"), dry_run=True)
    update(remove_targets=[_src("b")], dry_run=True)
    release(dry_run=True)
    assert corpus.fleet_reads == [] and corpus.writes == []


# ---- update ----


@pytest.mark.parametrize(
    ("kw", "reason"),
    [
        ({"remove_targets": [_src("a")]}, "empty_hold"),
        ({"remove_targets": [_src("b")]}, "unknown_target"),
    ],
)
def test_update_refusals(corpus: HoldsWorld, kw: dict[str, Any], reason: str) -> None:
    corpus.seed(7, ("source", "a"))
    with pytest.raises(BadConfigError) as e:
        update(**kw)
    assert e.value.extra["reason"] == reason


def test_a_released_hold_is_not_changed(corpus: HoldsWorld) -> None:
    corpus.seed(7, ("source", "a"), state="released")
    with pytest.raises(BadConfigError) as e:
        update(reason="Matter 2026-15")
    assert e.value.extra["reason"] == "hold_released"


def test_an_update_needs_a_change(corpus: HoldsWorld) -> None:
    corpus.seed(7, ("source", "a"))
    with pytest.raises(ValidationError):
        update()


def test_a_new_version_carries_every_column(corpus: HoldsWorld) -> None:
    marked = PLACED + timedelta(days=1)
    corpus.seed(7, ("source", "a"), ("source", "b"), erased_at=marked, version=5)
    update(remove_targets=[_src("b")])
    (row,) = corpus.writes
    assert row["erased_at"] == marked and row["placed_at"] == PLACED
    assert row["targets"] == [("source", "a", "id-a")] and row["version"] > 5


def test_removing_a_source_counts_what_another_hold_still_keeps(corpus: HoldsWorld) -> None:
    corpus.seed(7, ("source", "a"), ("source", "b"))
    corpus.seed(9, ("document", "docs://a/1"), ("document", "docs://a/2"))
    out = update(remove_targets=[_src("a")], dry_run=True)
    assert out.would_run.documents_let_go == 31
    assert [k.model_dump() for k in out.would_run.let_go_kept] == [
        {"hold_id": "H-9", "documents": 2}
    ]
    assert out.would_run.empty() and out.would_run.preview_sha256 == ""
    assert update(remove_targets=[_src("a")]).changed  # no confirm needed


def test_the_audit_subject_says_whether_the_matter_changed(corpus: HoldsWorld) -> None:
    """The answer carries only the new matter: the same matter sent again is no change."""
    corpus.seed(7, ("source", "a"), ("source", "b"))

    async def subject(**kw: Any) -> dict[str, Any]:
        body = KnowledgeLegalHoldUpdateInput(org=ORG, namespace=NS, hold_id="H-7", **kw)
        out = await legal_holds.handle_knowledge_legal_hold_update(body)
        return legal_holds.update_audit_subject(body, out.model_dump())

    for kw, changed in (
        ({"reason": " Matter 2026-14 ", "dry_run": True}, False),
        ({"reason": "Matter 2026-15", "dry_run": True}, True),
        ({"remove_targets": [_src("b")]}, False),
        ({"reason": "Matter 2026-15"}, True),
    ):
        assert asyncio.run(subject(**kw))["reason_changed"] is changed, kw


def test_a_document_target_is_stored_and_covered_by_address(
    corpus: HoldsWorld, placing: None
) -> None:
    out = place(_doc("docs://contract.pdf"))
    assert corpus.writes[0]["targets"] == [("document", "docs://contract.pdf", "")]
    assert [c.target for c in out.hold.coverage] == ["document:docs://contract.pdf"]
    assert out.hold.targets[0].title == "Acme MSA"


# ---- confirm and hash ----

_WAITING = WouldRun(deferred_deletions={"retention": 3}, documents_let_go=31)


@pytest.fixture
def waiting(monkeypatch: pytest.MonkeyPatch) -> list[WouldRun]:
    """`would_run` answering something that waits: PR-06's never does."""
    answers = [_WAITING]

    async def fake(org: str, ns: str, hold: Any, removed: Any) -> tuple[WouldRun, str]:
        wr = answers[-1]
        if wr.empty():
            return wr, ""
        keys = [target_key(t) for t in removed]
        digest = would_run_sha256(
            hold.label,
            keys,
            groups=(),
            counts=wr.deferred_deletions,
            erasures=[],
            still_held=[],
            truncated=False,
        )
        return wr, digest

    monkeypatch.setattr(legal_holds, "would_run", fake)
    return answers


def _hash(label: str, *removed: Target, counts: dict[str, int]) -> str:
    return would_run_sha256(
        label,
        [target_key(t) for t in removed],
        groups=(),
        counts=counts,
        erasures=[],
        still_held=[],
        truncated=False,
    )


def test_a_change_that_lets_something_run_needs_the_id_and_the_hash(
    corpus: HoldsWorld, waiting: list[WouldRun]
) -> None:
    corpus.seed(7, ("source", "a"))
    preview = release(dry_run=True).would_run.preview_sha256
    assert preview == _hash("H-7", Target("source", "a", "id-a"), counts={"retention": 3})
    assert len(preview) == 64
    with pytest.raises(ValidationError) as e:
        release()
    assert e.value.extra["code"] == "CONFIRM_REQUIRED"
    assert e.value.extra["would_run"]["preview_sha256"] == ""
    with pytest.raises(ValidationError):
        release(confirm="h-7")
    assert corpus.leases_taken == [] and corpus.writes == []
    out = release(confirm="h-7", preview_sha256=preview)
    assert out.released and out.would_run.preview_sha256 == ""
    assert len(corpus.writes) == 1


def test_a_preview_that_changed_under_the_lease_is_stale(
    corpus: HoldsWorld, waiting: list[WouldRun], monkeypatch: pytest.MonkeyPatch
) -> None:
    corpus.seed(7, ("source", "a"))
    preview = release(dry_run=True).would_run.preview_sha256
    real_lease = corpus.cluster_lease

    def lease_then_more(name: str, **kw: Any) -> Any:
        waiting.append(WouldRun(deferred_deletions={"retention": 4}, documents_let_go=31))
        return real_lease(name, **kw)

    from server.core import leases

    monkeypatch.setattr(leases, "cluster_lease", lease_then_more)
    with pytest.raises(PreconditionFailedError) as e:
        release(confirm="H-7", preview_sha256=preview)
    assert e.value.extra["reason"] == "preview_stale"
    assert e.value.extra["would_run"]["deferred_deletions"] == {"retention": 4}
    assert e.value.extra["would_run"]["preview_sha256"] == ""
    assert error_class(e.value.code, e.value.status_code) == ("input", False)
    assert corpus.writes == []


def test_the_hash_of_another_removal_is_stale(corpus: HoldsWorld, waiting: list[WouldRun]) -> None:
    corpus.seed(7, ("source", "a"), ("source", "b"))
    preview = update(remove_targets=[_src("a")], dry_run=True).would_run.preview_sha256
    with pytest.raises(PreconditionFailedError) as e:
        update(remove_targets=[_src("b")], confirm="H-7", preview_sha256=preview)
    assert e.value.extra["reason"] == "preview_stale"


def test_an_empty_would_run_ignores_confirm_and_hash(corpus: HoldsWorld) -> None:
    corpus.seed(7, ("source", "a"), ("source", "b"))
    out = update(remove_targets=[_src("b")], preview_sha256="f" * 64)
    assert out.changed and out.would_run.preview_sha256 == ""


# ---- release ----


def test_a_second_release_writes_nothing(corpus: HoldsWorld) -> None:
    corpus.seed(7, ("source", "a"))
    first = release()
    assert first.released and first.would_run.documents_let_go == 31
    assert not release().released
    assert len(corpus.writes) == 1


def test_target_titles(corpus: HoldsWorld) -> None:
    corpus.doc("docs://untitled")
    corpus.seed(
        7, ("source", "a"), ("document", "docs://contract.pdf"), ("document", "docs://untitled")
    )
    corpus.seed(8, ("document", "docs://gone"))
    hold = release(dry_run=True).hold
    assert [t.title for t in hold.targets] == ["", "Acme MSA", ""]
    assert release("H-8", dry_run=True).hold.targets[0].title is None


def test_a_marked_hold_is_released_scrubbed(corpus: HoldsWorld) -> None:
    corpus.seed(7, ("source", "a"), erased_at=PLACED + timedelta(days=1))
    release()
    (row,) = corpus.writes
    assert row["state"] == "released" and row["reason"] == "" and row["targets"] == []
    assert row["placed_by"] == row["updated_by"] == row["released_by"] == ""
    assert row["erased_at"] == PLACED + timedelta(days=1)
    assert not release().released and len(corpus.writes) == 1


def test_mark_erased_marks_only_holds_placed_before_the_erasure(corpus: HoldsWorld) -> None:
    corpus.seed(2, ("source", "a"))
    corpus.seed(5, ("source", "b"))
    corpus.rows[-1]["placed_at"] = PLACED + timedelta(days=2)
    n = asyncio.run(legal_holds.mark_erased(ORG, [NS], placed_before=PLACED + timedelta(days=1)))
    assert n == 1 and corpus.head(2)["erased_at"] is not None
    assert corpus.head(5)["erased_at"] is None
    # A resumed step finds it marked.
    again = asyncio.run(
        legal_holds.mark_erased(ORG, [NS], placed_before=PLACED + timedelta(days=1))
    )
    assert again == 0
    release("H-5")
    assert corpus.head(5)["reason"] == "Matter 2026-14" and corpus.head(5)["targets"]


# ---- get ----


def test_get_of_another_namespace_is_not_found(corpus: HoldsWorld) -> None:
    corpus.seed(1, ("source", "a"), ns="other")
    with pytest.raises(NotFoundError):
        asyncio.run(
            legal_holds.handle_knowledge_legal_hold_get(
                KnowledgeLegalHoldGetInput(org=ORG, namespace=NS, hold_id="H-1")
            )
        )


def test_get_pages_a_holds_documents_by_cursor(corpus: HoldsWorld) -> None:
    for n in range(1, 6):
        corpus.doc(f"u{n}", title=f"U{n}")
    corpus.seed(7, *[("document", f"u{n}") for n in range(1, 6)])

    def page(cursor: str | None = None, **kw: Any) -> Any:
        return asyncio.run(
            legal_holds.handle_knowledge_legal_hold_get(
                KnowledgeLegalHoldGetInput(
                    org=ORG,
                    namespace=NS,
                    hold_id="H-7",
                    documents=True,
                    limit=2,
                    cursor=cursor,
                    **kw,
                )
            )
        )

    first = page()
    assert [d.source_uri for d in first.documents] == ["u1", "u2"] and first.next_cursor
    second = page(first.next_cursor)
    assert [d.source_uri for d in second.documents] == ["u3", "u4"]
    last = page(second.next_cursor)
    assert [d.source_uri for d in last.documents] == ["u5"] and last.next_cursor is None
    assert {d.target for d in first.documents} == {"document:u1", "document:u2"}
    corpus.seed(8, ("document", "u1"))
    with pytest.raises(ValidationError):
        asyncio.run(
            legal_holds.handle_knowledge_legal_hold_get(
                KnowledgeLegalHoldGetInput(
                    org=ORG, namespace=NS, hold_id="H-8", documents=True, cursor=first.next_cursor
                )
            )
        )


def test_get_and_list_read_a_stored_holds_coverage_alike(
    corpus: HoldsWorld, monkeypatch: pytest.MonkeyPatch
) -> None:
    corpus.seed(7, ("source", "a"), ("source", "b"), ("document", "docs://contract.pdf"))

    async def by_namespace(*_: Any) -> Any:
        raise AssertionError("a stored hold's coverage reads its targets inside")

    monkeypatch.setattr(legal_holds.store, "source_combos", by_namespace)
    got = asyncio.run(
        legal_holds.handle_knowledge_legal_hold_get(
            KnowledgeLegalHoldGetInput(org=ORG, namespace=NS, hold_id="H-7")
        )
    ).hold
    (listed,) = _list().holds
    assert got.coverage == listed.coverage and got.documents == listed.documents == 33


class _SeenClient:
    """A ClickHouse client that notes, per statement, whether it read past every cache."""

    def __init__(self) -> None:
        self.sequential: list[bool] = []

    async def query_all(self, sql: str, params: Any = None, **_: Any) -> list[Any]:
        self.sequential.append(sequential_reads_active())
        return []

    async def query_one(self, sql: str, params: Any = None, **_: Any) -> None:
        self.sequential.append(sequential_reads_active())


@pytest.mark.legal_holds  # the real store reads, not the autouse stubs
def test_a_read_of_stored_holds_targets_reads_past_every_cache() -> None:
    """get, a release's preview and list read a hold's row sequentially: the statements
    that read its targets inside do too, so a lagging replica never answers what an older
    version covered beside the current row."""
    from server.knowledge.store import legal_holds as real_store

    client: Any = _SeenClient()  # a store client in duck type
    holds = [(NS, 7)]

    async def reads() -> None:
        await real_store.page_source_combos(ORG, holds, ch=client)
        await real_store.page_document_presence(ORG, holds, ch=client)
        await real_store.documents_page(ORG, NS, 7, after="", limit=1, ch=client)
        await real_store.let_go(ORG, NS, 7, ["k"], ch=client)
        await real_store.on_hold_by_source(ORG, [NS], ch=client)
        await real_store.would_run_counts(ORG, NS, 7, ["k"], ch=client)
        await real_store.would_run_addresses(ORG, NS, 7, ["k"], [("a", "x")], limit=1, ch=client)
        await real_store.still_held_addresses(ORG, NS, 7, ["k"], limit=1, ch=client)
        await real_store.deferred_counts(ORG, [NS], ch=client)
        await real_store.deferred_on_document_targets(ORG, [NS], ch=client)
        await real_store.deferred_causes(ORG, NS, ["h"], ch=client)
        await real_store.held_count_of_source(ORG, NS, "a", ch=client)

    asyncio.run(reads())
    assert client.sequential == [True] * 13


def test_unreadable_holds_answer_503(corpus: HoldsWorld) -> None:
    corpus.seed(7, ("source", "a"))
    corpus.unreadable = True
    with pytest.raises(HoldsUnreadableError):
        release()


# ---- list ----


def _list(**kw: Any) -> Any:
    body = KnowledgeLegalHoldListInput(org=ORG, namespace=NS, **kw)
    return asyncio.run(legal_holds.handle_knowledge_legal_hold_list(body))


@pytest.fixture
def org_view(monkeypatch: pytest.MonkeyPatch, corpus: HoldsWorld) -> dict[str, Any]:
    """The org-wide view: who calls, and what `every_namespace_scope` hides."""
    from types import SimpleNamespace

    from server.auth import authz, sharing
    from server.auth import context as auth_context

    view: dict[str, Any] = {"org_admin": True, "accessible": True, "params": {}, "tree": {}}

    async def scope(org: str) -> Any:
        params = dict(view["params"])
        where = " AND namespace NOT IN {ns_hidden:Array(String)}" if "ns_hidden" in params else ""
        corpus.hidden = set(params.get("ns_hidden", ()))
        return SimpleNamespace(accessible=view["accessible"], where=where, params=params)

    async def tree(org: str) -> Any:
        return SimpleNamespace(parent=view["tree"])

    monkeypatch.setattr(auth_context, "current_auth", lambda: SimpleNamespace(org=ORG))
    monkeypatch.setattr(authz, "org_wide_admin", lambda auth, org: view["org_admin"])
    monkeypatch.setattr(auth_context, "every_namespace_scope", scope)
    monkeypatch.setattr(sharing, "tree", tree)
    return view


def test_listing_every_namespace_needs_an_org_admin(org_view: dict[str, Any]) -> None:
    from server.core.errors import AuthInsufficientError

    org_view["org_admin"] = False
    with pytest.raises(AuthInsufficientError):
        _list(namespaces=["*"])


def test_star_lists_alone(org_view: dict[str, Any]) -> None:
    with pytest.raises(ValidationError):
        _list(namespaces=["*", NS])


def test_an_org_admin_lists_every_namespace_it_may_read(
    org_view: dict[str, Any], corpus: HoldsWorld
) -> None:
    corpus.seed(1, ("source", "a"), ns="eng")
    corpus.seed(2, ("source", "a"))
    corpus.seed(1, ("source", "a"), ns="r")
    org_view["params"] = {"ns_hidden": ["r"]}
    out = _list(namespaces=["*"])
    assert [(h.namespace, h.hold_id) for h in out.holds] == [("eng", "H-1"), (NS, "H-2")]
    assert out.partial is True
    (namespaces, visible), *_ = corpus.pages
    assert namespaces is None and "ns_hidden" in visible[0] and visible[1]["ns_hidden"] == ["r"]


def test_partial_is_set_by_what_is_hidden_never_by_where_holds_are(
    org_view: dict[str, Any], corpus: HoldsWorld
) -> None:
    assert _list(namespaces=["*"]).partial is False
    org_view["params"] = {"col_readable": ["col-a"]}
    org_view["tree"] = {"col-a": "", "col-x": ""}
    assert _list(namespaces=["*"]).partial is True
    assert _list().partial is False


def test_an_unclassified_org_refuses_before_any_read(
    org_view: dict[str, Any], corpus: HoldsWorld
) -> None:
    from server.core.errors import AuthInsufficientError

    org_view["accessible"] = False
    with pytest.raises(AuthInsufficientError) as e:
        _list(namespaces=["*"])
    assert e.value.extra["reason"] == "classification_unavailable"
    assert corpus.pages == []


def test_an_org_wide_read_never_runs_unfiltered() -> None:
    from server.knowledge.store import legal_holds as real_store

    with pytest.raises(ValueError):
        asyncio.run(real_store.rows_page(ORG, None, include_released=False, after=None, limit=1))


def test_the_org_wide_filter_applies_before_the_limit() -> None:
    from server.knowledge.store import legal_holds as real_store

    sent: list[tuple[str, dict[str, Any]]] = []

    class Client:
        async def query_all(self, sql: str, params: dict[str, Any], **_: Any) -> list[Any]:
            sent.append((sql, params))
            return []

    where = " AND namespace NOT IN {ns_hidden:Array(String)}"
    visible = (where, {"ns_hidden": ["r"], "col_readable": ["col-a"]})
    client: Any = Client()  # a store client in duck type
    asyncio.run(
        real_store.rows_page(
            ORG, None, include_released=False, after=None, limit=2, visible=visible, ch=client
        )
    )
    ((sql, params),) = sent
    assert sql.index(where) < sql.index("ORDER BY") < sql.index("LIMIT")
    assert params["ns_hidden"] == ["r"] and params["col_readable"] == ["col-a"]


def test_a_hidden_namespaces_holds_never_shorten_a_page(
    org_view: dict[str, Any], corpus: HoldsWorld
) -> None:
    """300 holds of a restricted namespace sort before the visible ones: the page is
    still full, and it holds and covers none of them."""
    for n in range(1, 301):
        corpus.seed(n, ("source", "a"), ns="a-restricted")
    for n in range(1, 4):
        corpus.seed(n, ("source", "a"))
    org_view["params"] = {"ns_hidden": ["a-restricted"]}
    first = _list(namespaces=["*"], limit=2)
    assert [(h.namespace, h.hold_id) for h in first.holds] == [(NS, "H-3"), (NS, "H-2")]
    rest = _list(namespaces=["*"], limit=2, cursor=first.next_cursor)
    assert [(h.namespace, h.hold_id) for h in rest.holds] == [(NS, "H-1")]
    assert rest.next_cursor is None and rest.partial is True


def test_a_cursor_is_bound_to_the_hidden_set_it_was_issued_under(
    org_view: dict[str, Any], corpus: HoldsWorld
) -> None:
    for ns in ("eng", "ops", "r"):
        corpus.seed(1, ("source", "a"), ns=ns)
    org_view["params"] = {"ns_hidden": ["r"]}
    first = _list(namespaces=["*"], limit=1)
    assert [h.namespace for h in first.holds] == ["eng"] and first.next_cursor
    for hidden in ({"ns_hidden": ["ops", "r"]}, {}):
        org_view["params"] = hidden
        with pytest.raises(ValidationError):
            _list(namespaces=["*"], limit=1, cursor=first.next_cursor)
    org_view["params"] = {"ns_hidden": ["r"]}
    nxt = _list(namespaces=["*"], limit=1, cursor=first.next_cursor)
    assert [h.namespace for h in nxt.holds] == ["ops"]


def test_naming_a_namespace_the_caller_does_not_administer_is_refused(corpus: HoldsWorld) -> None:
    from server.core.errors import AuthInsufficientError

    corpus.admin = False
    with pytest.raises(AuthInsufficientError):
        _list(namespaces=["eng"])


def test_a_cursor_is_bound_to_its_scope(corpus: HoldsWorld) -> None:
    for n in range(1, 4):
        corpus.seed(n, ("source", "a"))
    first = _list(limit=2)
    assert [h.hold_id for h in first.holds] == ["H-3", "H-2"] and first.next_cursor
    for kw in (
        {"namespaces": [NS, "eng"]},
        {"include_released": True},
    ):
        with pytest.raises(ValidationError):
            _list(limit=2, cursor=first.next_cursor, **kw)
    again = _list(limit=2, cursor=first.next_cursor, namespaces=[NS])
    assert [h.hold_id for h in again.holds] == ["H-1"] and again.next_cursor is None


def test_a_named_cursor_is_refused_org_wide_and_in_another_org(
    org_view: dict[str, Any], corpus: HoldsWorld
) -> None:
    for n in range(1, 4):
        corpus.seed(n, ("source", "a"))
    first = _list(limit=2)
    with pytest.raises(ValidationError):
        _list(limit=2, cursor=first.next_cursor, namespaces=["*"])
    elsewhere = KnowledgeLegalHoldListInput(
        org="other", namespace=NS, limit=2, cursor=first.next_cursor
    )
    with pytest.raises(ValidationError):
        asyncio.run(legal_holds.handle_knowledge_legal_hold_list(elsewhere))


@pytest.mark.parametrize("key", [f"{NS}7", f"{NS}\x00H-7", f"{NS}\x00{2**32}"])
def test_a_cursor_whose_key_is_not_a_namespace_and_number_is_refused(
    corpus: HoldsWorld, key: str
) -> None:
    """A key the op signed but never wrote: no separator, or no hold number after it."""
    scope = legal_holds._list_scope(ORG, legal_holds._names_key([NS]), False)
    with pytest.raises(ValidationError):
        _list(cursor=encode_bound_key(scope, key))


def test_a_page_of_holds_over_50_namespaces_takes_seven_statements(corpus: HoldsWorld) -> None:
    """The page, its namespaces' row counts, one combination read, one presence read
    and one source list for every hold's coverage, and two reads of what waits on them,
    however many namespaces."""
    names = [f"n{i:02}" for i in range(50)]
    for ns in names:
        corpus.source("a", ns=ns)
        for d in range(1000):
            corpus.doc(f"docs://{ns}/{d}", "a", ns=ns)
        corpus.seed(1, ("source", "a"), ("document", f"docs://{ns}/0"), ns=ns)
    corpus.statements.clear()
    out = _list(namespaces=names, limit=50)
    assert [h.namespace for h in out.holds] == names and out.next_cursor is None
    assert {h.documents for h in out.holds} == {1000}
    assert corpus.statements == [
        "rows_page",
        "document_rows",
        "page_source_combos",
        "page_document_presence",
        "active_sources_in",
        "deferred_counts",
        "deferred_on_document_targets",
    ]


def test_a_page_reads_coverage_of_its_first_namespaces_only(
    corpus: HoldsWorld, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(legal_holds, "LIST_COVERAGE_ROWS", 40)
    for ns in ("a1", "a2", "a3"):
        for n in range(30):
            corpus.doc(f"docs://{ns}/{n}", "a", ns=ns)
        corpus.seed(1, ("source", "a"), ns=ns)
    out = _list(namespaces=["a1", "a2", "a3"])
    assert [h.namespace for h in out.holds] == ["a1"] and out.next_cursor
    nxt = _list(namespaces=["a1", "a2", "a3"], cursor=out.next_cursor)
    assert [h.namespace for h in nxt.holds] == ["a2"]


def test_a_hold_naming_two_sources_counts_a_document_once(corpus: HoldsWorld) -> None:
    corpus.doc("docs://both", "a", "b")
    corpus.seed(7, ("source", "a"), ("source", "b"))
    (hold,) = _list().holds
    assert hold.documents == 33
    assert {c.target: c.documents for c in hold.coverage} == {"source:a": 32, "source:b": 2}


# ---- what waits on a hold (deferred removal records) ----


def _get(**kw: Any) -> Any:
    body = KnowledgeLegalHoldGetInput(org=ORG, namespace=NS, hold_id="H-7", **kw)
    return asyncio.run(legal_holds.handle_knowledge_legal_hold_get(body))


@pytest.fixture
def deferrals(world: HoldsWorld) -> HoldsWorld:
    """H-7 over five documents, two of whose deletions wait; one of those is also under
    H-9."""
    world.source("a")
    for n in range(1, 6):
        world.doc(f"u{n}", "a", title=f"U{n}")
    world.seed(7, ("source", "a"))
    world.seed(9, ("document", "u2"))
    world.defer("u2", "a", "source_retired")
    world.defer("u4", "a", "retention")
    return world


def test_get_waiting_only_lists_the_documents_whose_deletion_waits(deferrals: HoldsWorld) -> None:
    deferrals.statements.clear()
    out = _get(waiting_only=True)
    assert [(d.source_uri, d.deferred_cause, d.also_held_by) for d in out.documents] == [
        ("u2", "source_retired", ["H-9"]),
        ("u4", "retention", []),
    ]
    page = deferrals.statements[deferrals.statements.index("documents_page") :]
    assert page.count("active_rows") == 1 and page.count("deferred_causes") == 1


def test_get_lists_every_covered_document_with_its_cause(deferrals: HoldsWorld) -> None:
    out = _get(documents=True)
    assert [d.source_uri for d in out.documents] == ["u1", "u2", "u3", "u4", "u5"]
    assert {d.source_uri: d.deferred_cause for d in out.documents}["u1"] is None


def test_a_record_whose_cause_has_no_evaluator_is_listed(deferrals: HoldsWorld) -> None:
    deferrals.defer("u5", "a", "optout")  # no evaluator on this build
    out = _get(waiting_only=True)
    assert "u5" in [d.source_uri for d in out.documents]


def test_get_if_removed_lists_what_removing_the_targets_lets_go(world: HoldsWorld) -> None:
    world.source("a")
    world.doc("u1", "a")
    world.doc("u2", "a")
    world.doc("u3")
    world.seed(7, ("source", "a"), ("document", "u2"), ("document", "u3"))
    out = _get(if_removed=[_src("a")])
    assert [d.source_uri for d in out.documents] == ["u1"]
    with pytest.raises(BadConfigError) as e:
        _get(if_removed=[_src("b")])
    assert e.value.extra["reason"] == "unknown_target"


def test_get_if_removed_on_a_released_hold_is_refused(world: HoldsWorld) -> None:
    world.doc("u1")
    world.seed(7, ("document", "u1"), state="released")
    with pytest.raises(BadConfigError) as e:
        _get(if_removed=[_doc("u1")])
    assert e.value.extra["reason"] == "hold_released"


def test_a_get_cursor_is_bound_to_its_filters(deferrals: HoldsWorld) -> None:
    first = _get(waiting_only=True, limit=1)
    assert first.next_cursor
    with pytest.raises(ValidationError):
        _get(documents=True, limit=1, cursor=first.next_cursor)
    removed = _get(if_removed=[_src("a")], limit=1)
    with pytest.raises(ValidationError):
        _get(documents=True, limit=1, cursor=removed.next_cursor)
    assert _get(waiting_only=True, limit=1, cursor=first.next_cursor).documents[0].source_uri == (
        "u4"
    )


def test_a_cursor_without_filters_keeps_the_scope_it_had() -> None:
    """A page with no filter binds its cursor as before, so one issued by the build before
    this one goes on."""
    scope = legal_holds._get_scope(ORG, NS, 7, False, None)
    assert scope == ("knowledge.legal_hold.get", ORG, NS, "7")


def test_list_and_get_count_the_deletions_waiting_on_each_hold(deferrals: HoldsWorld) -> None:
    deferrals.defer("u9", "", "retention")  # by address only
    deferrals.seed(9, ("document", "u2"), ("document", "u9"))
    holds = {h.hold_id: h.deferred_deletions for h in _list().holds}
    # H-7 by its source; H-9 by its document targets, u2's record counted under both.
    assert holds["H-7"] == {"retention": 1, "source_retired": 1}
    assert holds["H-9"] == {"retention": 1, "source_retired": 1}
    assert _get().hold.deferred_deletions == holds["H-7"]


def test_a_released_hold_counts_nothing_waiting(deferrals: HoldsWorld) -> None:
    deferrals.seed(7, ("source", "a"), state="released", version=2)
    assert _get().hold.deferred_deletions == {}


def test_unread_waiting_counts_leave_the_field_out(
    deferrals: HoldsWorld, monkeypatch: pytest.MonkeyPatch
) -> None:
    async def down(*_: Any, **__: Any) -> Any:
        raise ConnectionError("clickhouse is down")

    monkeypatch.setattr(legal_holds.store, "deferred_counts", down)
    (hold, *_) = _list().holds
    assert hold.deferred_deletions is None
