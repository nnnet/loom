"""A namespace under an active legal hold is never removed: `namespace.delete` (and with it
`collection.delete` and `code.repo.remove`) answers 423 naming the holds, read under the
lock a placement writes under; unread holds answer 503; `tracker.source.remove` keeps and
names a held namespace; `namespace_gc` skips one and counts it, and stops on an org whose
holds it cannot read."""

from __future__ import annotations

import asyncio
from contextlib import asynccontextmanager
from types import SimpleNamespace
from typing import Any

import pytest

from server.core.errors import HoldsUnreadableError, LegalHoldError
from server.identity.app import namespace as namespace_ops
from server.knowledge.app import legal_holds
from server.knowledge.domain.legal_holds import HoldsUnreadable, Target


def _hold(no: int) -> Any:
    return SimpleNamespace(hold_no=no, label=f"H-{no}", targets=(Target("source", "a"),))


def _holds(monkeypatch: pytest.MonkeyPatch, answer: Any) -> None:
    async def active(_org: str, _ns: str) -> list[Any]:
        if isinstance(answer, Exception):
            raise answer
        return answer

    monkeypatch.setattr(legal_holds, "_active_holds", active)


def test_a_held_namespace_refuses_its_removal_naming_the_holds(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _holds(monkeypatch, [_hold(9), _hold(2)])
    with pytest.raises(LegalHoldError) as e:
        asyncio.run(legal_holds.assert_namespace_not_held("acme", "legal", removal="delete"))
    assert e.value.status_code == 423
    assert e.value.extra["hold_ids"] == ["H-2", "H-9"]
    assert e.value.extra["namespace"] == "legal" and e.value.extra["removal"] == "delete"
    assert "can't be deleted" in e.value.message
    with pytest.raises(LegalHoldError) as e:
        asyncio.run(
            legal_holds.assert_namespace_not_held("acme", "legal", removal="code.repo.remove")
        )
    assert "can't be removed" in e.value.message


def test_no_hold_lets_the_removal_through(monkeypatch: pytest.MonkeyPatch) -> None:
    _holds(monkeypatch, [])
    asyncio.run(legal_holds.assert_namespace_not_held("acme", "legal", removal="delete"))


def test_unread_holds_refuse_the_removal(monkeypatch: pytest.MonkeyPatch) -> None:
    _holds(monkeypatch, HoldsUnreadable("ValueError"))
    with pytest.raises(HoldsUnreadableError):
        asyncio.run(legal_holds.assert_namespace_not_held("acme", "legal", removal="delete"))


def test_the_delete_reads_the_holds_under_both_locks_before_any_write(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    order: list[str] = []

    @asynccontextmanager
    async def sources_lease(org: str, ns: str) -> Any:
        order.append("sources_lease")
        yield

    @asynccontextmanager
    async def account_change(org: str, ns: str) -> Any:
        order.append("account_change")
        yield

    async def refuse(org: str, ns: str, *, removal: str) -> None:
        order.append(f"holds:{removal}")
        raise LegalHoldError("held", hold_ids=["H-1"], namespace=ns, removal=removal)

    async def fetch_row(*_a: Any, **_k: Any) -> Any:
        order.append("directory read")
        return None

    monkeypatch.setattr(namespace_ops, "sources_lease", sources_lease)
    monkeypatch.setattr(namespace_ops, "account_change", account_change)
    monkeypatch.setattr(legal_holds, "assert_namespace_not_held", refuse)
    monkeypatch.setattr(namespace_ops.namespaces_repo, "fetch_row", fetch_row)
    monkeypatch.setattr(namespace_ops, "get_client", lambda: None)
    with pytest.raises(LegalHoldError):
        asyncio.run(namespace_ops.delete_namespace("acme", "legal"))
    assert order == ["sources_lease", "account_change", "holds:delete"]


def test_the_tracker_keeps_and_names_a_held_namespace(monkeypatch: pytest.MonkeyPatch) -> None:
    """A source's namespace a hold is active on is refused by its delete before any write
    and named in the answer; the source's other namespace goes."""
    from server.tracker.api.models import TrackerSourceRemoveInput
    from server.tracker.app import registry_sources, sources
    from server.tracker.store.source import qa_intel

    written: list[str] = []

    async def nothing(*_a: Any, **_k: Any) -> Any:
        return None

    async def authority(*_a: Any, **_k: Any) -> Any:
        return SimpleNamespace(namespaces=["trk-held", "trk-free"])

    @asynccontextmanager
    async def lock(*_a: Any) -> Any:
        yield

    async def refuse_held(org: str, ns: str, *, removal: str) -> None:
        if ns == "trk-held":
            raise LegalHoldError("held", hold_ids=["H-1"], namespace=ns, removal=removal)

    async def retire_sources(org: str, ns: str) -> list[str]:
        written.append(ns)  # the delete's first write
        return []

    async def deactivated(*_a: Any, **_k: Any) -> bool:
        return True

    monkeypatch.setattr(sources, "_require_self_service", lambda: None)
    monkeypatch.setattr(sources, "_authority", authority)
    monkeypatch.setattr(sources, "_forget_feed", nothing)
    monkeypatch.setattr(registry_sources, "deactivate_source", deactivated)
    monkeypatch.setattr(registry_sources, "refresh_db_sources", nothing)
    monkeypatch.setattr(qa_intel, "forget", nothing)
    monkeypatch.setattr(namespace_ops, "sources_lease", lock)
    monkeypatch.setattr(namespace_ops, "account_change", lock)
    monkeypatch.setattr(namespace_ops, "get_client", lambda: None)
    monkeypatch.setattr(legal_holds, "assert_namespace_not_held", refuse_held)
    monkeypatch.setattr(namespace_ops.namespaces_repo, "fetch_row", nothing)
    monkeypatch.setattr(namespace_ops, "deactivate_namespace_sources", retire_sources)
    out = asyncio.run(
        sources.handle_tracker_source_remove(
            TrackerSourceRemoveInput(org="acme", name="trk", confirm="trk")
        )
    )
    assert out.namespaces_under_legal_hold == ["trk-held"]
    assert written == ["trk-free"]


def test_a_hold_landing_during_a_repository_removal_keeps_its_namespace(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The removal's own check passed; a hold placed before its namespace delete refuses
    that delete. The repository is retired, the namespace stays, and the answer says so."""
    from server.code.app import repo_admin

    async def refresh(*_a: Any, **_k: Any) -> None:
        return None

    async def held_delete(_input: Any) -> Any:
        raise LegalHoldError("held", hold_ids=["H-1"], namespace="code-a", removal="delete")

    monkeypatch.setattr(repo_admin.reg, "refresh_db_repos", refresh)
    monkeypatch.setattr(namespace_ops, "handle_namespace_delete", held_delete)
    cfg = SimpleNamespace(
        org="acme", namespace="code-a", repo="acme/a", git_branch="main", label="acme/a@main"
    )
    out = asyncio.run(repo_admin._finish_retirement(cfg, True, ["src"], 4))
    assert out.namespace_under_legal_hold is True
    assert (out.registry_deactivated, out.directory_deactivated) == (True, False)
    assert out.sources_deactivated == ["src"] and out.purged_tables == 4


def test_a_held_collection_is_refused_before_its_purge(monkeypatch: pytest.MonkeyPatch) -> None:
    from server.erasure.app import handlers as erasure_handlers
    from server.identity.api.models_collections import CollectionDeleteInput
    from server.identity.app import collections

    purged: list[str] = []

    async def erase(org: str, ns: str, **_k: Any) -> Any:
        purged.append(ns)

    _holds(monkeypatch, [_hold(3)])
    monkeypatch.setattr(erasure_handlers, "erase_namespace", erase)
    with pytest.raises(LegalHoldError) as e:
        asyncio.run(
            collections.handle_collection_delete(
                CollectionDeleteInput(org="acme", namespace="col-matter")
            )
        )
    assert e.value.status_code == 423 and e.value.extra["hold_ids"] == ["H-3"]
    assert purged == []


# ---- namespace_gc ----


def _gc(monkeypatch: pytest.MonkeyPatch, held: Any) -> tuple[Any, list[list[str]]]:
    from server.erasure.app import namespace_purge
    from server.identity.workers import namespace_gc

    erased: list[list[str]] = []

    async def active(org: str, names: Any) -> set[str]:
        if isinstance(held, Exception):
            raise held
        return set(held) & set(names)

    async def erase(org: str, names: list[str], **_k: Any) -> Any:
        erased.append(list(names))
        return SimpleNamespace(erased=len(names), status="completed")

    monkeypatch.setattr(legal_holds, "namespaces_with_active_holds", active)
    monkeypatch.setattr(namespace_purge, "erase_namespaces", erase)
    cands = [
        SimpleNamespace(org="acme", namespace=n, rows=1) for n in ("bench-a", "bench-b", "bench-c")
    ]
    cfg = namespace_gc.GcConfig(batch=10, sagas_per_pass=5, requester="gc", external=False)
    result = namespace_gc.GcResult()
    asyncio.run(namespace_gc._erase(cands, cfg, result))  # type: ignore[arg-type]
    return result, erased


def test_namespace_gc_skips_a_held_namespace_and_counts_it(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    result, erased = _gc(monkeypatch, {"bench-b"})
    assert erased == [["bench-a", "bench-c"]] and result.held == 1


def test_namespace_gc_stops_on_an_org_whose_holds_it_cannot_read(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    result, erased = _gc(monkeypatch, HoldsUnreadable("ValueError"))
    assert erased == [] and result.stopped_on == "holds_unreadable"
