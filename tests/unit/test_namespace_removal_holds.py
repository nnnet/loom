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
    import inspect

    from server.tracker.api.models import TrackerSourceRemoveOutput
    from server.tracker.app import sources

    src = inspect.getsource(sources.handle_tracker_source_remove)
    assert "except LegalHoldError:" in src and "namespaces_under_legal_hold=held" in src
    out = TrackerSourceRemoveOutput(
        name="s", deactivated=True, namespaces_retired=["a"], namespaces_under_legal_hold=["b"]
    )
    assert out.namespaces_under_legal_hold == ["b"]
    assert TrackerSourceRemoveOutput(name="s", deactivated=True).namespaces_under_legal_hold == []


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
