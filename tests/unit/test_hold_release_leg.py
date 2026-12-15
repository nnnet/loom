"""The release leg (`hold_release`) and its worker (`knowledge_source_governance`): what a
released legal hold let go runs, through the evaluator registered for its cause, and only
over the sync worker's unchanged write; the pass cursor that walks changed namespaces in
rounds and the rest in rotation; when a pass is behind."""

from __future__ import annotations

import asyncio
import contextlib
import hashlib
import logging
import random
import subprocess
import sys
from collections.abc import Iterator, Mapping, Sequence
from dataclasses import dataclass, field, replace
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from typing import Any

import pytest

from server.core.errors import LegalHoldError, OverloadedError
from server.knowledge.app import document_removals, hold_release, legal_holds
from server.knowledge.domain.legal_holds import HeldSet, HoldsUnreadable
from server.knowledge.domain.removals import TRANSITIONS, Removal
from server.knowledge.domain.sources import SYNC_WORKER_ACTOR, source_tag
from server.knowledge.workers import source_governance
from server.workers import pass_context
from server.workers.registry import worker_spec
from server.workers.supervisor import next_interval_seconds

ORG, NS = "acme", "eng"
DEFERRED_AT = datetime(2026, 12, 1, 12, 0, 0, 500_000, tzinfo=UTC)
OLDER = 1_764_590_000_000_000_000  # a version before DEFERRED_AT
IN_THE_MS = (DEFERRED_AT.replace(microsecond=0) - datetime(1970, 1, 1, tzinfo=UTC)) // timedelta(
    milliseconds=1
) * 1_000_000 + 500_000_000  # in the deferral's millisecond


def _hash(uri: str) -> str:
    return hashlib.sha256(uri.encode()).hexdigest()


def record(
    uri: str,
    cause: str = "store_retired",
    *,
    source: str = "drive",
    kind: str = "",
    change_id: str = "",
    rule_id: str = "",
    removal_id: str = "",
) -> Removal:
    restorable = cause in ("source_retired", "store_retired", "copy_expired")
    return Removal(
        removal_id=removal_id or (f"hold:{cause}" if restorable else f"r-{uri}"),
        kind=kind or ("restorable" if restorable else "privacy"),
        cause=cause,
        state="deferred",
        source_name=source,
        item_type="",
        item_time=None,
        hold_ids=(7,),
        pass_id="",
        source_uri=uri,
        address_sha256=_hash(uri),
        change_id=change_id,
        rule_id=rule_id,
        changed_at=DEFERRED_AT,
    )


@dataclass
class Head:
    source_uri: str
    tags: list[str]
    version: int = OLDER
    actor: str = SYNC_WORKER_ACTOR
    superseded_at: datetime | None = None


@dataclass
class Leg:
    records: dict[tuple[str, str], list[Removal]] = field(default_factory=dict)
    holds: dict[tuple[str, str], HeldSet] = field(default_factory=dict)
    unreadable: set[tuple[str, str]] = field(default_factory=set)
    heads: dict[str, Head] = field(default_factory=dict)
    sources: dict[str, SimpleNamespace] = field(default_factory=dict)
    deletes: list[list[str]] = field(default_factory=list)
    refuse: bool = False
    busy: set[str] = field(default_factory=set)  # namespaces whose bulk delete is busy
    broken: dict[str, Exception] = field(default_factory=dict)  # namespace: its head read's error
    audits: list[dict[str, Any]] = field(default_factory=list)
    privacy: list[dict[str, Any]] = field(default_factory=list)
    reads: list[tuple[tuple[str, str], str, int]] = field(default_factory=list)
    source_reads: list[str] = field(default_factory=list)
    versions: dict[tuple[str, str], int] = field(default_factory=dict)
    scrubbed: list[tuple[str, str, int, int]] = field(default_factory=list)
    scrub_deletes: list[tuple[str, str, dict[int, int]]] = field(default_factory=list)
    scrub_fails: set[str] = field(default_factory=set)  # namespaces whose scrub fails

    def add(self, *recs: Removal, org: str = ORG, ns: str = NS) -> None:
        self.records.setdefault((org, ns), []).extend(recs)

    def state(self, uri: str, ns: str = NS) -> str:
        return next(r.state for r in self.records[(ORG, ns)] if r.source_uri == uri)

    def head(self, uri: str, source: str = "drive", **kw: Any) -> None:
        self.heads[uri] = Head(uri, [source_tag(source)], **kw)

    # ---- the fakes ----

    async def held_set(self, org: str, ns: str) -> HeldSet:
        if (org, ns) in self.unreadable:
            raise HoldsUnreadable("down")
        return self.holds.get((org, ns), HeldSet({}, {}))

    async def free_deferred(
        self, org: str, ns: str, *, after: tuple[str, str], upto: str, limit: int, ch: Any = None
    ) -> list[Removal]:
        self.reads.append((after, upto, limit))
        held = self.holds.get((org, ns), HeldSet({}, {}))
        rows = sorted(
            (
                r
                for r in self.records.get((org, ns), [])
                if r.state == "deferred"
                and (r.address_sha256, r.removal_id) > after
                and r.address_sha256 < upto
                and not held.covers(r.source_name or None, r.source_uri)
            ),
            key=lambda r: (r.address_sha256, r.removal_id),
        )
        return rows[:limit]

    async def set_state(
        self,
        org: str,
        ns: str,
        removals: Sequence[Removal],
        state: str,
        *,
        hold_ids: Sequence[int] = (),
        pass_id: str = "",
    ) -> list[Removal]:
        for r in removals:
            assert state in TRANSITIONS[r.state]
        keys = {(r.address_sha256, r.removal_id) for r in removals}
        stored = self.records.get((org, ns), [])
        self.records[(org, ns)] = [
            replace(r, state=state) if (r.address_sha256, r.removal_id) in keys else r
            for r in stored
        ]
        return list(removals)

    async def latest_source(self, org: str, ns: str, name: str) -> Any:
        self.source_reads.append(name)
        return self.sources.get(name)

    async def get_many_by_uris(
        self, org: str, ns: str, uris: list[str], *, include_superseded: bool = False
    ) -> list[Head]:
        if ns in self.broken:
            raise self.broken[ns]
        return [self.heads[u] for u in uris if u in self.heads]

    async def bulk_delete(self, input: Any, *, review_route: str = "") -> None:
        if self.refuse:
            raise LegalHoldError("held", held_count=1)
        if input.namespace in self.busy:
            raise OverloadedError("busy", retry_after_s=2, reason="source_busy")
        self.deletes.append(list(input.source_uris))
        for u in input.source_uris:
            self.heads.pop(u, None)

    async def emit(self, event_type: str, **kw: Any) -> str:
        self.audits.append({"event_type": event_type, **kw})
        return ""

    async def head_facts(self, org: str, ns: str, uris: Sequence[str]) -> dict[str, Any]:
        return {
            u: SimpleNamespace(deleted=h.superseded_at is not None)
            for u in uris
            if (h := self.heads.get(u)) is not None
        }

    async def privacy_remove(self, org: str, ns: str, uris: Sequence[str], **kw: Any) -> Any:
        self.privacy.append({"uris": list(uris), **kw})
        keys = set(uris)
        self.records[(org, ns)] = [
            replace(r, state="removed") if r.source_uri in keys else r
            for r in self.records[(org, ns)]
        ]
        return document_removals.RemoveResult(removed=list(uris))

    async def deferred_namespaces(self) -> dict[tuple[str, str], int]:
        return {
            k: self.versions.get(k, 1)
            for k, recs in self.records.items()
            if any(r.state == "deferred" for r in recs)
        }

    async def holds_versions(self, pairs: Sequence[tuple[str, str]]) -> dict[tuple[str, str], int]:
        return {}

    async def scrubbed_with_older(self, limit: int) -> list[tuple[str, str, int, int]]:
        return list(self.scrubbed)

    async def delete_older_versions(self, org: str, ns: str, newest: Mapping[int, int]) -> int:
        if ns in self.scrub_fails:
            raise ConnectionError("down")
        self.scrub_deletes.append((org, ns, dict(newest)))
        return 2 * len(newest)


@pytest.fixture
def leg(monkeypatch: pytest.MonkeyPatch) -> Leg:
    w = Leg()
    monkeypatch.setattr(legal_holds, "held_set", w.held_set)
    monkeypatch.setattr(hold_release.removals_store, "free_deferred", w.free_deferred)
    monkeypatch.setattr(document_removals, "set_state", w.set_state)
    monkeypatch.setattr(document_removals, "privacy_remove", w.privacy_remove)
    monkeypatch.setattr(document_removals, "deferred_namespaces", w.deferred_namespaces)
    monkeypatch.setattr(hold_release.sources_store, "latest_source", w.latest_source)
    monkeypatch.setattr(hold_release.documents, "get_many_by_uris", w.get_many_by_uris)
    monkeypatch.setattr(hold_release.writes, "handle_knowledge_bulk_delete", w.bulk_delete)
    monkeypatch.setattr(hold_release.audit, "emit", w.emit)
    monkeypatch.setattr(hold_release.document_state, "head_facts", w.head_facts)
    monkeypatch.setattr(hold_release.holds_store, "holds_versions", w.holds_versions)
    monkeypatch.setattr(hold_release.holds_store, "scrubbed_with_older", w.scrubbed_with_older)
    monkeypatch.setattr(hold_release.holds_store, "delete_older_versions", w.delete_older_versions)
    return w


def run_ns(w: Leg, *, ns: str = NS, start: str = "0" * 64) -> tuple[bool, hold_release.LegResult]:
    result = hold_release.LegResult()

    async def go() -> bool:
        held = await legal_holds.held_set(ORG, ns)
        return await hold_release.run_namespace(
            ORG, ns, held, start=start, pass_id="p_test", result=result
        )

    return asyncio.run(go()), result


# ---- imports and the registry ----


@pytest.mark.parametrize(
    "first", ["server.knowledge.app.legal_holds", "server.knowledge.app.hold_release"]
)
def test_either_module_of_the_cycle_imports_first(first: str) -> None:
    subprocess.run([sys.executable, "-c", f"import {first}"], check=True, timeout=120)


def test_the_three_causes_are_registered_after_importing_the_leg_alone() -> None:
    code = (
        "from server.knowledge.app import hold_release as h\n"
        "assert all(h.evaluator_for(None, c) for c in "
        "('source_retired', 'store_retired', 'copy_expired'))\n"
        "assert h.evaluator_for(None, 'retention') is None\n"
        "assert not hasattr(h, 'EVALUATORS')\n"
    )
    subprocess.run([sys.executable, "-c", code], check=True, timeout=120)


def test_register_refuses_a_duplicate_and_an_unknown_cause() -> None:
    async def ev(src: Any, recs: Any) -> dict[str, Any]:
        return {}

    with pytest.raises(ValueError):
        hold_release.register("*", "store_retired", ev)
    with pytest.raises(ValueError):
        hold_release.register("*", "not_a_cause", ev)


def test_a_kinds_own_evaluator_beats_every_kinds(monkeypatch: pytest.MonkeyPatch) -> None:
    async def slack(src: Any, recs: Any) -> dict[str, Any]:
        return {}

    monkeypatch.setattr(hold_release, "_EVALUATORS", dict(hold_release._EVALUATORS))
    hold_release.register("slack", "store_retired", slack)
    star = hold_release._EVALUATORS[("*", "store_retired")]
    assert hold_release.evaluator_for(SimpleNamespace(kind="slack"), "store_retired") is slack
    assert hold_release.evaluator_for(SimpleNamespace(kind="gdrive"), "store_retired") is star
    assert hold_release.evaluator_for(None, "store_retired") is star


def test_evaluator_modules_are_imported_before_the_first_namespace(
    leg: Leg, monkeypatch: pytest.MonkeyPatch
) -> None:
    loaded: list[str] = []
    monkeypatch.setattr(hold_release, "EVALUATOR_MODULES", ("tests.unit.no_such",))
    monkeypatch.setattr(hold_release, "_loaded", set())
    monkeypatch.setattr(hold_release.importlib, "import_module", loaded.append)
    _run_pass(leg)
    assert loaded == ["tests.unit.no_such"]


# ---- one namespace ----


def test_the_sync_workers_unchanged_write_is_retired(leg: Leg) -> None:
    leg.add(record("u1"))
    leg.head("u1")
    more, result = run_ns(leg)
    assert more and result.released == 1 and leg.state("u1") == "removed"
    assert leg.deletes == [["u1"]]
    (row,) = leg.audits
    assert row["actor"] == SYNC_WORKER_ACTOR and row["subject"]["documents"] == 1
    assert row["subject"]["reason"] == "legal_hold_released"
    assert row["subject"]["address_sha256s"] == [_hash("u1")]


@pytest.mark.parametrize(
    "head",
    [
        {"version": IN_THE_MS},  # written in the deferral's millisecond
        {"actor": "human:ana@acme.com"},  # a person's rewrite
        {"version": OLDER * 2},  # a newer sync write
        {"tags": ["source:other"]},  # the source's tag gone
        {"superseded_at": DEFERRED_AT},  # deleted
    ],
)
def test_a_changed_head_cancels_the_retirement(leg: Leg, head: dict[str, Any]) -> None:
    leg.add(record("u1"))
    leg.heads["u1"] = Head("u1", head.pop("tags", [source_tag("drive")]), **head)
    more, result = run_ns(leg)
    assert more and result.cancelled == 1 and leg.state("u1") == "cancelled"
    assert leg.deletes == [] and leg.audits == []


def test_an_absent_head_cancels_the_retirement(leg: Leg) -> None:
    leg.add(record("u1"))
    run_ns(leg)
    assert leg.state("u1") == "cancelled" and leg.deletes == []


def test_a_mixed_batch_deletes_only_the_sync_owned_heads(leg: Leg) -> None:
    leg.add(record("u1"), record("u2"), record("u3"))
    for u in ("u1", "u2", "u3"):
        leg.head(u)
    leg.heads["u2"].actor = "human:ana@acme.com"
    run_ns(leg)
    assert [sorted(d) for d in leg.deletes] == [["u1", "u3"]]
    assert [leg.state(u) for u in ("u1", "u2", "u3")] == ["removed", "cancelled", "removed"]
    (row,) = leg.audits
    assert row["subject"]["documents"] == 2
    assert sorted(row["subject"]["address_sha256s"]) == sorted([_hash("u1"), _hash("u3")])


def test_a_hold_placed_since_keeps_the_records_deferred(leg: Leg) -> None:
    leg.add(record("u1"))
    leg.head("u1")
    leg.refuse = True
    more, result = run_ns(leg)
    assert not more and leg.state("u1") == "deferred" and result.released == 0


def test_a_record_still_covered_is_untouched(leg: Leg) -> None:
    leg.add(record("u1"))
    leg.head("u1")
    leg.holds[(ORG, NS)] = HeldSet({}, {"u1": (9,)})
    more, _ = run_ns(leg)
    assert not more and leg.state("u1") == "deferred" and leg.deletes == []


def test_a_queue_record_is_cancelled_without_an_evaluator(
    leg: Leg, monkeypatch: pytest.MonkeyPatch
) -> None:
    asked: list[str] = []
    monkeypatch.setattr(hold_release, "evaluator_for", lambda src, cause: asked.append(cause))
    leg.add(record("u1", "copy_expired", change_id=hold_release.QUEUE))
    run_ns(leg)
    assert leg.state("u1") == "cancelled" and asked == []


@pytest.mark.parametrize(("active", "state"), [(True, "cancelled"), (False, "removed")])
def test_a_removed_sources_documents_go_while_it_stays_removed(
    leg: Leg, active: bool, state: str
) -> None:
    leg.sources["drive"] = SimpleNamespace(kind="gdrive", active=active)
    leg.add(record("u1", "source_retired"))
    leg.head("u1")
    run_ns(leg)
    assert leg.state("u1") == state


def test_one_source_read_per_group(leg: Leg) -> None:
    leg.add(record("u1"), record("u2"), record("u3", "source_retired"))
    run_ns(leg)
    assert leg.source_reads == ["drive"]


def test_no_evaluator_keeps_the_records_and_logs_once(
    leg: Leg, caplog: pytest.LogCaptureFixture
) -> None:
    leg.add(record("u1", "retention"), record("u2", "retention"))
    with caplog.at_level(logging.INFO, logger=hold_release.__name__):
        more, result = run_ns(leg)
    assert not more and result.kept == 2 and leg.privacy == []
    assert sum("no evaluator" in r.getMessage() for r in caplog.records) == 1


def test_a_failing_evaluator_keeps_its_group_and_the_others_run(
    leg: Leg, monkeypatch: pytest.MonkeyPatch
) -> None:
    real = hold_release.evaluator_for

    async def boom(src: Any, recs: Any) -> dict[str, Any]:
        raise RuntimeError("boom")

    monkeypatch.setattr(
        hold_release,
        "evaluator_for",
        lambda src, cause: boom if cause == "source_retired" else real(src, cause),
    )
    leg.add(record("u1", "source_retired"), record("u2"))
    leg.head("u2")
    _, result = run_ns(leg)
    assert leg.state("u1") == "deferred" and leg.state("u2") == "removed"
    assert result.kept == 1 and result.released == 1


def test_a_missing_verdict_keeps_the_record(leg: Leg, monkeypatch: pytest.MonkeyPatch) -> None:
    async def silent(src: Any, recs: Any) -> dict[str, Any]:
        return {}

    monkeypatch.setattr(hold_release, "evaluator_for", lambda src, cause: silent)
    leg.add(record("u1"))
    _, result = run_ns(leg)
    assert result.kept == 1 and leg.state("u1") == "deferred"


def _removing(monkeypatch: pytest.MonkeyPatch) -> None:
    async def remove(src: Any, recs: Sequence[Removal]) -> dict[str, Any]:
        return {r.removal_id: "remove" for r in recs}

    monkeypatch.setattr(hold_release, "evaluator_for", lambda src, cause: remove)


def test_a_privacy_removal_with_a_live_head_goes_through_privacy_remove(
    leg: Leg, monkeypatch: pytest.MonkeyPatch
) -> None:
    _removing(monkeypatch)
    leg.holds[(ORG, NS)] = HeldSet({"other": (9,)}, {})
    leg.add(
        record("u1", "retention", rule_id="r1"),
        record("u2", "retention", rule_id="r1"),
        record("u3", "retention", rule_id="r2"),
    )
    for u in ("u1", "u2", "u3"):
        leg.head(u)
    _, result = run_ns(leg)
    assert sorted((sorted(c["uris"]), c["rule_id"]) for c in leg.privacy) == [
        (["u1", "u2"], "r1"),
        (["u3"], "r2"),
    ]
    assert all(c["held"] is leg.holds[(ORG, NS)] for c in leg.privacy)
    assert all("removal_id" not in c for c in leg.privacy) and result.released == 3


def test_a_privacy_removal_of_a_deleted_head_is_written_removed(
    leg: Leg, monkeypatch: pytest.MonkeyPatch
) -> None:
    _removing(monkeypatch)
    leg.add(record("u1", "retention"), record("u2", "retention"))
    leg.head("u1", superseded_at=DEFERRED_AT)
    run_ns(leg)
    assert leg.state("u1") == leg.state("u2") == "removed" and leg.privacy == []


def test_a_short_page_wraps_round_to_the_first_key(leg: Leg) -> None:
    leg.add(record("u1"))
    run_ns(leg, start="8" * 64)
    assert [(a, u) for a, u, _ in leg.reads] == [(("8" * 64, ""), "g"), (("", ""), "8" * 64)]


def test_unread_holds_run_nothing(leg: Leg) -> None:
    leg.add(record("u1"))
    leg.head("u1")
    leg.unreadable.add((ORG, NS))
    result = _run_pass(leg)
    assert result.held_unreadable == 1 and leg.state("u1") == "deferred"
    assert not result.behind


def test_free_deferred_reads_only_what_no_hold_covers() -> None:
    from server.knowledge.store import document_removals as real

    seen: list[tuple[str, dict[str, Any]]] = []

    class Client:
        async def query_all(self, sql: str, params: dict[str, Any]) -> list[Any]:
            seen.append((sql, params))
            return []

    asyncio.run(real.free_deferred(ORG, NS, after=("a", "b"), upto="g", limit=5, ch=Client()))
    ((sql, params),) = seen
    assert "NOT ((namespace, source_uri) IN" in sql and "address_sha256 < {upto:String}" in sql
    assert params["held_ns"] == [NS] and params["upto"] == "g"


# ---- the pass ----


@dataclass
class Ran:
    result: hold_release.LegResult
    cursor: str

    def __getattr__(self, name: str) -> Any:
        return getattr(self.result, name)


def _run_pass(w: Leg, cursor: str = "", *, stop_at: float | None = 1e18) -> Any:
    ctx = pass_context.begin(hold_release.WORKER, resume_cursor=cursor)
    try:
        return Ran(asyncio.run(hold_release.run_pass(stop_at=stop_at)), ctx.cursor)
    finally:
        pass_context.clear()


def test_a_namespace_drains_in_passes_of_a_thousand(leg: Leg) -> None:
    for n in range(2500):
        leg.add(record(f"u{n:04}"))
        leg.head(f"u{n:04}")
    done = []
    cursor = ""
    for _ in range(4):
        r = _run_pass(leg, cursor)
        cursor = r.cursor
        done.append((r.released, r.behind))
    assert done == [(1000, True), (1000, True), (500, True), (0, False)]


def test_records_every_evaluator_keeps_never_make_a_pass_behind(leg: Leg) -> None:
    for n in range(1000):
        leg.add(record(f"u{n:04}", "retention"))
    r = _run_pass(leg)
    assert r.kept == 1000 and not r.behind


@pytest.mark.parametrize(("deadline", "walked"), [(100.0, 3), (200.0, 6)])
def test_with_no_stop_at_the_pass_stops_at_80_percent_of_its_deadline(
    leg: Leg, monkeypatch: pytest.MonkeyPatch, deadline: float, walked: int
) -> None:
    from server.workers import registry

    for _org, ns in _keys(10):
        leg.add(record(f"{ns}-u", "retention"), ns=ns)
    asked: list[str] = []

    def deadline_of(worker: str) -> float:
        asked.append(worker)
        return deadline

    monkeypatch.setattr(registry, "pass_deadline_seconds", deadline_of)
    clock = [1000.0]
    monkeypatch.setattr(hold_release.time, "monotonic", lambda: clock[0])
    real = hold_release._walk_key

    async def slow(key: Any, **kw: Any) -> Any:
        clock[0] += 30.0  # each namespace takes 30 s
        return await real(key, **kw)

    monkeypatch.setattr(hold_release, "_walk_key", slow)
    pass_context.begin(hold_release.WORKER)
    try:
        result = asyncio.run(hold_release.run_pass())
    finally:
        pass_context.clear()
    # stop_at = 1000 + 0.8 * deadline: namespaces start at 1000, 1030, ... while below it.
    assert asked == [hold_release.WORKER] and result.namespaces == walked


def test_a_random_start_reaches_the_runnable_records_behind_a_full_page(
    leg: Leg, monkeypatch: pytest.MonkeyPatch
) -> None:
    seeded = random.Random(7)
    monkeypatch.setattr(
        hold_release.secrets, "token_hex", lambda n: f"{seeded.getrandbits(8 * n):0{2 * n}x}"
    )
    for n in range(1500):
        leg.add(record(f"kept{n:04}", "retention"))  # no evaluator: never runs
    runnable = [f"run{n}" for n in range(10)]
    for u in runnable:
        leg.add(record(u))
        leg.head(u)
    cursor, passes = "", 0
    while any(leg.state(u) == "deferred" for u in runnable):
        passes += 1
        assert passes <= 8, "the random start never reached every runnable record"
        r = _run_pass(leg, cursor)
        cursor = r.cursor
        assert r.kept + r.released == 1000  # each page full
    assert all(leg.state(u) == "removed" for u in runnable)


def test_no_namespace_starts_past_stop_at(leg: Leg) -> None:
    leg.add(record("u1"))
    leg.head("u1")
    r = _run_pass(leg, stop_at=0.0)
    assert r.namespaces == 0 and leg.state("u1") == "deferred"


def test_scrubbed_holds_lose_their_older_versions(leg: Leg) -> None:
    leg.scrubbed = [(ORG, NS, 1, 30), (ORG, NS, 2, 31), (ORG, "ops", 1, 9)]
    r = _run_pass(leg)
    assert leg.scrub_deletes == [(ORG, NS, {1: 30, 2: 31}), (ORG, "ops", {1: 9})]
    assert r.holds_scrubbed == 6


def test_a_failing_scrub_still_walks_the_namespaces(
    leg: Leg, monkeypatch: pytest.MonkeyPatch
) -> None:
    noted = _noting(monkeypatch)
    leg.scrubbed = [(ORG, "aaa", 1, 30), (ORG, "bbb", 1, 9)]  # in scrubbed_with_older's order
    leg.scrub_fails = {"aaa"}
    leg.add(record("u1"))
    leg.head("u1")
    r = _run_pass(leg)
    assert leg.scrub_deletes == [(ORG, "bbb", {1: 9})] and r.holds_scrubbed == 2
    assert noted == ["legal hold scrub"] and r.released == 1


def _noting(monkeypatch: pytest.MonkeyPatch) -> list[str]:
    noted: list[str] = []
    monkeypatch.setattr(pass_context, "note_failure", lambda e, what="": noted.append(what))
    return noted


def test_a_busy_namespace_waits_and_the_others_are_released(
    leg: Leg, monkeypatch: pytest.MonkeyPatch
) -> None:
    noted = _noting(monkeypatch)
    a, b = sorted(["ns-a", "ns-b"], key=lambda ns: hold_release.digest((ORG, ns)))
    for ns in (a, b):
        leg.add(record(f"{ns}-u"), ns=ns)
        leg.head(f"{ns}-u")
    leg.busy = {a}  # walked first: a sync turn holds one of its documents
    r = _run_pass(leg)
    assert leg.state(f"{a}-u", ns=a) == "deferred" and leg.state(f"{b}-u", ns=b) == "removed"
    assert r.released == 1 and r.namespaces == 2 and noted == []  # a refusal, not a failure
    c = hold_release.parse_cursor(r.cursor)
    assert c.since == 0 and not c.dirty  # the round closed dirty: `since` stays
    # Next pass the busy namespace is changed still, and runs once its document is free.
    leg.busy = set()
    assert _run_pass(leg, r.cursor).released == 1 and leg.state(f"{a}-u", ns=a) == "removed"


@pytest.mark.parametrize(
    "error",
    [ConnectionError("down"), OverloadedError("pool busy", retry_after_s=1)],
    ids=["down", "overloaded"],  # an overload other than `source_busy` is a failure
)
def test_a_failing_namespace_is_noted_and_the_others_are_released(
    leg: Leg, monkeypatch: pytest.MonkeyPatch, error: Exception
) -> None:
    noted = _noting(monkeypatch)
    a, b = sorted(["ns-a", "ns-b"], key=lambda ns: hold_release.digest((ORG, ns)))
    for ns in (a, b):
        leg.add(record(f"{ns}-u"), ns=ns)
        leg.head(f"{ns}-u")
    leg.broken = {a: error}
    r = _run_pass(leg)
    assert leg.state(f"{a}-u", ns=a) == "deferred" and leg.state(f"{b}-u", ns=b) == "removed"
    assert noted == ["release leg namespace"] and r.held_unreadable == 0
    assert hold_release.parse_cursor(r.cursor).since == 0


# ---- the cursor ----


def _keys(n: int, prefix: str = "ns") -> list[tuple[str, str]]:
    return [(ORG, f"{prefix}{i:03}") for i in range(n)]


def test_the_cursor_reads_back_and_fits() -> None:
    c = hold_release.Cursor(
        since=1_765_000_000_000_000_000,
        round=1_765_000_100_000_000_000,
        cafter=hold_release.digest(("o" * 64, "n" * 128)),
        dirty=True,
        after="0123456789abcdef",
        hot="fedcba9876543210",
    )
    assert len(c.text()) <= 94 and hold_release.parse_cursor(c.text()) == c
    assert hold_release.parse_cursor("nonsense") == hold_release.Cursor()
    assert hold_release.parse_cursor("1:2:zz:0::") == hold_release.Cursor()


def test_changed_keys_go_forty_a_pass_beside_ten_rest_slots() -> None:
    changed, rest = _keys(60, "c"), _keys(30, "r")
    versions = {k: 10**20 for k in changed}
    cursor = hold_release.Cursor(since=10**19)  # the rest's versions are older
    walk, _ = hold_release.plan_walk(changed + rest, versions, cursor, 5)
    assert len(walk.changed) == 40 and len(walk.rest) == 10 and walk.pending_left
    cursor.cafter = hold_release.digest(walk.changed[-1])
    walk2, _ = hold_release.plan_walk(changed + rest, versions, cursor, 6)
    assert len(walk2.changed) == 20 and len(walk2.rest) == 30 and not walk2.pending_left
    assert set(walk.changed) | set(walk2.changed) == set(changed)


def test_changed_keys_alone_go_fifty_then_ten() -> None:
    keys = _keys(60)
    walk, _ = hold_release.plan_walk(keys, dict.fromkeys(keys, 10**20), hold_release.Cursor(), 5)
    assert len(walk.changed) == 50 and walk.pending_left


def test_a_round_over_finished_keys_moves_since(leg: Leg) -> None:
    for _org, ns in _keys(3):
        leg.add(record(f"{ns}-u", "retention"), ns=ns)  # kept: nothing more can run
    leg.versions = dict.fromkeys(_keys(3), 10**20)
    first = _run_pass(leg)
    c = hold_release.parse_cursor(first.cursor)
    assert c.round == 0 and c.since > 0 and not c.dirty  # every key finished in the round


def test_an_unfinished_key_keeps_since(leg: Leg) -> None:
    leg.add(record("u1"))
    leg.head("u1")
    leg.versions = {(ORG, NS): 10**20}
    c = hold_release.parse_cursor(_run_pass(leg).cursor)
    assert c.since == 0 and c.round == 0  # progress: the round was dirty


def test_stop_at_resumes_after_the_last_changed_key(leg: Leg) -> None:
    keys = _keys(30)
    for _org, ns in keys:
        leg.add(record(f"{ns}-u", "retention"), ns=ns)
    leg.versions = dict.fromkeys(keys, 10**20)
    calls = {"n": 0}
    real = hold_release._walk_key

    async def counting(key: Any, **kw: Any) -> Any:
        calls["n"] += 1
        return await real(key, **kw)

    with pytest.MonkeyPatch.context() as mp:
        mp.setattr(hold_release, "_walk_key", counting)
        ticks = iter(range(10**6))
        mp.setattr(hold_release.time, "monotonic", lambda: next(ticks))
        first = _run_pass(leg, stop_at=20.5)
    c = hold_release.parse_cursor(first.cursor)
    order = sorted(keys, key=hold_release.digest)
    assert c.cafter == hold_release.digest(order[calls["n"] - 1]) and first.behind


def _walked(monkeypatch: pytest.MonkeyPatch) -> list[tuple[str, str]]:
    walked: list[tuple[str, str]] = []
    real = hold_release._walk_key

    async def recording(key: Any, **kw: Any) -> Any:
        walked.append(key)
        return await real(key, **kw)

    monkeypatch.setattr(hold_release, "_walk_key", recording)
    return walked


def _kept_in(leg: Leg, keys: Sequence[tuple[str, str]], version: int | None = None) -> None:
    """One record no evaluator runs in each key: every walk of it finishes it."""
    for org, ns in keys:
        leg.add(record(f"{ns}-u", "retention"), org=org, ns=ns)
        if version is not None:
            leg.versions[(org, ns)] = version


def test_an_empty_cursor_walks_120_keys_50_50_20_then_moves_since(
    leg: Leg, monkeypatch: pytest.MonkeyPatch
) -> None:
    keys = _keys(120)
    _kept_in(leg, keys)  # versions 1: changed only under an empty cursor
    walked = _walked(monkeypatch)
    cursor, per_pass, opened = "", [], 0
    for n in range(3):
        r = _run_pass(leg, cursor)
        cursor = r.cursor
        c = hold_release.parse_cursor(cursor)
        opened = opened or c.round
        per_pass.append(r.namespaces)
        assert r.behind == (n < 2)  # unwalked changed keys, never kept records
    assert per_pass == [50, 50, 20] and sorted(walked) == sorted(keys)
    c = hold_release.parse_cursor(cursor)
    assert c.since == opened and c.round == 0 and not c.dirty  # the first pass's start


def test_60_changed_keys_with_nothing_runnable_are_behind_once(leg: Leg) -> None:
    changed, rest = _keys(60, "c"), _keys(10, "r")
    _kept_in(leg, changed, 10**20)
    _kept_in(leg, rest, 1)
    since = hold_release.Cursor(since=10**19).text()  # the rest's versions are older
    first = _run_pass(leg, since)
    assert first.namespaces == 50 and first.behind  # 40 changed beside 10 rest; 20 pending
    second = _run_pass(leg, first.cursor)
    assert second.namespaces == 30 and not second.behind  # the 20 left, the round closes
    assert hold_release.parse_cursor(second.cursor).round == 0


def test_a_release_mid_round_is_walked_this_round_above_cafter_else_next(
    leg: Leg, monkeypatch: pytest.MonkeyPatch
) -> None:
    busy, quiet = _keys(60, "c"), _keys(100, "q")
    _kept_in(leg, busy, 10**18)  # changed since 10**17, unchanged once `since` moves on
    _kept_in(leg, quiet, 1)
    walked = _walked(monkeypatch)
    first = _run_pass(leg, hold_release.Cursor(since=10**17).text())
    c = hold_release.parse_cursor(first.cursor)
    assert first.behind and c.round and c.cafter  # the round is open, 20 changed pending
    # The rest the next pass reaches (at most 30): neither released key may be among them.
    others = sorted(quiet, key=hold_release.digest)
    rotation = [k for k in others if hold_release.digest(k) > c.after] + [
        k for k in others if hold_release.digest(k) <= c.after
    ]
    late = rotation[30:]
    above = next(k for k in late if hold_release.digest(k) > c.cafter)
    below = next(k for k in late if hold_release.digest(k) < c.cafter)
    leg.versions[above] = leg.versions[below] = 10**20  # their holds were released
    walked.clear()
    second = _run_pass(leg, first.cursor)
    assert above in walked and below not in walked
    assert hold_release.parse_cursor(second.cursor).round == 0  # the round closed
    walked.clear()
    _run_pass(leg, second.cursor)
    assert below in walked  # the next round's changed keys


def test_the_cursor_fits_after_every_namespace_of_a_pass(
    leg: Leg, monkeypatch: pytest.MonkeyPatch
) -> None:
    org = "o" * 64
    keys = [(org, f"{n:03}" + "n" * 125) for n in range(12)]
    _kept_in(leg, keys[:6], 10**20)
    for org_, ns in keys[6:]:
        leg.add(record(f"{ns}-u"), org=org_, ns=ns)
        leg.head(f"{ns}-u")
    written: list[str] = []
    real = pass_context.set_cursor

    def keep(value: str) -> None:
        written.append(value)
        real(value)

    monkeypatch.setattr(pass_context, "set_cursor", keep)
    cursor = hold_release.Cursor(since=10**19 - 1).text()  # 19 digits, as an epoch in ns
    walks = 0
    for _ in range(3):
        r = _run_pass(leg, cursor)
        cursor, walks = r.cursor, walks + r.namespaces
    assert walks > len(keys) and len(written) > walks  # once a namespace, once a pass
    for text in written:
        assert len(text) <= 94 and hold_release.parse_cursor(text).text() == text


def test_an_unfinished_unchanged_key_is_walked_first_next_pass() -> None:
    keys = _keys(20)
    hot = sorted(keys, key=hold_release.digest)[7]
    cursor = hold_release.Cursor(since=10**20, hot=hold_release.digest(hot))
    walk, _ = hold_release.plan_walk(keys, {}, cursor, 5)
    # with no changed key the rest takes every other slot
    assert walk.hot == hot and hot not in walk.rest and len(walk.rest) == 19


# ---- the worker ----


@contextlib.contextmanager
def _record(_worker: str) -> Iterator[SimpleNamespace]:
    yield SimpleNamespace(outcome={})


def test_the_worker_marks_a_behind_pass_despite_failures(monkeypatch: pytest.MonkeyPatch) -> None:
    seen: list[float] = []

    async def leg_pass(*, stop_at: float) -> hold_release.LegResult:
        seen.append(stop_at)
        return hold_release.LegResult(released=1000, behind=True)

    monkeypatch.setattr(source_governance.hold_release, "run_pass", leg_pass)
    monkeypatch.setattr(source_governance, "record_pass", _record)
    monkeypatch.setattr(source_governance.time, "monotonic", lambda: 100.0)
    ctx = pass_context.begin(source_governance.WORKER)
    try:
        counts = asyncio.run(source_governance.run_pass())
    finally:
        pass_context.clear()
    assert seen == [100.0 + 600.0 * 0.8] and counts["released"] == 1000
    assert ctx.behind and ctx.behind_despite_failures and not ctx.idle
    assert ctx.public_counts == {
        "released": 1000,
        "cancelled": 0,
        "held_unreadable": 0,
        "erasures_finished": 0,
    }
    spec = worker_spec(source_governance.WORKER)
    assert next_interval_seconds(spec, ctx, partial=True) == 30


def test_a_pass_that_did_nothing_is_idle(monkeypatch: pytest.MonkeyPatch) -> None:
    async def leg_pass(*, stop_at: float) -> hold_release.LegResult:
        return hold_release.LegResult()

    monkeypatch.setattr(source_governance.hold_release, "run_pass", leg_pass)
    monkeypatch.setattr(source_governance, "record_pass", _record)
    ctx = pass_context.begin(source_governance.WORKER)
    try:
        asyncio.run(source_governance.run_pass())
    finally:
        pass_context.clear()
    assert ctx.idle and not ctx.behind
    assert next_interval_seconds(worker_spec(source_governance.WORKER), ctx) == 900


def test_the_behind_interval_setting_defaults_to_30() -> None:
    from server.settings import settings

    assert settings.knowledge_source_governance_behind_interval_seconds == 30
    assert worker_spec(source_governance.WORKER).behind_interval_seconds == 30
