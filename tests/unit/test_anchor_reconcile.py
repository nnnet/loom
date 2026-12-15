"""The reconcile leg's paging: a pass pages each org until its cycle ends, an org's
first cycle pages its trunk code namespaces first, a cycle that re-parsed nothing rests
the org and starts its probe where the cycle started, focus items are split, served and
deleted, and claim waves are bounded by count and by text, run at most their concurrency
setting of plans at once, and share their reads; a wave's re-parse links its documents'
frontmatter replaces.

A defect these fail on: a pass that reads one page of an org with pages left (a large
org's backfill then takes days), a first cycle that reaches repository documents last
(their baselines start hours late), a cursor left on the trunk phase after it ended, an
org that, after a quiet cycle, pages again before its configured rest ends, a probe that
walks the org's documents from the oldest, a focus item that names more than 1,000
documents or outlives its pass, an erasure's focus that binds every address in one list,
focus items served past the pass's budget, a setter's item served from rules a replica
has not seen yet, a wave that reads more than 32 MiB of text, a wave that plans more
documents at once than its concurrency setting, a wave whose plans each read their own
parse record and targets, a document that fails to plan without the pass counting the
failure, an org's failure that stops the other orgs or leaves its text out of the log, a
document parsed before frontmatter links whose `replaces` never gets its edge, or whose
key an older build's edit dropped keeping its edge, a replaced document whose marks stay
open, a worker that links another namespace's document, a failed links plan that writes
the records anyway, and a failed close of the replaced documents' marks that loses the
wave's counts."""

from __future__ import annotations

import asyncio
import contextlib
import itertools
import json
import logging
import time
from datetime import datetime
from types import SimpleNamespace
from typing import Any

import pytest

from server.code.app import memory_links as code
from server.core import ch_params, org_registry
from server.knowledge.app import anchor_reconcile, anchoring, mark_writes
from server.knowledge.app.anchor_pass import DIRTY_GRACE_S, AnchorPassResult
from server.knowledge.store import document_marks, document_parses, documents
from server.knowledge.store.documents import DocumentRow
from server.settings import settings
from server.workers import pass_context
from tests.unit.clock_fake import ManualClock

ORG = "acme"


class _Cursors:
    """The anchor worker's cursors in memory."""

    def __init__(self) -> None:
        self.values: dict[str, str] = {}

    async def read(self, name: str, *, namespace: str) -> str:
        return self.values.get(name, "")

    async def write(self, name: str, value: str, *, namespace: str) -> None:
        self.values[name] = value

    async def prefix(self, prefix: str, *, namespace: str) -> dict[str, str]:
        return {k: v for k, v in self.values.items() if k.startswith(prefix) and v}

    async def delete(self, names: list[str], *, namespace: str) -> None:
        for n in names:
            self.values.pop(n, None)


def _row(ns: str, uri: str) -> dict[str, Any]:
    return {"namespace": ns, "source_uri": uri, "content_bytes": 10}


@pytest.fixture
def world(monkeypatch: pytest.MonkeyPatch) -> dict[str, Any]:
    cursors = _Cursors()
    pages: list[dict[str, Any]] = []
    docs = {
        "acme-billing": [_row("acme-billing", "repo-doc:r1:README.md")],
        "docs": [_row("docs", f"doc://{i}.md") for i in range(3)],
    }

    async def page(org: str, after: Any, *, batch: int, namespaces: Any = None, **_: Any):
        pages.append({"after": after, "namespaces": namespaces})
        rows = [r for ns in sorted(docs) for r in docs[ns]]
        if namespaces is not None:
            rows = [r for r in rows if r["namespace"] in namespaces]
        if after is not None:
            rows = [r for r in rows if (r["namespace"], r["source_uri"]) > tuple(after)]
        return rows[:batch]

    reparsed: list[list[tuple[str, str]]] = []

    async def rows_of(org: str, rows: Any, result: Any) -> int:
        keys = [(r["namespace"], r["source_uri"]) for r in rows]
        reparsed.append(keys)
        return len(keys) if world_state["stale"] else 0

    observed: list[list[tuple[str, str]]] = []

    async def observe(org: str, keys: Any, result: Any) -> None:
        observed.append(list(keys))

    world_state: dict[str, Any] = {"stale": True}
    monkeypatch.setattr(anchor_reconcile.link_pass, "observe_documents", observe)
    monkeypatch.setattr(code, "link_cursor", cursors.read)
    monkeypatch.setattr(code, "set_link_cursor", cursors.write)
    monkeypatch.setattr(code, "worker_cursors", cursors.prefix)
    monkeypatch.setattr(code, "delete_worker_cursors", cursors.delete)
    monkeypatch.setattr(code, "followed_trunks", lambda: {(ORG, "acme-billing"), ("o2", "x")})
    monkeypatch.setattr(documents, "reconcile_page", page)
    monkeypatch.setattr(anchor_reconcile, "_reconcile_rows", rows_of)
    monkeypatch.setattr(settings, "code_doc_anchors_reconcile_batch", 2)
    return {
        "cursors": cursors,
        "pages": pages,
        "reparsed": reparsed,
        "observed": observed,
        "state": world_state,
    }


async def test_a_first_cycle_pages_the_orgs_trunks_first(world: dict[str, Any]) -> None:
    result = AnchorPassResult()
    for _ in range(4):
        await anchor_reconcile._org(ORG, result, until=float("inf"))
    assert [p["namespaces"] for p in world["pages"]] == [["acme-billing"], None, None, None]
    assert world["reparsed"][0] == [("acme-billing", "repo-doc:r1:README.md")]
    # the whole pass reads every namespace, the trunk's again
    assert [k for keys in world["reparsed"][1:] for k in keys] == [
        ("acme-billing", "repo-doc:r1:README.md"),
        ("docs", "doc://0.md"),
        ("docs", "doc://1.md"),
        ("docs", "doc://2.md"),
    ]
    cur = await anchor_reconcile.reconcile_cursor(ORG).read()
    assert cur["reconciled_at"] and cur["after"] is None and "trunks_done" not in cur
    # a cycle that re-parsed something runs once more before it rests
    assert cur["rest_until"] == ""


async def test_a_pass_pages_each_org_until_its_cycle_ends(
    world: dict[str, Any], monkeypatch: pytest.MonkeyPatch
) -> None:
    """An org with more documents than a page reads page after page in one pass, until
    its cycle ends; a resting org probes once and leaves the turns."""
    await anchor_reconcile.reconcile_cursor(ORG).write(
        {"after": None, "reconciled_at": "2026-11-01T00:00:00.000+00:00"}
    )
    await anchor_reconcile.reconcile_cursor("rested").write(
        {"after": None, "rest_until": "2999-01-01T00:00:00.000+00:00"}
    )
    probes: list[str] = []

    async def probe(org: str, result: Any) -> None:
        probes.append(org)

    async def orgs() -> list[str]:
        return [ORG, "rested"]

    async def refused() -> list[str]:
        return []

    monkeypatch.setattr(anchor_reconcile, "_ORGS", (float("-inf"), []))
    monkeypatch.setattr(documents, "document_orgs", orgs)
    monkeypatch.setattr(org_registry, "work_refused", refused)
    monkeypatch.setattr(org_registry, "takes_work", lambda org, refused: True)
    monkeypatch.setattr(anchor_reconcile, "_probe_if_due", probe)
    result = AnchorPassResult()
    await anchor_reconcile.reconcile(result, until=time.monotonic() + 60)
    # four documents, two a page: two full pages and the short one that ends the cycle
    assert len(world["pages"]) == 3
    assert sorted(k for keys in world["reparsed"] for k in keys) == [
        ("acme-billing", "repo-doc:r1:README.md"),
        ("docs", "doc://0.md"),
        ("docs", "doc://1.md"),
        ("docs", "doc://2.md"),
    ]
    assert probes == ["rested"]
    cur = await anchor_reconcile.reconcile_cursor(ORG).read()
    assert cur["after"] is None and cur["cycle_started_at"] == ""


async def test_an_org_that_fails_joins_the_errors_by_kind_and_the_next_org_is_served(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    """The pass's errors hold the kind of an org's unexpected failure, the log its text,
    and the org after it still gets its turn."""
    served: list[str] = []

    async def org(org: str, result: Any, *, until: float) -> bool:
        served.append(org)
        if org == ORG:
            raise RuntimeError("cursor unread")
        return False

    async def orgs() -> list[str]:
        return [ORG, "o2"]

    async def refused() -> list[str]:
        return []

    noted: list[str] = []
    monkeypatch.setattr(anchor_reconcile, "_orgs", orgs)
    monkeypatch.setattr(anchor_reconcile, "_turns", itertools.count())
    monkeypatch.setattr(org_registry, "work_refused", refused)
    monkeypatch.setattr(org_registry, "takes_work", lambda org, refused: True)
    monkeypatch.setattr(anchor_reconcile, "_org", org)
    monkeypatch.setattr(pass_context, "note_failure", lambda e, what="": noted.append(what))
    result = AnchorPassResult()
    with caplog.at_level(logging.WARNING, logger=anchor_reconcile.log.name):
        await anchor_reconcile.reconcile(result, until=float("inf"))
    assert served == [ORG, "o2"]
    assert result.errors == [f"reconcile {ORG}: RuntimeError"]
    assert noted == [f"{ORG}:reconcile"]
    assert [r.getMessage() for r in caplog.records if r.name == anchor_reconcile.log.name] == [
        f"document anchors: reconcile {ORG} failed: RuntimeError: cursor unread"
    ]


async def test_an_org_rests_after_a_cycle_that_reparsed_nothing(
    world: dict[str, Any], monkeypatch: pytest.MonkeyPatch
) -> None:
    now = datetime(2026, 11, 2)
    monkeypatch.setattr(settings, "code_doc_anchors_reconcile_cycle_seconds", 900)
    monkeypatch.setattr(anchor_reconcile, "naive_utc_now", lambda: now)
    world["state"]["stale"] = False
    await anchor_reconcile.reconcile_cursor(ORG).write(
        {"after": None, "reconciled_at": "2026-11-01T00:00:00.000+00:00"}
    )
    probes: list[str] = []

    async def probe(org: str, result: Any) -> None:
        probes.append(org)

    monkeypatch.setattr(anchor_reconcile, "_probe_if_due", probe)
    result = AnchorPassResult()
    for _ in range(4):
        await anchor_reconcile._org(ORG, result, until=float("inf"))
    # a cycle after the first pages every namespace from the start: two full pages and
    # the short one that ends it
    assert [p["namespaces"] for p in world["pages"]] == [None, None, None]
    cur = await anchor_reconcile.reconcile_cursor(ORG).read()
    assert cur["rest_until"] == "2026-11-02T00:15:00.000+00:00"
    assert cur["reconciled_at"] == "2026-11-01T00:00:00.000+00:00"
    assert probes == [ORG]  # the fourth turn only probes
    now = datetime(2026, 11, 2, 0, 14, 59, 999_999)
    assert await anchor_reconcile._org(ORG, result, until=float("inf")) is False
    assert len(world["pages"]) == 3
    now = datetime(2026, 11, 2, 0, 15)
    assert await anchor_reconcile._org(ORG, result, until=float("inf")) is True
    assert world["pages"][-1]["after"] is None


async def test_a_cycle_that_ends_starts_the_probe_where_the_cycle_started(
    world: dict[str, Any],
) -> None:
    """The probe after a cycle reads the documents written since that cycle started (less
    the clock's grace), not the org's whole history: the cycle covered everything older."""
    await anchor_reconcile.reconcile_cursor(ORG).write(
        {"after": None, "reconciled_at": "2026-11-01T00:00:00.000+00:00"}
    )
    result = AnchorPassResult()
    assert await anchor_reconcile._org(ORG, result, until=float("inf")) is True
    started = (await anchor_reconcile.reconcile_cursor(ORG).read())["cycle_started_at"]
    assert await anchor_reconcile._org(ORG, result, until=float("inf")) is True
    assert (
        await anchor_reconcile._org(ORG, result, until=float("inf")) is False
    )  # the short page ends the cycle
    mark = json.loads(world["cursors"].values[f"watermark/{ORG}"])
    start_ns = int(datetime.fromisoformat(started).timestamp()) * 10**9
    assert mark["version"] == start_ns - DIRTY_GRACE_S * 10**9 and mark["probed_at"]
    cur = await anchor_reconcile.reconcile_cursor(ORG).read()
    assert cur["cycle_started_at"] == ""  # the next cycle records its own start


async def test_focus_items_hold_at_most_1000_documents_and_go_when_served(
    world: dict[str, Any], monkeypatch: pytest.MonkeyPatch
) -> None:
    keys = [("docs", f"doc://{i:04d}.md") for i in range(2_500)]
    await anchor_reconcile.focus(ORG, documents=keys)
    items = await code.worker_cursors(f"focus/{ORG}/d/", namespace="code_doc_anchors")
    assert sorted(len(json.loads(v)["docs"]) for v in items.values()) == [500, 1000, 1000]

    async def rows(org: str, ks: Any, **_: Any) -> list[dict[str, Any]]:
        return [_row(ns, uri) for ns, uri in ks]

    monkeypatch.setattr(documents, "reconcile_rows", rows)
    await anchor_reconcile._org(ORG, AnchorPassResult(), until=float("inf"))
    served = [k for batch in world["reparsed"][:3] for k in batch]
    assert sorted(served) == keys
    # the pages built from them, and their own sources, are observed too
    assert sorted(k for batch in world["observed"] for k in batch) == keys
    assert await code.worker_cursors(f"focus/{ORG}/d/", namespace="code_doc_anchors") == {}


async def test_focus_items_stop_when_the_pass_budget_ends(
    world: dict[str, Any], monkeypatch: pytest.MonkeyPatch
) -> None:
    """A turn serves an org's focus items only until the pass's budget ends: the items
    left keep their cursors for the next pass, and no page is read."""
    await anchor_reconcile.focus(
        ORG, documents=[("docs", f"doc://{i:04d}.md") for i in range(2_500)]
    )
    clock = ManualClock(t=0.0)

    async def rows(org: str, ks: Any, **_: Any) -> list[dict[str, Any]]:
        clock.advance(10)
        return [_row(ns, uri) for ns, uri in ks]

    monkeypatch.setattr(anchor_reconcile.time, "monotonic", clock.monotonic)
    monkeypatch.setattr(documents, "reconcile_rows", rows)
    assert await anchor_reconcile._org(ORG, AnchorPassResult(), until=10.0) is True
    assert len(world["reparsed"]) == 1 and world["pages"] == []
    left = await code.worker_cursors(f"focus/{ORG}/d/", namespace="code_doc_anchors")
    assert len(left) == 2


async def test_a_repository_focus_item_pages_on_its_scoped_keys(
    world: dict[str, Any], monkeypatch: pytest.MonkeyPatch
) -> None:
    """A scoped key with no documents row neither ends the item nor holds its place."""
    scoped = [("docs", "doc://0.md"), ("docs", "doc://1.md"), ("docs", "doc://2.md")]

    async def page(org: str, repo_id: str, after: Any, *, batch: int) -> list[tuple[str, str]]:
        return [k for k in scoped if after is None or k > tuple(after)][:batch]

    async def rows(org: str, ks: Any, **_: Any) -> list[dict[str, Any]]:
        return [_row(ns, uri) for ns, uri in ks if uri != "doc://1.md"]

    monkeypatch.setattr(document_parses, "scoped_page", page)
    monkeypatch.setattr(documents, "reconcile_rows", rows)
    await anchor_reconcile.focus(ORG, repo_id="r1")
    await anchor_reconcile._focused(ORG, AnchorPassResult(), until=float("inf"))
    (item,) = (await code.worker_cursors(f"focus/{ORG}/r/", namespace="code_doc_anchors")).values()
    assert json.loads(item)["after"] == ["docs", "doc://1.md"]
    await anchor_reconcile._focused(ORG, AnchorPassResult(), until=float("inf"))
    assert world["reparsed"] == [[("docs", "doc://0.md")], [("docs", "doc://2.md")]]
    assert await code.worker_cursors(f"focus/{ORG}/r/", namespace="code_doc_anchors") == {}


async def test_a_scope_item_reads_with_sequential_consistency_and_another_kind_waits(
    world: dict[str, Any], monkeypatch: pytest.MonkeyPatch
) -> None:
    """A setter stores its rules before its item: a page read on a replica that has the
    item but not yet the rules would find every record current and end the item. An item
    of a kind this build does not know is left for the build that wrote it."""
    from server.core.ch import sequential_reads_active

    sequential: list[bool] = []

    async def rows_of(org: str, rows: Any, result: Any) -> int:
        sequential.append(sequential_reads_active())
        return 0

    monkeypatch.setattr(anchor_reconcile, "_reconcile_rows", rows_of)
    await anchor_reconcile.focus(ORG, namespace="docs")
    await anchor_reconcile._focus_item(ORG, "x", {"later": True})
    for _ in range(2):
        await anchor_reconcile._focused(ORG, AnchorPassResult(), until=float("inf"))
    assert sequential == [True, True]
    assert await code.worker_cursors(f"focus/{ORG}/n/", namespace="code_doc_anchors") == {}
    assert await code.worker_cursors(f"focus/{ORG}/x/", namespace="code_doc_anchors")


async def test_an_erasures_focus_names_only_live_documents_a_form_field_at_a_time(
    world: dict[str, Any], monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fails when the live check binds every address in one list: an erasure's thousands
    of scrubbed pages then fail its step with "Field value too long"."""
    keys = [("docs", f"doc://{i:04d}/{'x' * 300}.md") for i in range(1_000)]
    live = {uri for i, (_, uri) in enumerate(keys) if i % 2 == 0}
    reads: list[list[str]] = []

    async def heads(org: str, ns: str, uris: list[str], *, deleted: bool) -> dict[str, Any]:
        assert not deleted
        reads.append(uris)
        return {u: None for u in uris if u in live}

    monkeypatch.setattr(documents, "document_heads", heads)
    await anchor_reconcile.focus(ORG, documents=keys, live_only=True)
    assert len(reads) > 1 and all(ch_params.fits(r) for r in reads)
    items = await code.worker_cursors(f"focus/{ORG}/d/", namespace="code_doc_anchors")
    named = sorted(tuple(d) for v in items.values() for d in json.loads(v)["docs"])
    assert named == keys[::2]


def test_a_wave_holds_at_most_its_count_and_32_mib_of_text() -> None:
    big = anchor_reconcile.RECONCILE_WAVE_BYTES // 2 + 1
    docs = [
        {"namespace": "docs", "source_uri": f"doc://{i}.md", "content_bytes": big} for i in range(3)
    ]
    assert [len(w) for w in anchor_reconcile._waves(docs)] == [1, 1, 1]  # type: ignore[arg-type]
    small = [{**d, "content_bytes": 1} for d in docs] * 70
    sizes = [len(w) for w in anchor_reconcile._waves(small)]  # type: ignore[arg-type]
    assert sizes == [100, 100, 10]  # WAVE_MAX documents a wave


def _stored(ns: str, uri: str, **kw: Any) -> DocumentRow:
    return DocumentRow(
        org=ORG,
        namespace=ns,
        source_uri=uri,
        doc_id=uri,
        content="# A\n",
        version=1,
        ingested_at=datetime(2026, 11, 2),
        actor="human:ada",
        revision=1,
        **kw,
    )


class _Planned(SimpleNamespace):
    """A plan that clears no mark and names no frontmatter link."""

    def with_link_warnings(self, _warnings: Any) -> _Planned:
        return self


_PLANNED = _Planned(
    marks=SimpleNamespace(cleared={}),
    fm_links=(),
    previous_fm_links=(),
    older_record=False,
    drops_decisions=False,
)


@pytest.fixture
def written(monkeypatch: pytest.MonkeyPatch) -> list[Any]:
    """The plans a claim wave writes; its claims are held in memory and its documents have
    no parse record, no open mark and no link."""
    from server.knowledge.store import document_links

    written: list[Any] = []

    @contextlib.asynccontextmanager
    async def claim(org: str, keys: Any) -> Any:
        yield sorted(keys)

    async def records(org: str, ns: str, uris: list[str]) -> dict[str, Any]:
        return {}

    async def open_marks(org: str, docs: Any) -> dict[Any, Any]:
        return {}

    async def no_links(org: str, docs: Any, **_: Any) -> list[Any]:
        return []

    async def write_plans(plans: list[Any], **_: Any) -> None:
        written.extend(plans)

    monkeypatch.setattr(mark_writes, "claimed_wave", claim)
    monkeypatch.setattr(document_parses, "records", records)
    monkeypatch.setattr(document_marks, "open_of_documents", open_marks)
    monkeypatch.setattr(document_links, "of_documents", no_links)
    monkeypatch.setattr(anchoring, "write_plans", write_plans)
    return written


def _stored_rows(monkeypatch: pytest.MonkeyPatch, rows: list[DocumentRow]) -> None:
    by_key = {(r.namespace, r.source_uri): r for r in rows}

    async def get_many(org: str, ns: str, uris: list[str], **_: Any) -> list[Any]:
        return [by_key[ns, u] for u in uris]

    monkeypatch.setattr(documents, "get_many_by_uris", get_many)


async def test_a_plan_that_fails_is_noted_on_the_pass_and_the_others_written(
    monkeypatch: pytest.MonkeyPatch, written: list[Any]
) -> None:
    _stored_rows(monkeypatch, [_stored("docs", "doc://bad.md"), _stored("docs", "doc://ok.md")])

    async def plan(row: Any, at: Any, wave: Any) -> Any:
        if row.source_uri == "doc://bad.md":
            raise RuntimeError("did not parse")
        return _PLANNED

    noted: list[str] = []
    monkeypatch.setattr(anchor_reconcile, "_plan", plan)
    monkeypatch.setattr(pass_context, "note_failure", lambda e, what="": noted.append(what))
    result = AnchorPassResult()
    wave = [_row("docs", "doc://bad.md"), _row("docs", "doc://ok.md")]
    assert await anchor_reconcile._wave(ORG, wave, result) == 1  # type: ignore[arg-type]
    assert (len(written), result.reparsed) == (1, 1)
    assert result.errors == [f"reconcile {ORG}/docs/doc://bad.md: did not parse"]
    assert noted == [f"{ORG}:reconcile"]


@pytest.mark.parametrize("limit", [1, 2])
async def test_a_reconcile_wave_limits_concurrent_plans(
    limit: int, monkeypatch: pytest.MonkeyPatch, written: list[Any]
) -> None:
    monkeypatch.setattr(settings, "code_doc_anchors_reconcile_concurrency", limit)
    rows = [_stored("docs", f"doc://{i}.md") for i in range(4)]
    _stored_rows(monkeypatch, rows)
    active = peak = 0

    async def plan(row: Any, at: Any, wave: Any) -> Any:
        nonlocal active, peak
        active += 1
        peak = max(peak, active)
        await asyncio.sleep(0)
        active -= 1
        return _PLANNED

    monkeypatch.setattr(anchor_reconcile, "_plan", plan)
    wave = [_row(row.namespace, row.source_uri) for row in rows]
    assert await anchor_reconcile._wave(ORG, wave, AnchorPassResult()) == 4  # type: ignore[arg-type]
    assert len(written) == 4
    assert peak == limit


async def test_a_waves_plans_share_one_record_read_a_namespace_and_one_target_read(
    monkeypatch: pytest.MonkeyPatch, written: list[Any]
) -> None:
    """Fails when a re-parsed or deleted document's plan reads its own parse record, open
    marks or repository targets: a backfill would then cost three statements a document,
    not three a wave."""
    gone = datetime(2026, 11, 2, 9)
    rows = [_stored("docs", f"doc://{i}.md") for i in range(4)]
    rows += [_stored("notes", "doc://a.md"), _stored("notes", "doc://gone.md", superseded_at=gone)]
    _stored_rows(monkeypatch, rows)
    record_reads: list[tuple[str, list[str]]] = []
    mark_reads: list[list[tuple[str, str]]] = []
    target_reads: list[tuple[str, ...]] = []
    shared: set[int] = set()

    async def records(org: str, ns: str, uris: list[str]) -> dict[str, Any]:
        record_reads.append((ns, sorted(uris)))
        return {}

    async def open_marks(org: str, docs: list[tuple[str, str]]) -> dict[Any, Any]:
        mark_reads.append(sorted(docs))
        return {}

    async def targets(org: str, repo_ids: Any) -> dict[str, Any]:
        target_reads.append(tuple(repo_ids))
        return {}

    async def plan_revision(row: Any, *, wave: anchoring.WaveReads, **_: Any) -> Any:
        await wave.targets(row.org, ("r1",))  # as the plan reads its scope's targets
        shared.add(id(wave))
        return _PLANNED

    async def delete_plan(*_: Any, wave: anchoring.WaveReads, **__: Any) -> Any:
        shared.add(id(wave))
        return _PLANNED

    monkeypatch.setattr(document_parses, "records", records)
    monkeypatch.setattr(document_marks, "open_of_documents", open_marks)
    monkeypatch.setattr(anchoring, "anchor_targets", targets)
    monkeypatch.setattr(anchoring, "plan_revision", plan_revision)
    monkeypatch.setattr(anchoring, "delete_plan", delete_plan)
    result = AnchorPassResult()
    wave = [_row(r.namespace, r.source_uri) for r in rows]
    assert await anchor_reconcile._wave(ORG, wave, result) == 5  # type: ignore[arg-type]
    assert (len(written), result.gone, len(shared)) == (6, 1, 1)
    assert sorted(record_reads) == [
        ("docs", [f"doc://{i}.md" for i in range(4)]),
        ("notes", ["doc://a.md", "doc://gone.md"]),
    ]
    assert mark_reads == [sorted((r.namespace, r.source_uri) for r in rows)]
    assert target_reads == [("r1",)]


def test_the_reconcile_closes_a_text_change_through_the_worker(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A text change no write's effects saw closes its parts in its writer's name, with
    channel `worker`."""
    seen: dict[str, Any] = {}

    async def plan(row: Any, **kw: Any) -> str:
        seen.update(kw)
        return "plan"

    monkeypatch.setattr(anchoring, "plan_revision", plan)
    row = DocumentRow(
        org=ORG,
        namespace="docs",
        source_uri="doc://a.md",
        doc_id="d",
        content="# A\n",
        version=1,
        ingested_at=datetime(2026, 11, 2),
        actor="human:ada",
        revision=4,
    )
    at = datetime(2026, 11, 2)
    assert asyncio.run(anchor_reconcile._plan(row, at, anchoring.WaveReads({}, {}))) == "plan"
    close = seen["close"]
    assert (close.by, close.by_kind, close.channel, close.revision) == (
        "human:ada",
        "person",
        "worker",
        4,
    )


def _deleted_row() -> Any:
    from server.knowledge.store.documents import DocumentRow

    return DocumentRow(
        org=ORG,
        namespace="docs",
        source_uri="doc://gone.md",
        doc_id="d",
        content="# Gone\n",
        version=2,
        ingested_at=datetime(2026, 11, 2),
        actor="agent:bot",
        revision=3,
        superseded_at=datetime(2026, 11, 2, 9),
    )


def test_a_deleted_document_is_planned_as_its_last_writers_delete_through_the_worker(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A delete no write's effects saw (an N-1 delete, a crash) is planned in its last
    writer's name, with channel `worker`."""
    seen: dict[str, Any] = {}

    async def delete_plan(org: str, ns: str, uri: str, **kw: Any) -> str:
        seen.update(kw, address=(org, ns, uri))
        return "plan"

    monkeypatch.setattr(anchoring, "delete_plan", delete_plan)
    at = datetime(2026, 11, 2, 10)
    assert (
        asyncio.run(anchor_reconcile._plan(_deleted_row(), at, anchoring.WaveReads({}, {})))
        == "plan"
    )
    assert seen["address"] == (ORG, "docs", "doc://gone.md")
    assert (seen["writer"], seen["at"], seen["channel"]) == ("agent:bot", at, "worker")


async def test_rows_pick_a_live_document_behind_and_a_deleted_one_whose_record_lives(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    def rec(uri: str, **kw: Any) -> dict[str, Any]:
        return {
            "namespace": "docs",
            "source_uri": uri,
            "content_sha256": "h",
            "doc_version": 1,
            "revision": 1,
            "parse_version": anchor_reconcile.anchor_grammar.PARSE_VERSION,
            "rules_digest": "",
            "inputs_sha256": anchor_reconcile.anchor_grammar.row_inputs([], 0, ""),
            "repo_ids": [],
            "scope_via": "none",
            "scope_ref": "",
            "tombstoned_at": None,
        } | kw

    current = {
        ("docs", "doc://same.md"): rec("doc://same.md"),
        ("docs", "doc://edited.md"): rec("doc://edited.md", content_sha256="old"),
        ("docs", "doc://gone.md"): rec("doc://gone.md"),
        ("docs", "doc://closed.md"): rec("doc://closed.md", tombstoned_at=datetime(2026, 11, 1)),
    }

    async def currency(org: str, keys: Any, **_: Any) -> dict[Any, Any]:
        return current

    async def rules_now(org: str, namespace: str, repo_ids: Any) -> Any:
        return SimpleNamespace(digest=lambda: "")

    waves: list[list[str]] = []

    async def wave(org: str, docs: Any, result: Any) -> int:
        waves.append([d["source_uri"] for d in docs])
        return len(docs)

    monkeypatch.setattr(document_parses, "currency", currency)
    monkeypatch.setattr(anchor_reconcile.anchoring, "rules_now", rules_now)
    monkeypatch.setattr(anchor_reconcile, "_wave", wave)

    def doc(uri: str, deleted: bool = False) -> dict[str, Any]:
        gone = datetime(2026, 11, 2) if deleted else None
        return _row("docs", uri) | {
            "version": 1,
            "content_sha256": "h",
            "tags": [],
            "auto_anchors_off": 0,
            "hidden_json": "",
            "superseded_at": gone,
        }

    rows = [
        doc("doc://closed.md", deleted=True),
        doc("doc://edited.md"),
        doc("doc://gone.md", deleted=True),
        doc("doc://new.md"),
        doc("doc://same.md"),
    ]
    await anchor_reconcile._reconcile_rows(ORG, rows, AnchorPassResult())  # type: ignore[arg-type]
    assert waves == [["doc://edited.md", "doc://gone.md", "doc://new.md"]]


async def test_a_loom_repo_name_configured_later_is_rescoped(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A record scoped by a `loom-repo:` name no repository held at its parse is behind
    once the registry holds the name; an unread registry fails the read, never reads as
    an unknown name."""
    from server.code.domain.index.repos import RegistryUnread

    known: dict[str, str] = {}

    def frontmatter_repo_id(org: str, ref: str) -> str:
        if "unread" in known:
            raise RegistryUnread("not read yet")
        return known.get(ref, "")

    async def rules_now(org: str, namespace: str, repo_ids: Any) -> Any:
        return SimpleNamespace(digest=lambda: "")

    monkeypatch.setattr(anchor_reconcile.anchoring, "frontmatter_repo_id", frontmatter_repo_id)
    monkeypatch.setattr(anchor_reconcile.anchoring, "rules_now", rules_now)
    cur: Any = {
        "content_sha256": "h",
        "doc_version": 1,
        "parse_version": anchor_reconcile.anchor_grammar.PARSE_VERSION,
        "rules_digest": "",
        "inputs_sha256": anchor_reconcile.anchor_grammar.row_inputs([], 0, ""),
        "repo_ids": [],
        "scope_via": "frontmatter",
        "scope_ref": "acme/widgets",
        "tombstoned_at": None,
    }
    doc: Any = {
        "namespace": "docs",
        "content_sha256": "h",
        "version": 1,
        "tags": [],
        "auto_anchors_off": 0,
        "hidden_json": "",
    }
    rules = anchor_reconcile._Rules(ORG)
    assert await anchor_reconcile.needs(ORG, cur, doc, rules) is False
    known["acme/widgets"] = "0123456789"
    assert await anchor_reconcile.needs(ORG, cur, doc, rules) is True
    assert (
        await anchor_reconcile.needs(ORG, cur | {"repo_ids": ["0123456789"]}, doc, rules) is False
    )
    known["unread"] = ""
    with pytest.raises(RegistryUnread):
        await anchor_reconcile.needs(ORG, cur, doc, rules)


async def test_the_probe_repairs_a_write_a_crash_cut_while_the_org_rests(
    world: dict[str, Any], monkeypatch: pytest.MonkeyPatch
) -> None:
    """A resting org's probe reads the documents written past its watermark and re-parses
    those behind; it runs again only PROBE_EVERY_S later."""
    written = [("docs", "doc://older.md", 7), ("docs", "doc://crashed.md", 8)]
    asked: list[int] = []

    async def written_since(org: str, version: int, *, limit: int, **_: Any) -> list[Any]:
        asked.append(version)
        return [w for w in written if w[2] > version]

    async def rows(org: str, ks: Any, **_: Any) -> list[dict[str, Any]]:
        return [_row(ns, uri) for ns, uri in ks]

    monkeypatch.setattr(documents, "written_since", written_since)
    monkeypatch.setattr(documents, "reconcile_rows", rows)
    await anchor_reconcile.reconcile_cursor(ORG).write(
        {
            "after": None,
            "reconciled_at": "2026-11-01T00:00:00.000+00:00",
            "rest_until": "2999-01-01T00:00:00.000+00:00",
        }
    )
    # as the cycle that ended wrote it: the older document was written before it started
    await code.set_link_cursor(
        f"watermark/{ORG}",
        json.dumps({"version": 7, "probed_at": "2026-11-01T00:00:00.000+00:00"}),
        namespace="code_doc_anchors",
    )
    assert await anchor_reconcile._org(ORG, AnchorPassResult(), until=float("inf")) is False
    await anchor_reconcile._org(ORG, AnchorPassResult(), until=float("inf"))
    assert world["reparsed"] == [[("docs", "doc://crashed.md")]]
    assert world["pages"] == []  # a resting org pages nothing
    assert asked == [7]
    mark = json.loads(world["cursors"].values[f"watermark/{ORG}"])
    assert mark["version"] > 8 and mark["probed_at"] > "2026-11-01"


async def test_focus_names_only_live_documents_with_live_only(
    world: dict[str, Any], monkeypatch: pytest.MonkeyPatch
) -> None:
    heads_read: list[str] = []

    async def heads(org: str, ns: str, uris: list[str], **_: Any) -> dict[str, Any]:
        heads_read.append(ns)
        return {u: object() for u in uris if "live" in u}

    monkeypatch.setattr(documents, "document_heads", heads)
    keys = [("docs", "doc://live-1.md"), ("docs", "doc://erased.md"), ("notes", "doc://live-2.md")]
    await anchor_reconcile.focus(ORG, documents=keys, live_only=True)
    (item,) = (await code.worker_cursors(f"focus/{ORG}/d/", namespace="code_doc_anchors")).values()
    assert json.loads(item) == {"docs": [["docs", "doc://live-1.md"], ["notes", "doc://live-2.md"]]}
    assert sorted(heads_read) == ["docs", "notes"]  # one heads read per namespace


async def test_focus_writes_nothing_with_the_worker_off(
    world: dict[str, Any], monkeypatch: pytest.MonkeyPatch
) -> None:
    """With the worker off nothing reads a focus item, so none is written: the reconcile's
    cycles parse what is behind once it is on."""
    monkeypatch.setattr(settings, "code_doc_anchors_enabled", False)
    await anchor_reconcile.focus(ORG, documents=[("docs", "doc://a.md")])
    assert world["cursors"].values == {}


NS = "docs"
OLD, PAGE = (NS, "kb/old.md"), (NS, "kb/new.md")
FM_LINKS = (("replaces", "kb/old.md"), ("supersedes", "knowledge:team/kb/faq.md"))


def _page() -> Any:
    from server.knowledge.store.documents import DocumentRow

    return DocumentRow(
        org=ORG,
        namespace=NS,
        source_uri=PAGE[1],
        doc_id="d",
        content="---\nreplaces: kb/old.md\n---\n# New\n",
        version=2,
        ingested_at=datetime(2026, 11, 2),
        actor="human:ada",
        revision=2,
    )


def _reparsed(fm_links: Any) -> Any:
    """A re-parse of a record an older parse version wrote: no link in it."""
    from server.knowledge.app.anchoring import AnchorOutcome, RevisionPlan

    parse = {"namespace": NS, "source_uri": PAGE[1], "link_warnings": "[]"}
    return RevisionPlan(
        NS,
        PAGE[1],
        anchors=[],
        parse=parse,  # type: ignore[arg-type]
        outcome=AnchorOutcome(),
        fm_links=fm_links,
        previous_fm_links=(),
        older_record=True,
    )


@pytest.fixture
def wave_world(monkeypatch: pytest.MonkeyPatch) -> dict[str, Any]:
    """`_wave` over one held document with an empty links table, no parse record or open
    mark, and a live `kb/old.md`, as a worker parses it (no caller): what it writes and
    the effects it runs, kept."""
    from server.knowledge.app import link_effects, link_targets
    from server.knowledge.domain.document_links import TargetHead
    from server.knowledge.store import document_links

    state: dict[str, Any] = {"row": _page(), "plan": _reparsed(FM_LINKS), "waves": []}
    state["effects"] = []

    @contextlib.asynccontextmanager
    async def claimed_wave(org: str, keys: Any) -> Any:
        yield sorted(keys)

    async def get_many_by_uris(org: str, ns: str, uris: Any, **_: Any) -> list[Any]:
        return [state["row"]]

    async def plan(row: Any, at: Any, wave: Any) -> Any:
        return state["plan"]

    async def none(*_a: Any, **_k: Any) -> list[Any]:
        return []

    async def nothing(*_a: Any, **_k: Any) -> dict[Any, Any]:
        return {}

    async def heads(org: str, targets: Any) -> dict[Any, TargetHead]:
        return {t: TargetHead(4, "o4", "-", False) for t in targets if t == OLD}

    async def served(org: str, targets: Any) -> set[Any]:
        return set(targets)

    async def write_plans(plans: Any, *, links: Any = None) -> None:
        state["waves"].append(SimpleNamespace(links=links.links, parses=[p.parse for p in plans]))

    async def write_effects(org: str, effects: Any, *, actor: str) -> Any:
        state["effects"].append((dict(effects), actor))
        return link_effects.EffectsResult(closed=3)

    monkeypatch.setattr(mark_writes, "claimed_wave", claimed_wave)
    monkeypatch.setattr(documents, "get_many_by_uris", get_many_by_uris)
    monkeypatch.setattr(document_parses, "records", nothing)
    monkeypatch.setattr(document_marks, "open_of_documents", nothing)
    monkeypatch.setattr(anchor_reconcile, "_plan", plan)
    monkeypatch.setattr(document_links, "of_documents", none)
    monkeypatch.setattr(link_targets, "heads", heads)
    monkeypatch.setattr(link_targets, "_not_withheld", served)
    monkeypatch.setattr(anchoring, "write_plans", write_plans)
    monkeypatch.setattr(link_effects, "write_effects", write_effects)
    return state


async def test_a_reparse_links_the_frontmatter_replaces_of_a_document_written_before(
    wave_world: dict[str, Any],
) -> None:
    """The reconcile's re-parse makes the edges a record parsed before frontmatter links
    never got, with its parse record, in the writer's name through the worker; the marks
    of the replaced document close in their own claim waves; another namespace's entry is
    never linked by a worker, only warned."""
    from server.knowledge.app.link_effects import CloseReplaced

    result = AnchorPassResult()
    assert await anchor_reconcile._wave(ORG, [_row(*PAGE)], result) == 1  # type: ignore[list-item]
    (wave,) = wave_world["waves"]
    (edge,) = wave.links
    assert (edge["kind"], edge["declared_by"], edge["target_uri"]) == (
        "replaces",
        "frontmatter",
        OLD[1],
    )
    assert edge["actor"] == "human:ada" and edge["tombstoned_at"] is None
    (record,) = wave.parses
    ((code, key, detail),) = [
        (w["code"], w["key"], w["detail"]) for w in json.loads(record["link_warnings"])
    ]
    assert (code, key, detail) == ("replaces_unknown", "supersedes", "unverified")
    ((effects, actor),) = wave_world["effects"]
    ((close,),) = [effects[OLD]]
    assert isinstance(close, CloseReplaced) and close.edge_id == edge["edge_id"]
    assert (close.close.how, close.close.by, close.close.channel) == (
        "replaced",
        "human:ada",
        "worker",
    )
    assert actor == anchor_reconcile.marks.WORKER_ACTOR
    assert (result.reparsed, result.replaced_closed, result.errors) == (1, 3, [])


async def test_a_reparse_ends_the_frontmatter_link_an_older_builds_edit_dropped(
    wave_world: dict[str, Any], monkeypatch: pytest.MonkeyPatch
) -> None:
    """The page links `kb/old.md` from its frontmatter; an older build's edit dropped the
    key and recorded no link. The re-parse reads the page's edges and ends that one."""
    from server.knowledge.domain.document_links import target_key
    from server.knowledge.store import document_links

    edge = document_links.link_row(
        org=ORG,
        namespace=NS,
        source_uri=PAGE[1],
        kind="replaces",
        edge_id="r1",
        declared_by="frontmatter",
        target_namespace=NS,
        target_uri=OLD[1],
        target_key=target_key(ORG, *OLD),
    )

    async def of_documents(org: str, docs: Any, **_: Any) -> list[Any]:
        return [edge]

    monkeypatch.setattr(document_links, "of_documents", of_documents)
    wave_world["plan"] = _reparsed(())
    result = AnchorPassResult()
    assert await anchor_reconcile._wave(ORG, [_row(*PAGE)], result) == 1  # type: ignore[list-item]
    ((ended,),) = [w.links for w in wave_world["waves"]]
    assert (ended["edge_id"], ended["actor"]) == ("r1", "human:ada")
    assert ended["tombstoned_at"] is not None and wave_world["effects"] == []


async def test_a_failed_links_plan_leaves_the_records_behind(
    wave_world: dict[str, Any], monkeypatch: pytest.MonkeyPatch
) -> None:
    async def broken(*_a: Any, **_k: Any) -> None:
        raise RuntimeError("links table unread")

    monkeypatch.setattr(anchor_reconcile.link_effects, "plan_links", broken)
    result = AnchorPassResult()
    assert await anchor_reconcile._wave(ORG, [_row(*PAGE)], result) == 0  # type: ignore[list-item]
    assert wave_world["waves"] == [] and wave_world["effects"] == []
    assert (result.reparsed, result.errors) == (
        0,
        [f"reconcile {ORG} links: RuntimeError"],
    )


async def test_a_failed_close_of_the_replaced_marks_keeps_the_waves_counts(
    wave_world: dict[str, Any], monkeypatch: pytest.MonkeyPatch
) -> None:
    async def broken(*_a: Any, **_k: Any) -> None:
        raise RuntimeError("claims unavailable")

    monkeypatch.setattr(anchor_reconcile.link_effects, "write_effects", broken)
    result = AnchorPassResult()
    assert await anchor_reconcile._wave(ORG, [_row(*PAGE)], result) == 1  # type: ignore[list-item]
    assert len(wave_world["waves"]) == 1
    assert (result.reparsed, result.replaced_closed) == (1, 0)
    assert result.errors == [f"reconcile {ORG} replaced: RuntimeError"]
