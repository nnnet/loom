"""Decision marks and `rests_on` links on a live server whose build reads them and writes
neither, from rows as a later build writes them: a stale list narrowed by cause and a list
of the documents resting on one decision; every read of a marked document answers; a
revision that removes the whole `decisions` key ends the document's `rests_on` edges and
closes its decision parts; the tombstone purge and both erasures reach `rests_on` rows.

A defect these fail on: a `cause` filter that keeps another cause's marks, a `rests_on`
filter that lists a document resting on another decision, a read that refuses a
`decision` cause or a `decision` part, a revision that leaves a `rests_on` edge live for a
document that no longer names a decision, and a keyed statement whose bound enum type
cannot hold `rests_on` (a purge or an erasure that fails or leaves the row).

Skips without LOOM_BASE_URL and LOOM_CH_HOST.
"""

from __future__ import annotations

import sys
import uuid
from collections.abc import Callable
from datetime import timedelta
from pathlib import Path
from typing import Any

import httpx
import pytest

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))

from server.core.datetimes import naive_utc_now_ms  # noqa: E402
from server.core.tombstone_purge import TOMBSTONE_DAYS  # noqa: E402
from server.erasure.store import steps_living_documents as living_steps  # noqa: E402
from server.knowledge.app import mark_writes  # noqa: E402
from server.knowledge.app.mark_writes import MarkWrites, WavePlan  # noqa: E402
from server.knowledge.domain import anchor_grammar as grammar  # noqa: E402
from server.knowledge.domain import marks  # noqa: E402
from server.knowledge.domain.document_links import target_key  # noqa: E402
from server.knowledge.domain.mark_notes import TEMPLATES  # noqa: E402
from server.knowledge.domain.marks import PartChange  # noqa: E402
from server.knowledge.domain.sections import DOCUMENT_KEY  # noqa: E402
from server.knowledge.store import document_links, document_parses, document_purge  # noqa: E402
from server.knowledge.store.document_marks import DocIdentity  # noqa: E402
from tests.integration._in_process import run  # noqa: E402
from tests.integration._resources import unique_org  # noqa: E402

S, T = "kb/retries.md", "kb/billing.md"
S_TEXT = "# Retries\n\nA failed charge is retried three times, an hour apart.\n"
T_TEXT = "# Billing\n\nInvoices go out on the first of the month.\n"
D, D2 = "decision:" + "a" * 16, "decision:" + "b" * 16
ACTOR = "human:ada@example.com"


class _Loom:
    """One org, a namespace of documents and one of decisions, written as a person."""

    def __init__(self, url: str, mint: Callable[..., str]) -> None:
        self.url, self.org = url, unique_org("rests-on")
        self.ns = f"ro-{uuid.uuid4().hex[:8]}"
        self.dns = f"ro-team-{uuid.uuid4().hex[:6]}"
        self.token = mint(
            org=self.org,
            namespaces=[self.ns],
            roles=["writer"],
            subject="ada@example.com",
            is_service_account=False,
        )

    def post(self, op: str, body: dict[str, Any], *, status: int = 200) -> dict[str, Any]:
        r = httpx.post(
            f"{self.url}/v1/{op}",
            json={"org": self.org, "namespace": self.ns, **body},
            headers={"Authorization": f"Bearer {self.token}"},
            timeout=120,
        )
        assert r.status_code == status, f"{op}: {r.status_code} {r.text}"
        return r.json()

    def write(self, uri: str, text: str) -> dict[str, Any]:
        return self.post("knowledge.upsert", {"source_uri": uri, "content": text})

    def listed(self, **fields: Any) -> list[str]:
        rows = self.post("knowledge.list", {"limit": 50, **fields})["rows"]
        return sorted(r["source_uri"] for r in rows)

    def address(self, key: str) -> str:
        return f"{self.dns}/{key}"


@pytest.fixture
def loom(control_plane_url: str, mint_test_token: Callable[..., str]) -> _Loom:
    return _Loom(control_plane_url, mint_test_token)


def _identity(ch: Any, loom: _Loom, uri: str) -> DocIdentity:
    (row,) = ch.query(
        "SELECT agent, user_id, session_id FROM loom.documents FINAL WHERE org = {o:String}"
        " AND namespace = {n:String} AND source_uri = {u:String} AND superseded_at IS NULL",
        parameters={"o": loom.org, "n": loom.ns, "u": uri},
    ).result_rows
    return DocIdentity(*row)


def _part(loom: _Loom, key: str) -> PartChange:
    return PartChange(
        key=loom.address(key),
        kind="decision",
        channel="frontmatter",
        declared="",
        state="revised",
        change_kind="revised",
        commit="",
        author="",
        place=None,
        was=None,
        revision_used=1,
        revision_now=2,
        changed_at=marks.iso(naive_utc_now_ms()),
    )


def _code_part() -> PartChange:
    return PartChange(
        key="file:src/billing.py",
        kind="file",
        channel="frontmatter",
        declared="src/billing.py",
        state="changed",
        change_kind="body",
        commit="c" * 40,
        author="ada",
        place=None,
        was=None,
        repo_id="0123456789",
        code_namespace="acme-billing",
    )


def _mark(loom: _Loom, uri: str, cause: marks.Cause, part: PartChange) -> marks.Mark:
    out = marks.raise_parts(
        None,
        [part],
        namespace=loom.ns,
        source_uri=uri,
        cause=cause,
        section_key=DOCUMENT_KEY,
        section_path=(),
        section_sha256="",
        at=naive_utc_now_ms(),
        mark_id=marks.episode_id(
            loom.org, loom.ns, uri, DOCUMENT_KEY, cause, marks.opened_by(part)
        ),
    )
    assert out is not None
    return out


def _edge(org: str, ns: str, uri: str, dns: str, key: str, **over: Any) -> document_links.LinkRow:
    fields: dict[str, Any] = {
        "org": org,
        "namespace": ns,
        "source_uri": uri,
        "kind": "rests_on",
        "edge_id": str(uuid.uuid4()),
        "declared_by": "frontmatter",
        "target_namespace": dns,
        "target_uri": key,
        "target_key": target_key(org, dns, key),
        "target_user_id": "-",
        "target_revision": 1,
        "target_sha256": "0" * 64,
        "target_revision_now": 2,
    }
    return document_links.link_row(**(fields | over))


async def _seed(loom: _Loom, by_uri: dict[str, DocIdentity], *rows: Any) -> None:
    """Writes each (uri, mark) as a new open mark and each edge, as a later build would."""
    written = MarkWrites()
    for row in rows:
        if isinstance(row, tuple):
            uri, mark = row
            written.add(loom.org, by_uri[uri], before=None, after=mark, actor=ACTOR)
    await mark_writes.write_wave(WavePlan(marks=written), at=naive_utc_now_ms())
    await document_links.insert([r for r in rows if not isinstance(r, tuple)])


def _live_rests_on(ch: Any, loom: _Loom, uri: str) -> int:
    return int(
        ch.query(
            "SELECT count() FROM loom.document_links FINAL WHERE org = {o:String}"
            " AND namespace = {n:String} AND source_uri = {u:String} AND kind = 'rests_on'"
            " AND tombstoned_at IS NULL",
            parameters={"o": loom.org, "n": loom.ns, "u": uri},
        ).result_rows[0][0]
    )


def _marked(loom: _Loom, ch: Any) -> None:
    """S rests on D2 and holds a decision mark for it; T holds a code mark."""
    loom.write(S, S_TEXT)
    loom.write(T, T_TEXT)
    ids = {uri: _identity(ch, loom, uri) for uri in (S, T)}
    edge = _edge(loom.org, loom.ns, S, loom.dns, D2)
    decision = (S, _mark(loom, S, "decision", _part(loom, D2)))
    code = (T, _mark(loom, T, "code", _code_part()))
    run(lambda: _seed(loom, ids, decision, code, edge))


def test_list_filters_by_cause_and_rests_on(loom: _Loom, ch_client: Any) -> None:
    _marked(loom, ch_client)
    assert loom.listed(stale=True, cause="decision") == [S]
    assert loom.listed(stale=True, cause="code") == [T]
    assert loom.listed(stale=True) == sorted([S, T])
    assert loom.listed(rests_on=loom.address(D2)) == [S]
    assert loom.listed(rests_on=f"memory:{loom.address(D2)}") == [S]
    assert loom.listed(rests_on=loom.address(D)) == []
    refused = loom.post("knowledge.list", {"cause": "decision"}, status=422)
    assert refused["detail"]["reason"] == "cause_needs_stale"


def test_reader_build_serves_decision_rows_while_nothing_writes_them(
    loom: _Loom, ch_client: Any
) -> None:
    _marked(loom, ch_client)
    (mark,) = loom.post("knowledge.get", {"source_uri": S})["stale_sections"]
    assert (mark["cause"], mark["trust"], mark["section"]) == ("decision", "possibly_stale", "")
    assert [p["kind"] for p in mark["parts"]] == ["decision"]
    # the reader's scope is not read here: the change is named to no one
    assert mark["change_readable"] is False and mark["parts"][0].get("change_kind", "") == ""
    assert mark["cannot_check_note"] == TEMPLATES["cannot_check.decision"]
    (row,) = loom.post("knowledge.list", {"stale": True, "cause": "decision"})["rows"]
    assert [m["cause"] for m in row["marks"]] == ["decision"]
    (doc,) = loom.post("knowledge.inspect", {"source_uri": S})["listed"]
    assert [m["cause"] for m in doc["stale_history"]] == ["decision"]
    hits = loom.post("knowledge.search", {"query": "failed charge retried an hour apart"})
    assert S in {h["source_uri"] for h in hits["results"]}


def test_a_revision_here_that_removes_decisions_leaves_no_live_edge(
    loom: _Loom, ch_client: Any
) -> None:
    """Rows as the build that links decisions writes them (a version-7 record holding a
    `decisions` pair, the edge, the mark), then a revision through this build."""
    loom.write(S, f"---\ndecisions:\n  - {loom.address(D)}\n---\n{S_TEXT}")
    ids = {S: _identity(ch_client, loom, S)}

    async def later_build() -> None:
        rec = (await document_parses.records(loom.org, loom.ns, [S]))[S]
        names = [s for s in rec["properties_skipped"] if not s.startswith("decisions:")]
        pairs = [*rec["fm_links"], ("decisions", loom.address(D))]
        newer = rec | {
            "parse_version": 7,
            "properties_skipped": names,
            "fm_links": pairs,
            "version": rec["version"] + 1,
        }
        await document_parses.insert([newer])
        mark = (S, _mark(loom, S, "decision", _part(loom, D)))
        await _seed(loom, ids, mark, _edge(loom.org, loom.ns, S, loom.dns, D))

    run(later_build)
    assert _live_rests_on(ch_client, loom, S) == 1
    out = loom.write(S, S_TEXT)
    assert [m["cause"] for m in out["marks_cleared"]] == ["decision"]
    assert _live_rests_on(ch_client, loom, S) == 0
    (doc,) = loom.post("knowledge.inspect", {"source_uri": S})["listed"]
    (episode,) = doc["stale_history"]
    assert episode["closed"]["how"] == "decision_dropped"
    rec = run(lambda: document_parses.records(loom.org, loom.ns, [S]))[S]
    assert rec["parse_version"] == grammar.PARSE_VERSION
    assert not grammar.names_decisions(rec["properties"], rec["properties_skipped"])
    assert all(kind != "decisions" for kind, _ in rec["fm_links"])


def _rows(ch: Any, table: str, where: str, params: dict[str, Any]) -> int:
    return int(
        ch.query(f"SELECT count() FROM {table} WHERE {where}", parameters=params).result_rows[0][0]
    )


def test_purge_and_erasure_match_rests_on_edges(ch_client: Any) -> None:
    org = unique_org("rests-on-erase")
    ns, dns, gone = f"ro-{uuid.uuid4().hex[:8]}", f"ro-team-{uuid.uuid4().hex[:6]}", "u-gone"
    old = naive_utc_now_ms() - timedelta(days=TOMBSTONE_DAYS + 1)
    ended = _edge(org, ns, "kb/old.md", dns, D, tombstoned_at=old)
    erased_ns = _edge(org, ns, "kb/team.md", dns, D2)
    user_edge = _edge(org, ns, "kb/mine.md", f"{dns}-u", D, target_user_id=gone)
    # an ended version of the user's edge: a keyed delete binds its kind too
    user_ended = document_links.link_row(user_edge, tombstoned_at=naive_utc_now_ms())

    async def scenario() -> tuple[int, int]:
        await document_links.insert([ended, erased_ns, user_edge])
        await document_links.insert([user_ended])
        purged = 0
        for table in (document_links.TABLE, document_links.TARGETS_TABLE):
            after, n = await document_purge.purge_page(org, table, None)
            assert after is None
            purged += n
        await living_steps.delete_by_namespace(org, dns)
        n, _ = await living_steps.delete_by_user(org, [gone])
        return purged, n

    purged, by_user = run(scenario)
    assert purged == 2 and by_user >= 2
    params = {"o": org, "ns": ns}
    for table in (document_links.TABLE, document_links.TARGETS_TABLE):
        assert _rows(ch_client, table, "org = {o:String} AND namespace = {ns:String}", params) == 0
