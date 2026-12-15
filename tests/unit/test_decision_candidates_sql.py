"""The decision cascade's candidate statement (`decision_sources.candidates`) on
clickhouse-local against the real `loom.decision_sources`, `loom.documents`,
`loom.memory` and `loom.document_removals`: each arm selects a key with work and only
such a key, so a settled namespace selects nothing; a deferred privacy record selects
nothing; an earlier incarnation's edge is selected only through the privacy mark; fresh
keys come first and the rest in an order the rotation re-seeds.

A defect these fail on: an arm that reselects a key the cascade settled (every pass
then rereads it, and a namespace stays behind for good), one that never selects a key
with work, a privacy join that matches another document's record or a deferred one, and
an earlier edge read as an own one. Skips without the `clickhouse` binary."""

from __future__ import annotations

import pytest

from server.knowledge.app.removal_audit import address_sha256
from server.memory.store import decision_sources
from tests.unit.clickhouse_local import CLICKHOUSE, LocalCH, ddl

pytestmark = pytest.mark.skipif(CLICKHOUSE is None, reason="clickhouse binary not installed")

ORG, NS, DNS = "o", "ns", "docs"
VERSION = 7  # every head's version unless a case names another
TABLES = (ddl("decision_sources"), ddl("documents"), ddl("memory"), ddl("document_removals"))


def _id(n: int) -> str:
    return f"00000000-0000-0000-0000-{n:012d}"


M1, M2 = _id(1), _id(2)  # an earlier incarnation's row, and the key's current row
DOC, OLD_DOC = _id(101), _id(102)  # a document's current doc_id, and an older one's


def edge(
    key: str,
    uri: str,
    state: str,
    *,
    memory_id: str = M2,
    cause: str = "",
    kept_by: str = "",
    jv: int = VERSION,
    age_days: int = 0,
) -> str:
    return (
        "INSERT INTO loom.decision_sources (org, namespace, agent, memory_key, doc_namespace,"
        " source_uri, memory_id, origin, item_type, state, cause, kept_by, judged_version,"
        " changed_at, version) VALUES"
        f" ('{ORG}', '{NS}', 'loom-decisions', '{key}', '{DNS}', '{uri}', '{memory_id}',"
        f" 'document', 'other_document', '{state}', '{cause}', '{kept_by}', {jv},"
        f" now64(3) - INTERVAL {age_days} DAY, 1)"
    )


def head(
    key: str,
    *,
    memory_id: str = M2,
    status: str = "active",
    tombstoned: bool = False,
    version: int = VERSION,
) -> str:
    return (
        "INSERT INTO loom.memory (org, namespace, agent, user_id, session_id, memory_key,"
        " memory_type, value, version, memory_id, status, tombstoned_at) VALUES"
        f" ('{ORG}', '{NS}', 'loom-decisions', '-', '-', '{key}', 'decision', 'Decided.',"
        f" {version}, '{memory_id}', '{status}', {'now()' if tombstoned else 'NULL'})"
    )


def doc(uri: str, *, gone: bool = False, doc_id: str = DOC) -> str:
    return (
        "INSERT INTO loom.documents (org, namespace, source_uri, content, tags, version,"
        f" superseded_at, doc_id) VALUES ('{ORG}', '{DNS}', '{uri}', 'text', [], 1,"
        f" {'now()' if gone else 'NULL'}, '{doc_id}')"
    )


def removal(uri: str, *, state: str = "removed", doc_id: str = DOC, n: int = 1) -> str:
    return (
        "INSERT INTO loom.document_removals (org, namespace, address_sha256, removal_id,"
        " source_uri, doc_id, kind, cause, state, item_type, version) VALUES"
        f" ('{ORG}', '{DNS}', '{address_sha256(uri)}', 'r{n}-{uri}', '{uri}', '{doc_id}',"
        f" 'privacy', 'retention', '{state}', 'other_document', {n})"
    )


async def _selected(*rows: str, limit: int = 2001, rotation: int = 0) -> list[str]:
    got = await decision_sources.candidates(
        ORG, NS, [DNS], limit, rotation=rotation, ch=LocalCH(*TABLES, *rows)
    )
    return [c.memory_key for c in got]


async def test_a_settled_namespace_selects_only_the_key_with_work() -> None:
    """2,001 kept edges of pinned rows judged at their version, documents gone, and 500
    live edges of superseded rows judged at theirs: none has work. A row the cascade
    retired whose document is back within 14 days has (R3)."""
    kept = (
        "INSERT INTO loom.decision_sources (org, namespace, agent, memory_key, doc_namespace,"
        " source_uri, memory_id, origin, item_type, state, cause, kept_by, judged_version,"
        " version) SELECT 'o', 'ns', 'loom-decisions', concat('k', toString(number)), 'docs',"
        f" concat('k', toString(number), '.md'), '{M2}', 'document', 'other_document', 'kept',"
        f" 'deleted', 'pinned', {VERSION}, 1 FROM numbers(2001)"
    )
    kept_heads = (
        "INSERT INTO loom.memory (org, namespace, agent, user_id, session_id, memory_key,"
        " memory_type, value, version, memory_id, pinned) SELECT 'o', 'ns', 'loom-decisions',"
        f" '-', '-', concat('k', toString(number)), 'decision', 'Decided.', {VERSION}, '{M2}', 1"
        " FROM numbers(2001)"
    )
    kept_docs = (
        "INSERT INTO loom.documents (org, namespace, source_uri, content, tags, version,"
        " superseded_at) SELECT 'o', 'docs', concat('k', toString(number), '.md'), 'text', [],"
        " 1, now() FROM numbers(2001)"
    )
    standing = (
        "INSERT INTO loom.decision_sources (org, namespace, agent, memory_key, doc_namespace,"
        " source_uri, memory_id, origin, item_type, state, judged_version, version)"
        " SELECT 'o', 'ns', 'loom-decisions', concat('s', toString(number)), 'docs',"
        f" concat('s', toString(number), '.md'), '{M2}', 'document', 'other_document', 'live',"
        f" {VERSION}, 1 FROM numbers(500)"
    )
    standing_heads = (
        "INSERT INTO loom.memory (org, namespace, agent, user_id, session_id, memory_key,"
        " memory_type, value, version, memory_id, status) SELECT 'o', 'ns', 'loom-decisions',"
        f" '-', '-', concat('s', toString(number)), 'decision', 'Decided.', {VERSION}, '{M2}',"
        " 'superseded' FROM numbers(500)"
    )
    revive = [
        edge("revive", "r.md", "retired", cause="deleted", age_days=2),
        head("revive", tombstoned=True),
        doc("r.md"),
    ]
    rows = (kept, kept_heads, kept_docs, standing, standing_heads, *revive)
    assert await _selected(*rows) == ["revive"]


async def test_standing_rows_that_are_not_served_are_selected_until_judged() -> None:
    cases = {
        # (a) a live edge of a superseded row judged below its version, document gone
        "a": [
            edge("a", "a.md", "live", jv=3),
            head("a", status="superseded"),
            doc("a.md", gone=True),
        ],
        # (b) the same judged at its version
        "b": [edge("b", "b.md", "live"), head("b", status="superseded"), doc("b.md", gone=True)],
        # (c) (b) with a privacy record of the document's doc_id
        "c": [
            edge("c", "c.md", "live"),
            head("c", status="superseded"),
            doc("c.md", gone=True),
            removal("c.md"),
        ],
        # (d) a kept edge of a duplicate row, document removed for privacy
        "d": [
            edge("d", "d.md", "kept", cause="deleted", kept_by="pinned"),
            head("d", status="duplicate"),
            doc("d.md", gone=True),
            removal("d.md"),
        ],
        # (e) a live edge of a rejected row, judged, no privacy
        "e": [edge("e", "e.md", "live"), head("e", status="rejected"), doc("e.md", gone=True)],
        # (f) a retired edge of a superseded row, judged, document gone
        "f": [
            edge("f", "f.md", "retired", cause="deleted"),
            head("f", status="superseded"),
            doc("f.md", gone=True),
        ],
        # (g) a kept edge of a rejected row, judged, document live
        "g": [
            edge("g", "g.md", "kept", kept_by="pinned"),
            head("g", status="rejected"),
            doc("g.md"),
        ],
        # (h) a retired edge 2 days old of a rejected row, judged, document live
        "h": [
            edge("h", "h.md", "retired", cause="deleted", age_days=2),
            head("h", status="rejected"),
            doc("h.md"),
        ],
    }
    rows = [r for case in cases.values() for r in case]
    assert sorted(await _selected(*rows)) == ["a", "c", "d"]


async def test_a_deferred_privacy_record_selects_nothing_until_released() -> None:
    gone = [head("a", tombstoned=True), doc("a.md", gone=True)]
    deferred = [
        edge("a", "a.md", "retired", cause="deleted"),
        *gone,
        removal("a.md", state="deferred"),
        edge("b", "b.md", "refused"),
        head("b", status="rejected"),
        doc("b.md", gone=True),
        removal("b.md", state="deferred"),
    ]
    assert await _selected(*deferred) == []
    released = [*deferred, removal("a.md", state="removed", n=2)]
    assert await _selected(*released) == ["a"]


async def test_each_arm_selects_a_key_with_work_and_no_other() -> None:
    cases = {
        # kept: the row moved since it was judged
        "kept_moved": [
            edge("kept_moved", "1.md", "kept", cause="deleted", kept_by="pinned", jv=3),
            head("kept_moved"),
            doc("1.md", gone=True),
        ],
        # kept: its document is live again (R11)
        "kept_back": [
            edge("kept_back", "2.md", "kept", cause="deleted", kept_by="pinned"),
            head("kept_back"),
            doc("2.md"),
        ],
        # refused, document deleted restorably: R0 leaves it
        "refused_deleted": [
            edge("refused_deleted", "3.md", "refused"),
            head("refused_deleted", status="rejected"),
            doc("3.md", gone=True),
        ],
        # refused, a privacy record of its doc_id: R0 purges it
        "refused_privacy": [
            edge("refused_privacy", "4.md", "refused"),
            head("refused_privacy", status="rejected"),
            doc("4.md", gone=True),
            removal("4.md"),
        ],
        # retired, a privacy record of its doc_id (R3p)
        "retired_privacy": [
            edge("retired_privacy", "5.md", "retired", cause="deleted"),
            head("retired_privacy", tombstoned=True),
            doc("5.md", gone=True),
            removal("5.md"),
        ],
        # retired, a privacy record of an older document at the address
        "retired_older": [
            edge("retired_older", "6.md", "retired", cause="deleted"),
            head("retired_older", tombstoned=True),
            doc("6.md", gone=True),
            removal("6.md", doc_id=OLD_DOC),
        ],
        # retired, its own erasure cause (the mark)
        "retired_erasure": [
            edge("retired_erasure", "7.md", "retired", cause="erasure"),
            head("retired_erasure", tombstoned=True),
            doc("7.md", gone=True),
        ],
        # kept by R8 under the privacy cause, served row judged at its version
        "kept_privacy_served": [
            edge("kept_privacy_served", "8.md", "kept", cause="retention", kept_by="pinned"),
            head("kept_privacy_served"),
            doc("8.md", gone=True),
            removal("8.md"),
        ],
        # kept, its row tombstoned since, a privacy record (R3p)
        "kept_privacy_tombstoned": [
            edge("kept_privacy_tombstoned", "9.md", "kept", cause="deleted", kept_by="pinned"),
            head("kept_privacy_tombstoned", tombstoned=True),
            doc("9.md", gone=True),
            removal("9.md"),
        ],
        # fresh: a live edge whose document is gone
        "fresh": [edge("fresh", "10.md", "live"), head("fresh"), doc("10.md", gone=True)],
        # retired 30 days ago, its row served again (R7)
        "retired_served": [
            edge("retired_served", "11.md", "retired", cause="deleted", age_days=30),
            head("retired_served"),
            doc("11.md", gone=True),
        ],
        # retired 30 days ago, document live, row tombstoned: past the restore window
        "retired_expired": [
            edge("retired_expired", "12.md", "retired", cause="deleted", age_days=30),
            head("retired_expired", tombstoned=True),
            doc("12.md"),
        ],
    }
    rows = [r for case in cases.values() for r in case]
    assert sorted(await _selected(*rows)) == sorted(
        [
            "kept_moved",
            "kept_back",
            "refused_privacy",
            "retired_privacy",
            "retired_erasure",
            "kept_privacy_tombstoned",
            "fresh",
            "retired_served",
        ]
    )


async def test_a_pr_edge_never_reads_gone() -> None:
    """A PR's description has no document row: its live edge selects neither a served row
    nor one a person deleted, and a row that also cites a gone document is selected by
    that document's edge alone."""
    pr = "pr:github.com/acme/shop#7"
    rows = [
        edge("pr_served", pr, "live"),
        head("pr_served"),
        edge("pr_deleted", pr, "live"),
        head("pr_deleted", tombstoned=True),
        edge("mixed", pr, "live"),
        edge("mixed", "m.md", "live"),
        head("mixed"),
        doc("m.md", gone=True),
    ]
    got = await decision_sources.candidates(
        ORG, NS, [DNS], 2001, rotation=0, ch=LocalCH(*TABLES, *rows)
    )
    assert [c.memory_key for c in got] == ["mixed"]
    assert {e.source_uri: e.live for e in got[0].edges} == {pr: True, "m.md": False}


async def test_fresh_keys_come_first_and_the_rotation_reorders_the_rest() -> None:
    marked = [
        r
        for n in range(12)
        for r in (
            edge(f"m{n:02}", f"m{n}.md", "retired", cause="erasure"),
            head(f"m{n:02}", tombstoned=True),
            doc(f"m{n}.md", gone=True),
        )
    ]
    rows = [*marked, edge("fresh", "f.md", "live"), head("fresh"), doc("f.md", gone=True)]
    first, second = await _selected(*rows, rotation=1), await _selected(*rows, rotation=2)
    assert first[0] == second[0] == "fresh"
    assert sorted(first) == sorted(second) and first[1:] != second[1:]
    assert await _selected(*rows, limit=3, rotation=1) == first[:3]


async def test_an_earlier_incarnations_edge_is_selected_only_through_the_mark() -> None:
    """Head m2 is served; each key keeps an own live edge to a live document beside its
    earlier edge naming m1."""

    def remined(key: str, earlier: str, *rest: str, version: int = VERSION) -> list[str]:
        return [
            head(key, version=version),
            edge(key, f"{key}-own.md", "live"),
            doc(f"{key}-own.md"),
            earlier,
            *rest,
        ]

    cases = {
        # (a) earlier retired, its document gone: the retired arm reads own edges only
        "a": remined(
            "a", edge("a", "a.md", "retired", memory_id=M1, cause="deleted"), doc("a.md", gone=True)
        ),
        # (b) earlier kept by a restore, the row moved past its judged version
        "b": remined(
            "b",
            edge("b", "b.md", "kept", memory_id=M1, cause="deleted", kept_by="restored", jv=3),
            doc("b.md", gone=True),
        ),
        # (c) earlier retired, a privacy record of its document's doc_id
        "c": remined(
            "c",
            edge("c", "c.md", "retired", memory_id=M1, cause="deleted"),
            doc("c.md", gone=True),
            removal("c.md"),
        ),
        # (d) earlier kept under a privacy cause, the row moved past its judged version
        "d": remined(
            "d",
            edge("d", "d.md", "kept", memory_id=M1, cause="retention", kept_by="pinned", jv=3),
            doc("d.md", gone=True),
            removal("d.md"),
        ),
        # (e) (d) once a keep judged it at the row's version
        "e": remined(
            "e",
            edge("e", "e.md", "kept", memory_id=M1, cause="retention", kept_by="pinned"),
            doc("e.md", gone=True),
            removal("e.md"),
        ),
        # (f) earlier live with its own erasure cause, document live (the mark)
        "f": remined("f", edge("f", "f.md", "live", memory_id=M1, cause="erasure"), doc("f.md")),
        # (g) no head: every edge is own, so a live edge to a gone document is fresh
        "g": [edge("g", "g.md", "live", memory_id=M1), doc("g.md", gone=True)],
    }
    rows = [r for case in cases.values() for r in case]
    assert sorted(await _selected(*rows)) == ["c", "d", "f", "g"]


async def test_a_keep_under_an_earlier_mark_settles_the_key() -> None:
    """A pinned m2 kept because its earlier document was removed for privacy. As the
    keep leaves it (the earlier edge `kept` with the privacy cause, the own edge to a
    live document untouched) no arm selects it. Written `kept` at that live document,
    the own edge would be selected every pass; an earlier edge the keep left unstamped
    would be too, under a reason `restored` as under any other."""
    earlier = [doc("a.md", gone=True), removal("a.md"), head("k", version=VERSION)]
    settled = [
        *earlier,
        edge("k", "a.md", "kept", memory_id=M1, cause="retention", kept_by="pinned"),
        edge("k", "b.md", "live", jv=3),
        doc("b.md"),
    ]
    assert await _selected(*settled) == []
    own_kept = [
        *earlier,
        edge("k", "a.md", "kept", memory_id=M1, cause="retention", kept_by="pinned"),
        edge("k", "b.md", "kept", cause="retention", kept_by="pinned"),
        doc("b.md"),
    ]
    assert await _selected(*own_kept) == ["k"]
    unstamped = [
        *earlier,
        edge("k", "a.md", "retired", memory_id=M1, cause="deleted"),
        edge("k", "b.md", "kept", cause="deleted", kept_by="restored"),
        doc("b.md", gone=True),
    ]
    assert await _selected(*unstamped) == ["k"]


async def test_a_restored_row_whose_document_is_back_under_an_earlier_mark_stays_selected() -> None:
    """A person restored m2 while its document was gone, and a keep wrote both edges
    `kept` (`restored`) under the earlier document's privacy cause. Its document is back:
    the kept arm selects the key, which the cascade then purges (R9); once phase 1 has
    tombstoned the row, the privacy arm selects it until the purge deletes its edges."""
    earlier = [
        doc("a.md", gone=True),
        removal("a.md"),
        edge("k", "a.md", "kept", memory_id=M1, cause="retention", kept_by="restored"),
        edge("k", "b.md", "kept", cause="retention", kept_by="restored"),
        doc("b.md"),
    ]
    assert await _selected(*earlier, head("k")) == ["k"]
    assert await _selected(*earlier, head("k", tombstoned=True)) == ["k"]
