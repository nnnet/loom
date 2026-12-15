"""The upstream rule (`server.memory.domain.upstream`): which changes to the memories a row
rests on raise a note, and which do not."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from typing import Any

import pytest

from server.memory.domain.decision_schema import SCHEMA_NAME
from server.memory.domain.expire_reasons import ANONYMIZED_SHA
from server.memory.domain.upstream import (
    Change,
    Edge,
    KeepArgs,
    Note,
    SameClaims,
    Successor,
    Version,
    changes,
    content_run,
    counted,
    event_times,
    keep_args,
    lineage,
    reference_time,
    rows_at,
    version_ref,
)

T0 = datetime(2026, 3, 1, 12, 0, tzinfo=UTC)
NOW = T0 + timedelta(days=30)
EDGE = Edge("decisions/db", "assumption/pg", "depends_on", T0)


def at(minutes: float) -> datetime:
    return T0 + timedelta(minutes=minutes)


def v(minutes: float, sha: str = "h1", *, mid: str = "up", key: str = "assumption/pg", **kw: Any):
    """A version of row `mid` stamped `minutes` after the edge was written."""
    stamp = at(minutes)
    fields: dict[str, Any] = {
        "memory_key": key,
        "memory_id": mid,
        "agent": "a",
        "user_id": "-",
        "session_id": "-",
        "version": int(stamp.timestamp() * 1e9),
        "stamped_at": stamp,
        "content_sha256": sha,
        "actor": "human:dana",
    }
    return Version(**(fields | kw))


def rows(*versions: Version) -> dict[str, list[Version]]:
    states, _ = event_times(versions)
    out: dict[str, list[Version]] = {}
    for s in states:
        out.setdefault(s.memory_id, []).append(s)
    return out


def kinds(found: list[Any] | None) -> list[tuple[str, datetime]] | None:
    return None if found is None else [(c.kind, c.changed_at) for c in found]


def test_counted_edges() -> None:
    assert counted(EDGE)
    assert counted(Edge("d", "u", "derived_from", T0))
    assert not counted(Edge("d", "u", "related_to", T0))
    assert not counted(Edge("d", "u", "depends_on", T0, tombstoned=True))
    # the reflection run.complete writes for its own run raises nothing
    assert not counted(Edge("reflection:r1", "u", "derived_from", T0, run_id="r1"))
    assert counted(Edge("reflection:r1", "u", "derived_from", T0, run_id="r2"))


# --- positives: a change after the row last stood behind the upstream -----------------


def test_a_revision_after_the_edge_reads_revised() -> None:
    found = changes(EDGE, at(0), rows(v(-10), v(5, "h2", actor="human:eli")), SameClaims(), NOW)
    assert kinds(found) == [("revised", at(5))]
    assert found and found[0].changed_by == "human:eli" and found[0].then is not None


def test_a_supersession_names_the_successor_and_its_time() -> None:
    # the judged supersede copies the row one version up with its old updated_at; the
    # retirement time it stamps dates the departure
    head = v(-10)
    gone = v(
        -10,
        status="superseded",
        version=head.version + 1,
        invalid_at=at(7),
        superseded_by="next",
    )
    found = changes(EDGE, at(0), rows(head, gone), SameClaims(), NOW)
    assert kinds(found) == [("superseded", at(7))]
    assert found and found[0].successor_id == "next" and found[0].changed_by is None


def test_a_delete_reads_retired() -> None:
    found = changes(EDGE, at(0), rows(v(-10), v(9, tombstoned_at=at(9))), SameClaims(), NOW)
    assert kinds(found) == [("retired", at(9))]


def test_an_expiry_reads_expired_at_its_time_whatever_the_sweep_wrote_later() -> None:
    head = v(-10, expires_at=at(20))
    swept = v(60, tombstoned_at=at(60), expires_at=at(20))
    anonymized = v(61, ANONYMIZED_SHA, redaction_reason="expired:anonymize", redacted_at=at(61))
    for later in ([], [swept], [anonymized]):
        found = changes(EDGE, at(0), rows(head, *later), SameClaims(), NOW)
        assert kinds(found) == [("expired", at(20))]


def test_an_upstream_amend_after_the_reference_reads_revised() -> None:
    head = v(-10)
    fix = v(5, "h9", correction=True, actor="human:eli")
    copy = v(5, version=fix.version + 2)
    states, corrections = event_times([head, fix, copy])
    assert fix not in states and all(not s.correction for s in states)
    by_id = rows(head, fix, copy)
    found = changes(
        EDGE, at(0), by_id, SameClaims(), NOW, corrections={"up": [c for c in corrections]}
    )
    assert kinds(found) == [("revised", fix.stamped_at)]
    assert found and found[0].changed_by == "human:eli"


def test_a_new_row_at_the_key_with_another_claim_reads_revised() -> None:
    by_id = rows(v(-10), v(5, "h2", mid="other", agent="b"))
    assert kinds(changes(EDGE, at(0), by_id, SameClaims(), NOW)) == [("revised", at(5))]


# --- hard negatives: nothing the dependent's writer had not seen ----------------------


def test_a_tags_only_version_raises_nothing() -> None:
    assert changes(EDGE, at(0), rows(v(-10), v(5)), SameClaims(), NOW) == []


def test_a_whitespace_only_edit_raises_nothing_once_the_texts_are_read() -> None:
    old, new = v(-10), v(5, "h2")
    same = SameClaims()
    assert kinds(changes(EDGE, at(0), rows(old, new), same, NOW)) == [("revised", at(5))]
    assert same.missing == {version_ref(old), version_ref(new)}
    same.texts = {version_ref(old): '"Rows lock."', version_ref(new): '"Rows\\n  lock."'}
    same.missing = set()
    assert changes(EDGE, at(0), rows(old, new), same, NOW) == []
    assert not same.missing


def test_a_change_in_the_second_of_the_edge_write_counts_as_seen() -> None:
    since = reference_time(EDGE, [v(-10, mid="dep", key="decisions/db")])
    assert since == T0 + timedelta(seconds=1) - timedelta(microseconds=1)
    assert changes(EDGE, since, rows(v(-10), v(0.01, "h2")), SameClaims(), NOW) == []


def test_an_upstream_first_written_after_the_dependent_raises_nothing() -> None:
    # the decision was recorded before the fact it rests on: compared from its first write
    assert changes(EDGE, at(-30), rows(v(5), v(6)), SameClaims(), NOW) == []


def test_a_redaction_is_no_new_claim() -> None:
    by_id = rows(v(-10), v(5, "h2", redacted_at=at(5), redaction_reason="pii"))
    assert changes(EDGE, at(0), by_id, SameClaims(), NOW) == []


def test_a_conflict_mark_and_a_demoting_expiry_raise_nothing() -> None:
    head = v(-10)
    marked = v(-10, version=head.version + 1, status="conflicted")
    assert changes(EDGE, at(0), rows(head, marked), SameClaims(), NOW) == []
    demoted = v(-10, expires_at=at(5), on_expire="demote")
    assert changes(EDGE, at(0), rows(demoted), SameClaims(), NOW) == []


def test_an_upstream_amend_before_the_reference_raises_nothing() -> None:
    head = v(-20)
    fix = v(-10, "h9", correction=True)
    copy = v(-10, version=fix.version + 2)
    _, corrections = event_times([head, fix, copy])
    by_id = rows(head, fix, copy)
    assert changes(EDGE, at(0), by_id, SameClaims(), NOW, corrections={"up": corrections}) == []


def test_a_new_row_holding_a_claim_live_then_raises_nothing() -> None:
    assert changes(EDGE, at(0), rows(v(-10), v(5, mid="copy", agent="b")), SameClaims(), NOW) == []


def test_a_cut_history_answers_unknown() -> None:
    by_id = rows(v(5), v(6, "h2"))
    assert changes(EDGE, at(0), by_id, SameClaims(), NOW, cut={"up"}) is None
    # a cut reaching below the reference time still reads its state there
    assert changes(EDGE, at(10), by_id, SameClaims(), NOW, cut={"up"}) == []


# --- the dependent side: what moves the reference time --------------------------------


def dep(minutes: float, sha: str = "d1", **kw: Any) -> Version:
    return v(minutes, sha, mid="dep", key="decisions/db", **kw)


def test_the_reference_time_is_the_first_write_of_the_current_claim() -> None:
    states, _ = event_times([dep(-30, "d0"), dep(10), dep(20)])
    run = content_run(states, SameClaims(), dependent=True)
    assert run is not None and reference_time(EDGE, run) == at(10)


def test_a_dependent_amend_and_an_outcome_leave_the_reference_time() -> None:
    fix = dep(15, "d9", correction=True)
    states, _ = event_times([dep(10), fix, dep(15, version=fix.version + 2)])
    run = content_run(states, SameClaims(), dependent=True)
    assert run is not None and reference_time(EDGE, run) == at(10)
    decided = dep(10, memory_type=SCHEMA_NAME)
    realized = dep(20, "d2", memory_type=SCHEMA_NAME)
    same = SameClaims(
        texts={
            version_ref(decided): '"Use Postgres. Because row locks."',
            version_ref(realized): '"Use Postgres. Because row locks. Realized: shipped."',
        }
    )
    states, _ = event_times([decided, realized])
    run = content_run(states, same, dependent=True)
    assert run is not None and reference_time(EDGE, run) == at(10)


def test_a_confirmed_verification_moves_the_reference_time() -> None:
    states, _ = event_times(
        [dep(10, verified_by="human:dana", verified_at=at(40), verified_sha256="d1")]
    )
    run = content_run(states, SameClaims(), dependent=True)
    assert run is not None
    assert reference_time(EDGE, run) == at(40) + timedelta(seconds=1, microseconds=-1)


@pytest.mark.parametrize("into_second", [timedelta(0), timedelta(microseconds=999_999)])
@pytest.mark.parametrize(("verified", "settled"), [(0, True), (-1, False), (1, True)])
def test_a_verification_settles_a_change_of_its_own_second(
    into_second: timedelta, verified: int, settled: bool
) -> None:
    """`verified_at` is stored to the second, the upstream's event time to the
    microsecond: a verify in the second of the change, or a later one, settles it; a verify
    a second before leaves the note."""
    second = at(30)
    change = second + into_second
    upstream = rows(v(-10), v(30, "h2", version=int(change.timestamp() * 1e9), stamped_at=change))
    verified_at = second + timedelta(seconds=verified)
    states, _ = event_times(
        [dep(10, verified_by="human:dana", verified_at=verified_at, verified_sha256="d1")]
    )
    run = content_run(states, SameClaims(), dependent=True)
    assert run is not None
    found = changes(EDGE, reference_time(EDGE, run), upstream, SameClaims(), NOW)
    assert kinds(found) == ([] if settled else [("revised", change)])


def test_a_restore_restarts_the_claim() -> None:
    states, _ = event_times([dep(10), dep(20, tombstoned_at=at(20)), dep(30)])
    run = content_run(states, SameClaims(), dependent=True)
    assert run is not None and reference_time(EDGE, run) == at(30)


def test_a_cut_dependent_history_answers_unknown() -> None:
    states, _ = event_times([dep(10), dep(20)])
    assert content_run(states, SameClaims(), dependent=True, cut=True) is None
    states, _ = event_times([dep(10, "d0"), dep(20)])
    assert content_run(states, SameClaims(), dependent=True, cut=True) is not None


def test_a_moved_row_carries_its_source_history() -> None:
    (source,), _ = event_times([v(-10, mid="src", key="assumption/old")])
    (moved,), _ = event_times([v(30, mid="up", moved_from=("src", "assumption/old"))])
    by_key = {"assumption/old": {"src": [source]}}
    assert [s.memory_id for s in lineage([moved], by_key)] == ["src", "up"]
    # beside another writer's row: without its source the moved row would read as a new
    # claim at the key; with it the move is no change
    (other,), _ = event_times([v(-10, "hx", mid="other", agent="b")])
    alone = {"up": [moved], "other": [other]}
    assert kinds(changes(EDGE, at(0), alone, SameClaims(), NOW)) == [("revised", at(30))]
    carried = {"up": lineage([moved], by_key), "other": [other]}
    assert changes(EDGE, at(0), carried, SameClaims(), NOW) == []


OLD, NEW = "assumption/pg", "assumption/postgres"


def by_key(*versions: Version) -> dict[str, dict[str, list[Version]]]:
    """Each key's rows, by memory id, as states."""
    out: dict[str, dict[str, list[Version]]] = {}
    for mid, states in rows(*versions).items():
        out.setdefault(states[0].memory_key, {})[mid] = states
    return out


def moved(minutes: float, *, keep_redirect: bool = True) -> list[Version]:
    """Row `up` at the old key, written before the edge and moved to the new key as row
    `mv` at `minutes`: the destination names the source, and the source names it back
    through `duplicate_of`, as a redirect or as a tombstone."""
    retired = {"status": "duplicate"} if keep_redirect else {"tombstoned_at": at(minutes + 0.01)}
    return [
        v(-10),
        v(minutes, mid="mv", key=NEW, moved_from=("up", OLD)),
        v(minutes + 0.01, duplicate_of="mv", **retired),
    ]


def test_a_move_out_of_the_key_neither_raises_nor_settles() -> None:
    for keep_redirect in (True, False):
        states = by_key(*moved(5, keep_redirect=keep_redirect))
        found = rows_at(OLD, states)
        assert list(found) == ["mv"] and [s.memory_key for s in found["mv"]] == [OLD, NEW]
        assert changes(EDGE, at(0), found, SameClaims(), NOW) == []


def test_a_revision_at_the_new_key_reads_revised_under_it() -> None:
    states = by_key(*moved(5), v(9, "h2", mid="mv", key=NEW, actor="human:eli"))
    found = changes(EDGE, at(0), rows_at(OLD, states), SameClaims(), NOW)
    assert kinds(found) == [("revised", at(9))]
    assert found and found[0].row.memory_key == NEW and found[0].changed_by == "human:eli"


def test_a_change_before_the_move_stays_and_names_the_new_key() -> None:
    history = [v(-10), v(3, "h2"), v(5, "h2", mid="mv", key=NEW, moved_from=("up", OLD))]
    states = by_key(*history, v(5.01, "h2", status="duplicate", duplicate_of="mv"))
    found = changes(EDGE, at(0), rows_at(OLD, states), SameClaims(), NOW)
    assert kinds(found) == [("revised", at(3))]
    assert found and found[0].row.memory_key == NEW


def test_a_row_moved_twice_is_followed_to_its_last_key() -> None:
    last = "assumption/postgres-v2"
    states = by_key(
        *moved(5),
        v(7, mid="mv2", key=last, moved_from=("mv", NEW)),
        v(7.01, mid="mv", key=NEW, status="duplicate", duplicate_of="mv2"),
        v(9, "h2", mid="mv2", key=last),
    )
    found = rows_at(OLD, states)
    assert [s.memory_key for s in found["mv2"]] == [OLD, NEW, last, last]
    assert kinds(changes(EDGE, at(0), found, SameClaims(), NOW)) == [("revised", at(9))]


def test_a_dedup_or_a_restored_source_is_not_followed() -> None:
    # a duplicate whose canonical names no move leaves the key: retired, with its canonical
    canonical = v(-20, mid="c", key=NEW)
    states = by_key(v(-10), v(5, status="duplicate", duplicate_of="c"), canonical)
    found = changes(EDGE, at(0), rows_at(OLD, states), SameClaims(), NOW)
    assert kinds(found) == [("retired", at(5))] and found and found[0].successor_id == "c"
    # a source standing again stays at its key
    restored = by_key(*moved(5), v(8))
    assert sorted(rows_at(OLD, restored)) == ["up"]


def _change(minutes: float, successor: Successor | None = None) -> Change:
    row = v(minutes)
    return Change(EDGE, row, "superseded", at(minutes), None, row, successor=successor)


def test_the_keep_call_moves_to_the_newest_successor_at_another_key() -> None:
    there = Successor("assumption/pg-v2", "s2", "a", "-", "-")
    here = Successor("assumption/pg", "s3", "a", "-", "-")
    note = Note(dep(0), EDGE, at(0), (_change(10, there), _change(20, here)))
    assert keep_args("n", note) == KeepArgs(
        "n", "decisions/db", "assumption/pg", "depends_on", "assumption/pg-v2"
    )
    in_place = Note(dep(0), EDGE, at(0), (_change(20, here),))
    assert keep_args("n", in_place).successor_key is None


def test_a_settled_note_lists_each_edge_change_once_with_every_row() -> None:
    from server.memory.app.upstream_settle import settled_notes

    changed = (_change(10), _change(20))
    a, b = dep(0), v(0, "d1", mid="dep-b", key="decisions/db", agent="b")
    out = settled_notes([Note(a, EDGE, at(0), changed), Note(b, EDGE, at(0), changed)])
    assert [(n.upstream_key, n.change, n.changed_at) for n in out] == [
        ("assumption/pg", "superseded", at(20))
    ]
    assert [r.agent for r in out[0].rows] == ["a", "b"]
