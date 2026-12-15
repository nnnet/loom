"""Exhaustive model: a search that overlays the revisions ClickHouse may not hold yet serves
every write answered before it started, and nothing of a key erased before it started.

The mechanism modelled, each step atomic. Two writers commit versions 1 then 2 of one key;
a commit sets the head, writes the revision and an owed delivery, and answers. ClickHouse
has two replicas: an insert lands on either, and a fetch later copies its part to the
other. A publication lane claims an owed delivery and sends it, then either confirms it
(visible on both replicas: the delivery settles) or, past its budget, settles it and leaves
an unconfirmed marker in the same statement. A sweep deletes a marker once a confirm shows
its version on both replicas. An eraser, in one transaction that waits out a lane's pass,
deletes the head, the revisions, the deliveries and the markers, then the rows on both
replicas. A search, started at any step: the gap read (one statement: the revisions of
owed deliveries and of markers), then a read of either replica, then the merge (the newest
version of both) and the validation against the head, which drops a version that is not
the head.

Guarantees: a search started after a write answered serves that version or a newer one,
validation dropping it only for a revision committed during the search (`MISSED`); a
search started after an erasure finished serves nothing of the key (`ERASED`). Variants
that must fail: a gap read of owed deliveries alone (`gap_skips_markers`), a sweep that
deletes a marker before both replicas show its version (`early_sweep`), a settle past the
budget with no marker (`settle_without_marker`), a confirm that asks the insert's replica
only (`confirm_one_replica`), the replica read before the gap read (`replica_first`), and
an eraser that leaves the marked revisions with a search that does not validate
(`erase_keeps_marked`).

Runs under `python3 -I tests/unit/test_search_overlay_model.py` as well as under pytest.
"""

from __future__ import annotations

from typing import NamedTuple

MISSED = "a write answered before the search started was not served"
ERASED = "a key erased before the search started was served"

# Each broken variant, and the guarantee it must break.
BROKEN = {
    "gap_skips_markers": MISSED,
    "early_sweep": MISSED,
    "settle_without_marker": MISSED,
    "confirm_one_replica": MISSED,
    "replica_first": MISSED,
    "erase_keeps_marked": ERASED,
}

NONE: frozenset[int] = frozenset()


class State(NamedTuple):
    written: int  # versions committed so far
    head: int | None
    revisions: frozenset[int]
    owed: frozenset[int]  # deliveries not settled
    marked: frozenset[int]  # unconfirmed markers
    replica_a: frozenset[int]
    replica_b: frozenset[int]
    lane: tuple[int, str] | None  # the version a lane sent, and the replica it landed on
    erasure: int  # 0 none, 1 Postgres done, 2 ClickHouse done
    step: int  # the search's: 0 not started, 1-2 reading, 3 merging, 4 done
    must: int | None  # the version answered when the search started
    after_erasure: bool  # the search started after an erasure finished
    gap: frozenset[int]
    read: frozenset[int]
    served: int | str | None


def _on_both(s: State, version: int) -> bool:
    return version in s.replica_a and version in s.replica_b


def _writes(s: State) -> list[State]:
    if s.written == 2 or s.erasure:
        return []
    v = s.written + 1
    return [s._replace(written=v, head=v, revisions=s.revisions | {v}, owed=s.owed | {v})]


def _replication(s: State) -> list[State]:
    out = [s._replace(replica_b=s.replica_b | {v}) for v in s.replica_a - s.replica_b]
    return out + [s._replace(replica_a=s.replica_a | {v}) for v in s.replica_b - s.replica_a]


def _lane(s: State, variant: str | None) -> list[State]:
    if s.lane is None:
        if s.erasure == 1:  # the eraser's transaction holds the lane off
            return []
        return [
            sent
            for v in sorted(s.owed)
            for sent in (
                s._replace(lane=(v, "a"), replica_a=s.replica_a | {v}),
                s._replace(lane=(v, "b"), replica_b=s.replica_b | {v}),
            )
        ]
    v, replica = s.lane
    out = []
    if variant == "confirm_one_replica":
        confirmed = v in (s.replica_a if replica == "a" else s.replica_b)
    else:
        confirmed = _on_both(s, v)
    if confirmed:
        out.append(s._replace(lane=None, owed=s.owed - {v}))
    if not _on_both(s, v):  # the budget may pass first
        marked = s.marked if variant == "settle_without_marker" else s.marked | {v}
        out.append(s._replace(lane=None, owed=s.owed - {v}, marked=marked))
    return out


def _sweep(s: State, variant: str | None) -> list[State]:
    return [
        s._replace(marked=s.marked - {v})
        for v in sorted(s.marked)
        if variant == "early_sweep" or _on_both(s, v)
    ]


def _eraser(s: State, variant: str | None) -> list[State]:
    if s.written == 0:
        return []
    if s.erasure == 0 and s.lane is None:
        if variant == "erase_keeps_marked":
            return [s._replace(head=None, revisions=s.revisions & s.marked, owed=NONE, erasure=1)]
        return [s._replace(head=None, revisions=NONE, owed=NONE, marked=NONE, erasure=1)]
    if s.erasure == 1:
        return [s._replace(replica_a=NONE, replica_b=NONE, erasure=2)]
    return []


def _search(s: State, variant: str | None) -> list[State]:
    if s.step == 0:
        return [s._replace(step=1, must=s.written or None, after_erasure=s.erasure == 2)]
    if s.step in (1, 2):
        first = "replica" if variant == "replica_first" else "gap"
        reads_gap = (s.step == 1) == (first == "gap")
        if reads_gap:
            unsettled = s.owed if variant == "gap_skips_markers" else s.owed | s.marked
            return [s._replace(step=s.step + 1, gap=unsettled & s.revisions)]
        return [
            s._replace(step=s.step + 1, read=s.replica_a),
            s._replace(step=s.step + 1, read=s.replica_b),
        ]
    if s.step == 3:
        candidates = s.gap | s.read
        served: int | str | None = max(candidates) if candidates else None
        validated = variant != "erase_keeps_marked"
        if served is not None and served != s.head and validated:
            newer = s.head is not None and s.head > served and (s.must is None or s.head > s.must)
            served = "dropped for a newer revision" if newer else None
        return [s._replace(step=4, served=served)]
    return []


def _steps(s: State, variant: str | None, with_eraser: bool) -> list[State]:
    out = _writes(s) + _replication(s) + _lane(s, variant) + _sweep(s, variant)
    if with_eraser:
        out += _eraser(s, variant)
    return out + _search(s, variant)


def _broken(s: State) -> str | None:
    """The guarantee a finished search breaks, if any."""
    if s.after_erasure and s.served is not None:
        return ERASED
    if s.after_erasure or s.must is None or s.erasure or s.served == "dropped for a newer revision":
        return None
    if s.served is None or (isinstance(s.served, int) and s.served < s.must):
        return MISSED
    return None


def explore(variant: str | None) -> set[str]:
    """Every guarantee some interleaving breaks, with and without an eraser."""
    broken: set[str] = set()
    for with_eraser in (False, True):
        start = State(
            0, None, NONE, NONE, NONE, NONE, NONE, None, 0, 0, None, False, NONE, NONE, None
        )
        seen = {start}
        stack = [start]
        while stack:
            s = stack.pop()
            steps = _steps(s, variant, with_eraser)
            if not steps and s.step == 4 and (bad := _broken(s)):
                broken.add(bad)
            for nxt in steps:
                if nxt not in seen:
                    seen.add(nxt)
                    stack.append(nxt)
    return broken


def test_the_overlay_keeps_its_guarantees() -> None:
    assert explore(None) == set()


def test_each_broken_variant_breaks_its_guarantee() -> None:
    for variant, guarantee in BROKEN.items():
        assert guarantee in explore(variant), variant


if __name__ == "__main__":
    test_the_overlay_keeps_its_guarantees()
    test_each_broken_variant_breaks_its_guarantee()
    print("search overlay model: the guarantees hold, and each broken variant fails")
