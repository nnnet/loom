"""`pr_block_select`: which decisions a PR's Loom block shows, which stay private and which
belong to another PR of their run. CH-free."""

from __future__ import annotations

from dataclasses import replace
from datetime import datetime, timedelta

from server.memory.domain import pr_block as pb
from server.memory.domain.pr_block_select import (
    Candidate,
    Departed,
    KeyRowFacts,
    Selection,
    assign,
    meets,
    private_reason,
    select,
    served_privacy,
)

T0 = datetime(2026, 3, 2, 9, 0)
A, B, C = 41, 42, 43


def _facts(**over: object) -> KeyRowFacts:
    fields: dict[str, object] = {
        "memory_key": "decision:0000000000000001",
        "agent": "claude",
        "user_id": "-",
        "session_id": "-",
        "tags": (),
        "sensitivity": "low",
        "files": (),
        "live": True,
    }
    return KeyRowFacts(**(fields | over))  # type: ignore[arg-type]


def _cand(n: int, *, minutes: int = 0, **over: object) -> Candidate:
    key = f"decision:{n:016x}"
    fields: dict[str, object] = {
        "key": key,
        "namespace": "coding",
        "run_id": "r1",
        "made_at": T0 + timedelta(minutes=minutes),
        "entry": pb.BlockEntry(key, "decided", f"Outcome {n}.", f"Scenario {n}.", "", ()),
        "files": (),
        "privacy": None,
        "in_block": False,
    }
    return Candidate(**(fields | over))  # type: ignore[arg-type]


def _sent(*cands: Candidate, run_ids: tuple[str, ...] = ()) -> pb.Found:
    rendered = pb.render([c.entry for c in cands], (), more=0, private=0, run_ids=run_ids)
    found = pb.find_block(rendered.text)
    assert isinstance(found, pb.Found)
    return found


def _select(cands: list[Candidate], **over: object) -> Selection:
    args: dict[str, object] = {
        "departed": {},
        "found": None,
        "unresolved": frozenset(),
        "pr": A,
        "paths": {},
        "complete": frozenset(),
        "run_prs": {},
        "run_order": ["r1"],
    }
    args |= over
    return select(cands, **args)  # type: ignore[arg-type]


def test_private_reason() -> None:
    assert private_reason(_facts(user_id="alice")) == "private"
    assert private_reason(_facts(session_id="s1")) == "private"
    assert private_reason(_facts(tags=("scope:branch", "branch:feat/x"))) == "private"
    assert private_reason(_facts(sensitivity="medium")) == "sensitive"
    assert private_reason(_facts(sensitivity="high")) == "sensitive"
    assert private_reason(_facts(user_id="alice", sensitivity="high")) == "private"
    assert private_reason(_facts()) is None


def test_served_privacy_judges_the_record_writers_row() -> None:
    team = _facts(agent="a")
    mine = _facts(agent="b", user_id="bob")
    rows = [team, mine]
    assert served_privacy(("b", "bob", "-"), rows) == "private"
    assert served_privacy(("a", "-", "-"), rows) is None
    assert served_privacy(("a", "-", "-"), [team._replace(live=False), mine]) == "private"
    assert served_privacy(None, rows) == "private"


def test_meets() -> None:
    paths = ["services/upload/retry.py", "README.md"]
    assert meets(["services/upload/retry.py"], paths)
    assert meets(["services/upload/*"], paths)
    assert meets(["services/upload/**"], paths)
    assert meets(["services/upload/"], paths)
    assert meets(["services/upload"], paths)
    assert meets(["retry.py"], paths)
    assert meets(["upload/retry.py"], paths)
    assert meets(["/home/me/shop/services/upload/retry.py"], paths)
    assert not meets(["services/uploader/*"], paths)
    assert not meets(["services/billing/retry.py"], paths)
    assert not meets(["/home/me/README.md"], ["README.md"])  # a root file has no directory


def test_assign_rules() -> None:
    run = [(A, T0 + timedelta(minutes=10)), (B, T0 + timedelta(minutes=20))]
    paths = {A: ["services/upload/retry.py"]}
    # 1. Files meet the asked PR's paths.
    hit = _cand(1, minutes=30, files=("services/upload/retry.py",))
    assert assign(hit, A, run, paths, frozenset({A})) == A
    # 4. No files: the first PR linked after the decision, else the latest.
    assert assign(_cand(2, minutes=15), A, run, paths, frozenset({A})) == B
    assert assign(_cand(3, minutes=5), A, run, paths, frozenset({A})) == A
    assert assign(_cand(4, minutes=30), A, run, paths, frozenset({A})) == B
    # 2. The run reported no PR, or no PR but the asked one.
    assert assign(_cand(5, minutes=30), A, [], {}, frozenset()) == A
    assert assign(_cand(6, minutes=30), A, [(A, T0)], {}, frozenset()) == A
    # pr = 0: a decision of a run that reported a PR goes to that PR.
    assert assign(_cand(7), 0, run, {}, frozenset()) == A
    # The asked PR's paths unknown: link order, files or not.
    assert assign(_cand(8, minutes=15, files=("x.py",)), A, run, {}, frozenset()) == B


def test_assign_with_a_partial_path_list() -> None:
    sent = [f"src/f{i}.py" for i in range(100)]  # the first 100 of A's 150 paths
    run = [(A, T0), (B, T0 + timedelta(minutes=10))]
    late = _cand(1, minutes=20, files=("src/f120.py",))
    paths = {A: sent}
    assert assign(late, A, run, paths, frozenset()) == B  # rule 4, link order
    assert assign(late, A, run, paths, frozenset({A})) == B  # rule 3: B, the other PR
    early = _cand(2, minutes=5, files=("src/f120.py",))
    assert assign(early, A, run, paths, frozenset()) == B  # link order: B is after it
    assert assign(early, A, [*run, (C, T0 + timedelta(minutes=30))], paths, frozenset()) == B
    inside = _cand(3, minutes=20, files=("src/f50.py",))
    assert assign(inside, A, run, paths, frozenset()) == A
    assert assign(inside, A, run, paths, frozenset({A})) == A
    # Recorded before A was linked: on the partial list the miss proves nothing and link
    # order gives it A, the first PR linked after it; on the whole list it goes to B.
    before = _cand(4, minutes=-5, files=("src/f120.py",))
    assert assign(before, A, run, paths, frozenset()) == A  # rule 4
    assert assign(before, A, run, paths, frozenset({A})) == B  # rule 3


def test_decision_on_a_after_b_opened_stays_in_a_only() -> None:
    t1, t2 = T0, T0 + timedelta(minutes=10)
    run = [(A, t1), (B, t2)]
    d3 = _cand(3, minutes=20, files=("services/upload/retry.py",))
    assert assign(d3, A, run, {A: ["services/upload/retry.py"]}, frozenset({A})) == A
    # B's call: A is open and its paths unknown; B's are whole, and D3 misses them.
    assert assign(d3, B, run, {B: ["services/billing/charge.py"]}, frozenset({B})) == A


def test_files_missing_the_asked_pr_go_to_the_other_pr_they_meet() -> None:
    run = [(A, T0), (B, T0 + timedelta(minutes=10)), (C, T0 + timedelta(minutes=20))]
    paths = {A: ["lib/x.py"], C: ["docs/guide.md"]}
    assert assign(_cand(1, minutes=30, files=("lib/x.py",)), C, run, paths, frozenset({C})) == A
    # Meeting no PR: link order among A and B, after the decision, else the latest.
    assert assign(_cand(2, minutes=5, files=("src/y.py",)), C, run, paths, frozenset({C})) == B
    assert assign(_cand(3, minutes=30, files=("src/y.py",)), C, run, paths, frozenset({C})) == B


def test_files_missing_with_no_other_pr_stay() -> None:
    d = _cand(1, files=("elsewhere/z.py",))
    assert assign(d, A, [(A, T0)], {A: ["src/a.py"]}, frozenset({A})) == A


def test_cap_and_order() -> None:
    cands = [_cand(i, minutes=i) for i in range(10)]
    cands.append(_cand(10, minutes=100))
    proposed = _cand(11, minutes=200)
    cands.append(replace(proposed, entry=replace(proposed.entry, stage="proposed")))
    sel = _select(cands)
    shown = [c.key for c in sel.shown]
    assert len(shown) == 10 and sel.more == 2
    # Past the cap, decided before proposed, then newest; shown oldest first.
    assert _cand(11).key not in shown and _cand(10).key in shown
    assert _cand(0).key not in shown
    made = [c.made_at for c in sel.shown]
    assert made == sorted(made)
    assert [c.key for c in sel.shown if not c.in_block] == shown


def test_sent_entries_are_never_cut() -> None:
    sent_cands = [_cand(i, minutes=i) for i in range(10)]
    found = _sent(*sent_cands)
    cands = [replace(c, in_block=True) for c in sent_cands]
    cands += [_cand(20 + i, minutes=50 + i) for i in range(3)]
    sel = _select(cands, found=found)
    assert [c.key for c in sel.shown] == [c.key for c in sent_cands]
    assert sel.more == 3 and [c.key for c in sel.shown if not c.in_block] == []
    # A sent entry no read resolved is kept word for word, also past the room.
    gone = _sent(*sent_cands[:2])
    sel = _select([_cand(30, minutes=1)], found=gone, unresolved=set(gone.keys), room=2)
    assert [e.raw for e in sel.kept_raw] == [e.raw for e in gone.entries]
    assert sel.shown == () and sel.more == 1


def test_removed_reasons() -> None:
    one, two, three, four = (_cand(i, minutes=i) for i in range(1, 5))
    found = _sent(one, two, three, four)
    departed = {
        two.key: Departed(two.key, "superseded", "Outcome 9."),
        three.key: Departed(three.key, "retired", ""),
        four.key: Departed(four.key, "expired", ""),
    }
    high = replace(one, in_block=True, privacy="sensitive")
    sel = _select([high], found=found, departed=departed)
    assert [(d.key, d.why, d.successor_line) for d in sel.removed] == [
        (one.key, "private", ""),
        (two.key, "superseded", "Outcome 9."),
        (three.key, "retired", ""),
        (four.key, "expired", ""),
    ]
    assert sel.withheld_sensitive == 1 and sel.shown == ()


def test_run_ids_keep_sent_runs_first() -> None:
    found = _sent(_cand(1), run_ids=("r2",))
    cands = [_cand(1, run_id="r2", in_block=True), _cand(2, minutes=5, run_id="r1")]
    sel = _select(cands, found=found, run_order=["r1", "r2"])
    assert sel.run_ids == ("r2", "r1")
    # A run with nothing shown is not named while something is.
    sel = _select([_cand(2, run_id="r1")], run_order=["r1", "r3"])
    assert sel.run_ids == ("r1",)
    # With nothing shown, every run read is named.
    assert _select([], run_order=["r1", "r3"]).run_ids == ("r1", "r3")


def test_elsewhere_counts_other_prs() -> None:
    run = [(A, T0), (B, T0 + timedelta(minutes=10)), (C, T0 + timedelta(minutes=20))]
    cands = [
        _cand(1, minutes=1, files=("a/x.py",)),
        _cand(2, minutes=12),
        _cand(3, minutes=15),
        _cand(4, minutes=1, files=("c/x.py",)),
    ]
    sel = _select(
        cands,
        pr=C,
        paths={A: ["a/x.py"], C: ["c/x.py"]},
        complete=frozenset({A, C}),
        run_prs={"r1": run},
    )
    assert [c.key for c in sel.shown] == [cands[3].key, cands[1].key, cands[2].key]
    assert sel.elsewhere_count == 1 and sel.elsewhere_prs == (A,)
    # pr = 0 before the PR exists: every decision of a run that reported a PR is elsewhere.
    sel = _select(cands, pr=0, run_prs={"r1": run})
    assert sel.shown == () and sel.elsewhere_count == 4
