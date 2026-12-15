"""Exhaustive model: run-id claims under the Postgres authority
(server/tasks/store/pg_run_claims.py, server/tasks/app/run.py `handle_run_begin`) and the
first boot's copy of the claims the KeeperMap holds (server/tasks/app/run_claims_boot.py,
the one-time step `run_claims_copied`).

The mechanism modelled, each step one statement, atomic as the stores run it. One run id.
At the full stop the KeeperMap holds no claim, or the claim of user W, whose begin of the
build before stopped before it wrote the run row. The first boot copies the KeeperMap's
claims into Postgres, truncates the KeeperMap and then records its pass; it may stop once
and starts again from its record. No begin runs until the pass is recorded. Then W begins
again (when W held the claim), and U and V begin for the first time. A begin claims the
id with one insert whose key conflict answers the holder, reads the run row, writes the
row when the id is its user's (its own claim, or one its user holds, and no other user's
row), and deletes a claim it took once it has written the row or gone to another id. A
begin may stop once anywhere, which leaves its claim.

Guarantees: the run row never changes owner, so two users never both keep the id (an
owner change at a write is the failure); W's begin keeps W's id; and once a process
serves, Keeper holds no claim, whose user id no erasure under the Postgres authority
reaches. Variants that must fail: a claim without the key conflict (`no_conflict`), a
release before the row is written (`release_early`), a boot that records its pass before
it truncates the KeeperMap (`pass_first`), and a boot that copies nothing (`no_copy`).

Runs under `python3 -I tests/unit/test_run_claims_model.py` as well as under pytest.
"""

from __future__ import annotations

from typing import NamedTuple

BOOT_STOPS = 1
BEGIN_STOPS = 1

SHARED = "two users kept the run id: its row changed owner"
HOLDER_LOST = "the user whose claim the KeeperMap held was sent to another id"
KEEPER_LEFT = "a process serves while Keeper still holds a claim"

# Each broken variant, and the guarantee it must break.
BROKEN = {
    "no_conflict": SHARED,
    "release_early": SHARED,
    "pass_first": KEEPER_LEFT,
    "no_copy": HOLDER_LOST,
}


class Begin(NamedTuple):
    user: str
    pc: str  # claim, unclaim, read, write, release, done, stopped
    won: bool
    holder: str | None


class State(NamedTuple):
    keeper: str | None  # the KeeperMap's claim, by its user
    claim: str | None  # the loom.run_claims row, by its user
    row: str | None  # the run row's owner
    boot: str  # start, copy, truncate, record, served
    passed: bool
    boot_stops: int
    begins: tuple[Begin, ...]
    begin_stops: int


def _set(begins: tuple[Begin, ...], i: int, b: Begin) -> tuple[Begin, ...]:
    return begins[:i] + (b,) + begins[i + 1 :]


# The boot's statements in order, and the one after each.
_ORDER = {"start": "copy", "copy": "truncate", "truncate": "record", "record": "served"}
_PASS_FIRST = {"start": "record", "record": "copy", "copy": "truncate", "truncate": "served"}


def _boot_steps(s: State, variant: str | None) -> list[State]:
    if s.boot == "served":
        return []
    out = []
    if s.boot_stops and s.boot != "start":
        out.append(s._replace(boot="start", boot_stops=s.boot_stops - 1))
    order = _PASS_FIRST if variant == "pass_first" else _ORDER
    nxt = order[s.boot]
    if s.boot == "start" and s.passed:
        out.append(s._replace(boot="served"))
    elif s.boot == "copy":
        # ON CONFLICT DO NOTHING: a copy run again inserts nothing twice.
        copied = s.claim if variant == "no_copy" else (s.claim or s.keeper)
        out.append(s._replace(boot=nxt, claim=copied))
    elif s.boot == "truncate":
        out.append(s._replace(boot=nxt, keeper=None))
    elif s.boot == "record":
        out.append(s._replace(boot=nxt, passed=True))
    else:
        out.append(s._replace(boot=nxt))
    return out


def _begin_steps(s: State, i: int, variant: str | None) -> list[tuple[State, str | None]]:
    b = s.begins[i]
    if s.boot != "served" or b.pc in ("done", "stopped"):
        return []

    def go(state: State, nb: Begin) -> State:
        return state._replace(begins=_set(state.begins, i, nb))

    out: list[tuple[State, str | None]] = []
    if s.begin_stops:
        stopped = go(s, b._replace(pc="stopped"))
        out.append((stopped._replace(begin_stops=s.begin_stops - 1), None))
    if b.pc == "claim":
        if variant == "no_conflict" or s.claim is None:
            claimed = s._replace(claim=b.user)
            nb = b._replace(won=True, holder=b.user)
        else:
            claimed, nb = s, b._replace(won=False, holder=s.claim)
        early = variant == "release_early" and nb.won
        out.append((go(claimed, nb._replace(pc="unclaim" if early else "read")), None))
    elif b.pc == "read":
        theirs = s.row is not None and s.row != b.user
        keep = (b.won or b.holder == b.user or s.row == b.user) and not theirs
        lost = HOLDER_LOST if b.user == "W" and not keep else None
        if keep:
            nb = b._replace(pc="write")
        else:
            nb = b._replace(pc="release" if b.won and variant != "release_early" else "done")
        out.append((go(s, nb), lost))
    elif b.pc == "write":
        bad = SHARED if s.row is not None and s.row != b.user else None
        after = "release" if b.won and variant != "release_early" else "done"
        out.append((go(s._replace(row=b.user), b._replace(pc=after)), bad))
    elif b.pc in ("release", "unclaim"):
        # The delete is by the run id's key; `unclaim` is the early release's.
        after = "read" if b.pc == "unclaim" else "done"
        out.append((go(s._replace(claim=None), b._replace(pc=after)), None))
    return out


def _start(keeper: str | None) -> State:
    users = ("W", "U", "V") if keeper else ("U", "V")
    return State(
        keeper=keeper,
        claim=None,
        row=None,
        boot="start",
        passed=False,
        boot_stops=BOOT_STOPS,
        begins=tuple(Begin(u, "claim", False, None) for u in users),
        begin_stops=BEGIN_STOPS,
    )


def explore(variant: str | None) -> tuple[set[str], int]:
    """Every guarantee some interleaving breaks, and the states reached."""
    broken: set[str] = set()
    seen: set[State] = set()
    for keeper in (None, "W"):
        start = _start(keeper)
        seen.add(start)
        stack = [start]
        while stack:
            s = stack.pop()
            if s.boot == "served" and s.keeper is not None:
                broken.add(KEEPER_LEFT)
            steps = [(n, None) for n in _boot_steps(s, variant)]
            for i in range(len(s.begins)):
                steps += _begin_steps(s, i, variant)
            for nxt, bad in steps:
                if bad:
                    broken.add(bad)
                if nxt not in seen:
                    seen.add(nxt)
                    stack.append(nxt)
    return broken, len(seen)


def test_the_claims_and_the_copy_keep_their_guarantees() -> None:
    broken, states = explore(None)
    assert broken == set()
    assert states > 300


def test_each_broken_variant_breaks_its_guarantee() -> None:
    for variant, guarantee in BROKEN.items():
        assert guarantee in explore(variant)[0], variant


if __name__ == "__main__":
    test_the_claims_and_the_copy_keep_their_guarantees()
    test_each_broken_variant_breaks_its_guarantee()
    print(f"run claims model: the guarantees hold over {explore(None)[1]} states, and each")
    print("broken variant fails")
