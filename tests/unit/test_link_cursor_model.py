"""Exhaustive model: under the Postgres memory authority, the code-link worker's cursors
(server/memory/app/code_link_cursors.py) leave no committed revision unlinked, and every
namespace catches up.

The mechanism modelled. Each scripted step is one tick, and every interleaving of a
scenario's scripts is explored.
  Postgres:   one org with namespaces `a` and `b`; memory `a1` lives in `a`. A commit
              starts, which stamps its committed_at, then takes its namespace's next seq
              and moves the memory's head; it stays open at most MARGIN ticks. A commit
              may sit on the primary alone until it replicates; a failover loses it, and
              the next commit takes its seq again. A restore drops the last commit, and
              `loom reconcile --restored postgres --apply` runs before any worker starts.
              Each revision owes its memory row to ClickHouse: the delivery publishes it,
              or parks it until a retry does.
  ClickHouse: a published row lands in `loom.memory`, and in the queue through the view
              while the view stands. A read that is not sequentially consistent may miss
              the last part acknowledged before it, and a replica behind on the marker is
              behind on the view's drop too. The queue's reader, the build before, links
              the published rows the queue holds after its cursor; it stops before this
              build's first pass. The view's drop waits for the marker.
  worker:     a pass reads its keys and the marker. With no marker and the view listed it
              runs the first pass, whose second half (the watermark read, the queue-tail
              read and the writes) is a step of its own and may stop after the cursors.
              Otherwise it reads the durable generations. Then it handles a newly
              configured repository and the rewinds, and runs one revision page and one
              rescan page of BATCH each, as a pass whose deadline comes after one page.
              A page reads the revisions after the cursor up to the generation, bounded
              as the journal's read is, by `committed_at >= at - MARGIN`. A link reads
              the memory's durable head; a new repository leaves every link stale. A
              refused org's cursors and entries hold.
  erasure:    a namespace erasure removes its memories, revisions and links, raises the
              generation with no revision, and deletes or keeps the cursor.
Guarantees, once every commit has replicated, every delivery has settled, the org is
active and passes have run: every memory's links come from its current head, or are gone
when it has none (LOST); every namespace's cursor stands at its generation, with no parked
seq or rescan entry left (BEHIND).

Variants that must fail, each in the scenario that shows it (`BROKEN`): first-pass cursors
at the generation; a repositioning that lists no parked seqs; a first pass that rescans no
namespace the queue names after the old cursor; a view dropped before the first pass; a
short share that keeps its cursor; a share whose cursor passes its unprocessed extra row;
a behind namespace that jumps to the generation; a repositioning that does not rescan its
namespace; a cursor written from a generation not yet on the standbys, then a failover; a
reconcile that keeps a cursor above its restored generation; a rescan or queue-tail read
that can miss a part acknowledged before it; a marker read that can miss the marker; a
refused org whose cursors advance; a journal read bounded by `committed_at >= at` with no
margin; a rescan that resumes an entry written again from where it had reached; and a
first pass that leaves out a repository configured after the queue reader's last pass. The
scenarios also check that a rewrite after a namespace erasure is linked whether the cursor
is deleted or kept, that a missing view taken as the marker skips nothing, and that a
first pass stopped before its marker skips nothing when it runs again.
"""

from __future__ import annotations

import copy
from collections.abc import Callable
from itertools import takewhile
from typing import Any

import pytest

BATCH = 1  # memory_code_links_batch: a page of one namespace, a share of one revision
MARGIN = 3  # the longest a transaction stays open, and the journal bound's margin
TTL = 4  # how long the queue keeps a row: the Behind rule's age
PASSES = 12  # the passes after the scripts, enough for every scenario to settle

LOST = "a memory's links are not from its current head"
BEHIND = "a namespace did not catch up"

Parked = tuple[tuple[int, int], ...]  # (seq, committed_at)
Cursor = tuple[int, int, Parked]  # seq, at, parked
Mark = tuple[int, int | None, Parked]  # watermark, owed_at, parked
ZERO: Cursor = (0, 0, ())
LAGGING = ("lagging_reads", "lagging_marker")


class World:
    """Postgres, ClickHouse and the worker's keys."""

    def __init__(self) -> None:
        self.t = 0
        self.rid = 0  # the last revision id, never reused
        self.active = True
        self.repos = self.seen_repos = 1
        self.gen: dict[str, int] = {}  # namespace -> its last seq on the primary
        self.durable: dict[str, int] = {}  # namespace -> its last seq on the standbys
        self.revs: dict[tuple[str, int], tuple[int, str, int]] = {}  # -> rid, memory, at
        self.opened: dict[str, int] = {}  # memory -> when its open commit started
        self.owed: dict[tuple[str, int], str] = {}  # (namespace, seq) -> owed or parked
        self.rows: tuple[tuple[str, int], ...] = ()  # loom.memory: (memory, rid)
        self.queue: tuple[tuple[str, str], ...] = ()  # (namespace, memory)
        self.qcur = 0  # the queue reader's cursor
        self.view = True
        self.marker = False
        self.pending = False  # the first pass's second half is still to run
        self.cursors: dict[str, Cursor] = {}
        self.entries: dict[str, str | None] = {}  # "" (the org) or a namespace -> after
        self.links: dict[str, int | str | None] = {}  # memory -> rid, "stale" or None
        self.mems: frozenset[str] = frozenset()

    def clone(self) -> World:
        w = copy.copy(self)
        for name in ("gen", "durable", "revs", "opened", "owed", "cursors", "entries", "links"):
            setattr(w, name, dict(getattr(self, name)))
        return w

    def key(self) -> tuple[Any, ...]:
        return tuple(
            tuple(sorted(v.items())) if isinstance(v, dict) else v for v in vars(self).values()
        )

    def head(self, mem: str) -> int | None:
        """The rid of the memory's head, as a durable read finds it."""
        ns = mem[0]
        seqs = [s for (n, s), r in self.revs.items() if r[1] == mem and s <= self.durable.get(n, 0)]
        return self.revs[(ns, max(seqs))][0] if seqs else None


def _commit(w: World, mem: str, started: int, durable: bool = True) -> None:
    ns = mem[0]
    seq = w.gen[ns] = w.gen.get(ns, 0) + 1
    if durable:
        w.durable[ns] = seq  # replication keeps commit order
    w.rid += 1
    w.revs[(ns, seq)] = (w.rid, mem, started)
    w.owed[(ns, seq)] = "owed"
    w.mems |= {mem}


def _delivery(w: World, mem: str, state: str) -> tuple[str, int] | None:
    """The memory's first delivery in `state` a durable read finds."""
    ns = mem[0]
    seqs = [
        s
        for (n, s), d in w.owed.items()
        if n == ns and d == state and w.revs[(n, s)][1] == mem and s <= w.durable.get(n, 0)
    ]
    return (ns, min(seqs)) if seqs else None


def _publish(w: World, key: tuple[str, int]) -> None:
    del w.owed[key]
    rid, mem, _ = w.revs[key]
    w.rows += ((mem, rid),)
    if w.view:
        w.queue += ((key[0], mem),)


def _generations(w: World, v: str) -> dict[str, int]:
    """The generation read: each namespace's scope row on the standbys."""
    return dict(w.gen if v == "nondurable_generation" else w.durable)


def _behind(c: Cursor, generation: int) -> bool:
    return c[0] < generation or bool(c[2])


def _mark(w: World, v: str, ns: str, g: int, first: bool = False) -> Mark:
    """The namespace's link watermark, below its first owed delivery or else at `g`, and
    the parked seqs at or below it, one more than a batch."""
    top = min(g, w.durable.get(ns, 0))
    mine = sorted((s, d) for (n, s), d in w.owed.items() if n == ns and s <= top)
    owed = [s for s, d in mine if d == "owed"]
    if owed and not (first and v == "first_pass_at_generation"):
        wm, owed_at = owed[0] - 1, w.revs[(ns, owed[0])][2]
    else:
        wm, owed_at = g, None
    parked = tuple((s, w.revs[(ns, s)][2]) for s, d in mine if d == "parked" and s <= wm)
    return wm, owed_at, () if v == "unlisted_parked" else parked[: BATCH + 1]


def _repositioned(old: Cursor, mark: Mark, target: int, clock: int) -> Cursor:
    """`old` moved to `target`, listing at most a batch of parked seqs and stopping below
    the next one; `code_link_cursors.repositioned`."""
    wm, owed_at, parked_at = mark
    parked = sorted(dict(p for p in old[2] + parked_at if p[0] <= target).items())
    if len(parked) > BATCH:
        target, at = parked[BATCH][0] - 1, parked[BATCH][1]
        parked = parked[:BATCH]
    elif target == old[0]:
        at = old[1]
    elif target == wm and owed_at is not None:
        at = owed_at
    else:
        at = clock
    return target, min([at, *(a for _, a in parked)]), tuple(parked)


def _reposition(w: World, v: str, ns: str, mark: Mark, target: int, clock: int) -> None:
    if v != "reposition_unscanned":
        w.entries[ns] = None  # written first, after reset
    w.cursors[ns] = _repositioned(w.cursors.get(ns, ZERO), mark, target, clock)


def _link(w: World, mem: str) -> None:
    w.links[mem] = w.head(mem)


def _new_repositories(w: World, v: str, gens: dict[str, int], clock: int) -> None:
    if w.repos == w.seen_repos:
        return
    if not (v == "rescan_resumes" and "" in w.entries):
        w.entries[""] = None
    for ns in sorted(w.cursors):
        if ns in gens:
            mark, old = _mark(w, v, ns, gens[ns]), w.cursors[ns]
            w.cursors[ns] = _repositioned(old, mark, min(old[0], mark[0]), clock)
    w.seen_repos = w.repos  # acknowledged once the entry and the cursors are written


def _rewinds(w: World, v: str, gens: dict[str, int], clock: int) -> None:
    for ns in sorted(w.cursors):
        g = gens.get(ns, 0)
        if w.active and w.cursors[ns][0] > g:
            mark = _mark(w, v, ns, g)
            _reposition(w, v, ns, mark, mark[0], clock)


def _page(w: World, v: str, gens: dict[str, int], clock: int) -> None:
    """One revision page: a share of the first namespace behind."""
    behind = [ns for ns, g in sorted(gens.items()) if _behind(w.cursors.get(ns, ZERO), g)]
    if not w.active:
        if v == "refused_advances":
            w.cursors.update((ns, (gens[ns], clock, ())) for ns in behind)
        return
    if not behind:
        return
    ns = behind[0]
    g = gens[ns]
    seq, at, parked = w.cursors.get(ns, ZERO)
    low = at - (0 if v == "no_margin" else MARGIN)

    def readable(s: int) -> bool:
        r = w.revs.get((ns, s))
        return r is not None and s <= w.durable.get(ns, 0) and low <= r[2] <= clock

    took = [s for s, _ in parked[:BATCH] if readable(s)]
    full = len(parked) > BATCH
    news: list[int] = []
    extra = None
    if not full:
        room = BATCH - len(parked)
        after = sorted(s for n, s in w.revs if n == ns and seq < s <= g and readable(s))
        news, extra = after[:room], (after[room] if len(after) > room else None)
        full = extra is not None
        if after and w.revs[(ns, after[0])][2] < clock - TTL:  # the Behind rule
            mark = _mark(w, v, ns, g)
            target = g if v == "behind_to_generation" else mark[0]
            if target > seq:
                _reposition(w, v, ns, mark, target, clock)
                return
    for s in took + news:
        _link(w, w.revs[(ns, s)][1])
    if not full:
        if v != "short_share_kept":
            w.cursors[ns] = (g, clock, ())
        return
    last = extra if v == "extra_row_passed" else (news[-1] if news else None)
    if last is not None:
        seq, at = last, w.revs[(ns, last)][2]
    left = parked[BATCH:]
    w.cursors[ns] = (seq, min([at, *(a for _, a in left)]), left)


def _rescan(w: World, lag: bool) -> None:
    """One rescan page: BATCH identities, out of `loom.memory`'s rows and the live links, of
    the first entry alone from its `after` when its read has started, else of it and the
    next entries not started, up to BATCH of them, read as one range. Each entry read to its
    end before where the page stopped goes; one that holds where it stopped notes it."""
    if not w.active or not w.entries:
        return
    rows = w.rows[:-1] if lag else w.rows
    held = sorted({m for m, _ in rows} | {m for m, r in w.links.items() if r is not None})
    keys = sorted(w.entries)
    after = w.entries[keys[0]]
    if after is None:
        group = list(takewhile(lambda k: w.entries[k] is None, keys[:BATCH]))
    else:
        group = keys[:1]
    ranged = [m for m in held if any(m.startswith(k) for k in group)]
    got = [m for m in ranged if after is None or m > after][:BATCH]
    for m in got:
        _link(w, m)
    last = got[-1] if len(got) == BATCH else None
    for key in group:
        if last is None or (key and key < last and not last.startswith(key)):
            del w.entries[key]
        elif last.startswith(key):
            w.entries[key] = last


def _rest(w: World, v: str, lag: bool, gens: dict[str, int], first: bool) -> None:
    """A pass after its generation read."""
    clock = w.t
    if not gens:  # no namespace of the org: a deleted org's keys go
        w.cursors.clear()
        w.entries.clear()
    if first and v == "first_pass_skips_repositories":
        w.seen_repos = w.repos  # acknowledged with nothing written
    else:
        _new_repositories(w, v, gens, clock)
    _rewinds(w, v, gens, clock)
    _page(w, v, gens, clock)
    _rescan(w, lag and v == "lagging_reads")


def _pass(w: World, v: str, lag: bool) -> None:
    stale = lag and v == "lagging_marker" and w.marker
    marker = w.marker and not stale
    if not marker and (w.view or stale):
        w.pending = True
        return
    w.marker = True
    _rest(w, v, lag, _generations(w, v), first=False)


def _finish(w: World, v: str, lag: bool, stop: bool) -> list[World]:
    """The first pass's second half; with `stop`, also the pass stopped after its
    cursors and before its marker."""
    w.pending = False
    gens = _generations(w, v)
    clock = w.t
    marks = {ns: _mark(w, v, ns, g, first=True) for ns, g in gens.items()}
    tail = w.queue[w.qcur : len(w.queue) - (1 if lag and v == "lagging_reads" else 0)]
    if v != "no_first_pass_rescan":
        w.entries.update((ns, None) for ns, _ in tail)
    for ns, mark in marks.items():
        cursor = _repositioned(ZERO, mark, mark[0], clock)
        if cursor != ZERO:
            w.cursors[ns] = cursor
    stopped = [w.clone()] if stop else []
    w.marker = True
    _rest(w, v, lag, gens, first=True)
    return [*stopped, w]


def _old_reader(w: World) -> None:
    for _, mem in w.queue[w.qcur :]:
        w.links[mem] = max(r for m, r in w.rows if m == mem)
    w.qcur = len(w.queue)


def _erase(w: World, ns: str, keep: bool) -> None:
    for key in [k for k in w.revs if k[0] == ns]:
        del w.revs[key]
        w.owed.pop(key, None)
    w.links.update((m, None) for m in w.mems if m[0] == ns)
    w.rows = tuple(r for r in w.rows if r[0][0] != ns)
    w.gen[ns] += 1  # the generation rises with no revision
    w.durable[ns] = w.gen[ns]
    w.entries.pop(ns, None)
    if not keep:
        w.cursors.pop(ns, None)


def _restore(w: World, v: str) -> None:
    ns, seq = max(w.revs, key=lambda k: w.revs[k][0])
    del w.revs[(ns, seq)]
    w.owed.pop((ns, seq), None)
    w.gen[ns] = w.durable[ns] = seq - 1
    for n in sorted(w.cursors):  # loom reconcile --restored postgres --apply
        if w.cursors[n][0] > w.durable.get(n, 0) and v != "reconcile_keeps":
            w.entries[n] = None
            del w.cursors[n]


def _apply(w: World, v: str, event: tuple[Any, ...]) -> list[World] | None:
    """The worlds after `event`: None while it cannot happen yet, [] when the
    interleaving cannot happen."""
    kind = event[0]
    lags = (False, True) if v in LAGGING else (False,)
    if kind in ("publish", "park") and _delivery(w, event[1], "owed") is None:
        return None
    if kind == "retry" and _delivery(w, event[1], "parked") is None:
        return None
    if kind in ("pass", "old") and w.pending:
        return None
    if kind == "restore" and not w.revs:
        return None
    if kind == "pass":
        out = []
        for lag in lags:
            n = _tick(w)
            _pass(n, v, lag)
            out.append(n)
        return out
    n = _tick(w)
    if kind == "commit":
        _commit(n, event[1], n.t)
    elif kind == "local":
        _commit(n, event[1], n.t, durable=False)
    elif kind == "start":
        n.opened[event[1]] = n.t
    elif kind == "take":
        if n.t - n.opened[event[1]] > MARGIN:
            return []
        _commit(n, event[1], n.opened.pop(event[1]))
    elif kind in ("publish", "retry"):
        _publish(n, _delivery(n, event[1], "owed" if kind == "publish" else "parked") or ("", 0))
    elif kind == "park":
        n.owed[_delivery(n, event[1], "owed") or ("", 0)] = "parked"
    elif kind == "old":
        _old_reader(n)
    elif kind == "drop":
        if n.marker or v == "early_drop":
            n.view = False
    elif kind == "repo":
        n.repos += 1
        n.links.update((m, "stale") for m, r in n.links.items() if r is not None)
    elif kind in ("suspend", "activate"):
        n.active = kind == "activate"
    elif kind == "age":
        n.t += TTL
    elif kind == "failover":
        for key in [k for k in n.revs if k[1] > n.durable.get(k[0], 0)]:
            del n.revs[key]
            n.owed.pop(key, None)
        n.gen = dict(n.durable)
    elif kind == "restore":
        _restore(n, v)
    elif kind == "erase":
        _erase(n, event[1], event[2])
    return [n]


def _tick(w: World) -> World:
    n = w.clone()
    n.t += 1
    return n


def _settle(w: World, v: str) -> set[str]:
    """Replicate, deliver, reactivate and run passes; the guarantees that then fail."""
    w = w.clone()
    w.active = True
    w.opened.clear()
    w.durable = dict(w.gen)
    for key in sorted(w.owed):
        _publish(w, key)
    for _ in range(PASSES):
        if w.pending:
            _finish(w, v, False, stop=False)
        else:
            _pass(w, v, False)
    broken = set()
    if any(w.links.get(m) != w.head(m) for m in w.mems):
        broken.add(LOST)
    if w.entries or w.pending:
        broken.add(BEHIND)
    for ns, g in w.durable.items():
        if w.cursors.get(ns, ZERO)[0] != g or w.cursors.get(ns, ZERO)[2]:
            broken.add(BEHIND)
    return broken


def _running(*mems: str) -> World:
    """After the first pass and the view's drop, with `mems` committed, published and
    linked, and their namespaces' cursors at their generations."""
    w = World()
    w.marker, w.view = True, False
    for m in mems:
        w.t += 1
        _commit(w, m, w.t)
        _publish(w, (m[0], w.gen[m[0]]))
        _link(w, m)
    w.cursors.update((ns, (g, w.t, ())) for ns, g in w.gen.items())
    return w


def _view_gone() -> World:
    """Before the first pass, with the view dropped by hand and `a1` linked."""
    w = World()
    w.view = False
    _commit(w, "a1", 0)
    _publish(w, ("a", 1))
    _link(w, "a1")
    return w


Script = tuple[tuple[Any, ...], ...]

SCENARIOS: dict[str, tuple[Callable[[], World], tuple[Script, ...]]] = {
    "upgrade": (
        World,
        (
            (("commit", "a1"), ("publish", "a1")),
            (("drop",),),
            (("old",), ("pass",), ("pass",)),
        ),
    ),
    "parked": (
        World,
        (
            (("commit", "a1"), ("park", "a1"), ("retry", "a1")),
            (("commit", "a2"), ("park", "a2")),
            (("old",), ("pass",), ("pass",)),
        ),
    ),
    "upgrade_repository": (
        World,
        (
            (("commit", "a1"), ("publish", "a1")),
            (("repo",),),
            (("drop",),),
            (("old",), ("pass",), ("pass",)),
        ),
    ),
    "shares": (lambda: _running(), ((("commit", "a1"), ("commit", "a2")), (("pass",), ("pass",)))),
    "journal": (
        lambda: _running(),
        ((("start", "a2"), ("take", "a2")), (("commit", "a1"),), (("pass",), ("pass",))),
    ),
    "behind": (
        lambda: _running(),
        (
            (("commit", "a1"), ("publish", "a1"), ("age",), ("commit", "a2")),
            (("pass",), ("pass",)),
        ),
    ),
    "failover": (
        lambda: _running("b1"),
        ((("local", "a1"), ("failover",), ("commit", "a2")), (("pass",), ("pass",))),
    ),
    "restore": (
        lambda: _running(),
        (
            (("commit", "a1"), ("publish", "a1"), ("restore",), ("commit", "a2")),
            (("pass",), ("pass",)),
        ),
    ),
    "refused": (
        lambda: _running(),
        ((("suspend",), ("commit", "a1"), ("activate",)), (("pass",), ("pass",))),
    ),
    "repository": (
        lambda: _running("a1", "a2"),
        ((("repo",), ("repo",)), (("commit", "a3"),), (("pass",), ("pass",), ("pass",))),
    ),
    "erasure": (
        lambda: _running("a1"),
        ((("erase", "a", False), ("commit", "a2")), (("pass",), ("pass",))),
    ),
    "erasure_keeps_cursor": (
        lambda: _running("a1"),
        ((("erase", "a", True), ("commit", "a2")), (("pass",), ("pass",))),
    ),
    "view_gone": (
        _view_gone,
        ((("age",), ("commit", "a2"), ("publish", "a2")), (("pass",), ("pass",))),
    ),
}

# Each broken variant, the scenario that shows it and the guarantee it breaks.
BROKEN = {
    "first_pass_at_generation": ("upgrade", LOST),
    "unlisted_parked": ("parked", LOST),
    "no_first_pass_rescan": ("upgrade", LOST),
    "early_drop": ("upgrade", LOST),
    "short_share_kept": ("shares", BEHIND),
    "extra_row_passed": ("shares", LOST),
    "behind_to_generation": ("behind", LOST),
    "reposition_unscanned": ("behind", LOST),
    "nondurable_generation": ("failover", LOST),
    "reconcile_keeps": ("restore", LOST),
    "lagging_reads": ("upgrade", LOST),
    "lagging_marker": ("upgrade", LOST),
    "refused_advances": ("refused", LOST),
    "no_margin": ("journal", LOST),
    "rescan_resumes": ("repository", LOST),
    "first_pass_skips_repositories": ("upgrade_repository", LOST),
}


def explore(v: str, scenario: str) -> set[str]:
    """Every guarantee some interleaving of the scenario's scripts breaks."""
    setup, scripts = SCENARIOS[scenario]
    broken: set[str] = set()
    seen: set[tuple[Any, ...]] = set()
    stack = [(setup(), (0,) * len(scripts))]
    while stack:
        w, at = stack.pop()
        key = (w.key(), at)
        if key in seen:
            continue
        seen.add(key)
        steps = []
        if w.pending:
            for lag in (False, True) if v in LAGGING else (False,):
                steps += [(n, at) for n in _finish(_tick(w), v, lag, stop=True)]
        moved = w.pending
        for i, script in enumerate(scripts):
            if at[i] < len(script):
                after = _apply(w, v, script[at[i]])
                if after is not None:
                    moved = True
                    steps += [(n, at[:i] + (at[i] + 1,) + at[i + 1 :]) for n in after]
        if not moved:
            broken |= _settle(w, v)
        stack += steps
    return broken


@pytest.mark.parametrize("scenario", SCENARIOS)
def test_the_cursors_keep_their_guarantees(scenario: str) -> None:
    assert explore("correct", scenario) == set()


@pytest.mark.parametrize("variant", BROKEN)
def test_each_broken_variant_breaks_its_guarantee(variant: str) -> None:
    scenario, guarantee = BROKEN[variant]
    assert guarantee in explore(variant, scenario)
