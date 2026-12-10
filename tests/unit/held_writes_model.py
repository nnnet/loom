#!/usr/bin/env python3
"""Explicit-state model of held writes (docs/architecture/storage-authority.md, "Held
writes"), on the Postgres write path as `pg_memory.commit_versions` runs it: the policy
generations held shared and checked, the heads locked by key, then the namespace's
generation row (an erasure of the scope locks it too) and the idempotency row, all in
one transaction.

Breadth-first search over every interleaving of the actors' atomic steps, with a crash
injected at every step (a crashed actor restarts from durable state only). A Postgres
transaction is one atomic step; work outside a transaction (a read, an embed, a scan)
is its own step, so other actors interleave between a read and the commit that relies
on it.

Run:  ulimit -v 2000000; timeout 900 python3 tests/unit/held_writes_model.py
      python3 tests/unit/held_writes_model.py --list-mutations
      python3 tests/unit/held_writes_model.py --mutate NAME        (expects a violation)
      python3 tests/unit/held_writes_model.py --mutation-sweep     (every flag, one at a time)

Abstractions (each one sound for the invariants checked):
- Stamps. One global logical clock stamps every commit: a direct commit's seq, a held
  write's `held_at`, an erasure ledger entry's times, a lease token. Only order and
  equality of stamps matter, so each state's stamps are renamed to 1000, 1001, ... in
  order (a symmetry reduction that keeps every comparison).
- The namespace generation is the stamp of the key's head (`memory_current.seq`):
  "generation-checked at admission" compares the key's head order with `held_at`. An
  admitted held write takes its place in commit order at its hold, so its head carries
  `held_at` as its order: a newer held write of the key is not superseded by an older
  one's admission, while any commit on the key after the hold (a direct write, delete,
  pin, update_by_id) is newer and supersedes it.
- The conflict verdict (codes-first scan, pairwise checks) is fixed per writer in the
  scenario (`admit` or `merge`); a gap check that clears is assumed, since held writes do
  not change it.
- Time for the sweep's bound is a tick of 60 s; the sweep must finish one run per tick
  (the worker supervisor restarts a crashed loop within the tick), so "gone within
  2 minutes" is "gone before the clock reaches the completion tick + 2".
- Steps merged because nothing between them changes a decision: the idempotency claim
  with the request's read; the worker's lease, batch read and scan (every check that
  matters is repeated in each item's commit); the lease release with the batch's last
  commit. The clock and the sweep start at the first erasure's completion.
- Crashes: one per run, at any step of any actor (BFS branches on it at every state).
  A lease runs out freely once its holder crashed, and once (a stall) for a live one.
- The visited set keeps 64-bit state hashes (collision odds about 1e-7 at this size);
  traces are rebuilt by replaying successor indexes, so they are exact.
- The ClickHouse projection holds only held writes' revisions (`deliv`: a revision
  with a `memory_deliveries` row; `proj`: published, what ClickHouse serves). A direct
  commit's publication is not tracked: held writes do not change it, and search serving the
  old content while a write is held is the projection holding no held revision. The
  `pg_delivery` actor is build N-1's, which knows nothing of `memory_held_writes`; N's
  behaves the same on delivery rows. A publication is one step, and an erasure deletes
  its scope's delivery rows and published revisions in its Postgres step: the race
  between them is pg_delivery's existing fence (the eraser waits out the leases of the
  delivery rows it deletes), which held writes do not change.
- Redaction, the 7-day retention of a verdict and ClickHouse down are not modelled
  (the design leaves ClickHouse down out of held writes).

Readings of the design the model fixes (each one a flag; flipping it fails):
- "an erasure ledger entry newer than their held_at": the entry's time is its
  completion, and an unfinished entry defers admission (`match_on_completion`,
  `defer_on_unfinished_erasure`). Comparing with the request time admits content an
  N-1 erasure covered: a held write committed after the request and before the
  deletion step, or between a crashed erasure's deletion and its re-run. Consequence:
  a held write committed in the scope while an N-1 erasure is unfinished is removed
  too, though a direct write committed after the deletion step stays.
- A held write an erasure removes answers `held_status` not found: the erasure deletes
  the row, so "exactly one verdict visible" counts not found as that write's end.
- The bounds count held writes still waiting, inside the hold's commit, with the org
  count serialized across the org's namespaces (`bound_check_in_hold_txn`,
  `org_bound_lock`): a count outside the transaction, or per namespace only, lets
  concurrent holds pass either bound. The `bounds` scenario sets the two bounds equal,
  so the org bound fires first whenever the namespace bound would; `bounds-ns` sets
  the namespace bound below the org bound, so only it stops a second holder in a
  namespace (`ns_bound_check`, `bound_before_store`).
- "Not a revision, no delivery row": the held write's revision and delivery row are
  written by the admission's commit, with the head and the verdict
  (`held_not_a_revision`).
- `lease_fence` and `verdict_once` each cover the other: either alone keeps one
  verdict per held write; flipping both fails (`--mutate lease_fence --mutate
  verdict_once`).
"""

from __future__ import annotations

import argparse
import re
import sys
import time

# ---------------------------------------------------------------------------------------
# Design rules. Each one is a flag so a mutation is one flip (`--mutate NAME`).
# ---------------------------------------------------------------------------------------
DESIGN = {
    # Design, "Admission worker" + closing line "a head never moves before its verdict": the
    # normal commit moves the head and records the verdict on the held row in one
    # transaction. Mutation: the head moves in one transaction, the verdict lands in the
    # next one.
    "verdict_with_head": True,
    # Design, "Order": a commit on the key after the hold advances its generation and the
    # older held write is dropped as `superseded` (generation-checked at admission).
    "supersede_check": True,
    # Design, "Order": held writes of one key are admitted in commit order: the batch runs
    # oldest `held_at` first and the commit skips a write while an older one of its key
    # waits. Mutation: the batch runs newest first and nothing skips.
    "admit_in_commit_order": True,
    # Design, "Order" ("generation-checked at admission") and "Erasure and policy" ("at
    # admission the worker re-checks"): every re-check runs inside the admission's
    # commit transaction. Mutation: the re-checks are evaluated on the batch read.
    "rechecks_in_commit": True,
    # Design, "Erasure and policy": the worker re-checks the erasure ledger and drops a held
    # write whose `held_at` precedes a matching erasure.
    "recheck_erasure_ledger": True,
    # Design, "Erasure and policy": ... and `erased_memories` (the write targets an erased id).
    "recheck_erased_ids": True,
    # Design, "Erasure and policy": ... and the blacklist: refused when it now refuses it.
    "recheck_blacklist": True,
    # Design, "Erasure and policy": ... and the policy generation (`check_policy`): a
    # blacklist or access change since the batch read sends the batch back to its read,
    # whose guards run again (`pg_admission.restart_on_policy`). Only this check sees a
    # writer's revoked grant.
    "recheck_policy_generation": True,
    # Design, "Erasure and policy": every erasure scope deletes its held writes (build N's
    # eraser, in its Postgres step, under the scope's generation lock).
    "erase_held_rows": True,
    # Design, "Erasure and policy": `held_erasure_sweep`, every 60 s, needs no embedder,
    # deletes held writes matching an erasure ledger entry newer than their `held_at`.
    "held_erasure_sweep": True,
    # Design, "Erasure and policy", "an erasure ledger entry newer than their held_at": the
    # entry's time compared with `held_at` is its completion (`completed_at`), the first
    # time stamped after its Postgres step deleted the scope. Mutation: its request time,
    # which leaves a held write committed between an N-1 erasure's request and its
    # deletion step behind (the N-1 eraser does not delete it, nor does the re-check).
    "match_on_completion": True,
    # Same rule, an unfinished entry: its completion time is not known yet, so a held
    # write in its scope waits (admission deferred) until the entry completes.
    # Mutation: an unfinished entry matches nothing.
    "defer_on_unfinished_erasure": True,
    # Design, "Bounds": past the namespace or org bound the write answers 503 before anything
    # is stored.
    "held_bounds": True,
    # Design, "Bounds": the per-namespace bound is checked at all. Mutation: only the org
    # bound is checked.
    "ns_bound_check": True,
    # Design, "Bounds": "past either, the write answers 503 before anything is stored": both
    # bounds are checked before the held row is inserted. Mutation: the namespace bound
    # is checked after the insert, so the row stays behind a 503.
    "bound_before_store": True,
    # Design, "Storage": a held write lives in `memory_held_writes` only, "not a revision, no
    # delivery row, so N-1's pg_delivery cannot publish it"; its revision and delivery
    # row are written by the admission's commit. Mutation: the hold stores a revision
    # with a delivery row, which build N-1's pg_delivery publishes before the verdict.
    "held_not_a_revision": True,
    # Design, "Bounds": the count is taken inside the hold's commit, under the namespace's
    # generation lock. Mutation: counted at the request's read, before the transaction.
    "bound_check_in_hold_txn": True,
    # Design, "Bounds" (per org): the org count is serialized across the org's namespaces
    # (an org-level lock in the hold's commit). Mutation: two holds in different
    # namespaces each count the org without seeing the other.
    "org_bound_lock": True,
    # Design, "Answer": the hold commits the idempotency key's answer (`admission: "held"`
    # with the held id) in its transaction, so a retry replays it.
    "idempotent_held_answer": True,
    # Design, "Not held": memory.delete and memory.pin need no embedding and commit directly.
    "delete_pin_direct": True,
    # Design, "Not held": memory.bulk_set answers 503 per item as today.
    "bulk_set_not_held": True,
    # Design, "Admission worker": leased; the commit checks it still holds the lease (its
    # token), so a worker whose lease ran out commits nothing.
    "lease_fence": True,
    # Design, "Verdict visible": a held write gets one verdict: the commit sets it only on a
    # row that has none (`WHERE verdict IS NULL`).
    "verdict_once": True,
}
DEFAULT_DESIGN = dict(DESIGN)

# ---------------------------------------------------------------------------------------
# World constants
# ---------------------------------------------------------------------------------------
KEYS = ("a", "b", "c")  # 'a' and 'b' in namespace ns0, 'c' in ns1; one org
NS_OF = {"a": "ns0", "b": "ns0", "c": "ns1"}
NAMESPACES = ("ns0", "ns1")
KI = {k: i for i, k in enumerate(KEYS)}
S0 = 1000  # stamps are ints >= S0; every other int in a state is small
TMAX = 3  # ticks of 60 s the clock runs through
BATCH_MAX = 3
PROGRESS = False

# Head tuple: (src, order, mid, deleted, pinned, via_held); src and mid are (who, stamp)
H_SRC, H_ORDER, H_MID, H_DEL, H_PIN, H_VIA = range(6)
# Held row tuple: (held_at, client, key, op, mid, verdict)
R_AT, R_CLIENT, R_KEY, R_OP, R_MID, R_VERDICT = range(6)
# Ledger entry: (eid, build, scope, requested_at, completed_at (0: unfinished), ctick)
E_ID, E_BUILD, E_SCOPE, E_REQ, E_DONE, E_TICK = range(6)

FIELDS = (
    "heads",  # per key: head tuple or None
    "held",  # sorted tuple of held rows (memory_held_writes)
    "ledger",  # erasure ledger entries
    "erased_mids",  # erased_memories
    "bl",  # blacklist: client contents it refuses
    "revoked",  # writers whose writer grant was revoked (an access change)
    "pgen",  # policy generation (org '*')
    "emb",  # embedder up?
    "outages",  # embedder outages left
    "lease",  # (token, holder, expired)
    "stalls",  # lease expiries of a live holder left
    "crash",  # crashes left
    "idem",  # per writer: None | ('run',) | ('held', hid) | ('ok', src)
    "nslock",  # per namespace: holder of the generation lock across steps ('' free)
    "now",  # tick
    "swept",  # the sweep finished its run this tick
    "retries",  # per writer: 503 retries left (client side, survives a crash)
    "loc",  # per actor: volatile state
    "deliv",  # hids of held writes' revisions with a `memory_deliveries` row (undelivered)
    "proj",  # hids of held writes' revisions published to ClickHouse (what it serves)
    # ghosts (not part of the system, read by the invariants)
    "erased",  # ((src, eid), ...): content stored in an erasure's scope at its deletion
    "removed",  # hids removed by an erasure, the sweep or an admission's erasure drop
    "made",  # every hid ever held
    "stores",  # per writer: stores in the current idempotency epoch
    "got",  # per writer: the answer received in the current idempotency epoch
    "n",  # number of distinct stamps (derived; the next stamp is S0 + n)
)
FI = {f: i for i, f in enumerate(FIELDS)}


# ---------------------------------------------------------------------------------------
# Scenarios: every interleaving within each is explored; their union covers every actor.
# writers: name -> (op, key, conflict verdict); op in set | update | bulk
# ---------------------------------------------------------------------------------------
SCENARIOS = [
    dict(
        name="order",
        doc="two held writes of one key, a delete or pin, two leased workers, a blacklist "
        "change or a writer's access revoked, polling and idempotent retries",
        writers={"A": ("set", "a", "admit"), "B": ("update", "a", "admit")},
        dp={"C": ("a", ("delete", "pin"))},
        workers=("W1", "W2"),
        erasers=(),
        scopes=(),
        sweep=False,
        delivery=True,
        blacklist=("B",),
        revoke=("A",),
        ns_bound=2,
        org_bound=2,
        crash=1,
        outages=1,
        stalls=1,
        retries=0,
    ),
    dict(
        name="erasure-N",
        doc="build N's eraser over a key or the namespace against held writes on two "
        "keys (one merged), the worker, the embedder outage",
        # 'b' starts with no memory: D's held write carries no id, so only the erasure
        # ledger re-check (not erased_memories) can tie it to an erasure.
        writers={"A": ("set", "a", "merge"), "D": ("set", "b", "admit")},
        heads=("a", "c"),
        dp={},
        workers=("W1",),
        erasers=(("EN", "N"),),
        scopes=(("key", "a"), ("ns", "ns0")),
        sweep=False,
        delivery=True,
        blacklist=(),
        ns_bound=2,
        org_bound=2,
        crash=1,
        outages=1,
        stalls=0,
        retries=0,
    ),
    dict(
        name="erasure-N-1",
        doc="build N-1's eraser (unaware of held writes) over a key or the namespace, the "
        "sweep and its clock, held writes on two keys (one merged, one on a key with no memory yet), the worker, the "
        "embedder outage",
        # 'b' starts with no memory: D's held write carries no id, so only the erasure
        # ledger re-check (not erased_memories) can tie it to an erasure.
        writers={"A": ("set", "a", "merge"), "D": ("set", "b", "admit")},
        heads=("a", "c"),
        dp={},
        workers=("W1",),
        erasers=(("EO", "N-1"),),
        scopes=(("key", "a"), ("ns", "ns0")),
        sweep=True,
        delivery=True,
        blacklist=(),
        ns_bound=2,
        org_bound=2,
        crash=1,
        outages=1,
        stalls=0,
        retries=0,
    ),
    dict(
        name="erasure-policy",
        doc="an N-1 erasure of the key against a held update_by_id and a held set, a "
        "blacklist change, the sweep and its clock",
        writers={"A": ("set", "a", "admit"), "B": ("update", "a", "admit")},
        dp={},
        workers=("W1",),
        erasers=(("EO", "N-1"),),
        scopes=(("key", "a"),),
        sweep=True,
        delivery=True,
        blacklist=("A",),
        ns_bound=2,
        org_bound=2,
        crash=1,
        outages=1,
        stalls=0,
        retries=0,
    ),
    dict(
        name="bounds",
        doc="holders in two namespaces against the namespace and org bounds, bulk_set, 503 retries",
        writers={
            "A": ("set", "a", "admit"),
            "B": ("set", "b", "admit"),
            "E": ("set", "c", "admit"),
            "F": ("bulk", "b", "admit"),
        },
        dp={},
        workers=("W1",),
        erasers=(),
        scopes=(),
        sweep=False,
        delivery=False,
        blacklist=(),
        ns_bound=2,
        org_bound=2,
        crash=1,
        outages=1,
        stalls=0,
        retries=1,
    ),
    dict(
        name="bounds-ns",
        doc="two holders in one namespace and one in the other against a namespace bound "
        "below the org bound, 503 retries",
        # The bounds scenario has the two bounds equal, so the org bound fires first
        # whenever the namespace bound would: here only the namespace bound stops B.
        writers={
            "A": ("set", "a", "admit"),
            "B": ("set", "b", "admit"),
            "E": ("set", "c", "admit"),
        },
        dp={},
        workers=("W1",),
        erasers=(),
        scopes=(),
        sweep=False,
        delivery=False,
        blacklist=(),
        ns_bound=1,
        org_bound=2,
        crash=1,
        outages=1,
        stalls=0,
        retries=1,
    ),
]


def prepare(sc):
    sc = dict(sc)
    sc["wnames"] = tuple(sc["writers"])
    sc["widx"] = {w: i for i, w in enumerate(sc["wnames"])}
    actors = []
    for w in sc["wnames"]:
        actors.append(("writer", w))
    for d in sc["dp"]:
        actors.append(("dp", d))
    for w in sc["workers"]:
        actors.append(("worker", w))
    for eid, _build in sc["erasers"]:
        actors.append(("eraser", eid))
    if sc["sweep"]:
        actors.append(("sweep", "SW"))
    if sc["blacklist"] or sc.get("revoke"):
        actors.append(("blacklister", "BL"))
    if sc["delivery"]:
        actors.append(("delivery", "PD"))
    sc["actors"] = tuple(actors)
    sc["wai"] = {w: actors.index(("writer", w)) for w in sc["wnames"]}
    sc["builds"] = dict(sc["erasers"])
    sc["semantic"] = {w: v[2] for w, v in sc["writers"].items()}
    return sc


def initial(sc):
    nw = len(sc["wnames"])
    loc = []
    for kind, _name in sc["actors"]:
        loc.append(RESTART_LOC[kind])
    heads = tuple(
        ((f"init_{k}", S0), S0, (f"init_{k}", S0), False, False, False)
        if k in sc.get("heads", KEYS)
        else None
        for k in KEYS
    )
    d = dict(
        heads=heads,
        held=(),
        ledger=(),
        erased_mids=(),
        bl=(),
        revoked=(),
        pgen=0,
        emb=True,
        outages=sc["outages"],
        lease=(0, "", False),
        stalls=sc["stalls"],
        crash=sc["crash"],
        idem=(None,) * nw,
        nslock=("", ""),
        now=0,
        swept=False,
        retries=(sc["retries"],) * nw,
        loc=tuple(loc),
        deliv=(),
        proj=(),
        erased=(),
        removed=(),
        made=(),
        stores=(0,) * nw,
        got=(None,) * nw,
        n=1,
    )
    return d


RESTART_LOC = {
    "writer": ("start",),
    "dp": ("start",),
    "worker": ("idle", 0),
    "eraser": ("idle",),
    "sweep": ("read",),
    "blacklister": ("idle",),
    "delivery": ("run",),
}


# ---------------------------------------------------------------------------------------
# Canonical form: stamps renamed in order (symmetry over absolute clock values)
# ---------------------------------------------------------------------------------------
# Every stamp is an int >= 1000 and every other int in a state is below it; names hold
# no digits. So the stamps are the numbers of four or more digits in the state's repr.
_STAMP = re.compile(r"(?<![\w.])\d{4,}(?![\w.])")


def _remap(x, m):
    t = type(x)
    if t is int:
        return m.get(x, x)
    if t is tuple:
        out = tuple(_remap(y, m) for y in x)
        return out
    return x


def canon(d):
    t = tuple(d[f] for f in FIELDS[:-1])
    acc = set(map(int, _STAMP.findall(repr(t))))
    n = len(acc)
    if acc and (min(acc) != S0 or max(acc) != S0 + n - 1):
        m = {v: S0 + i for i, v in enumerate(sorted(acc))}
        t = _remap(t, m)
    return t + (n,)


def thaw(t):
    return dict(zip(FIELDS, t, strict=True))


# ---------------------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------------------
def fresh(t):
    s = S0 + t["n"]
    t["n"] += 1
    return s


def tset(tup, i, v):
    return tup[:i] + (v,) + tup[i + 1 :]


def set_loc(t, ai, v):
    t["loc"] = tset(t["loc"], ai, v)


def head(s, k):
    return s["heads"][KI[k]]


def set_head(t, k, h):
    t["heads"] = tset(t["heads"], KI[k], h)


def live(h):
    return h is not None and not h[H_DEL]


def protection(h):
    return None if h is None else (h[H_DEL], h[H_PIN])


def hid_of(row):
    return (row[R_CLIENT], row[R_AT])


def find_row(s, hid):
    for r in s["held"]:
        if r[R_CLIENT] == hid[0] and r[R_AT] == hid[1]:
            return r
    return None


def replace_row(t, row, new):
    t["held"] = tuple(new if r == row else r for r in t["held"] if not (r == row and new is None))


def add_sorted(tup, v):
    if v in tup:
        return tup
    return tuple(sorted(tup + (v,)))


def pending(s, ns=None):
    return sum(
        1 for r in s["held"] if r[R_VERDICT] is None and (ns is None or NS_OF[r[R_KEY]] == ns)
    )


def in_scope(scope, key):
    kind, val = scope
    return (kind == "key" and val == key) or (kind == "ns" and NS_OF[key] == val)


def key_of(sc, hid):
    """The key a held write (by its id) was written to."""
    client = hid[0]
    if client in sc["writers"]:
        return sc["writers"][client][1]
    return sc["dp"][client][0]


def entry_of(s, eid):
    for e in s["ledger"]:
        if e[E_ID] == eid:
            return e
    return None


def erasure_match(s, row):
    """The admission's erasure-ledger re-check: 'drop', 'defer' or None."""
    found = None
    for e in s["ledger"]:
        if not in_scope(e[E_SCOPE], row[R_KEY]):
            continue
        if DESIGN["match_on_completion"]:
            if e[E_DONE]:
                if row[R_AT] < e[E_DONE]:
                    return "drop"
            elif DESIGN["defer_on_unfinished_erasure"]:
                found = "defer"
        elif row[R_AT] < e[E_REQ]:
            return "drop"
    return found


def sweep_matches(s, row):
    """`held_erasure_sweep`: an erasure ledger entry newer than the row's held_at."""
    for e in s["ledger"]:
        if not in_scope(e[E_SCOPE], row[R_KEY]):
            continue
        if DESIGN["match_on_completion"]:
            if e[E_DONE] and row[R_AT] < e[E_DONE]:
                return True
        elif row[R_AT] < e[E_REQ]:
            return True
    return False


def admission_outcome(s, sc, row):
    """What the admission's commit decides for `row` against state `s`."""
    m = erasure_match(s, row) if DESIGN["recheck_erasure_ledger"] else None
    if m == "drop":
        return "drop"
    if DESIGN["recheck_erased_ids"] and row[R_MID] is not None and row[R_MID] in s["erased_mids"]:
        return "drop"
    if m == "defer":
        return "defer"
    if DESIGN["recheck_blacklist"] and row[R_CLIENT] in s["bl"]:
        return "refused"
    h = head(s, row[R_KEY])
    if DESIGN["supersede_check"]:
        if h is not None and h[H_ORDER] > row[R_AT]:
            return "superseded"
        if row[R_OP] == "update" and (not live(h) or h[H_MID] != row[R_MID]):
            return "superseded"
    if DESIGN["admit_in_commit_order"]:
        for r in s["held"]:
            if r[R_KEY] == row[R_KEY] and r[R_VERDICT] is None and r[R_AT] < row[R_AT]:
                return "skip"
    sem = sc["semantic"].get(row[R_CLIENT], "admit")
    return "admitted" if sem == "admit" else "merged"


def actionable(s, sc, ns):
    for r in s["held"]:
        if r[R_VERDICT] is None and NS_OF[r[R_KEY]] == ns:
            if admission_outcome(s, sc, r) not in ("skip", "defer"):
                return True
    return False


def receive(t, wi, answer):
    """The writer receives a final answer in its idempotency epoch."""
    g = t["got"][wi]
    if g is None:
        t["got"] = tset(t["got"], wi, answer)
    elif g != answer and g[0] != "MISMATCH":
        t["got"] = tset(t["got"], wi, ("MISMATCH", g, answer))


def answer_503(t, wi, ai):
    t["idem"] = tset(t["idem"], wi, None)
    left = t["retries"][wi]
    if left > 0:
        t["retries"] = tset(t["retries"], wi, left - 1)
        set_loc(t, ai, ("start",))
    else:
        set_loc(t, ai, ("done", ("503",)))


def release_ns_lock(t, name):
    t["nslock"] = tuple("" if h == name else h for h in t["nslock"])


def admit_head(t, row):
    """The head the admission of `row` commits (its order is its place at the hold),
    with its revision and that revision's delivery row in the same transaction."""
    hid = hid_of(row)
    old = head(t, row[R_KEY])
    mid = row[R_MID] if row[R_MID] is not None else hid
    pinned = bool(old and not old[H_DEL] and old[H_PIN])
    set_head(t, row[R_KEY], (hid, row[R_AT], mid, False, pinned, True))
    t["deliv"] = add_sorted(t["deliv"], hid)


# ---------------------------------------------------------------------------------------
# Actors
# ---------------------------------------------------------------------------------------
def writer_steps(s, sc, ai, name):
    op, key, _sem = sc["writers"][name]
    wi = sc["widx"][name]
    loc = s["loc"][ai]
    pc = loc[0]
    if pc == "start":
        # The request starts: the idempotency claim (a committed answer replays), then
        # the head and policy read (guards) and the embed, outside any transaction. The
        # claim and the read are one step: nothing another actor does between them
        # changes what the request decides.
        idem = s["idem"][wi]
        if idem is not None and idem[0] in ("held", "ok"):
            t = dict(s)
            receive(t, wi, idem)
            set_loc(t, ai, ("poll", idem[1]) if idem[0] == "held" else ("done", idem))
            yield f"{name}: retry replays the idempotency answer {idem[0]}", t
            return
        base = dict(s)
        base["idem"] = tset(base["idem"], wi, ("run",))
        yield from read_steps(base, sc, ai, name, op, key, wi, f"{name}: {op} {key}: claims, ")
        return
    if pc == "read":
        yield from read_steps(s, sc, ai, name, op, key, wi, f"{name}: {op} {key}: again, ")
        return
    if pc == "commit":
        # The healthy path: the normal commit (policy, generation lock, erased check,
        # head recheck, head + revision + idempotency answer).
        prot, mid, pgen, _counts = loc[1]
        t = dict(s)
        h = head(s, key)
        if s["pgen"] != pgen:
            set_loc(t, ai, ("read",))
            yield f"{name}: commit: policy generation moved, back to the guards", t
            return
        if mid is not None and mid in s["erased_mids"]:
            t["idem"] = tset(t["idem"], wi, None)
            set_loc(t, ai, ("done", ("not_found",)))
            yield f"{name}: commit: MemoryErased (404)", t
            return
        if protection(h) != prot:
            set_loc(t, ai, ("read",))
            yield f"{name}: commit: head moved, read again", t
            return
        if op == "update" and (not live(h) or h[H_MID] != mid):
            t["idem"] = tset(t["idem"], wi, None)
            set_loc(t, ai, ("done", ("not_found",)))
            yield f"{name}: commit: update_by_id target gone (404)", t
            return
        st = fresh(t)
        src = (name, st)
        pinned = bool(live(h) and h[H_PIN])
        set_head(t, key, (src, st, mid if mid is not None else src, False, pinned, False))
        answer = ("ok", src)
        t["idem"] = tset(t["idem"], wi, answer)
        t["stores"] = tset(t["stores"], wi, t["stores"][wi] + 1)
        receive(t, wi, answer)
        set_loc(t, ai, ("done", answer))
        yield f"{name}: commits {key} directly (seq {st})", t
        return
    if pc in ("hold", "hold2"):
        yield from hold_steps(s, sc, ai, name, op, key, wi, loc)
        return
    if pc == "poll":
        # memory.held_status(held_id): answers once the write has a verdict, or not found.
        hid = loc[1]
        row = find_row(s, hid)
        if row is None or row[R_VERDICT] is not None:
            t = dict(s)
            verdict = "not_found" if row is None else row[R_VERDICT]
            set_loc(t, ai, ("done", ("status", verdict)))
            yield f"{name}: held_status answers {verdict}", t
        return


def read_steps(s, sc, ai, name, op, key, wi, prefix):
    """Read the head and the policy (the guards), then embed: commit directly within the
    deadline, else hold (bulk_set answers 503 instead)."""
    ns = NS_OF[key]
    h = head(s, key)
    if name in s["revoked"]:
        t = dict(s)
        t["idem"] = tset(t["idem"], wi, None)
        set_loc(t, ai, ("done", ("forbidden",)))
        yield prefix + "writer grant revoked: 403", t
        return
    if name in s["bl"]:
        t = dict(s)
        t["idem"] = tset(t["idem"], wi, None)
        set_loc(t, ai, ("done", ("rejected",)))
        yield prefix + "blacklist rejects the write", t
        return
    if op == "update" and not live(h):
        t = dict(s)
        t["idem"] = tset(t["idem"], wi, None)
        set_loc(t, ai, ("done", ("not_found",)))
        yield prefix + "update_by_id finds no memory", t
        return
    mid = h[H_MID] if live(h) else None
    # The counts are only kept for the `bound_check_in_hold_txn` mutation.
    counts = None if DESIGN["bound_check_in_hold_txn"] else (pending(s, ns), pending(s))
    seen = (protection(h), mid, s["pgen"], counts)
    held_path = "hold" if op != "bulk" or not DESIGN["bulk_set_not_held"] else "503"
    if not s["emb"]:
        t = dict(s)
        if held_path == "503":
            answer_503(t, wi, ai)
            yield prefix + "embedder down: bulk_set item answers 503", t
        else:
            set_loc(t, ai, ("hold", seen))
            yield prefix + "reads head, embedder down: to be held", t
        return
    t = dict(s)
    set_loc(t, ai, ("commit", seen))
    yield prefix + "reads head, embeds within the deadline", t
    t = dict(s)
    if held_path == "503":
        answer_503(t, wi, ai)
        yield prefix + "admission deadline: bulk_set item answers 503", t
    else:
        set_loc(t, ai, ("hold", seen))
        yield prefix + "reads head, admission deadline passes: to be held", t


def hold_steps(s, sc, ai, name, op, key, wi, loc):
    """The hold's commit: policy check, the bound counted, the held row and the
    idempotency answer, in one transaction (two steps across the namespace lock when the
    org count is not serialized: the `org_bound_lock` mutation)."""
    ns = NS_OF[key]
    nsi = NAMESPACES.index(ns)
    seen = loc[1]
    prot, mid, pgen, counts = seen
    split = not DESIGN["org_bound_lock"]
    if loc[0] == "hold" and split:
        # Begin: take the namespace's generation lock, count the org (no org lock).
        if s["nslock"][nsi]:
            return
        t = dict(s)
        t["nslock"] = tset(t["nslock"], nsi, name)
        set_loc(t, ai, ("hold2", seen, pending(s)))
        yield f"{name}: hold begins: namespace lock, org counted", t
        return
    t = dict(s)
    if split:
        release_ns_lock(t, name)
    if s["pgen"] != pgen:
        set_loc(t, ai, ("read",))
        yield f"{name}: hold: policy generation moved, back to the guards", t
        return
    ns_full = False
    if DESIGN["held_bounds"]:
        if DESIGN["bound_check_in_hold_txn"]:
            ns_count = pending(s, ns)
            org_count = loc[2] if split else pending(s)
        else:
            ns_count, org_count = counts
        ns_full = DESIGN["ns_bound_check"] and ns_count >= sc["ns_bound"]
        if org_count >= sc["org_bound"] or (ns_full and DESIGN["bound_before_store"]):
            answer_503(t, wi, ai)
            yield f"{name}: hold: bound reached, answers 503, stores nothing", t
            return
    st = fresh(t)
    hid = (name, st)
    t["held"] = t["held"] + ((st, name, key, op, mid, None),)
    t["made"] = add_sorted(t["made"], hid)
    if not DESIGN["held_not_a_revision"]:
        t["deliv"] = add_sorted(t["deliv"], hid)
    if ns_full:
        # Mutation `bound_before_store` off: the namespace bound is checked after the
        # insert, and the transaction commits the row behind the 503.
        t["stores"] = tset(t["stores"], wi, t["stores"][wi] + 1)
        answer_503(t, wi, ai)
        yield f"{name}: {op} {key} stored (held_at {st}), then namespace bound: 503", t
        return
    answer = ("held", hid)
    if DESIGN["idempotent_held_answer"]:
        t["idem"] = tset(t["idem"], wi, answer)
    else:
        t["idem"] = tset(t["idem"], wi, None)
    t["stores"] = tset(t["stores"], wi, t["stores"][wi] + 1)
    receive(t, wi, answer)
    set_loc(t, ai, ("poll", hid))
    yield f"{name}: {op} {key} held (held_at {st}), answers admission: held", t


def dp_steps(s, sc, ai, name):
    key, ops = sc["dp"][name]
    loc = s["loc"][ai]
    if loc[0] == "start":
        h = head(s, key)
        for op in ops:
            t = dict(s)
            if not live(h):
                set_loc(t, ai, ("done",))
                yield f"{name}: {op} {key}: not found", t
                continue
            if not DESIGN["delete_pin_direct"] and not s["emb"]:
                st = fresh(t)
                t["held"] = t["held"] + ((st, name, key, op, h[H_MID], None),)
                t["made"] = add_sorted(t["made"], (name, st))
                set_loc(t, ai, ("done",))
                yield f"{name}: {op} {key} held (embedder down)", t
                continue
            set_loc(t, ai, ("commit", op))
            yield f"{name}: {op} {key}: reads the head", t
        return
    if loc[0] == "commit":
        op = loc[1]
        t = dict(s)
        h = head(s, key)
        if not live(h):
            set_loc(t, ai, ("done",))
            yield f"{name}: {op} {key}: commit finds no memory", t
            return
        st = fresh(t)
        if op == "delete":
            nh = (h[H_SRC], st, h[H_MID], True, h[H_PIN], h[H_VIA])
        else:
            nh = (h[H_SRC], st, h[H_MID], False, True, h[H_VIA])
        set_head(t, key, nh)
        set_loc(t, ai, ("done",))
        yield f"{name}: {op} {key} commits directly (seq {st})", t


def worker_steps(s, sc, ai, name):
    loc = s["loc"][ai]
    pc = loc[0]
    tok_lease, holder, expired = s["lease"]
    if pc == "idle":
        # Lease, read the batch, and run its one codes-first scan plus pairwise checks
        # (which needs the embedder): one step, since every check that matters is
        # repeated in each item's commit.
        mytok = loc[1]
        mine = mytok != 0 and tok_lease == mytok and not expired
        if not (tok_lease == 0 or expired or mine) or not s["emb"]:
            return
        for ns in NAMESPACES:
            if not actionable(s, sc, ns):
                continue
            t = dict(s)
            tok = mytok if mine else fresh(t)
            t["lease"] = (tok, name, False)
            rows = sorted(
                (r for r in s["held"] if r[R_VERDICT] is None and NS_OF[r[R_KEY]] == ns),
                key=lambda r: r[R_AT],
                reverse=not DESIGN["admit_in_commit_order"],
            )[:BATCH_MAX]
            batch = tuple(hid_of(r) for r in rows)
            # The batch read runs the access guard for each writer: its answer holds while
            # the policy generation it captured stands (`check_policy` in each commit).
            # The read's other outcomes are only kept for the `rechecks_in_commit`
            # mutation.
            snap = tuple(
                (
                    None if DESIGN["rechecks_in_commit"] else admission_outcome(s, sc, r),
                    r[R_CLIENT] not in s["revoked"],
                )
                for r in rows
            )
            set_loc(t, ai, ("commit", tok, batch, s["pgen"], snap))
            yield f"{name}: leases the cell, reads and scans batch {ns} {batch}", t
        return
    if pc in ("commit", "verdict"):
        _, tok, batch, pgen, snap = loc[:5]
        t = dict(s)
        if DESIGN["lease_fence"] and not (tok_lease == tok and not expired):
            set_loc(t, ai, ("idle", 0))
            yield f"{name}: commit refused: lease lost", t
            return
        if pc == "verdict":
            # Mutation `verdict_with_head` off: the verdict's own transaction.
            hid = loc[5]
            row = find_row(s, hid)
            if row is not None and row[R_VERDICT] is None:
                replace_row(t, row, row[:R_VERDICT] + ("admitted",))
            nxt(t, ai, tok, batch, pgen, snap)
            yield f"{name}: records verdict admitted on {hid}", t
            return
        if DESIGN["recheck_policy_generation"] and s["pgen"] != pgen:
            set_loc(t, ai, ("idle", tok))
            yield f"{name}: commit: policy generation moved, batch read again", t
            return
        hid = batch[0]
        row = find_row(s, hid)
        if row is None or (DESIGN["verdict_once"] and row[R_VERDICT] is not None):
            nxt(t, ai, tok, batch, pgen, snap)
            yield f"{name}: {hid} already decided or gone, skipped", t
            return
        if DESIGN["rechecks_in_commit"]:
            out = admission_outcome(s, sc, row)
        else:
            out = snap[0][0]
            if (
                out not in ("skip", "defer")
                and DESIGN["admit_in_commit_order"]
                and admission_outcome(s, sc, row) == "skip"
            ):
                out = "skip"
        if out == "admitted" and not snap[0][1]:
            out = "refused"  # the access guard at the batch read refused its writer
        if out in ("skip", "defer"):
            nxt(t, ai, tok, batch, pgen, snap)
            yield f"{name}: {hid} waits ({out})", t
            return
        if out == "drop":
            replace_row(t, row, None)
            t["removed"] = add_sorted(t["removed"], hid)
            nxt(t, ai, tok, batch, pgen, snap)
            yield f"{name}: {hid} dropped: matches an erasure", t
            return
        if out == "admitted":
            admit_head(t, row)
            if DESIGN["verdict_with_head"]:
                replace_row(t, row, row[:R_VERDICT] + ("admitted",))
                nxt(t, ai, tok, batch, pgen, snap)
                yield f"{name}: admits {hid}: head moves, verdict admitted", t
            else:
                set_loc(t, ai, ("verdict", tok, batch, pgen, snap, hid))
                yield f"{name}: admits {hid}: head moves (verdict next)", t
            return
        replace_row(t, row, row[:R_VERDICT] + (out,))
        nxt(t, ai, tok, batch, pgen, snap)
        yield f"{name}: {hid} verdict {out}", t
        return


def nxt(t, ai, tok, batch, pgen, snap):
    """On to the batch's next item; the last item's commit also releases the lease."""
    if len(batch) > 1:
        set_loc(t, ai, ("commit", tok, batch[1:], pgen, snap[1:]))
    else:
        if t["lease"][0] == tok:
            t["lease"] = (0, "", False)
        set_loc(t, ai, ("idle", 0))


def eraser_steps(s, sc, ai, name):
    build = sc["builds"][name]
    loc = s["loc"][ai]
    if loc[0] == "idle":
        for scope in sc["scopes"]:
            t = dict(s)
            st = fresh(t)
            t["ledger"] = t["ledger"] + ((name, build, scope, st, 0, -1),)
            set_loc(t, ai, ("delete",))
            yield f"{name} (build {build}): ledger entry for {scope} (requested {st})", t
        return
    if loc[0] == "delete":
        # The Postgres step, under the scope's generation lock: heads, revisions,
        # replay answers; build N also deletes the scope's held writes.
        e = entry_of(s, name)
        scope = e[E_SCOPE]
        t = dict(s)
        erased = set(t["erased"])
        mids = set(t["erased_mids"])
        for k in KEYS:
            if not in_scope(scope, k):
                continue
            h = head(t, k)
            if h is not None:
                erased.add((h[H_SRC], name))
                mids.add(h[H_MID])
                set_head(t, k, None)
        keep = []
        removed = set(t["removed"])
        for r in t["held"]:
            if in_scope(scope, r[R_KEY]):
                erased.add((hid_of(r), name))
                if build == "N" and DESIGN["erase_held_rows"]:
                    removed.add(hid_of(r))
                    continue
            keep.append(r)
        t["held"] = tuple(keep)
        t["removed"] = tuple(sorted(removed))
        t["erased"] = tuple(sorted(erased))
        t["erased_mids"] = tuple(sorted(mids))
        # Both builds delete the scope's revisions with their delivery rows, wait out the
        # publishers holding them, then delete the scope from ClickHouse
        # (`steps_pg.py`): one step here, the delivery's race with it being that
        # existing fence, which held writes do not change.
        t["deliv"] = tuple(h for h in t["deliv"] if not in_scope(scope, key_of(sc, h)))
        t["proj"] = tuple(h for h in t["proj"] if not in_scope(scope, key_of(sc, h)))
        for w, wi in sc["widx"].items():
            if in_scope(scope, sc["writers"][w][1]) and t["idem"][wi] is not None:
                t["idem"] = tset(t["idem"], wi, None)
                t["stores"] = tset(t["stores"], wi, 0)
                t["got"] = tset(t["got"], wi, None)
        set_loc(t, ai, ("complete",))
        yield f"{name} (build {build}): erases {scope} in Postgres", t
        return
    if loc[0] == "complete":
        t = dict(s)
        st = fresh(t)
        e = entry_of(s, name)
        t["ledger"] = tuple(
            (x[:E_DONE] + (st, s["now"])) if x[E_ID] == name else x for x in s["ledger"]
        )
        set_loc(t, ai, ("done",))
        yield f"{name} (build {build}): erasure {e[E_SCOPE]} completed ({st}, tick {s['now']})", t


def clock_running(s):
    """Time only matters from the first erasure's completion on (the sweep's bound is
    measured from it; before it the sweep finds nothing), so the clock and the sweep
    start then. Under the `match_on_completion` mutation any ledger entry starts them."""
    if DESIGN["match_on_completion"]:
        return any(e[E_DONE] for e in s["ledger"])
    return bool(s["ledger"])


def sweep_steps(s, sc, ai, name):
    if not DESIGN["held_erasure_sweep"]:
        if not s["swept"] and clock_running(s):
            t = dict(s)
            t["swept"] = True
            yield f"{name}: (no sweep) tick passes", t
        return
    loc = s["loc"][ai]
    if loc[0] == "read":
        if s["swept"] or not clock_running(s):
            return
        targets = tuple(hid_of(r) for r in s["held"] if sweep_matches(s, r))
        t = dict(s)
        if targets:
            set_loc(t, ai, ("delete", targets))
            yield f"{name}: reads held writes matching the ledger: {targets}", t
        else:
            t["swept"] = True
            yield f"{name}: finds nothing to sweep", t
        return
    if loc[0] == "delete":
        t = dict(s)
        removed = set(t["removed"])
        keep = []
        for r in t["held"]:
            if hid_of(r) in loc[1]:
                removed.add(hid_of(r))
            else:
                keep.append(r)
        t["held"] = tuple(keep)
        t["removed"] = tuple(sorted(removed))
        t["swept"] = True
        set_loc(t, ai, ("read",))
        yield f"{name}: deletes {loc[1]}", t


def delivery_steps(s, sc, ai, name):
    """`pg_delivery` as build N-1 runs it, which knows nothing of held writes: it
    publishes any revision with a delivery row to ClickHouse and deletes the row. One
    step: a crash between the insert and the delete re-publishes the same revision, which
    changes nothing the invariants read."""
    for hid in s["deliv"]:
        t = dict(s)
        t["deliv"] = tuple(h for h in s["deliv"] if h != hid)
        t["proj"] = add_sorted(s["proj"], hid)
        yield f"{name}: N-1 pg_delivery publishes the revision of {hid} to ClickHouse", t


def blacklister_steps(s, sc, ai, name):
    if s["loc"][ai][0] != "idle":
        return
    for target in sc["blacklist"]:
        t = dict(s)
        t["bl"] = add_sorted(t["bl"], target)
        t["pgen"] = s["pgen"] + 1  # pg.bump_policy, under the exclusive policy lock
        set_loc(t, ai, ("done",))
        yield f"{name}: blacklists {target}'s content, policy generation +1", t
    for target in sc.get("revoke", ()):
        t = dict(s)
        t["revoked"] = add_sorted(t["revoked"], target)
        t["pgen"] = s["pgen"] + 1
        set_loc(t, ai, ("done",))
        yield f"{name}: revokes {target}'s writer grant, policy generation +1", t


STEPS = {
    "writer": writer_steps,
    "dp": dp_steps,
    "worker": worker_steps,
    "eraser": eraser_steps,
    "sweep": sweep_steps,
    "blacklister": blacklister_steps,
    "delivery": delivery_steps,
}


def restart_loc(s, sc, ai):
    """What a crashed actor restarts from: durable state only."""
    kind, name = sc["actors"][ai]
    if kind == "eraser":
        e = entry_of(s, name)
        if e is None:
            return ("idle",)
        return ("done",) if e[E_DONE] else ("delete",)
    if kind == "dp" and s["loc"][ai][0] == "done":
        return ("done",)
    if kind == "writer" and s["loc"][ai][0] == "done":
        return s["loc"][ai]
    if kind == "blacklister":
        return s["loc"][ai]
    return RESTART_LOC[kind]


def successors(s, sc):
    for ai, (kind, name) in enumerate(sc["actors"]):
        yield from STEPS[kind](s, sc, ai, name)
    # Environment: the embedder goes down and comes back.
    if s["emb"] and s["outages"] > 0:
        t = dict(s)
        t["emb"] = False
        t["outages"] = s["outages"] - 1
        yield "embedder goes down", t
    if not s["emb"]:
        t = dict(s)
        t["emb"] = True
        yield "embedder comes back", t
    # A lease runs out: free when its holder died, budgeted for a live (stalled) one.
    tok, holder, expired = s["lease"]
    if tok and not expired:
        alive = any(
            sc["actors"][i][0] == "worker" and len(loc) > 1 and loc[1] == tok
            for i, loc in enumerate(s["loc"])
        )
        if not alive or s["stalls"] > 0:
            t = dict(s)
            t["lease"] = (tok, holder, True)
            if alive:
                t["stalls"] = s["stalls"] - 1
            yield f"lease of {holder} runs out" + (" (holder stalled)" if alive else ""), t
    # The clock: a tick of 60 s once the sweep finished its run this tick.
    if sc["sweep"] and s["swept"] and s["now"] < TMAX and clock_running(s):
        t = dict(s)
        t["now"] = s["now"] + 1
        t["swept"] = False
        yield f"clock: tick {s['now'] + 1}", t
    # A crash of any actor at any step.
    if s["crash"] > 0:
        for ai, (_kind, name) in enumerate(sc["actors"]):
            r = restart_loc(s, sc, ai)
            if r == s["loc"][ai]:
                continue
            t = dict(s)
            set_loc(t, ai, r)
            release_ns_lock(t, name)
            t["crash"] = s["crash"] - 1
            yield f"CRASH {name} at {s['loc'][ai][0]}; restarts from durable state", t


# ---------------------------------------------------------------------------------------
# Invariants
# ---------------------------------------------------------------------------------------
def inv_no_erased_content_served(s, sc):
    """No erased content is admitted or served: no head holds content an erasure removed
    (content stored in its scope when it ran, an N-1 eraser's surviving held row
    included)."""
    erased = {src for src, _eid in s["erased"]}
    if any(hid in erased for hid in s["proj"]):
        return False
    return all(h is None or h[H_SRC] not in erased for h in s["heads"])


def inv_held_content_published_only_after_admitted(s, sc):
    """ClickHouse serves a held write's content only once its verdict is `admitted`:
    never while it waits, and never when it was merged, refused, superseded or dropped
    for an erasure (search serves the old content meanwhile)."""
    for hid in s["proj"]:
        r = find_row(s, hid)
        if r is None or r[R_VERDICT] != "admitted":
            return False
    return True


def inv_no_erased_id_revived(s, sc):
    """An erased memory id (`erased_memories`) never becomes a head again: a write built
    from what an erasure removed is refused (MemoryErased), held or not."""
    gone = set(s["erased_mids"])
    return all(h is None or h[H_MID] not in gone for h in s["heads"])


def inv_erased_held_content_removed_within_bound(s, sc):
    """Held content an erasure covered is gone: at once for build N's eraser; for
    build N-1's (which does not know the table) within 2 ticks of 60 s of the ledger
    entry's completion (the sweep's bound)."""
    erased = {}
    for src, eid in s["erased"]:
        erased.setdefault(src, []).append(eid)
    for r in s["held"]:
        for eid in erased.get(hid_of(r), ()):
            e = entry_of(s, eid)
            if e[E_BUILD] == "N":
                return False
            if e[E_DONE] and s["now"] >= e[E_TICK] + 2:
                return False
    return True


def inv_held_bounds_respected(s, sc):
    """Held writes waiting never exceed the namespace bound or the org bound."""
    if pending(s) > sc["org_bound"]:
        return False
    return all(pending(s, ns) <= sc["ns_bound"] for ns in NAMESPACES)


def inv_delete_pin_bulk_never_held(s, sc):
    """Only memory.set and memory.update_by_id are held."""
    return all(r[R_OP] in ("set", "update") for r in s["held"])


def inv_idempotent_retry_replays_held(s, sc):
    """A retry of a held write replays its answer: one store per idempotency epoch and
    one answer."""
    if any(n > 1 for n in s["stores"]):
        return False
    return all(g is None or g[0] != "MISMATCH" for g in s["got"])


STATE_INVARIANTS = [
    inv_held_content_published_only_after_admitted,
    inv_no_erased_content_served,
    inv_no_erased_id_revived,
    inv_erased_held_content_removed_within_bound,
    inv_held_bounds_respected,
    inv_delete_pin_bulk_never_held,
    inv_idempotent_retry_replays_held,
]


def transition_violations(s, t, sc):
    """Invariants over one atomic step (pre-state s, post-state t)."""
    bad = []
    rows_t = {hid_of(r): r for r in t["held"]}
    rows_s = {hid_of(r): r for r in s["held"]}
    for k in KEYS:
        hs, ht = head(s, k), head(t, k)
        if ht is None or ht == hs or not ht[H_VIA]:
            continue
        if hs is not None and hs[H_SRC] == ht[H_SRC]:
            continue  # a pin or delete of the same content
        hid = ht[H_SRC]
        row_t, row_s = rows_t.get(hid), rows_s.get(hid)
        # a head never moves before its verdict (and Merge/Refuse keep their meaning)
        if (
            row_t is None
            or row_t[R_VERDICT] != "admitted"
            or row_s is None
            or row_s[R_VERDICT] is not None
        ):
            bad.append("head_moves_only_with_admitted_verdict")
        if row_s is not None:
            # held writes of one key are admitted in commit order
            if any(
                r[R_KEY] == k and r[R_AT] < row_s[R_AT] and r[R_VERDICT] is None
                for h2, r in rows_t.items()
                if h2 != hid
            ):
                bad.append("held_admitted_in_commit_order")
            # an older held write is superseded once a newer commit lands on the key
            if hs is not None and hs[H_ORDER] > row_s[R_AT]:
                bad.append("older_held_superseded_by_newer_commit")
            if row_s[R_CLIENT] in t["bl"]:
                bad.append("blacklisted_content_never_admitted")
            if row_s[R_CLIENT] in t["revoked"]:
                bad.append("revoked_writer_never_admitted")
    # a write answered 503 (past a bound, or a bulk_set item) stored nothing
    for w, wi in sc["widx"].items():
        ai = sc["wai"][w]
        answered_503 = t["retries"][wi] < s["retries"][wi] or (
            t["loc"][ai] == ("done", ("503",)) and s["loc"][ai] != t["loc"][ai]
        )
        if answered_503 and any(r[R_CLIENT] == w and h not in rows_s for h, r in rows_t.items()):
            bad.append("answer_503_stores_nothing")
    for hid, rs in rows_s.items():
        rt = rows_t.get(hid)
        if rt is None:
            if hid not in t["removed"]:
                bad.append("every_held_write_gets_exactly_one_verdict")
        elif rs[R_VERDICT] is not None and rt[R_VERDICT] != rs[R_VERDICT]:
            bad.append("every_held_write_gets_exactly_one_verdict")
    return bad


def terminal_violations(s, sc):
    """At quiescence (no step enabled): every held write ended with one verdict
    visible through held_status (an erased one answers not found)."""
    rows = {hid_of(r): r for r in s["held"]}
    for hid in s["made"]:
        r = rows.get(hid)
        if r is None:
            if hid not in s["removed"]:
                return ["every_held_write_gets_exactly_one_verdict"]
        elif r[R_VERDICT] is None:
            return ["every_held_write_gets_exactly_one_verdict"]
    return []


INVARIANT_NAMES = [f.__name__[4:] for f in STATE_INVARIANTS] + [
    "head_moves_only_with_admitted_verdict",
    "held_admitted_in_commit_order",
    "older_held_superseded_by_newer_commit",
    "blacklisted_content_never_admitted",
    "revoked_writer_never_admitted",
    "answer_503_stores_nothing",
    "every_held_write_gets_exactly_one_verdict",
]


# ---------------------------------------------------------------------------------------
# Search
# ---------------------------------------------------------------------------------------
class Violation(Exception):
    def __init__(self, name, trace, final):
        super().__init__(name)
        self.name, self.trace, self.final = name, trace, final


_MASK = (1 << 64) - 1


def replay(sc, choices):
    """The trace a list of successor indexes picks from the initial state: the visited
    map keeps only each state's hash and the index of the step that reached it."""
    s = thaw(canon(initial(sc)))
    trace = []
    for i in choices:
        label, t = list(successors(s, sc))[i]
        trace.append(label)
        s = thaw(canon(t))
    return trace, s


def choices_to(parent, h):
    out = []
    while True:
        packed = parent[h]
        if packed < 0:
            break
        out.append(packed & 0xFFFF)
        h = packed >> 16
        if h >= 1 << 63:
            h -= 1 << 64
    out.reverse()
    return out


def bfs(sc):
    """Breadth first, so the first violation found has a shortest trace. The visited map
    holds hash -> (parent hash, step index); traces are rebuilt by replay."""
    init = canon(initial(sc))
    parent = {hash(init): -1}
    frontier = [init]
    edges = 0
    terminals = 0
    while frontier:
        nxt_frontier = []
        for key in frontier:
            s = thaw(key)
            hk = hash(key)
            i = -1
            for i, (_label, t) in enumerate(successors(s, sc)):
                bad = transition_violations(s, t, sc)
                if bad:
                    trace, _ = replay(sc, choices_to(parent, hk) + [i])
                    raise Violation(bad[0], trace, t)
                ct = canon(t)
                hc = hash(ct)
                if hc in parent:
                    continue
                parent[hc] = ((hk & _MASK) << 16) | i
                for inv in STATE_INVARIANTS:
                    if not inv(t, sc):
                        trace, _ = replay(sc, choices_to(parent, hc))
                        raise Violation(inv.__name__[4:], trace, t)
                nxt_frontier.append(ct)
            edges += i + 1
            if i < 0:
                terminals += 1
                bad = terminal_violations(s, sc)
                if bad:
                    trace, _ = replay(sc, choices_to(parent, hk))
                    raise Violation(bad[0] + " (at quiescence)", trace, s)
        frontier = nxt_frontier
        if PROGRESS:
            print(
                f"  depth layer done: {len(parent):,} states, frontier {len(frontier):,}",
                file=sys.stderr,
                flush=True,
            )
    return len(parent), edges, terminals


def render(d):
    heads = ", ".join(
        f"{k}="
        + (
            "-"
            if h is None
            else f"{h[H_SRC][0]}@{h[H_SRC][1]}"
            f"{'/del' if h[H_DEL] else ''}{'/pin' if h[H_PIN] else ''}"
            f"(ord {h[H_ORDER]})"
        )
        for k, h in zip(KEYS, d["heads"], strict=True)
    )
    held = ", ".join(
        f"{r[R_CLIENT]}@{r[R_AT]}:{r[R_KEY]}:{r[R_OP]}:{r[R_VERDICT] or 'held'}" for r in d["held"]
    )
    ledger = ", ".join(
        f"{e[E_ID]}({e[E_BUILD]},{e[E_SCOPE][0]}:{e[E_SCOPE][1]},req {e[E_REQ]},"
        f"{'done ' + str(e[E_DONE]) + ' tick ' + str(e[E_TICK]) if e[E_DONE] else 'open'})"
        for e in d["ledger"]
    )
    return (
        f"    heads: {heads}\n    held: [{held}]\n    ledger: [{ledger}] "
        f"erased_mids={list(d['erased_mids'])} bl={list(d['bl'])} "
        f"revoked={list(d['revoked'])} pgen={d['pgen']} "
        f"emb={'up' if d['emb'] else 'down'} lease={d['lease']} tick={d['now']}\n"
        f"    idem={list(d['idem'])} got={list(d['got'])}"
    )


def run_all(verbose=True, only=None):
    total = 0
    started = time.monotonic()
    for raw in SCENARIOS:
        if only and raw["name"] not in only:
            continue
        sc = prepare(raw)
        t0 = time.monotonic()
        try:
            states, edges, terminals = bfs(sc)
        except Violation as v:
            print(f"VIOLATION in scenario '{sc['name']}': {v.name}")
            print(f"shortest trace ({len(v.trace)} steps):")
            for i, label in enumerate(v.trace, 1):
                print(f"  {i:2d}. {label}")
            print("  final state:")
            print(render(v.final))
            return False, total, time.monotonic() - started, v.name
        total += states
        if verbose:
            print(
                f"scenario {sc['name']:<15} states {states:>9,}  transitions {edges:>10,}  "
                f"quiescent {terminals:>6,}  {time.monotonic() - t0:6.1f}s  ({sc['doc']})"
            )
    return True, total, time.monotonic() - started, None


def main():
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    ap.add_argument(
        "--mutate",
        action="append",
        default=[],
        metavar="NAME",
        help="flip one DESIGN flag (repeatable); a violation is expected",
    )
    ap.add_argument("--list-mutations", action="store_true")
    ap.add_argument(
        "--scenario", action="append", default=[], help="run only this scenario (repeatable)"
    )
    ap.add_argument(
        "--mutation-sweep",
        action="store_true",
        help="flip each flag alone and report whether a violation is found",
    )
    ap.add_argument("--progress", action="store_true", help="print each BFS layer")
    args = ap.parse_args()
    global PROGRESS
    PROGRESS = args.progress
    if args.list_mutations:
        for k, v in DESIGN.items():
            print(f"{k}  (approved: {v})")
        return 0
    if args.mutation_sweep:
        caught = 0
        for k in DEFAULT_DESIGN:
            DESIGN.clear()
            DESIGN.update(DEFAULT_DESIGN)
            DESIGN[k] = not DEFAULT_DESIGN[k]
            import contextlib
            import io

            buf = io.StringIO()
            with contextlib.redirect_stdout(buf):
                ok, total, secs, name = run_all(verbose=False)
            caught += not ok
            print(f"{k:<30} {'caught: ' + name if not ok else 'NOT caught'}  ({secs:.0f}s)")
        print(f"{caught}/{len(DEFAULT_DESIGN)} mutations caught")
        return 0
    for name in args.mutate:
        if name not in DESIGN:
            print(f"unknown flag {name!r}; --list-mutations lists them")
            return 2
        DESIGN[name] = not DESIGN[name]
        print(f"mutation: DESIGN[{name!r}] = {DESIGN[name]}")
    print(f"invariants: {', '.join(INVARIANT_NAMES)}")
    ok, total, secs, _ = run_all(only=args.scenario)
    if not ok:
        return 1
    print(f"OK: no violation; {total:,} states explored in {secs:.1f}s")
    return 0


if __name__ == "__main__":
    sys.exit(main())
