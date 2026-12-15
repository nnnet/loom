#!/usr/bin/env python3
"""An explicit-state model of `loom authority migrate`
(docs/architecture/authority-migration.md): `--precopy`, `--apply` and `--abort`, with
the processes that run beside them.

A breadth-first search over every interleaving of the actors' atomic steps, with a crash
of the mover possible before each of its steps. A crashed mover keeps only durable state
(ClickHouse and Postgres contents, grants, the two authority records); the operator then
runs a command again. Each invariant is a named predicate. `explore` returns the first
violation with its shortest trace, or none.

Actors
  mover     --precopy, --apply (steps 1-5), --abort, and the run after a crash
  R_old     a replica already running with the old ClickHouse user, which the operator
            may miss: it never reads the authority record again, keeps writing until
            ClickHouse refuses, and may have an insert already sent (accepted, still
            executing)
  B_ch      a replica booting configured `clickhouse` with the old user. Builds N and
            N-1 have the same boot rule, so one actor stands for both builds.
  B_pg      a replica booting build N configured `postgres` with the new user
  CLI       a `loom` CLI write configured `clickhouse` (checks the record first)
  admin     an administrator, at any time and reading no record: granting Loom's
            ClickHouse user `loom.*`, as the SQL `loom ch-setup --print-sql` prints, and
            creating the second ClickHouse user (`CREATE USER`, then that SQL's grants)
  operator  stops replicas or misses one, restarts them, starts B_pg, picks the
            mover's commands
  E         one erasure request (delete key b, or redact key b by ALTER UPDATE) run by a
            replica's erasure worker
  P         a client writing through a ClickHouse-path replica: a sync insert, or an
            async insert acknowledged once queued (wait_for_async_insert=0)
  I         a client sending one idempotent memory.set and retrying it across the
            window (on a ClickHouse replica, or on B_pg after the switch)
  ch        ClickHouse itself: an accepted insert finishing, an async-insert flush, a
            background merge, a mutation applying

Data: scope A holds key a (version 1, with an unmerged duplicate in memory_versions);
scope B holds key b (version 2 live, version 3 a deletion, the target of the erasure or
the redaction). The answer check's fixed sample is key a.

What it leaves out: one mover runs at a time, so it has no pass lock, and it has no
ClickHouse marker, copy id or fence record; an erasure reaches Postgres only after the
switch. Its `--abort` empties the copy, gives the old user back what the fence took and
records `clickhouse` again, with no marker to delete and wait out and no copy id to
drop, and it deletes `loom.authority` with the emptying, where the code records
`aborting` until its last step: a `--precopy` or an `--apply` after a crash there binds
Postgres again in the model, which the code refuses, so the model explores more states
than the code reaches. `tests/unit/test_authority_abort.py` checks the abort's order
around the marker, the record and the copy id, and
`tests/integration/test_authority_migrate.py` its runs against real stores.

Bounds and reductions: a scenario (`SCENARIOS`) runs the mover, ClickHouse, the
operator, the replicas, the admin and a crash before every mover step, plus the actors it
names; all actors in one search would be about 3e9 states. A pure read of the mover is
merged into its next durable step when nothing can change what it reads in between, or
when the steps between commute with it (a ClickHouse read followed by a Postgres commit);
a client's acknowledgement is merged into its insert finishing; the insert queues are
multisets. Visited states are kept as 64-bit hashes (a collision could hide a state,
with a probability of about n^2 / 2^65).

`DESIGN` holds the design's rules, each True. A mutation flips one, and the search
should then find a violation: `tests/unit/test_authority_migration_model.py` checks each
rule the model catches with reduced bounds, and says why it cannot see the others. The
full bounds take minutes:

  python3 tests/unit/authority_migration_model.py                 # every scenario
  python3 tests/unit/authority_migration_model.py --mutation-report
  python3 tests/unit/authority_migration_model.py --mutate NAME --env KEY=VALUE
"""

from __future__ import annotations

import argparse
import sys
import time
from array import array
from collections import deque

# ---------------------------------------------------------------------------
# The design's rules, each True as designed. A mutation flips one. The comment names
# the section of docs/architecture/authority-migration.md the rule comes from; quoted
# text is the page's own.
# ---------------------------------------------------------------------------
DESIGN = {
    # Preconditions: "Loom's ClickHouse user can be fenced." It "holds its `loom.*`
    # privileges directly rather than through a role"; checked by --precopy and --apply.
    "fence_precondition": True,
    # Preconditions: "A second ClickHouse user exists for the Postgres deployment."
    # "The mover connects as it and checks that `CHECK GRANT INSERT ON loom.memory`
    # returns 1"; checked by --precopy and --apply.
    "new_user_precondition": True,
    # --apply 1 Freeze: ClickHouse's record `authority = 'migrating'` at epoch+1.
    "freeze": True,
    # --apply 1: builds N-1 and N refuse to boot on any authority other than the
    # configured one (`pg_profile._require_authority`).
    "boot_check": True,
    # --apply 1: builds "refuse to boot, and the CLI refuses to run, on an authority
    # other than the configured one".
    "cli_check": True,
    # --apply 2 Fence: revoke INSERT and ALTER on every copied ClickHouse table
    # from Loom's ClickHouse user.
    "fence_revoke": True,
    # --apply 2: "The mover checks the revoke and the lock on every replica through
    # `system.grants` and `system.users`."
    "fence_verify": True,
    # --apply 2: "wait out a write lease", so every send admitted before the revoke has
    # finished.
    "fence_wait": True,
    # --apply 2: require system.asynchronous_inserts empty on every replica.
    "async_queue_empty": True,
    # Preconditions checked by --apply only: no unfinished mutation on a copied
    # table (system.mutations WHERE is_done = 0).
    "mutation_check": True,
    # Preconditions checked by --apply only: no erasure queued, in_progress or failed.
    "erasure_check": True,
    # Same paragraph: --apply then lifts the fence (grant back, record back to
    # `clickhouse`) and says to start the deployment and let the erasures finish.
    "drain_lifts_fence": True,
    # Copy unit, the order: "The fingerprint recorded for a scope is the one computed
    # before its copy read."
    "fp_before_read": True,
    # Copy unit, Change detection: sum(cityHash64(..., version, content_sha256, ...)),
    # so an ALTER UPDATE redaction (no new version) changes the fingerprint.
    "fp_content_sha": True,
    # Copy unit: "There is no watermark." Change detection is the fingerprint.
    "fp_not_watermark": True,
    # Copy unit: partitions whose active part set (system.parts) is unchanged are
    # skipped; a mutation rewrites parts, so it changes the part set.
    "partset_sees_mutations": True,
    # Table classification, memory_revisions: `memory_versions FINAL`
    # (deduplicated on its ORDER BY key).
    "copy_final": True,
    # Copy unit: copying a scope "deletes its rows of the four Postgres tables and
    # inserts them again from one ClickHouse read, in one Postgres transaction".
    "scope_one_txn": True,
    # Copy unit: the scope is "replaced whole" (delete then insert), not upserted.
    "scope_delete_first": True,
    # Copy unit, Verification: hash every row read from ClickHouse and every row
    # read back from Postgres after the copy's commit; they must match.
    "verify_readback": True,
    # --precopy: record (scope, partition, ch_fingerprint) and verified_at once the
    # copy is verified.
    "record_after_verify": True,
    # Copy unit, Answer check before the switch: a fixed key sample plus the
    # scopes re-copied in this window, Postgres answers against ClickHouse's.
    "answer_check": True,
    # Table classification: idempotency "copied in the window".
    "idem_in_window": True,
    # Table classification: erasure_ledger "copied in the window".
    "ledger_in_window": True,
    # --apply 4: "Check that the old user is still locked on every replica."
    "switch_recheck": True,
    # --apply 4: one Postgres transaction writes `loom.authority` as `postgres` at
    # epoch+2 first, then "write ClickHouse's record as `postgres` at the same epoch".
    "switch_pg_first": True,
    # --apply 2: "Record in Postgres the privileges that user held on those tables and
    # its host list, then lock it (`ALTER USER … HOST NONE`) on every server": a GRANT
    # made since then gives a locked user nothing. Lifting the fence and --abort restore
    # both.
    "fence_lock": True,
    # After a crash: "Step 4 reads `loom.authority` first. If that already says
    # `postgres`, it only writes ClickHouse's record."
    "recovery_reads_pg": True,
    # --abort: "It refuses when ClickHouse or Postgres records `postgres`".
    "abort_refuses_postgres": True,
    # --abort 3: "if the fence ran, it gives the old user back exactly the privileges
    # and host list the fence recorded".
    "abort_grant_back": True,
}
AS_DESIGNED = dict(DESIGN)

# ---------------------------------------------------------------------------
# Bounds and scenario options (not design rules).
# ---------------------------------------------------------------------------
ENV = {
    "P_WRITES": 1,  # writes by client P
    "I_ATTEMPTS": 2,  # attempts of the idempotent client (a try and one retry)
    "CLI_RUNS": 1,
    "PRECOPY_MAX": 1,  # --precopy runs
    "APPLY_MAX": 2,  # --apply runs (a crashed run and its re-run)
    "ABORT_MAX": 1,  # --abort runs
    "FAULT_MAX": 1,  # copies whose commit writes a differing row set
    "ASYNC": 1,  # async inserts (acknowledged once queued)
    "ROLE_USER": 1,  # also start from an old user whose grants come through a role
    "ERASURE": 1,  # one erasure (delete key b, or redact its live row)
    "MERGE": 1,  # a background merge collapses the memory_versions duplicate
    "ADMIN_GRANT": 1,  # an administrator may grant Loom's user `loom.*` at any time
    # A hazard outside the design, off by default (the `hazard_*` scenario):
    "STRICT_IDEM": 0,  # flag a re-execution even when the first try's idempotency
    # insert failed open (refused by the fence after its memory insert landed)
    "PG_BOOT_PG_VALUE": 0,  # B_pg also requires loom.authority = 'postgres'
    "NEW_USER_LATE": 0,  # also start without the new user, which the admin may create
    # at any time
}

SCOPES = ("A", "B")  # two (org, namespace) scopes, one key each
KEY_OF = ("a", "b")
SCOPE_OF = {"a": 0, "b": 1}
NS = len(SCOPES)
R_OLD, B_CH, B_PG = 0, 1, 2
SRV_NAME = ("R_old", "B_ch", "B_pg")

# A row is (key, version, flag): 0 live, 1 deleted head (tombstone), 2 live with
# its content replaced by a redaction (same version, new content_sha256).
LIVE, DELETED, REDACTED = 0, 1, 2

FIELDS = (
    "ch_auth",  # ClickHouse loom.storage_authority: clickhouse | migrating | postgres
    "ch_epoch",
    "old_ins",  # old user's INSERT and ALTER on the copied tables (effective)
    "old_locked",  # old user locked: ALTER USER ... HOST NONE
    "via_role",  # the old user's privileges come through a role: REVOKE is a no-op
    "ch_rows",  # per scope: frozenset of rows, the FINAL view (memory, memory_versions)
    "dup",  # memory_versions holds an unmerged duplicate of ('a', 1)
    "gen",  # per scope: generation of the partition's active part set
    "ch_idem",  # ClickHouse loom.idempotency rows: frozenset of (key, version)
    "er",  # erasure request: (status, kind, phase, target); phase 1 = mutation pending
    "execq",  # inserts ClickHouse accepted and is executing: ((owner, payload), ...)
    "asyncq",  # system.asynchronous_inserts: ((owner, payload), ...)
    "pg_auth",  # Postgres loom.authority: None | migrating | postgres
    "pg_rows",  # per scope: sorted tuple of rows (memory_current + memory_revisions)
    "pg_idem",
    "pg_ledger",  # Postgres erasure_ledger
    "mtab",  # loom.authority_mover_scopes: per scope None | (fingerprint, part gen)
    "mv",  # the mover's volatile state, None when no command runs
    "cnt",  # (precopy runs, apply runs, abort runs, faulty copies)
    "outcome",  # the last command's outcome
    "srv",  # up flags: R_old, B_ch, B_pg
    "P",
    "CLI",
    "I",
    "clock",  # wall clock for versions, taken before the embed
    "acked",  # acknowledged writes: frozenset of (key, version)
    "erased",  # ghost: (key, version) an erasure removed
    "redacted",  # ghost: (key, version) whose original content a redaction replaced
    "flags",  # ghost: violations seen on a transition
    "new_user",  # the second ClickHouse user exists with the loom.* privileges
)
(
    F_CH_AUTH,
    F_CH_EPOCH,
    F_OLD_INS,
    F_OLD_LOCKED,
    F_VIA_ROLE,
    F_CH_ROWS,
    F_DUP,
    F_GEN,
    F_CH_IDEM,
    F_ER,
    F_EXECQ,
    F_ASYNCQ,
    F_PG_AUTH,
    F_PG_ROWS,
    F_PG_IDEM,
    F_PG_LEDGER,
    F_MTAB,
    F_MV,
    F_CNT,
    F_OUTCOME,
    F_SRV,
    F_P,
    F_CLI,
    F_I,
    F_CLOCK,
    F_ACKED,
    F_ERASED,
    F_REDACTED,
    F_FLAGS,
    F_NEW_USER,
) = range(len(FIELDS))
IDX = {f: i for i, f in enumerate(FIELDS)}


def rep(s, **kw):
    lst = list(s)
    for k, v in kw.items():
        lst[IDX[k]] = v
    return tuple(lst)


def tset(t, i, v):
    lst = list(t)
    lst[i] = v
    return tuple(lst)


# The mover's volatile state: (cmd, pc, si, fp, gobs, snap, fails, recopied).
def mvr(mv, pc, **kw):
    cmd, _, si, fp, gobs, snap, fails, rec = mv
    return (
        cmd,
        pc,
        kw.get("si", si),
        kw.get("fp", fp),
        kw.get("gobs", gobs),
        kw.get("snap", snap),
        kw.get("fails", fails),
        kw.get("rec", rec),
    )


def initial_states():
    rows_a = frozenset({("a", 1, LIVE)})
    rows_b = frozenset({("b", 2, LIVE), ("b", 3, DELETED)})  # b's head is a deletion
    out = []
    for role in (False, True) if ENV["ROLE_USER"] else (False,):
        s = (
            "clickhouse", 1, True, False, role,
            (rows_a, rows_b), True, (0, 0), frozenset(),
            ("none", None, 0, frozenset()), (), (),
            None, ((), ()), frozenset(), frozenset(), (None, None),
            None, (0, 0, 0, 0), None,
            (True, False, False),
            ("idle", ENV["P_WRITES"]),
            ("idle",) if ENV["CLI_RUNS"] else ("done",),
            ("idle", ENV["I_ATTEMPTS"]),
            3, frozenset(), frozenset(), frozenset(), frozenset(),
            True,
        )  # fmt: skip
        assert len(s) == len(FIELDS)
        out.append(s)
        if ENV["NEW_USER_LATE"] and not role:
            out.append(rep(s, new_user=False))
    return out


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------
def eff_ins(s):
    """Loom's old ClickHouse user can insert and alter right now."""
    return s[F_OLD_INS] and not s[F_OLD_LOCKED]


def ch_server(s):
    """The ClickHouse-path replica a request lands on: R_old, else the restarted one."""
    srv = s[F_SRV]
    if srv[R_OLD]:
        return R_OLD
    if srv[B_CH]:
        return B_CH
    return None


def physical_rows(s, si):
    rows = sorted(s[F_CH_ROWS][si])
    if si == 0 and s[F_DUP]:
        rows += [r for r in rows if r[0] == "a" and r[1] == 1]
    return tuple(sorted(rows))


def fingerprint(s, si):
    rows = s[F_CH_ROWS][si]
    if not DESIGN["fp_not_watermark"]:
        return ("max_version", max((r[1] for r in rows), default=0))
    if DESIGN["fp_content_sha"]:
        return frozenset(rows)  # count, uniqExact and the row-hash sum, exactly
    return frozenset((k, v, DELETED if f == DELETED else LIVE) for k, v, f in rows)


def enq(queue, item):
    """Queues are multisets (sorted tuples): ClickHouse finishes accepted inserts and
    flushes async inserts in no fixed order, and a canonical form merges the
    interleavings that only differ in the order two clients sent."""
    return tuple(sorted(queue + (item,)))


def ack(s, key, ver):
    return rep(s, acked=s[F_ACKED] | {(key, ver)})


def flag(s, name):
    return rep(s, flags=s[F_FLAGS] | {name})


def switched(s):
    return s[F_PG_AUTH] == "postgres"


def ch_boot_allowed(s):
    # N or N-1 configured clickhouse, the old user's credentials.
    if s[F_OLD_LOCKED]:
        return False  # HOST NONE: every HTTP request fails to authenticate
    return (not DESIGN["boot_check"]) or s[F_CH_AUTH] == "clickhouse"


def pg_boot_allowed(s):
    # `pg_profile._require_authority` configured postgres: ClickHouse's record must
    # say postgres and Postgres must hold a record of the same deployment.
    if not DESIGN["boot_check"]:
        return s[F_PG_AUTH] is not None and s[F_NEW_USER]
    if not s[F_NEW_USER]:
        return False  # cannot authenticate to ClickHouse
    if s[F_CH_AUTH] != "postgres" or s[F_PG_AUTH] is None:
        return False
    return s[F_PG_AUTH] == "postgres" if ENV["PG_BOOT_PG_VALUE"] else True


# ---------------------------------------------------------------------------
# ClickHouse: inserts finishing, flushes, merges, mutations
# ---------------------------------------------------------------------------
def land(s, owner, payload, sync=True):
    """An accepted insert reaches the table; a sync insert's client hears the outcome."""
    kind = payload[0]
    if kind == "mem":
        _, si, row = payload
        if owner == "I":
            s = flag(s, f"ghost: I's memory row b@{row[1]} landed")
        s = rep(
            s,
            ch_rows=tset(s[F_CH_ROWS], si, s[F_CH_ROWS][si] | {row}),
            gen=tset(s[F_GEN], si, s[F_GEN][si] + 1),
        )
    else:
        _, ikey, ver = payload
        s = rep(s, ch_idem=s[F_CH_IDEM] | {(ikey, ver)})
    return completes(s, owner, payload) if sync else [("", s)]


def completes(s, owner, payload):
    """The owner's request finishing with its insert (sync inserts only)."""
    if owner == "P":
        st = s[F_P]
        if st[0] != "wait":
            return [("", s)]
        _, x, si, v, n = st
        s = rep(s, P=("idle", n - 1))
        if s[F_SRV][x]:
            return [(": P acknowledged", ack(s, KEY_OF[si], v))]
        return [(": P gets no answer (replica gone)", s)]
    if owner == "CLI":
        st = s[F_CLI]
        if st[0] != "wait":
            return [("", s)]
        return [(": CLI prints success", ack(rep(s, CLI=("done",)), "a", st[1]))]
    if owner == "I":
        st = s[F_I]
        if st[0] == "wait_mem" and payload[0] == "mem":
            return [("", rep(s, I=("idem_send",) + st[1:]))]
        if st[0] == "wait_idem" and payload[0] == "idem":
            return i_answer(s, st[1], st[2], st[3])
        return [("", s)]
    return [("", s)]


def ch_steps(s, merges=True):
    out = []
    execq = s[F_EXECQ]
    for i, (owner, payload) in enumerate(execq):
        base = rep(s, execq=execq[:i] + execq[i + 1 :])
        for lab, t in land(base, owner, payload):
            out.append((f"ch: {owner}'s insert {payload} finishes{lab}", t))
    aq = s[F_ASYNCQ]
    for i, (owner, payload) in enumerate(aq):
        base = rep(s, asyncq=aq[:i] + aq[i + 1 :])
        for _lab, t in land(base, owner, payload, sync=False):
            out.append((f"ch: async queue flushes {owner}'s {payload}", t))
    if merges and ENV["MERGE"] and s[F_DUP]:
        g = tset(s[F_GEN], 0, s[F_GEN][0] + 1)
        out.append(("ch: merge collapses the memory_versions duplicate", rep(s, dup=False, gen=g)))
    if s[F_ER][2] == 1:
        out.append((f"ch: mutation ({s[F_ER][1]}) applies", apply_mutation(s)))
    return out


def apply_mutation(s):
    status, kind, _, target = s[F_ER]
    si = SCOPE_OF["b"]
    rows = s[F_CH_ROWS][si]
    if kind == "erase":
        new = frozenset(r for r in rows if (r[0], r[1]) not in target)
        s = rep(s, erased=s[F_ERASED] | target)
    else:
        new = frozenset((k, v, REDACTED if (k, v) in target else f) for k, v, f in rows)
        s = rep(s, redacted=s[F_REDACTED] | target)
    g = s[F_GEN][si] + (1 if DESIGN["partset_sees_mutations"] else 0)
    return rep(
        s,
        ch_rows=tset(s[F_CH_ROWS], si, new),
        gen=tset(s[F_GEN], si, g),
        er=(status, kind, 2, target),
    )


def erasure_steps(s):
    """The erasure worker, in a ClickHouse-path replica, writing with Loom's user."""
    if not ENV["ERASURE"] or ch_server(s) is None or not eff_ins(s):
        return []
    status, kind, phase, target = s[F_ER]
    if status == "none":
        # The request row, and the worker taking it: `queued` and `in_progress`
        # are refused alike by --apply, so one state stands for both.
        return [
            ("E: erasure of key b requested", rep(s, er=("in_progress", "erase", 0, frozenset()))),
            (
                "E: redaction of key b requested",
                rep(s, er=("in_progress", "redact", 0, frozenset())),
            ),
        ]
    if status == "in_progress" and phase == 0:
        si = SCOPE_OF["b"]
        tgt = frozenset(
            (k, v)
            for k, v, f in s[F_CH_ROWS][si]
            if k == KEY_OF[si] and (kind == "erase" or f == LIVE)
        )  # an ALTER mutation applies to the parts that exist when it is submitted
        verb = "DELETE" if kind == "erase" else "UPDATE"
        return [
            (f"E: mutation ALTER TABLE {verb} submitted", rep(s, er=("in_progress", kind, 1, tgt)))
        ]
    if status == "in_progress" and phase == 2:
        return [("E: request marked done", rep(s, er=("done", kind, 2, target)))]
    return []


# ---------------------------------------------------------------------------
# Writers
# ---------------------------------------------------------------------------
def p_steps(s):
    st = s[F_P]
    out = []
    if st[0] == "idle":
        x = ch_server(s)
        if st[1] > 0 and x is not None:
            v = s[F_CLOCK] + 1
            for si in range(NS):
                lab = f"P: memory.set {KEY_OF[si]}@{v} on {SRV_NAME[x]} (version taken, embedding)"
                out.append((lab, rep(s, P=("prep", x, si, v, st[1]), clock=v)))
    elif st[0] == "prep":
        _, x, si, v, n = st
        row = (KEY_OF[si], v, LIVE)
        pay = ("mem", si, row)
        if not s[F_SRV][x]:
            out.append(("P: request dies with its replica", rep(s, P=("idle", n - 1))))
        elif eff_ins(s):
            out.append(
                (
                    "P: insert sent, accepted, executing (sync)",
                    rep(s, P=("wait", x, si, v, n), execq=enq(s[F_EXECQ], ("P", pay))),
                )
            )
            if ENV["ASYNC"]:
                s2 = rep(s, P=("idle", n - 1), asyncq=enq(s[F_ASYNCQ], ("P", pay)))
                out.append(("P: insert queued (async) and acknowledged", ack(s2, row[0], v)))
        else:
            out.append(("P: insert refused (no grant): error", rep(s, P=("idle", n - 1))))
    return out


def cli_steps(s):
    st = s[F_CLI]
    if st[0] == "idle":
        if s[F_OLD_LOCKED]:
            return [("CLI: cannot authenticate", rep(s, CLI=("done",)))]
        if DESIGN["cli_check"] and s[F_CH_AUTH] != "clickhouse":
            return [(f"CLI: refuses to run (record {s[F_CH_AUTH]})", rep(s, CLI=("done",)))]
        v = s[F_CLOCK] + 1
        return [(f"CLI: record check passes, writes a@{v}", rep(s, CLI=("checked", v), clock=v))]
    if st[0] == "checked":
        v = st[1]
        if eff_ins(s):
            q = enq(s[F_EXECQ], ("CLI", ("mem", 0, ("a", v, LIVE))))
            return [("CLI: insert accepted", rep(s, CLI=("wait", v), execq=q))]
        return [("CLI: insert refused", rep(s, CLI=("done",)))]
    return []


def i_answer(s, x, v, n):
    if not s[F_SRV][x]:
        return [(": I's replica gone, client will retry", rep(s, I=("idle", n - 1)))]
    return [
        (": I's answer delivered", ack(rep(s, I=("done",)), "b", v)),
        (": I's answer lost, client will retry", rep(s, I=("idle", n - 1))),
    ]


def i_steps(s):
    """Client I: memory.set of key b with idempotency key 'I'."""
    st = s[F_I]
    tag = st[0]
    out = []
    if tag == "done":
        return out
    if tag == "idle":
        if st[1] <= 0:
            return out
        x = ch_server(s)
        if x is not None:
            hit = [v for k, v in s[F_CH_IDEM] if k == "I"]
            if hit:
                lab = f"I: try on {SRV_NAME[x]}: ClickHouse idempotency hit, replays b@{hit[0]}"
                out.append((lab, ack(rep(s, I=("done",)), "b", hit[0])))
            elif not eff_ins(s):
                lab = (
                    f"I: try on {SRV_NAME[x]}: miss, memory insert refused: error, "
                    "client will retry"
                )
                out.append((lab, rep(s, I=("idle", st[1] - 1))))
            else:
                # the handler runs (version taken, embed) and sends the memory insert
                v = s[F_CLOCK] + 1
                pay = ("mem", 1, ("b", v, LIVE))
                lab = f"I: try on {SRV_NAME[x]}: miss, memory insert b@{v} accepted"
                q = enq(s[F_EXECQ], ("I", pay))
                out.append((lab + " (sync)", rep(s, I=("wait_mem", x, v, st[1]), execq=q, clock=v)))
                if ENV["ASYNC"]:
                    aq = enq(s[F_ASYNCQ], ("I", pay))
                    out.append(
                        (lab + " (async)", rep(s, I=("idem_send", x, v, st[1]), asyncq=aq, clock=v))
                    )
        if s[F_SRV][B_PG]:
            hit = [v for k, v in s[F_PG_IDEM] if k == "I"]
            if hit:
                lab = f"I: try on B_pg: Postgres idempotency hit, replays b@{hit[0]}"
                out.append((lab, ack(rep(s, I=("done",)), "b", hit[0])))
            else:
                v = s[F_CLOCK] + 1
                s2 = s
                if any(k == "I" for k, _ in s[F_CH_IDEM]):
                    s2 = flag(s2, "idempotent_retry_reexecuted")
                elif ENV["STRICT_IDEM"] and any(f.startswith("ghost: I's") for f in s[F_FLAGS]):
                    s2 = flag(s2, "idempotent_retry_reexecuted (strict)")
                rows = tuple(sorted(set(s2[F_PG_ROWS][1]) | {("b", v, LIVE)}))
                s2 = rep(
                    s2,
                    pg_rows=tset(s2[F_PG_ROWS], 1, rows),
                    pg_idem=s2[F_PG_IDEM] | {("I", v)},
                    clock=v,
                    I=("done",),
                )
                out.append((f"I: try on B_pg: miss, commits b@{v} in Postgres", ack(s2, "b", v)))
        return out
    x, v, n = st[1], st[2], st[3]
    if not s[F_SRV][x]:
        return [("I: request dies with its replica, client will retry", rep(s, I=("idle", n - 1)))]
    if tag == "idem_send":
        if eff_ins(s):
            q = enq(s[F_EXECQ], ("I", ("idem", "I", v)))
            out.append(
                ("I: idempotency insert accepted", rep(s, I=("wait_idem", x, v, n), execq=q))
            )
        else:
            for lab, t in i_answer(s, x, v, n):
                out.append(("I: idempotency insert refused, fails open" + lab, t))
    return out


def admin_steps(s):
    """An administrator's statements, which read no record: creating the second
    ClickHouse user (`ch_setup._moving` guards only what `loom ch-setup` runs itself),
    and a GRANT to Loom's user."""
    out = []
    if not s[F_NEW_USER]:
        out.append(("admin: CREATE USER for the new ClickHouse user", rep(s, new_user=True)))
    if ENV["ADMIN_GRANT"] and not s[F_OLD_INS]:
        out.append(("admin: GRANT loom.* TO Loom's user", rep(s, old_ins=True)))
    return out


# ---------------------------------------------------------------------------
# Mover
# ---------------------------------------------------------------------------
def end_run(s, outcome):
    return rep(s, mv=None, outcome=outcome)


def write_ch_record(s, auth):
    # ReplacingMergeTree(epoch): each record write is at a higher epoch.
    return rep(s, ch_auth=auth, ch_epoch=s[F_CH_EPOCH] + 1)


def ledger_rows(s):
    return frozenset({"E"}) if s[F_ER][0] == "done" else frozenset()


def start_cmd(s, cmd):
    """The operator starts a command; its first read of loom.authority is part of the
    step (only the mover writes loom.authority, so nothing can change it between)."""
    p, a, b, f = s[F_CNT]
    cnt = (p + (cmd == "precopy"), a + (cmd == "apply"), b + (cmd == "abort"), f)
    s = rep(s, cnt=cnt, outcome=None)
    mv = (cmd, "", 0, None, None, None, 0, frozenset())
    pg_auth = s[F_PG_AUTH]
    if cmd == "abort":
        if pg_auth == "postgres" and DESIGN["abort_refuses_postgres"]:
            return "refuses: loom.authority says postgres", end_run(s, "abort_refused")
        return "", rep(s, mv=mvr(mv, "trunc"))
    if cmd == "apply" and pg_auth == "postgres":
        if DESIGN["recovery_reads_pg"]:
            return "loom.authority says postgres: finish step 4", rep(s, mv=mvr(mv, "sw_ch"))
        return "refuses: Postgres is neither empty nor migrating", end_run(s, "refused")
    if pg_auth == "postgres":
        return "refuses: Postgres records postgres", end_run(s, "refused")
    if s[F_VIA_ROLE] and DESIGN["fence_precondition"]:
        return "refuses: Loom's user holds its grants through a role", end_run(s, "refused")
    if not s[F_NEW_USER] and DESIGN["new_user_precondition"]:
        return "refuses: the new ClickHouse user is missing", end_run(s, "refused")
    first = "f" if cmd == "precopy" else "freeze"
    if pg_auth is None:
        # pg_migrate.migrate under its advisory lock, then loom.authority `migrating`
        return "binds Postgres: loom.authority migrating", rep(
            s, pg_auth="migrating", mv=mvr(mv, first)
        )
    return "", rep(s, mv=mvr(mv, first))


def next_scope(s, mv, done_si=None):
    rec = mv[7] if done_si is None else mv[7] | {done_si}
    si = mv[2] + 1
    if si < NS:
        return rep(s, mv=mvr(mv, "f", si=si, fp=None, gobs=None, snap=None, fails=0, rec=rec))
    if mv[0] == "precopy":
        if not DESIGN["idem_in_window"]:
            s = rep(s, pg_idem=s[F_CH_IDEM])
        if not DESIGN["ledger_in_window"]:
            s = rep(s, pg_ledger=ledger_rows(s))
        return end_run(s, "precopied")
    return rep(s, mv=mvr(mv, "window", rec=rec))


def record_value(s, mv, si):
    if DESIGN["fp_before_read"]:
        return mv[3], mv[4]
    return fingerprint(s, si), s[F_GEN][si]  # computed after the copy read


def faulty(rows):
    return rows[:-1] if rows else (("z", 99, LIVE),)


def commits(s, mv, si, rows, nxt, allow_fault):
    """The copy's Postgres commit; also a faulty one while the fault budget lasts."""
    pg = s[F_PG_ROWS]
    out = [("", rep(s, pg_rows=tset(pg, si, rows), mv=mvr(mv, nxt)))]
    c = s[F_CNT]
    if allow_fault and c[3] < ENV["FAULT_MAX"]:
        bad = rep(s, pg_rows=tset(pg, si, faulty(rows)), mv=mvr(mv, nxt), cnt=c[:3] + (c[3] + 1,))
        out.append((" (faulty copy: a row differs)", bad))
    return out


def finish_scope(s, mv, si):
    if s[F_PG_ROWS][si] != mv[5]:
        s = flag(s, "verification_passed_on_differing_copy")
    return next_scope(s, mv, done_si=si)


def answers_match(s, mv):
    """memory.get / memory.history served from Postgres against the ClickHouse
    authority: the fixed sample (key a) plus a re-copied scope of this window."""
    keys = {"a"}
    if mv[7]:
        keys.add(KEY_OF[min(mv[7])])
    for k in keys:
        si = SCOPE_OF[k]
        ch = tuple(sorted(r for r in s[F_CH_ROWS][si] if r[0] == k))
        pg = tuple(sorted(r for r in s[F_PG_ROWS][si] if r[0] == k))
        if ch != pg:
            return False
    return True


def mover_steps(s, allow_fault=True):
    """The mover's next atomic step: [(label, state)], [] while it waits."""
    mv = s[F_MV]
    if mv is None:
        return []
    cmd, pc, si = mv[0], mv[1], mv[2]
    lab = f"mover {cmd}: {pc}"

    # ---- the copy loop: a --precopy pass and --apply step 3 (Copy unit) ----
    if pc in ("f", "rc", "c2", "vrec"):
        lab += f"[{SCOPES[si]}]"
    if pc == "f":
        rec, gen = s[F_MTAB][si], s[F_GEN][si]
        if rec is not None and rec[1] == gen:
            return [(lab + " part set unchanged: skipped", next_scope(s, mv))]
        fp = fingerprint(s, si)
        if rec is not None and rec[0] == fp:
            s2 = rep(s, mtab=tset(s[F_MTAB], si, (fp, gen)))
            return [(lab + " fingerprint unchanged", next_scope(s2, mv))]
        if DESIGN["fp_before_read"]:
            return [
                (lab + " fingerprint changed", rep(s, mv=mvr(mv, "rc", fp=fp, gobs=gen, fails=0)))
            ]
        return [(lab + " changed", rep(s, mv=mvr(mv, "rc", fp=None, gobs=None, fails=0)))]
    if pc == "rc":
        # The snapshot read (ClickHouse) and the commit (Postgres) in one step: a
        # ClickHouse change between them commutes with the Postgres commit.
        snap = tuple(sorted(s[F_CH_ROWS][si])) if DESIGN["copy_final"] else physical_rows(s, si)
        mv2 = mvr(mv, pc, snap=snap)
        if not DESIGN["record_after_verify"]:
            s = rep(s, mtab=tset(s[F_MTAB], si, record_value(s, mv2, si)))
        if not DESIGN["scope_one_txn"]:
            s2 = rep(s, pg_rows=tset(s[F_PG_ROWS], si, ()), mv=mvr(mv2, "c2"))
            return [(lab + " read, delete committed (own txn)", s2)]
        if DESIGN["scope_delete_first"]:
            rows = snap
        else:
            rows = tuple(sorted(set(s[F_PG_ROWS][si]) | set(snap)))
        return [
            (lab + " read and commit" + more, t)
            for more, t in commits(s, mv2, si, rows, "vrec", allow_fault)
        ]
    if pc == "c2":
        return [
            (lab + " insert committed" + more, t)
            for more, t in commits(s, mv, si, mv[5], "vrec", allow_fault)
        ]
    if pc == "vrec":
        # Read back and compare, then record the fingerprint; nothing else writes
        # Postgres before the switch, so the read back and the record are one step.
        snap = mv[5]
        if DESIGN["verify_readback"] and s[F_PG_ROWS][si] != snap:
            fails = mv[6] + 1
            if fails >= 3:
                return [(lab + " verification failed 3 times: stop", end_run(s, "stopped"))]
            return [(lab + " verification failed: re-copy", rep(s, mv=mvr(mv, "rc", fails=fails)))]
        if DESIGN["record_after_verify"]:
            s = rep(s, mtab=tset(s[F_MTAB], si, record_value(s, mv, si)))
        return [(lab + " verified, fingerprint recorded", finish_scope(s, mv, si))]

    # ---- --apply ----
    if pc == "freeze":
        if not DESIGN["freeze"]:
            return [(lab + " skipped (mutation)", rep(s, mv=mvr(mv, "revoke")))]
        if s[F_CH_AUTH] == "migrating":
            return [(lab + " ClickHouse record already migrating", rep(s, mv=mvr(mv, "revoke")))]
        return [
            (
                lab + " ClickHouse record migrating",
                rep(write_ch_record(s, "migrating"), mv=mvr(mv, "revoke")),
            )
        ]
    if pc == "revoke":
        if not DESIGN["fence_revoke"]:
            return [(lab + " skipped (mutation)", rep(s, mv=mvr(mv, "lockf")))]
        if s[F_VIA_ROLE]:
            return [(lab + " REVOKE runs, but the role still grants", rep(s, mv=mvr(mv, "lockf")))]
        return [
            (
                lab + " REVOKE INSERT, ALTER from Loom's user",
                rep(s, old_ins=False, mv=mvr(mv, "lockf")),
            )
        ]
    if pc == "lockf":
        if not DESIGN["fence_lock"]:
            return [(lab + " skipped (mutation)", rep(s, mv=mvr(mv, "fcheck")))]
        return [
            (
                lab + " record its host list and grants, ALTER USER old HOST NONE",
                rep(s, old_locked=True, mv=mvr(mv, "fcheck")),
            )
        ]
    if pc == "fcheck":
        if DESIGN["fence_verify"] and eff_ins(s):
            return [(lab + " CHECK GRANT still 1: refuse", end_run(s, "stopped"))]
        return [(lab + " CHECK GRANT 0, probe refused", rep(s, mv=mvr(mv, "wait")))]
    if pc == "wait":
        if DESIGN["fence_wait"] and s[F_EXECQ]:
            return []  # an admitted send finishes within lease_ttl_s
        if DESIGN["async_queue_empty"] and s[F_ASYNCQ]:
            return []  # system.asynchronous_inserts not empty yet
        return [(lab + " lease wait over, async queue empty", rep(s, mv=mvr(mv, "drain")))]
    if pc == "drain":
        er = s[F_ER]
        pending = (DESIGN["mutation_check"] and er[2] == 1) or (
            DESIGN["erasure_check"] and er[0] in ("queued", "in_progress", "failed")
        )
        if pending:
            if DESIGN["drain_lifts_fence"]:
                return [
                    (
                        lab + " erasure or mutation pending: lift the fence",
                        rep(s, mv=mvr(mv, "lift1")),
                    )
                ]
            return [(lab + " erasure or mutation pending: stop", end_run(s, "stopped"))]
        return [
            (
                lab + " no mutation, no erasure pending",
                rep(s, mv=mvr(mv, "f", si=0, rec=frozenset())),
            )
        ]
    if pc == "lift1":
        return [
            (
                lab + " restore the old user's grants and host list",
                rep(s, old_ins=True, old_locked=False, mv=mvr(mv, "lift2")),
            )
        ]
    if pc == "lift2":
        return [
            (
                lab + " ClickHouse record clickhouse",
                end_run(write_ch_record(s, "clickhouse"), "lifted"),
            )
        ]
    if pc == "window":
        # The window-only copies and the answer check (reads; one step each would
        # leave the same crash outcomes: both copies are idempotent).
        s2 = s
        if DESIGN["idem_in_window"]:
            s2 = rep(s2, pg_idem=s2[F_CH_IDEM])
        if DESIGN["ledger_in_window"]:
            s2 = rep(s2, pg_ledger=ledger_rows(s2))
        if DESIGN["answer_check"] and not answers_match(s2, mv):
            return [(lab + " copies done, answer check differs: stop", end_run(s2, "stopped"))]
        return [
            (lab + " idempotency and ledger copied, answers match", rep(s2, mv=mvr(mv, "recheck")))
        ]
    if pc == "recheck":
        if DESIGN["switch_recheck"] and eff_ins(s):
            return [(lab + " old user can insert: stop", end_run(s, "stopped"))]
        nxt = "sw_pg" if DESIGN["switch_pg_first"] else "sw_ch"
        return [(lab + " old user fenced", rep(s, mv=mvr(mv, nxt)))]
    if pc == "sw_pg":
        s2 = s
        if any(s[F_PG_ROWS][i] != tuple(sorted(s[F_CH_ROWS][i])) for i in range(NS)):
            s2 = flag(s2, "switch_on_differing_copy")
        s2 = rep(s2, pg_auth="postgres", mtab=(None,) * NS)  # + scope_generations seeded
        if not DESIGN["switch_pg_first"]:
            return [(lab + " Postgres txn: loom.authority postgres", end_run(s2, "switched"))]
        return [(lab + " Postgres txn: loom.authority postgres", rep(s2, mv=mvr(mv, "sw_ch")))]
    if pc == "sw_ch":
        s2 = s if s[F_CH_AUTH] == "postgres" else write_ch_record(s, "postgres")
        if s[F_PG_AUTH] == "postgres":
            return [(lab + " ClickHouse record postgres", end_run(s2, "switched"))]
        return [(lab + " ClickHouse record postgres", rep(s2, mv=mvr(mv, "sw_pg")))]

    # ---- --abort ----
    if pc == "trunc":
        s2 = flag(s, "abort_after_postgres") if s[F_PG_AUTH] == "postgres" else s
        s2 = rep(
            s2,
            pg_rows=((),) * NS,
            pg_idem=frozenset(),
            pg_ledger=frozenset(),
            mtab=(None,) * NS,
            pg_auth=None,
            mv=mvr(mv, "grant"),
        )
        return [(lab + " truncate copies, delete loom.authority", s2)]
    if pc == "grant":
        s2 = rep(s, old_ins=True, old_locked=False) if DESIGN["abort_grant_back"] else s
        return [
            (lab + " restore the old user's grants and host list", rep(s2, mv=mvr(mv, "chrec")))
        ]
    if pc == "chrec":
        return [
            (
                lab + " ClickHouse record clickhouse",
                end_run(write_ch_record(s, "clickhouse"), "aborted"),
            )
        ]
    raise AssertionError((cmd, pc))


# ---------------------------------------------------------------------------
# Operator and the whole step relation
# ---------------------------------------------------------------------------
def operator_steps(s):
    out = []
    srv = s[F_SRV]
    if srv[R_OLD]:
        out.append(("operator: stops R_old", rep(s, srv=tset(srv, R_OLD, False))))
    if srv[B_CH]:
        out.append(("operator: stops B_ch", rep(s, srv=tset(srv, B_CH, False))))
    elif not srv[R_OLD] and ch_boot_allowed(s):
        out.append((f"B_ch: boots (record {s[F_CH_AUTH]})", rep(s, srv=tset(srv, B_CH, True))))
    if not srv[B_PG] and pg_boot_allowed(s):
        out.append(
            ("operator: starts B_pg (postgres, new user): boots", rep(s, srv=tset(srv, B_PG, True)))
        )
    if s[F_MV] is None:
        p, a, b, _ = s[F_CNT]
        for cmd, used, cap in (
            ("precopy", p, ENV["PRECOPY_MAX"]),
            ("apply", a, ENV["APPLY_MAX"]),
            ("abort", b, ENV["ABORT_MAX"]),
        ):
            if used < cap:
                lab, t = start_cmd(s, cmd)
                out.append((f"operator: runs --{cmd}" + (f": {lab}" if lab else ""), t))
    return out


def successors(s):
    out = mover_steps(s)
    mv = s[F_MV]
    if mv is not None:
        out.append((f"CRASH: mover {mv[0]} before {mv[1]}", rep(s, mv=None, outcome="crashed")))
    out += ch_steps(s)
    out += erasure_steps(s)
    out += p_steps(s)
    out += cli_steps(s)
    out += i_steps(s)
    out += admin_steps(s)
    out += operator_steps(s)
    return out


# ---------------------------------------------------------------------------
# Invariants
# ---------------------------------------------------------------------------
def inv_acked_in_authority(s):
    """Every acknowledged write is in the serving authority after the switch."""
    if not switched(s):
        return True
    for k, v in s[F_ACKED]:
        if (k, v) not in s[F_ERASED] and not any(
            r[0] == k and r[1] == v for r in s[F_PG_ROWS][SCOPE_OF[k]]
        ):
            return False
    return True


def inv_single_writing_authority(s):
    """Never two authorities accepting writes."""
    ch_side = eff_ins(s) and (ch_server(s) is not None or s[F_CLI][0] == "checked")
    return not (ch_side and s[F_SRV][B_PG])


def inv_no_erased_in_pg(s):
    """No erased or redacted content in Postgres after the switch."""
    if not switched(s):
        return True
    for si in range(NS):
        for k, v, f in s[F_PG_ROWS][si]:
            if (k, v) in s[F_ERASED] or ((k, v) in s[F_REDACTED] and f != REDACTED):
                return False
    return True


def inv_abort_never_after_postgres(s):
    """--abort never runs once Postgres says postgres."""
    return "abort_after_postgres" not in s[F_FLAGS]


def inv_idempotent_retry_replays(s):
    """An idempotent retry across the window replays its stored answer."""
    return not any(f.startswith("idempotent_retry_reexecuted") for f in s[F_FLAGS])


def inv_verification_sound(s):
    """Verification never passes on a copy that differs from the rows read."""
    return "verification_passed_on_differing_copy" not in s[F_FLAGS]


def inv_switch_on_identical_copy(s):
    """At the switch every scope in Postgres equals ClickHouse's FINAL view."""
    return "switch_on_differing_copy" not in s[F_FLAGS]


def inv_erasure_ledger_complete(s):
    """A finished erasure is in Postgres's erasure_ledger after the switch."""
    return not (switched(s) and s[F_ER][0] == "done" and "E" not in s[F_PG_LEDGER])


INVARIANTS = [
    ("acked_write_in_serving_authority", inv_acked_in_authority),
    ("never_two_writing_authorities", inv_single_writing_authority),
    ("no_erased_or_redacted_content_in_postgres", inv_no_erased_in_pg),
    ("abort_never_after_postgres_record", inv_abort_never_after_postgres),
    ("idempotent_retry_replays", inv_idempotent_retry_replays),
    ("verification_never_passes_on_differing_copy", inv_verification_sound),
    ("switch_only_on_identical_copy", inv_switch_on_identical_copy),
    ("erasure_ledger_complete_after_switch", inv_erasure_ledger_complete),
]
CONVERGE = "rerun_after_crash_converges"


def first_violation(s):
    for name, pred in INVARIANTS:
        if not pred(s):
            return name
    return None


# ---------------------------------------------------------------------------
# Re-run convergence, checked from every state a mover crash leaves: re-running
# --apply with no further crash ends switched; or with the fence lifted, and once
# the operator lets the erasure finish, a further --apply ends switched; or it
# stops before the switch and --abort then ends aborted. Running --abort instead
# ends aborted with the ClickHouse authority able to resume, or refuses because
# Postgres says postgres, and --apply then finishes the switch.
# ---------------------------------------------------------------------------
def run_to_end(s, trace, limit=200):
    for _ in range(limit):
        if s[F_MV] is None:
            return s
        ms = mover_steps(s, allow_fault=False)
        if ms:
            lab, s = ms[0]
        else:
            drains = [e for e in ch_steps(s, merges=False) if "mutation" not in e[0]]
            if not drains:
                trace.append("(stuck: the mover waits and nothing drains)")
                return None
            lab, s = drains[0]
        trace.append(lab)
        bad = first_violation(s)
        if bad:
            trace.append(f"(violates {bad})")
            return None
    trace.append("(no end within the step limit)")
    return None


def let_erasure_finish(s, trace, limit=50):
    for _ in range(limit):
        er = s[F_ER]
        if er[0] in ("none", "done") and er[2] != 1 and not s[F_EXECQ] and not s[F_ASYNCQ]:
            return s
        if ch_server(s) is None:
            if not ch_boot_allowed(s):
                trace.append("(no ClickHouse-path replica can start)")
                return None
            s = rep(s, srv=tset(s[F_SRV], B_CH, True))
            trace.append("operator: starts B_ch")
            continue
        steps = erasure_steps(s) + ch_steps(s, merges=False)
        if not steps:
            trace.append("(the erasure cannot finish)")
            return None
        lab, s = steps[0]
        trace.append(lab)
    return None


def good_switched(s):
    return (
        s[F_PG_AUTH] == "postgres"
        and s[F_CH_AUTH] == "postgres"
        and not eff_ins(s)
        and s[F_OLD_LOCKED]
        and s[F_NEW_USER]  # step 5: the deployment can start with the new user
    )


def good_aborted(s):
    return (
        s[F_PG_AUTH] is None
        and s[F_CH_AUTH] == "clickhouse"
        and eff_ins(s)
        and all(r == () for r in s[F_PG_ROWS])
    )


def start(s, cmd, trace):
    lab, t = start_cmd(s, cmd)
    trace.append(f"operator: runs --{cmd}" + (f": {lab}" if lab else ""))
    return t


def converge_apply(s, trace):
    for _ in range(4):
        s = run_to_end(start(s, "apply", trace), trace)
        if s is None:
            return False
        out = s[F_OUTCOME]
        if out == "switched":
            if good_switched(s):
                return True
            trace.append("(switched, but the records or grants are wrong)")
            return False
        if out == "lifted":
            if s[F_CH_AUTH] != "clickhouse" or not eff_ins(s):
                trace.append("(lifted, but the ClickHouse authority cannot resume)")
                return False
            s = let_erasure_finish(s, trace)
            if s is None:
                return False
            continue
        if out == "refused" and s[F_CH_AUTH] == "clickhouse" and eff_ins(s) and not switched(s):
            # e.g. the new user is missing: the admin creates it, then --apply again
            if not s[F_NEW_USER] and not s[F_VIA_ROLE]:
                s = rep(s, new_user=True)
                trace.append("admin: CREATE USER for the new ClickHouse user")
                continue
            return True  # refused before freezing: the deployment runs on as it was
        if out in ("refused", "stopped"):
            return converge_abort(s, trace)
        trace.append(f"(--apply ended {out})")
        return False
    trace.append("(no switch after repeated lifts)")
    return False


def converge_abort(s, trace):
    s = run_to_end(start(s, "abort", trace), trace)
    if s is None:
        return False
    if s[F_OUTCOME] == "aborted":
        if good_aborted(s):
            return True
        trace.append("(aborted, but the ClickHouse authority cannot resume)")
        return False
    if s[F_OUTCOME] == "abort_refused":
        s = run_to_end(start(s, "apply", trace), trace)
        if s is not None and s[F_OUTCOME] == "switched" and good_switched(s):
            return True
        trace.append("(--abort refused and --apply did not finish the switch)")
        return False
    trace.append(f"(--abort ended {s[F_OUTCOME]})")
    return False


def check_converges(s):
    t1 = ["re-run --apply:"]
    if not converge_apply(s, t1):
        return t1
    t2 = ["run --abort:"]
    if not converge_abort(s, t2):
        return t2
    return None


# ---------------------------------------------------------------------------
# Breadth-first search with hash compaction; traces are rebuilt by replaying the
# recorded successor choice from the initial state.
# ---------------------------------------------------------------------------
def describe(s):
    keys = (
        "ch_auth", "ch_epoch", "old_ins", "old_locked", "pg_auth", "ch_rows", "dup",
        "pg_rows", "mtab", "ch_idem", "pg_idem", "er", "execq", "asyncq", "srv",
        "acked", "erased", "redacted", "outcome",
    )  # fmt: skip
    return "\n       ".join(f"{k} = {s[IDX[k]]}" for k in keys)


def rebuild(inits, parent, choice, idx):
    chain = []
    while parent[idx] >= 0:
        chain.append(idx)
        idx = parent[idx]
    s = inits[idx]
    grants = "through a role" if s[F_VIA_ROLE] else "direct"
    new_user = "exists" if s[F_NEW_USER] else "missing"
    labels = [f"(initial state {idx}: old user's grants {grants}, new ClickHouse user {new_user})"]
    for j in reversed(chain):
        lab, s = successors(s)[choice[j]]
        labels.append(lab)
    return labels, s


def report(name, inits, parent, choice, idx, extra=None):
    labels, s = rebuild(inits, parent, choice, idx)
    print(f"VIOLATION: {name}")
    print(f"shortest trace ({len(labels) - 1} steps):")
    for n, lab in enumerate(labels):
        print(f"  {n:3d}. {lab}")
    for line in extra or ():
        print(f"         {line}")
    print("state at the end of the BFS trace:\n       " + describe(s))


def explore(quiet=False):
    t0 = time.time()
    inits = initial_states()
    seen = set()
    parent = array("q")
    choice = array("H")
    q = deque()
    for s in inits:
        seen.add(hash(s))
        parent.append(-1)
        choice.append(0)
        q.append((len(parent) - 1, s, False))
    crash_checks = 0
    while q:
        i, s, crashed = q.popleft()
        bad = first_violation(s)
        if bad:
            report(bad, inits, parent, choice, i)
            return 1, len(parent), time.time() - t0, crash_checks
        if crashed:
            crash_checks += 1
            tr = check_converges(s)
            if tr is not None:
                report(CONVERGE, inits, parent, choice, i, tr)
                return 1, len(parent), time.time() - t0, crash_checks
        for n, (lab, t) in enumerate(successors(s)):
            h = hash(t)
            if h not in seen:
                seen.add(h)
                parent.append(i)
                choice.append(n)
                q.append((len(parent) - 1, t, lab.startswith("CRASH")))
        if not quiet and i and i % 500000 == 0:
            print(
                f"  ... {len(parent)} states, frontier {len(q)}, {time.time() - t0:.0f}s",
                flush=True,
            )
    return 0, len(parent), time.time() - t0, crash_checks


# ---------------------------------------------------------------------------
# Scenarios. Putting every actor in one search is about 3e9 states (measured
# factors over the bare mover: the idempotent client x81, P with the CLI x120,
# the erasure x15, faults x2, the merge x2.7), beyond a pure-Python search in 10
# minutes and 2 GB. Each scenario runs the mover, ClickHouse, the operator, the
# replicas, the admin and crashes at every step with the actors listed, every
# interleaving of their steps explored. Writers interact with each other only
# through the clock and the shared queues the fence drains, so each property
# is checked in a scenario holding every actor it involves.
# ---------------------------------------------------------------------------
_NONE = dict(P_WRITES=0, CLI_RUNS=0, I_ATTEMPTS=0, ERASURE=0, FAULT_MAX=0, ROLE_USER=0, MERGE=0)
SCENARIOS = {
    "writes": (
        "P (sync and async) and the CLI writing across precopy, fence and switch; "
        "replicas stopped or missed, B_ch and B_pg booting, a merge",
        dict(_NONE, P_WRITES=1, CLI_RUNS=1, MERGE=1),
    ),
    "idempotency": (
        "I's try and retry across the window (CH path, then B_pg), the CLI writing",
        dict(_NONE, I_ATTEMPTS=2, CLI_RUNS=1),
    ),
    "erasure": (
        "a deletion or a redaction in flight at any point, P writing, a merge",
        dict(_NONE, ERASURE=1, P_WRITES=1, MERGE=1),
    ),
    "erasure_idempotency": (
        "an erasure of b and I's retried write of b (one --apply run; the convergence "
        "check re-runs it after every crash)",
        dict(_NONE, ERASURE=1, I_ATTEMPTS=2, APPLY_MAX=1),
    ),
    "verification": (
        "faulty copies, the memory_versions duplicate and its merge, an old user "
        "whose grants come through a role, the new user created late, P and the CLI writing",
        dict(_NONE, FAULT_MAX=1, MERGE=1, ROLE_USER=1, NEW_USER_LATE=1, P_WRITES=1, CLI_RUNS=1),
    ),
}
DEFAULT_SCENARIOS = list(SCENARIOS)
# A hazard outside the design, run on request, which finds a violation: a retry runs
# again when the fence refused the first try's idempotency insert after its memory
# insert landed, as it does whenever that insert fails under the ClickHouse authority.
SCENARIOS.update(
    {
        "hazard_idempotency_fail_open": (
            "a retry re-executes when the fence refused the first try's idempotency insert",
            dict(_NONE, I_ATTEMPTS=2, STRICT_IDEM=1),
        ),
    }
)
ENV_DEFAULT = dict(ENV)


def set_env(scenario, overrides):
    ENV.clear()
    ENV.update(ENV_DEFAULT)
    ENV.update(SCENARIOS[scenario][1])
    ENV.update(overrides)


def run_scenarios(names, overrides, quiet=False):
    """Returns (exit code, total states, seconds, failing scenario or None)."""
    total, t0 = 0, time.time()
    for name in names:
        set_env(name, overrides)
        if not quiet:
            print(f"scenario {name}: {SCENARIOS[name][0]}")
            print(
                "  env: "
                + " ".join(
                    f"{k}={v}" for k, v in ENV.items() if v != ENV_DEFAULT.get(k) or k in overrides
                )
            )
        code, n, secs, crashes = explore(quiet=quiet)
        total += n
        if code:
            if not quiet:
                print(f"  {n} states generated before the violation, {secs:.1f}s")
            return 1, total, time.time() - t0, name
        if not quiet:
            print(
                f"  ok: {n} states, {crashes} crash states re-run to convergence, {secs:.1f}s",
                flush=True,
            )
    return 0, total, time.time() - t0, None


def mutation_report(names, overrides):
    import contextlib
    import io

    print(f"{'mutation':24s} {'result':7s} {'scenario':20s} invariant")
    for mut in AS_DESIGNED:
        DESIGN.clear()
        DESIGN.update(AS_DESIGNED)
        DESIGN[mut] = not DESIGN[mut]
        buf = io.StringIO()
        with contextlib.redirect_stdout(buf):
            code, n, secs, where = run_scenarios(names, overrides, quiet=True)
        if code:
            inv = buf.getvalue().splitlines()[0].replace("VIOLATION: ", "")
            print(f"{mut:24s} {'caught':7s} {where:20s} {inv}", flush=True)
        else:
            print(f"{mut:24s} {'masked':7s} {'-':20s} -  ({n} states)", flush=True)
    DESIGN.clear()
    DESIGN.update(AS_DESIGNED)
    return 0


def main():
    ap = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    ap.add_argument(
        "--mutate", action="append", default=[], metavar="NAME", help="flip one DESIGN rule"
    )
    ap.add_argument("--list-mutations", action="store_true")
    ap.add_argument(
        "--mutation-report", action="store_true", help="each single-rule mutation in turn"
    )
    ap.add_argument(
        "--scenario",
        action="append",
        default=[],
        metavar="NAME",
        help="run these scenarios (default: all but the hazard_* ones)",
    )
    ap.add_argument("--list-scenarios", action="store_true")
    ap.add_argument(
        "--env",
        action="append",
        default=[],
        metavar="KEY=VALUE",
        help="override a bound or option on top of each scenario",
    )
    args = ap.parse_args()
    overrides = {}
    for kv in args.env:
        k, _, v = kv.partition("=")
        if k not in ENV:
            sys.exit(f"unknown env key {k}; known: {', '.join(ENV)}")
        overrides[k] = int(v)
    if args.list_mutations:
        for k in DESIGN:
            print(k)
        return 0
    if args.list_scenarios:
        for k, (doc, _) in SCENARIOS.items():
            print(f"{k:30s} {doc}")
        return 0
    for name in args.scenario:
        if name not in SCENARIOS:
            sys.exit(f"unknown scenario {name}; --list-scenarios lists them")
    names = args.scenario or DEFAULT_SCENARIOS
    for name in args.mutate:
        if name not in DESIGN:
            sys.exit(f"unknown mutation {name}; --list-mutations lists them")
        DESIGN[name] = not DESIGN[name]
    if args.mutation_report:
        return mutation_report(names, overrides)
    flipped = [k for k in DESIGN if DESIGN[k] != AS_DESIGNED[k]]
    print("design:", "as designed" if not flipped else "mutated: " + ", ".join(flipped))
    code, total, secs, where = run_scenarios(names, overrides)
    if code:
        print(f"FAILED in scenario {where}: {total} states in all, {secs:.1f}s")
        return 1
    print(
        f"OK: {total} states in {len(names)} scenarios, 0 violations of "
        f"{len(INVARIANTS) + 1} invariants, {secs:.1f}s"
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
