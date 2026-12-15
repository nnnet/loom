"""The Postgres statements both deletions of memories share: an erasure's page
(`server/erasure/store/steps_pg.py`) and the purge of mined decisions
(`server/memory/store/pg_memory.py::delete_pg_memory_keys`). A follower table added here
reaches both, and both keep their evidence alike. Pure: statement text only."""

from __future__ import annotations

from typing import Final

# A memory's revisions, each with the seq that names its delivery: its journal rows, and the
# revisions an older build wrote, which wait to be emptied. A revision can be in both, and
# in the journal twice once carried forward, so a count of them is an upper bound.
HISTORY: Final = (
    "SELECT org, namespace, user_id, memory_id, seq FROM loom.memory_journal "
    "UNION ALL SELECT org, namespace, user_id, memory_id, seq FROM loom.memory_revisions"
)

# The tables whose rows leave with their memories' revisions: each has the columns a
# deletion's predicate on the revisions reads.
FOLLOWERS: Final = ("memory_journal", "memory_vector_stage", "memory_redactions")


def delete_revisions_sql(where_r: str, bound: str, *, lease_left: str, audit_row: int) -> str:
    """The statement deleting the revisions an older build left that `where_r` (aliased
    `r.`) selects, and the deliveries of every revision of theirs, found by seq in the
    journal and in those revisions: run before the journal rows go. It reads each
    delivery's lease (`lease_left`, seconds) and moves each audit row ClickHouse lacks (its
    delivery's `audit_row` bit), from the journal row or else the old revision, to the
    outbox, due once the lease and the insert bound (`bound`) have passed: the audit trail
    outlives the memory. Each id is kept as deletion evidence, and the revisions'
    unconfirmed markers go with them. Answers how many old revisions it removed and the
    deliveries' leases."""
    # With no delivery removed, no publisher is left to wait for.
    quiet_at = (
        "coalesce((SELECT now() + make_interval(secs => max(left_s) + "
        f"{bound}) FROM held HAVING count(*) > 0), now())"
    )
    return (
        f"WITH revisions AS (DELETE FROM loom.memory_revisions r WHERE {where_r} "
        "RETURNING org, namespace, seq, memory_id, audit), "
        "gone AS (SELECT * FROM revisions UNION ALL SELECT r.org, r.namespace, r.seq, "
        f"r.memory_id, r.payload->'audit' FROM loom.memory_journal r WHERE {where_r}), "
        "owed AS (SELECT DISTINCT ON (org, namespace, seq) * FROM gone), "
        "held AS (DELETE FROM loom.memory_deliveries d USING owed "
        "  WHERE (d.org, d.namespace, d.seq) = (owed.org, owed.namespace, owed.seq) "
        f"  RETURNING {lease_left} AS left_s, d.targets, owed.org, owed.namespace, "
        f"  owed.audit), {evidence_cte(quiet_at)}, {UNMARKED_CTE}, "
        "outbox AS (INSERT INTO loom.audit_outbox (org, namespace, row_hash, audit, due_at) "
        "  SELECT org, namespace, audit->>'row_hash', audit, "
        f"    now() + make_interval(secs => greatest(left_s, 0) + {bound}) "
        f"  FROM held WHERE targets & {audit_row} <> 0 ON CONFLICT DO NOTHING) "
        "SELECT (SELECT count(*) FROM revisions) AS n, "
        "  coalesce((SELECT array_agg(left_s) FROM held), '{}') AS left_s"
    )


def delete_followers_sql(where_r: str) -> str:
    """The statement deleting the rows of `FOLLOWERS` that `where_r` (aliased `r.`)
    selects, keeping each id it removes a row of as deletion evidence: one an erasure finds
    by its redaction rows alone has no other row. How many it removed."""
    deletes = ", ".join(
        f"gone_{t} AS (DELETE FROM loom.{t} r WHERE {where_r} RETURNING org, namespace, memory_id)"
        for t in FOLLOWERS
    )
    gone = " UNION ALL ".join(f"SELECT * FROM gone_{t}" for t in FOLLOWERS)
    return f"WITH {deletes}, gone AS ({gone}), {evidence_cte()} SELECT count(*) FROM gone"


# The content keys of the deleted memories ($2 namespaces, $3 ids) that no head or
# revision holds any more: a pair's rows of another identity, which a user's page leaves,
# keep theirs. `NOT EXISTS` is safe for both callers because each keeps every write of
# its pairs out until its commit: the erasure page by its exclusive refusal locks, the
# decision purge by the rule-256 fence and its `FOR UPDATE` head locks.
DELETE_CONTENT_KEYS_SQL: Final = (
    "DELETE FROM loom.content_keys k USING unnest($2::text[], $3::uuid[]) AS p(namespace, id) "
    "WHERE k.org = $1 AND k.namespace = p.namespace AND k.key_id = p.id "
    "AND NOT EXISTS (SELECT 1 FROM loom.memory_current c WHERE c.org = $1 "
    "AND c.memory_id = p.id AND c.namespace = p.namespace) "
    f"AND NOT EXISTS (SELECT 1 FROM ({HISTORY}) r WHERE r.org = $1 "
    "AND r.memory_id = p.id AND r.namespace = p.namespace)"
)


# The CTE deleting the unconfirmed markers of the revisions `gone` removed
# (`server.core.unconfirmed`): a marker names its revision's row, which is gone.
UNMARKED_CTE: Final = (
    "unmarked AS (DELETE FROM loom.memory_unconfirmed u USING gone "
    "  WHERE (u.org, u.namespace, u.seq) = (gone.org, gone.namespace, gone.seq))"
)


def evidence_cte(quiet_at: str = "now()") -> str:
    """The CTE keeping each id `gone` removed as deletion evidence, with `quiet_at`: when
    no publisher of what it removed can still land a row. Each column keeps the later of
    what is stored and what this statement stamps, so the heads' statement never moves
    the revisions' back, and an id erased again later restarts its evidence."""
    return (
        "evidence AS (INSERT INTO loom.erased_memories AS e (org, namespace, memory_id, "
        f"quiet_at) SELECT DISTINCT org, namespace, memory_id, {quiet_at} FROM gone "
        "ON CONFLICT (org, namespace, memory_id) DO UPDATE SET "
        "erased_at = GREATEST(e.erased_at, EXCLUDED.erased_at), "
        "quiet_at = GREATEST(e.quiet_at, EXCLUDED.quiet_at) "
        "WHERE e.erased_at < EXCLUDED.erased_at OR e.quiet_at < EXCLUDED.quiet_at)"
    )
