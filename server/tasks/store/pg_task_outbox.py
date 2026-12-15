"""Under the Postgres authority, the task events not yet in ClickHouse's `loom.task_events`:
`loom.task_outbox` (Postgres migration 054_task_outbox.sql). The commit that writes a
task's transition inserts its event's row (`insert`), and the `task_event_send` worker
(server/tasks/workers/task_event_send.py) claims rows under a lease (`claim`), sends them
in one insert under that lease, deletes the rows it sent, guarded by its claim
(`delete_sent`), and counts what ClickHouse refused alone (`count_refusal`). ClickHouse-only
inserts each event itself (`repo.insert_event`) and has no outbox.

A row is claimed only once no send of an earlier claim can still land: never claimed
(`lease_until` NULL), or its lease ended the insert bound ago. So two sends of one row
never overlap, and a pass's delete removes no row whose earlier send an erasure must
still wait out. A row refused LOOM_PG_DELIVERY_MAX_ATTEMPTS times is parked
(`lease_until` 'infinity'): no pass sends it and no cursor waits for it. The send that
parked it may still land, since a dropped connection counts as a refusal when ClickHouse
answers the probe after it. So parking keeps the time that send started by
(`fenced_until`): an erasure waits it out, and a row an operator retries is claimed only
once that time is the insert bound ago.

A cursor page of a scope stops before the oldest event of that scope not yet sent
(`page_end`), read before the page, so an event sent and deleted between the two reads
is in the page. `history` is a task's events not yet sent. The row is the event as JSON
text, which writes a NUL and a lone surrogate as ASCII escapes, so no event refuses its
transition's commit.
"""

from __future__ import annotations

import json
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime
from typing import Any, cast
from uuid import UUID

from server.core import org_registry, pg
from server.core.ch_writes import encodable_row
from server.core.error_summary import error_summary
from server.observability import pg_pipeline
from server.tasks.store.rows import TaskEventRow

# The columns task_events fills from its DDL defaults when a writer sets none: every row
# of one insert carries the same columns.
_DEFAULTS = {"user_id": "-", "session_id": "-", "source_class": ""}
_MAX_SEQ = 2**63 - 1


@dataclass(frozen=True)
class Claimed:
    """A row a claim leased: `lease_until` is the claim's, which its delete and a counted
    refusal match, so they change nothing a later claim took."""

    org: str
    seq: int
    inbox: str
    task_id: str
    lease_until: datetime
    row: TaskEventRow


def encode(event: Mapping[str, Any]) -> str:
    """An event row as the outbox stores it: JSON, ASCII only."""
    return json.dumps(
        {**event, "task_id": str(event["task_id"]), "ts": event["ts"].isoformat()},
        sort_keys=True,
    )


def decode(text: str) -> TaskEventRow:
    """A stored row as task_events takes it: what UTF-8 cannot encode (a lone surrogate)
    becomes `?` (`encodable_row`), so one such event refuses no insert it shares."""
    row = {**_DEFAULTS, **json.loads(text)}
    # task_events keeps milliseconds: an event reads the same before and after it lands.
    ts = datetime.fromisoformat(row["ts"])
    row["ts"] = ts.replace(microsecond=ts.microsecond // 1000 * 1000)
    return cast(TaskEventRow, encodable_row(row))


async def insert(conn: Any, events: Sequence[TaskEventRow]) -> None:
    """The events' rows, in the transaction that writes their transitions (`conn`): no
    pass sees them before it commits, and every pass may claim them once it has."""
    if not events:
        return
    await conn.execute(
        "INSERT INTO loom.task_outbox (org, seq, namespace, inbox, from_subject, task_id, row) "
        "SELECT * FROM unnest($1::text[], $2::bigint[], $3::text[], $4::text[], $5::text[], "
        "$6::uuid[], $7::text[])",
        [e["org"] for e in events],
        [int(e["seq"]) for e in events],
        [e["namespace"] for e in events],
        [e["inbox"] for e in events],
        [e["from_subject"] for e in events],
        [str(e["task_id"]) for e in events],
        [encode(e) for e in events],
    )


async def claim(refused: Sequence[str], *, limit: int, lease_s: float, after: int) -> list[Claimed]:
    """Lease up to `limit` rows past seq `after` of the orgs `refused` leaves out, oldest
    seq first, for `lease_s` seconds: a row never claimed, or one whose lease ended, or
    whose parked send started (a retried row), the insert bound ago. The claim is an
    UPDATE, so every row it returns is on the synchronous standbys before it is sent; it
    changes no indexed column."""
    rows = await pg.fetch(
        "UPDATE loom.task_outbox o SET lease_until = clock_timestamp() + make_interval(secs => $3) "
        "FROM (SELECT t.org, t.seq FROM loom.task_outbox t WHERE t.seq > $4 "
        "AND COALESCE(GREATEST(t.lease_until, t.fenced_until), '-infinity') "
        "<= now() - make_interval(secs => $5) "
        f"AND {org_registry.pg_refused_sql('t.org', 1)} "
        "ORDER BY t.seq LIMIT $2 FOR UPDATE SKIP LOCKED) c "
        "WHERE o.org = c.org AND o.seq = c.seq "
        "RETURNING o.org, o.seq, o.inbox, o.task_id, o.lease_until, o.row",
        list(refused),
        int(limit),
        float(lease_s),
        int(after),
        pg.insert_bound_s(),
    )
    claims = [
        Claimed(
            str(r["org"]),
            int(r["seq"]),
            str(r["inbox"]),
            str(r["task_id"]),
            r["lease_until"],
            decode(r["row"]),
        )
        for r in rows
    ]
    return sorted(claims, key=lambda c: c.seq)


async def delete_sent(claims: Sequence[Claimed]) -> None:
    """Delete the rows these claims sent, each while its claim still holds it."""
    if not claims:
        return
    await pg.execute(
        "DELETE FROM loom.task_outbox o "
        "USING unnest($1::text[], $2::bigint[], $3::timestamptz[]) AS d(org, seq, lease_until) "
        "WHERE o.org = d.org AND o.seq = d.seq AND o.lease_until = d.lease_until",
        [c.org for c in claims],
        [c.seq for c in claims],
        [c.lease_until for c in claims],
    )


async def count_refusal(c: Claimed, error: BaseException, *, max_attempts: int) -> bool:
    """Count ClickHouse's refusal of this row sent alone, stored as the error's type and
    code; at `max_attempts` the row is parked. It keeps its claim's lease otherwise, past
    which the next claim tries it again. True when it is parked."""
    parked = await pg.fetchval(
        "UPDATE loom.task_outbox SET attempts = attempts + 1, last_error = $4, "
        # The send started before now and by the lease's end, so the insert bound past
        # the earlier of the two covers it.
        "fenced_until = CASE WHEN attempts + 1 >= $5 THEN LEAST(lease_until, now()) "
        "ELSE fenced_until END, "
        "lease_until = CASE WHEN attempts + 1 >= $5 THEN 'infinity' ELSE lease_until END "
        "WHERE org = $1 AND seq = $2 AND lease_until = $3 RETURNING lease_until = 'infinity'",
        c.org,
        c.seq,
        c.lease_until,
        error_summary(error),
        int(max_attempts),
    )
    return bool(parked)


async def page_end(
    org: str, *, inbox: str | None, from_subject: str | None, since: int, lag_s: float
) -> int | None:
    """The seq a cursor page of the scope (an inbox, a poster or both) stops before: its
    oldest event past `since` not yet sent, or the cursor lag behind Postgres's clock,
    whichever is first. An event whose seq is that far behind committed before this read
    (the stamp-age check, `pg_tasks.writing`), so it is in the outbox or in ClickHouse.
    A parked row holds no cursor. None for a scope Postgres cannot store, which no row
    holds."""
    # A cursor past bigint's range is past every seq.
    args: list[Any] = [org, min(int(since), _MAX_SEQ)]
    scopes = []
    if inbox:
        args.append(inbox)
        scopes.append(f"inbox = ${len(args)}")
    if from_subject:
        args.append(from_subject)
        scopes.append(f"from_subject = ${len(args)}")
    if not scopes:
        raise ValueError("a task event cursor names an inbox or a poster")
    if pg.unstorable(args):
        return None
    oldest = ", ".join(
        f"(SELECT seq FROM loom.task_outbox WHERE org = $1 AND {scope} AND seq > $2 "
        "AND lease_until IS DISTINCT FROM 'infinity' ORDER BY seq LIMIT 1)"
        for scope in scopes
    )
    row = await pg.fetchrow(
        f"SELECT LEAST({oldest}) AS oldest, "
        "(extract(epoch FROM statement_timestamp()) * 1000000)::bigint AS now_us",
        *args,
    )
    end = int(row["now_us"]) - int(lag_s * 1_000_000) + 1
    return end if row["oldest"] is None else min(end, int(row["oldest"]))


async def history(org: str, task_id: str, *, limit: int) -> list[TaskEventRow]:
    """The task's events not yet sent, in seq order."""
    try:
        UUID(str(task_id))
    except ValueError:
        return []
    if pg.unstorable(org):
        return []
    rows = await pg.fetch(
        "SELECT row FROM loom.task_outbox WHERE org = $1 AND task_id = $2 ORDER BY seq LIMIT $3",
        org,
        str(task_id),
        int(limit),
    )
    return [decode(r["row"]) for r in rows]


async def backlog(cap: int, refused: Sequence[str]) -> pg_pipeline.Backlog:
    """The outbox for the pipeline gauges: rows waiting to be sent (up to `cap`), parked
    ones, and the age of the oldest waiting event, from its seq's microseconds, leaving
    out the `refused` orgs and deleted ones, which no claim takes."""
    row = await pg.fetchrow(
        "SELECT (SELECT count(*) FROM (SELECT 1 FROM loom.task_outbox "
        "  WHERE lease_until IS DISTINCT FROM 'infinity' LIMIT $1) p) AS pending, "
        # A parked row has a fence: the count reads the fenced rows' index alone.
        "(SELECT count(*) FROM (SELECT 1 FROM loom.task_outbox "
        "  WHERE fenced_until IS NOT NULL AND lease_until = 'infinity' LIMIT $1) k) AS parked, "
        # An ordered walk of outbox_seq: min(seq) under the anti-join reads every row.
        "(SELECT extract(epoch FROM clock_timestamp()) - t.seq / 1000000.0 "
        "  FROM loom.task_outbox t WHERE t.lease_until IS DISTINCT FROM 'infinity' "
        f"  AND {org_registry.pg_refused_sql('t.org', 2)} ORDER BY t.seq LIMIT 1) AS oldest",
        cap + 1,  # one past the cap says the count stopped
        list(refused),
    )
    return pg_pipeline.backlog_from(row, cap)
