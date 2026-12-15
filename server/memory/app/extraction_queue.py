"""Deferred extraction queue for `memory.set_from_messages`.

The inline path pays LLM extraction + embedding on the request (p50 around
11–13 s). `defer: true` stores the raw request here in one insert and
returns; `server/memory/workers/extraction_queue.py` replays it through the same
handler later, so the deferred write lands identical memories — evidence
rows, conflict surfacing, blacklist, chunk projections — only later.

Row lifecycle on `loom.memory_extraction_queue` (ReplacingMergeTree(version)):
Worker transitions mirror full rows; explicit retries update failed versions in place.

    pending --claim--> running --done--> done
                          |--error--> pending (attempts+1, backoff) | failed (>= max)
                          |--unreachable--> pending (backoff, no attempt spent)
                          \\--held--> held (until the hold ends, no attempt spent)
    failed --retry_mine--> pending (attempts = max-1, in place, same version)

`lease_until` is when a row may be claimed (again): a `running` row whose lease
has passed is reclaimable, so a worker that died mid-extraction does not strand
the batch; a failed attempt waits 15 s, 1, 5, then 30 minutes; a `held` row (its
org switched off, or its identity refused, asked to wait or unread) waits for its
hold, stored as a running lease for older workers. The enqueuer's other requests
in that namespace and for that user are not claimed either. A request still waiting a day before the
table's 30-day TTL is dropped with a memory_drops record, never removed unseen.
Extraction is idempotent under the memory plane's hash dedup, so a rare double
replay writes no second copy.

Under the Postgres authority a request is a job of kind `extraction` in `loom.jobs`
(`server/memory/store/pg_extraction_jobs.py`, `server/core/jobs.py`) and nothing here
reads or writes the ClickHouse table, which the first boot copied and emptied
(`server/memory/app/extraction_boot.py`). The job's id is the queue id; the request is
its payload's `users[user_id]`, the server's stamps beside it, and the run that completes
it clears the request and keeps the status. A claim takes the jobs of one org a statement,
the orgs in turn; a held job is `ready` with its `held: ` error, due at the hold's end,
and defers its identity's other ready jobs to then.
"""

from __future__ import annotations

import json
import logging
import uuid
from collections.abc import Awaitable, Callable, Collection, Sequence
from datetime import datetime, timedelta
from typing import Any, NamedTuple

from server.core import jobs, org_registry, pg
from server.core.ch import sequential_reads
from server.core.ch_names import split_table
from server.core.datetimes import UNIX_EPOCH, as_aware_utc, to_naive_utc
from server.core.datetimes import utc_now as _now
from server.core.errors import ValidationError, stored_caller_text
from server.core.hashing import sha256_text
from server.core.key_range import after_key_params, after_key_sql
from server.identity.domain.read_scope import (
    READ_SCOPE_KEY,
    ReadFilters,
    replayed_read_scope,
    scope_and,
    stored_read_scope,
)
from server.llm import customer
from server.memory.api.models_bulk import MemorySetFromMessagesInput
from server.memory.domain.refusals import transcript_content
from server.memory.store import pg_extraction_jobs as pg_jobs
from server.memory.store.rows import next_version
from server.settings import settings

log = logging.getLogger(__name__)

TABLE = "loom.memory_extraction_queue"

STATUS_PENDING = "pending"
STATUS_RUNNING = "running"
STATUS_HELD = "held"  # reported state; stored as a running lease with a held reason
STATUS_DONE = "done"
STATUS_FAILED = "failed"
# The labels a `last_error` leads with: a held row (`claim_batch` and `status_of` match
# on it), an unreachable provider, and a request dropped unrun.
HELD_LABEL = "held: "
UNREACHABLE_LABEL = "unreachable: "
DROPPED_LABEL = "dropped: "
_NEVER_RUN = "never run"
_EARLIER_ERROR = "an earlier error"
# Not yet extracted: what `pending_count` counts and the TTL drop looks at.
WAITING = (STATUS_PENDING, STATUS_RUNNING)

# The wait before the next claim after a failed attempt, by attempts so far (the last
# repeats); after the model provider or gateway could not be reached, the wait the
# next attempt would have, no attempt spent.
_BACKOFF_S = (15, 60, 300, 1800)  # not a setting: 15 s, a minute, 5 minutes, 30 minutes
# The table's TTL (`enqueued_at + 30 days`), and a waiting request's last day in it,
# when it is dropped with a record instead of removed unseen.
TTL_DAYS = 30  # not a setting: the table's DDL (schemas/schema.sql) sets it
_LAST_DAY = TTL_DAYS - 1  # not a setting: follows the table's TTL
_DROP_PER_PASS = 500  # not a setting: the rest are dropped on the next passes
_SWEEP_PER_PASS = 1000  # not a setting: the rest are deleted on the next passes

# Who queued a row: N-1 stores the enqueuer only in the payload; new rows use the column.
_ENQUEUER = "if(enqueued_by != '', enqueued_by, JSONExtractString(payload, 'enqueued_by'))"

# Columns of the queue table, in insert order. A new column belongs here AND in
# `_mirror` — the RMT contract is the same as loom.memory's.
COLUMNS = (
    "org",
    "namespace",
    "agent",
    "user_id",
    "session_id",
    "queue_id",
    "payload",
    "message_count",
    "content_chars",
    "status",
    "attempts",
    "lease_until",
    "last_error",
    "written",
    "enqueued_at",
    "updated_at",
    "version",
    "enqueued_by",
)

_SYNC = {"async_insert": 0, "wait_for_async_insert": 1}


# The token-stamped principal (`kind:subject`) rides the replay payload and the
# claim's own column. `rebuild_input` strips server metadata before validation.
ENQUEUED_BY_KEY = "enqueued_by"
# The agent a filed assistant rule is for, resolved from the enqueuing token
# (`agent_rules.request_rule_agent`), so the replay files as the inline
# call would; '' (or a payload without it) files nothing.
RULE_AGENT_KEY = "rule_agent"
# The enqueuing token's verified capture origin, so the replay stamps its rows as
# the inline call would; N-1's replay ignores the key and writes them caller-written.
CAPTURE_ORIGIN_KEY = "capture_origin"
# Whom the request's raw turns belong to (`session_owner()` at enqueue), so the replay
# stamps the evidence rows as the inline call would; N-1's replay ignores the key.
SESSION_OWNER_KEY = "session_owner"
# The server's stamps on a stored request. Under the Postgres authority a job keeps them
# beside the request, which alone is the caller's content and is cleared when the job
# is done.
_STAMPS = (ENQUEUED_BY_KEY, RULE_AGENT_KEY, CAPTURE_ORIGIN_KEY, SESSION_OWNER_KEY, READ_SCOPE_KEY)
# Where a claimed job rides on the row a Postgres-authority claim returns, and where the
# worker puts its renewed hold on it while it runs (`jobs.Held`).
JOB_KEY = "job"
HELD_KEY = "held"


def payload_for(
    input: Any, *, scope: ReadFilters, enqueued_by: str | None = None, rule_agent: str = ""
) -> tuple[str, int, int]:
    """Serialize a MemorySetFromMessagesInput for storage: the request minus
    `defer` (the replay must run inline), plus the enqueuing principal
    (`enqueued_by`, else the current request's `writer_actor()`), whom its raw
    turns belong to (`session_owner()`), the request's resolved read `scope`
    and the agent a filed rule is for (`rule_agent`, '' files nothing).
    Returns (json, messages, chars)."""
    from server.memory.app.provenance import capture_origin, session_owner, writer_actor

    data = input.model_dump(mode="json", exclude={"defer"})
    msgs = data.get("messages") or []
    chars = sum(len(str(m.get("content", ""))) for m in msgs)
    actor = writer_actor() if enqueued_by is None else str(enqueued_by)
    if actor:
        data[ENQUEUED_BY_KEY] = actor
    if origin := capture_origin():
        data[CAPTURE_ORIGIN_KEY] = origin
    if owner := session_owner():
        data[SESSION_OWNER_KEY] = owner
    data[RULE_AGENT_KEY] = rule_agent
    data[READ_SCOPE_KEY] = stored_read_scope(scope)
    return json.dumps(data, ensure_ascii=False, separators=(",", ":")), len(msgs), chars


def enqueued_actor(row: dict[str, Any]) -> str:
    """The principal stored on a queue row's payload, '' when it names none
    (a row enqueued by a dev-mode server)."""
    try:
        return str(json.loads(row.get("payload") or "{}").get(ENQUEUED_BY_KEY) or "")
    except (ValueError, TypeError, AttributeError):
        return ""


def _job_payload(stored: dict[str, Any], user_id: str) -> dict[str, Any]:
    """A stored request as its job holds it: the request under `users[user_id]`, the
    server's stamps beside it."""
    request = {k: v for k, v in stored.items() if k not in _STAMPS}
    return {"users": {user_id: request}, **{k: stored[k] for k in _STAMPS if k in stored}}


def _stored_payload(payload: dict[str, Any], user_id: str) -> str:
    """A job's request with its stamps, as the queue table's `payload` holds it: what the
    replay reads."""
    stamps = {k: v for k, v in payload.items() if k != "users"}
    request = payload.get("users", {}).get(user_id) or {}
    return json.dumps({**request, **stamps}, ensure_ascii=False, separators=(",", ":"))


def _summary(
    message_count: int, content_chars: int, written: int, spent: int, enqueued_by: str
) -> dict[str, Any]:
    """What a status read shows of a job besides its state: never content."""
    return {
        "message_count": int(message_count),
        "content_chars": int(content_chars),
        "written": int(written),
        "spent": int(spent),
        "enqueued_by": enqueued_by,
    }


async def enqueue(
    input: Any, *, scope: ReadFilters, rule_agent: str = "", ch: Any | None = None
) -> str:
    """Persist one deferred set_from_messages request, with the agent a rule it
    files is for ('' files nothing). Returns the queue_id the enqueuing principal
    polls with `memory.extraction_status_mine` and replays, once failed, with
    `memory.extraction_retry_mine`; `memory.extraction_status` reports it too."""
    from server.core.ch import get_client

    payload, n_msgs, chars = payload_for(input, scope=scope, rule_agent=rule_agent)
    if pg.enabled():
        return await _enqueue_job(input, json.loads(payload), n_msgs, chars)
    ch = ch or get_client()
    now = _now()
    qid = uuid.uuid4().hex
    row = {
        "org": input.org,
        "namespace": input.namespace,
        "agent": input.agent,
        "user_id": input.user_id,
        "session_id": input.session_id,
        "queue_id": qid,
        "payload": payload,
        "message_count": n_msgs,
        "content_chars": chars,
        "status": STATUS_PENDING,
        "attempts": 0,
        "lease_until": UNIX_EPOCH,
        "last_error": "",
        "written": 0,
        "enqueued_at": now,
        "updated_at": now,
        "version": next_version(),
        "enqueued_by": str(json.loads(payload).get(ENQUEUED_BY_KEY) or ""),
    }
    await _insert_rows(ch, [row], skip_refused=False, create=True)
    return qid


async def _enqueue_job(input: Any, stored: dict[str, Any], n_msgs: int, chars: int) -> str:
    """The request as a job, inserted in the transaction that holds its scope's refusal
    locks and finds its content not refused, as a queue row's insert is admitted. A request
    whose identity or enqueuer Postgres cannot store is refused before any statement: the
    refusal locks are named after it, and the enqueuer is what its owner's status reads and
    retries match."""
    from server.memory.store.refusals import check_postgres, content_policy_row, lock_postgres

    enqueuer = str(stored.get(ENQUEUED_BY_KEY) or "")
    identity = {
        c: getattr(input, c) for c in ("org", "namespace", "agent", "user_id", "session_id")
    }
    if pg.unstorable((enqueuer, *identity.values())):
        raise ValidationError(
            "the request's org, namespace, agent, user, session or enqueuer holds a NUL "
            "character or a lone surrogate, which Postgres cannot store"
        )
    policy = [content_policy_row(identity, [*transcript_content(stored)])]
    queue_id = uuid.uuid4()
    async with pg.transaction() as conn:
        await lock_postgres(conn, policy)
        await check_postgres(conn, policy)
        await jobs.enqueue(
            input.org,
            pg_jobs.KIND,
            _job_payload(stored, input.user_id),
            namespace=input.namespace,
            agent=input.agent,
            user_id=input.user_id,
            session_id=input.session_id,
            summary=_summary(n_msgs, chars, 0, 0, enqueuer),
            job_id=queue_id,
            fair_key=pg_jobs.fair_key(input.namespace, input.user_id, enqueuer),
            conn=conn,
        )
    return queue_id.hex


async def _insert_rows(
    ch: Any, rows: list[dict[str, Any]], *, skip_refused: bool = True, create: bool = False
) -> list[dict[str, Any]]:
    """State transitions carry raw payloads, so they need intake admission too."""
    from server.memory.store.refusals import content_policy_row, publication

    written = []
    for row in rows:
        content = [*transcript_content(json.loads(row.get("payload") or "{}"))]
        if row.get("last_error"):
            content.append(row["last_error"])
        try:
            async with publication(ch, [content_policy_row(row, content)]):
                if not create and not await _source_present(ch, row):
                    continue
                await ch.insert(TABLE, [row], settings=_SYNC)
            written.append(row)
        except ValidationError as error:
            if not skip_refused or error.extra.get("reason") != "forgotten":
                raise
            await _drop_refused(ch, row)
    return written


class _QueueRevision(dict[str, Any]):
    def __init__(self, values: dict[str, Any], source_version: int) -> None:
        super().__init__(values)
        self.source_version = source_version


async def _source_present(ch: Any, row: dict[str, Any]) -> bool:
    if not isinstance(row, _QueueRevision):
        raise ValueError("A queue transition requires its exact source revision")
    with sequential_reads():
        found = await ch.query_all(
            "SELECT 1 FROM loom.memory_extraction_queue FINAL "
            "WHERE org={org:String} AND namespace={namespace:String} AND agent={agent:String} "
            "AND user_id={user_id:String} AND session_id={session_id:String} "
            "AND queue_id={queue_id:String} AND version={source_version:UInt64} "
            "AND hex(SHA256(payload))={payload_sha:String} LIMIT 1",
            params={
                **{
                    key: row[key]
                    for key in (
                        "org",
                        "namespace",
                        "agent",
                        "user_id",
                        "session_id",
                        "queue_id",
                    )
                },
                "source_version": row.source_version,
                "payload_sha": sha256_text(str(row.get("payload") or "")).upper(),
            },
        )
    return bool(found)


async def _drop_refused(ch: Any, row: dict[str, Any]) -> None:
    """End an existing refused job without copying any of its erased payload."""
    if not isinstance(row, _QueueRevision):
        raise ValueError("A refused transition requires its exact source revision")
    await ch.execute(
        "ALTER TABLE loom.memory_extraction_queue UPDATE status='failed', "
        "last_error='dropped: refusal policy', lease_until=toDateTime64(0,3) "
        "WHERE org={org:String} AND namespace={namespace:String} AND agent={agent:String} "
        "AND user_id={user_id:String} AND session_id={session_id:String} "
        "AND queue_id={queue_id:String} AND version={source_version:UInt64} "
        "AND hex(SHA256(payload))={payload_sha:String} "
        "AND status IN ('pending','running')",
        params={
            **{
                key: row[key]
                for key in ("org", "namespace", "agent", "user_id", "session_id", "queue_id")
            },
            "source_version": row.source_version,
            "payload_sha": sha256_text(str(row.get("payload") or "")).upper(),
        },
    )


def _mirror(row: dict[str, Any], **changes: Any) -> dict[str, Any]:
    """A new version of `row` with `changes` applied and every column carried
    forward — omitting one zeros it for readers under FINAL."""
    out = {c: row.get(c) for c in COLUMNS}
    out.update(changes)
    out["updated_at"] = _now()
    out["version"] = next_version()
    # Defaults for columns a partial projection may have left None.
    if out.get("lease_until") is None:
        out["lease_until"] = UNIX_EPOCH
    for c in ("attempts", "written", "message_count", "content_chars"):
        if out.get(c) is None:
            out[c] = 0
    for c in ("last_error", "payload", "enqueued_by"):
        if out.get(c) is None:
            out[c] = ""
    return _QueueRevision(out, int(row["version"]))


def backoff_s(attempts: int) -> int:
    """The wait before the claim after the `attempts`-th failed attempt."""
    return _BACKOFF_S[min(max(attempts, 1), len(_BACKOFF_S)) - 1]


async def claim_batch(
    *,
    limit: int,
    lease_seconds: int,
    ch: Any | None = None,
    org_filter: str | None = None,
    namespace_filter: str | None = None,
    exclude_orgs: Collection[str],
) -> list[dict[str, Any]]:
    """The oldest claimable rows (pending, lease-expired running, or held past
    their hold, each past its `lease_until`), rewritten `running` with a fresh
    lease. Returns the claimed rows (post-rewrite projection). `exclude_orgs`
    (orgs whose model calls are switched off, and those `org_registry.work_refused`
    lists) leaves their rows unclaimed, and so
    does a request held now its enqueuer's other requests in that namespace and
    for that user: the batch is other work, never rows that would only be held
    again.

    FINAL collapses the RMT so a row already marked done by another replica is
    not seen as pending. The claim write itself is not atomic across replicas;
    the lease + hash-dedup downstream make a double claim wasteful, not wrong.

    Under the Postgres authority the claim is the jobs table's (`_claim_jobs`): each row
    carries its job (`JOB_KEY`), whose token the run's writes name. It takes no org or
    namespace filter, which only a test sharing ClickHouse with others passes.
    """
    from server.core.ch import get_client

    if pg.enabled():
        if org_filter is not None or namespace_filter is not None:
            raise ValueError("a claim under the Postgres authority takes no org filter")
        return await _claim_jobs(limit, lease_seconds, sorted(exclude_orgs))
    ch = ch or get_client()
    scope = ""
    params: dict[str, Any] = {
        "waiting": list(WAITING),
        "running": STATUS_RUNNING,
        "lim": int(limit),
    }
    if org_filter is not None:
        scope += " AND org = {org_f:String}"
        params["org_f"] = org_filter
    if namespace_filter is not None:
        scope += " AND namespace = {ns_f:String}"
        params["ns_f"] = namespace_filter
    scope += org_registry.ch_refused_sql("org", sorted(exclude_orgs), params, "xo")
    cols = ", ".join(COLUMNS)
    rows = await ch.query_all(
        f"""
        SELECT {cols}
        FROM {TABLE} FINAL
        WHERE status IN {{waiting:Array(String)}} AND lease_until < now64(3)
          -- an enqueuer, namespace and user with a request held now: none claimed
          AND (org, namespace, user_id, {_ENQUEUER}) NOT IN (
              SELECT org, namespace, user_id, {_ENQUEUER}
              FROM {TABLE} FINAL
              WHERE status = {{running:String}}
                AND startsWith(last_error, 'held: ') AND lease_until >= now64(3)
          )
          {scope}
        ORDER BY enqueued_at ASC
        LIMIT {{lim:UInt32}}
        """,
        params=params,
    )
    if not rows:
        return []
    lease = _now() + timedelta(seconds=max(1, int(lease_seconds)))
    claimed = [
        _mirror(dict(r), status=STATUS_RUNNING, lease_until=lease, last_error="") for r in rows
    ]
    return await _insert_rows(ch, claimed)


# The org the last claim of this process served: the next claim starts past it, so the
# orgs holding due jobs are served in turn.
_served_last: str | None = None


async def _claim_jobs(limit: int, lease_seconds: int, refused: list[str]) -> list[dict[str, Any]]:
    """Up to `limit` due jobs, one org a statement from the org served last, until every
    org holding one was asked; each leased for `lease_seconds`, as the rows the worker
    reads."""
    global _served_last
    lease_s = max(1, int(lease_seconds))
    rows: list[dict[str, Any]] = []
    asked: set[str] = set()
    while len(rows) < limit:
        org, got = await jobs.claim(
            pg_jobs.KIND,
            limit=limit - len(rows),
            lease_s=lease_s,
            after=_served_last,
            refused=refused,
        )
        if org is None:
            break
        if got:
            enqueued = await pg_jobs.enqueue_times(org, [job.id for job in got])
            rows += [_row_of(job, enqueued[job.id]) for job in got]
        if org in asked:  # past the last org and back: every org was asked
            break
        asked.add(org)
        _served_last = org
    return rows


def _row_of(job: jobs.Job, enqueued_at: datetime) -> dict[str, Any]:
    """A claimed job as the worker reads a queue row: its request with its stamps as
    `payload`, its summary's counts, and the job itself."""
    summary = job.summary
    return {
        "org": job.org,
        "namespace": job.namespace,
        "agent": job.agent,
        "user_id": job.user_id,
        "session_id": job.session_id,
        "queue_id": job.id.hex,
        "payload": _stored_payload(job.payload, job.user_id),
        "message_count": int(summary.get("message_count") or 0),
        "content_chars": int(summary.get("content_chars") or 0),
        "status": STATUS_RUNNING,
        "attempts": int(summary.get("spent") or 0),
        "last_error": "",
        "written": int(summary.get("written") or 0),
        "enqueued_at": enqueued_at,
        "enqueued_by": str(summary.get("enqueued_by") or ""),
        JOB_KEY: job,
    }


async def _end_job(row: dict[str, Any], end: Callable[[Any, jobs.Job], Awaitable[None]]) -> None:
    """A claimed job's end in one transaction, its renewals stopped first. JobLost when its
    run no longer holds it (an erasure, a cancel or another claim took it), which is then
    left as it is."""
    held: jobs.Held | None = row.get(HELD_KEY)
    if held is not None:
        held.stop()
    job = held.job if held is not None else row[JOB_KEY]
    async with pg.transaction() as conn:
        await end(conn, job)


def _cleared(job: jobs.Job) -> dict[str, Any]:
    """The job's payload with its request cleared: `users[user_id]` stays, empty, so the
    user's erasure still finds the job."""
    return {**job.payload, "users": {job.user_id: {}}}


async def drop_refused(row: dict[str, Any]) -> bool:
    """Under the Postgres authority, before a claimed job runs: True when its content is
    now refused, and then the job is failed `dropped: refusal policy`, in the transaction
    that holds the scope's refusal locks. Its request stays, as a queue row's payload does:
    a retry of it is dropped again at its turn."""
    from server.memory.store.refusals import check_postgres, content_policy_row, lock_postgres

    job: jobs.Job = row[JOB_KEY]
    policy = [content_policy_row(row, [*transcript_content(json.loads(row["payload"]))])]
    async with pg.transaction() as conn:
        await lock_postgres(conn, policy)
        try:
            await check_postgres(conn, policy)
        except ValidationError as error:
            if error.extra.get("reason") != "forgotten":
                raise
            await jobs.fail(job, f"{DROPPED_LABEL}refusal policy", conn=conn)
            return True
    return False


async def mark_done(row: dict[str, Any], *, written: int, ch: Any | None = None) -> None:
    from server.core.ch import get_client

    if pg.enabled():

        async def done(conn: Any, job: jobs.Job) -> None:
            summary = {**job.summary, "written": int(written)}
            await jobs.save(job, _cleared(job), summary=summary, conn=conn)
            await jobs.complete(job, conn=conn)

        await _end_job(row, done)
        return
    ch = ch or get_client()
    await _insert_rows(
        ch, [_mirror(row, status=STATUS_DONE, written=int(written), lease_until=UNIX_EPOCH)]
    )


async def mark_error(
    row: dict[str, Any],
    *,
    error: str,
    max_attempts: int,
    ch: Any | None = None,
) -> str:
    """Record a failed attempt. Back to `pending` while attempts remain, claimed
    again after `backoff_s(attempts)`; `failed` once `max_attempts` is reached.
    Returns the new status."""
    from server.core.ch import get_client

    attempts = int(row.get("attempts") or 0) + 1
    failed = attempts >= max(1, int(max_attempts))
    if pg.enabled():
        # The request is kept: a failed one is retried by `memory.extraction_retry_mine`.
        async def errored(conn: Any, job: jobs.Job) -> None:
            await pg_jobs.count_attempt(conn, job, attempts)
            wait = None if failed else backoff_s(attempts)
            await jobs.fail(job, pg_jobs.error_text(error), retry_after_s=wait, conn=conn)

        await _end_job(row, errored)
        return STATUS_FAILED if failed else STATUS_PENDING
    ch = ch or get_client()
    await _insert_rows(
        ch,
        [
            _mirror(
                row,
                status=STATUS_FAILED if failed else STATUS_PENDING,
                attempts=attempts,
                last_error=str(error)[:2000],
                lease_until=UNIX_EPOCH
                if failed
                else _now() + timedelta(seconds=backoff_s(attempts)),
            )
        ],
    )
    return STATUS_FAILED if failed else STATUS_PENDING


async def mark_unreachable(row: dict[str, Any], *, error: str, ch: Any | None = None) -> None:
    """The model provider or gateway could not be reached: back to `pending` with
    no attempt spent, claimed again after the wait the next attempt would have."""
    from server.core.ch import get_client

    wait = backoff_s(int(row.get("attempts") or 0) + 1)
    if pg.enabled():

        async def unreached(conn: Any, job: jobs.Job) -> None:
            error_text = pg_jobs.error_text(f"{UNREACHABLE_LABEL}{error}")
            await jobs.fail(job, error_text, retry_after_s=wait, conn=conn)

        await _end_job(row, unreached)
        return
    ch = ch or get_client()
    await _insert_rows(
        ch,
        [
            _mirror(
                row,
                status=STATUS_PENDING,
                last_error=f"{UNREACHABLE_LABEL}{error}"[:2000],
                lease_until=_now() + timedelta(seconds=wait),
            )
        ],
    )


async def mark_held(
    row: dict[str, Any], *, reason: str, seconds: float, ch: Any | None = None
) -> None:
    """The replay's model call was held (its org switched off or at its memories limit,
    its identity refused, asked to wait or unread): `held` with the reason, no attempt
    spent, claimable once the hold ends; meanwhile no other request of its enqueuer,
    namespace and user is claimed (`claim_batch`). Under the Postgres authority the job is
    ready again at the hold's end, and its identity's other ready jobs are deferred to
    then in the same transaction; one enqueued during the hold is claimed once and held
    with it."""
    from server.core.ch import get_client

    if pg.enabled():
        wait = max(0.0, float(seconds))

        async def hold(conn: Any, job: jobs.Job) -> None:
            enqueuer = str(job.summary.get("enqueued_by") or "")
            key = pg_jobs.fair_key(job.namespace, job.user_id, enqueuer)
            # First: it locks the identity's jobs, the held one among them, in id order.
            await pg_jobs.defer_identity(conn, job.org, key, wait, job.id)
            error_text = pg_jobs.error_text(f"{HELD_LABEL}{reason}")
            await jobs.fail(job, error_text, retry_after_s=wait, conn=conn)

        await _end_job(row, hold)
        return
    ch = ch or get_client()
    await _insert_rows(
        ch,
        [
            _mirror(
                row,
                status=STATUS_RUNNING,
                last_error=f"{HELD_LABEL}{reason}"[:2000],
                lease_until=_now() + timedelta(seconds=max(0.0, float(seconds))),
                # a row queued before the column existed carries it in its payload
                enqueued_by=str(row.get("enqueued_by") or "") or enqueued_actor(row),
            )
        ],
    )


async def drop_waiting(
    orgs: frozenset[str],
    *,
    older_than_days: int,
    ch: Any | None = None,
    org_filter: str | None = None,
    namespace_filter: str | None = None,
) -> int:
    """Drop the requests of `orgs` (switched off) that have waited longer than
    `older_than_days`, counted from when the request was queued or the org was
    switched off, whichever is later. Each gets a memory_drops record (reason
    `model_calls_off`), written before the request is marked `failed`: a
    record that cannot be written leaves the request pending. Returns how many."""
    from server.core.ch import get_client
    from server.memory.app.drops import write_drops

    if not orgs:
        return 0
    ch = ch or get_client()
    why = f"{DROPPED_LABEL}model calls switched off, waited over {older_than_days} days"
    if pg.enabled():
        long_off = await _switched_off_since(ch, orgs, older_than_days)
        if not long_off:
            return 0
        return await _drop_jobs(
            ch,
            days=older_than_days,
            orgs=long_off,
            limit=settings.model_calls_off_drop_per_pass,
            dropped=lambda row: (why, "model_calls_off"),
            org_filter=org_filter,
            namespace_filter=namespace_filter,
        )
    scope = ""
    params: dict[str, Any] = {
        "waiting": list(WAITING),
        "orgs": sorted(orgs),
        "days": int(older_than_days),
        "lim": settings.model_calls_off_drop_per_pass,
    }
    if org_filter is not None:
        scope += " AND org = {org_f:String}"
        params["org_f"] = org_filter
    if namespace_filter is not None:
        scope += " AND namespace = {ns_f:String}"
        params["ns_f"] = namespace_filter
    cols = ", ".join(COLUMNS)
    rows = await ch.query_all(
        f"""
        SELECT {cols}
        FROM {TABLE} FINAL
        WHERE status IN {{waiting:Array(String)}}
          AND has({{orgs:Array(String)}}, org)
          AND enqueued_at < now64(3) - toIntervalDay({{days:UInt32}})
          AND org IN (
              SELECT org FROM loom.org_model_calls FINAL
              WHERE enabled = 0 AND updated_at < now64(3) - toIntervalDay({{days:UInt32}})
          )
          {scope}
        ORDER BY enqueued_at ASC
        LIMIT {{lim:UInt32}}
        """,
        params=params,
    )
    if not rows:
        return 0
    await write_drops(
        [(str(r["org"]), str(r["namespace"]), str(r.get("queue_id") or "")) for r in rows],
        "extraction_queue",
        "model_calls_off",
        ch=ch,
    )
    await _insert_rows(
        ch,
        [
            _mirror(dict(r), status=STATUS_FAILED, last_error=why, lease_until=UNIX_EPOCH)
            for r in rows
        ],
    )
    return len(rows)


async def drop_expiring(
    *,
    ch: Any | None = None,
    org_filter: str | None = None,
    namespace_filter: str | None = None,
) -> int:
    """Drop the requests still waiting (pending, running or held) on their last day
    before the table's TTL would remove them, each with a memory_drops record
    (reason `held_past_ttl` for one held, `waited_past_ttl` for any other) written
    before it is marked `failed`. Returns how many."""
    from server.core.ch import get_client
    from server.memory.app.drops import write_drops

    ch = ch or get_client()
    why = (
        f"{DROPPED_LABEL}still waiting after {_LAST_DAY} days, a day before the {TTL_DAYS}-day TTL"
    )
    if pg.enabled():

        def expiring(row: Any) -> tuple[str, str]:
            prior = str(row["last_error"])
            held = prior.startswith(HELD_LABEL)
            return f"{why} ({_prior_error(prior)})", "held_past_ttl" if held else "waited_past_ttl"

        return await _drop_jobs(
            ch,
            days=_LAST_DAY,
            orgs=None,
            limit=_DROP_PER_PASS,
            dropped=expiring,
            org_filter=org_filter,
            namespace_filter=namespace_filter,
        )
    scope = ""
    params: dict[str, Any] = {"waiting": list(WAITING), "days": _LAST_DAY, "lim": _DROP_PER_PASS}
    if org_filter is not None:
        scope += " AND org = {org_f:String}"
        params["org_f"] = org_filter
    if namespace_filter is not None:
        scope += " AND namespace = {ns_f:String}"
        params["ns_f"] = namespace_filter
    cols = ", ".join(COLUMNS)
    rows = await ch.query_all(
        f"""
        SELECT {cols}
        FROM {TABLE} FINAL
        WHERE status IN {{waiting:Array(String)}}
          AND enqueued_at < now64(3) - toIntervalDay({{days:UInt32}})
          {scope}
        ORDER BY enqueued_at ASC
        LIMIT {{lim:UInt32}}
        """,
        params=params,
    )
    if not rows:
        return 0
    for reason, held in (("held_past_ttl", True), ("waited_past_ttl", False)):
        items = [
            (str(r["org"]), str(r["namespace"]), str(r.get("queue_id") or ""))
            for r in rows
            if (status_of(r) == STATUS_HELD) is held
        ]
        if items:
            await write_drops(items, "extraction_queue", reason, ch=ch)
    await _insert_rows(
        ch,
        [
            _mirror(
                dict(r),
                status=STATUS_FAILED,
                last_error=f"{why} ({_prior_error(str(r.get('last_error') or ''))})"[:2000],
                lease_until=UNIX_EPOCH,
            )
            for r in rows
        ],
    )
    return len(rows)


async def _switched_off_since(ch: Any, orgs: frozenset[str], days: int) -> list[str]:
    """The orgs among `orgs` switched off more than `days` days ago."""
    rows = await ch.query_all(
        "SELECT org FROM loom.org_model_calls FINAL WHERE enabled = 0 "
        "AND updated_at < now64(3) - toIntervalDay({days:UInt32}) "
        "AND has({orgs:Array(String)}, org)",
        params={"orgs": sorted(orgs), "days": int(days)},
    )
    return sorted(str(r["org"]) for r in rows)


async def _drop_jobs(
    ch: Any,
    *,
    days: int,
    orgs: list[str] | None,
    limit: int,
    dropped: Callable[[Any], tuple[str, str]],
    org_filter: str | None,
    namespace_filter: str | None,
) -> int:
    """Under the Postgres authority, up to `limit` waiting requests enqueued over `days`
    days ago (of `orgs`, or any org) failed, each with the error and the memory_drops
    reason `dropped` gives it, its request kept for its owner's retry; returns how many.
    The records are written before the commit, so a record that cannot be written leaves
    its request waiting; the rest go on the next passes."""
    from server.memory.app.drops import write_drops

    async with pg.transaction() as conn:
        # The records are written while the transaction holds the rows.
        idle_ms = pg.idle_across_ch_ms(writes=2)
        await conn.execute(f"SET LOCAL idle_in_transaction_session_timeout = {idle_ms}")
        rows = await pg_jobs.droppable(
            conn,
            days=days,
            orgs=orgs,
            org_filter=org_filter,
            namespace_filter=namespace_filter,
            limit=limit,
        )
        if not rows:
            return 0
        outcomes = [dropped(r) for r in rows]
        await pg_jobs.drop(conn, rows, [error for error, _ in outcomes])
        for reason in sorted({reason for _, reason in outcomes}):
            items = [
                (str(r["org"]), str(r["namespace"]), r["id"].hex)
                for r, (_, why) in zip(rows, outcomes, strict=True)
                if why == reason
            ]
            await write_drops(items, "extraction_queue", reason, ch=ch)
    return len(rows)


async def sweep_jobs() -> int:
    """Under the Postgres authority, as the table's TTL removes its rows: the jobs enqueued
    over `TTL_DAYS` days ago deleted, whatever their state, the drops of their last day
    recorded before. Returns how many."""
    return await jobs.sweep_enqueued(pg_jobs.KIND, TTL_DAYS * 86400, limit=_SWEEP_PER_PASS)


def _prior_error(last_error: str) -> str:
    """A dropped row's earlier `last_error` as its `dropped: ...` reason quotes it."""
    if not last_error:
        return _NEVER_RUN
    return caller_last_error(last_error) or _EARLIER_ERROR


def caller_last_error(last_error: str) -> str:
    """A batch's `last_error` as `memory.extraction_status(_mine)` shows it: the
    `held: `, `unreachable: ` or `dropped: ` label and `caller_text`'s shape. A build
    before that rule stored the error's text, which can carry a statement or a server
    address; it is cut here on every read."""
    if last_error.startswith(DROPPED_LABEL):
        why, sep, prior = last_error.partition(" (")
        if not sep:
            return why
        prior = prior.removesuffix(")")
        if prior == _NEVER_RUN:
            return f"{why} ({_NEVER_RUN})"
        return f"{why} ({caller_last_error(prior) or _EARLIER_ERROR})"
    for label in (HELD_LABEL, UNREACHABLE_LABEL):
        if last_error.startswith(label):
            error = stored_caller_text(last_error.removeprefix(label))
            if error:
                return f"{label}{error}"
            return label.removesuffix(": ")
    return stored_caller_text(last_error)


async def pending_count(
    *,
    org: str,
    namespace: str,
    agent: str | None = None,
    user_id: str | None = None,
    ch: Any | None = None,
) -> int:
    """Batches not yet extracted (pending, running or held) in the scope a reader
    is searching. `agent="*"` / None and `user_id` None widen the scope the
    way memory.search does."""
    from server.core.ch import get_client

    if pg.enabled():
        return await pg_jobs.pending_count(
            org, namespace, agent=named_agent(agent), user_id=named_user(user_id)
        )
    ch = ch or get_client()
    scope = ""
    params: dict[str, Any] = {"org": org, "ns": namespace, "waiting": list(WAITING)}
    if agent and agent != "*":
        scope += " AND agent = {agent:String}"
        params["agent"] = agent
    if user_id and user_id != "-":
        scope += " AND user_id = {uid:String}"
        params["uid"] = user_id
    row = await ch.query_one(
        f"""
        SELECT count() AS n
        FROM {TABLE} FINAL
        WHERE org = {{org:String}} AND namespace = {{ns:String}}
          AND status IN {{waiting:Array(String)}}
          {scope}
        """,
        params=params,
    )
    return int((row or {}).get("n") or 0)


def named_agent(agent: str | None) -> str | None:
    """The agent a read names, None for every agent (None or `*`)."""
    return agent if agent and agent != "*" else None


def named_user(user_id: str | None) -> str | None:
    """The user a read names, None for every user (None or `-`)."""
    return user_id if user_id and user_id != "-" else None


def _scope_of(scope: ReadFilters) -> dict[str, str | None]:
    """The read scope's bounds (`read_scope.scope_where`): a narrowed read the user's
    rows, `own_session` the session's too."""
    return {
        "scope_user": scope.user_id if scope.narrowed else None,
        "scope_session": scope.session_id if scope.scope == "own_session" else None,
    }


# A status filter as a job's state, and whether its error is a hold's.
_JOB_STATES: dict[str, tuple[str, bool | None]] = {
    STATUS_PENDING: ("ready", False),
    STATUS_HELD: ("ready", True),
    STATUS_RUNNING: ("running", None),
    STATUS_DONE: ("done", None),
    STATUS_FAILED: ("failed", None),
}


def _job_status(row: Any) -> dict[str, Any]:
    """A job as a status read shows it, as `_shown` shows a queue row: a claimed or done
    job shows no error, since a claim cleared the queue row's."""
    state, error = str(row["state"]), str(row["last_error"])
    if state == "ready":
        status = STATUS_HELD if error.startswith(HELD_LABEL) else STATUS_PENDING
    else:
        status = state
    summary = row["summary"]
    return {
        "queue_id": row["id"].hex,
        "agent": row["agent"],
        "user_id": row["user_id"],
        "session_id": row["session_id"],
        "status": status,
        "attempts": int(summary.get("spent") or 0),
        "message_count": int(summary.get("message_count") or 0),
        "content_chars": int(summary.get("content_chars") or 0),
        "written": int(summary.get("written") or 0),
        "last_error": "" if state in ("running", "done") else caller_last_error(error),
        "enqueued_at": to_naive_utc(row["created_at"]),
        "updated_at": to_naive_utc(row["updated_at"]),
    }


# What a status read reports of a batch: its state, never its payload.
_STATUS_COLUMNS = (
    "queue_id, agent, user_id, session_id, status, attempts, message_count, content_chars, "
    "written, last_error, enqueued_at, updated_at"
)


async def list_status(
    *,
    org: str,
    namespace: str,
    scope: ReadFilters,
    agent: str | None = None,
    user_id: str | None = None,
    session_id: str | None = None,
    queue_id: str | None = None,
    status: str | None = None,
    limit: int = 50,
    ch: Any | None = None,
) -> list[dict[str, Any]]:
    """Queue rows for `memory.extraction_status`, newest first, payload
    excluded (it is the caller's own transcript; the op reports state)."""
    from server.core.ch import get_client

    if pg.enabled():
        job_id = None
        if queue_id:
            if (job_id := pg_jobs.job_id(queue_id)) is None:
                return []
        state, held = _JOB_STATES.get(status or "", (None, None))
        jobs_found = await pg_jobs.status_page(
            org,
            namespace,
            agent=named_agent(agent),
            user_id=named_user(user_id),
            session_id=session_id if session_id and session_id != "-" else None,
            queue_id=job_id,
            state=state,
            held=held,
            **_scope_of(scope),
            limit=limit,
        )
        return [_job_status(r) for r in jobs_found]
    ch = ch or get_client()
    where = ""
    params: dict[str, Any] = {"org": org, "ns": namespace, "lim": int(limit)}
    if agent and agent != "*":
        where += " AND agent = {agent:String}"
        params["agent"] = agent
    if user_id and user_id != "-":
        where += " AND user_id = {uid:String}"
        params["uid"] = user_id
    if session_id and session_id != "-":
        where += " AND session_id = {sid:String}"
        params["sid"] = session_id
    if queue_id:
        where += " AND queue_id = {qid:String}"
        params["qid"] = queue_id
    if status:
        where += " AND status = {st:String}"
        params["st"] = STATUS_RUNNING if status == STATUS_HELD else status
        if status in (STATUS_HELD, STATUS_RUNNING):
            where += " AND startsWith(last_error, 'held: ') = {held:Bool}"
            params["held"] = status == STATUS_HELD
    where += scope_and(scope, params)
    rows = await ch.query_all(
        f"""
        SELECT {_STATUS_COLUMNS}
        FROM {TABLE} FINAL
        WHERE org = {{org:String}} AND namespace = {{ns:String}}
          {where}
        ORDER BY enqueued_at DESC
        LIMIT {{lim:UInt32}}
        """,
        params=params,
    )
    return [_shown(r) for r in rows]


def _shown(row: dict[str, Any]) -> dict[str, Any]:
    """A status row as a reader gets it: its exposed status and its cut `last_error`."""
    return {
        **row,
        "status": status_of(row),
        "last_error": caller_last_error(str(row.get("last_error") or "")),
    }


def status_of(row: dict[str, Any]) -> str:
    """Expose held work while storing a running lease that older workers understand."""
    if row["status"] == STATUS_RUNNING and str(row.get("last_error") or "").startswith(HELD_LABEL):
        return STATUS_HELD
    return str(row["status"])


async def _own_rows(
    ch: Any,
    columns: str,
    *,
    org: str,
    namespace: str,
    queue_ids: list[str],
    enqueued_by: str,
    scope: ReadFilters,
) -> list[dict[str, Any]]:
    """Read the requested batches in the caller's principal and read scope."""
    from server.core.ch import own_write_reads

    params: dict[str, Any] = {
        "org": org,
        "ns": namespace,
        "qids": list(queue_ids),
        "by": enqueued_by,
        "lim": len(queue_ids),
    }
    in_scope = scope_and(scope, params)
    # PREWHERE runs before FINAL: only sort-key columns here, so every version of a batch
    # filters alike, and the payload the enqueuer may be read from is read for the asked
    # ids only.
    with own_write_reads():
        rows = await ch.query_all(
            f"""
            SELECT {columns}
            FROM {TABLE} FINAL
            PREWHERE org = {{org:String}} AND namespace = {{ns:String}}
              AND queue_id IN {{qids:Array(String)}}{in_scope}
            WHERE {_ENQUEUER} = {{by:String}}
            ORDER BY enqueued_at DESC
            LIMIT {{lim:UInt32}}
            """,
            params=params,
        )
    return [dict(r) for r in rows]


async def list_own_status(
    *,
    org: str,
    namespace: str,
    queue_ids: list[str],
    enqueued_by: str,
    scope: ReadFilters,
    ch: Any | None = None,
) -> list[dict[str, Any]]:
    """The batches among `queue_ids` that `enqueued_by` queued in (org, namespace),
    inside `scope`, newest first, payload excluded: `memory.extraction_status_mine`."""
    from server.core.ch import get_client

    if pg.enabled():
        found = await _own_jobs(org, namespace, queue_ids, enqueued_by, scope)
        return [_job_status(r) for r in found]
    rows = await _own_rows(
        ch or get_client(),
        _STATUS_COLUMNS,
        org=org,
        namespace=namespace,
        queue_ids=queue_ids,
        enqueued_by=enqueued_by,
        scope=scope,
    )
    return [_shown(r) for r in rows]


class Requeued(NamedTuple):
    """What `requeue_own_failed` did with each asked id the principal queued, in the
    order asked."""

    # Accepted for an asynchronous transition to `pending`.
    requeued: list[str]
    # Not `failed` (waiting or done): left alone.
    not_failed: list[str]
    # `failed`, but the org's model calls are switched off: left `failed`.
    model_calls_off: list[str]
    # `failed` and queued over `_LAST_DAY` days ago: `drop_expiring` would drop a retry.
    expired: list[str]


# Names the retry's mutation in system.mutations, so a repeated retry finds it.
_RETRY_TAG = "extraction_retry"


async def requeue_own_failed(
    *,
    org: str,
    namespace: str,
    queue_ids: list[str],
    enqueued_by: str,
    scope: ReadFilters,
    max_attempts: int,
    ch: Any | None = None,
) -> Requeued:
    """Submit an in-place retry with one attempt left; status changes asynchronously.
    A batch whose earlier retry is still unapplied is answered `requeued` again, with
    no second mutation. Under the Postgres authority the retry is one statement, and the
    batch is ready again when it returns."""
    from server.core.ch import get_client

    if pg.enabled():
        return await _requeue_own_jobs(
            org, namespace, queue_ids, enqueued_by, scope, max(0, int(max_attempts) - 1)
        )
    ch = ch or get_client()
    rows = await _own_rows(
        ch,
        "queue_id, agent, user_id, session_id, status, version, "
        # drop_expiring's cutoff, on the same clock.
        f"enqueued_at < now64(3) - toIntervalDay({_LAST_DAY}) AS past_last_day",
        org=org,
        namespace=namespace,
        queue_ids=queue_ids,
        enqueued_by=enqueued_by,
        scope=scope,
    )
    states = {str(r["queue_id"]): r for r in rows}
    failed = [qid for qid in queue_ids if states.get(qid, {}).get("status") == STATUS_FAILED]
    waiting_or_done = [qid for qid in queue_ids if qid in states and qid not in failed]
    expired = [qid for qid in failed if int(states[qid]["past_last_day"])]
    retryable = [qid for qid in failed if qid not in expired]
    # An earlier retry still to apply goes pending whatever the switch says now.
    submitted = (
        await _retries_unapplied(ch, [(q, int(states[q]["version"])) for q in retryable])
        if retryable
        else set()
    )
    fresh = [q for q in retryable if q not in submitted]
    off = fresh if fresh and await customer.switched_off(org) else []
    if fresh and not off:
        to_submit = [states[q] for q in fresh]
        await _submit_retry(ch, to_submit, org, namespace, enqueued_by, scope, max_attempts)
    return Requeued(
        requeued=[q for q in retryable if q not in off],
        not_failed=waiting_or_done,
        model_calls_off=off,
        expired=expired,
    )


async def _own_jobs(
    org: str, namespace: str, queue_ids: list[str], enqueued_by: str, scope: ReadFilters
) -> list[Any]:
    """The jobs among `queue_ids` that `enqueued_by` queued in (org, namespace), inside
    `scope`: an id that is not a queue id names none."""
    ids = [i for qid in queue_ids if (i := pg_jobs.job_id(qid)) is not None]
    if not ids:
        return []
    return await pg_jobs.own_status(
        org, namespace, ids, enqueued_by=enqueued_by, **_scope_of(scope), last_day=_LAST_DAY
    )


async def _requeue_own_jobs(
    org: str,
    namespace: str,
    queue_ids: list[str],
    enqueued_by: str,
    scope: ReadFilters,
    spent: int,
) -> Requeued:
    """`requeue_own_failed` under the Postgres authority: the failed jobs ready again with
    `spent` attempts counted, unless their org's model calls are switched off or they were
    queued over `_LAST_DAY` days ago."""
    states = {
        r["id"].hex: r for r in await _own_jobs(org, namespace, queue_ids, enqueued_by, scope)
    }
    failed = [qid for qid in queue_ids if qid in states and states[qid]["state"] == "failed"]
    expired = [qid for qid in failed if states[qid]["past_last_day"]]
    retryable = [qid for qid in failed if qid not in expired]
    off = retryable if retryable and await customer.switched_off(org) else []
    requeued: set[str] = set()
    if retryable and not off:
        ids = [uuid.UUID(qid) for qid in retryable]
        made = await pg_jobs.retry_own(org, namespace, ids, enqueued_by=enqueued_by, spent=spent)
        requeued = {i.hex for i in made}
    # One the retry did not take had left `failed` since the read (another retry took it).
    moved = set(retryable) - set(off) - requeued
    return Requeued(
        requeued=[qid for qid in retryable if qid in requeued],
        not_failed=[q for q in queue_ids if q in states and (q not in failed or q in moved)],
        model_calls_off=off,
        expired=expired,
    )


async def _submit_retry(
    ch: Any,
    rows: list[dict[str, Any]],
    org: str,
    namespace: str,
    enqueued_by: str,
    scope: ReadFilters,
    max_attempts: int,
) -> None:
    """The in-place update of `rows`' exact failed versions, not waited for."""
    batches = [
        (r["agent"], r["user_id"], r["session_id"], r["queue_id"], int(r["version"])) for r in rows
    ]
    params: dict[str, Any] = {
        "org": org,
        "ns": namespace,
        "batches": batches,
        "by": enqueued_by,
        "attempts": max(0, int(max_attempts) - 1),
        "tag": _RETRY_TAG,
        # Bound, not now64(): a replicated table refuses a non-deterministic mutation.
        "updated_ms": (_now() - UNIX_EPOCH) // timedelta(milliseconds=1),
    }
    in_scope = scope_and(scope, params)
    # Updating stored rows cannot restore a payload deleted while the request was in flight.
    await ch.execute(
        f"""
        ALTER TABLE loom.memory_extraction_queue
        UPDATE status = 'pending', attempts = {{attempts:UInt32}},
               lease_until = toDateTime64(0, 3, 'UTC'),
               updated_at = fromUnixTimestamp64Milli({{updated_ms:Int64}}, 'UTC')
        WHERE org = {{org:String}} AND namespace = {{ns:String}}
          AND ({{tag:String}} = {{tag:String}})
          AND (agent, user_id, session_id, queue_id, version)
              IN {{batches:Array(Tuple(String, String, String, String, UInt64))}}
          AND status = 'failed'
          AND {_ENQUEUER} = {{by:String}}
          {in_scope}
        SETTINGS mutations_sync = 0
        """,
        params=params,
    )


async def _retries_unapplied(ch: Any, versions: list[tuple[str, int]]) -> set[str]:
    """The ids among `versions` whose failed version an earlier retry's unfinished
    mutation targets: the command keeps each batch tuple, ending `'<id>', <version>)`."""
    db, name = split_table(TABLE)
    rows = await ch.query_all(
        """
        SELECT DISTINCT b.1 AS qid
        FROM system.mutations
        ARRAY JOIN {versions:Array(Tuple(String, UInt64))} AS b
        WHERE database = {db:String} AND table = {t:String} AND is_done = 0
          AND position(command, {pat:String}) > 0
          AND position(command, concat(char(39), b.1, char(39), ', ', toString(b.2), ')')) > 0
        """,
        params={"db": db, "t": name, "versions": versions, "pat": f"'{_RETRY_TAG}'"},
    )
    return {str(r["qid"]) for r in rows}


# The queue table's sort key, the boot copy's page order.
KEY = ("org", "namespace", "agent", "user_id", "session_id", "queue_id")


async def carried_states(ch: Any, after: Sequence[str] | None, limit: int) -> list[dict[str, Any]]:
    """Up to `limit` requests past the key `after` in the table's key order, each one's
    newest version, every column but the payload: the first read of a page of the copy
    the first boot under the Postgres authority makes (`extraction_boot`). No filter on
    the status, which FINAL settles only after the merge, so a page of done requests
    reads no transcript. The bound is spelled out a column at a time, which the primary
    index reads as a range."""
    columns = ", ".join(c for c in COLUMNS if c != "payload")
    where = ""
    params: dict[str, Any] = {"lim": int(limit)}
    if after is not None:
        where = f"WHERE {after_key_sql(KEY, ['String'] * len(KEY))}"
        params.update(after_key_params(after))
    rows = await ch.query_all(
        f"SELECT {columns} FROM {TABLE} FINAL {where} "
        f"ORDER BY {', '.join(KEY)} LIMIT {{lim:UInt32}}",
        params=params,
    )
    return [dict(r) for r in rows]


async def carried_payloads(ch: Any, keys: list[tuple[str, ...]]) -> dict[tuple[str, ...], Any]:
    """The newest version and payload of each request of `keys`: the second read of a copy
    page, which reads the payload of the granules holding them alone (PREWHERE on the
    sort key runs before FINAL, so every version of a request filters alike)."""
    if not keys:
        return {}
    rows = await ch.query_all(
        f"SELECT {', '.join(KEY)}, version, payload FROM {TABLE} FINAL "
        f"PREWHERE ({', '.join(KEY)}) "
        "IN {keys:Array(Tuple(String, String, String, String, String, String))}",
        params={"keys": keys},
    )
    return {tuple(str(r[c]) for c in KEY): r for r in rows}


async def clear_queue(ch: Any) -> None:
    """Submit the delete of every request, not waited for: under the Postgres authority no
    path reads the table once the first boot copied the open ones."""
    await ch.execute(
        "ALTER TABLE loom.memory_extraction_queue DELETE WHERE 1 SETTINGS mutations_sync = 0"
    )


def carried_job(row: dict[str, Any], payload: str) -> jobs.Carried | None:
    """A queue row's newest version as the copy carries it: pending due at its next due
    time, claimed due now, held at its hold's end with its error, failed as it is, at its
    enqueue time. Its request and stamps become the job's payload, its counts the summary.
    None for a request left out: done, or with a queue id its caller cannot hold or an
    enqueuer Postgres cannot store, which its owner's reads match (`jobs.copy` leaves out
    an identity Postgres cannot store)."""
    status, error = str(row["status"]), str(row.get("last_error") or "")
    if status not in (STATUS_PENDING, STATUS_RUNNING, STATUS_FAILED):
        return None
    stored = json.loads(payload)
    enqueuer = str(row.get("enqueued_by") or "") or str(stored.get(ENQUEUED_BY_KEY) or "")
    job_id = pg_jobs.job_id(str(row["queue_id"]))
    if job_id is None or pg.unstorable(enqueuer):
        return None
    lease = row.get("lease_until")
    lease = None if lease is None else as_aware_utc(lease)
    held = status == STATUS_RUNNING and error.startswith(HELD_LABEL)
    due_at, state, finished_at = None, "ready", None
    if status == STATUS_FAILED:
        state, finished_at = "failed", as_aware_utc(row["updated_at"])
    elif held or (status == STATUS_PENDING and lease is not None and lease > UNIX_EPOCH):
        due_at = lease
    if status == STATUS_RUNNING and not held:
        error = ""  # a claimed request's run is gone with the build that ran it
    job = jobs.NewJob(
        org=str(row["org"]),
        id=job_id,
        kind=pg_jobs.KIND,
        payload=_job_payload(stored, str(row["user_id"])),
        namespace=str(row["namespace"]),
        agent=str(row["agent"]),
        user_id=str(row["user_id"]),
        session_id=str(row["session_id"]),
        fair_key=pg_jobs.fair_key(str(row["namespace"]), str(row["user_id"]), enqueuer),
        summary=_summary(
            int(row.get("message_count") or 0),
            int(row.get("content_chars") or 0),
            int(row.get("written") or 0),
            int(row.get("attempts") or 0),
            enqueuer,
        ),
    )
    return jobs.Carried(
        job,
        state,
        due_at=due_at,
        created_at=as_aware_utc(row["enqueued_at"]),
        attempts=int(row.get("attempts") or 0),
        last_error=pg_jobs.error_text(error),
        finished_at=finished_at,
    )


__all__ = [
    "COLUMNS",
    "CAPTURE_ORIGIN_KEY",
    "ENQUEUED_BY_KEY",
    "READ_SCOPE_KEY",
    "RULE_AGENT_KEY",
    "Requeued",
    "SESSION_OWNER_KEY",
    "STATUS_DONE",
    "STATUS_FAILED",
    "STATUS_HELD",
    "STATUS_PENDING",
    "STATUS_RUNNING",
    "TABLE",
    "TTL_DAYS",
    "WAITING",
    "backoff_s",
    "claim_batch",
    "drop_expiring",
    "enqueue",
    "enqueued_actor",
    "list_own_status",
    "list_status",
    "mark_done",
    "mark_error",
    "mark_held",
    "mark_unreachable",
    "payload_for",
    "pending_count",
    "requeue_own_failed",
]


def rebuild_input(row: dict[str, Any]) -> Any:
    """The MemorySetFromMessagesInput stored at enqueue time, forced inline."""
    data = json.loads(row["payload"])
    data["defer"] = False
    data.pop(ENQUEUED_BY_KEY, None)  # server stamps, not request fields
    data.pop(READ_SCOPE_KEY, None)
    data.pop(RULE_AGENT_KEY, None)
    data.pop(CAPTURE_ORIGIN_KEY, None)
    data.pop(SESSION_OWNER_KEY, None)
    return MemorySetFromMessagesInput.model_validate(data)


def replay_actor(row: dict[str, Any]) -> str:
    """The principal the replay writes as: the enqueuer the
    payload names, else the worker's own `process:extraction-worker`. Never
    empty — the worker has no auth context of its own."""
    from server.memory.domain import provenance as _prov

    return enqueued_actor(row) or _prov.EXTRACTION_WORKER_ACTOR


def queued_rule_agent(row: dict[str, Any]) -> str:
    """The rule agent stored at enqueue time; '' (nothing is filed) for a row
    that stored none."""
    return str(json.loads(row["payload"]).get(RULE_AGENT_KEY) or "")


async def replay_row(row: dict[str, Any]) -> int:
    """Run one queued request through the inline handler under the enqueuer's
    principal and read scope; returns memories written. Rows it writes under a run
    that was closed with `demote` or `expire` before the replay began take that mode."""
    from server.identity.domain.read_scope import read_filters_bound
    from server.memory.app.extract.handler import handle_memory_set_from_messages
    from server.memory.domain import provenance as _prov
    from server.memory.domain.trust import subject_of
    from server.tasks.app import run as run_ledger

    # The worker has no auth bound; replay the stored scope and name the enqueuer
    # for every model call.
    payload = json.loads(row["payload"])
    scope = replayed_read_scope(payload.get(READ_SCOPE_KEY))
    origin = str(payload.get(CAPTURE_ORIGIN_KEY) or "")
    # The owner stored at enqueue, else the enqueuer: a payload N-1 queued names only its
    # token's own actor. With neither, the replay stamps `process:extraction-worker`.
    owner = str(payload.get(SESSION_OWNER_KEY) or "") or enqueued_actor(row)
    with (
        _prov.pipeline_actor(replay_actor(row), capture_origin=origin, session_owner=owner),
        read_filters_bound(None, scope),
        customer.for_org(
            str(row.get("org") or ""),
            namespace=str(row.get("namespace") or ""),
            subject=subject_of(enqueued_actor(row)),
            user_id=str(row.get("user_id") or ""),
        ),
    ):
        request = rebuild_input(row)
        run = (request.org, request.namespace, request.run_id)
        # Read before the handler runs: a close that lands while it runs has revised
        # the rows written before it, and a read after it would revise them again.
        retain = await run_ledger.closed_retain(*run)
        out = await handle_memory_set_from_messages(
            request, rule_agent=queued_rule_agent(row), replayed=True
        )
        if retain:
            # A result with no id inserted no row: it restates one stored before this
            # replay ran, which an earlier attempt of the same request may have written.
            late = [r.memory_id for r in out.written if r.memory_id]
            await run_ledger.retain_late_rows(*run, retain, late)
    return len(out.written)
