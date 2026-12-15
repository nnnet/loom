"""A namespace's worklist: what waits for a person's decision, by kind.

A kind of live memory rows is read by the ranking statement, the most served key first.
Three statements make that part of the answer: the ranking read, the listed rows' own
usage totals, and the sum of the served reads the namespace recorded in the window. A
failed statement fails the call: a list ordered without its counts would be a wrong
answer, and a zero for a sum that failed would say no read was recorded. The rows of the
changed-evidence kind are those the curator's citing rule names (`stale_citing`), read
before the ranking statement on every call that counts the kind; that read failing makes
its own kind unavailable and the other kinds answer. The runs the
listed keys were served to are read next, from the read receipts, where the deployment
records them; that read failing leaves the run numbers unread and the list whole. A kind
that is not a memory row is read by its lister, after the statements and one lister
after another; a lister that fails makes its own kind unavailable and the others answer.
A kind above the caller's role is not read at all. Nothing is written.

A count-only call, as a badge makes, answers for the kinds it names alone and lists none:
it reads the citing rule and the ranking statement only when it counts their kinds, each
lister it counts for its total, and no usage, served or run read.

The `review` kind's lister reads the stewardship derivation, and its answer carries the
stewards that derivation names: every item and entry is given its steward from them, so
a call makes one stewardship read. Where that read did not answer, no steward is known.

A call holds one ClickHouse statement at a time, whatever kinds the table has: as many
calls as the pool has slots run at once with none waiting for a slot, and a kind added
to the table takes none from the calls beside it.

A lister's read runs once at a time for one kind, namespace, limit, upstream key and read
scope, and for whether the call reads sequentially (`_shared`): the calls that ask for it
while it runs share the read after it, whoever makes them (`ANY_CALLER`), so forty of them
at once cost two reads of each kind and not forty. A note the read made (`degradations`)
is listed in each call it answers. Nothing is kept once they are answered.
"""

from __future__ import annotations

import asyncio
import functools
import logging
from collections.abc import Awaitable, Callable
from dataclasses import replace
from datetime import date, datetime, time, timedelta

from server.core.ch import own_write_reads, sequential_reads_active
from server.core.datetimes import naive_utc_now, to_naive_utc
from server.core.errors import LoomServerError
from server.core.naming import SENTINEL
from server.identity.app.request_scope import request_scope
from server.identity.app.skill_worklist import waiting_drafts
from server.identity.domain.read_scope import ReadFilters
from server.knowledge.app.worklist import (
    corrections_waiting,
    document_drafts_waiting,
    open_reports,
    stale_sections,
    suite_drafts_waiting,
    with_open_drafts,
)
from server.memory.api.models_stewardship import StewardshipItem
from server.memory.app import definition_disputes, stewardship
from server.memory.app.curator_citing import stale_citing
from server.memory.app.provenance import acting_actor
from server.memory.app.upstream_worklist import UpstreamRead, list_upstream_changed
from server.memory.app.user_corrections_worklist import contradicted_by_users
from server.memory.domain.definition_disputes import BOTH_STAND
from server.memory.domain.definitions import CURATOR_DRAFT_KIND
from server.memory.domain.stewardship import WAITING_STATES
from server.memory.domain.worklist import (
    DOCUMENT_DRAFT,
    EVIDENCE_CHANGED,
    KINDS,
    RUNS_EXAMINED,
    STALE_SECTION,
    UPSTREAM_CHANGED,
    Caller,
    Counted,
    Entry,
    Kind,
    Listed,
    NotListed,
    RunsEvidence,
    Steward,
    Stewards,
    Waiting,
    may_list,
    run_numbers,
    steward_fields,
)
from server.memory.store import learnings, receipt_reads, served, usage
from server.memory.store import worklist as store
from server.memory.store.curator import SCAN_CAP
from server.memory.store.lifecycle import served_rows
from server.memory.store.rows import version_time
from server.observability import degradations
from server.settings import settings
from server.tasks.app.questions import open_questions_for

log = logging.getLogger(__name__)

# What a lister answers for `(org, namespace, limit, caller)`: the kind's whole count,
# whether its read stopped at a scan cap, and at most `limit` entries in the kind's own
# order. A `limit` of 0 counts only.
_Read = tuple[int, bool, list[Entry]]
Lister = Callable[[str, str, int, Caller], Awaitable[_Read]]


def _waits_since(item: StewardshipItem) -> datetime:
    """Since when an item's review waits: the time its confirmed review ran out when it
    is overdue, the assignment when no review is recorded or the item is unavailable,
    else the last review. An item with no such time fails the kind: the time of the
    read would be served as a fact."""
    if item.state == "overdue":
        since = item.next_review_at
    elif item.state in ("missing", "never_reviewed") or item.last_review is None:
        since = item.assigned_at
    else:
        since = item.last_review.reviewed_at
    if since is None:
        raise LoomServerError(f"{item.target_key} is {item.state} with no time it waits since")
    return to_naive_utc(since)


class _Reviews(tuple[int, bool, list[Entry]]):
    """The `review` kind's answer with the stewards its derivation names: the one
    stewardship read of a call answers the kind and every steward field."""

    stewards: Stewards


async def _reviews(org: str, namespace: str, limit: int, caller: Caller) -> _Reviews:
    """The namespace's items under stewardship whose review waits for a person, in the
    order `stewardship.list` keeps. Every item is derived, so the count is exact; a read
    the list would fail (a head that moved, a namespace past the read's cap) fails here
    and leaves the kind unavailable. An item with a state is under stewardship, and the
    answer names its steward as the list does; an ended stewardship has no state and
    names none."""
    now = naive_utc_now()
    derived = await stewardship.listed_attention(org, namespace, now)
    waits = sorted(
        (i for i in derived.items if i.state in WAITING_STATES), key=stewardship.listing_key
    )
    entries = [
        Entry(
            kind="review",
            target_kind=i.target_kind,
            target_key=i.target_key,
            agent=i.agent,
            # The target is the address `stewardship.review` takes.
            ref="",
            revision=None,
            state=str(i.state),
            label=i.target_key,
            waiting_since=_waits_since(i),
        )
        for i in waits[:limit]
    ]
    answer = _Reviews((len(waits), False, entries))
    answer.stewards = Stewards(
        by_target={
            (i.target_kind, i.target_key, i.agent): Steward(
                i.steward, i.responsible, i.problem or ""
            )
            for i in derived.items
            if i.state
        },
        fallback=derived.fallback,
        fallback_problem=derived.fallback_problem or "",
    )
    return answer


# The longest label of a disputed name's entry, in characters.
_DISPUTE_LABEL_CHARS = 120


async def _definition_disputes(
    org: str, namespace: str, limit: int, caller: Caller
) -> tuple[int, bool, list[Entry]]:
    """The names whose current definitions disagree with nothing recorded that lets them
    both stand, in the order `memory.definitions.disputes` keeps. The read is the op's
    own, whole whatever the limit, and a read that left definitions or names uncompared
    makes the count a floor. An entry names the dispute's names and its state, and waits since
    its newest definition was written; it holds nothing of a definition."""
    # The caller's own revision is compared, as the op compares it.
    with own_write_reads():
        read = await definition_disputes.disputes(org, namespace, None)
    waits = [d for d in read.disputes if d.state not in BOTH_STAND]
    entries = []
    for d in waits[:limit]:
        label = ", ".join(d.names)
        if len(label) > _DISPUTE_LABEL_CHARS:
            label = label[: _DISPUTE_LABEL_CHARS - 1] + "…"
        entries.append(
            Entry(
                kind="definition_dispute",
                target_kind="definition",
                # Any name of a dispute is what the dispute read takes as `term`.
                target_key=d.names[0],
                agent="-",
                # No definition of the dispute is preferred, so no memory id is named.
                ref="",
                revision=None,
                state=d.state,
                label=label,
                waiting_since=version_time(max(c.version for c in d.claims)),
            )
        )
    return len(waits), read.capped or bool(read.unread_names), entries


# The most open drafted answers one read counts: past it the kind's total is a floor.
# not a setting: a bound on one count
DRAFT_COUNT_CAP = 1000


async def _curator_drafts(
    org: str, namespace: str, limit: int, caller: Caller
) -> tuple[int, bool, list[Entry]]:
    """The curator's drafted answers that wait for review, the oldest proposed first:
    the count up to `DRAFT_COUNT_CAP`, and at most `limit` of them. The kind's listing
    role already asked the caller for admin, the role that reads and decides a draft. An
    entry names the candidate, and the key and agent an accepted draft is written under;
    it holds no text of the draft, its question or its evidence."""
    counted = await learnings.open_curator_drafts(org, namespace, limit=DRAFT_COUNT_CAP + 1)
    total, capped = min(counted, DRAFT_COUNT_CAP), counted > DRAFT_COUNT_CAP
    if limit == 0:
        return total, capped, []
    rows = await learnings.open_curator_draft_rows(org, namespace, limit=limit)
    entries = [
        Entry(
            kind=CURATOR_DRAFT_KIND,
            target_kind="memory",
            target_key=str(r["memory_key"]),
            agent=str(r["agent"]) or SENTINEL,
            # The id the settling op takes.
            ref=str(r["candidate_id"]),
            revision=None,
            state="pending",
            label=str(r["memory_key"]),
            waiting_since=r["proposed_at"],
        )
        for r in rows
    ]
    return total, capped, entries


# Kind name → the lister of a kind that is not a memory row. A lister of another plane
# lives in that plane's `app` package and is named here.
LISTERS: dict[str, Lister] = {
    "correction": corrections_waiting,
    CURATOR_DRAFT_KIND: _curator_drafts,
    "definition_dispute": _definition_disputes,
    DOCUMENT_DRAFT: document_drafts_waiting,
    "question": open_questions_for,
    "report": open_reports,
    "review": _reviews,
    "skill_draft": waiting_drafts,
    "suite_draft": suite_drafts_waiting,
    "user_contradicted": contradicted_by_users,
    STALE_SECTION: stale_sections,
    UPSTREAM_CHANGED: list_upstream_changed,
}

# The kinds whose lister answers every caller of a namespace the same: one read of such
# a kind answers the calls of them all. The read of a kind not named here is shared by
# the calls of one caller only, so a lister that reads its caller is left out:
# `UPSTREAM_CHANGED` counts on each entry the rows the caller did not write.
ANY_CALLER: frozenset[str] = frozenset(
    {
        CURATOR_DRAFT_KIND,
        "definition_dispute",
        DOCUMENT_DRAFT,
        "report",
        "review",
        "skill_draft",
        "suite_draft",
        "user_contradicted",
        STALE_SECTION,
    }
)


def _unavailable(kind: Kind, error: Exception) -> NotListed:
    """The kind as one whose read failed, with the error's code and a note that the
    answer is smaller than the whole. The log line holds the error's class, not its
    text."""
    log.warning("worklist kind %s could not be read: %s", kind.kind, type(error).__name__)
    code = error.code if isinstance(error, LoomServerError) else LoomServerError.code
    degradations.partial("namespace.worklist", "kind_unavailable", kind.kind)
    return NotListed(kind.kind, "unavailable", kind.listing_role, code)


async def _changed_evidence(
    kind: Kind, org: str, namespace: str
) -> tuple[dict[str, str], bool] | NotListed:
    """The served facts whose cited document changed or is gone, each id with the citing
    rule's code, and whether the rule's scan stopped at its cap; or the kind as
    unavailable when that read fails. Which fact is stale is the citing rule's alone."""
    try:
        findings, cut = await stale_citing(org, namespace, SCAN_CAP)
    except Exception as e:  # noqa: BLE001 — a failed citing read must not hide the other kinds
        return _unavailable(kind, e)
    return {f.memory_id: f.code for f in findings}, cut


async def _rows(
    org: str,
    namespace: str,
    since: date,
    limit: int,
    scope: ReadFilters,
    listed: frozenset[str],
    evidence: dict[str, str],
) -> tuple[dict[str, int], list[Listed]]:
    """The memory-row kinds: each kind's whole count, and the rows of the kinds in
    `listed` under the limit. `evidence` holds the rows of the changed-evidence kind by
    id, each with the state its item carries."""
    # The statement has no count-only form: each kind's first row carries the kind's
    # whole count, so one row a kind answers the totals.
    ranked = await store.ranked(
        org, namespace, since, limit if listed else 1, scope=scope, evidence_ids=list(evidence)
    )
    totals = {str(r["kind"]): int(r["total"]) for r in ranked}
    # After the limit: a row whose head the Postgres authority no longer serves at this
    # version leaves the list and stays in its kind's count.
    kept = await served_rows([r for r in ranked if r["kind"] in listed])
    totals_by_id = await usage.usage_totals(org, namespace, [str(r["id"]) for r in kept])
    items: list[Listed] = []
    for r in kept:
        used, harm, _ = totals_by_id.get(str(r["id"]), (0, 0, 0))
        items.append(
            Listed(
                kind=str(r["kind"]),
                memory_key=str(r["memory_key"]),
                memory_id=str(r["id"]),
                version=int(r["version"]),
                agent=str(r["agent"]),
                user_id=str(r["user_id"]),
                session_id=str(r["session_id"]),
                source_class=str(r["source_class"]),
                sensitivity=str(r["sensitivity"]),
                updated_at=r["updated_at"],
                verified_by=str(r["verified_by"]),
                verified_at=r["verified_at"],
                served_count=int(r["served_count"]),
                served_agents=int(r["served_agents"]),
                last_served_at=r["last_served_at"],
                used_count=used,
                harm_count=harm,
                state=evidence.get(str(r["id"]), "") if r["kind"] == EVIDENCE_CHANGED else "",
            )
        )
    return totals, items


async def _with_runs(
    org: str, namespace: str, since: date, items: list[Listed]
) -> tuple[RunsEvidence, list[Listed]]:
    """The items with the runs their keys were served to on the days after `since`, and
    whether those numbers could be read. One read answers every listed key; no item
    makes none. Where the deployment records no read receipt, or the read fails, the
    items keep no run number: a zero would say no run was served."""
    if not settings.read_receipts_enabled:
        return "not_recorded", items
    if not items:
        return "recorded", items
    try:
        by_key = await receipt_reads.runs_behind_keys(
            org,
            namespace,
            [i.memory_key for i in items],
            # The first second of the window's first UTC day: the days the served rows
            # cover.
            since=datetime.combine(since + timedelta(days=1), time.min),
            examined=RUNS_EXAMINED,
        )
    except Exception as e:  # noqa: BLE001 — the run evidence must not hide the list
        log.warning("worklist run evidence could not be read: %s", type(e).__name__)
        # The answer says so in `runs_evidence`; the note says it is smaller than the whole.
        degradations.partial("namespace.worklist", "runs_unavailable")
        return "unavailable", items
    return "recorded", [replace(i, **run_numbers(by_key.get(i.memory_key))) for i in items]


# What one read of a lister answers for: the kind, the arguments the lister's answer
# depends on (the caller, with the request's principal, only for a kind outside
# `ANY_CALLER`, and the upstream key), the request's read scope and whether the request
# reads sequentially. Two calls with the same key are answered the same.
_ReadKey = tuple[str, str, str, int, tuple[Caller, str] | None, str | None, ReadFilters, bool]
# What one read answers the calls that share it: the lister's answer and the notes the
# read made.
_Noted = tuple[_Read, list[degradations.Entry]]
# The read of a key that has not started: the calls that ask for it are answered by it.
_next: dict[_ReadKey, asyncio.Task[_Noted]] = {}
# The read of a key that runs: the one in `_next` starts when it ends.
_running: dict[_ReadKey, asyncio.Task[_Noted]] = {}
# How many calls wait for a read.
_waiting: dict[asyncio.Task[_Noted], int] = {}


async def _shared(key: _ReadKey, read: Callable[[], Awaitable[_Noted]]) -> _Noted:
    """What `read` answers, with one read of `key` running at a time in this process. A
    call that asks while one runs is answered by the read after it, with every other
    call that asked meanwhile. That read starts after the call asked, so it holds what
    the caller wrote before asking, as the call's own read would. It runs under the
    request of the call that asked first; a call that is cancelled leaves it running
    for the others, and it fails for each call it answers. A read whose every call was
    cancelled is cancelled: it must not hold the next one. The answer is shared, so no
    call writes to it."""
    turn = _next.get(key)
    if turn is None:
        turn = _next[key] = asyncio.create_task(_turn(key, read, _running.get(key)))
        turn.add_done_callback(lambda ended: _turn_ended(key, ended))
    _waiting[turn] = _waiting.get(turn, 0) + 1
    try:
        return await asyncio.shield(turn)
    finally:
        _waiting[turn] -= 1
        if not _waiting[turn]:
            del _waiting[turn]
            # Only a cancelled call leaves a read that has not ended.
            if not turn.done():
                # No later call joins it: that call would be cancelled with it.
                if _next.get(key) is turn:
                    del _next[key]
                turn.cancel()


async def _turn(
    key: _ReadKey, read: Callable[[], Awaitable[_Noted]], before: asyncio.Task[_Noted] | None
) -> _Noted:
    if before is not None:
        # Whatever it answers: its failure is for the calls it answers.
        await asyncio.wait([before])
    # A call that asks from here on is answered by the read after this one.
    _running[key] = _next.pop(key)
    return await read()


def _turn_ended(key: _ReadKey, ended: asyncio.Task[_Noted]) -> None:
    for turns in (_next, _running):
        if turns.get(key) is ended:
            del turns[key]
    if not ended.cancelled():
        ended.exception()  # read here: every call may have left before it failed


async def _noted(lister: Lister, org: str, namespace: str, limit: int, caller: Caller) -> _Noted:
    """A lister's answer with the notes its read made. The read runs under the request
    of one of the calls it answers, so the notes are kept out of that request's list:
    each call lists them when it takes the answer. A read that fails keeps none."""
    with degradations.scoped() as notes:
        return await lister(org, namespace, limit, caller), notes


async def _entries(
    kind: Kind,
    org: str,
    namespace: str,
    limit: int,
    caller: Caller,
    upstream_key: str | None = None,
) -> _Read | NotListed:
    """One lister's answer with its read's notes listed in this call, or the kind as
    unavailable when its read fails. `upstream_key` narrows the `UPSTREAM_CHANGED` kind
    to the rows resting on that key."""
    try:
        lister: Lister = (
            LISTERS[kind.kind]
            if upstream_key is None
            else functools.partial(list_upstream_changed, upstream_key=upstream_key)
        )
        key = (
            kind.kind,
            org,
            namespace,
            limit,
            # A lister that reads its caller may read the request's principal: one
            # subject is two principals under a person's token and an agent's.
            None if kind.kind in ANY_CALLER else (caller, acting_actor()),
            upstream_key,
            request_scope(),
            # Under the Postgres authority a call the barrier sends to sequential reads
            # shares no read with a call that reads plain.
            sequential_reads_active(),
        )
        answer, notes = await _shared(key, lambda: _noted(lister, org, namespace, limit, caller))
        degradations.restore(notes)
        return answer
    except Exception as e:  # noqa: BLE001 — one kind's read must not hide the others
        return _unavailable(kind, e)


async def waiting(
    org: str,
    namespace: str,
    window_days: int,
    limit: int,
    scope: ReadFilters,
    *,
    caller: Caller,
    kinds: list[str] | None,
    upstream_key: str | None = None,
    count_only: bool = False,
) -> Waiting:
    """Each kind the caller may list with its whole count, and at most `limit` rows or
    entries of each kind `kinds` names (every kind when it is None), in kind order. The
    window is `window_days` UTC days, today included. `upstream_key` lists only the
    `UPSTREAM_CHANGED` entries resting on that key. `count_only` answers for the kinds
    `kinds` names alone and lists none of them, with no served sum."""
    # The served rows' `day` is the UTC date the server wrote; the cutoff is bound in it
    # too, whatever the ClickHouse server's own zone.
    since = naive_utc_now().date() - timedelta(days=window_days)
    known = {k.kind for k in KINDS}
    # A count-only call answers for the kinds it names alone.
    shown = [k for k in KINDS if k.kind in kinds] if count_only and kinds is not None else KINDS
    readable = [k for k in shown if may_list(k, caller)]
    named = {k.kind for k in readable} if kinds is None else set(kinds)
    listed: set[str] = set() if count_only else named
    listers = [k for k in readable if not k.row]
    rows = frozenset(k.kind for k in readable if k.row and k.kind in listed)
    # The citing read, the memory rows, the served sum, then the listers: one statement
    # at a time. The citing read runs whenever its kind is counted: the kind's total
    # needs it. A failed row statement fails the call before any lister reads.
    read: dict[str, _Read | NotListed] = {}
    evidence: dict[str, str] = {}
    # Whether the citing rule's scan stopped at its cap.
    cut = False
    citing = next((k for k in readable if k.kind == EVIDENCE_CHANGED), None)
    if citing is not None:
        found = await _changed_evidence(citing, org, namespace)
        if isinstance(found, NotListed):
            read[citing.kind] = found
        else:
            evidence, cut = found
    totals, items = (
        await _rows(org, namespace, since, limit, scope, rows, evidence)
        if any(k.row for k in readable)
        else ({}, [])
    )
    # Every served read of the window, of any key: what a row's served count is a share
    # of, and what tells an unserved list from a namespace that records nothing.
    served_total = 0 if count_only else await served.served_sum(org, namespace, since)
    runs_evidence, items = await _with_runs(org, namespace, since, items)
    for k in listers:
        read[k.kind] = await _entries(
            k,
            org,
            namespace,
            limit if k.kind in listed else 0,
            caller,
            upstream_key if k.kind == UPSTREAM_CHANGED else None,
        )
    counted: list[Counted] = []
    entries: list[Entry] = []
    not_listed: list[NotListed] = []
    # None until the stewardship derivation answers: no steward is known without it.
    stewards: Stewards | None = None
    for k in shown:
        answer = read.get(k.kind)
        if k not in readable:
            not_listed.append(NotListed(k.kind, "role", k.listing_role, ""))
        elif isinstance(answer, NotListed):
            not_listed.append(answer)
        elif k.row:
            counted.append(Counted(k, totals.get(k.kind, 0), cut and k is citing))
        elif answer is not None:
            groups = answer.groups if isinstance(answer, UpstreamRead) else None
            counted.append(Counted(k, answer[0], answer[1], groups))
            entries.extend(answer[2])
            if isinstance(answer, _Reviews):
                stewards = answer.stewards
    # The shared answer's stale sections, with their documents' drafts for this caller.
    entries = await with_open_drafts(org, namespace, entries, caller)
    order = {k.kind: n for n, k in enumerate(KINDS)}
    return Waiting(
        kinds=counted,
        # The statement orders by served reads across kinds; the sort is stable, so a
        # kind keeps the statement's order.
        items=sorted(
            (
                replace(
                    i,
                    **steward_fields(
                        stewards,
                        "memory",
                        i.memory_key,
                        i.agent,
                        shared=i.user_id == SENTINEL and i.session_id == SENTINEL,
                    ),
                )
                for i in items
            ),
            key=lambda item: order[item.kind],
        ),
        # A lister's answer is shared by the calls it answers: an entry is copied, never
        # written to. A report names a memory by its key alone, under no agent; an entry
        # that names its row's whole identity names a user's or a session's row.
        entries=[
            replace(
                e,
                **steward_fields(
                    stewards,
                    e.target_kind,
                    e.target_key,
                    e.agent,
                    shared=e.user_id in (None, SENTINEL) and e.session_id in (None, SENTINEL),
                    any_agent=e.kind == "report",
                ),
            )
            for e in entries
        ],
        not_listed=not_listed,
        unknown_kinds=list(dict.fromkeys(n for n in kinds or () if n not in known)),
        served_total=served_total,
        runs_evidence=runs_evidence,
        fallback_steward=stewards.fallback if stewards else None,
        fallback_problem=stewards.fallback_problem if stewards else None,
    )
