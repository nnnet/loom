"""The weekly reminder pass: each namespace that named a reminder inbox gets one task a
week while something waits for its people, and an open reminder is cancelled once
nothing does.

Naming the inbox is the opt-in, so the pass runs whatever the curator's switch and a
namespace's curator mode are: it reads the two only to tell whether the namespace's
finding counts are meant to be stored. It calls no model. It holds, reading nothing,
until every live replica has the migration that adds the setting and this process holds
the revocation list. The namespaces are read in key order from the cursor the worker
supervisor stores, so a pass that was cut continues where it stopped and no replica
keeps state. One namespace's turn runs under its lease: the two reads of the worker's own
reminder tasks come first, and the namespace's content is read only when one of them
leaves something to decide, only when the deployment's workers may read it, and for a
restricted namespace only after the worker-access audit row is written.

What waits is the stewardship attention of the namespace (`stewardship.attention`) and
the counts of `waiting`: the pending proposals with the days the oldest has waited, the
open problem reports, the pending drafts, from the namespace's newest stored finding
counts its critical audit findings and validation errors, or that the counts stopped
being stored, the schema checks that failed or went out of date, and the assigned
sources whose copies are withheld with the earliest time a deletion is due.
`domain.reminders` holds the rule and the brief. A posted brief is never
rewritten: its counts are those of the moment it was posted, and it holds numbers only,
never a key, a term, a text or a source's name of what it counts.
"""

from __future__ import annotations

import asyncio
import json
import logging
import time
from datetime import datetime

from server.auth import revocation
from server.auth.machines import fleet_at
from server.core import org_registry, pg
from server.core.ch import get_client
from server.core.datetimes import as_aware_utc, naive_utc_now
from server.core.leases import LeaseBusy, cluster_lease
from server.identity.app import restricted_access
from server.knowledge.app import copy_freshness, marks_read, schema_checks
from server.knowledge.app import drafts as draft_reads
from server.knowledge.app.report_counts import open_report_counts
from server.memory.app import curator_gates, finding_counts, stewardship
from server.memory.domain import reminders as rules
from server.memory.domain.definitions import PRIVATE_CANDIDATE_KINDS
from server.memory.store import curator as curator_store
from server.memory.store import learnings
from server.memory.store import pg_learnings
from server.memory.store import reminders as store
from server.settings import settings
from server.tasks.app import reminders as tasks
from server.tasks.domain.reminders import REMINDER_MIGRATION
from server.workers import pass_context

log = logging.getLogger(__name__)

WORKER = "namespace_reminder"
# not a setting: a page of the selection; any size reads the same namespaces
_PAGE = 200
# A pass starts no namespace later than this; the next pass continues after the cursor.
# not a setting: it leaves a turn inside the 900 second deadline of an hourly worker
START_SECONDS = 600
# How long a dead holder keeps a namespace; a turn is a handful of statements.
# not a setting: any value far below the hourly interval frees it before the next pass
_LEASE_TTL_S = 120
# The cursor a pass that reached the end of the list leaves: the supervisor keeps the
# previous cursor when a pass sets none, so the start is written.
_START = ("", "")


# The candidates only a namespace admin lists, the definition drafts and the curator's,
# that still hold their text: one a redaction blanked is not open for review.
_DRAFTS = (
    "org = {org:String} AND namespace = {ns:String} "
    "AND source_kind IN {kinds:Array(String)} AND proposed_value != ''"
)


async def waiting(org: str, namespace: str, now: datetime) -> dict[str, int]:
    """The counts, beyond stewardship, of what waits in the namespace, by key: the one
    place a count joins the reminder. The pending proposals and the whole days the
    oldest has waited by the store's clock (the read `curator.status` makes), the open
    problem reports of every kind, and the pending drafts that hold their text, which
    only the namespace's admins list: their number alone is returned. From the newest
    stored finding counts (`finding_counts.alert`): the critical audit findings and the
    validation errors, each present, zero included, only when its report ran in that
    pass, and `findings_not_stored`, 1 when the newest row is older than two cadences
    and 0 beside a fresh one; none of the three for a namespace whose counts are not
    stored or never were. `schema_checks_failing` is the number of attached schema
    checks in `drift`, `unable` or `out_of_date` (`schema_checks.failing_count`), zero
    included, and absent while a live replica predates the check table.
    `sources_withheld` is the number of assigned sources whose copies are withheld with
    their deletion still ahead and `sources_delete_at` the earliest of those deletion
    times in epoch seconds (`copy_freshness.waiting_counts`), both absent when no source
    is withheld. `stale_sections` is the number of open marks on document sections and
    `stale_sections_oldest_days` the whole days the oldest that alarms has (one whose
    open parts are all back to the text does not), zero included.
    `document_drafts_pending` is the number of agents' document drafts waiting for a
    person, as the worklist counts them (none at a withheld copy), zero included, and
    `document_drafts_oldest_days` the whole days the oldest has waited, present when it
    has waited at least a day. The eight are read side by side. A count that cannot be
    read raises, and nothing is posted from a partial read."""
    drafts_read = (
        pg_learnings.quality_counts(org, [namespace], private_drafts=True)
        if pg.enabled()
        else learnings.quality_by_namespace(
            _DRAFTS, {"org": org, "ns": namespace, "kinds": list(PRIVATE_CANDIDATE_KINDS)}, None
        )
    )
    # Nested: one gather keeps the types of at most six reads.
    (queue, reports, drafts, alert, checks, sources), stale, held = await asyncio.gather(
        asyncio.gather(
            curator_store.proposal_queue(org, namespace),
            open_report_counts(org, namespace),
            drafts_read,
            finding_counts.alert(org, namespace, now),
            schema_checks.failing_count(org, namespace),
            copy_freshness.waiting_counts(org, namespace, now),
        ),
        marks_read.open_summary(org, namespace, now),
        draft_reads.waiting_counts(org, [namespace]),
    )
    held_count, held_oldest = held[namespace]
    counts = {
        "proposals_pending": queue["pending"],
        "proposals_oldest_days": queue["oldest_days"],
        "reports_open": reports.total,
        # At most one row a namespace (and private group); none for a namespace with no
        # draft.
        "drafts_pending": sum(int(row["pending"]) for row in drafts),
        "stale_sections": stale[0],
        "stale_sections_oldest_days": stale[1],
        "document_drafts_pending": held_count,
    }
    if held_oldest is not None:
        days = max((as_aware_utc(now) - as_aware_utc(held_oldest)).days, 0)
        if days > 0:
            counts["document_drafts_oldest_days"] = days
    if alert is not None:
        counts["findings_not_stored"] = int(alert.stale)
        # A report that did not run sends no number: an absent key is not a zero.
        if alert.audit_critical is not None:
            counts["audit_critical"] = alert.audit_critical
        if alert.validate_errors is not None:
            counts["validate_errors"] = alert.validate_errors
    # An unfinished rollout of the check table sends no number: not known is not zero.
    if checks is not None:
        counts["schema_checks_failing"] = checks
    # Present only when a source is withheld: a present key means at least one.
    return {**counts, **sources}


def _cursor(stored: str) -> tuple[str, str]:
    """The pair a stored cursor names; the start for an empty or unreadable one."""
    try:
        org, namespace = json.loads(stored)
    except (TypeError, ValueError):
        return _START
    return (org, namespace) if isinstance(org, str) and isinstance(namespace, str) else _START


async def run(now: datetime | None = None) -> dict[str, int]:
    """One pass, as of `now` (the server's clock when left out): what it did, by count.
    `namespaces` are the turns it took, `skipped` those it may not read or could not
    post for, `busy` those another replica's pass held, `failed` those that raised."""
    done = {"namespaces": 0, "posted": 0, "cancelled": 0, "skipped": 0, "busy": 0, "failed": 0}
    if not revocation.loaded() or not await fleet_at(get_client(), REMINDER_MIGRATION):
        return done
    refused = await org_registry.work_refused()
    if refused is None:  # a shut cell gate: nothing may be taken
        return done
    began = time.monotonic()
    at = now or naive_utc_now()
    after = _cursor(pass_context.resume_cursor())
    while True:
        page = await store.named_inboxes(after, _PAGE)
        for org, namespace, inbox in page:
            pass_context.check_stop()
            if time.monotonic() - began > START_SECONDS:
                return done
            done["namespaces"] += 1
            if not org_registry.takes_work(org, refused):
                done["skipped"] += 1  # its org is not active on this cell
                after = (org, namespace)
                continue
            try:
                await _turn(org, namespace, inbox, at, done)
            except LeaseBusy:
                done["busy"] += 1  # another replica's pass is in the namespace
            except Exception as e:  # noqa: BLE001 — one namespace must not stop the others
                done["failed"] += 1
                log.warning("namespace_reminder: %s/%s failed: %s", org, namespace, e)
                pass_context.note_failure(e, "namespace")
            after = (org, namespace)
            pass_context.set_cursor(json.dumps(after))
        if len(page) < _PAGE:
            break
    pass_context.set_cursor(json.dumps(_START))
    return done


async def _turn(org: str, namespace: str, inbox: str, now: datetime, done: dict[str, int]) -> None:
    """One namespace's turn under its lease; `LeaseBusy` when another holder keeps it."""
    week = rules.week_key(now)
    key = rules.idempotency_key(namespace, week)
    async with cluster_lease(f"{WORKER}:{org}:{namespace}", ttl_s=_LEASE_TTL_S):
        # The erasure ledger's clock: an erasure unfinished from here on stops the post.
        read_at_s = int(time.time())
        posted = await tasks.week_reminder(org, inbox, key)
        open_ = await tasks.open_reminders(org, namespace, inbox)
        if posted is not None and not open_:
            return
        served = await curator_gates.served(org, namespace)
        if not served:
            done["skipped"] += 1
            return
        if served == curator_gates.RESTRICTED:
            # Raises when the row is not written: the turn ends before any read.
            await restricted_access.note_worker_access(WORKER, org=org, namespace=namespace)
        derived = await stewardship.attention(org, namespace, now)
        if derived.too_large:
            raise RuntimeError(f"{namespace} holds more items under stewardship than a pass reads")
        counts = await waiting(org, namespace, now)
        if not rules.anything_waits(derived.by_state, derived.nobody_to_act, counts):
            for task in open_:
                done["cancelled"] += await tasks.cancel_reminder(task, "nothing waits")
            return
        # Each earlier reminder gives way, before the week's post and after it: a cancel
        # that found the task writer busy is made by a later pass. A newer week's stays:
        # the pass of another copy whose clock is past this one's posted it. The keys of
        # one namespace differ in the zero-padded week alone, so they order as the weeks.
        for task in open_:
            if task["idempotency_key"] < key:
                done["cancelled"] += await tasks.cancel_reminder(task, "superseded")
        if posted is not None:
            # A post killed after its row left the week's reminder unfinished.
            await tasks.finish_post(posted)
            return
        brief = rules.brief(
            namespace,
            week,
            by_state=derived.by_state,
            nobody_to_act=derived.nobody_to_act,
            should_act=derived.should_act,
            waiting=counts,
            public_base_url=settings.public_base_url,
        )
        if await tasks.post_weekly(
            org,
            namespace,
            inbox,
            key=key,
            title=f"Weekly reminder for {namespace}",
            brief=brief,
            read_at_s=read_at_s,
        ):
            done["posted"] += 1
        else:
            done["skipped"] += 1
