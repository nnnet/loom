"""Code link pass: link the memories written since the last pass to the code they name
(and, on the first pass or after falling behind the queue, the ones written before) and
keep the PRs and issues their text names (`server.memory.app.event_refs`), then follow
every repository's links to its indexed head and run the memories' `revise` policy
(`server.memory.app.code_links`, `code_link_recheck`)."""

from __future__ import annotations

import logging
import time
from dataclasses import dataclass, replace
from typing import TYPE_CHECKING, Any

from server.core import org_registry, pg
from server.memory.store.key_write_lock import LeaseBusy
from server.workers import pass_context
from server.workers.status import log_pass_errors, record_pass

if TYPE_CHECKING:
    from server.memory.app.code_link_pass import PassResult

log = logging.getLogger(__name__)

# queue pages read a pass, each `memory_code_links_batch` long, while they come full
_QUEUE_PAGES = 10


async def run_pass() -> dict[str, Any]:
    from server.code.app import memory_links as code
    from server.code.domain.index.repos import derived_once
    from server.memory.app import code_link_pass, code_link_recheck, code_links
    from server.settings import settings

    batch = int(settings.memory_code_links_batch)
    result = code_link_pass.PassResult()
    # each queued memory is asked for its trunk, and each link's repository for its entry
    with record_pass("memory_code_links") as rec, derived_once():
        try:
            await code.refresh_repos()
            # one host reads the queue at a time: two would link the same writes twice
            async with code_links.queue_lease():
                await _link_writes(batch, result)
        except LeaseBusy:
            pass  # another host is linking them
        except Exception as e:  # a linking failure never stops the recheck
            # LeaseLost among them: the queue lease lapsed; the next pass reads on from the
            # cursors last written
            log.exception("memory_code_links: linking failed")
            result.errors.append(f"link: {e!r}")
            pass_context.note_failure(e, "link")
        await code_link_recheck.recheck_all(result)
        rec.outcome = result.as_dict()
        log_pass_errors(log, "memory_code_links", result.errors)
    return result.as_dict()


@dataclass(frozen=True)
class Backfill:
    """The backfill cursor: the scan of the memories the queue did not deliver, `after`
    the last identity read until `done`. `stall` holds while the queue catches up after
    the worker stopped past its TTL: one fresh scan runs meanwhile, not one per pass."""

    after: tuple[str, ...] | None = None
    done: bool = False
    stall: bool = False

    @classmethod
    def from_json(cls, raw: dict[str, Any]) -> Backfill:
        after = raw.get("after")
        return cls(tuple(after) if after else None, bool(raw.get("done")), bool(raw.get("stall")))

    def to_json(self) -> dict[str, Any]:
        out: dict[str, Any] = {"after": list(self.after)} if self.after else {}
        return out | ({"done": True} if self.done else {}) | ({"stall": True} if self.stall else {})

    def restarted(self) -> Backfill:
        """A fresh scan, still stalled if this one is."""
        return Backfill(stall=self.stall)

    def read_to(self, nxt: tuple[str, ...] | None) -> Backfill:
        """Past one more page: `nxt` is the next page's start, None at the end."""
        return Backfill(after=nxt, done=nxt is None, stall=self.stall)


async def _link_writes(batch: int, result: PassResult) -> None:
    """Link the writes since the last pass (the queue's, or under Postgres the revisions'),
    the backfill's next page and the event backfill's next pages, and sweep unlinkable
    memories' links and refs."""
    from server.code.app import memory_links as code
    from server.code.app.anchor_reads import Cursor
    from server.memory.app import code_links
    from server.memory.store import code_links as store

    # One read for the whole pass; a shut gate takes nothing and keeps every cursor.
    refused = await org_registry.work_refused()
    if refused is None:
        return
    if pg.enabled():
        await _link_revisions(batch, result, refused)
    else:
        await _link_queue(batch, result, refused)
    ns = code.MEMORY_CURSOR_NS
    sweep_cursor = Cursor[dict[str, Any]]("sweep", {}, namespace=ns)
    swept, dropped = await code_links.sweep_unlinkable(await sweep_cursor.read(), batch, result)
    result.unlinked += dropped
    await sweep_cursor.write(swept)
    event_sweep = Cursor[dict[str, Any]]("event_sweep", {}, namespace=ns)
    swept, dropped = await code_links.sweep_unlinkable(
        await event_sweep.read(), batch, result, table=store.REFS_TABLE
    )
    result.event_refs_dropped += dropped
    await event_sweep.write(swept)


async def _link_queue(batch: int, result: PassResult, refused: list[str]) -> None:
    """ClickHouse-only: link the queued writes, the backfill's next page and the event
    backfill's next pages."""
    from server.code.app import memory_links as code
    from server.code.app.anchor_reads import Cursor
    from server.memory.app import code_links, event_refs
    from server.memory.store import code_links as store

    ns = code.MEMORY_CURSOR_NS
    queue_cursor = Cursor[list[Any] | None]("queue", None, namespace=ns)
    backfill_cursor = Cursor[dict[str, Any]]("backfill", {}, namespace=ns)
    repos_cursor = Cursor[list[list[str]]]("repos", [], namespace=ns)
    queue = await queue_cursor.read()
    stored = backfill = Backfill.from_json(await backfill_cursor.read())
    if queue is None:
        # first pass: the queue starts at its tail; everything before it is backfilled
        queue, backfill = list(await store.queue_tail() or []), Backfill()
    behind = bool(queue) and int(queue[0]) < await store.queue_horizon()
    if behind and not backfill.stall:
        # stopped longer than the queue's TTL: writes may have aged out, before or after
        # where a scan in progress is; a fresh scan, once while the queue catches up
        backfill = Backfill(stall=True)
    elif not behind and backfill.stall:
        backfill = replace(backfill, stall=False)  # caught up
    from server.code.domain.index.repos import RegistryUnread

    try:
        configured = code.configured_code_namespaces()
    except RegistryUnread:
        configured = []  # not read yet: nothing links this pass; the sweep below runs
    if {tuple(r) for r in configured} - {tuple(r) for r in await repos_cursor.read()}:
        # a repository configured since: memories read before it now resolve
        backfill = backfill.restarted()
    if backfill != stored:
        # owed before the queue or the repositories are acknowledged: a pass that fails
        # after either still owes it
        await backfill_cursor.write(backfill.to_json())
    if configured:
        # with none nothing links, and the cursor keeps the last ones: their return after
        # a pass that listed none (the registry unread) must not restart the backfill
        await repos_cursor.write(configured)
        position = tuple(queue) or None
        for _ in range(_QUEUE_PAGES):
            read = result.queued
            position = await code_links.link_queued(position, batch, result, refused=refused)
            await queue_cursor.write(list(position or []))
            if result.queued - read < batch:
                break
        if not backfill.done:
            page = await code_links.backfill(backfill.after, batch, result, refused=refused)
            backfill = backfill.read_to(page)
        await backfill_cursor.write(backfill.to_json())
        await event_refs.event_backfill(batch, result, refused=refused)


async def _link_revisions(batch: int, result: PassResult, refused: list[str]) -> None:
    """Under Postgres: link the revisions committed since the last pass, read by seq, and
    the ranges they leave to rescan (`code_link_cursors`), then the backfill's next page
    and the event backfill's next pages. No new page starts once the link phase has run an
    interval: the erasure steps of the link tables wait for the lease it holds."""
    from server.code.app import memory_links as code
    from server.code.app.anchor_reads import Cursor
    from server.code.domain.index.repos import RegistryUnread
    from server.memory.app import code_link_cursors, code_links, event_refs
    from server.settings import settings

    deadline = time.monotonic() + float(settings.memory_code_links_interval_seconds)
    try:
        configured = code.configured_code_namespaces()
    except RegistryUnread:
        configured = []
    if not configured:
        # nothing links, and every cursor stays where it is, as the queue's does; the first
        # pass runs all the same, so the view goes in a deployment that never configures one
        await code_link_cursors.hand_over(batch)
        return
    # the backfill's cursor as the pass's sequential read found it: a plain read may see the
    # value before the first pass restarted the scan
    backfill = Backfill.from_json(
        await code_link_cursors.link_revisions(
            batch, result, refused=refused, configured=configured, deadline=deadline
        )
    )
    backfill_cursor = Cursor[dict[str, Any]]("backfill", {}, namespace=code.MEMORY_CURSOR_NS)
    if not backfill.done:
        page = await code_links.backfill(backfill.after, batch, result, refused=refused)
        await backfill_cursor.write(backfill.read_to(page).to_json())
    await event_refs.event_backfill(batch, result, refused=refused)


__all__ = ["run_pass"]
