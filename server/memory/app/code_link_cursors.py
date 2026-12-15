"""Under Postgres, what the code-link worker links: each namespace's committed revisions,
read by seq from `loom.memory_revisions` after the namespace's cursor, and the ranges of
`loom.memory` it rescans when a cursor is repositioned. ClickHouse-only reads the queue
`loom.memory_code_link_queue` instead (`code_links.link_queued`).
docs/architecture/storage-authority.md, "The code-link worker's cursors", says why each
step skips nothing.

The worker's state namespace (`memory_links.MEMORY_CURSOR_NS`, org '') holds:
- `seq/<org>/<namespace>`: the namespace's cursor (`SeqCursor`);
- `rescan/<org>/<namespace>`, or `rescan/<org>/` for the whole org: a range of
  `loom.memory` still to rescan, with the identity its rescan has read to (`after`);
- `revisions`: the first pass has run. The pass then drops the view that fills the queue,
  as a later boot or migrate run does (`server.core.schema.link_queue_view`).
Only the worker writes them, under its `code_links/queue` lease, which the erasure steps
of the link tables also take.
"""

from __future__ import annotations

import asyncio
import json
import logging
import random
import time
from collections import deque
from collections.abc import Collection, Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any

from server.code.app import memory_links as code
from server.core import org_registry
from server.core.ch import sequential_reads
from server.core.ch_params import fitting
from server.core.schema import link_queue_view
from server.memory.app import code_link_pass as link_pass
from server.memory.app import code_links
from server.memory.domain.code_link_keys import (
    RESCAN_PREFIX,
    SEQ_PREFIX,
    rescan_key,
    scope_of,
    seq_key,
)
from server.memory.store import code_links as store
from server.memory.store import pg_memory
from server.memory.store.pg_memory import LinkShare, LinkWatermark
from server.workers import pass_context

log = logging.getLogger(__name__)

NS = code.MEMORY_CURSOR_NS
MARKER = link_queue_view.MARKER
# A namespace whose first unread revision was committed longer ago than the queue keeps
# a write is rescanned from ClickHouse instead (the Behind rule).
BEHIND_S = store.QUEUE_TTL_DAYS * 86400  # not a setting: the queue's TTL, set by its schema

Scope = tuple[str, str]


@dataclass(frozen=True)
class SeqCursor:
    """A namespace's link cursor: `seq`, the last seq read; `at`, a time (epoch seconds)
    no unread revision of the namespace was committed more than an hour before; and
    `parked`, the parked seqs at or below `seq` still to read, each with its commit time.
    It names no memory."""

    seq: int = 0
    at: float = 0.0
    parked: tuple[tuple[int, float], ...] = ()

    @classmethod
    def from_json(cls, raw: str) -> SeqCursor:
        data = json.loads(raw)
        parked = tuple((int(s), float(a)) for s, a in data.get("parked") or ())
        return cls(int(data.get("seq") or 0), float(data.get("at") or 0), parked)

    def to_json(self) -> str:
        out: dict[str, Any] = {"seq": self.seq, "at": self.at}
        if self.parked:
            out["parked"] = [list(p) for p in self.parked]
        return json.dumps(out)

    def behind(self, generation: int) -> bool:
        """Whether a revision at or below `generation` is still to read."""
        return self.seq < generation or bool(self.parked)


def rescan_after(raw: str) -> tuple[str, ...] | None:
    """The identity a rescan entry has read to; None before its first page."""
    after = json.loads(raw or "{}").get("after")
    return tuple(str(v) for v in after) if after else None


def rescan_value(after: Sequence[str] | None) -> str:
    return json.dumps({"after": list(after)} if after else {})


def _listed(
    old: SeqCursor, mark: LinkWatermark, target: int, limit: int
) -> tuple[list[tuple[int, float]], int, float | None]:
    """The parked seqs at or below `target` that `old` lists or `mark` read, at most `limit`
    of them. With more, the target moves below the first one left out, whose commit time
    comes back too."""
    both = {seq: at for seq, at in (*old.parked, *mark.parked) if seq <= target}
    parked = sorted(both.items())
    if len(parked) <= limit:
        return parked, target, None
    return parked[:limit], parked[limit][0] - 1, parked[limit][1]


def repositioned(
    old: SeqCursor, mark: LinkWatermark, target: int, clock: float, limit: int
) -> SeqCursor:
    """The cursor of `mark`'s namespace moved to `target`, its link watermark or below, with
    its parked seqs listed (`_listed`). Its `at` is the commit time of the first revision
    above it, never later than a listed parked seq's."""
    parked, seq, left_out = _listed(old, mark, target, limit)
    if left_out is not None:
        at = left_out  # the first parked seq it could not list
    elif seq == old.seq:
        at = old.at  # it did not move
    elif seq == mark.watermark and mark.owed_at is not None:
        at = mark.owed_at  # the first owed revision
    else:
        at = clock  # nothing is owed: every revision above it commits after the read
    return SeqCursor(seq, min([at, *(a for _, a in parked)]), tuple(parked))


@dataclass
class _State:
    """The worker's keys as one sequential read found them."""

    keys: dict[str, str]
    cursors: dict[Scope, SeqCursor]
    entries: dict[str, str]  # rescan key -> its value

    @classmethod
    async def read(cls) -> _State:
        # The pass trusts these to name every entry written and every cursor moved, on
        # whichever replica answers.
        with sequential_reads():
            keys = await code.worker_cursors("", namespace=NS)
        cursors = {
            scope_of(k, SEQ_PREFIX): SeqCursor.from_json(v)
            for k, v in keys.items()
            if k.startswith(SEQ_PREFIX)
        }
        entries = {k: v for k, v in keys.items() if k.startswith(RESCAN_PREFIX)}
        return cls(keys, cursors, entries)

    def cursor(self, scope: Scope) -> SeqCursor:
        return self.cursors.get(scope) or SeqCursor()

    async def write_entries(self, values: Mapping[str, str]) -> None:
        await code.write_worker_cursors(values, namespace=NS)
        self.entries.update(values)

    async def write_cursors(self, cursors: Mapping[Scope, SeqCursor]) -> None:
        values = {seq_key(*scope): c.to_json() for scope, c in cursors.items()}
        await code.write_worker_cursors(values, namespace=NS)
        self.cursors.update(cursors)

    async def delete(self, keys: Collection[str]) -> None:
        await code.delete_worker_cursors(sorted(keys), namespace=NS)
        for k in keys:
            self.entries.pop(k, None)
            if k.startswith(SEQ_PREFIX):
                self.cursors.pop(scope_of(k, SEQ_PREFIX), None)


async def link_revisions(
    batch: int,
    result: link_pass.PassResult,
    *,
    refused: Collection[str],
    configured: Sequence[Sequence[str]],
    deadline: float,
) -> dict[str, Any]:
    """Link what was committed since the last pass, while `configured` (every repository
    as [org, code namespace]) names one: revision pages while a namespace is behind its
    generation and the clock is before `deadline`, then rescan pages, at least one. Returns
    the cell-wide backfill's cursor as the pass's sequential read found it, or as the first
    pass restarted it."""
    state = await _State.read()
    seen = json.loads(state.keys.get("repos") or "[]")
    handed = await _first_pass_if_due(batch, state)
    if handed is None and not seen:
        handed = await _first_repository(batch, state)
    generations, clock = handed if handed is not None else await pg_memory.link_generations()
    links = _RevisionPass(batch, result, refused, generations, clock, state)
    await links.drop_deleted_orgs()
    # on the first pass too: a repository configured after the queue reader's last pass
    await links.new_repositories(configured, seen)
    await links.rewinds()
    await links.pages(deadline)
    await links.rescans(deadline)
    links.report()
    return dict(json.loads(state.keys.get("backfill") or "{}"))


async def hand_over(batch: int) -> None:
    """The first pass alone, for a pass with no repository configured, which links
    nothing: the view goes in a deployment that never configures one, and the cursors
    stay until one is (`_first_repository`). Once the first pass has run, one read of the
    marker."""
    with sequential_reads():
        marked = await code.named_worker_cursors([MARKER], namespace=NS)
    if not marked:
        await _first_pass_if_due(batch, await _State.read())


async def _first_pass_if_due(batch: int, state: _State) -> tuple[dict[Scope, int], float] | None:
    """The first pass, when its marker is not written: its generations and clock, or None
    when it has run."""
    if MARKER in state.keys:
        return None
    if await store.queue_view_listed():
        return await _first_pass(batch, state)
    # The view is gone, so a first pass ran: it drops the view only after this.
    await code.set_link_cursor(MARKER, "1", namespace=NS)
    return None


async def _first_pass(batch: int, state: _State) -> tuple[dict[Scope, int], float]:
    """Hand over from the queue's reader: each namespace's cursor at its link watermark
    with its parked seqs, and a rescan entry for each namespace the queue holds writes of
    after the reader's cursor, then the marker. A fixed set of statements, whatever the
    number of namespaces; one cut short is run again whole, and skips nothing, since the
    view queues until the marker. Returns the generations and the clock of the read."""
    # one parked seq past a batch: a namespace with more stops below it (`_listed`)
    marks, clock = await pg_memory.link_watermarks(None, batch + 1)
    raw = state.keys.get("queue")
    queue = json.loads(raw) if raw else None
    named: list[Scope] = []
    if queue is not None and (not queue or int(queue[0]) >= await store.queue_horizon()):
        # after the watermark read: every queued write at or below a watermark is seen
        with sequential_reads():
            named = await store.queue_namespaces(int(queue[0]) if queue else 0)
    else:
        # A new cell, or a queue reader stopped longer than the queue keeps a write: the
        # cell-wide scan restarts (`workers.code_links.Backfill()`), as the reader would.
        await code.set_link_cursor("backfill", "{}", namespace=NS)
        state.keys["backfill"] = "{}"
    await state.write_entries({rescan_key(*scope): rescan_value(None) for scope in named})
    generations = await _at_watermarks(state, marks, clock, batch)
    await code.set_link_cursor(MARKER, "1", namespace=NS)
    await _drop_queue_view()
    return generations, clock


async def _first_repository(batch: int, state: _State) -> tuple[dict[Scope, int], float]:
    """The pass that sees the cell's first repository, after a first pass that ran with
    none: every cursor moves to its watermark again, with no rescan entry, as the first
    pass set it. Nothing was linked before, and the cell-wide backfill that first pass
    restarted reads every row ClickHouse holds below them: it reads only in a pass that
    has recorded `repos`, so it has not started. Returns the generations and the clock of
    the read."""
    marks, clock = await pg_memory.link_watermarks(None, batch + 1)
    return await _at_watermarks(state, marks, clock, batch), clock


async def _at_watermarks(
    state: _State, marks: Sequence[LinkWatermark], clock: float, batch: int
) -> dict[Scope, int]:
    """Write each namespace's cursor at its watermark, with its parked seqs; returns their
    generations."""
    cursors = {}
    for m in marks:
        c = repositioned(SeqCursor(), m, m.watermark, clock, batch)
        if c != SeqCursor():
            cursors[(m.org, m.namespace)] = c
    await state.write_cursors(cursors)
    return {(m.org, m.namespace): m.generation for m in marks}


async def _drop_queue_view() -> None:
    """Drop the queue's view right after the marker is written. The statement is
    synchronous and on a Replicated database waits for the replicas, so it runs in a
    thread, never on the workers' loop, its wait bounded (`link_queue_view.wait_s`). A
    failure leaves the view to the next boot or migrate run: the marker is written, and
    the view only costs a part per insert."""
    try:
        await asyncio.to_thread(link_queue_view.drop_within, link_queue_view.wait_s())
    except Exception as e:  # noqa: BLE001 — the pass goes on; the next boot or migrate run drops the view
        log.warning("memory_code_links: the queue's view was not dropped: %s", e)


async def rewind_after_restore() -> int:
    """After a Postgres restore, with every worker stopped (`loom reconcile`): delete each
    cursor above its namespace's restored generation, its namespace's rescan entry written
    first. A later commit would reuse the seqs above the restored generation, which such
    a cursor would pass unread; the rescan relinks, or unlinks, the rows ClickHouse holds
    of revisions the restore lost. A cursor at or below its generation read only what the
    restore kept, and stays, as does the marker; so does a deleted org's, which the next
    pass deletes. Returns how many cursors it deleted."""
    with sequential_reads():
        keys = await code.worker_cursors(SEQ_PREFIX, namespace=NS)
    generations, _ = await pg_memory.link_generations()
    live = {org for org, _ in generations}  # a deleted org's keys go at the next pass
    over = []
    for k, v in keys.items():
        scope = scope_of(k, SEQ_PREFIX)
        if scope[0] in live and SeqCursor.from_json(v).seq > generations.get(scope, 0):
            over.append(k)
    if over:
        entries = {rescan_key(*scope_of(k, SEQ_PREFIX)): rescan_value(None) for k in over}
        await code.write_worker_cursors(entries, namespace=NS)
        await code.delete_worker_cursors(over, namespace=NS)
    return len(over)


class _RevisionPass:
    """One pass's reads by seq: the generations read once, durably, at its start."""

    def __init__(
        self,
        batch: int,
        result: link_pass.PassResult,
        refused: Collection[str],
        generations: dict[Scope, int],
        clock: float,
        state: _State,
    ) -> None:
        self.batch, self.result, self.refused = batch, result, refused
        self.generations, self.clock, self.state = generations, clock, state
        self.read = 0
        self.behind: list[Scope] = []

    def takes(self, org: str) -> bool:
        return org_registry.takes_work(org, self.refused)

    async def drop_deleted_orgs(self) -> None:
        """Delete the cursors and entries of every org the generation read returned no
        namespace of: a deleted org's, whose scope rows stay and whose name is never used
        again, so none is written again. Judged by org: a live org's entry for a namespace
        with no scope row stays."""
        live = {org for org, _ in self.generations}
        keys = [seq_key(*s) for s in self.state.cursors if s[0] not in live]
        keys += [k for k in self.state.entries if scope_of(k, RESCAN_PREFIX)[0] not in live]
        if keys:
            await self.state.delete(keys)

    async def new_repositories(
        self, configured: Sequence[Sequence[str]], seen: Sequence[Sequence[str]]
    ) -> None:
        """For each org with a repository configured since the last pass: rescan the
        org, and move each of its cursors to the lesser of itself and its link watermark,
        listing its parked seqs. A memory of no other org can name the repository. Then
        `configured` is acknowledged as `repos`, once what it owes is written: a pass that
        fails later neither rescans the org again from its start nor skips it."""
        known = {tuple(r) for r in seen}
        if {tuple(r) for r in configured} == known:
            return
        if orgs := {r[0] for r in configured if tuple(r) not in known}:
            await self.state.write_entries({rescan_key(org): rescan_value(None) for org in orgs})
            scopes = [s for s in self.state.cursors if s[0] in orgs and s in self.generations]
            cursors = {}
            for m in await self._marks(scopes):
                old = self.state.cursor((m.org, m.namespace))
                target = min(old.seq, m.watermark)
                cursors[(m.org, m.namespace)] = repositioned(old, m, target, self.clock, self.batch)
            await self.state.write_cursors(cursors)
        await code.set_link_cursor("repos", json.dumps([list(r) for r in configured]), namespace=NS)

    async def rewinds(self) -> None:
        """Reposition each cursor above its namespace's generation (a Postgres restore the
        reconcile step did not see): to its watermark, with a rescan of the namespace."""
        over = [
            s
            for s, c in self.state.cursors.items()
            if c.seq > self.generations.get(s, 0) and self.takes(s[0])
        ]
        if over:
            await self._reposition(await self._marks(over))

    async def _marks(self, scopes: Sequence[Scope]) -> list[LinkWatermark]:
        if not scopes:
            return []
        rows = [(org, ns, self.generations.get((org, ns), 0)) for org, ns in scopes]
        marks, _ = await pg_memory.link_watermarks(rows, self.batch + 1)
        return marks

    async def _reposition(self, marks: Sequence[LinkWatermark]) -> None:
        """Each namespace of `marks` to its watermark, its rescan entry written first: a
        pass that stops between the two rescans and skips nothing."""
        if not marks:
            return
        scopes = [(m.org, m.namespace) for m in marks]
        await self.state.write_entries({rescan_key(*s): rescan_value(None) for s in scopes})
        cursors = {}
        for m in marks:
            old = self.state.cursor((m.org, m.namespace))
            cursors[(m.org, m.namespace)] = repositioned(
                old, m, m.watermark, self.clock, self.batch
            )
        await self.state.write_cursors(cursors)

    async def pages(self, deadline: float) -> None:
        """Revision pages over the namespaces still behind, in (org, namespace) order from
        a random start, until none is or `deadline` passes. A refused org's cursors hold."""
        rotation = sorted(
            s
            for s, g in self.generations.items()
            if self.takes(s[0]) and self.state.cursor(s).behind(g)
        )
        start = random.randrange(len(rotation)) if rotation else 0
        todo = deque(rotation[start:] + rotation[:start])
        while todo and time.monotonic() < deadline:
            page = [todo.popleft() for _ in range(min(self.batch, len(todo)))]
            todo.extend(await self._page(page))
        self.behind = list(todo)

    async def _page(self, scopes: list[Scope]) -> list[Scope]:
        """Link one page, a share of `batch` revisions for each of `scopes`, and move their
        cursors; returns those still behind."""
        share = max(1, self.batch // len(scopes))
        shares = []
        for scope in scopes:
            c = self.state.cursor(scope)
            listed = tuple(seq for seq, _ in c.parked)
            shares.append(LinkShare(*scope, c.seq, self.generations[scope], share, listed))
        page = await store.revision_page(shares)
        moved = await self._behind_rule(
            [s for s, at in page.first_at.items() if at < self.clock - BEHIND_S]
        )
        revisions = [r for r in page.revisions if (r.org, r.namespace) not in moved]
        heads = [h for h in page.heads if (str(h["org"]), str(h["namespace"])) not in moved]
        self.read += len(revisions)
        await code_links.link_memories(heads, self.result, refused=self.refused)
        cursors: dict[Scope, SeqCursor] = {}
        for s in shares:
            scope = (s.org, s.namespace)
            old = self.state.cursor(scope)
            if scope in moved:
                continue  # repositioned by the Behind rule
            if scope not in page.full:
                cursors[scope] = SeqCursor(s.through, self.clock)
                continue
            # what the share read is linked; the cursor stops at the last revision of it
            read = [r for r in revisions if (r.org, r.namespace) == scope and not r.parked]
            parked = old.parked[s.share :]
            at = read[-1].committed_at if read else old.at
            seq = read[-1].seq if read else old.seq
            cursors[scope] = SeqCursor(seq, min([at, *(a for _, a in parked)]), parked)
        await self.state.write_cursors(cursors)
        return [s for s in scopes if self.state.cursor(s).behind(self.generations[s])]

    async def _behind_rule(self, scopes: Sequence[Scope]) -> set[Scope]:
        """Of the namespaces whose first unread revision is older than the queue keeps a
        write, those whose link watermark is above their cursor are repositioned to it and
        rescanned. Returns them; their revisions are left to the rescan."""
        marks = [
            m
            for m in await self._marks(scopes)
            if m.watermark > self.state.cursor((m.org, m.namespace)).seq
        ]
        await self._reposition(marks)
        return {(m.org, m.namespace) for m in marks}

    async def rescans(self, deadline: float) -> None:
        """Rescan pages over the entries in (org, namespace) order, at least one a pass,
        each a fixed number of statements that saves its progress; a refused org's entries
        are passed over and kept."""
        todo = sorted(
            (k for k in self.state.entries if self.takes(scope_of(k, RESCAN_PREFIX)[0])),
            key=lambda k: scope_of(k, RESCAN_PREFIX),
        )
        once = True
        while todo and (once or time.monotonic() < deadline):
            once = False
            todo = await self._rescan_page(todo)

    def _next_group(self, keys: list[str]) -> tuple[list[str], tuple[str, ...] | None]:
        """The entries the next rescan page reads, and the identity they were read to: the
        first alone when its read has started, else it and the next entries not started, up
        to `batch` of them and as many as one parameter carries, read as one range."""
        after = rescan_after(self.state.entries[keys[0]])
        if after is not None:
            return keys[:1], after
        group = []
        for key in keys[: self.batch]:
            if rescan_after(self.state.entries[key]) is not None:
                break
            group.append(key)
        return group[: len(fitting([scope_of(k, RESCAN_PREFIX) for k in group]))], None

    async def _rescan_page(self, keys: list[str]) -> list[str]:
        """Read up to `batch` identities, in identity order, of the next entries of `keys`
        (`_next_group`), from where they were read to, in a fixed number of statements; link
        them, then delete each entry read to its end and note where the page stopped in the
        entries that hold its last identity. Returns the entries still to read."""
        group, after = self._next_group(keys)
        scopes = [scope_of(k, RESCAN_PREFIX) for k in group]
        with sequential_reads():  # sees every row published before the watermarks
            idents, heads = await store.rescan_page(
                scopes, after, self.batch, code.code_namespaces()
            )
        if idents:
            await code_links.link_identities(idents, heads, self.result, refused=self.refused)
        # a full page stopped at its last identity: the ranges before it are read
        last = idents[-1] if len(idents) == self.batch else None
        done: set[str] = set()
        reached: dict[str, str] = {}
        for k, s in zip(group, scopes, strict=True):
            if last is None or _before(s, last):
                done.add(k)
            elif _holds(s, last):
                reached[k] = rescan_value(last)
        await self.state.write_entries(reached)
        if done:
            await self.state.delete(done)
        return [k for k in keys if k not in done]

    def report(self) -> None:
        """The pass's outcome: how many revisions it read, the namespaces it left behind
        and how old their first unread revisions may be, and the ranges still to rescan.
        A namespace no page has read yet has no time to report (`at` 0). A pass that left a
        namespace behind marks itself behind."""
        ats = [self.state.cursor(s).at for s in self.behind]
        oldest = min((at for at in ats if at), default=None)
        self.result.revisions = {
            "read": self.read,
            "behind": len(self.behind),
            "unread_since": None
            if oldest is None
            else datetime.fromtimestamp(oldest, UTC).isoformat(),
            "rescans": len(self.state.entries),
        }
        if self.behind:
            pass_context.mark_behind()


def _before(scope: Scope, ident: Sequence[str]) -> bool:
    """Whether the range of `scope` (namespace '' for its whole org) ends before `ident`."""
    org, ns = scope
    return org < ident[0] if not ns else (org, ns) < (ident[0], ident[1])


def _holds(scope: Scope, ident: Sequence[str]) -> bool:
    """Whether `ident` lies in the range of `scope`."""
    org, ns = scope
    return org == ident[0] and ns in ("", ident[1])
