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
- `revisions`: the first pass has run.
Only the worker writes them, under its `code_links/queue` lease, which the erasure steps
of the link tables also take.
"""

from __future__ import annotations

import json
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
from server.memory.app import code_link_pass as link_pass
from server.memory.app import code_links
from server.memory.domain.code_link_keys import (
    IDENTITY,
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

NS = code.MEMORY_CURSOR_NS
MARKER = "revisions"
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


def placed(old: SeqCursor, mark: LinkWatermark, target: int, clock: float, limit: int) -> SeqCursor:
    """The cursor of `mark`'s namespace repositioned to `target`, its link watermark or
    below: it lists the parked seqs at or below `target`, those `mark` read and those
    `old` still lists, at most `limit` of them, and stops below the next one past that.
    Its `at` is the commit time of the first revision above it when that is known (the
    first owed one, or the first parked one it could not list), `old`'s when it did not
    move, else `clock`; never later than a listed parked seq's."""
    both = {seq: at for seq, at in (*old.parked, *mark.parked) if seq <= target}
    parked = sorted(both.items())
    if len(parked) > limit:
        target, at = parked[limit][0] - 1, parked[limit][1]
        parked = parked[:limit]
    elif target == old.seq:
        at = old.at
    elif target == mark.watermark and mark.owed_at is not None:
        at = mark.owed_at
    else:
        at = clock  # nothing is owed: every revision above `target` commits after the read
    return SeqCursor(target, min([at, *(a for _, a in parked)]), tuple(parked))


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
) -> None:
    """Link what was committed since the last pass, while `configured` (every repository
    as [org, code namespace]) names one: revision pages while a namespace is behind its
    generation and the clock is before `deadline`, then rescan pages, at least one."""
    state = await _State.read()
    first = MARKER not in state.keys and await store.queue_view_listed()
    if first:
        generations, clock = await _first_pass(batch, state)
    else:
        if MARKER not in state.keys:
            # The view is gone, so a first pass ran: it drops the view only after this.
            await code.set_link_cursor(MARKER, "1", namespace=NS)
        generations, clock = await pg_memory.link_generations()
    links = _Pass(batch, result, refused, generations, clock, state)
    await links.drop_deleted_orgs()
    # on the first pass too: a repository configured after the queue reader's last pass
    await links.new_repositories(configured, json.loads(state.keys.get("repos") or "[]"))
    await links.rewinds()
    await links.pages(deadline)
    await links.rescans(deadline)
    links.report()


async def _first_pass(batch: int, state: _State) -> tuple[dict[Scope, int], float]:
    """Hand over from the queue's reader: each namespace's cursor at its link watermark
    with its parked seqs, and a rescan entry for each namespace the queue holds writes of
    after the reader's cursor, then the marker. A fixed set of statements, whatever the
    number of namespaces; one cut short is run again whole, and skips nothing, since the
    view queues until the marker. Returns the generations and the clock of the read."""
    # one parked seq past a batch: a namespace with more stops below it (`placed`)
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
    await state.write_entries({rescan_key(*scope): rescan_value(None) for scope in named})
    cursors = {}
    for m in marks:
        c = placed(SeqCursor(), m, m.watermark, clock, batch)
        if c != SeqCursor():
            cursors[(m.org, m.namespace)] = c
    await state.write_cursors(cursors)
    await code.set_link_cursor(MARKER, "1", namespace=NS)
    return {(m.org, m.namespace): m.generation for m in marks}, clock


async def rewind_after_restore() -> int:
    """After a Postgres restore, with every worker stopped (`loom reconcile`): delete each
    cursor above its namespace's restored generation, its namespace's rescan entry written
    first. A later commit would reuse the seqs above the restored generation, which such
    a cursor would pass unread; the rescan relinks, or unlinks, the rows ClickHouse holds
    of revisions the restore lost. A cursor at or below its generation read only what the
    restore kept, and stays, as does the marker. Returns how many cursors it deleted."""
    with sequential_reads():
        keys = await code.worker_cursors(SEQ_PREFIX, namespace=NS)
    generations, _ = await pg_memory.link_generations()
    over = [
        k
        for k, v in keys.items()
        if SeqCursor.from_json(v).seq > generations.get(scope_of(k, SEQ_PREFIX), 0)
    ]
    if over:
        entries = {rescan_key(*scope_of(k, SEQ_PREFIX)): rescan_value(None) for k in over}
        await code.write_worker_cursors(entries, namespace=NS)
        await code.delete_worker_cursors(over, namespace=NS)
    return len(over)


class _Pass:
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
        listing its parked seqs. A memory of no other org can name the repository."""
        known = {tuple(r) for r in seen}
        orgs = {r[0] for r in configured if tuple(r) not in known}
        if not orgs:
            return
        await self.state.write_entries({rescan_key(org): rescan_value(None) for org in orgs})
        scopes = [s for s in self.state.cursors if s[0] in orgs and s in self.generations]
        cursors = {}
        for m in await self._marks(scopes):
            old = self.state.cursor((m.org, m.namespace))
            target = min(old.seq, m.watermark)
            cursors[(m.org, m.namespace)] = placed(old, m, target, self.clock, self.batch)
        await self.state.write_cursors(cursors)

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
        await self.state.write_cursors(
            {
                (m.org, m.namespace): placed(
                    self.state.cursor((m.org, m.namespace)),
                    m,
                    m.watermark,
                    self.clock,
                    self.batch,
                )
                for m in marks
            }
        )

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
        shares = [
            LinkShare(
                org,
                ns,
                (c := self.state.cursor((org, ns))).seq,
                self.generations[(org, ns)],
                share,
                tuple(seq for seq, _ in c.parked),
            )
            for org, ns in scopes
        ]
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
        """Rescan pages over the entries in key order, at least one a pass; a refused
        org's entries are passed over and kept."""
        todo = sorted(k for k in self.state.entries if self.takes(scope_of(k, RESCAN_PREFIX)[0]))
        once = True
        while todo and (once or time.monotonic() < deadline):
            once = False
            todo = await self._rescan_page(todo)

    async def _rescan_page(self, keys: list[str]) -> list[str]:
        """Read up to `batch` identities of the entries `keys` names, in their order, each
        from where it was read to; link them, then delete each entry read to its end and
        note how far the last one got. Returns the entries still to read."""
        room = self.batch
        idents: list[tuple[str, ...]] = []
        # by identity: an org's range and one of its namespaces' may overlap
        heads: dict[tuple[str, ...], dict[str, Any]] = {}
        done: list[str] = []
        reached: dict[str, str] = {}
        for key in keys:
            if room <= 0:
                break
            org, ns = scope_of(key, RESCAN_PREFIX)
            after = rescan_after(self.state.entries[key])
            with sequential_reads():  # sees every row published before the watermarks
                got, found = await store.rescan_page(org, ns, after, room, code.code_namespaces())
            idents += got
            heads |= {tuple(str(h[c]) for c in IDENTITY): h for h in found}
            room -= len(got)
            if room > 0:
                done.append(key)
            else:
                reached[key] = rescan_value(got[-1])
        await code_links.link_identities(
            idents, list(heads.values()), self.result, refused=self.refused
        )
        await self.state.write_entries(reached)
        if done:
            await self.state.delete(done)
        return [k for k in keys if k not in done]

    def report(self) -> None:
        """The pass's outcome: how many revisions it read, the namespaces it left behind
        and how old their first unread revisions may be, and the ranges still to rescan.
        A pass that left a namespace behind marks itself behind."""
        oldest = min((self.state.cursor(s).at for s in self.behind), default=None)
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
