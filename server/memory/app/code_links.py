"""Code-linked memories: link a memory to the symbols and files it names. Following the
links as the code changes is `code_link_recheck`; serving them, `code_link_reads`.

A memory is linked against the trunk code namespace of the repository its `repo:` tag
names, or of the code namespace it is written in (the team's file rules). Whether a
definition is there, and its fingerprint, is what tree-sitter finds in the file at the
repository's indexed head in the bare mirror; the index only proposes candidates. The
rules are `server.code.domain.anchor`.

A memory whose repository cannot be read yet waits behind a `*` marker, and the queue
moves on. A raw tool observation is the session's record, not a lesson about the code
its output quotes: it is never linked.
"""

from __future__ import annotations

import asyncio
import time
from collections import defaultdict
from collections.abc import AsyncIterator, Collection, Mapping, Sequence
from contextlib import AbstractAsyncContextManager, AsyncExitStack, asynccontextmanager
from dataclasses import dataclass, field, replace
from typing import Any

from server.code.app import memory_links as code
from server.code.app.anchor_reads import RepoReads
from server.code.domain.anchor import (
    Definition,
    Mention,
    bare_name,
    cited_fingerprint,
    cited_names,
    mentions,
    names_symbol,
    resolve,
)
from server.code.domain.anchor_rows import FileRead
from server.code.domain.declaration import fingerprint_version
from server.code.domain.index.state import StateEntry
from server.core import org_registry, pg
from server.core.background import bounded_gather
from server.core.ch import sequential_reads
from server.core.leases import Lease
from server.memory.app import code_link_pass as link_pass
from server.memory.app import event_refs
from server.memory.app.code_link_reads import (
    SERVED,
    code_namespace_for,
    inputs_now,
    memory_inputs,
)
from server.memory.domain import fix_record, session_change
from server.memory.domain.code_link_keys import IDENTITY, QueuePosition
from server.memory.store import code_links as store
from server.memory.store import event_refs as refs_store
from server.memory.store.code_links import LinkRow
from server.memory.store.key_write_lock import LeaseBusy
from server.settings import settings

# names and links read of one memory at most
_MAX_MENTIONS = 64
_MAX_LINKS = 32
# the name of a link that waits for its repository's first index
AWAITING_INDEX = "*"


async def link_queued(
    after: QueuePosition | None,
    limit: int,
    result: link_pass.PassResult,
    *,
    refused: Collection[str],
) -> QueuePosition | None:
    """Link the memories queued after `after`: a new or rewritten memory gets the links
    its text and files name; a deleted or no longer served one, and a raw tool
    observation, loses them. Returns the cursor: the last position read, or the read's
    cutoff when nothing was queued."""
    heads, positions, cutoff = await store.queued_memories(
        after, limit, code.code_namespaces(), lag_s=int(settings.memory_code_links_settle_seconds)
    )
    if not positions:
        return cutoff
    result.queued += len(positions)
    await link_memories(heads, result, refused=refused)
    return positions[-1]


async def link_memories(
    heads: list[dict[str, Any]], result: link_pass.PassResult, *, refused: Collection[str]
) -> None:
    """Link these memory heads, org by org, and keep the PRs and issues their text names
    (`event_refs`). An org that is not active on this cell (in `refused`, the pass's
    `org_registry.work_refused`) is passed over: its memories are linked again by a later
    write or the backfill. Under Postgres the heads of every org go as one page
    (`link_page`)."""
    if pg.enabled():
        taken = [h for h in heads if org_registry.takes_work(str(h["org"]), refused)]
        await link_page(await may_name_code(taken), result)
        return
    by_org: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for r in heads:
        by_org[str(r["org"])].append(r)
    for org, org_rows in by_org.items():
        if org_registry.takes_work(org, refused):
            await _link_org(org, org_rows, result)
            await event_refs.extract_org(org, org_rows, result)


async def backfill(
    after: tuple[str, ...] | None,
    limit: int,
    result: link_pass.PassResult,
    *,
    refused: Collection[str],
) -> tuple[str, ...] | None:
    """Link a page of the memories the queue did not deliver (the first pass, or a worker
    that fell behind the queue's TTL), and drop the links of memories no longer stored.
    Returns where the next page starts; None when the scan is done."""
    idents, heads = await store.backfill_page(after, limit, code.code_namespaces())
    await link_identities(idents, heads, result, refused=refused)
    return idents[-1] if len(idents) == limit else None


async def link_identities(
    idents: Sequence[tuple[str, ...]],
    heads: list[dict[str, Any]],
    result: link_pass.PassResult,
    *,
    refused: Collection[str],
) -> None:
    """Link the `heads` a page of identities (`idents`) read, and drop the links of the
    identities no longer stored."""
    stored = {tuple(str(h[c]) for c in IDENTITY) for h in heads}
    gone = await store.for_identities([i for i in idents if i not in stored])
    await store.insert(store.tombstones(gone))
    result.unlinked += len(gone)
    await link_memories(heads, result, refused=refused)


async def _link_org(
    org: str, rows: list[dict[str, Any]], result: link_pass.PassResult, *, rereads: int = 2
) -> None:
    """Link one org's memories, parking those of an unreadable repository behind the `*`
    marker; relink, up to `rereads` times, the ones rewritten while they were linked."""
    existing: dict[str, list[LinkRow]] = defaultdict(list)
    for a in await store.for_memories(org, [r["mid"] for r in rows]):
        existing[a["memory_id"]].append(a)
    todo, stale = _sort_out(org, rows, existing)
    out = store.tombstones(stale)
    result.unlinked += len(stale)
    linked: list[str] = []
    for cns, memories in todo.items():
        waiting, made = await _link_repository(org, cns, memories, existing, result)
        out += waiting
        linked += made
    await store.insert(out)
    if linked and rereads:
        read = {r["mid"]: r["inputs"] for memories in todo.values() for r in memories}
        await _relink_rewritten(org, linked, read, result, rereads - 1)


def _sort_out(
    org: str, rows: list[dict[str, Any]], existing: Mapping[str, list[LinkRow]]
) -> tuple[dict[str, list[dict[str, Any]]], list[LinkRow]]:
    """Of one org's memories, whose live links `existing` holds by memory id: those to
    link, by code namespace, each with its inputs hash; and the links that no longer
    hold."""
    todo: dict[str, list[dict[str, Any]]] = defaultdict(list)
    stale: list[LinkRow] = []
    for r in rows:
        links = existing.get(r["mid"], [])
        if r.get("tombstoned_at") is not None or link_pass.is_observation(r):
            # tombstoned with the pass's other links; the sweep deletes them a page at a time
            stale.extend(links)
            continue
        tags = [str(t) for t in r.get("tags") or []]
        cns = code_namespace_for(org, str(r["namespace"]), tags)
        if not cns and links and _names_a_repository(r, tags, links):
            continue  # a repository this host does not know: its links stay as last made
        r["inputs"] = memory_inputs(r, cns)
        served = r["status"] in SERVED
        if served and links and all(a["inputs_hash"] == r["inputs"] for a in links):
            continue  # a status or usage write: the links still hold
        names_code = bool(r.get("files")) or bool(mentions(link_pass.text_of(r["value"])))
        if cns and names_code and served:
            todo[cns].append(r)
        else:
            stale.extend(links)
    return todo, stale


@dataclass
class _Built:
    """One repository's links of a set of memories, built at its indexed head and not yet
    inserted: the `*` markers of those that must wait, the memories linked and their rows
    (`made` links, and the tombstones of the `gone` ones that no longer hold)."""

    org: str
    cns: str
    waiting: list[LinkRow]
    memories: list[dict[str, Any]] = field(default_factory=list)
    rows: list[LinkRow] = field(default_factory=list)
    made: int = 0
    gone: int = 0

    def parked(self) -> list[LinkRow]:
        """Every memory behind its marker: the rows a recheck ahead of them leaves."""
        return self.waiting + [_awaiting(r, self.cns) for r in self.memories]


async def _build(
    org: str,
    cns: str,
    memories: list[dict[str, Any]],
    existing: dict[str, list[LinkRow]],
    result: link_pass.PassResult,
    head: str | None = None,
) -> _Built:
    """One repository's links of `memories`, at `head` (read here unless given). On a host
    without the repository's mirror they all wait behind the marker, for a pass on a host
    that has it, and `result` names the repository and why: no failure of the pass."""
    if gap := await code.mirror_gap(org, cns):
        result.skip(f"link {org}/{cns}", gap)
        return _Built(org, cns, [_awaiting(r, cns) for r in memories])
    files = link_pass.repo_reads(org, cns)
    try:
        made, gone, unparsed = await link_each(org, cns, memories, existing, files, head)
    except Exception as e:  # noqa: BLE001 — one repository's failure never stops the pass
        result.failed(f"link {org}/{cns}: {e}", e, f"{cns}:link")
        return _Built(org, cns, [_awaiting(r, cns) for r in memories])
    waiting = [_awaiting(r, cns) for r, _ in unparsed]
    if unparsed:
        paths = ", ".join(sorted({path for _, path in unparsed}))
        result.errors.append(f"link {org}/{cns}: did not parse: {paths}")
        parked = {r["mid"] for r, _ in unparsed}
        memories = [r for r in memories if r["mid"] not in parked]
    return _Built(org, cns, waiting, memories, made + store.tombstones(gone), len(made), len(gone))


async def _link_repository(
    org: str,
    cns: str,
    memories: list[dict[str, Any]],
    existing: dict[str, list[LinkRow]],
    result: link_pass.PassResult,
) -> tuple[list[LinkRow], list[str]]:
    """Link one repository's `memories` (`_build`): the `*` markers of those that must
    wait, and the ids of those linked."""
    built = await _build(org, cns, memories, existing, result)
    if not await _insert_at_head(org, cns, built.rows):
        # its pending scan, under the lease, links them at its own head
        link_pass.log.debug("link %s/%s: a recheck is ahead of these links", org, cns)
        return built.parked(), []
    _count(built, result)
    return built.waiting, [r["mid"] for r in built.memories]


def _count(built: _Built, result: link_pass.PassResult) -> None:
    result.linked += built.made
    result.unlinked += built.gone


def _built_at(inserted: Sequence[LinkRow]) -> set[str]:
    """The heads `inserted` links were built at: none for markers and tombstones alone,
    which go in under no lease."""
    return {
        r["checked_commit"]
        for r in inserted
        if r["path"] and r["state"] != "pending" and r["tombstoned_at"] is None
    }


async def _insert_at_head(org: str, cns: str, inserted: list[LinkRow]) -> bool:
    """Insert one repository's `inserted` links under its recheck lease, if its indexed
    head is still the one they were built at. False, nothing inserted, when a pass holds
    the lease or checked a later head: it never saw these links, and the caller leaves
    them to its pending scan. A pass that starts after the insert reads them
    (docs/architecture/code-index-architecture.md)."""
    built = _built_at(inserted)
    if not built:
        if inserted:
            await store.insert(inserted)
        return True
    try:
        async with link_pass.repository_locks.lease(link_pass.lock_name(org, cns)):
            with sequential_reads():
                now = await code.indexed_head(org, cns)
            if built != {now}:
                return False
            await store.insert(inserted)
    except LeaseBusy:
        return False
    return True


async def _relink_rewritten(
    org: str, linked: list[str], read: dict[str, str], result: link_pass.PassResult, rereads: int
) -> None:
    """Relink those of `linked` rewritten since they were read with inputs `read`: a
    writer of the newer value may have linked it before this one replaced its links."""
    heads = await store.memory_heads(org, linked)
    newer = [h for h in heads if inputs_now(org, h) != read.get(h["mid"])]
    if newer:
        await _link_org(org, newer, result, rereads=rereads)


@dataclass(frozen=True)
class HeadsToLink:
    """`may_name_code`'s answer: the heads kept, and the live links and PR and issue refs
    of the memories they hold."""

    heads: list[dict[str, Any]]
    links: list[LinkRow]
    refs: list[dict[str, Any]]


async def may_name_code(heads: list[dict[str, Any]]) -> HeadsToLink:
    """Of these heads, of any number of orgs, those that may name code, with their live
    links and refs: the queue read's filter (`store._heads`) on Postgres heads. A head is
    kept when it is tagged `repo:`, written in a code namespace, or holds a link or a ref
    (it loses them once it names no repository). One read of the links and one of the
    refs, whatever the number of orgs."""
    links = await store.for_memories_in([(str(h["org"]), str(h["mid"])) for h in heads])
    refs = await refs_store.refs_for_memories_in(
        [(str(h["org"]), str(h["namespace"]), str(h["mid"])) for h in heads]
    )
    held = {tuple(str(row[c]) for c in IDENTITY) for row in [*links, *refs]}
    code_namespaces = set(code.code_namespaces())
    kept = [
        h
        for h in heads
        if any(str(t).startswith("repo:") for t in h.get("tags") or [])
        or str(h["namespace"]) in code_namespaces
        or tuple(str(h[c]) for c in IDENTITY) in held
    ]
    return HeadsToLink(kept, links, refs)


async def link_page(page: HeadsToLink, result: link_pass.PassResult) -> None:
    """Under Postgres, link a page of heads of any number of orgs (`may_name_code`'s) and
    keep their refs. Each (org, repository) is linked as `_link_org` links it, at most
    `memory_code_links_repository_concurrency` at once, and its rows go in under its lease
    while its indexed head is the one they were built at."""
    await _link_page(page.heads, page.links, result, rereads=2)
    await event_refs.extract_page(page.heads, page.refs, result)


async def _link_page(
    heads: list[dict[str, Any]],
    links: list[LinkRow],
    result: link_pass.PassResult,
    *,
    rereads: int,
) -> None:
    """The links of `link_page`, given the live `links` of the heads' memories; relink, up
    to `rereads` times, the memories rewritten while they were linked."""
    existing: dict[str, dict[str, list[LinkRow]]] = defaultdict(lambda: defaultdict(list))
    for a in links:
        existing[a["org"]][a["memory_id"]].append(a)
    by_org: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for h in heads:
        by_org[str(h["org"])].append(h)
    tombstones: list[LinkRow] = []
    todo: dict[tuple[str, str], list[dict[str, Any]]] = {}
    for org, rows in by_org.items():
        org_todo, stale = _sort_out(org, rows, existing[org])
        tombstones += store.tombstones(stale)
        result.unlinked += len(stale)
        todo |= {(org, cns): memories for cns, memories in org_todo.items()}
    states = await code.index_states(list(todo), ["git_head"]) if todo else {}
    # the first failure outside `_build`'s own catch stops the other builds
    built = await bounded_gather(
        int(settings.memory_code_links_repository_concurrency),
        (
            _build(org, cns, memories, existing[org], result, _head(states, org, cns))
            for (org, cns), memories in todo.items()
        ),
    )
    linked = await _insert_page(built, tombstones, result)
    if linked and rereads:
        read = {(org, r["mid"]): r["inputs"] for (org, _), ms in todo.items() for r in ms}
        await _relink_page(linked, read, result, rereads - 1)


async def _insert_page(
    built: list[_Built], tombstones: list[LinkRow], result: link_pass.PassResult
) -> list[dict[str, Any]]:
    """Insert `tombstones` and the rows of each of `built` in one statement. Rows built at a
    head go in under their repository's lease (`_leases`), held until the insert ends, while
    one sequential read finds that head still indexed; the memories of a repository whose
    lease is busy or whose head moved wait behind the marker for its pending scan, as
    `_insert_at_head` leaves them. Returns the memories linked."""
    at = {(b.org, b.cns): _built_at(b.rows) for b in built}
    rows = list(tombstones)
    linked: list[dict[str, Any]] = []
    async with _leases([pair for pair, heads in at.items() if heads]) as held:
        now: dict[tuple[str, str], dict[str, StateEntry]] = {}
        if held:
            with sequential_reads():
                now = await code.index_states(sorted(held), ["git_head"])
        for b in built:
            pair = (b.org, b.cns)
            landed = not at[pair] or (pair in held and at[pair] == {_head(now, *pair)})
            if not landed:
                link_pass.log.debug("link %s/%s: a recheck is ahead of these links", *pair)
                rows += b.parked()
                continue
            rows += b.waiting + b.rows
            _count(b, result)
            linked += b.memories
        await store.insert(rows)
    return linked


def _head(states: Mapping[tuple[str, str], Mapping[str, StateEntry]], org: str, cns: str) -> str:
    """The indexed head of (`org`, `cns`) in an `index_states` read; '' before its first."""
    return str(states.get((org, cns), {}).get("git_head", {}).get("value") or "")


@asynccontextmanager
async def _leases(repositories: list[tuple[str, str]]) -> AsyncIterator[set[tuple[str, str]]]:
    """Hold the lease of each of these (org, repository) pairs for the block, and yield the
    pairs held: a busy one is left out. At most `memory_code_links_repository_concurrency`
    are taken at once. Each is renewed from the block's task, so that losing one cancels the
    block (LeaseLost). An error other than a busy lease is raised once every lease taken is
    released."""
    taken: dict[tuple[str, str], Lease] = {}

    async def take(org: str, cns: str) -> None:
        taken[(org, cns)] = await link_pass.repository_locks.take(link_pass.lock_name(org, cns))

    async with AsyncExitStack() as stack:
        try:
            outcomes = await bounded_gather(
                int(settings.memory_code_links_repository_concurrency),
                (take(org, cns) for org, cns in repositories),
                return_exceptions=True,
            )
        finally:
            # entered even when the takes are cancelled, so that the stack releases each
            for lease in taken.values():
                await stack.enter_async_context(lease.renewed())
        for e in outcomes:
            if isinstance(e, BaseException) and not isinstance(e, LeaseBusy):
                raise e
        yield set(taken)


async def _relink_page(
    linked: list[dict[str, Any]],
    read: dict[tuple[str, str], str],
    result: link_pass.PassResult,
    rereads: int,
) -> None:
    """`_relink_rewritten` for the memories of every org a page linked: one read of their
    heads, and the rewritten ones linked again as a smaller page."""
    heads = await store.memory_heads_in(
        [(str(m["org"]), str(m["namespace"]), str(m["mid"])) for m in linked]
    )
    newer = [h for h in heads if inputs_now(h["org"], h) != read.get((h["org"], h["mid"]))]
    if newer:
        links = await store.for_memories_in([(str(h["org"]), str(h["mid"])) for h in newer])
        await _link_page(newer, links, result, rereads=rereads)


def _names_a_repository(memory: dict[str, Any], tags: list[str], links: list[LinkRow]) -> bool:
    """Whether `memory` still names a repository: a `repo:` tag, or written in the code
    namespace its links are in."""
    in_code = any(a["code_namespace"] == memory["namespace"] for a in links)
    return in_code or any(t.startswith("repo:") for t in tags)


async def link_each(
    org: str,
    cns: str,
    memories: list[dict[str, Any]],
    existing: dict[str, list[LinkRow]],
    files: RepoReads,
    head: str | None = None,
) -> tuple[list[LinkRow], list[LinkRow], list[tuple[dict[str, Any], str]]]:
    """`_link` at `head` (the indexed head, read here unless given), and the memories it
    could not link, each with the file it names that does not parse; the others are
    linked all the same."""
    if head is None:
        head = await code.indexed_head(org, cns)  # one head for the batch, as its insert checks
    try:
        return *await _link(org, cns, memories, existing, files, head), []
    except code.ParseFailed:
        pass
    rows: list[LinkRow] = []
    gone: list[LinkRow] = []
    unparsed: list[tuple[dict[str, Any], str]] = []
    for m in memories:
        try:
            made, dropped = await _link(org, cns, [m], existing, files, head)
        except code.ParseFailed as e:
            unparsed.append((m, e.path))
            continue
        rows += made
        gone += dropped
    return rows, gone, unparsed


async def _link(
    org: str,
    cns: str,
    memories: list[dict[str, Any]],
    existing: dict[str, list[LinkRow]],
    files: RepoReads,
    head: str | None = None,
) -> tuple[list[LinkRow], list[LinkRow]]:
    """The link rows of `memories` (one repository's) at its indexed head, and their
    existing links that no longer hold. Before the repository's first index each memory
    gets a `*` marker instead, resolved once the index exists."""
    head = await code.indexed_head(org, cns) if head is None else head
    if not head:
        markers = [_awaiting(r, cns) for r in memories]
        old = [a for r in memories for a in existing.get(r["mid"], [])]
        return markers, [a for a in old if a["qualified_name"] != AWAITING_INDEX]
    named = await asyncio.to_thread(_memory_mentions, memories)
    # a word of the prose links only inside the memory's files
    names = sorted(
        {
            bare_name(m.name)
            for r in memories
            for m in named[r["mid"]]
            if not m.in_prose or r.get("files")
        }
    )
    found = await code.candidates(org, cns, names=names) if names else []
    by_name: dict[str, list[Definition]] = defaultdict(list)
    for d in found:
        by_name[d.name].append(d)
    refs = sorted({str(f) for r in memories for f in r.get("files") or []})
    paths = await code.live_paths(org, cns, refs) if refs else {}
    landed = frozenset([r["mid"] for r in memories if await holds_change(org, cns, head, r)])
    # Name matching also runs here when a pending pre-index marker is relinked.
    plans = await asyncio.to_thread(
        _memory_plans, memories, named, by_name, paths, existing, landed
    )
    rows: list[LinkRow] = []
    gone: list[LinkRow] = []
    for r, (links, waiting, complete) in zip(memories, plans, strict=True):
        keep = set()
        cited = cited_names(named[r["mid"]][:_MAX_MENTIONS])
        for d in links:
            here = await at_head(files, head, d, cited)
            if here is None:
                if d.qualified_name:
                    waiting.append(d.qualified_name)  # the index is ahead of the head
                continue
            keep.add((cns, here.path, here.qualified_name))
            rows.append(
                _link_row(r, cns, here.path, here.qualified_name, head, d=here, complete=complete)
            )
        for m in dict.fromkeys(waiting):
            keep.add((cns, "", m))
            rows.append(_link_row(r, cns, "", m, head, state="pending", complete=complete))
        gone.extend(
            a
            for a in existing.get(r["mid"], [])
            if (a["code_namespace"], a["path"], a["qualified_name"]) not in keep
        )
    return rows, gone


def _awaiting(memory: dict[str, Any], cns: str) -> LinkRow:
    """The `*` marker of a memory whose repository is not linked yet."""
    return _link_row(memory, cns, "", AWAITING_INDEX, "", state="pending")


async def at_head(
    files: RepoReads, head: str, d: Definition, cited: Sequence[str] = ()
) -> Definition | None:
    """`d` as the head has it: its first overload, or for a file link the file,
    fingerprinted by its lines that hold one of the `cited` names; None when the head
    has no such definition or file."""
    if d.qualified_name:
        group = await files.defs(head, d.path, d.qualified_name)
        return group[0] if group else None
    file = await files.at(head, d.path)
    if file is None:
        return None
    # matching lines is CPU work: off the loop
    return replace(d, body_hash=await asyncio.to_thread(cited_fingerprint, file.lines, cited))


async def file_links(
    org: str,
    cns: str,
    links: Sequence[tuple[LinkRow, str]],
    head: str,
    files: RepoReads,
) -> list[FileRead | None]:
    """Each of `links` (a link's row and its file's path at `head`) as a file link read
    there; None for a symbol link, and for a file link whose file or memory is gone. A
    name the memory has no link for resolves as when the memory is linked (`_plan`),
    among the index's candidates and the file's own definitions, to a definition the
    file holds at `head`."""
    mine = [(a, path) for a, path in links if not a["qualified_name"] and path]
    if not mine:
        return [None] * len(links)
    memories = {
        h["mid"]: h for h in await store.memory_heads(org, [a["memory_id"] for a, _ in mine])
    }
    # reading names, matching them and the lines that hold them is CPU work: off the loop
    named = await asyncio.to_thread(
        lambda: {
            mid: mentions(link_pass.text_of(h["value"]), cap=_MAX_MENTIONS)
            for mid, h in memories.items()
        }
    )
    names = sorted({bare_name(m.name) for found in named.values() for m in found})
    by_name: dict[str, list[Definition]] = defaultdict(list)
    for d in await code.candidates(org, cns, names=names) if names else []:
        by_name[d.name].append(d)
    read: list[tuple[dict[str, Definition], str] | None] = []
    for a, path in links:
        memory = memories.get(a["memory_id"]) if not a["qualified_name"] else None
        file = await files.at(head, path) if memory and path else None
        if memory is None or file is None:
            read.append(None)
            continue
        # the link followed its file here: it is one of the memory's files, whatever
        # path they name
        refs = [*(str(f) for f in memory.get("files") or []), path]
        read.append(
            await asyncio.to_thread(_file_link, named[a["memory_id"]], by_name, refs, file, path)
        )
    naming = [a["memory_id"] for (a, _), f in zip(links, read, strict=True) if f and f[0]]
    held: dict[str, list[LinkRow]] = defaultdict(list)
    for a in await store.for_memories(org, naming):
        if a["code_namespace"] == cns and a["qualified_name"]:
            held[a["memory_id"]].append(a)
    return [
        _beside(*f, held[a["memory_id"]]) if f else None
        for (a, _), f in zip(links, read, strict=True)
    ]


def _file_link(
    names: list[Mention],
    by_name: dict[str, list[Definition]],
    refs: list[str],
    file: code.FileAt,
    path: str,
) -> tuple[dict[str, Definition], str]:
    """Of a memory naming `names` and the files `refs`, read in `file` at `path`: the
    file's definitions it names, under the name it gives each, and the fingerprint of
    the lines it cites. `by_name` holds the index's candidates under their bare names."""
    named: dict[str, Definition] = {}
    for m in names:
        bare = bare_name(m.name)
        own = [x for x in file.defs if x.name == bare]
        target = resolve(m.name, [*by_name.get(bare, []), *own], refs, in_prose=m.in_prose)
        if target is None or target.path != path:
            continue
        # the file's own, fingerprinted: one only the index has is not at the head
        here = [x for x in own if x.qualified_name == target.qualified_name]
        if here:
            named[m.name] = here[0]
    return named, cited_fingerprint(file.lines, cited_names(names))


def _beside(named: dict[str, Definition], cited: str, held: list[LinkRow]) -> FileRead:
    """The file link of a memory that names the file's definitions `named` and has the
    symbol links `held`. A definition linked already keeps its link, and a name another
    link was made for (it names where that link was written) stays with that link: a
    commit never moves a link to a namesake."""
    at = {(h["path"], h["qualified_name"]) for h in held}
    new: dict[str, Definition] = {}
    for name, d in named.items():
        theirs = any(names_symbol(name, h["anchored_name"], h["anchored_path"]) for h in held)
        if (d.path, d.qualified_name) not in at and not theirs:
            new.setdefault(d.qualified_name, d)
    linked = any((d.path, d.qualified_name) in at for d in named.values())
    return FileRead(cited, replaced=bool(new) or linked, defined=list(new.values()))


async def cited(org: str, memory_ids: Sequence[str]) -> dict[str, list[str]]:
    """The names each of these memories cites in a file it is linked to, by memory id."""
    if not memory_ids:
        return {}
    heads = await store.memory_heads(org, list(memory_ids))
    # reading names is CPU work: off the loop
    return await asyncio.to_thread(
        lambda: {
            h["mid"]: cited_names(mentions(link_pass.text_of(h["value"]), cap=_MAX_MENTIONS))
            for h in heads
        }
    )


def _memory_mentions(memories: list[dict[str, Any]]) -> dict[str, list[Mention]]:
    # A memory with exactly the cap's mentions fits.
    return {
        r["mid"]: mentions(link_pass.text_of(r["value"]), cap=_MAX_MENTIONS + 1) for r in memories
    }


def _memory_plans(
    memories: list[dict[str, Any]],
    named: dict[str, list[Mention]],
    by_name: dict[str, list[Definition]],
    paths: dict[str, str],
    existing: dict[str, list[LinkRow]],
    landed: frozenset[str] = frozenset(),
) -> list[tuple[list[Definition], list[str], bool]]:
    return [
        _plan(
            named[r["mid"]],
            by_name,
            [str(f) for f in r.get("files") or []],
            paths,
            waits=_waits(r, existing.get(r["mid"], []), landed=r["mid"] in landed),
        )
        for r in memories
    ]


def _waits(memory: dict[str, Any], links: list[LinkRow], *, landed: bool = False) -> frozenset[str]:
    """The names of a fix record that wait for trunk to hold the record's change
    (`fix_record.waiting_names`). None once trunk has shown it (`landed`: the head
    holds the record's commit; or `change_shown`): a record rewritten after its change
    landed is linked like any rewritten memory."""
    names = fix_record.waiting_names(memory.get("tags") or [], link_pass.text_of(memory["value"]))
    return frozenset() if landed or change_shown(names, links) else names


def change_shown(names: frozenset[str], links: Sequence[LinkRow]) -> bool:
    """Whether trunk has shown the change of the fix record that held `names` back: one
    of them is linked to a definition among `links`. The change is one event for the
    record, so from then on none of its names waits."""
    linked = [a for a in links if a["path"] and a["qualified_name"]]
    return any(names_symbol(n, a["qualified_name"], a["path"]) for n in names for a in linked)


async def holds_change(org: str, cns: str, head: str, memory: Mapping[str, Any]) -> bool:
    """Whether `head` has in its history the commit that `memory`, a fix record, names
    as the one that holds its session's change (`session_change.commit_of`): what the
    record names is then, at `head`, the code it is about. False for a record that names
    no commit, and when git cannot tell (a commit the mirror does not have: the change
    reached trunk as another commit, or not yet)."""
    tags = memory.get("tags") or []
    if not head or not fix_record.is_fix_record({"tags": tags}):
        return False
    commit = session_change.commit_of(tags)
    return bool(commit) and await code.descends(org, cns, commit, head)


def _plan(
    names: list[Mention],
    by_name: dict[str, list[Definition]],
    files: list[str],
    paths: dict[str, str],
    *,
    waits: frozenset[str] = frozenset(),
) -> tuple[list[Definition], list[str], bool]:
    """(links, pending names, complete) for one memory, from the candidates `by_name`
    holds under their bare names: each name that resolves to one target, each named file
    that holds none of them, the qualified names trunk does not define yet and the
    names in `waits`, which wait whatever trunk defines (`_waits`); `complete` is False
    when the caps cut any of them."""
    found: dict[tuple[str, str], Definition] = {}
    waiting: list[str] = []
    cut = len(names) > _MAX_MENTIONS
    for m in names[:_MAX_MENTIONS]:
        if m.name in waits:
            waiting.append(m.name)
            continue
        same = by_name.get(bare_name(m.name), [])
        d = resolve(m.name, same, files, in_prose=m.in_prose)
        if d is not None:
            found.setdefault((d.path, d.qualified_name), d)
        elif ("::" in m.name or "." in m.name) and not any(
            names_symbol(m.name, x.qualified_name, x.path) for x in same
        ):
            waiting.append(m.name)  # not defined yet; a name defined twice is never linked
    # A file link only where no symbol link is finer: a removed function must not be
    # kept alive by the file it lived in.
    held = {p for p, _ in found}
    for f in files:
        p = paths.get(f)
        if p and p not in held:
            found.setdefault((p, ""), Definition(path=p, qualified_name="", name=""))
    wanted = list(found.values()) + [Definition("", w, "") for w in waiting]
    complete = not cut and len(wanted) <= _MAX_LINKS
    kept = wanted[:_MAX_LINKS]
    return [d for d in kept if d.path], [d.qualified_name for d in kept if not d.path], complete


def _link_row(
    memory: dict[str, Any],
    cns: str,
    path: str,
    qualified_name: str,
    head: str,
    *,
    d: Definition | None = None,
    state: str = "fresh",
    complete: bool = True,
) -> LinkRow:
    start, end = (d.start_line, d.end_line) if d else (0, 0)
    return store.link_row(
        org=str(memory["org"]),
        code_namespace=cns,
        path=path,
        qualified_name=qualified_name,
        namespace=str(memory["namespace"]),
        memory_id=memory["mid"],
        memory_key=str(memory["memory_key"]),
        agent=str(memory["agent"]),
        user_id=str(memory["user_id"]),
        session_id=str(memory["session_id"]),
        inputs_hash=str(memory["inputs"]),
        complete=int(complete),
        body_hash=d.body_hash if d else "",
        checked_hash=d.body_hash if d else "",
        start_line=start,
        end_line=end,
        state=state,
        checked_commit=head,
        anchored_commit=head,
        anchored_path=path,
        anchored_hash=d.body_hash if d else "",
        anchored_name=qualified_name,
        fingerprint_version=fingerprint_version(),
        covered=1,  # inserted under the repository lease, which a recheck pass cannot overlap
    )


async def sweep_unlinkable(
    cursor: dict[str, Any], limit: int, result: link_pass.PassResult, *, table: str = store.TABLE
) -> tuple[dict[str, Any], int]:
    """Drop the rows of unlinkable memories (`store.sweep_page`) in the next page of
    `table`: the link table unless given, or the PR and issue refs. A page a pass, a new
    cycle `memory_code_links_sweep_interval_s` after the last; returns the cursor to store
    and the memories whose rows it dropped."""
    if time.time() - float(cursor.get("done_at", 0)) < settings.memory_code_links_sweep_interval_s:
        return cursor, 0
    after = tuple(cursor.get("after") or ()) or None
    try:
        nxt, dropped = await store.sweep_page(after, limit, table=table)
    except Exception as e:  # noqa: BLE001 — the same page is swept next pass
        result.errors.append(f"sweep {table}: {e}")
        return cursor, 0
    return ({"after": list(nxt)} if nxt else {"done_at": time.time()}), dropped


def queue_lease(*, wait_s: float | None = None) -> AbstractAsyncContextManager[Lease]:
    """The lease on reading the memory queue; LeaseBusy while another host holds it past
    `wait_s`."""
    return link_pass.repository_locks.lease("code_links/queue", wait_s=wait_s)
