"""The refs leg of the code-link pass: the PRs, issues and branches each memory's text
names, kept current with that text in loom.memory_event_refs
(docs/architecture/memory-architecture.md, "Memories made stale by an event").

`code_links.link_memories` hands every memory it links to `extract_org` too, so refs ride
the link worker's queue and its backfill. `event_backfill` reads every memory that may
name code once per `CUE_VERSION`, and an hour after it finishes re-reads the queue once
for the writes an older build's pass consumed while both served. Nothing here reads the
PR-history mirror: a read joins the refs to it when it serves them, so a ref is stored
before its item is mirrored and needs no retry.
"""

from __future__ import annotations

import time
from collections import defaultdict
from collections.abc import Collection, Mapping
from dataclasses import dataclass, replace
from datetime import datetime
from typing import Any, cast

from server.code.app import memory_links as code
from server.code.app.anchor_reads import Cursor
from server.code.domain.index.remote import repo_tag
from server.code.domain.index.repos import derived_once, repo_for_namespace
from server.core import org_registry, pg
from server.core.ch import query_tag
from server.core.hashing import hash_text
from server.memory.app import code_link_pass as link_pass
from server.memory.app.code_link_reads import code_namespace_for, memory_inputs
from server.memory.domain.code_link_keys import QueuePosition
from server.memory.domain.event_refs import CUE_VERSION, Found, extract
from server.memory.domain.procedural_contract import PROCEDURAL_TYPE
from server.memory.domain.temporal_sql import SERVED_STATUSES
from server.memory.store import code_links as link_store
from server.memory.store import event_refs as store
from server.settings import settings

# The event backfill's pages a pass, each of LOOM_MEMORY_CODE_LINKS_BATCH rows.
_BACKFILL_PAGES = 10
# not a setting: the pages and the batch set the pace; this cuts a slow pass short
_BACKFILL_S = 10.0
# How long after the backfill finishes the one queue catch-up starts, and how far past
# that finish it reads.
_CATCH_UP_AFTER_S = 3600  # not a setting: the table's rolling-upgrade rule states the hour
_QUERY_TAG = "worker.memory_code_links.event_refs"


@dataclass(frozen=True)
class EventBackfill:
    """The event backfill's cursor: the scan of every memory that may name code, `after`
    the last identity read until `done`, under the cue rules of `cue_version`. Once done,
    `catch_up` is the queue position the one re-read of the queue got to, until
    `caught_up`."""

    after: tuple[str, ...] | None = None
    done: bool = False
    cue_version: int = 0
    started_at: int = 0  # ns
    done_at: int = 0  # ns
    catch_up: QueuePosition | None = None
    caught_up: bool = False

    @classmethod
    def from_json(cls, raw: dict[str, Any]) -> EventBackfill:
        after, catch_up = raw.get("after"), raw.get("catch_up")
        return cls(
            after=tuple(after) if after else None,
            done=bool(raw.get("done")),
            cue_version=int(raw.get("cue_version") or 0),
            started_at=int(raw.get("started_at") or 0),
            done_at=int(raw.get("done_at") or 0),
            catch_up=cast(QueuePosition, tuple(catch_up)) if catch_up else None,
            caught_up=bool(raw.get("caught_up")),
        )

    def to_json(self) -> dict[str, Any]:
        out: dict[str, Any] = {
            "done": self.done,
            "cue_version": self.cue_version,
            "started_at": self.started_at,
            "done_at": self.done_at,
            "caught_up": self.caught_up,
        }
        if self.after:
            out["after"] = list(self.after)
        if self.catch_up:
            out["catch_up"] = list(self.catch_up)
        return out

    def read_to(self, nxt: tuple[str, ...] | None) -> EventBackfill:
        """Past one more page: `nxt` is the next page's start, None at the end."""
        if nxt is not None:
            return replace(self, after=nxt)
        return replace(self, after=None, done=True, done_at=time.time_ns())


async def extract_memories(
    heads: list[dict[str, Any]], result: link_pass.PassResult, *, refused: Collection[str]
) -> None:
    """Keep the refs of these memory heads current, org by org. An org that is not active
    on this cell (in `refused`) is passed over: a later write or backfill reads it. Under
    Postgres the heads of every org go as one page (`extract_page`)."""
    if pg.enabled():
        taken = [h for h in heads if org_registry.takes_work(str(h["org"]), refused)]
        keys = [(str(h["org"]), str(h["namespace"]), str(h["mid"])) for h in taken]
        await extract_page(taken, await store.refs_for_memories_in(keys), result)
        return
    by_org: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for h in heads:
        by_org[str(h["org"])].append(h)
    for org, org_heads in by_org.items():
        if org_registry.takes_work(org, refused):
            await extract_org(org, org_heads, result)


@dataclass(frozen=True)
class _Plan:
    """What one memory's new refs are made of."""

    head: dict[str, Any]
    inputs: str  # the inputs hash the refs carry
    written: datetime | None  # when its text was first written, if its old refs know
    refs: dict[tuple[str, str], Found]  # (code namespace, ref) -> what the text says of it
    old: list[dict[str, Any]]  # its live refs before this pass


async def extract_org(org: str, heads: list[dict[str, Any]], result: link_pass.PassResult) -> None:
    """Keep the refs of one org's memory `heads` current with their text: new text gets
    the refs it names, a ref it no longer names is tombstoned, and a memory that is
    deleted, not served, a raw tool observation or a procedure loses its refs. Refs that
    are what the text names now, made from the same inputs under the same cue rules, are
    left alone, and so are refs a newer build wrote."""
    with query_tag(_QUERY_TAG):
        keys = [(str(h["namespace"]), str(h["mid"])) for h in heads]
        existing: dict[str, list[dict[str, Any]]] = defaultdict(list)
        for r in await store.refs_for_memories(org, keys):
            existing[r["memory_id"]].append(r)
        out, plans, unknown_written = _plan_org(org, heads, existing)
        firsts = await store.first_written(org, unknown_written) if unknown_written else {}
        out += _planned_rows(org, plans, firsts, unknown_written, result)
        await store.insert(out)


async def extract_page(
    heads: list[dict[str, Any]], refs: list[dict[str, Any]], result: link_pass.PassResult
) -> None:
    """`extract_org` over the heads of many orgs, given their live `refs`: one history read
    and one insert for the page, whatever the number of orgs."""
    with query_tag(_QUERY_TAG):
        existing: dict[str, dict[str, list[dict[str, Any]]]] = defaultdict(
            lambda: defaultdict(list)
        )
        for r in refs:
            existing[str(r["org"])][r["memory_id"]].append(r)
        by_org: dict[str, list[dict[str, Any]]] = defaultdict(list)
        for h in heads:
            by_org[str(h["org"])].append(h)
        out: list[dict[str, Any]] = []
        planned = []
        for org, org_heads in by_org.items():
            dropped, plans, unknown_written = _plan_org(org, org_heads, existing[org])
            out += dropped
            planned.append((org, plans, unknown_written))
        unknown = [h for _, _, hs in planned for h in hs]
        firsts = await store.first_written_in(unknown) if unknown else {}
        for org, plans, unknown_written in planned:
            out += _planned_rows(org, plans, firsts.get(org, {}), unknown_written, result)
        await store.insert(out)


def _plan_org(
    org: str, heads: list[dict[str, Any]], existing: Mapping[str, list[dict[str, Any]]]
) -> tuple[list[dict[str, Any]], list[_Plan], list[dict[str, Any]]]:
    """For one org's `heads`, whose live refs `existing` holds by memory id: the
    tombstones of the refs of memories that lose them, the plans of the memories whose
    refs change, and the heads whose text's first write the history must date."""
    out: list[dict[str, Any]] = []
    plans: list[_Plan] = []
    unknown_written: list[dict[str, Any]] = []
    with derived_once():  # each head asks for its trunk
        for h in heads:
            old = existing.get(str(h["mid"]), [])
            if not _reads_text(h):
                out += store.ref_tombstones(old)
                continue
            tags = [str(t) for t in h.get("tags") or ()]
            cns = code_namespace_for(org, str(h["namespace"]), tags)
            tag = "" if cns else next((t for t in tags if t.startswith("repo:")), "")
            if not cns and not tag:
                out += store.ref_tombstones(old)  # no longer of any repository
                continue
            if any(int(o["cue_version"]) > CUE_VERSION for o in old):
                continue  # a newer build's refs, under its own rules
            inputs = memory_inputs(h, cns or tag)
            refs = _resolve(org, cns, tag, extract(link_pass.text_of(h["value"])))
            if _still_hold(old, inputs, refs):
                continue  # a pin, a usage write or a served status: the refs hold
            written = next((o["written_at"] for o in old if o["inputs_hash"] == inputs), None)
            plans.append(_Plan(h, inputs, written, refs, old))
            if written is None and cns and refs:
                unknown_written.append(h)
    return out, plans, unknown_written


def _planned_rows(
    org: str,
    plans: list[_Plan],
    firsts: dict[tuple[str, str], datetime],
    unknown_written: list[dict[str, Any]],
    result: link_pass.PassResult,
) -> list[dict[str, Any]]:
    """The ref rows of `plans`, each dated by its old refs, the history read `firsts` of
    the `unknown_written` heads, or its head."""
    asked = {str(h["mid"]) for h in unknown_written}
    out: list[dict[str, Any]] = []
    for plan in plans:
        written = _written_at(plan, firsts, asked, result) if plan.refs else None
        out += _rows(org, plan, written)
        result.event_refs += len(plan.refs)
    return out


def _reads_text(head: Mapping[str, Any]) -> bool:
    """Whether the leg reads refs from this memory: a served one that is no raw tool
    observation and no procedure (a reusable how-to its runs revise, not a status note).
    The procedure test is the stored type, "procedural"."""
    return (
        head.get("tombstoned_at") is None
        and head["status"] in SERVED_STATUSES
        and head.get("memory_type") != PROCEDURAL_TYPE
        and not link_pass.is_observation(head)
    )


def _still_hold(old: list[dict[str, Any]], inputs: str, refs: dict[tuple[str, str], Found]) -> bool:
    """Whether the memory's live refs are the ones this pass would write: made from these
    inputs under this build's cue rules, with the same refs and cues. The registry is no
    input: a full URL's repository the org indexed since resolves now."""
    made = all(o["inputs_hash"] == inputs and int(o["cue_version"]) == CUE_VERSION for o in old)
    held = {(str(o["code_namespace"]), str(o["ref"]), str(o["cue"])) for o in old}
    return made and held == {(cns, ref, f.cue) for (cns, ref), f in refs.items()}


def _resolve(org: str, cns: str, tag: str, found: list[Found]) -> dict[tuple[str, str], Found]:
    """(code namespace, ref) -> the ref, for each ref the memory names. In an indexed
    repository (`cns`) a ref is stored under it, or under the repository a full URL names
    when this org indexes that one (a URL to another repository is left out); a branch
    is left out when it is the trunk's own, where work lands. A memory of a repository
    not indexed here keeps its plain numbers under its `repo:` tag, which never mark and
    tell coverage that its memories name a PR or issue. A cued mention wins when one item
    is named twice."""
    names_branch = any(not f.ref.isdigit() for f in found)
    trunk_branch = _trunk_branch(org, cns) if cns and names_branch else ""
    resolved: dict[tuple[str, str], Found] = {}
    for f in found:
        if cns:
            where = code.namespace_for_tags(org, [repo_tag(f.url_repo)]) if f.url_repo else cns
        else:
            where = tag if not f.url_repo and f.ref.isdigit() else ""
        if not where or f.ref == trunk_branch:
            continue
        earlier = resolved.get((where, f.ref))
        if earlier is None or not earlier.cue:
            resolved[(where, f.ref)] = f
    return resolved


def _trunk_branch(org: str, cns: str) -> str:
    """The branch the trunk code namespace `cns` indexes; '' when no entry indexes it."""
    cfg = repo_for_namespace(org, cns)
    return cfg.git_branch if cfg is not None else ""


def _written_at(
    plan: _Plan,
    firsts: dict[tuple[str, str], datetime],
    asked: set[str],
    result: link_pass.PassResult,
) -> datetime:
    """When the memory's text was first written: from its old refs of the same inputs,
    else from the history (`first_written`), else the head's `updated_at`, which is later
    than the true time and so can only miss a mark, never add one."""
    if plan.written is not None:
        return plan.written
    mid = str(plan.head["mid"])
    first = firsts.get((mid, hash_text(plan.head["sha"])))
    if first is not None:
        return first
    if mid in asked:
        result.event_written_fallback += 1
    return cast(datetime, plan.head["updated_at"])


def _rows(org: str, plan: _Plan, written: datetime | None) -> list[dict[str, Any]]:
    """The memory's new ref rows, each one version above the row it replaces, and a
    tombstone for each old ref its text no longer names. `written` is None only when the
    text names no ref."""
    h = plan.head
    before = {(str(o["code_namespace"]), str(o["ref"])): o for o in plan.old}
    rows = [
        store.ref_row(
            org=org,
            namespace=str(h["namespace"]),
            memory_id=str(h["mid"]),
            agent=str(h["agent"]),
            user_id=str(h["user_id"]),
            session_id=str(h["session_id"]),
            memory_key=str(h["memory_key"]),
            code_namespace=cns,
            ref=ref,
            cue=f.cue,
            cue_version=CUE_VERSION,
            inputs_hash=plan.inputs,
            written_at=written,
            follows=int(before[(cns, ref)]["version"]) if (cns, ref) in before else None,
        )
        for (cns, ref), f in plan.refs.items()
    ]
    dropped = [o for key, o in before.items() if key not in plan.refs]
    return rows + store.ref_tombstones(dropped)


async def event_backfill(
    batch: int, result: link_pass.PassResult, *, refused: Collection[str]
) -> None:
    """Extract a few pages of every memory that may name code, once per `CUE_VERSION`:
    the queue delivers only what is written after a build starts extracting. An hour
    after the scan finishes, re-read the queue once (`_catch_up`), or under Postgres run
    the scan once more. A newer build's scan is left alone."""
    cursor = Cursor[dict[str, Any]]("event_backfill", {}, namespace=code.MEMORY_CURSOR_NS)
    eb = EventBackfill.from_json(await cursor.read())
    if eb.cue_version > CUE_VERSION:
        return
    if eb.cue_version < CUE_VERSION:
        eb = EventBackfill(cue_version=CUE_VERSION, started_at=time.time_ns())
    deadline = time.monotonic() + _BACKFILL_S
    with query_tag(_QUERY_TAG):
        for _ in range(_BACKFILL_PAGES):
            if eb.done or time.monotonic() > deadline:
                break
            idents, heads = await link_store.backfill_page(eb.after, batch, code.code_namespaces())
            await extract_memories(heads, result, refused=refused)
            eb = eb.read_to(idents[-1] if len(idents) == batch else None)
            await cursor.write(eb.to_json())  # after each page: a failed pass resumes here
        waited = time.time_ns() - eb.done_at > _CATCH_UP_AFTER_S * 10**9
        if eb.done and not eb.caught_up and waited and pg.enabled():
            # Postgres mode reads no queue: the scan runs once more instead
            await cursor.write(replace(eb, after=None, done=False, caught_up=True).to_json())
        elif eb.done and not eb.caught_up and waited:
            eb = await _catch_up(eb, batch, result, refused=refused, deadline=deadline)
            await cursor.write(eb.to_json())


async def _catch_up(
    eb: EventBackfill,
    batch: int,
    result: link_pass.PassResult,
    *,
    refused: Collection[str],
    deadline: float,
) -> EventBackfill:
    """Re-read the queue from just before the backfill started to an hour past its end:
    while an older build served beside this one, its passes consumed writes and made no
    refs. The window's end is fixed, so the read ends even on a queue that grows faster
    than it reads. Returns the cursor, caught up or with where the read got to."""
    settle = int(settings.memory_code_links_settle_seconds)
    start_us = eb.started_at // 1000 - settle * 10**6
    pos: QueuePosition = eb.catch_up or (start_us, 0, "", "", "", "", "", "")
    end_us = eb.done_at // 1000 + _CATCH_UP_AFTER_S * 10**6
    for _ in range(_BACKFILL_PAGES):
        if time.monotonic() > deadline:
            break
        heads, positions, _ = await link_store.queued_memories(
            pos, batch, code.code_namespaces(), lag_s=settle
        )
        await extract_memories(heads, result, refused=refused)
        if positions:
            pos = positions[-1]
        if len(positions) < batch or pos[0] > end_us:
            return replace(eb, catch_up=None, caught_up=True)
    return replace(eb, catch_up=pos)
