"""Retired-version purge: deletes the replaced chunk versions of documents of class
`imported`, once past `knowledge_retired_version_purge_seconds`; its pass record counts
the versions read, purged and kept.

A write that replaces a document lists the version it replaced in
`loom.chunk_supersessions` and leaves that version's chunk rows where they are, so a
source that rewrites its documents grows the table a vector scan reads. One pass walks
the versions retired longer ago than the window, in the side table's sort order from
the pass cursor, and deletes the chunk rows of those whose document

- has a row in `loom.documents` whose class is `imported`,
- is live, or was deleted more than 90 days ago: `knowledge.restore` brings a deleted
  document back for 89 days, with the versions its delete retired, and
- was last written more than ten minutes before the pass began.

A version of a document of another class, of one with no row, of one deleted inside
that time and of one written since is read and left. The live version of a document is
never read: it has no row in the side table.

**A restore during the pass.** The walk and the document read are two statements, and
`knowledge.restore` takes no lock the pass takes: it stamps the document's new row,
removes the retirement rows of the delete it undoes, then writes the row. A version the
walk read as retired may be live by the time its document is read, and its document
live and imported. That document's row carries a stamp of the restore's clock, so the
pass leaves every document stamped inside `_UNSETTLED` of its start. The next pass
finds the restored version's retirement row gone and does not read it. A document
rewritten more often than `_UNSETTLED` keeps its retired versions until a pass begins
that long after one of its writes.

**Three deletes, chunks first.** `DELETE FROM loom.chunks`, then the postings of the
same versions (`chunk_terms.delete_versions`: the term rows, a count of the term rows
left, then every row of the versions), then the same versions from
`loom.chunk_supersessions`. The chunks' delete, the term rows' and the retirement rows'
each wait for every replica (`lightweight_deletes_sync = 2`). A retirement row removed
before its chunks would make a retired version live between the two. One removed
before its postings would have the lexical leg of `knowledge.search` rank a version
that has no row: the ranking leaves out the versions the side table lists, so a
version is never ranked while its retirement row is stored. A pass that stops between
two of the statements leaves the retirement rows; a later pass reads them again and
sends the three again, each a delete by literal versions that repeats without effect.
When the count finds term rows, of a chunk of the versions written after their delete,
the retirement rows of those versions stay for a later pass as well, and the pass
counts them as `postings_kept`. A namespace that holds no posting, read once a batch,
is sent no delete of postings: each is a mutation that visits every data part of
`loom.chunk_terms`, whatever it matches.

The chunks' delete and the retirement rows' name the embedding model, so a version
stored under another model at the same address stays. A posting names no model: the
postings of such a version go with the first model's rows, and the postings fill
writes those of a chunk the serving model still holds again at its next check. The
deletes mask rows: their bytes leave at a merge, or when the compaction pass
(`erasure_reclaim`) applies the table's deleted mask.

**Bounds.** A batch is 5,000 versions, sent as lists: a list is the versions of one
namespace that one bound parameter carries. Before it deletes any of a batch the pass
reads `system.mutations` and ends while a mutation of `loom.chunks` or
`loom.chunk_supersessions` is unfinished. Until it has sent the last delete of a
list's postings it also ends while one of `loom.chunk_terms` is: an erasure's, a
reclaim's, the postings fill's or an earlier pass's. After that delete the read leaves
the postings out, since it is not waited for and would end the pass that sent it. A
list costs the chunks' delete, the retirement rows' delete and, in a namespace that
holds postings, a read with no table that computes the versions' ids and the two
deletes of postings with the count between them. A pass sends at most 16 lists,
across every namespace, and ends at its time budget. It leaves the key it stopped at
as its cursor, and the start of the table once the walk is done.
After a pass that stopped at its delete statements or its time budget the next one
starts `knowledge_retired_purge_behind_interval_seconds` later instead of an hour
later, so a backlog leaves in bounded passes a few minutes apart. With the setting at
0 it sends no statement, and with no version past the window none after the walk's
first read.

**Turn maps.** Before the chunks of a batch's documents that may lose their retired
versions, the pass deletes the turn maps (`loom.discussion_turns`) of the revisions
those documents no longer serve, judged on the row of `loom.documents` that made each
purgeable: every revision below that row's, and that row's own when the row is a delete
past the restore window. A revision above it, written since, stays. The walk reads an
address again only while it has retired chunks, so the maps go first. Each delete
statement, a list of revisions of one namespace, counts as one of the 16 lists; a pass
that runs out leaves the batch's cursor where it was, and the next pass deletes the rest
of the maps and then the chunks.

The pass record holds `read`, `purged` and `kept` (versions), `postings_kept` (versions
whose chunks went and whose postings and retirement rows stay), `deletes` (lists sent),
`stopped` (`mutation`, `deletes`, `budget`, or empty), `swept` (the walk reached the
end), `turn_maps_purged` (turn maps deleted) and `tombstones` (below).

**Old tombstones.** In what is left of its budget the pass also purges, org by org, the
keys of a document's parse records, anchors and open marks whose newest version is a
tombstone older than seven days (`document_purge`), a page at a time from each table's
cursor; each pass starts one org further on, and `tombstones` counts the keys purged.

**Old drafts.** Then, org by org in what is left, it deletes every version of the
document drafts decided or outdated more than 30 days ago, and of the drafts stored open
that long that a newer revision or a delete overtook (`drafts.expire`), at most a
thousand of each an org; `drafts` counts them. It goes on from the org after the last
one a pass finished, so a pass cut at its deadline leaves no org behind for good. Both
legs run with the setting at 0.
"""

from __future__ import annotations

import itertools
import json
import logging
import time
from collections.abc import Iterator, Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime, timedelta
from itertools import groupby
from typing import Any

from server.code.app.anchor_reads import Cursor
from server.core import ch_params
from server.core.ch import set_query_tag
from server.core.datetimes import naive_utc_now
from server.core.past_time import record_bound_ns
from server.core.repo_base import _CHClient, _default_client
from server.knowledge.app import drafts, legal_holds
from server.knowledge.app.restore import RESTORE_WINDOW
from server.knowledge.domain.anchor_check import CURSOR_NS
from server.knowledge.domain.legal_holds import HoldsUnreadable
from server.knowledge.store import discussion_turns, document_purge, documents
from server.knowledge.store import document_drafts as drafts_store
from server.knowledge.store import retired_purge as store
from server.knowledge.store.retired_purge import START, Key, Version
from server.settings import settings
from server.workers import pass_context
from server.workers.status import record_pass

log = logging.getLogger(__name__)

WORKER = "knowledge_retired_purge"

# Retired versions one read of the walk returns.
_BATCH = 5000  # not a setting: the rows of one walk read, which the deletes cut again
# Lists of versions one pass sends: for each, a delete statement to the chunks and to
# the retirement rows, and two to the postings. Each statement is a mutation.
MAX_DELETES = 16  # not a setting: bounds the mutations one pass queues
# How long after its delete a document's versions are kept: past the last day
# `knowledge.restore` brings it back.
DELETED_KEPT = RESTORE_WINDOW + timedelta(days=1)
# How long before the pass a document's row must have been stamped for its versions to
# be judged by it: more than a restore takes from stamping its row to removing the
# delete's retirement rows, plus the clock difference between two hosts.
_UNSETTLED = timedelta(minutes=10)
# The stops that leave versions the next pass can delete at once, so it comes after
# `knowledge_retired_purge_behind_interval_seconds`. A pass stopped by another writer's
# mutation waits the interval: that mutation may run for as long.
_OWN_BOUNDS = ("deletes", "budget")
# The share of the pass deadline spent starting batches: the rest is for the one in hand.
_BUDGET_SHARE = 0.8  # not a setting: derived from the pass deadline


@dataclass
class Purged:
    """What one pass did, and where its walk stopped."""

    after: Key = START
    read: int = 0
    purged: int = 0
    kept: int = 0
    # Versions whose chunks went and whose postings a chunk written during their delete
    # kept: their retirement rows stay, and a later pass sends the three deletes again.
    postings_kept: int = 0
    # Lists of versions whose deletes were sent.
    deletes: int = 0
    # The pass sent the last delete of a list's postings, which is not waited for. Not
    # in the pass record: it says which tables the pass's next mutation read counts.
    postings_unwaited: bool = False
    # Why the pass ended before the walk did: `mutation`, `deletes`, `budget`, or ''.
    stopped: str = ""
    # The walk reached the end of the retired versions.
    swept: bool = False
    # Keys of the document-derived tables whose old tombstones went.
    tombstones: int = 0
    # Document drafts deleted 30 days after their decision.
    drafts: int = 0
    # Turn maps of revisions their documents no longer serve.
    turn_maps_purged: int = 0

    def outcome(self) -> dict[str, Any]:
        return {
            "read": self.read,
            "purged": self.purged,
            "kept": self.kept,
            "postings_kept": self.postings_kept,
            "deletes": self.deletes,
            "stopped": self.stopped,
            "swept": self.swept,
            "tombstones": self.tombstones,
            "drafts": self.drafts,
            "turn_maps_purged": self.turn_maps_purged,
        }


@dataclass(frozen=True)
class _Bounds:
    """Which document rows one pass judges a version by."""

    # A deleted document's versions go once its delete is older than this.
    deleted_before: datetime
    # A row stamped at or after this document version (epoch nanoseconds) is left.
    written_before: int


def cursor_text(key: Key) -> str:
    """`key` as the pass cursor. A key too long for the cursor column is cut from its
    right: no version, then the start of its address, of its model, of its namespace and
    of its org. A cut key sorts before the key, so the walk reads a few versions again
    and skips none; a cursor the store cut would not parse and would restart the walk."""
    parts: list[Any] = list(key)
    text = json.dumps(parts, ensure_ascii=False)
    column = len(parts) - 2
    while len(text) > pass_context.MAX_CURSOR:
        if not parts[column]:
            column -= 1
            continue
        # A character is at most six in JSON, so a sixth of the excess never cuts too much.
        over = max(1, (len(text) - pass_context.MAX_CURSOR) // 6)
        parts[column] = parts[column][: max(0, len(parts[column]) - over)]
        parts[-1] = 0
        text = json.dumps(parts, ensure_ascii=False)
    return text


def parse_cursor(text: str) -> Key:
    """The key a pass cursor holds; the start of the table for an empty or unreadable
    one, which costs a walk from the start and deletes nothing it should not."""
    try:
        org, namespace, model, uri, version = json.loads(text)
        return (str(org), str(namespace), str(model), str(uri), int(version))
    except (TypeError, ValueError):
        return START


def _key(row: dict[str, Any]) -> Key:
    return (
        str(row["org"]),
        str(row["namespace"]),
        str(row["embedding_model"]),
        str(row["source_uri"]),
        int(row["doc_version"]),
    )


def _by_namespace(rows: Sequence[dict[str, Any]]) -> Iterator[tuple[str, str, list[Key]]]:
    """The batch's keys by (org, namespace), in the walk's order."""
    for (org, namespace), group in groupby(map(_key, rows), key=lambda k: (k[0], k[1])):
        yield org, namespace, list(group)


async def _purge_namespace(
    ch: _CHClient,
    org: str,
    namespace: str,
    keys: list[Key],
    bounds: _Bounds,
    result: Purged,
    *,
    held: bool = False,
) -> bool:
    """Delete the namespace's versions of this batch that may go: their chunks, their
    postings, then their retirement rows; with `held` (the namespace has an active legal
    hold) none of a held document. False when the pass's delete statements ran out
    before the last of them; `result.after` is then the last key whose deletes were
    sent."""
    uris = sorted({k[3] for k in keys})
    purgeable: dict[str, store.Purgeable] = {}
    try:
        for addresses in ch_params.chunks(uris):
            purgeable |= await store.purgeable_documents(
                ch,
                org,
                namespace,
                addresses,
                deleted_before=bounds.deleted_before,
                written_before=bounds.written_before,
                held=held,
            )
    # With `held` the statement reads the holds: unread, the namespace's versions stay.
    except Exception as e:
        if not held:
            raise
        _held_unread(result, keys, e)
        return True
    # Before the chunks: the walk reads these addresses again only while chunks are left.
    if purgeable and not await _retire_turn_maps(ch, org, namespace, purgeable, result):
        return False
    versions: list[Version] = [k[2:] for k in keys if k[3] in purgeable]
    result.kept += len(keys) - len(versions)
    # A delete of postings visits every data part of their table: none for a namespace
    # with none.
    postings = bool(versions) and await store.holds_postings(ch, org, namespace)
    for part in ch_params.chunks(versions):
        if result.deletes >= MAX_DELETES:
            result.stopped = "deletes"
            return False
        pass_context.check_stop()
        await store.delete_chunks(ch, org, namespace, part)
        if postings and not await store.delete_postings(ch, org, namespace, part):
            # The retirement rows stay, so the versions' postings are not ranked.
            result.postings_kept += len(part)
        else:
            result.postings_unwaited = result.postings_unwaited or postings
            await store.delete_supersessions(ch, org, namespace, part)
            result.purged += len(part)
        result.deletes += 1
        result.after = (org, namespace, *part[-1])
    result.after = keys[-1]
    return True


async def _retire_turn_maps(
    ch: _CHClient,
    org: str,
    namespace: str,
    purgeable: Mapping[str, store.Purgeable],
    result: Purged,
) -> bool:
    """Delete the turn maps of the revisions these purgeable documents no longer serve
    (`_unserved`), each delete statement counted against `MAX_DELETES`. False when the
    pass's delete statements ran out first."""
    pairs: set[tuple[str, int]] = set()
    for addresses in ch_params.chunks(sorted(purgeable)):
        pairs |= await discussion_turns.revisions_of(ch, org, namespace, addresses)
    gone = sorted((uri, revision) for uri, revision in pairs if _unserved(purgeable[uri], revision))
    for part in ch_params.chunks(gone):
        if result.deletes >= MAX_DELETES:
            result.stopped = "deletes"
            return False
        pass_context.check_stop()
        await discussion_turns.delete_revisions(ch, org, namespace, part)
        result.deletes += 1
        result.turn_maps_purged += len(part)
    return True


def _unserved(doc: store.Purgeable, revision: int) -> bool:
    """Whether no read serves `revision` of `doc` again: one below the revision of the row
    that made it purgeable, or that revision itself once the row is a delete past the
    restore window. Judged on that one row, never on a second read: a revision above it
    is a write since, and a delete since inside the window may still be restored."""
    return revision < doc.revision or (doc.deleted and revision == doc.revision)


async def purge(
    ch: _CHClient,
    *,
    now: datetime,
    window_s: int,
    after: Key = START,
    seconds: float = float("inf"),
) -> Purged:
    """Walk the versions retired more than `window_s` seconds before `now`, from the
    key after `after`, and delete those that may go, for at most `seconds`."""
    cutoff = now - timedelta(seconds=window_s)
    bounds = _Bounds(
        deleted_before=now - DELETED_KEPT, written_before=record_bound_ns(now - _UNSETTLED)
    )
    stop_at = time.monotonic() + seconds
    result = Purged(after=after)
    while not result.stopped and not result.swept:
        if time.monotonic() >= stop_at:
            result.stopped = "budget"
            break
        rows = await store.retired_before(ch, cutoff, result.after, _BATCH)
        # The postings count until the pass has sent the last delete of a list's
        # postings, which is not waited for: from then on their unfinished mutation
        # may be the pass's own.
        counted = not result.postings_unwaited
        if rows and await store.unfinished_mutations(ch, postings=counted):
            result.stopped = "mutation"  # the batch is read again by the next pass
            break
        result.read += len(rows)
        held = await _held_namespaces(rows)
        for org, namespace, keys in _by_namespace(rows):
            held_here = held.get(org)
            if held_here is None:  # the org's holds could not be read
                _held_unread(result, keys, None)
                continue
            if not await _purge_namespace(
                ch, org, namespace, keys, bounds, result, held=namespace in held_here
            ):
                break
        result.swept = not result.stopped and len(rows) < _BATCH
        # After every batch, so a pass cut at its deadline resumes where it stopped.
        pass_context.set_cursor(cursor_text(result.after))
    return result


async def _held_namespaces(rows: Sequence[dict[str, Any]]) -> dict[str, set[str] | None]:
    """Per org of a batch, its namespaces in the batch with an active legal hold: one
    keyed read an org. None for an org whose holds could not be read, noted on the pass."""
    by_org: dict[str, set[str]] = {}
    for org, namespace, _ in _by_namespace(rows):
        by_org.setdefault(org, set()).add(namespace)
    out: dict[str, set[str] | None] = {}
    for org, names in by_org.items():
        try:
            out[org] = await legal_holds.namespaces_with_active_holds(org, sorted(names))
        except HoldsUnreadable as e:
            pass_context.note_failure(e, "legal holds")
            out[org] = None
    return out


def _held_unread(result: Purged, keys: list[Key], e: Exception | None) -> None:
    """A namespace whose holds could not be read purges nothing: its retirement rows stay,
    so a later walk reads them again."""
    if e is not None:
        pass_context.note_failure(e, "legal holds")
    result.kept += len(keys)
    result.after = keys[-1]


_tombstone_turns = itertools.count()  # each pass's tombstone purge starts one org further on


def _tombstone_cursor(table: str, org: str) -> Cursor[dict[str, Any]]:
    """Where the purge of `org`'s old tombstones in `table` goes on from."""
    return Cursor(f"purge/{table}/{org}", {}, namespace=CURSOR_NS)


async def purge_document_tombstones(ch: _CHClient, *, until: float) -> int:
    """Purge each org's old tombstones of the document-derived tables, a page at a time
    from each table's cursor, until `until` (time.monotonic()), starting one org further
    on each pass, so a budget that covers few orgs still reaches every one; the keys
    purged. A table whose page comes back short starts over at its next turn. A held
    document's keys stay; an org whose legal holds cannot be read is skipped, its
    cursors unmoved."""
    purged = 0
    orgs = await documents.document_orgs(ch=ch)
    first = next(_tombstone_turns) % max(1, len(orgs))
    for org in orgs[first:] + orgs[:first]:
        try:
            held_ns = sorted(await legal_holds.namespaces_with_active_holds(org))
        except HoldsUnreadable as e:  # the org's tombstones stay until its holds read
            pass_context.note_failure(e, "legal holds")
            continue
        holds_read = True
        for table in document_purge.DOCUMENT_KEYS:
            cursor = _tombstone_cursor(table, org)
            stored = await cursor.read()
            start = after = tuple(stored["after"]) if stored.get("after") else None
            while time.monotonic() < until:
                pass_context.check_stop()
                try:
                    after, n = await document_purge.purge_page(
                        org, table, after, held_ns=held_ns, ch=ch
                    )
                # With held_ns the statement reads the holds: unread, the org's tombstones stay.
                except Exception as e:
                    if not held_ns:
                        raise
                    pass_context.note_failure(e, "legal holds")
                    after, holds_read = start, False
                    break
                purged += n
                if after is None:
                    break
            if after != start:
                await (cursor.write({"after": list(after)}) if after else cursor.clear())
            if time.monotonic() >= until:
                return purged
            if not holds_read:
                break  # the org's other tables wait for its holds to read
    return purged


# Where the expiry of old drafts goes on from: the last org it finished.
_DRAFTS_CURSOR: Cursor[dict[str, str]] = Cursor("purge/document_drafts", {}, namespace=CURSOR_NS)


async def expire_drafts(ch: _CHClient, *, now: datetime, until: float) -> int:
    """Expire each org's old drafts (`drafts.expire`), from the org after the one the
    last pass finished, until `until` (time.monotonic()); the drafts deleted. A pass that
    finishes the last org has the next start over at the first."""
    orgs = await drafts_store.orgs(ch=ch)
    if not orgs:
        return 0
    start = str((await _DRAFTS_CURSOR.read()).get("after") or "")
    deleted, done = 0, start
    for org in (o for o in orgs if o > start):
        if time.monotonic() >= until:
            break
        pass_context.check_stop()
        deleted += await drafts.expire(org, now=now, ch=ch)
        done = org
    else:
        done = ""
    if done != start:
        await (_DRAFTS_CURSOR.write({"after": done}) if done else _DRAFTS_CURSOR.clear())
    return deleted


async def run_pass(ch: _CHClient | None = None) -> dict[str, Any]:
    from server.workers.registry import pass_deadline_seconds

    set_query_tag(f"worker.{WORKER}")
    window_s = int(settings.knowledge_retired_version_purge_seconds)
    until = time.monotonic() + pass_deadline_seconds(WORKER) * _BUDGET_SHARE
    ch = ch or _default_client()
    with record_pass(WORKER) as rec:
        if not window_s:
            result = Purged(swept=True)  # every version is kept: no statement
        else:
            result = await purge(
                ch,
                now=naive_utc_now(),
                window_s=window_s,
                after=parse_cursor(pass_context.resume_cursor()),
                seconds=until - time.monotonic(),
            )
        result.tombstones = await purge_document_tombstones(ch, until=until)
        result.drafts = await expire_drafts(ch, now=naive_utc_now(), until=until)
        rec.outcome = result.outcome()
    # The walk starts over once it is done: the next pass's cutoff is later. The start
    # is a key too, never an empty cursor: a restarted process is handed the newest
    # cursor that is not empty, which would be one inside a finished walk.
    pass_context.set_cursor(cursor_text(START if result.swept else result.after))
    if result.stopped in _OWN_BOUNDS:
        pass_context.mark_behind()
    if result.purged or result.tombstones or result.drafts:
        log.info(
            "knowledge_retired_purge: %d retired versions purged, %d kept, stopped=%r;"
            " %d tombstoned keys purged; %d drafts expired",
            result.purged,
            result.kept,
            result.stopped,
            result.tombstones,
            result.drafts,
        )
    else:
        pass_context.mark_idle()
    return rec.outcome
