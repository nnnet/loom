"""Turn maps written beside the documents they describe (docs/architecture/discussion-contract.md).

A sync pass writes a meeting or chat item only through `write_item`, which hands its map
to the document write; `writes.commit_text` writes it after the document's row, at the
revision the row landed as. Every other write of a discussion row (a move's copy, a
same-text rewrite) records its map after the row with `record_turn_map` or
`record_turn_maps`. A map write that fails never fails the stored document: it is
counted `deferred`, and the document reads `section`.
"""

from __future__ import annotations

import logging
from collections.abc import Mapping, Sequence
from typing import Any

from server.core.ch import own_write_reads
from server.core.error_summary import error_summary
from server.knowledge.domain import access_list
from server.knowledge.domain.discussion import DiscussionItem, TurnMap, discussion_kind
from server.knowledge.domain.sources import KnowledgeSource, json_object
from server.knowledge.store import discussion_turns
from server.knowledge.store.documents import DocumentInsertRow, DocumentRow, row_of
from server.observability.metrics import record_turn_map_write

log = logging.getLogger(__name__)


async def write_item(
    src: KnowledgeSource,
    f: Mapping[str, Any],
    item: DiscussionItem,
    *,
    ingested_format: str,
    permissions: access_list.AccessList = access_list.UNREAD,
) -> bool:
    """Write one meeting or chat item of a sync pass at `item.meta.address` with its turn
    map (`source_sync.write_document`): titled `item.title`, dated by the item's time (the
    listing's `modifiedTime` when the item has none) and carrying `item.metadata`. `f`
    stays the listing item, so its revision key is kept byte for byte. False, writing
    nothing, as `write_document` answers; its exceptions go on."""
    # source_sync imports writes, which imports this module
    from server.knowledge.app import source_sync

    when = item.meta.item_time
    return await source_sync.write_document(
        src,
        {**f, "name": item.title},
        item.meta.address,
        item.text,
        ingested_format=ingested_format,
        extra_metadata=dict(item.metadata) or None,
        permissions=permissions,
        turn_map=item.turn_map,
        source_date=when.isoformat() if when is not None else None,
    )


def _doc(row: DocumentInsertRow | DocumentRow) -> DocumentRow:
    # not served: the row only keys the turn map written at it
    return row if isinstance(row, DocumentRow) else row_of(row)


async def record_turn_map(
    row: DocumentInsertRow | DocumentRow, turn_map: TurnMap | None, *, strict: bool = False
) -> bool:
    """Write `turn_map` at the key of `row`, a document row that is in; False for no map.
    A failed write is counted `deferred` and logged, then raised when `strict` (a caller
    that takes its row back or keeps its source on it) and otherwise answered False."""
    if turn_map is None:
        return False
    return await _record([(_doc(row), turn_map)], strict=strict)


async def record_turn_maps(
    pairs: Sequence[tuple[DocumentInsertRow | DocumentRow, TurnMap]],
) -> bool:
    """`record_turn_map` for several rows in one insert; never raises. No pair, no insert."""
    if not pairs:
        return False
    return await _record([(_doc(row), tm) for row, tm in pairs], strict=False)


async def _record(pairs: list[tuple[DocumentRow, TurnMap]], *, strict: bool) -> bool:
    try:
        await discussion_turns.write_turn_maps(pairs)
    except Exception as e:  # a stored document's write must not fail on its turn map
        record_turn_map_write(outcome="deferred", n=len(pairs))
        doc = pairs[0][0]
        log.warning(
            "turn map deferred for %s/%s/%s%s: %s",
            doc.org,
            doc.namespace,
            doc.source_uri,
            f" and {len(pairs) - 1} more" if len(pairs) > 1 else "",
            error_summary(e),
        )
        if strict:
            raise
        return False
    record_turn_map_write(outcome="written", n=len(pairs))
    return True


async def carried_maps(
    writes: Sequence[tuple[DocumentRow | None, DocumentInsertRow]],
) -> dict[str, TurnMap]:
    """source_uri -> the head's turn map, for each write that stores its discussion head's
    own text again (a reindex, a rechunk, an unguarded rewrite of the same text) under the
    same kind: the text is unchanged byte for byte, so the turns still sit where they did.
    One read for every write that qualifies; none when none does. A head without a map
    has no entry."""
    keys: dict[str, discussion_turns.MapKey] = {}
    for head, row in writes:
        if head is None or row["content"] != head.content:
            continue
        kind = discussion_kind(json_object(head.metadata))
        if kind and discussion_kind(json_object(row["metadata"])) == kind:
            keys[head.source_uri] = (head.namespace, head.source_uri, head.revision)
    if not keys:
        return {}
    # The heads were read as own writes: a replica without the map of a head just written
    # would leave the new revision without one for good.
    with own_write_reads():
        found = await discussion_turns.turn_maps_many(writes[0][1]["org"], list(keys.values()))
    return {uri: found[key] for uri, key in keys.items() if key in found}


__all__ = ["carried_maps", "record_turn_map", "record_turn_maps", "write_item"]
