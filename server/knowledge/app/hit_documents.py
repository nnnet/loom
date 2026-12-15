"""What a search hit carries of its document: the title, the link at its source and the
source's date, and for an imported copy where the copy came from (`synced_from`).

One read of `loom.documents` for the page, at the addresses of the hits the search's
read gate already admitted, in the caller's org: a hit's own namespace and address, or
for a mirrored hit the mirror row that stores it. A chunk row holds no title, so the
vector statement reads none of this. A page with no hit reads nothing, and a hit whose
document row the read does not find keeps an empty title and no link or date. A search
whose caller serves no hit turns the read off (`SearchRequest.document_fields`). A
caller that serves its hits' use guidance and none of their fields reads the documents
of the hits that may be a worker's copy alone, for their sources' state (`source_states`).
"""

from __future__ import annotations

import logging
from collections.abc import Sequence

from server.knowledge.api.models_knowledge import _SearchHit
from server.knowledge.app import copy_freshness, synced_from
from server.knowledge.app.synced_from import Hit
from server.knowledge.domain import source_fields
from server.knowledge.domain.assigned_source import is_copy_address
from server.knowledge.domain.discussion import discussion_kind
from server.knowledge.domain.sources import json_object
from server.knowledge.store import documents
from server.knowledge.store.documents import PageDocument
from server.observability import degradations

log = logging.getLogger(__name__)


def stored_at(hit: _SearchHit) -> tuple[str, str]:
    """The `(namespace, source_uri)` that stores the hit's document: a mirrored hit's
    mirror row, else the hit's own namespace and address."""
    return hit._stored_at or (hit.namespace, hit.source_uri)


async def _withheld(org: str, keys: Sequence[tuple[str, str]]) -> copy_freshness.Withheld:
    """The sources past the withhold bound among the copies at the stored addresses `keys`."""
    return await copy_freshness.withheld(
        org, sorted({ns for ns, uri in keys if is_copy_address(uri)})
    )


async def page_rows(org: str, keys: Sequence[tuple[str, str]]) -> list[PageDocument]:
    """The live rows at the stored addresses `keys` that a reader may be served: a copy
    whose source passed the withhold bound is not read."""
    held = await _withheld(org, keys)
    return await documents.page_documents(org, [k for k in keys if not held.hides(*k)])


async def fill(org: str, hits: list[_SearchHit]) -> dict[tuple[str, str], PageDocument]:
    """Set `title`, `source_link` and `source_modified_at` on each of `hits` from its
    live document, then `synced_from` from the same rows, and whether it is a meeting or
    a chat (`_discussion_kind`, '' for a hit with no row). The stored link and date are
    served through `source_fields.served`: a link that is not https, or a text that is
    no time, is None. A hit of a copy whose source passed the withhold bound is removed
    from `hits` and its document is not read. Answers the rows read, by stored address
    (`stored_at`)."""
    if not hits:
        return {}
    # The legs left out the sources past the bound; a hit whose source passed it since
    # they ranked the page is taken off it.
    held = await _withheld(org, [stored_at(h) for h in hits])
    hits[:] = [h for h in hits if not held.hides(*stored_at(h))]
    rows = await documents.page_documents(org, [stored_at(h) for h in hits])
    found = {(r["namespace"], r["source_uri"]): r for r in rows}
    for hit in hits:
        row = found.get(stored_at(hit))
        if row is None:
            hit._discussion_kind = ""
            continue
        hit._discussion_kind = discussion_kind(json_object(row["metadata"]))
        hit.title = row["title"]
        hit.source_link, hit.source_modified_at = source_fields.served(
            row["source_link"], row["source_modified_at"]
        )
    await synced_from.fill(org, hits, found)
    return found


async def source_states(org: str, hits: Sequence[Hit]) -> dict[tuple[str, str], str]:
    """Whether the source of each of `hits` that may be a worker's copy is syncing
    (`synced_from.source_states`), by the `(namespace, source_uri)` that stores the hit's
    document; a hit that can be no copy has no entry, and `hits` with none reads
    nothing. One read of `loom.documents` at the copies' addresses, then their sources'
    sync state. A copy whose source passed the withhold bound has no document read and
    answers ''. A read that fails answers '' for every copy and notes
    `knowledge: synced_at_unread`."""
    # With no document in hand each hit that may be a copy answers '': the addresses to read.
    unread = await synced_from.source_states(org, hits, {})
    if not unread:
        return unread
    try:
        rows = await page_rows(org, list(unread))
        found = {(r["namespace"], r["source_uri"]): r for r in rows}
        return await synced_from.source_states(org, hits, found)
    except Exception as e:  # noqa: BLE001 — the passage is the answer; its source reads unknown
        degradations.partial("knowledge", "synced_at_unread", e)
        log.warning("source state unread: %s", type(e).__name__)
        return unread


__all__ = ["fill", "page_rows", "source_states", "stored_at"]
