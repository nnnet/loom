"""The search overlay: under the Postgres authority, memory.search reads its namespaces'
gap, the revisions ClickHouse may not hold yet, from Postgres in one statement before any
leg (`pg_memory.gap`), and the fact leg scores their search documents beside its own rows
(`server.memory.app.retrieval.gap_leg`) instead of waiting for the publication lanes.
docs/architecture/storage-authority.md, "Search".
"""

from __future__ import annotations

from collections.abc import Sequence

from server.core import pg
from server.core.ch import sequential_reads_active
from server.memory.app.pg_delivery import search_document
from server.memory.app.search import pg_validation
from server.memory.domain.search_types import Overlay, RowKeyInNamespace, key_in_namespace
from server.memory.store import pg_memory, read_your_writes_enabled
from server.settings import settings

# The targets that change what a key's search document is: a new one, or the retirement
# of the vectors below a revision that has none.
_DOCUMENT = pg_memory.SEARCH_DOC | pg_memory.OLD_VECTORS


async def admit(
    org: str, namespaces: Sequence[str], cap_s: float | None
) -> tuple[dict[str, Overlay], bool]:
    """Each namespace's overlay, for those whose gap changes a search document, and
    whether the rest of the pass reads sequentially: one of them has a write stamp within
    LOOM_CH_READ_YOUR_WRITES_WINDOW_S. A namespace whose gap is longer than
    LOOM_PG_ADMISSION_GAP_ROWS waits at the barrier instead (`pg_validation.admit`, no
    longer than `cap_s` when set). Under ClickHouse alone nothing is read."""
    if not pg.enabled():
        return {}, False
    window_s = 0.0
    if read_your_writes_enabled() and not sequential_reads_active():
        window_s = settings.ch_read_your_writes_window_s
    gap = await pg_memory.gap(org, namespaces, settings.pg_admission_gap_rows, window_s)
    sequential = gap.fresh
    if gap.over and await pg_validation.admit(org, sorted(gap.over), cap_s, parked="heads"):
        sequential = True
    overlays = {}
    for namespace, rows in gap.rows.items():
        overlay = overlay_of(rows)
        if overlay.replaced:
            overlays[namespace] = overlay
    return overlays, sequential


def overlay_of(rows: Sequence[pg_memory.GapRow]) -> Overlay:
    """A namespace's overlay from its gap rows. For each key, the newest revision owing a
    document change replaces the key's documents through its version. One owing its search
    document, live, embedded and with vectors its writer staged under the embedder's
    model, adds that document, built as the lane will build it, from the key's newest
    revision when that is a copy of it (a pin, a touch, a status). A stub, which the
    embedding worker fills later, adds nothing, as it ranks nowhere once published. A
    revision owing only its memory row changes no document."""
    from server.embedding import get_embedder

    model = get_embedder().model_name
    by_key: dict[RowKeyInNamespace, list[pg_memory.GapRow]] = {}
    for g in rows:
        by_key.setdefault(key_in_namespace(g.row), []).append(g)
    documents = []
    replaced = {}
    for key, revisions in by_key.items():
        owing = [g for g in revisions if g.targets & _DOCUMENT]
        if not owing:
            continue
        last = max(owing, key=_version)
        replaced[key] = _version(last)
        if not last.targets & pg_memory.SEARCH_DOC or last.staged is None:
            continue
        newest = max(revisions, key=_version).row
        row = newest if pg_memory.newer_copy(newest, last.row) else last.row
        if row.get("tombstoned_at") is not None or not pg_memory.embedded(row):
            continue
        document = search_document(row, last.staged, model)
        if document["embedding"]:
            documents.append(document)
            replaced[key] = int(document["version"])
    return Overlay(tuple(documents), replaced)


def _version(g: pg_memory.GapRow) -> int:
    return int(g.row["version"])
