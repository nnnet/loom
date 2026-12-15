"""The committed insert funnels for loom.memory and loom.memory_embeddings,
and the full-row check the loom.memory one applies."""

from __future__ import annotations

from collections.abc import Callable, Mapping, Sequence
from typing import Any

from server.core.ch_writes import mirrored_insert_settings
from server.core.repo_base import _CHClient, _default_client
from server.memory.store.rows import MEMORY_PERSISTED_COLS, IdentityKey, MemoryRow
from server.observability import pg_pipeline


def check_memory_rows(rows: Sequence[Mapping[str, Any]]) -> None:
    """Refuse a loom.memory row that does not carry every persisted column.

    `ch.insert` derives the column list from the first row and ClickHouse
    fills the rest with DDL defaults, which FINAL then serves over the prior
    version's real values. An unknown key is refused too: a typo'd column name
    is a bug, not a dropped value."""
    wanted = set(MEMORY_PERSISTED_COLS)
    for i, row in enumerate(rows):
        keys = set(row)
        missing = sorted(wanted - keys)
        unknown = sorted(keys - wanted)
        if missing or unknown:
            key = row.get("memory_key", "?")
            raise ValueError(
                f"loom.memory row #{i} ({key!r}) is not a full version row: "
                f"missing={missing} unknown={unknown}"
            )


async def insert_memory_versions(
    rows: Sequence[Mapping[str, Any]],
    *,
    ch: _CHClient | None = None,
    published: bool = False,
    publish_now: bool = True,
    policy: Mapping[tuple[str, str], int] | None = None,
    expected_heads: Mapping[IdentityKey, MemoryRow | None] | None = None,
    guard_heads: Mapping[IdentityKey, MemoryRow | None] | None = None,
    on_send: Callable[[], None] | None = None,
    on_inserted: Callable[[], None] | None = None,
    refuse_values: bool = False,
) -> int:
    """The one loom.memory write: every row is checked against
    MEMORY_PERSISTED_COLS before the insert (see `check_memory_rows`), and
    the insert is committed with `mirrored_insert_settings`, so a retried block lands
    once in the tables its views fill. Under the Postgres authority the rows are committed
    there first and the publication lanes insert them here with `published`; with
    `publish_now` False they are only committed, and nothing waits for the lanes. A
    published insert is a publication lane's send (`pg_publish.publish_rows`): it runs
    under its delivery lease and takes no fence (`refusals.publication`). On ClickHouse all
    writers take the same per-key Keeper fences; `expected_heads` checks source rows inside
    them before inserting.
    `on_send` marks a direct ClickHouse insert that passed admission and may land.
    `on_inserted` marks its successful answer before holder cleanup can be cancelled.
    Returns the row count; an empty batch writes nothing."""
    if not rows:
        return 0
    check_memory_rows(rows)
    from server.core import pg

    if pg.enabled() and not published:
        from server.memory.store import pg_memory, pg_publish

        if guard_heads:
            raise RuntimeError("guard heads require insert_versions_over_heads")

        admission = pg_memory.Admission(generations=dict(policy)) if policy else None
        try:
            if publish_now:
                await pg_publish.commit_and_publish(
                    rows, admission=admission, refuse_values=refuse_values
                )
            else:
                await pg_publish.commit(rows, admission=admission, refuse_values=refuse_values)
        except pg_memory.AdmissionMoved:
            raise pg_memory.AdmissionContendedError(
                "the write policy changed while it was checked"
            ) from None
        return len(rows)
    ch = ch or _default_client()
    from server.memory.store import refusals
    from server.memory.store.write_fence import checked_write

    checked_heads = dict(expected_heads or {})
    checked_heads.update(guard_heads or {})
    guard = (
        refusals.publication(ch, rows, committed=True, delivered=True)
        if pg.enabled()
        else checked_write(
            rows,
            expected_heads=checked_heads if expected_heads is not None or guard_heads else None,
            ch=ch,
            refuse_values=refuse_values,
        )
    )
    async with guard:
        if on_send is not None:
            on_send()
        await ch.insert(
            "loom.memory",
            [dict(r) for r in rows],
            settings=mirrored_insert_settings(),
        )
        if on_inserted is not None:
            on_inserted()
    pg_pipeline.record_insert("memory", len(rows))
    return len(rows)


async def insert_embedding_rows(
    rows: list[dict[str, Any]],
    *,
    ch: _CHClient | None = None,
    delivered: bool = False,
) -> list[dict[str, Any]]:
    """Insert N memory_embedding rows, committed.

    Synchronous because this is the row that makes a memory findable
    (`memory.search`, `memory.timeline` and `knowledge.search` read it): a
    fire-and-forget insert would let `memory.set` return before its memory
    can be found. The cost is tens of milliseconds per write. The vector index's
    copies of the rows go in before them (`vector_index.write_index_rows`).

    `delivered`: a delivery's send, which runs under its delivery lease and takes no
    fence under Postgres (`refusals.publication`). A shared row's repair keeps its fence
    either way.

    Return the input rows whose publication or bounded orphan cleanup was acknowledged.
    """
    if not rows:
        return []
    ch = ch or _default_client()
    from server.memory.store.shared import repair_shared_embeddings

    shared = [r for r in rows if r.get("scope") == "shared" and r.get("tombstoned_at") is None]
    acknowledged = []
    if shared:
        acknowledged = await repair_shared_embeddings(shared, ch=ch)
        rows = [r for r in rows if r not in shared]
        if not rows:
            return acknowledged
    from server.memory.store import refusals, vector_index

    retired: list[dict[str, Any]] = []
    # Warms each org's cached state before the publication takes its locks, so the
    # read inside them is normally a cache hit with no statement.
    await vector_index.read_targets(rows)
    async with refusals.publication(
        ch, rows, embeddings=True, retired=retired, delivered=delivered
    ) as admitted:
        if admitted:
            # Taken again right before the index insert: the build's waits allow a
            # writer's state one cache period, and the wait for the locks can be longer.
            targets = await vector_index.read_targets(admitted)
            # The vector copies of the admitted rows first: a write whose copies cannot
            # be sent fails before its search documents are findable.
            await vector_index.write_index_rows([dict(r) for r in admitted], targets, ch=ch)
            await ch.insert(
                "loom.memory_embeddings",
                [dict(r) for r in admitted],
                settings={"async_insert": 0, "wait_for_async_insert": 1},
            )
    pg_pipeline.record_insert("memory_embeddings", len(admitted))
    return acknowledged + [dict(row) for row in admitted] + retired
