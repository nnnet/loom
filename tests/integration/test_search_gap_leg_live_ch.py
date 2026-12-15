"""The gap leg on a real ClickHouse (`server.memory.app.retrieval.gap_leg`): a search over
an overlay of LOOM_PG_SEARCH_OVERLAY_ROWS documents of 3,072 dimensions, on the key axis,
scores every one in a statement of small memory, and the query log holds none of their
content, which travels in the request's body. The statement is ClickHouse's alone, so this
runs under either authority; skips without LOOM_CH_HOST."""

from __future__ import annotations

import secrets
from typing import Any

import pytest

from tests.integration._resources import unique_org

pytestmark = pytest.mark.asyncio

DIMS = 3072
# Measured at 8 MiB for the default cap of 64 documents and 32 MiB for 500.
MEMORY_BOUND = 64 * 2**20


def _vector(seed: int) -> list[float]:
    return [((i * seed) % 17 - 8) / 8 for i in range(DIMS)]


def _logged(ch_client: Any, org: str) -> list[tuple[str, int]]:
    """The finished gap statements of `org`'s search: their text and memory."""
    ch_client.command("SYSTEM FLUSH LOGS query_log")
    return ch_client.query(
        "SELECT query, memory_usage FROM system.query_log "
        "WHERE type = 'QueryFinish' AND position(query, 'FROM gap_rows') > 0 "
        "AND position(query, {org:String}) > 0 AND event_time > now() - INTERVAL 10 MINUTE",
        parameters={"org": org},
    ).result_rows


async def test_a_full_overlay_scores_in_a_small_statement_that_logs_none_of_it(
    ch_client: Any,
) -> None:
    from server.core.ch import get_client
    from server.memory.app.retrieval import gap_leg, vector_search
    from server.memory.domain.search_types import SearchQuery
    from server.memory.store.rows import build_embedding_row
    from server.settings import settings

    ch = get_client()
    await ch.connect()
    org, secret = unique_org("gapleg"), secrets.token_hex(8)
    documents = [
        build_embedding_row(
            org=org,
            namespace="n",
            agent="a",
            user_id="u",
            session_id="-",
            memory_key=f"k{i}",
            memory_type="semantic",
            content_excerpt=f"the pin of vault {i} is {secret}",
            embedding_model="m",
            embedding_dim=DIMS,
            embedding=_vector(i + 5),
            memory_key_embedding=_vector(i + 6),
            memory_key_embedding_dim=DIMS,
            version=i + 1,
        )
        for i in range(settings.pg_search_overlay_rows)
    ]
    q = SearchQuery(
        org=org,
        namespace="n",
        agent="a",
        user_id="u",
        scope="private",
        embedding_model="m",
        query_vec=_vector(3),
        query_text="vault pin",
        top_k=settings.pg_search_overlay_rows,
        search_mode="rrf",
        key_axis=True,
        execution_planes=("fact",),
        overlay=gap_leg.overlay(documents, {}),
    )
    hits = await vector_search(q, ch=ch)
    assert {h.memory_key for h in hits} == {d["memory_key"] for d in documents}
    assert all(h.overlaid for h in hits)

    ((text, memory),) = _logged(ch_client, org)
    assert secret not in text
    assert memory < MEMORY_BOUND, memory
