"""A consolidation run in the test process against the stores of the server under test,
with the merge model stubbed: rows are written through `memory.set` over HTTP, and the
handler clusters, merges and records them as a server process would."""

from __future__ import annotations

import contextlib
import json
from collections.abc import AsyncIterator, Awaitable, Callable
from datetime import UTC, datetime
from types import SimpleNamespace
from typing import Any

import httpx
import pytest

from tests.integration import _in_process
from tests.integration._eventually import eventually
from tests.integration._resources import past_rate_limit

AGENT = "a"
# Three rows that differ in their last word: their cosines are above the 0.92 at which
# rows cluster with no shared entity.
_SHARED = (
    "the office plant by the east window is watered by the facilities team "
    "and likes indirect light and a weekly misting in "
)
VALUES = {"k1": _SHARED + "spring", "k2": _SHARED + "summer", "k3": _SHARED + "autumn"}
SUMMARY = _SHARED + "spring, summer and autumn"

Call = Callable[..., Awaitable[httpx.Response]]


class MergeModel:
    """The merge model's stand-in: one answer for every cluster."""

    provider = "stub"
    model = "stub-merge"

    def __init__(self, text: str) -> None:
        self.text = text

    async def complete(self, system: str, user: str, max_tokens: int = 256) -> Any:
        return SimpleNamespace(text=self.text, tokens_in=1, tokens_out=1)


def caller(control_plane_url: str, token: str, org: str) -> Call:
    """A call to an op of `org` over HTTP, waiting out a rate-limit refusal."""

    async def _call(op: str, body: dict[str, Any]) -> httpx.Response:
        async with httpx.AsyncClient(base_url=control_plane_url, timeout=120) as c:
            return await past_rate_limit(
                lambda: c.post(
                    f"/v1/{op}",
                    json={"org": org, **body},
                    headers={"Authorization": f"Bearer {token}"},
                )
            )

    return _call


@contextlib.asynccontextmanager
async def process_stores(control_plane_url: str) -> AsyncIterator[Any]:
    """`_in_process.stores`. Skips when the server under test is of another storage
    authority than this process, which would read and write another store."""
    from server.core import pg

    async with httpx.AsyncClient(base_url=control_plane_url, timeout=10) as c:
        health = (await c.get("/v1/health")).json()
    if (health.get("storage_authority") == "postgres") != pg.enabled():
        pytest.skip("the pytest process and the server differ in LOOM_STORAGE_AUTHORITY")
    async with _in_process.stores() as ch:
        yield ch


async def written(call: Call, namespace: str, values: dict[str, str]) -> dict[str, str]:
    """`values` written through `memory.set`: the id of each key."""
    ids: dict[str, str] = {}
    for key, value in values.items():
        r = await call(
            "memory.set",
            {
                "namespace": namespace,
                "agent": AGENT,
                "memory_key": key,
                "memory_type": "semantic",
                "value": value,
            },
        )
        assert r.status_code == 200, r.text
        ids[key] = r.json()["memory_id"]
    return ids


async def consolidated(
    monkeypatch: pytest.MonkeyPatch,
    ch: Any,
    org: str,
    namespace: str,
    *,
    rows: int,
    answer: str,
) -> Any:
    """`memory.consolidate` run in this process once the `rows` written are candidates
    (their vectors, and under Postgres their rows, reach ClickHouse after the write
    answers), the merge model answering `answer`."""
    from server.core import pg
    from server.embedding import get_embedder
    from server.memory.api.models_admin import MemoryConsolidateInput
    from server.memory.app import consolidate
    from server.memory.app.pg_delivery import deliver_namespace
    from server.memory.domain.entity_sentinels import SENTINEL_ENTITIES
    from server.memory.domain.memory_types import DEFINITION

    input = MemoryConsolidateInput(org=org, namespace=namespace, agent=AGENT, min_age_seconds=0)

    async def _candidates() -> bool:
        if pg.enabled():
            # A write may answer at its commit, before the server's lanes publish it:
            # publish what is due here too, as a lane would.
            await deliver_namespace(org, namespace)
        found = await ch.query_all(
            consolidate._CONSOLIDATION_CANDIDATES_SQL,
            params={
                "org": org,
                "ns": namespace,
                "agent": AGENT,
                "uid": input.user_id,
                "age_cutoff": datetime.now(UTC).replace(tzinfo=None),
                "ids": [],
                "keys": [],
                "limit": int(input.limit),
                "model": get_embedder().model_name,
                "definition": DEFINITION,
                "sent": sorted(SENTINEL_ENTITIES),
            },
        )
        return len(found) == rows

    await eventually(_candidates, max_wait=60, description=f"{rows} rows to be candidates")
    monkeypatch.setattr("server.llm.client.get_llm_client", lambda: MergeModel(answer))
    return await consolidate.handle_memory_consolidate(input)


def merge_answer(canonical_key: str) -> str:
    return json.dumps({"canonical_key": canonical_key, "canonical_value": SUMMARY})


async def run_rows(ch: Any, org: str, namespace: str, *, count: int = 1) -> list[dict[str, Any]]:
    """The namespace's ledger rows, once `count` of them are there: the ledger's insert
    is not waited for by the consolidation."""

    async def _rows() -> list[dict[str, Any]]:
        rows = await ch.query_all(
            "SELECT arrayMap(x -> toString(x), source_memory_ids) AS source_memory_ids, "
            "if(output_memory_id IS NULL, '', toString(output_memory_id)) AS output_memory_id, "
            "output_memory_key, CAST(status AS String) AS status, failure_reason, ran_at "
            "FROM loom.consolidation_runs "
            "WHERE org = {org:String} AND namespace = {ns:String} "
            "ORDER BY status, output_memory_key LIMIT 100",
            params={"org": org, "ns": namespace},
        )
        return rows if len(rows) >= count else []

    return await eventually(_rows, max_wait=60, description=f"{count} ledger rows")
