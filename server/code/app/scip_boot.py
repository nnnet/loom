"""The compiler-tier batches a ClickHouse-only build staged, carried into `code_scip` jobs
by the first boot under the Postgres authority (`boot.MODE_STEPS`, run by
`mode_steps.run_once` before the process serves).

What is carried is the work still to do: each pending batch, ready with a hash row for each
part it holds (due at its creation once complete), and each failed batch, which
`loom code scip-retry` can still apply with the parts stored then or uploaded since. An
applied batch is history that only `code.scip_status` read, and is not carried: its status
answers 404 afterwards, as for a batch past its 30 days. A carried job's parts stay in
`loom.code_scip_parts`, where its later parts go too. The carry reads no payload, so its
hash rows have no size, and the apply reads the batch's size before its parts
(`scip_apply`).

A page is a range of `code_scip_batches` in its key order, then the newest hash of each
part of those batches. A batch in the scope of an erasure the ledger has not completed
is left out (`left_out`), as is one holding text Postgres cannot store. The step clears
neither table: the carried jobs read their parts from `code_scip_parts`, and
`code_scip_batches` is not read again under the Postgres authority and expires by its
TTL. A left-out batch's rows go with its erasure's code index step.
"""

from __future__ import annotations

import dataclasses
import logging
from collections import defaultdict
from typing import Any

from server.code.domain.index.blame_range import sha_text
from server.code.store.index import CodeRepo, pg_scip_jobs
from server.core import mode_steps, pg
from server.core.datetimes import as_aware_utc
from server.erasure.domain.scopes import Unfinished

log = logging.getLogger("loom.code.scip_boot")

STEP = "queue_carried:code_scip_batches"
# Batches one page carries; each holds at most `code_scip_max_parts` (512) parts.
_PAGE = 100  # not a setting: a bound on one page's statements
_STATES = {"pending": "ready", "failed": "failed"}

Key = tuple[str, str, str]


def mode_step(ch: Any, left_out: Unfinished) -> mode_steps.Step:
    """The step's pages, read through `ch`, with `left_out`'s namespaces left out."""
    repo = CodeRepo(ch)

    async def page(cursor: list[str] | None) -> mode_steps.Page:
        return await _page(repo, left_out, None if cursor is None else _key_of(cursor))

    return mode_steps.Step(page)


async def _page(repo: CodeRepo, left_out: Unfinished, after: Key | None) -> mode_steps.Page:
    rows = await repo.scip_batches_to_carry(after, _PAGE)
    if not rows:
        return mode_steps.Page(None, None)
    found = [_carried(r) for r in rows]
    storable = [c for c in found if not pg.unstorable(_texts(c))]
    if len(storable) < len(found):
        log.warning(
            "%s: %d batches hold text Postgres cannot store and are not carried",
            STEP,
            len(found) - len(storable),
        )
    wanted = [c for c in storable if not left_out.covers(c.org, c.namespace, "-")]
    totals = {_key(c): c.batch.total_parts for c in wanted}
    parts: dict[Key, dict[int, str]] = defaultdict(dict)
    for part in await repo.scip_part_hashes(list(totals)):
        key = (str(part["org"]), str(part["namespace"]), str(part["batch_id"]))
        seq = int(part["seq"])
        if seq < totals[key]:  # a part of an earlier upload with more parts is not the batch's
            parts[key][seq] = sha_text(part["payload_hash"])
    carried = [dataclasses.replace(c, parts=parts[_key(c)]) for c in wanted]

    async def insert(conn: Any) -> int:
        return await pg_scip_jobs.carry(conn, carried)

    return mode_steps.Page(insert, _cursor(_key(found[-1])))


def _carried(row: dict[str, Any]) -> pg_scip_jobs.Carried:
    """The job a staged batch becomes, its parts not read yet."""
    return pg_scip_jobs.Carried(
        org=str(row["org"]),
        namespace=str(row["namespace"]),
        state=_STATES[str(row["status"])],
        batch=pg_scip_jobs.Batch(
            batch_id=str(row["batch_id"]),
            commit_sha=sha_text(row["commit_sha"]),
            base_sha=sha_text(row["base_sha"]),
            total_parts=int(row["total_parts"]),
            producer=str(row["producer"]),
        ),
        error=str(row["error"]) if row["status"] == "failed" else "",
        created_at=as_aware_utc(row["created_at"]),
        parts={},
    )


def _texts(c: pg_scip_jobs.Carried) -> list[Any]:
    return [c.org, c.namespace, c.error, *dataclasses.astuple(c.batch)]


def _key(c: pg_scip_jobs.Carried) -> Key:
    return c.org, c.namespace, c.batch.batch_id


def _cursor(key: Key) -> list[str]:
    """The key as the step's record keeps it. jsonb refuses a NUL, which an org or a
    namespace in ClickHouse may hold, so those two are kept as the hex of their UTF-8."""
    org, namespace, batch_id = key
    return [org.encode().hex(), namespace.encode().hex(), batch_id]


def _key_of(cursor: list[str]) -> Key:
    org, namespace, batch_id = cursor
    return bytes.fromhex(org).decode(), bytes.fromhex(namespace).decode(), batch_id
