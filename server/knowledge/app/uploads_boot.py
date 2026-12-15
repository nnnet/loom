"""The one-time step `queue_carried:knowledge_uploads` of the first boot under the
Postgres authority (`boot.MODE_STEPS`, `server/core/mode_steps.py`).

Under the Postgres authority the uploads knowledge.ingest names are Postgres's
(`server/knowledge/store/pg_uploads.py`). A deployment upgraded from 1.4, or moved from
the ClickHouse authority, holds them in ClickHouse's loom.knowledge_uploads. The step
copies the unexpired ones a page at a time in the table's key order: an expired upload
holds no original and cannot be ingested. It leaves out an upload in the scope of an
erasure the ledger has not completed, and one Postgres cannot store, which it counts in
the log. Its clear then deletes every row of the ClickHouse table, those it left out
included.
"""

from __future__ import annotations

import logging
from typing import Any

from server.core import mode_steps
from server.erasure.domain.scopes import Unfinished
from server.knowledge.store import ingestions, pg_uploads

log = logging.getLogger("loom.knowledge.uploads_boot")

# Uploads per page: small rows; a page is one ClickHouse read and one Postgres insert.
_PAGE = 1000  # not a setting: a one-time copy's page


def mode_step(ch: Any, unfinished: Unfinished) -> mode_steps.Step:
    async def page(after: Any) -> mode_steps.Page:
        rows = await ingestions.unexpired_uploads(after, _PAGE, ch=ch)
        kept = [
            r
            for r in rows
            if not unfinished.covers(r["org"], r["namespace"], r["user_id"], r["session_id"])
        ]
        copied = [r for r in kept if pg_uploads.storable(r)]
        if len(copied) < len(kept):
            log.warning(
                "uploads copy: %d upload(s) Postgres cannot store left out",
                len(kept) - len(copied),
            )

        async def insert(conn: Any) -> int:
            return await pg_uploads.copy(conn, copied)

        # A short page is the last: nothing past it is left to read.
        last = rows[-1] if len(rows) == _PAGE else None
        key = None if last is None else [last["org"], last["namespace"], last["upload_id"]]
        return mode_steps.Page(insert, key)

    async def clear() -> None:
        await ingestions.clear_uploads(ch=ch)

    return mode_steps.Step(page, clear)
