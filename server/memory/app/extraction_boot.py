"""The one-time step `queue_carried:memory_extraction_queue` of the first boot under the
Postgres authority (`boot.MODE_STEPS`, `server/core/mode_steps.py`).

Under the Postgres authority a deferred extraction request is a job of `loom.jobs`
(`server/memory/app/extraction_queue.py`). A deployment upgraded from 1.4, or moved from
the ClickHouse authority, holds them in ClickHouse's loom.memory_extraction_queue. The step
copies the requests not done, a page at a time in the table's key order, each at its id,
state, due time and enqueue time (`extraction_queue.carried_job`): a done request holds
nothing a reader asks for again. A page reads up to `_ROWS` rows without their payload and
keeps the first `_OPEN` open ones, then reads the payloads of those alone and copies them up
to `_PAYLOAD_BYTES` of UTF-8, so a page holds a bounded part of the transcripts however
many done requests lie between them. A request whose version changed between the two reads
fails the boot: no process writes the table during it.

It leaves out a request in the scope of an erasure the ledger has not completed, and one
Postgres cannot store or whose queue id is not one its caller holds, which it counts in the
log. Its clear then deletes every row of the ClickHouse table, those it left out included.
"""

from __future__ import annotations

import logging
from typing import Any

from server.core import jobs, mode_steps
from server.erasure.domain.scopes import Unfinished
from server.memory.app import extraction_queue as q

log = logging.getLogger("loom.memory.extraction_boot")

# Not settings: a one-time copy's page. Rows read a page without their payload, open
# requests kept of them, and the payload bytes one page copies (at least one request).
_ROWS = 10_000
_OPEN = 100
_PAYLOAD_BYTES = 8 << 20
_COPIED = (q.STATUS_PENDING, q.STATUS_RUNNING, q.STATUS_FAILED)


def _key(row: dict[str, Any]) -> tuple[str, ...]:
    return tuple(str(row[c]) for c in q.KEY)


def _cursor(key: tuple[str, ...]) -> list[str]:
    """A key as the step's record keeps it, each column the hex of its UTF-8: a name in
    ClickHouse may hold a NUL, which a Postgres jsonb value cannot."""
    return [part.encode().hex() for part in key]


def _key_of(cursor: list[str]) -> tuple[str, ...]:
    return tuple(bytes.fromhex(part).decode() for part in cursor)


def mode_step(ch: Any, unfinished: Unfinished) -> mode_steps.Step:
    async def page(cursor: list[str] | None) -> mode_steps.Page:
        after = None if cursor is None else _key_of(cursor)
        rows = await q.carried_states(ch, after, _ROWS)
        kept: list[dict[str, Any]] = []
        last = rows[-1] if rows else None
        for row in rows:
            in_saga = unfinished.covers(
                row["org"], row["namespace"], row["user_id"], row["session_id"]
            )
            if row["status"] in _COPIED and not in_saga:
                kept.append(row)
                if len(kept) == _OPEN:
                    last = row
                    break
        # A short read that kept fewer than `_OPEN` is the last page.
        ended = len(rows) < _ROWS and len(kept) < _OPEN
        payloads = await q.carried_payloads(ch, [_key(r) for r in kept])
        carried: list[jobs.Carried] = []
        size = left_out = 0
        for n, row in enumerate(kept):
            found = payloads.get(_key(row))
            if found is None or int(found["version"]) != int(row["version"]):
                raise RuntimeError(
                    f"extraction request {row['queue_id']} changed while the boot copied it: "
                    "a process wrote loom.memory_extraction_queue during the first boot"
                )
            payload = str(found["payload"])
            payload_bytes = len(payload.encode())
            if n and size + payload_bytes > _PAYLOAD_BYTES:
                ended, last = False, kept[n - 1]
                break
            size += payload_bytes
            job = q.carried_job(row, payload)
            if job is None:
                left_out += 1
            else:
                carried.append(job)

        async def insert(conn: Any) -> int:
            copied = await jobs.copy(conn, carried)
            if left_out + copied.skipped:
                log.warning(
                    "extraction queue copy: %d request(s) Postgres cannot store left out",
                    left_out + copied.skipped,
                )
            return copied.inserted

        return mode_steps.Page(insert, None if ended or last is None else _cursor(_key(last)))

    async def clear() -> None:
        await q.clear_queue(ch)

    return mode_steps.Step(page, clear)
