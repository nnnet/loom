"""An in-memory `loom.chunk_vector_state` in Postgres, answering `pg_state`'s statements
as `pg.fetch` and `pg.execute` (`install`), and the boot copy's on a session of its own
(`Session`). It keeps what a test reads back: one row per (org, namespace, slot) with
its detail as Postgres's jsonb holds it, and every statement sent.

It decides as the statements do: a version is the later of the clock and one millisecond
after the held row's, a reset is not written over an erasure's pending drop unless it
carries `drop`, a layered write keeps the held row's non-empty times named in `keep` and
stamps the clock under each key of `stamp`, a purge window's close is only ever pulled
in, and a read cuts the list a detail holds under its `sample` key to the first. A
detail holding text Postgres cannot store (a NUL, a lone surrogate) is refused, as jsonb
refuses `\\u0000`. Reads answer `later_ms` after the clock, as a read that much later
would; writes use the clock.
"""

from __future__ import annotations

import asyncio
import json
import time
from collections.abc import Callable, Sequence
from contextlib import asynccontextmanager
from datetime import UTC, datetime
from typing import Any

import pytest

from server.core import pg
from server.core.vectors.index import domain as vi
from server.core.vectors.index import pg_state as s
from server.settings import settings

Key = tuple[str, str, str]
_LAYERED = {s.WRITE_BUILD: vi.BUILD, s.WRITE_TERMS: "terms", s.WRITE_TERMS_RESET: "terms_reset"}


class JsonbRefused(Exception):
    """What Postgres answers a jsonb value holding `\\u0000`."""


def stamp(ms: int) -> str:
    """A time as a writer stamps it in a detail: UTC, to the millisecond."""
    at = datetime.fromtimestamp(ms / 1000, UTC)
    return at.strftime("%Y-%m-%d %H:%M:%S.") + f"{ms % 1000:03d}"


def _pending(detail: dict[str, Any]) -> bool:
    return all(detail.get(k) == v for k, v in vi.PENDING_DETAIL.items())


class FakePg:
    def __init__(self, clock: Callable[[], int] | None = None) -> None:
        self.rows: dict[Key, dict[str, Any]] = {}
        self.sent: list[tuple[str, tuple[Any, ...]]] = []
        self.clock = clock or (lambda: int(time.time() * 1000))
        self.later_ms = 0
        # The copy's marker row, its advisory lock's holder, and a failure to raise.
        self.marker: dict[str, Any] | None = None
        self.lock_holder: object | None = None
        self.fail: Exception | None = None

    def install(self, monkeypatch: pytest.MonkeyPatch) -> FakePg:
        """The Postgres authority, with this store as its Postgres."""
        monkeypatch.setattr(settings, "storage_authority", "postgres")
        monkeypatch.setattr(pg, "fetch", self.fetch)
        monkeypatch.setattr(pg, "execute", self.execute)
        return self

    def statements(self, *sqls: str) -> list[str]:
        """The statements sent that are one of `sqls`, in order; every one without."""
        return [sql for sql, _ in self.sent if not sqls or sql in sqls]

    def put(
        self,
        org: str,
        namespace: str,
        slot: str,
        value: str = "",
        detail: dict[str, Any] | None = None,
        written_ms: int | None = None,
    ) -> None:
        """A row as a test sets it."""
        self.rows[(org, namespace, slot)] = {
            "value": value,
            "detail": dict(detail or {}),
            "actor": "test",
            "written_ms": self.clock() if written_ms is None else written_ms,
        }

    def _check(self, detail: Any) -> None:
        if pg.unstorable(detail):
            raise JsonbRefused("unsupported Unicode escape sequence")

    def _write(self, key: Key, value: str, detail: dict[str, Any], actor: str, now: int) -> None:
        self._check(detail)
        held = self.rows.get(key)
        version = now if held is None else max(now, held["written_ms"] + 1)
        self.rows[key] = {"value": value, "detail": detail, "actor": actor, "written_ms": version}

    def _reset(self, key: Key, detail: dict[str, Any], actor: str, now: int) -> None:
        held = self.rows.get(key)
        pending = held is not None and _pending(held["detail"])
        if "drop" in detail or not pending:
            self._write(key, "", detail, actor, now)

    async def execute(self, sql: str, *args: Any) -> str:
        self.sent.append((sql, args))
        if self.fail is not None:
            raise self.fail
        now = self.clock()
        if sql == s.WRITE_METHOD:
            org, ns, value, actor = args
            self._write((org, ns, vi.METHOD), value, {}, actor, now)
        elif sql == s.WRITE_RESET:
            org, names, detail, actor = args
            for ns in sorted(names):
                self._reset((org, ns, vi.RESET), detail, actor, now)
        elif sql == s.WRITE_RESET_EVERY_INDEX:
            detail, actor = args
            for org, ns, slot in sorted(self.rows):
                if slot == vi.METHOD and self.rows[(org, ns, slot)]["value"] == vi.HNSW:
                    self._reset((org, ns, vi.RESET), detail, actor, now)
        elif sql in _LAYERED:
            slot = _LAYERED[sql]
            org, ns, value, detail, keep, stamps, actor = args
            self._check(detail)
            held = self.rows.get((org, ns, slot), {}).get("detail", {})
            kept = {k: held[k] for k in keep if isinstance(held.get(k), str) and held[k]}
            stamped = {k: stamp(now) for k in stamps}
            self._write((org, ns, slot), value, {**kept, **detail, **stamped}, actor, now)
        elif sql == s.WRITE_PURGE:
            org, ns, actor = args
            self._write((org, ns, vi.PURGE), "", {}, actor, now)
        elif sql == s.WRITE_PURGE_DUE:
            org, ns, window_s, due_by, actor = args
            closes = [now + window_s * 1000]
            if due_by is not None:
                closes.append(int(due_by.timestamp() * 1000))
            held = self.rows.get((org, ns, vi.PURGE_DUE), {}).get("detail", {})
            held_ms = vi.stamp_ms(held.get("due_at"))
            if held_ms is not None and held_ms > now:
                closes.append(held_ms)
            self._write((org, ns, vi.PURGE_DUE), "", {"due_at": stamp(min(closes))}, actor, now)
        elif sql == s.DELETE_BUILD:
            self.rows.pop((args[0], args[1], vi.BUILD), None)
        else:
            raise AssertionError(f"unexpected Postgres statement: {sql}")
        return "INSERT 0 1"

    def _raw(self, keys: Sequence[Key], sample: str = "") -> list[dict[str, Any]]:
        now_ms = self.clock() + self.later_ms
        out = []
        for org, ns, slot in sorted(keys):
            row = self.rows[(org, ns, slot)]
            detail = json.loads(json.dumps(row["detail"]))
            held = detail.get(sample) if sample else None
            if isinstance(held, list) and len(held) > 1:
                detail[sample] = held[:1]
            out.append(
                {
                    "org": org,
                    "namespace": ns,
                    "slot": slot,
                    "value": row["value"],
                    "detail": detail,
                    "written_ms": row["written_ms"],
                    "now_ms": now_ms,
                }
            )
        return out

    async def fetch(self, sql: str, *args: Any) -> list[Any]:
        self.sent.append((sql, args))
        if self.fail is not None:
            raise self.fail
        build = (vi.METHOD, vi.RESET, vi.BUILD, vi.PURGE, vi.PURGE_DUE)
        keys = sorted(self.rows)
        if sql == s.STATE:
            return [
                {"namespace": ns, "slot": slot, "value": self.rows[(o, ns, slot)]["value"]}
                for o, ns, slot in keys
                if o == args[0]
            ]
        if sql in (s.BUILD_STATES, s.ORG_BUILD_STATES, s.BUILD_STATE):
            scope = args
            return self._raw([k for k in keys if k[2] in build and k[: len(scope)] == scope])
        if sql == s.PENDING_DROPS:
            return [
                {"namespace": ns}
                for o, ns, slot in keys
                if o == args[0]
                and slot == vi.RESET
                and _pending(self.rows[(o, ns, slot)]["detail"])
            ]
        if sql in (s.FILL_STARTS_ORG, s.FILL_STARTS):
            org, slot = args[0], args[1]
            names = None if sql == s.FILL_STARTS_ORG else set(args[2])
            now_ms = self.clock() + self.later_ms
            return [
                {"started": self.rows[k]["detail"][vi.FILL_STARTED_AT], "now_ms": now_ms}
                for k in keys
                if k[0] == org
                and k[2] == slot
                and (names is None or k[1] in names)
                and vi.FILL_STARTED_AT in self.rows[k]["detail"]
            ]
        if sql == s.GRAPH_BYTES:
            return [
                {"org": o, "namespace": ns, "graph_bytes": row["detail"].get("graph_bytes")}
                for (o, ns, slot), row in sorted(self.rows.items())
                if slot == vi.BUILD
                and (row["value"] == vi.READY or vi.READY_AT in row["detail"])
                and self.rows.get((o, ns, vi.METHOD), {}).get("value") == vi.HNSW
            ]
        if sql in (s.SLOT_ROWS, s.ORG_SLOT_ROWS, s.NAMESPACE_SLOT_ROWS):
            slots, sample, *scope = args
            return self._raw(
                [k for k in keys if k[2] in slots and k[: len(scope)] == tuple(scope)], sample
            )
        raise AssertionError(f"unexpected Postgres read: {sql}")


class Session:
    """A booting process's migration session on `db`: the copy's statements alone."""

    def __init__(self, db: FakePg) -> None:
        self.db = db
        self.closed = False
        self.sent: list[str] = []

    @asynccontextmanager
    async def transaction(self) -> Any:
        rows, marker = dict(self.db.rows), dict(self.db.marker or {})
        try:
            yield
        except BaseException:
            self.db.rows, self.db.marker = rows, marker
            raise

    async def execute(self, sql: str, *args: Any) -> str:
        self.sent.append(sql)
        await asyncio.sleep(0)
        if self.closed:
            raise ConnectionError("the session closed")
        if sql == s.OPEN_COPY:
            if self.db.marker is None:
                self.db.marker = {
                    "after_org": "",
                    "after_namespace": "",
                    "after_slot": "",
                    "ended_at": None,
                }
            return "INSERT 0 1"
        if sql == s.COPY_ROWS:
            new = 0
            for org, ns, slot, value, detail, actor, ms in zip(*args, strict=True):
                parsed = json.loads(detail)
                self.db._check([org, ns, slot, value, actor, parsed])
                if (org, ns, slot) not in self.db.rows:
                    new += 1
                    self.db.rows[(org, ns, slot)] = {
                        "value": value,
                        "detail": parsed,
                        "actor": actor,
                        "written_ms": ms,
                    }
            return f"INSERT 0 {new}"
        if sql == s.ADVANCE_COPY:
            self.db._check(list(args))
            assert self.db.marker is not None
            self.db.marker.update(after_org=args[0], after_namespace=args[1], after_slot=args[2])
            return "UPDATE 1"
        if sql == s.END_COPY:
            assert self.db.marker is not None
            self.db.marker["ended_at"] = datetime.now(UTC)
            return "UPDATE 1"
        raise AssertionError(f"unexpected statement on the boot session: {sql}")

    async def fetchrow(self, sql: str, *args: Any) -> Any:
        self.sent.append(sql)
        await asyncio.sleep(0)
        if self.closed:
            raise ConnectionError("the session closed")
        assert sql == s.READ_COPY and self.db.marker is not None
        return dict(self.db.marker)

    async def fetchval(self, sql: str, *args: Any) -> Any:
        self.sent.append(sql)
        await asyncio.sleep(0)
        if self.closed:
            raise ConnectionError("the session closed")
        if sql == s.TRY_COPY_LOCK:
            if self.db.lock_holder is None:
                self.db.lock_holder = self
            return self.db.lock_holder is self
        if sql == s.COPY_UNLOCK:
            held = self.db.lock_holder is self
            if held:
                self.db.lock_holder = None
            return held
        raise AssertionError(f"unexpected value read on the boot session: {sql}")

    def close(self) -> None:
        """The session ends: its lock is free."""
        self.closed = True
        if self.db.lock_holder is self:
            self.db.lock_holder = None
