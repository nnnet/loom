"""Per-key lock for memory writes whose check runs before their insert.

The check runs before the insert (for a set, before the embed too), so two writers could
both pass it. Writers of one key are serialized per process. Under the ClickHouse authority
they are serialized across processes by a lease (`server.core.leases`), and a Keeper that
fails refuses the write (503) rather than lock this process alone. Under the Postgres
authority they take no lease: each commits only over the head it read, which the commit
locks, so a writer on another replica that moved the head sends it back (rolling-upgrades
rule 151). `lease` holds a lock of any name across hosts for as long as a job runs.
"""

from __future__ import annotations

import asyncio
import hashlib
import time
from collections.abc import AsyncIterator
from contextlib import AbstractAsyncContextManager, asynccontextmanager
from typing import Any

from server.core import leases, pg
from server.core.errors import PreconditionFailedError
from server.core.leases import LeaseBusy, LeaseLost
from server.core.repo_base import _CHClient, _default_client
from server.observability import degradations, provider_health


def lock_name(
    org: str, namespace: str, agent: str, user_id: str, session_id: str, memory_key: str
) -> str:
    ident = "\x1f".join((org, namespace, agent, user_id, session_id, memory_key))
    return "memory_key/" + hashlib.sha256(ident.encode()).hexdigest()[:40]


class KeyBusy(PreconditionFailedError):
    """409 — another conditional write held the key's lock past the wait. Nothing was
    read of the row, so the same write may be made again."""

    def __init__(self) -> None:
        super().__init__(
            "another conditional write to this key is still running; re-read and retry"
        )


class KeyWriteLocks:
    def __init__(
        self,
        ch: _CHClient | None = None,
        *,
        wait_s: float = 10.0,
        ttl_s: int = 60,
        poll_s: float = 0.05,
    ) -> None:
        self._ch = ch
        self._wait_s = wait_s
        self._ttl_s = ttl_s
        self._poll_s = poll_s
        self._local: dict[str, tuple[asyncio.Lock, int]] = {}

    def __len__(self) -> int:
        return len(self._local)

    @property
    def ch(self) -> _CHClient:
        return self._ch or _default_client()

    @property
    def wait_s(self) -> float:
        """How long `hold` and `lease` wait for a lock unless told otherwise."""
        return self._wait_s

    @asynccontextmanager
    async def hold(
        self,
        org: str,
        namespace: str,
        agent: str,
        user_id: str,
        session_id: str,
        memory_key: str,
        *,
        wait_s: float | None = None,
    ) -> AsyncIterator[None]:
        """Hold the key's lock while the body runs, waiting `wait_s` for it (the instance's
        wait by default). KeyBusy when another holder keeps it past the wait. Under the
        Postgres authority it takes no lease: the commit holds the write to its head."""
        name = lock_name(org, namespace, agent, user_id, session_id, memory_key)
        until = time.monotonic() + (self._wait_s if wait_s is None else wait_s)
        async with self._process_lock(name, until):
            if pg.enabled():
                yield
                return
            lease = await self._take(name, until)
            try:
                yield
            finally:
                await lease.release()

    def lease(self, name: str, *, wait_s: float | None = None) -> AbstractAsyncContextManager[Any]:
        """Hold `name` across hosts while the body runs (`leases.cluster_lease`), waiting
        `wait_s` (the instance's wait by default). LeaseBusy when another holder keeps it,
        LeaseLost from the body once it is lost."""
        return leases.cluster_lease(name, **self._lease_options(wait_s))

    async def take(self, name: str) -> leases.Lease:
        """`name`'s lease, taken as `lease` takes it but not yet renewed: its holder enters
        `Lease.renewed()` from the task that does the guarded work, so that a lost lease
        cancels it. LeaseBusy when another holder keeps it past the wait."""
        lease = await leases.take(name, raise_busy=True, **self._lease_options(None))
        if lease is None:  # raise_busy raises LeaseBusy instead; this narrows the type
            raise LeaseBusy(name)
        return lease

    def _lease_options(self, wait_s: float | None) -> dict[str, Any]:
        return {
            "ttl_s": self._ttl_s,
            "wait_s": self._wait_s if wait_s is None else wait_s,
            "poll_s": self._poll_s,
            "poll_max_s": 0.5,
            "ch": self._ch,
        }

    async def _take(self, name: str, until: float) -> leases.Lease:
        """The key's lease once held. A Keeper that fails is a 503: a per-process lock
        would let another replica's writer pass the same hash check."""
        try:
            wait_s = until - time.monotonic()
            if wait_s <= 0:
                raise KeyBusy()
            lease = await leases.take(
                name,
                ttl_s=self._ttl_s,
                wait_s=wait_s,
                poll_s=self._poll_s,
                poll_max_s=0.5,
                ch=self.ch,
            )
        except PreconditionFailedError:
            raise
        except Exception as e:
            degradations.note("memory_key_lock", "keeper_unavailable", e)
            raise leases.LeaseUnavailable(
                "the conditional write's key lock could not be taken; retry shortly",
                operation="memory_key_lock",
            ) from e
        if lease is None:
            raise KeyBusy()
        provider_health.record_success("memory_key_lock")
        return lease

    @asynccontextmanager
    async def _process_lock(self, name: str, until: float) -> AsyncIterator[None]:
        lock, users = self._local.get(name, (asyncio.Lock(), 0))
        self._local[name] = (lock, users + 1)
        try:
            try:
                await asyncio.wait_for(lock.acquire(), timeout=until - time.monotonic())
            except TimeoutError:
                raise KeyBusy() from None
            try:
                yield
            finally:
                lock.release()
        finally:
            lock, users = self._local[name]
            if users == 1:
                del self._local[name]
            else:
                self._local[name] = (lock, users - 1)


key_write_locks = KeyWriteLocks()


@asynccontextmanager
async def key_lock_for(
    org: str,
    namespace: str,
    agent: str,
    user_id: str,
    session_id: str,
    memory_key: str,
    *,
    what: str,
    operation: str,
) -> AsyncIterator[None]:
    """The key's write lock for `what` (an Undo, a pin, an unpin). When it cannot be
    taken, the answer keeps its status (409 while another write holds the key, 503 while
    the lease store is down under the ClickHouse authority) but says to retry `what`, not
    a conditional write."""
    held = False
    try:
        async with key_write_locks.hold(org, namespace, agent, user_id, session_id, memory_key):
            held = True
            yield
    except PreconditionFailedError as e:
        if held:
            raise  # raised by the body, not by the lock
        raise PreconditionFailedError(
            f"this memory is being written right now; retry {what}"
        ) from e
    except leases.LeaseUnavailable as e:
        if held:
            raise
        raise leases.LeaseUnavailable(
            f"the memory's write lock could not be taken; retry {what} shortly",
            operation=operation,
        ) from e


__all__ = [
    "KeyBusy",
    "KeyWriteLocks",
    "LeaseBusy",
    "LeaseLost",
    "key_lock_for",
    "key_write_locks",
    "lock_name",
]
