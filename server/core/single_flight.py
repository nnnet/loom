"""One task per key at a time in a process: callers that ask for a key while its task runs
share that task's answer instead of sending the same read again."""

from __future__ import annotations

import asyncio
import functools
from collections.abc import Callable, Coroutine, Hashable
from contextvars import Context
from typing import Any


class SingleFlight[K: Hashable, T]:
    """One caller's tasks by key, each answering a `T`. A caller keeps its own instance,
    so its keys and answers are its own."""

    def __init__(self) -> None:
        # The task running for each key; an entry leaves when its task ends.
        self._running: dict[K, asyncio.Future[T]] = {}

    async def run(
        self,
        key: K,
        make: Callable[[], Coroutine[Any, Any, T]],
        *,
        context: Context | None = None,
    ) -> T:
        """The answer of `make()`, run as a task in `context` (a copy of the caller's by
        default), or of the task already running for `key`. Nothing is kept past the task.

        Every caller, the first included, waits through `shield`: a caller that stops waiting
        (a request whose deadline passed) does not cancel the task the others share."""
        return await asyncio.shield(self.start(key, make, context=context))

    def start(
        self,
        key: K,
        make: Callable[[], Coroutine[Any, Any, T]],
        *,
        context: Context | None = None,
    ) -> asyncio.Future[T]:
        """The task running for `key`, else `make()` started now as one in `context`; for a
        caller that does not wait for the answer (a refresh behind a cached one)."""
        loop = asyncio.get_running_loop()
        running = self._running.get(key)
        if running is None or running.done() or running.get_loop() is not loop:
            running = loop.create_task(make(), context=context)
            self._running[key] = running
            running.add_done_callback(functools.partial(self._finished, key))
        return running

    def _finished(self, key: K, task: asyncio.Future[T]) -> None:
        if self._running.get(key) is task:
            del self._running[key]
        if not task.cancelled():
            # Retrieved: a task every caller left must not log "never retrieved".
            task.exception()
