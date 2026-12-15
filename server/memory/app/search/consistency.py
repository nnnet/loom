"""Read-your-writes for search: a namespace whose write key is fresh, a hit ingested
seconds ago or an empty pool re-runs the search under sequential consistency.

The re-run enters through the package's `handle_memory_search`, imported at call
time: the handler imports this module."""

from __future__ import annotations

import asyncio
import logging
from datetime import datetime
from typing import TYPE_CHECKING, Any

from server.core.ch import sequential_reads, sequential_reads_active
from server.core.datetimes import naive_utc_now
from server.core.errors import VectorInputTooLargeError, caller_text
from server.memory.api.models_search import MemorySearchInput, MemorySearchOutput, _MemorySearchHit
from server.memory.app.search.context import SearchContext
from server.observability import degradations

if TYPE_CHECKING:
    from server.memory.app.search.budget import SearchBudget

log = logging.getLogger(__package__)


async def _written_within_window(
    org: str, namespace: str, *, already_sequential: bool, enabled: bool, window_s: float
) -> bool:
    """Read-your-writes up front: the namespace's write key, which a write sets before it
    answers (where the server has a Keeper), is within the replication window, or this
    process holds a write to it not flushed yet. A failed read is no evidence either way:
    False."""
    if already_sequential or not enabled or window_s <= 0 or not org or not namespace:
        return False
    from server.core import namespace_write_marks

    try:
        return await namespace_write_marks.written_within(org, namespace, window_s)
    except Exception as e:  # noqa: BLE001 — the after-the-fact re-reads still apply
        degradations.partial("memory.search", "read_your_writes_unchecked", e)
        log.warning("memory.search: write-mark read failed: %s", e)
        return False


def _newest_hit_age_s(hits: list[Any], *, now: datetime | None = None) -> float:
    """Seconds since the most recently ingested hit (`created_at`, ingest
    time); +inf when no hit carries a parseable one. A hit scored from the search overlay
    was read from Postgres, not from a replica that may lag: it does not count."""
    best = float("inf")
    ref = now or naive_utc_now()
    for h in hits:
        if getattr(h, "_row_overlaid", False):
            continue
        raw = str(getattr(h, "created_at", "") or "")[:19].replace("T", " ")
        if not raw or raw.startswith("1970"):
            continue
        try:
            t = datetime.strptime(raw, "%Y-%m-%d %H:%M:%S")
        except ValueError:
            continue
        best = min(best, (ref - t).total_seconds())
    return best


def _fresh_hit_reread_wanted(
    hits: list[Any], *, already_sequential: bool, enabled: bool, window_s: float
) -> bool:
    """Partial-view guard: a hit ingested within the window says the namespace is being
    written now — re-read once with sequential consistency so the parts this replica has
    not seen yet are in the pool. It catches a delivery a process of the previous build
    cleared (which raises no write stamp) and replica lag past the window. Old namespaces
    never pay."""
    return (
        bool(hits)
        and not already_sequential
        and enabled
        and window_s > 0
        and _newest_hit_age_s(hits) <= window_s
    )


def _sequential_retry_wanted(*, pool_empty: bool, already_sequential: bool, enabled: bool) -> bool:
    """Read-your-writes for search: retry an empty pool once with sequential consistency.

    An ANN leg over a namespace with rows returns rows; an EMPTY pool right
    after a write is what a lagging Cloud replica looks like — the part the
    caller just inserted is not in this replica's metadata yet. Pay one
    more pass with sequential consistency only then: never when something
    came back, never inside the retry itself, and never when the operator
    turned read-your-writes off."""
    return pool_empty and not already_sequential and enabled


def _wall_left_or_noted(search_budget: SearchBudget) -> bool:
    """True with time left in the wall budget for a wanted re-read. False notes
    `read_your_writes_unchecked`, as a failed re-read does, so the caller can tell the
    answer was not checked: call it only once the re-read is wanted."""
    if search_budget.wall_left_s() > 0.05:
        return True
    log.info("memory.search: wall budget spent; read-your-writes re-read skipped")
    degradations.partial("memory.search", "read_your_writes_unchecked", "the wall budget was spent")
    return False


async def _fresh_namespace_reread(input: MemorySearchInput) -> MemorySearchOutput | None:
    """Phase 2: read-your-writes up front. A namespace whose write key is within
    the replication window is searched again under sequential consistency; the
    caller returns that result. None = carry on."""
    from server.memory.app.search import handle_memory_search
    from server.memory.store import read_your_writes_enabled
    from server.settings import settings as _rw_settings

    org, ns = str(input.org or ""), str(input.namespace or "")
    window_s = float(_rw_settings.ch_read_your_writes_window_s)
    already, enabled = sequential_reads_active(), read_your_writes_enabled()
    if await _written_within_window(
        org, ns, already_sequential=already, enabled=enabled, window_s=window_s
    ):
        log.info(
            "memory.search: namespace written within the replication window; "
            "reading with sequential consistency (read-your-writes)"
        )
        with sequential_reads():
            fresh_result = await handle_memory_search(input)
        fresh_result.retrieval_work = {
            **dict(fresh_result.retrieval_work or {}),
            "read_your_writes_window": True,
        }
        return fresh_result
    return None


async def _consistency_reread(
    ctx: SearchContext, final_hits: list[_MemorySearchHit]
) -> MemorySearchOutput | None:
    """Phase 17: read-your-writes after the fact. A fresh newest hit, or an
    empty pool, re-runs the whole search under sequential consistency while the
    wall budget has time left, and a re-run the budget skips is noted; the caller
    returns an adopted re-read. None = keep the first pass."""
    from server.settings import settings as _settings

    input = ctx.input
    search_budget = ctx.search_budget
    # Read-your-writes for search. The pool is empty across every leg and every namespace. On
    # ClickHouse Cloud this is the signature of a SELECT that landed on a replica which has not
    # yet seen the part the caller inserted a moment ago (e.g. an ask 200 ms after three
    # concurrent set_from_messages returns nothing while its neighbours find the chunks, and
    # the same question minutes later answers correctly). Run the whole search once more with
    # `select_sequential_consistency = 1` on every statement; adopt the retry when it found
    # anything. Costs one extra pass only on the path that was about to abstain anyway.
    from server.memory.store import read_your_writes_enabled

    _rw_window_s = float(_settings.ch_read_your_writes_window_s)
    # One level of re-entry: a pass memory.search already re-entered never re-reads again.
    # A merged pass (loom_search's repository decisions) keeps only the up-front write-mark check.
    if getattr(input, "_pass_depth", 0) != 0 or getattr(input, "_merged_into_parent", False):
        return None
    reread_input = input.model_copy(update={"_pass_depth": 1})
    if _fresh_hit_reread_wanted(
        final_hits,
        already_sequential=sequential_reads_active(),
        enabled=read_your_writes_enabled(),
        window_s=_rw_window_s,
    ) and _wall_left_or_noted(search_budget):
        log.info(
            "memory.search: newest hit ingested %.1f s ago; re-reading with sequential "
            "consistency (read-your-writes, cross-process)",
            _newest_hit_age_s(final_hits),
        )
        reread, reread_noted = await _sequential_pass(
            reread_input, search_budget, "fresh-hit sequential re-read"
        )
        if reread is not None and reread.results:
            reread.retrieval_work = {
                **dict(reread.retrieval_work or {}),
                "read_your_writes_fresh_hit": True,
            }
            _serve_notes_of(reread_noted)
            return reread

    if _sequential_retry_wanted(
        pool_empty=not final_hits,
        already_sequential=sequential_reads_active(),
        enabled=read_your_writes_enabled(),
    ) and _wall_left_or_noted(search_budget):
        log.info(
            "memory.search: empty pool over %d namespace(s); one retry with "
            "sequential consistency (read-your-writes)",
            len(ctx.namespaces),
        )
        retry_result, retry_noted = await _sequential_pass(
            reread_input, search_budget, "sequential-consistency retry"
        )
        if retry_result is not None and retry_result.results:
            log.info(
                "memory.search: sequential-consistency retry found %d hit(s) the first "
                "pass missed (lagging replica)",
                len(retry_result.results),
            )
            retry_result.retrieval_work = {
                **dict(retry_result.retrieval_work or {}),
                "read_your_writes_retry": True,
            }
            _serve_notes_of(retry_noted)
            return retry_result
    return None


async def _sequential_pass(
    reread_input: MemorySearchInput, search_budget: SearchBudget, what: str
) -> tuple[MemorySearchOutput | None, list[degradations.Entry]]:
    """The whole search once more under sequential consistency, within the wall budget:
    its answer (None when it failed or ran out of time) and its `scoped()` list as it
    stands (with its held groups and `unkeepable` mark), which reaches the request only
    if the caller serves it. A failure is noted after the scope, so it stays when the
    caller drops the failed re-read's list."""
    from server.memory.app.search import handle_memory_search

    result, failure = None, ""
    with degradations.scoped() as noted:
        try:
            with sequential_reads():
                result = await asyncio.wait_for(
                    handle_memory_search(reread_input),
                    timeout=search_budget.remaining_wall_s(),
                )
        except TimeoutError as e:  # `memory_search_fallback_max_wall_ms`, a fixed bound
            log.warning("memory.search: %s exceeded the wall budget", what)
            failure = caller_text(e)
        except VectorInputTooLargeError:
            raise
        except Exception as e:  # noqa: BLE001 — an optional re-read; the first pass stands
            log.warning("memory.search: %s failed: %s", what, e)
            failure = caller_text(e)
    if failure:
        degradations.partial("memory.search", "read_your_writes_unchecked", failure)
    return result, noted


def _serve_notes_of(noted: list[degradations.Entry]) -> None:
    """The pass serves its re-read's answer, so it names the re-read's notes in place of
    its own. `handle_memory_search` runs each pass in a `degradations.unit()`: this
    rebinds only that unit's list, and the caller's notes stand."""
    degradations.begin()
    degradations.restore(noted)
