"""The key axis: whether the fact leg also ranks by the memory-key
embedding. A deployment setting, a request override, or an automatic
per-namespace probe of key reuse cached per process here.
"""

from __future__ import annotations

import asyncio
import contextvars
import functools
import logging
import math
import time
from typing import Any

from server.core.errors import caller_text
from server.core.single_flight import SingleFlight
from server.core.ttl_cache import TtlCache
from server.memory.domain.import_keys import IMPORT_KEY_MATCH
from server.memory.domain.search_types import SearchQuery
from server.observability import degradations

log = logging.getLogger("server.memory.app.retrieval")


def key_axis_from_reuse(reused_share: float, threshold: float) -> bool:
    """Attribute-shaped keys are re-written (`user_task_worktree` once per
    session); extractor keys on chat are not. At or above the threshold the
    key axis is on."""
    return float(reused_share) >= float(threshold)


# (probed_at_monotonic, reused_share; None when the probe failed and there was no share
# yet, the failed probe's text or "")
_Entry = tuple[float, float | None, str]
# (org, namespace) -> its entry. The share is cached, not the decision, so a changed
# threshold applies at once. An entry past its TTL stays: it decides searches until the
# probe that replaces it lands, and the handler's ledger reads it.
_KEY_AXIS_AUTO: TtlCache[tuple[str, str], _Entry] = TtlCache(
    math.inf, name="memory.key_axis_shares", maxsize=50_000
)
_PROBES: SingleFlight[tuple[str, str], _Entry] = SingleFlight()


def _decide(share: float | None, settings_obj: Any) -> bool:
    if share is None:
        return False  # a failed probe reads as off, the cheaper side
    return key_axis_from_reuse(share, float(settings_obj.memory_search_key_axis_auto_reuse_share))


def key_axis_auto_cached(
    org: str, namespace: str, settings_obj: Any | None = None
) -> tuple[bool, float] | None:
    """The auto decision for a namespace from its cached share, for the handler's ledger."""
    from server.settings import settings as _default_settings

    hit = _KEY_AXIS_AUTO.get((str(org), str(namespace)))
    if hit is None:
        return None
    _s = _default_settings if settings_obj is None else settings_obj
    return _decide(hit[1], _s), hit[1] or 0.0


async def key_axis_auto(
    org: str, namespace: str, *, ch: Any, settings_obj: Any | None = None
) -> bool:
    """Decide the key axis for one namespace from its key reuse. A share older than
    memory_search_key_axis_auto_ttl_seconds still decides while one probe refreshes it in
    the background; only a namespace with no share yet waits, on that same probe."""
    from server.settings import settings as _default_settings

    _s = _default_settings if settings_obj is None else settings_obj
    ttl = float(_s.memory_search_key_axis_auto_ttl_seconds)
    key = (str(org), str(namespace))
    hit = _KEY_AXIS_AUTO.get(key)
    if hit is None or time.monotonic() - hit[0] >= ttl:
        # Every search of the namespace reads its answer: no caller's context.
        probe = _PROBES.start(
            key,
            functools.partial(_probe_key_reuse, key, hit, ch, ttl),
            context=contextvars.Context(),
        )
        if hit is None:
            hit = await asyncio.shield(probe)
    if hit[2]:  # each search served from a failed probe names it
        degradations.partial("memory.search", "key_axis_dropped", hit[2])
    return _decide(hit[1], _s)


async def _probe_key_reuse(
    key: tuple[str, str], stale: _Entry | None, ch: Any, ttl: float
) -> _Entry:
    """One GROUP BY over the namespace's keys, import keys left out, cached. A failed
    probe keeps the `stale` share it was to replace for another TTL; with none, it is
    cached as None (off, the cheaper side) with its text."""
    from server.auth.context import org_quota_key
    from server.core.ch import set_query_tag, set_quota_key

    org, namespace = key
    set_query_tag("memory.key_axis_probe")
    set_quota_key(org_quota_key(org))
    now = time.monotonic()
    entry: _Entry
    try:
        rows = await ch.query_all(
            """
            SELECT countIf(n > 1) / greatest(count(), 1) AS reused_share
            FROM (
                SELECT memory_key, count() AS n
                FROM loom.memory_embeddings FINAL
                WHERE org = {org:String} AND namespace = {ns:String}
                  AND tombstoned_at IS NULL
                  AND NOT match(memory_key, {import_key:String})
                GROUP BY memory_key
            )
            """,
            # An import key is a digest with no key vector: it says nothing about how
            # the namespace reuses its own keys.
            {"org": org, "ns": namespace, "import_key": IMPORT_KEY_MATCH},
        )
        entry = (now, float((rows[0] if rows else {}).get("reused_share") or 0.0), "")
    except Exception as e:  # noqa: BLE001 — a probe, never a failure; off is the cheaper side
        log.warning("memory.search: key-axis auto probe failed for %s/%s: %s", org, namespace, e)
        if stale is not None and stale[1] is not None:
            entry = (now, stale[1], "")
        else:
            entry = (now, None, caller_text(e))
    _KEY_AXIS_AUTO.put(key, entry, fresh_s=ttl)
    return entry


async def resolve_key_axis(q: SearchQuery, *, ch: Any, settings_obj: Any | None = None) -> bool:
    """The request's `key_axis` when given; else the deployment mode: on,
    off, or auto (per namespace)."""
    if q.key_axis is not None:
        return bool(q.key_axis)
    from server.settings import settings as _default_settings

    _s = _default_settings if settings_obj is None else settings_obj
    mode = _s.memory_search_key_axis
    if mode == "on":
        return True
    if mode == "off":
        return False
    return await key_axis_auto(q.org, q.namespace, ch=ch, settings_obj=_s)
