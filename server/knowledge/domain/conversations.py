"""Conversation values shared by the wire models, the handlers and the store."""

from __future__ import annotations

import json
from typing import Any, Literal

# The `role` column's Enum8 values.
ConversationRole = Literal["user", "assistant", "system", "tool"]

# Characters of a turn its embedding is built from, which the embedding row keeps.
EMBEDDED_EXCERPT_CHARS = 2048  # not a setting: stored rows are matched at this length
# Characters past the excerpt a thread or saved listing shows that it still checks for a
# high shape, so a key crossing the cut is caught.
LISTED_MARGIN_CHARS = 1024  # not a setting: security bound on the sensitivity check
# Characters of the last turn the thread list shows.
THREAD_EXCERPT_CHARS = 240  # not a setting: the thread list's wire excerpt length
# Levels of JSON values ClickHouse's JSON functions read: the outer object is the first,
# and a value inside an object or array is one level below it.
CLICKHOUSE_JSON_DEPTH = 1024  # not a setting: ClickHouse's parser limit


def metadata_object(raw: object) -> dict[str, Any]:
    """The metadata JSON object as a dict; `{}` when it is empty or not a JSON object."""
    try:
        meta = json.loads(str(raw or "{}"))
    except ValueError:
        return {}
    return meta if isinstance(meta, dict) else {}


def _depth(value: Any) -> int:
    """The level of the deepest value in `value`, counted as `CLICKHOUSE_JSON_DEPTH` is."""
    deepest = 0
    stack = [(value, 1)]
    while stack:
        item, depth = stack.pop()
        deepest = max(deepest, depth)
        if isinstance(item, dict | list):
            children = item.values() if isinstance(item, dict) else item
            stack.extend((child, depth + 1) for child in children)
    return deepest


def clickhouse_refuses(value: Any) -> bool:
    """Whether ClickHouse's JSON functions refuse `value`: it holds NaN, an infinity (Python
    reads a number past a double's range as one) or a lone surrogate (half of a UTF-16
    pair), or a value deeper than `CLICKHOUSE_JSON_DEPTH` levels. Python's json writes all
    of these, and ClickHouse rejects the whole document that holds one."""
    if _depth(value) > CLICKHOUSE_JSON_DEPTH:
        return True
    try:
        json.dumps(value, allow_nan=False, ensure_ascii=False).encode()
    except ValueError:  # UnicodeEncodeError is one
        return True
    return False


def readable_metadata(raw: object) -> dict[str, Any] | None:
    """Stored thread metadata as a dict when ClickHouse reads it as a JSON object too
    (`READABLE_METADATA`), else None. A write refuses metadata ClickHouse cannot read, and
    the titler leaves such stored metadata as it is."""
    if not isinstance(raw, str):
        return None
    try:
        meta = json.loads(raw)
    except ValueError:
        return None
    if not isinstance(meta, dict) or clickhouse_refuses(meta):
        return None
    return meta


# The thread-metadata key the titler sets when a thread's title or opening turns read
# as high, so no later pass asks the model again.
TITLE_REFUSED = "title_refused"


def title_refused(raw_metadata: object) -> bool:
    """Whether the thread's metadata holds the `TITLE_REFUSED` mark, read as ClickHouse's
    JSONExtractBool reads it in `TITLED_ROW`: JSON true, or a nonzero integer that fits 64
    bits, in metadata ClickHouse reads (`readable_metadata`). The titler writes true; a
    caller's metadata may hold either."""
    mark = (readable_metadata(raw_metadata) or {}).get(TITLE_REFUSED)
    if isinstance(mark, bool):
        return mark
    return isinstance(mark, int) and mark != 0 and -(2**63) <= mark < 2**64


def with_title_refused(meta: dict[str, Any]) -> str:
    """The thread metadata as JSON with the `TITLE_REFUSED` mark set."""
    return json.dumps({**meta, TITLE_REFUSED: True}, sort_keys=True)


def shows_titler_work(title: str, raw_metadata: object) -> bool:
    """Whether a thread's metadata shows the titler's work: a title, or its refusal mark.
    `TITLED_ROW` is the same check in ClickHouse."""
    return title != "" or title_refused(raw_metadata)


# The jobs kind that publishes a conversation thread's Postgres head to its ClickHouse
# projection. Each job names the thread's namespace and, under `users`, the head's user.
THREAD_PUBLISH_KIND = "conversation_threads.publish"


def without_title_refused(raw_metadata: str) -> str:
    """The thread metadata as JSON without the `TITLE_REFUSED` mark; as stored when it has
    none, or when ClickHouse cannot read it."""
    meta = readable_metadata(raw_metadata)
    if meta is None or TITLE_REFUSED not in meta:
        return raw_metadata
    del meta[TITLE_REFUSED]
    return json.dumps(meta, sort_keys=True)
