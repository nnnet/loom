"""Conversation values shared by the wire models, the handlers and the store."""

from __future__ import annotations

import json
import math
from typing import Any, Literal, NoReturn

# The `role` column's Enum8 values.
ConversationRole = Literal["user", "assistant", "system", "tool"]

# Characters of a turn its embedding is built from, which the embedding row keeps.
EMBEDDED_EXCERPT_CHARS = 2048  # not a setting: stored rows are matched at this length
# Characters past the excerpt a thread or saved listing shows that it still checks for a
# high shape, so a key crossing the cut is caught.
LISTED_MARGIN_CHARS = 1024  # not a setting: security bound on the sensitivity check
# Characters of the last turn the thread list shows.
THREAD_EXCERPT_CHARS = 240  # not a setting: the thread list's wire excerpt length


def _not_json(token: str) -> NoReturn:
    raise ValueError(f"{token} is not JSON")


def _finite_float(token: str) -> float:
    value = float(token)
    if not math.isfinite(value):
        raise ValueError(f"{token} does not fit a double")
    return value


def metadata_object(raw: object) -> dict[str, Any]:
    """The metadata JSON object as a dict; `{}` when it is empty or not a JSON object.
    ClickHouse's JSON functions, which `TITLED_ROW` uses, reject a whole document that
    holds NaN, Infinity, a number past a double's range or a lone UTF-16 surrogate, so
    this does too: Python's json reads them, and the request path stores such documents."""
    try:
        meta = json.loads(str(raw or "{}"), parse_constant=_not_json, parse_float=_finite_float)
        # A lone surrogate does not encode as UTF-8.
        json.dumps(meta, ensure_ascii=False).encode()
    except ValueError:
        return {}
    return meta if isinstance(meta, dict) else {}


# The thread-metadata key the titler sets when a thread's title or opening turns read
# as high, so no later pass asks the model again.
TITLE_REFUSED = "title_refused"


def title_refused(raw_metadata: object) -> bool:
    """Whether the thread's metadata holds the `TITLE_REFUSED` mark, read as ClickHouse's
    JSONExtractBool reads it in `TITLED_ROW`: JSON true, or a nonzero integer that fits
    64 bits. The titler writes true; a caller's metadata may hold either."""
    mark = metadata_object(raw_metadata).get(TITLE_REFUSED)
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
    """The thread metadata as JSON without the `TITLE_REFUSED` mark; as stored when it
    has none."""
    meta = metadata_object(raw_metadata)
    if TITLE_REFUSED not in meta:
        return raw_metadata
    del meta[TITLE_REFUSED]
    return json.dumps(meta, sort_keys=True)
