"""A ClickHouse SELECT's rows read off one streamed response, for a table read whole: it is
read once, never paged and never held."""

from __future__ import annotations

import json
from collections.abc import AsyncGenerator
from typing import Any

_STREAM_SETTINGS = {
    "max_execution_time": 0,
    # UTC with its zone: a plain DateTime would read in the source server's time zone.
    "date_time_output_format": "iso",
    "output_format_json_quote_64bit_integers": 0,
    "output_format_json_named_tuples_as_objects": 0,
}


async def stream_rows(
    ch: Any, sql: str, params: dict[str, Any], *, settings: dict[str, Any] | None = None
) -> AsyncGenerator[dict[str, Any], None]:
    """A SELECT's rows one at a time off one streamed JSONEachRow response: a table of
    millions of rows is read once, never paged and never held, with no time limit. A
    short keyed lookup takes `ch.query_all` and its limits instead."""
    buf = bytearray()
    async with ch.raw_stream(
        f"{sql}\nFORMAT JSONEachRow", params, settings={**_STREAM_SETTINGS, **(settings or {})}
    ) as stream:
        async for chunk in stream:
            buf += chunk
            start = 0
            while (end := buf.find(b"\n", start)) >= 0:
                if end > start:
                    yield json.loads(buf[start:end])
                start = end + 1
            del buf[:start]
    if buf.strip():
        yield json.loads(buf)
