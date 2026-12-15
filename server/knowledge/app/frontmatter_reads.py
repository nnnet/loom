"""A document's frontmatter read for a request (`domain/frontmatter.read_frontmatter`),
off the event loop when its block is long."""

from __future__ import annotations

import asyncio

from server.knowledge.domain.frontmatter import Frontmatter, read_frontmatter
from server.knowledge.domain.section_split import frontmatter_block

# not a setting: above this many characters a frontmatter is read off the event loop; the
# pure-Python YAML loader takes about as long for these as a 16 KiB parse
_IN_THREAD_CHARS = 2_048


async def read(text: str) -> Frontmatter:
    """`read_frontmatter` of `text`, off the event loop for a long block."""
    yaml_start, yaml_end, _ = frontmatter_block(text)
    if yaml_end - yaml_start > _IN_THREAD_CHARS:
        return await asyncio.to_thread(read_frontmatter, text)
    return read_frontmatter(text)
