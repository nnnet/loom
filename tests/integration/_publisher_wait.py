"""How long one `pg.wait_out` can wait before the op that runs it goes on, for a test
client's timeout. A redaction runs it once; an erasure runs it for memory and again for
knowledge, so this bounds only part of an erasure's wait."""

from __future__ import annotations

from server.core import pg
from server.settings import settings


def publisher_wait_s() -> float:
    """A whole lease and the insert bound after it, read from this process's settings,
    which CI gives the server too: 110 s with the defaults."""
    lease_s = max(settings.pg_publish_lease_seconds, settings.pg_delivery_lease_seconds)
    return lease_s + pg.insert_bound_s()
