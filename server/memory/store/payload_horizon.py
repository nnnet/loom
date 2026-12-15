"""The payload restore horizon: how long after ClickHouse came to hold a revision the
Postgres authority keeps its payload, so a restore from any ClickHouse backup a restore may
use finds it again (docs/architecture/storage-authority.md, "Payload clearing"). The payload
clearing worker clears past it; the journal's partition worker reports how far past it the
oldest partition's hour ended."""

from __future__ import annotations

import math

from server.core import pg
from server.settings import settings

# Minutes the horizon keeps beyond the backup interval: the replica a backup reads lagging
# the one that took the insert, and clock skew between Postgres and the backup host
# (docs/operations/backup-and-recovery.md).
# not a setting: the documented horizon arithmetic is built on it
BACKUP_MARGIN_MINUTES = 60


def configured_horizon_minutes() -> int:
    """The horizon setting; 0 is twice the backup interval plus the margin."""
    interval = settings.ch_backup_interval_minutes
    return settings.pg_payload_restore_horizon_minutes or 2 * interval + BACKUP_MARGIN_MINUTES


def effective_horizon_minutes() -> int:
    """The configured horizon, never under the backup interval plus the margin, nor under
    the insert bound plus the margin."""
    floor = settings.ch_backup_interval_minutes + BACKUP_MARGIN_MINUTES
    insert_bound = math.ceil(pg.insert_bound_s() / 60)
    return max(configured_horizon_minutes(), floor, insert_bound + BACKUP_MARGIN_MINUTES)
