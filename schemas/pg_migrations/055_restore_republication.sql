-- After a ClickHouse restore `loom reconcile` republishes the journal's rows the restored
-- copy may lack in bulk (`server/memory/store/restore_backlog.py`): those committed after
-- the point less the margin and `pg_memory.LATE_DELIVERY_S`, and those delivered late
-- after the point less the margin.

-- When ClickHouse came to hold a journal row delivered more than LATE_DELIVERY_S after
-- its `committed_at`: NULL for a row delivered on time or still owed. The partition worker
-- carries a stamped row into the current hour while its stamp is within the horizon. The
-- index is built in this file's transaction: the journal is new in this release, so it is
-- small wherever this file runs.
ALTER TABLE loom.memory_journal ADD COLUMN IF NOT EXISTS delivered_at timestamptz;
CREATE INDEX IF NOT EXISTS memory_journal_late ON loom.memory_journal (delivered_at)
    WHERE delivered_at IS NOT NULL;

-- The latest time each floor says the journal may lack a commit or a late delivery of:
-- this file's time for the floors the journal starts with, and for those a drop raises the
-- later of the dropped partition's hour end and the horizon's start at the drop. A
-- republication whose window starts before it publishes every head too.
ALTER TABLE loom.memory_journal_floor
    ADD COLUMN IF NOT EXISTS through_at timestamptz NOT NULL DEFAULT now();

-- An older build's `loom reconcile` held memory deliveries parked until it published
-- them. This build's holds none, so one a stopped run left parked is made due.
UPDATE loom.memory_deliveries SET lease_until = now(), last_error = ''
WHERE lease_until = 'infinity' AND last_error = 'held by loom reconcile';
