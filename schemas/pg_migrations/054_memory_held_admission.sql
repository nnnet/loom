-- The admission of held writes (docs/architecture/storage-authority.md#held-writes): a
-- worker leases one namespace's held writes at a time, the namespace whose write came due
-- first, commits each through the write path or records why not, and a sweep removes the
-- held writes an erasure covers and the verdicts past their retention.
--
-- The lease fences a worker that lost it: its commit checks `lease_token` and
-- `lease_until` on the held row it decides, under that row's lock. A token of 0 and a
-- NULL `lease_until`: never leased; a released lease ends when it is released.
ALTER TABLE loom.memory_held_writes ADD COLUMN IF NOT EXISTS lease_token bigint NOT NULL DEFAULT 0;
ALTER TABLE loom.memory_held_writes ADD COLUMN IF NOT EXISTS lease_until timestamptz;
-- Admissions that failed in a way no wait clears (not an outage, contention or a setting):
-- past LOOM_PG_HELD_ADMISSION_MAX_ATTEMPTS the write is refused, so one never holds back
-- its key's newer writes for good.
ALTER TABLE loom.memory_held_writes ADD COLUMN IF NOT EXISTS attempts integer NOT NULL DEFAULT 0;
-- The admission's queue across tenants: the writes by when each could next be leased,
-- when it was held or when its last lease ended.
CREATE INDEX IF NOT EXISTS memory_held_writes_queue ON loom.memory_held_writes
    ((coalesce(lease_until, held_at)), held_at, held_id)
    WHERE verdict = 'held';
-- One namespace's queue: a pass's batch.
CREATE INDEX IF NOT EXISTS memory_held_writes_namespace_due
    ON loom.memory_held_writes
    (org, namespace, (coalesce(lease_until, held_at)), held_at, held_id)
    WHERE verdict = 'held';
-- The verdicts the sweep removes once their retention has passed.
CREATE INDEX IF NOT EXISTS memory_held_writes_decided ON loom.memory_held_writes (verdict_at)
    WHERE verdict <> 'held';
