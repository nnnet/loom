-- What the queues moving onto loom.jobs read without the payload (server/core/jobs.py;
-- docs/architecture/storage-layout.md, "Jobs"). `agent`, `user_id` and `session_id` are
-- the identity tuple of the job's request, '-' for a job of none (an instance transfer).
-- `summary` holds what a status read shows or filters on, never content: a payload may
-- hold a whole transcript, which any `payload->>` read decompresses.
ALTER TABLE loom.jobs
    ADD COLUMN IF NOT EXISTS agent text COLLATE "C" NOT NULL DEFAULT '-',
    ADD COLUMN IF NOT EXISTS user_id text COLLATE "C" NOT NULL DEFAULT '-',
    ADD COLUMN IF NOT EXISTS session_id text COLLATE "C" NOT NULL DEFAULT '-',
    ADD COLUMN IF NOT EXISTS summary jsonb NOT NULL DEFAULT '{}';

-- A namespace's jobs: its erasure and the in-use check of its name by the prefix, and a
-- kind's status list in the namespace, newest first. It replaces `jobs_by_namespace`.
CREATE INDEX IF NOT EXISTS jobs_by_namespace_kind
    ON loom.jobs (org, namespace, kind, created_at);
DROP INDEX IF EXISTS loom.jobs_by_namespace;

-- Each index below holds only the kinds that read it, since a claim, renewal or end
-- rewrites `lease_until` and so writes an entry into every index whose predicate the row
-- meets. A statement that reads one repeats its predicate as literal SQL: a bound kind
-- does not prove a partial index's predicate under a generic plan.

-- The org's projection failures, newest first, for the list across the org.
CREATE INDEX IF NOT EXISTS jobs_repair_by_org ON loom.jobs (org, created_at)
    WHERE kind = 'projection_repair';
-- The open extraction jobs of an identity: the pending count every search reads.
CREATE INDEX IF NOT EXISTS jobs_open_identity ON loom.jobs (org, namespace, user_id, agent)
    WHERE kind = 'extraction' AND state IN ('ready', 'running');
-- A session's extraction jobs: its erasure and the status read of the session.
CREATE INDEX IF NOT EXISTS jobs_by_session ON loom.jobs (org, namespace, session_id)
    WHERE kind = 'extraction';
-- A fairness key's open jobs oldest first, `lease_until` last so the due check reads the
-- index entry: `claim_keys`, a hold's deferral of an identity's jobs, a webhook's jobs.
CREATE INDEX IF NOT EXISTS jobs_due_by_key
    ON loom.jobs (org, kind, fair_key, created_at, id, lease_until)
    WHERE kind IN ('webhook', 'extraction') AND state IN ('ready', 'running');
-- The open jobs by age: the deadlines that end jobs waiting too long.
CREATE INDEX IF NOT EXISTS jobs_open_by_age ON loom.jobs (kind, created_at)
    WHERE kind IN ('webhook', 'extraction') AND state IN ('ready', 'running');
