-- Under the Postgres authority, the open memory.delete_version checks of an org by dedup
-- key (server/memory/store/pg_delete_checks.py): a retry of the delete finds its check's
-- job here, ready or running, and a check that ran to its end deletes its ready jobs.
-- Scoped to the kind: every claim rewrites `lease_until`, which `jobs_due` indexes, so no
-- claim's update is HOT, and an index over every kind's dedup key would take an entry at
-- each claim of every kind. `jobs_dedup` holds only jobs no run has started.
CREATE INDEX IF NOT EXISTS jobs_delete_checks_open ON loom.jobs (org, dedup_key)
    WHERE kind = 'delete_version_check' AND state IN ('ready', 'running');
