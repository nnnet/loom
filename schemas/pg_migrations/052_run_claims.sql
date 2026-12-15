-- Under the Postgres authority, the claim on a run id a `run.begin` supplied
-- (server/tasks/store/pg_run_claims.py): the begin whose insert lands holds the id for its
-- user and session until its run row is written, then deletes the claim. The first boot
-- copies the claims ClickHouse's KeeperMap `loom.agent_run_claims` holds
-- (server/tasks/app/run_claims_boot.py). Run ids and user ids; no memory content.
CREATE TABLE IF NOT EXISTS loom.run_claims (
    org text COLLATE "C" NOT NULL,
    namespace text COLLATE "C" NOT NULL,
    run_id text COLLATE "C" NOT NULL,
    user_id text COLLATE "C" NOT NULL,
    session_id text COLLATE "C" NOT NULL,
    claimed_at timestamptz NOT NULL,
    PRIMARY KEY (org, namespace, run_id)
);
-- A user's erasure (`pg_run_claims.delete`).
CREATE INDEX IF NOT EXISTS run_claims_by_user ON loom.run_claims (org, user_id);
