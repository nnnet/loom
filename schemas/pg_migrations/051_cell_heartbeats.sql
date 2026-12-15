-- Under the Postgres authority, what each running process reports about its cell
-- (server/core/instances.py, `cell_row`): the LOOM_CELL it runs with ('' when it is not a
-- cell), the tenancy mode it last read and its configuration fingerprint, which the
-- `loom cell` commands compare across a cell's processes. Each beat upserts the process's
-- row in place, and the workers leader deletes rows an hour past their last beat. No
-- memory content.
CREATE TABLE IF NOT EXISTS loom.cell_heartbeats (
    instance_id text COLLATE "C" PRIMARY KEY,
    cell text NOT NULL,
    tenancy_mode text NOT NULL,
    fingerprint text NOT NULL,
    heartbeat_at timestamptz NOT NULL
) WITH (fillfactor = 80, autovacuum_vacuum_scale_factor = 0, autovacuum_vacuum_threshold = 5000);
