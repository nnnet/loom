-- Under the Postgres authority, one row per user of a verified session digest insert that
-- may still land in ClickHouse; server/memory/store/summary_sources.py writes and deletes
-- the rows. No memory content. A row lives for one send: vacuumed by a fixed count of dead
-- rows, not a fraction of a small table.
CREATE TABLE IF NOT EXISTS loom.summary_deliveries (
    org text COLLATE "C" NOT NULL,
    namespace text COLLATE "C" NOT NULL,
    user_id text COLLATE "C" NOT NULL,
    token uuid NOT NULL,
    lease_until timestamptz NOT NULL,
    PRIMARY KEY (org, namespace, user_id, token)
) WITH (fillfactor = 80, autovacuum_vacuum_scale_factor = 0, autovacuum_vacuum_threshold = 1000);
