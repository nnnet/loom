-- Under the Postgres authority, one row per (org, namespace) of a ClickHouse send of
-- memory content that no memory delivery publishes (evidence, chunks, user corrections),
-- while that send may still land (`server/core/content_deliveries.py`). No content. The
-- sender commits the row before its checked transaction and deletes it once the send
-- answered; an erasure and the decision purge wait until it is gone or past its lease and
-- the insert bound. A row lives for one send: vacuumed by a fixed count of dead rows, not a
-- fraction of a small table.
CREATE TABLE IF NOT EXISTS loom.content_deliveries (
    org text COLLATE "C" NOT NULL,
    namespace text COLLATE "C" NOT NULL,
    token uuid NOT NULL,
    lease_until timestamptz NOT NULL,
    PRIMARY KEY (org, namespace, token)
) WITH (
    fillfactor = 80,
    autovacuum_vacuum_scale_factor = 0,
    autovacuum_vacuum_threshold = 1000
);
-- The retention sweep reads the rows past their lease and the insert bound, oldest first.
CREATE INDEX IF NOT EXISTS content_deliveries_expiry
    ON loom.content_deliveries (lease_until);
