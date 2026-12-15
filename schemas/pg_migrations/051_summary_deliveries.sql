-- Under the Postgres authority, one row per verified session digest insert that may still
-- land in ClickHouse (server/memory/store/summary_sources.py): committed by the transaction
-- that checks the digest's sources, refusals and open erasures, before the insert is sent,
-- and deleted once the insert has landed. A send that failed leaves its row, which the
-- namespace's next send deletes once `lease_until` is past the insert bound. An erasure's
-- `pg_memory.delete` waits out the leases of its scope's rows before
-- `memory.refusals.delivered` captures `loom.session_summaries`. No memory content. A row
-- lives for one send: vacuumed by a fixed count of dead rows, not a fraction of a small
-- table.
CREATE TABLE IF NOT EXISTS loom.summary_deliveries (
    org text COLLATE "C" NOT NULL,
    namespace text COLLATE "C" NOT NULL,
    token uuid NOT NULL,
    lease_until timestamptz NOT NULL,
    PRIMARY KEY (org, namespace, token)
) WITH (fillfactor = 80, autovacuum_vacuum_scale_factor = 0, autovacuum_vacuum_threshold = 1000);
