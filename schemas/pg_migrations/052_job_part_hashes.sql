-- The parts a job of an upload kind has recorded (`code_scip`,
-- server/code/store/index/pg_scip_jobs.py): one row per part, the hash of the content the
-- apply reads and its size in bytes. The bytes themselves stay where the upload stored
-- them (ClickHouse `loom.code_scip_parts`). A part is recorded only after its bytes have
-- landed, so a row never names a part the store lacks. The rows leave with their job.
CREATE TABLE IF NOT EXISTS loom.job_part_hashes (
    org text COLLATE "C" NOT NULL,
    job_id uuid NOT NULL,
    seq integer NOT NULL CHECK (seq >= 0),
    payload_hash text COLLATE "C" NOT NULL,
    bytes bigint CHECK (bytes >= 0),
    PRIMARY KEY (org, job_id, seq),
    FOREIGN KEY (org, job_id) REFERENCES loom.jobs (org, id) ON DELETE CASCADE
);
