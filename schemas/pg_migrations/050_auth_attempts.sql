-- The copies a boot under the Postgres authority makes of a ClickHouse table that moves to
-- Postgres (server/core/pg_copy.py): one marker row each. `after` is the key of the last
-- row a page copied (JSON), `walked` says the walk has read every row, and `done_at` that
-- the copy and its after-copy step are done. No tenant data.
CREATE TABLE IF NOT EXISTS loom.pg_copies (
    name text COLLATE "C" PRIMARY KEY,
    after text,
    walked boolean NOT NULL DEFAULT false,
    done_at timestamptz
);

-- Sign-in, sign-up and workload-token attempt counts under the Postgres authority
-- (server/auth/pg_attempts.py): one row per kind, hashed key and 10-second bucket, whose
-- count an attempt raises in place, so a check reads a few rows a key whatever its limit.
-- A bucket's later attempts update it on its page (fillfactor 90). The auth retention
-- worker deletes a row once its bucket has left the longest window its kind counts over.
CREATE TABLE IF NOT EXISTS loom.auth_attempts (
    kind text COLLATE "C" NOT NULL,
    key_sha256 text COLLATE "C" NOT NULL,
    bucket timestamptz NOT NULL,
    n bigint NOT NULL CHECK (n > 0),
    PRIMARY KEY (kind, key_sha256, bucket)
) WITH (fillfactor = 90, autovacuum_vacuum_scale_factor = 0, autovacuum_vacuum_threshold = 5000);

CREATE INDEX IF NOT EXISTS auth_attempts_bucket ON loom.auth_attempts (bucket);

-- The new keys an attempt kind admitted over its last 16 slots, each a fifteenth of the
-- kind's window, on the Postgres clock: one row a kind, whose takes bound the keys that
-- hold no row yet (server/auth/attempts.py, `admit_new`). `granted` is what the last take
-- was given. Not copied and never swept: one row a kind.
CREATE TABLE IF NOT EXISTS loom.auth_attempt_slots (
    kind text COLLATE "C" PRIMARY KEY,
    slot_start timestamptz NOT NULL,
    admitted bigint[] NOT NULL,
    granted bigint NOT NULL DEFAULT 0
);
