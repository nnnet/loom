-- The token signing keyring under the Postgres authority (server/auth/pg_keyring.py): a row
-- per kid, each key's private half sealed under the root secret, and kid `default` holding
-- the root secret's own record (an HMAC), not a key. A rotation inserts a row; a retire
-- sets retired_at in place. Every time is the Postgres clock. Copied from ClickHouse at the
-- upgrade's boot (server/core/pg_copy.py), which then deletes the rows it copied there. A
-- few rows, read whole by every process on its refresh and written rarely: no sweep and no
-- tenant data.
CREATE TABLE IF NOT EXISTS loom.signing_keys (
    kid text COLLATE "C" PRIMARY KEY,
    algorithm text NOT NULL,
    sealed_key text NOT NULL,
    public_pem text NOT NULL DEFAULT '',
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    activate_at timestamptz NOT NULL,
    retired_at timestamptz
);
