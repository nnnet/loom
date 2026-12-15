-- Sign-in state under the Postgres authority (server/auth/pg_claims.py): one row per key
-- (a code, a device grant, a callback mark, an approval awaiting its click, a session's
-- current refresh token), changed only by compare-and-set on its value, as the KeeperMap
-- of ClickHouse-only is. Keys are Loom-made ids and hashes, compared byte for byte, so a
-- key prefix is a range of the primary key. Copied from the KeeperMap at the upgrade's
-- boot (server/core/pg_copy.py); the auth retention worker deletes a key once past its
-- expiry, on the expires_at index. A swap moves expires_at, an indexed column, so it is
-- never a HOT update and the default fillfactor stays. No tenant data.
CREATE TABLE IF NOT EXISTS loom.oauth_signin_state (
    claim_key text COLLATE "C" PRIMARY KEY,
    value text NOT NULL,
    expires_at timestamptz NOT NULL
) WITH (autovacuum_vacuum_scale_factor = 0, autovacuum_vacuum_threshold = 5000);

CREATE INDEX IF NOT EXISTS oauth_signin_state_expires ON loom.oauth_signin_state (expires_at);
