-- Token revocations under the Postgres authority (server/auth/pg_revocation.py): one row per
-- (kind, key), updated in place, `version` past the stored one at each write. `kind` is
-- `subject_or_jti` (a token id or a subject), `cutoff` (an operator's cutoff of a subject),
-- `scim` (SCIM's revocation of a subject) or `org_admin` (a subject's org admin role removed
-- in one org, `key` being '<org>/<subject>'). The key, reason and revoked_by are stored
-- escaped (`pg.escape_text`), so a subject holding a NUL or a lone surrogate is kept. Every
-- process reads the unexpired rows whole on its refresh. Copied from ClickHouse at the
-- upgrade's boot (server/core/pg_copy.py); the auth retention worker deletes a row 10 days
-- past its expiry, as the ClickHouse TTL does. No org column: a revocation spans orgs.
CREATE TABLE IF NOT EXISTS loom.revoked_tokens (
    kind text COLLATE "C" NOT NULL
        CHECK (kind IN ('subject_or_jti', 'cutoff', 'scim', 'org_admin')),
    key text COLLATE "C" NOT NULL,
    issued_before timestamptz,
    expires_at timestamptz NOT NULL,
    reason text NOT NULL DEFAULT '',
    revoked_by text NOT NULL DEFAULT '',
    revoked_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    version bigint NOT NULL,
    PRIMARY KEY (kind, key)
);

-- The sweep, and the case-folded reads of the outright revocations (`loom instance export`
-- and `loom instance import`).
CREATE INDEX IF NOT EXISTS revoked_tokens_expires ON loom.revoked_tokens (expires_at);
CREATE INDEX IF NOT EXISTS revoked_tokens_folded
    ON loom.revoked_tokens (lower(key)) WHERE issued_before IS NULL;

-- Registered OAuth clients, sessions' refresh grants and owed session revocations under the
-- Postgres authority (server/auth/pg_oauth_store.py), updated in place. A client and an
-- owed revocation belong to no org (org ''); a refresh grant is under its session's org.
-- `expires_at` is epoch seconds: a refresh grant's and an owed revocation's expiry, an
-- unused client's (a day after its registration), and 0 for a client a sign-in has used,
-- kept 90 days after `created_at`. Copied from ClickHouse at the upgrade's boot, which then
-- drops ClickHouse's partition of refresh grants; the auth retention worker deletes each
-- row past its expiry.
CREATE TABLE IF NOT EXISTS loom.oauth_state (
    org text COLLATE "C" NOT NULL DEFAULT '',
    record_type text COLLATE "C" NOT NULL,
    id text COLLATE "C" NOT NULL,
    client_id text NOT NULL DEFAULT '',
    redirect_uris text[] NOT NULL DEFAULT '{}',
    client_name text NOT NULL DEFAULT '',
    subject text NOT NULL DEFAULT '',
    namespaces text[] NOT NULL DEFAULT '{}',
    roles text[] NOT NULL DEFAULT '{}',
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    expires_at bigint NOT NULL DEFAULT 0,
    family text NOT NULL DEFAULT '',
    generation bigint NOT NULL DEFAULT 0,
    upstream_refresh text NOT NULL DEFAULT '',
    verified_email text NOT NULL DEFAULT '',
    connection_id text NOT NULL DEFAULT '',
    connection_issuer text NOT NULL DEFAULT '',
    PRIMARY KEY (org, record_type, id)
);

-- A refresh grant read by its token's hash, which names no org. On `id` alone: an index in
-- (record_type, id) order would also serve an org deletion's keyset batches, past their
-- cursor across every org.
CREATE INDEX IF NOT EXISTS oauth_state_id ON loom.oauth_state (id);
-- A subject's sessions (`session_families`).
CREATE INDEX IF NOT EXISTS oauth_state_families
    ON loom.oauth_state (subject, family) WHERE record_type = 'session_refresh';
-- The sweeps: rows past their expiry, and used clients by their age.
CREATE INDEX IF NOT EXISTS oauth_state_expires
    ON loom.oauth_state (expires_at) WHERE expires_at <> 0;
CREATE INDEX IF NOT EXISTS oauth_state_used_clients
    ON loom.oauth_state (created_at) WHERE record_type = 'client' AND expires_at = 0;
