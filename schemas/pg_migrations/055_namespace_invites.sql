-- Invitations to a namespace under the Postgres authority
-- (server/identity/store/pg_invites.py): one row per (org, namespace, invite_id),
-- `invite_id` being the SHA-256 of the link's secret, rewritten in place by an accept, a
-- cancel or a user's erasure under the invitation's claim. Copied from ClickHouse at the
-- upgrade's boot (server/core/pg_copy.py), the rows the ClickHouse table's TTL still keeps;
-- the identity retention worker deletes a row a week past its expiry, on the expires_at
-- index, as that TTL does.
CREATE TABLE IF NOT EXISTS loom.namespace_invites (
    org text COLLATE "C" NOT NULL,
    namespace text COLLATE "C" NOT NULL,
    invite_id text COLLATE "C" NOT NULL,
    email text NOT NULL DEFAULT '',
    role text NOT NULL,
    created_by text NOT NULL,
    created_at timestamptz NOT NULL,
    expires_at timestamptz NOT NULL,
    state text NOT NULL DEFAULT 'open',
    accepted_by text NOT NULL DEFAULT '',
    PRIMARY KEY (org, namespace, invite_id)
);

-- The invitations a person made in an org (a user erasure takes their name off each), and
-- a namespace's open ones newest first, a keyset page at a time.
CREATE INDEX IF NOT EXISTS namespace_invites_made_by
    ON loom.namespace_invites (org, created_by);
CREATE INDEX IF NOT EXISTS namespace_invites_open
    ON loom.namespace_invites (org, namespace, created_at DESC, invite_id DESC)
    WHERE state = 'open';
CREATE INDEX IF NOT EXISTS namespace_invites_expires ON loom.namespace_invites (expires_at);
