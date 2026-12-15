-- Service-account tokens under the Postgres authority (server/auth/pg_service_accounts.py):
-- one row per (org, name), updated in place, naming who made the token, the subjects above
-- it (`lineage`) and whether it reads through its creator's grants. Copied from ClickHouse
-- at the upgrade's boot (server/core/pg_copy.py), revoked and expired rows too: a revocation
-- pass still reaches what their tokens made. No sweep: as in ClickHouse, rows are kept.
CREATE TABLE IF NOT EXISTS loom.service_accounts (
    org text COLLATE "C" NOT NULL,
    name text COLLATE "C" NOT NULL,
    sa_subject text NOT NULL,
    namespaces text[] NOT NULL DEFAULT '{}',
    roles text[] NOT NULL DEFAULT '{}',
    ttl_days bigint NOT NULL DEFAULT 0,
    created_by text NOT NULL,
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    expires_at timestamptz,
    revoked_at timestamptz,
    revoked_by text NOT NULL DEFAULT '',
    kind text NOT NULL DEFAULT 'service_account',
    client text NOT NULL DEFAULT '',
    inherit_creator_grants boolean NOT NULL DEFAULT true,
    ns_roles text NOT NULL DEFAULT '{}',
    lineage text[] NOT NULL DEFAULT '{}',
    saves_to text NOT NULL DEFAULT '',
    PRIMARY KEY (org, name)
);

-- The reads within an org: a token by its subject (the gate's creator read), a person's
-- tokens in any case (their list, the grant cascade) and the tokens naming a namespace.
CREATE INDEX IF NOT EXISTS service_accounts_subject ON loom.service_accounts (org, sa_subject);
CREATE INDEX IF NOT EXISTS service_accounts_creator
    ON loom.service_accounts (org, lower(created_by));
CREATE INDEX IF NOT EXISTS service_accounts_namespaces
    ON loom.service_accounts USING GIN (namespaces);
-- The revocation passes, which name no org: the tokens a subject made, directly or below
-- a token of theirs (a BitmapOr of the two).
CREATE INDEX IF NOT EXISTS service_accounts_made_by ON loom.service_accounts (created_by);
CREATE INDEX IF NOT EXISTS service_accounts_lineage
    ON loom.service_accounts USING GIN (lineage);

-- Bots and workload trusts under the Postgres authority (server/auth/pg_machines.py): one
-- row per (org, name), a name held in one org at a time (a save deletes its row in any
-- other org in the same transaction). `ns_roles` holds [namespace, role] pairs and
-- `claims` the trust's claim conditions. Copied from ClickHouse at the upgrade's boot.
CREATE TABLE IF NOT EXISTS loom.machine_identities (
    org text COLLATE "C" NOT NULL,
    name text COLLATE "C" NOT NULL,
    ns_roles jsonb NOT NULL DEFAULT '[]',
    public_keys text NOT NULL DEFAULT '',
    issuer text NOT NULL DEFAULT '',
    audience text NOT NULL DEFAULT '',
    claims jsonb NOT NULL DEFAULT '{}',
    active boolean NOT NULL,
    updated_by text NOT NULL DEFAULT '',
    updated_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    agent_claim text NOT NULL DEFAULT '',
    jwks_uri text NOT NULL DEFAULT '',
    max_token_s bigint NOT NULL DEFAULT 3600,
    max_agents bigint NOT NULL DEFAULT 1000,
    platform_admin boolean NOT NULL DEFAULT false,
    max_access_token_s bigint NOT NULL DEFAULT 3600,
    PRIMARY KEY (org, name)
);

-- The reads by name alone (a token exchange, a proof, the SCIM ancestry), and the active
-- trusts of an issuer (an exchange that names no client).
CREATE INDEX IF NOT EXISTS machine_identities_name ON loom.machine_identities (name);
CREATE INDEX IF NOT EXISTS machine_identities_issuer
    ON loom.machine_identities (issuer) WHERE active;
