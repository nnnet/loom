-- The people an identity provider provisions over SCIM 2.0 under the Postgres authority
-- (server/auth/pg_scim.py): one row per (org, id), updated in place under the user's lease.
-- The cell's SCIM token writes under org '' with the id `scim.user_id` makes (uuid5 of the
-- email), so a deactivation keeps the email out of every org. Every text value is stored
-- escaped (`pg.escape_text`), so a row whose userName, email or subjects hold a NUL or a
-- lone surrogate is kept: a deactivated row is the only thing that keeps an email with no
-- account out. Copied from ClickHouse at the upgrade's boot (server/core/pg_copy.py), every
-- row, deleted and deactivated ones too. No sweep: as in ClickHouse, rows are kept.
CREATE TABLE IF NOT EXISTS loom.scim_users (
    org text COLLATE "C" NOT NULL DEFAULT '',
    id text COLLATE "C" NOT NULL,
    user_name text NOT NULL,
    email text NOT NULL,
    emails text NOT NULL DEFAULT '[]',
    addresses text[] NOT NULL DEFAULT '{}',
    work_addresses text[] NOT NULL DEFAULT '{}',
    active boolean NOT NULL,
    deleted boolean NOT NULL DEFAULT false,
    subjects text[] NOT NULL DEFAULT '{}',
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    updated_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (org, id)
);

-- A userName in any case (a provider's filter, and the check that no other live user holds
-- it), and the live users in userName order, with their count, for a listing page.
CREATE INDEX IF NOT EXISTS scim_users_user_name_folded
    ON loom.scim_users (org, lower(user_name)) WHERE NOT deleted;
CREATE INDEX IF NOT EXISTS scim_users_user_name
    ON loom.scim_users (org, user_name, id) WHERE NOT deleted;
-- A listing filtered by an address among the `emails` entries, or among the work ones.
CREATE INDEX IF NOT EXISTS scim_users_addresses ON loom.scim_users USING GIN (addresses);
CREATE INDEX IF NOT EXISTS scim_users_work_addresses
    ON loom.scim_users USING GIN (work_addresses);
-- Whether another deactivated user's email reaches a subject a reactivation would let go.
CREATE INDEX IF NOT EXISTS scim_users_inactive
    ON loom.scim_users (org, email) WHERE NOT active;
-- The subjects a deleted user's row names, for a restore.
CREATE INDEX IF NOT EXISTS scim_users_subjects ON loom.scim_users USING GIN (subjects);
