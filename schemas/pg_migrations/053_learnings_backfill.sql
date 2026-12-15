-- The boot's copy of the learnings queue rows a ClickHouse-only build left in
-- loom.learnings_queue and loom.learnings_supporters (server/memory/app/learnings_boot.py).

-- One row: when a process listed the namespaces that hold such rows, and when every listed
-- namespace was copied. Written on the first boot under the Postgres authority, and never
-- cleared.
CREATE TABLE IF NOT EXISTS loom.learnings_backfill (
    id boolean PRIMARY KEY DEFAULT true CHECK (id),
    listed_at timestamptz,
    copied_through timestamptz
);

-- One row per (org, namespace) the listing found, with when a process copied it.
CREATE TABLE IF NOT EXISTS loom.learnings_backfill_scopes (
    org text COLLATE "C" NOT NULL,
    namespace text COLLATE "C" NOT NULL,
    copied_at timestamptz,
    PRIMARY KEY (org, namespace)
);
