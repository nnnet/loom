-- The deployment's knowledge mirror latch under the Postgres authority, at most one row
-- and no seed: a missing row and a NULL `set_at` both read absent
-- (docs/architecture/document-sources.md, The session rule). `set_at` is when Postgres
-- first held the latch. `keeper_copied_at` is when a boot copied the KeeperMap latch
-- (`server/knowledge/app/latch_boot.py`); a boot that finds it set copies nothing. An
-- eraser clears `set_at` and keeps the row and its marker, so no later boot copies a
-- Keeper latch back over the erasure.
CREATE TABLE IF NOT EXISTS loom.knowledge_mirror_latch (
    id smallint PRIMARY KEY CHECK (id = 0),
    set_at timestamptz,
    keeper_copied_at timestamptz
);
