-- The state of a namespace's document vector index and of its postings under the Postgres
-- authority: one row per (org, namespace, slot), as the ClickHouse table
-- loom.chunk_vector_state holds after FINAL. The slots are `method`, `reset`, `build`,
-- `purge` and `purge_due` (the index) and `terms` and `terms_reset` (the postings). A row
-- is updated in place, and `written_at` is its version:
-- server/core/vectors/index/pg_state.py says how a write decides it.
--
-- The rows hold names, a method or state word, counters, version ids, and a cursor and
-- sampled keys that copy a loom.chunks key: no chunk text and no vector. An org's rows
-- are deleted with the org.
CREATE TABLE IF NOT EXISTS loom.chunk_vector_state (
    org text COLLATE "C" NOT NULL,
    namespace text COLLATE "C" NOT NULL,
    slot text COLLATE "C" NOT NULL,
    value text NOT NULL DEFAULT '',
    detail jsonb NOT NULL DEFAULT '{}',
    actor text NOT NULL DEFAULT '',
    written_at timestamptz NOT NULL,
    PRIMARY KEY (org, namespace, slot)
) WITH (fillfactor = 80);

-- The index's slots alone: the build's read of every namespace, a search's read of an
-- org and the graph-bytes sums never read a postings row, which are most of an org's
-- rows. No indexed column changes on an update, so a rewritten row stays HOT.
CREATE INDEX IF NOT EXISTS chunk_vector_state_build ON loom.chunk_vector_state
    (org, namespace, slot)
    WHERE slot IN ('method', 'reset', 'build', 'purge', 'purge_due');

-- The copy of the ClickHouse rows at the first boot under the Postgres authority, one
-- row: the last key its walk copied, and when the walk ended. No tenant data.
CREATE TABLE IF NOT EXISTS loom.chunk_vector_state_copy (
    id boolean PRIMARY KEY DEFAULT true CHECK (id),
    after_org text COLLATE "C" NOT NULL DEFAULT '',
    after_namespace text COLLATE "C" NOT NULL DEFAULT '',
    after_slot text COLLATE "C" NOT NULL DEFAULT '',
    ended_at timestamptz
);
