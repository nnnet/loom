-- The state of a namespace's document vector index and of its postings under the Postgres
-- authority (server/core/vectors/index/pg_state.py): one row per (org, namespace, slot),
-- as the ClickHouse table loom.chunk_vector_state holds after FINAL. The slots are
-- `method`, `reset` and `build` (the index) and `terms` and `terms_reset` (the postings).
--
-- A row is updated in place by one INSERT ... ON CONFLICT DO UPDATE, which decides under
-- the row's lock: `written_at` is its version, a whole millisecond of Postgres's clock and
-- at least one millisecond after the row it replaces. A build row names its reset by that
-- millisecond, and a terms row its terms_reset.
--
-- The rows hold names, a method or state word, counters, version ids, and a cursor and
-- sampled keys that copy a loom.chunks key: no chunk text and no vector. A namespace's
-- rows are deleted with the namespace and with its org.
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
    (org, namespace, slot) WHERE slot IN ('method', 'reset', 'build');

-- The copy of the ClickHouse rows at the first boot under the Postgres authority, one
-- row: the last key its walk copied, and when the walk ended. No tenant data.
CREATE TABLE IF NOT EXISTS loom.chunk_vector_state_copy (
    id boolean PRIMARY KEY DEFAULT true CHECK (id),
    after_org text COLLATE "C" NOT NULL DEFAULT '',
    after_namespace text COLLATE "C" NOT NULL DEFAULT '',
    after_slot text COLLATE "C" NOT NULL DEFAULT '',
    ended_at timestamptz
);
