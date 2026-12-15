-- Rows ClickHouse acknowledged that no confirm has yet seen on every replica
-- (`server/core/unconfirmed.py`), on a replicated ClickHouse only. A clear of a searched
-- delivery that no confirm covered inserts one marker per cleared delivery per searched
-- table, with its revision's `seq`; a direct write inserts one per table, namespace and
-- partition of its insert, with no `seq`. `witness` is the witness row's sort key after
-- org and namespace, as text, and `version` its version (0 for a table whose rows carry
-- none): ids, never values. A publication lane's sweep deletes a marker once a confirm
-- sees its row on every replica, or, past the insert bound, the same answer on every
-- replica; an erasure deletes the markers of the revisions it deletes, and a namespace's
-- erasure every marker of the namespace. A search's barrier captures the newest marker
-- of its namespaces.
CREATE TABLE IF NOT EXISTS loom.memory_unconfirmed (
    org text COLLATE "C" NOT NULL,
    namespace text COLLATE "C" NOT NULL,
    id bigint GENERATED ALWAYS AS IDENTITY,
    tbl text COLLATE "C" NOT NULL,
    witness jsonb NOT NULL,
    version bigint NOT NULL,
    user_id text COLLATE "C" NOT NULL DEFAULT '-',
    seq bigint,
    marked_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (org, namespace, id)
) WITH (autovacuum_vacuum_scale_factor = 0, autovacuum_vacuum_threshold = 1000);
-- The sweep reads the oldest markers first.
CREATE INDEX IF NOT EXISTS memory_unconfirmed_oldest ON loom.memory_unconfirmed (marked_at);
-- The barrier reads an org's newest marker when a search names no namespace.
CREATE INDEX IF NOT EXISTS memory_unconfirmed_newest ON loom.memory_unconfirmed (org, id);
