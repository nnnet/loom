-- The learnings queue under the Postgres authority: the candidates a person promotes or
-- rejects (ClickHouse's loom.learnings_queue) and the people whose turns back an
-- assistant rule (loom.learnings_supporters). docs/architecture/storage-layout.md places
-- both tables. Every write of them holds the org's definition lock shared and each
-- transaction of their erasure step holds it alone (`pg.DEFINITION_LOCK_KEY`).

-- One row per candidate, its latest version. `support_*` count an assistant rule's
-- supporter rows (the people, their sessions, the writers and the sum of their
-- confidences), kept by the transactions that write the supporters. No index key,
-- INCLUDE list or predicate names a counter, so a counter update can be a HOT update:
-- fillfactor 80 leaves a page room for about five new versions of a row.
CREATE TABLE IF NOT EXISTS loom.learning_candidates (
    org text COLLATE "C" NOT NULL,
    namespace text COLLATE "C" NOT NULL,
    candidate_id uuid NOT NULL,
    memory_key text COLLATE "C" NOT NULL,
    memory_type text NOT NULL,
    proposed_value text NOT NULL,
    supporter_count integer NOT NULL DEFAULT 0,
    confidence_avg real NOT NULL DEFAULT 0,
    supporters text[] NOT NULL DEFAULT '{}',
    rationale text NOT NULL DEFAULT '',
    status text COLLATE "C" NOT NULL CHECK (status IN ('pending', 'promoted', 'rejected')),
    proposed_at timestamptz NOT NULL,
    decided_at timestamptz,
    decided_by text NOT NULL DEFAULT '',
    decision_reason text NOT NULL DEFAULT '',
    version bigint NOT NULL,
    source_kind text COLLATE "C" NOT NULL DEFAULT 'memory_supporters',
    seeded_from_msg_id text,
    seeded_from_thread_id text,
    agent text COLLATE "C" NOT NULL DEFAULT '',
    source_resource_id text COLLATE "C" NOT NULL DEFAULT '',
    evidence text NOT NULL DEFAULT '',
    -- Set by the boot's copy of a ClickHouse row, and by no writer.
    copied_at timestamptz,
    support_users integer NOT NULL DEFAULT 0,
    support_sessions integer NOT NULL DEFAULT 0,
    support_writers integer NOT NULL DEFAULT 0,
    support_confidence double precision NOT NULL DEFAULT 0,
    PRIMARY KEY (org, namespace, candidate_id)
) WITH (
    fillfactor = 80,
    -- Vacuumed by fixed counts, inserts too, so the pages that new rows, decisions and
    -- counter updates dirty are soon all-visible again for the index-only reads.
    autovacuum_vacuum_scale_factor = 0,
    autovacuum_vacuum_threshold = 1000,
    autovacuum_vacuum_insert_scale_factor = 0,
    autovacuum_vacuum_insert_threshold = 1000
);
-- A namespace's candidates of one status, newest first.
CREATE INDEX IF NOT EXISTS learning_candidates_by_status
    ON loom.learning_candidates (org, namespace, status, proposed_at DESC);
-- The rollups: a member's by its namespaces, and the org's of every kind.
CREATE INDEX IF NOT EXISTS learning_candidates_by_kind
    ON loom.learning_candidates (org, namespace, source_kind, status);
-- The candidates of one key: whether a rule is promoted, and the candidate to promote.
CREATE INDEX IF NOT EXISTS learning_candidates_by_key
    ON loom.learning_candidates (org, namespace, memory_key);
-- A namespace's open curator drafts, oldest first.
CREATE INDEX IF NOT EXISTS learning_candidates_open_drafts
    ON loom.learning_candidates (org, namespace, proposed_at, candidate_id)
    WHERE source_kind = 'curator_draft' AND status = 'pending' AND proposed_value <> '';
-- A namespace's decided curator drafts, by when.
CREATE INDEX IF NOT EXISTS learning_candidates_decided_drafts
    ON loom.learning_candidates (org, namespace, decided_at)
    WHERE source_kind = 'curator_draft' AND status <> 'pending';
-- The private candidates that hold their text, in candidate order.
CREATE INDEX IF NOT EXISTS learning_candidates_private
    ON loom.learning_candidates (org, namespace, candidate_id)
    WHERE proposed_value <> ''
        AND source_kind IN ('knowledge_gap', 'query_history', 'curator_draft');
-- The org's rollup of one kind.
CREATE INDEX IF NOT EXISTS learning_candidates_org_kind
    ON loom.learning_candidates (org, source_kind, namespace, candidate_id) INCLUDE (status);
-- The curator drafts that answer a missing-knowledge report and hold their text: what a
-- user erasure and its census check against the reports the org still holds.
CREATE INDEX IF NOT EXISTS learning_candidates_report_drafts
    ON loom.learning_candidates (org, namespace, candidate_id) INCLUDE (source_resource_id)
    WHERE source_kind = 'curator_draft' AND proposed_value <> ''
        AND source_resource_id LIKE 'report:%';

-- One row per (candidate, user, session) that backed an assistant rule, with the
-- bounded quotes. No foreign key to its candidate: a ClickHouse filing wrote the
-- supporter row first, and the boot's copy moves it as it is.
CREATE TABLE IF NOT EXISTS loom.learning_supporters (
    org text COLLATE "C" NOT NULL,
    namespace text COLLATE "C" NOT NULL,
    agent text COLLATE "C" NOT NULL DEFAULT '',
    candidate_id uuid NOT NULL,
    user_id text COLLATE "C" NOT NULL,
    session_id text COLLATE "C" NOT NULL,
    actor text COLLATE "C" NOT NULL DEFAULT '',
    confidence real NOT NULL,
    asked text NOT NULL,
    said text NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (org, namespace, candidate_id, user_id, session_id)
);
-- A candidate's first supporters and earliest quotes.
CREATE INDEX IF NOT EXISTS learning_supporters_by_time
    ON loom.learning_supporters (org, namespace, candidate_id, created_at, user_id, session_id);
-- Whether another supporter row of a candidate names a writer.
CREATE INDEX IF NOT EXISTS learning_supporters_by_actor
    ON loom.learning_supporters (org, namespace, candidate_id, actor);
-- A user's supporter rows across the org, for the user's erasure and its census.
CREATE INDEX IF NOT EXISTS learning_supporters_by_user
    ON loom.learning_supporters (org, user_id, namespace, candidate_id, session_id);
