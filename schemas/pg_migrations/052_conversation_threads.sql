-- Each conversation thread's metadata under the Postgres authority: one head per
-- (org, namespace, thread_id), changed in place (server/knowledge/store/pg_threads.py).
-- `metadata` is the JSON text the request path stores, kept byte for byte. `created_at`
-- and `updated_at` are whole seconds, and `updated_at` rises with every write of the head.
-- `projected` says whether ClickHouse's `loom.conversation_threads`, the head's
-- projection, may hold a row of it with more than its key, agent, user and times: set
-- once the head shows the titler's work (a title, or its refusal mark) or is copied from
-- a ClickHouse row holding a title, metadata or a run, and never cleared. A title,
-- metadata, run or `projected` change touches no indexed column, so it stays a HOT update.
CREATE TABLE IF NOT EXISTS loom.conversation_threads (
    org text COLLATE "C" NOT NULL,
    namespace text COLLATE "C" NOT NULL,
    thread_id text COLLATE "C" NOT NULL,
    agent text COLLATE "C" NOT NULL,
    user_id text COLLATE "C" NOT NULL DEFAULT '-',
    run_id text COLLATE "C" NOT NULL DEFAULT '-',
    title text NOT NULL DEFAULT '',
    metadata text NOT NULL DEFAULT '{}',
    created_at timestamptz NOT NULL,
    updated_at timestamptz NOT NULL,
    projected boolean NOT NULL DEFAULT false,
    PRIMARY KEY (org, namespace, thread_id)
) WITH (fillfactor = 80);
-- A user's heads in key order: the user's erasure and census.
CREATE INDEX IF NOT EXISTS conversation_threads_by_user
    ON loom.conversation_threads (org, user_id, namespace, thread_id);
-- A namespace's heads by age: the retention walk.
CREATE INDEX IF NOT EXISTS conversation_threads_by_age
    ON loom.conversation_threads (org, namespace, created_at, thread_id);

-- How far the copy of ClickHouse's thread rows into the heads has gone, one row:
-- `copied_through` once it ended; while a walk is under way, its start and the last
-- (org, namespace, thread_id) it copied. No row is a copy that has not ended.
CREATE TABLE IF NOT EXISTS loom.threads_backfill (
    id boolean PRIMARY KEY DEFAULT true CHECK (id),
    copied_through timestamptz,
    walk_started timestamptz,
    walk_org text COLLATE "C" NOT NULL DEFAULT '',
    walk_namespace text COLLATE "C" NOT NULL DEFAULT '',
    walk_thread text COLLATE "C" NOT NULL DEFAULT ''
);
