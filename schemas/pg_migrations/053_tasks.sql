-- The task inbox's tasks under the Postgres authority (server/tasks/store/pg_tasks.py):
-- one row per task, its lease in its own columns (owner, fence, lease_until), with the
-- counts per (inbox, namespace, status, blocked_on) a statement trigger keeps, and the
-- stamp every write gives the row as its version and its event's seq. Briefs, outcomes
-- and titles quote code and issue text; the erasure step `pg_tasks.delete` removes them.

-- A task's version and its event's seq: microseconds since the epoch, drawn from a
-- sequence, so no two rows share one, the rows of one statement included. A draw more
-- than 100 ms behind the database clock tries an advisory lock and, holding it, moves the
-- sequence to the clock; a draw that misses the lock returns its own value and never
-- waits. The lock is the session's, released before the function returns, on an error
-- too: one held to the transaction's end would leave every other session's draws
-- behind the clock while the holder's transaction stays open (a row lock wait in the
-- UPDATE whose SET list drew the stamp, a slow COMMIT), and their writes would roll back
-- at the stamp-age check. The margin is far more than other sessions draw while a
-- catch-up runs, so a catch-up never sets the sequence below a value already drawn.
CREATE SEQUENCE IF NOT EXISTS loom.task_seq AS bigint;

CREATE OR REPLACE FUNCTION loom.task_stamp() RETURNS bigint
LANGUAGE plpgsql AS $$
DECLARE
    v bigint := nextval('loom.task_seq');
    held boolean := false;
BEGIN
    IF v >= (extract(epoch FROM clock_timestamp()) * 1000000)::bigint - 100000 THEN
        RETURN v;
    END IF;
    BEGIN
        held := pg_try_advisory_lock(hashtextextended('loom.task_stamp', 0));
        IF held THEN
            v := nextval('loom.task_seq');
            IF v < (extract(epoch FROM clock_timestamp()) * 1000000)::bigint - 100000 THEN
                v := setval('loom.task_seq', (extract(epoch FROM clock_timestamp()) * 1000000)::bigint);
            END IF;
            held := NOT pg_advisory_unlock(hashtextextended('loom.task_stamp', 0));
        END IF;
    -- A cancel or a statement timeout is query_canceled, which OTHERS leaves out. The
    -- pool's release does not unlock a session's advisory locks.
    EXCEPTION WHEN OTHERS OR query_canceled THEN
        IF held THEN
            PERFORM pg_advisory_unlock(hashtextextended('loom.task_stamp', 0));
        END IF;
        RAISE;
    END;
    RETURN v;
END
$$;

-- The values the wire and loom.task_events carry: ClickHouse's Enum8 and UInt columns.
-- Times are at the second ClickHouse's DateTime holds. `escalated_at` is set when the
-- triage sweep escalates the task, beside outcome's key; `ended_at` by the write that
-- moves it to done, failed, wont_do or cancelled, and cleared by one that moves it out.
CREATE TABLE IF NOT EXISTS loom.tasks (
    org text COLLATE "C" NOT NULL,
    inbox text COLLATE "C" NOT NULL,
    namespace text COLLATE "C" NOT NULL,
    task_id uuid NOT NULL,
    kind text COLLATE "C" NOT NULL,
    priority smallint NOT NULL DEFAULT 3 CHECK (priority BETWEEN 0 AND 255),
    disclosure text COLLATE "C" NOT NULL DEFAULT 'internal'
        CHECK (disclosure IN ('confidential', 'internal', 'public_ok')),
    status text COLLATE "C" NOT NULL CHECK (status IN ('triage', 'todo', 'in_progress',
        'blocked', 'deferred', 'done', 'wont_do', 'failed', 'cancelled')),
    reason text COLLATE "C" NOT NULL DEFAULT '',
    blocked_on text COLLATE "C" NOT NULL DEFAULT '',
    not_before timestamptz,
    resume_at timestamptz,
    deadline timestamptz,
    defer_count smallint NOT NULL DEFAULT 0 CHECK (defer_count BETWEEN 0 AND 255),
    title text COLLATE "C" NOT NULL,
    brief text COLLATE "C" NOT NULL DEFAULT '{}',
    from_agent text COLLATE "C" NOT NULL,
    from_subject text COLLATE "C" NOT NULL DEFAULT '',
    origin text COLLATE "C" NOT NULL DEFAULT '',
    parent_task_id uuid,
    idempotency_key text COLLATE "C" NOT NULL DEFAULT '',
    owner text COLLATE "C" NOT NULL DEFAULT '',
    attempt smallint NOT NULL DEFAULT 0 CHECK (attempt BETWEEN 0 AND 255),
    fence bigint NOT NULL DEFAULT 0 CHECK (fence BETWEEN 0 AND 4294967295),
    lease_until timestamptz,
    outcome text COLLATE "C" NOT NULL DEFAULT '{}',
    last_actor text COLLATE "C" NOT NULL DEFAULT '',
    created_at timestamptz NOT NULL,
    updated_at timestamptz NOT NULL,
    version bigint NOT NULL,
    escalated_at timestamptz,
    ended_at timestamptz,
    PRIMARY KEY (org, task_id)
) WITH (fillfactor = 80);
-- A heartbeat sets lease_until, version, updated_at and last_actor: no index below and no
-- predicate names one, so it is a HOT update while its page has room.
-- The create's dedup: one task per poster's key in an inbox.
CREATE UNIQUE INDEX IF NOT EXISTS tasks_key ON loom.tasks (org, inbox, from_subject, idempotency_key)
    WHERE idempotency_key <> '';
-- Pull and claim candidates, and inbox lists in work-queue order, per status.
CREATE INDEX IF NOT EXISTS tasks_queue ON loom.tasks (org, inbox, status, priority, created_at, task_id);
-- Newest-first inbox lists, and each count group's oldest task.
CREATE INDEX IF NOT EXISTS tasks_age
    ON loom.tasks (org, inbox, status, blocked_on, created_at DESC, task_id);
-- A poster's tasks (`posted_by_me`, which filters the exact subject on top). lower() folds
-- ASCII alone under COLLATE "C", as ClickHouse's lower does.
CREATE INDEX IF NOT EXISTS tasks_poster
    ON loom.tasks (org, lower(from_subject), status, priority, created_at, task_id);
-- An inbox list by poster, which matches the poster subject or the agent label: one index
-- per arm.
CREATE INDEX IF NOT EXISTS tasks_inbox_subject
    ON loom.tasks (org, inbox, from_subject, priority, created_at, task_id);
CREATE INDEX IF NOT EXISTS tasks_inbox_agent
    ON loom.tasks (org, inbox, from_agent, priority, created_at, task_id);
-- A namespace's erasure, by pages of task_id, and the in-use check of its name.
CREATE INDEX IF NOT EXISTS tasks_namespace ON loom.tasks (org, namespace, task_id);
-- The sweeps: leases in progress (lease_until is filtered, never indexed), deferred tasks
-- by resume time, unescalated triage per inbox, and ended tasks by when they ended.
CREATE INDEX IF NOT EXISTS tasks_leased ON loom.tasks (org, task_id) WHERE status = 'in_progress';
CREATE INDEX IF NOT EXISTS tasks_resume ON loom.tasks (resume_at) WHERE status = 'deferred';
CREATE INDEX IF NOT EXISTS tasks_triage ON loom.tasks (org, inbox, created_at)
    WHERE status = 'triage' AND escalated_at IS NULL;
CREATE INDEX IF NOT EXISTS tasks_ended ON loom.tasks (ended_at) WHERE ended_at IS NOT NULL;
-- Rewritten at every transition and heartbeat: vacuumed by a fixed count of dead rows.
ALTER TABLE loom.tasks
    SET (autovacuum_vacuum_scale_factor = 0, autovacuum_vacuum_threshold = 10000);

-- The tasks per (inbox, namespace, status, blocked_on), each group spread over 16 shards
-- by task id, so the claims of one busy inbox change 16 rows and not one. Only the
-- triggers below write it; a row stays at 0 when its group empties, and a read sums the
-- groups above 0.
CREATE TABLE IF NOT EXISTS loom.task_counts (
    org text COLLATE "C" NOT NULL,
    inbox text COLLATE "C" NOT NULL,
    namespace text COLLATE "C" NOT NULL,
    status text COLLATE "C" NOT NULL,
    blocked_on text COLLATE "C" NOT NULL,
    shard smallint NOT NULL CHECK (shard BETWEEN 0 AND 15),
    n bigint NOT NULL,
    PRIMARY KEY (org, inbox, namespace, status, blocked_on, shard)
) WITH (fillfactor = 80);
-- task.counts for a namespace, its erasure and org deletion.
CREATE INDEX IF NOT EXISTS task_counts_namespace ON loom.task_counts (org, namespace);
ALTER TABLE loom.task_counts
    SET (autovacuum_vacuum_scale_factor = 0, autovacuum_vacuum_threshold = 1000);

-- Each statement on loom.tasks adds each new row's group and subtracts each old row's,
-- for the rows whose group changed only, upserted in key order, so two single-statement
-- writes never wait on each other's counter rows in opposite orders. hashtext gives a
-- signed int4, so the shard is its low four bits, not a `%`, which keeps the sign.
CREATE OR REPLACE FUNCTION loom.task_counts_apply() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP = 'INSERT' THEN
        INSERT INTO loom.task_counts AS c (org, inbox, namespace, status, blocked_on, shard, n)
        SELECT org, inbox, namespace, status, blocked_on, hashtext(task_id::text) & 15, count(*)
        FROM new_rows GROUP BY 1, 2, 3, 4, 5, 6 ORDER BY 1, 2, 3, 4, 5, 6
        ON CONFLICT (org, inbox, namespace, status, blocked_on, shard)
        DO UPDATE SET n = c.n + excluded.n;
    ELSIF TG_OP = 'DELETE' THEN
        INSERT INTO loom.task_counts AS c (org, inbox, namespace, status, blocked_on, shard, n)
        SELECT org, inbox, namespace, status, blocked_on, hashtext(task_id::text) & 15, -count(*)
        FROM old_rows GROUP BY 1, 2, 3, 4, 5, 6 ORDER BY 1, 2, 3, 4, 5, 6
        ON CONFLICT (org, inbox, namespace, status, blocked_on, shard)
        DO UPDATE SET n = c.n + excluded.n;
    ELSE
        INSERT INTO loom.task_counts AS c (org, inbox, namespace, status, blocked_on, shard, n)
        SELECT org, inbox, namespace, status, blocked_on, shard, sum(d)
        FROM (
            SELECT o.org, o.inbox, o.namespace, o.status, o.blocked_on,
                   hashtext(o.task_id::text) & 15 AS shard, -1 AS d
            FROM old_rows o JOIN new_rows w ON w.org = o.org AND w.task_id = o.task_id
            WHERE (o.inbox, o.namespace, o.status, o.blocked_on)
                IS DISTINCT FROM (w.inbox, w.namespace, w.status, w.blocked_on)
            UNION ALL
            SELECT w.org, w.inbox, w.namespace, w.status, w.blocked_on,
                   hashtext(w.task_id::text) & 15, 1
            FROM old_rows o JOIN new_rows w ON w.org = o.org AND w.task_id = o.task_id
            WHERE (o.inbox, o.namespace, o.status, o.blocked_on)
                IS DISTINCT FROM (w.inbox, w.namespace, w.status, w.blocked_on)
        ) moved
        GROUP BY 1, 2, 3, 4, 5, 6 HAVING sum(d) <> 0 ORDER BY 1, 2, 3, 4, 5, 6
        ON CONFLICT (org, inbox, namespace, status, blocked_on, shard)
        DO UPDATE SET n = c.n + excluded.n;
    END IF;
    RETURN NULL;
END
$$;

DROP TRIGGER IF EXISTS task_counts_insert ON loom.tasks;
CREATE TRIGGER task_counts_insert AFTER INSERT ON loom.tasks
    REFERENCING NEW TABLE AS new_rows
    FOR EACH STATEMENT EXECUTE FUNCTION loom.task_counts_apply();
DROP TRIGGER IF EXISTS task_counts_update ON loom.tasks;
CREATE TRIGGER task_counts_update AFTER UPDATE ON loom.tasks
    REFERENCING OLD TABLE AS old_rows NEW TABLE AS new_rows
    FOR EACH STATEMENT EXECUTE FUNCTION loom.task_counts_apply();
DROP TRIGGER IF EXISTS task_counts_delete ON loom.tasks;
CREATE TRIGGER task_counts_delete AFTER DELETE ON loom.tasks
    REFERENCING OLD TABLE AS old_rows
    FOR EACH STATEMENT EXECUTE FUNCTION loom.task_counts_apply();
