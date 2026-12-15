-- Under the Postgres authority, the task events not yet in ClickHouse's loom.task_events
-- (server/tasks/store/pg_task_outbox.py): the commit that writes a task's transition
-- inserts its event's row here, and the `task_event_send` pass claims rows by lease, sends
-- them in one insert and deletes them once they landed. `row` is the event as JSON text,
-- notes and reasons included, which quote code and issue text; the erasure step
-- `pg_task_outbox.delete` removes a namespace's rows.
--
-- `lease_until` is NULL until a claim, the end of the last claim's lease after it, and
-- 'infinity' once ClickHouse refused the row LOOM_PG_DELIVERY_MAX_ATTEMPTS times
-- (`attempts`, `last_error`): parked, sent by no pass. Parking keeps in `fenced_until`
-- the time its last send started by: that send may still land within the insert bound,
-- so an erasure waits it out and no claim takes the row before it. `seq` is the event's,
-- from loom.task_stamp(), so it is unique.
CREATE TABLE IF NOT EXISTS loom.task_outbox (
    org text COLLATE "C" NOT NULL,
    seq bigint NOT NULL,
    namespace text COLLATE "C" NOT NULL,
    inbox text COLLATE "C" NOT NULL,
    from_subject text COLLATE "C" NOT NULL,
    task_id uuid NOT NULL,
    row text COLLATE "C" NOT NULL,
    lease_until timestamptz,
    fenced_until timestamptz,
    attempts integer NOT NULL DEFAULT 0,
    last_error text NOT NULL DEFAULT '',
    PRIMARY KEY (org, seq),
    CHECK (lease_until <> 'infinity' OR fenced_until IS NOT NULL)
) WITH (fillfactor = 45, autovacuum_vacuum_scale_factor = 0, autovacuum_vacuum_threshold = 10000);

-- The pass's claim, oldest seq first across orgs. No index holds lease_until or attempts,
-- and only outbox_fenced's predicate reads fenced_until, which only parking sets, so a
-- claim and a counted refusal that does not park are HOT updates where the row's page has
-- room for its new version: fillfactor 45 keeps room for one more version of each row a
-- page holds, and every row is claimed about once, within a second of its insert.
CREATE INDEX IF NOT EXISTS outbox_seq ON loom.task_outbox (seq);
-- The parked rows, for the backlog's count without reading the whole table: a parked row
-- always has a fence, and few rows do.
CREATE INDEX IF NOT EXISTS outbox_fenced ON loom.task_outbox (seq)
    WHERE fenced_until IS NOT NULL;
-- Each cursor scope's bound, its oldest unsent seq: an inbox's, and a poster's.
CREATE INDEX IF NOT EXISTS outbox_inbox ON loom.task_outbox (org, inbox, seq);
CREATE INDEX IF NOT EXISTS outbox_poster ON loom.task_outbox (org, from_subject, seq);
-- task.history's events not yet sent.
CREATE INDEX IF NOT EXISTS outbox_task ON loom.task_outbox (org, task_id, seq);
