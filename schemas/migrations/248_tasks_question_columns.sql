-- The asking run and the person a question task is for, computed from the task's brief by
-- ClickHouse on every insert, so a row written by any build carries them. '' on every task
-- of another kind. Old rows compute them on read. Read by question.ask (the per-run limit),
-- run.get (a run's questions) and task.counts / task.list (for_me).
ALTER TABLE loom.tasks ADD COLUMN IF NOT EXISTS `q_run_namespace` String
    MATERIALIZED if(kind = 'question', JSONExtractString(brief, 'run_namespace'), '');
ALTER TABLE loom.tasks ADD COLUMN IF NOT EXISTS `q_run_id` String
    MATERIALIZED if(kind = 'question', JSONExtractString(brief, 'run_id'), '');
ALTER TABLE loom.tasks ADD COLUMN IF NOT EXISTS `q_addressed_to` String
    MATERIALIZED if(kind = 'question', JSONExtractString(brief, 'addressed_to'), '');
ALTER TABLE loom.tasks ADD INDEX IF NOT EXISTS q_run_id_bloom_idx q_run_id TYPE bloom_filter(0.01) GRANULARITY 1;
