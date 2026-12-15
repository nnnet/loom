-- Every reader of a revision reads `loom.memory_journal` from this file on
-- (docs/architecture/storage-authority.md, "The journal and the vector stage"). What the
-- journal may lack, each namespace's floor says; the redactions applied before it, the
-- redaction rows hold. Each delivery an older build wrote is pointed at a journal copy of
-- its revision by the next boot, once the current hour's partition exists
-- (`pg_memory.point_old_deliveries`).

-- Each namespace's floor starts at its generation: the journal may lack any revision
-- committed before this file, and holds every one after it.
INSERT INTO loom.memory_journal_floor AS f (org, namespace, through_seq)
SELECT org, scope, generation FROM loom.scope_generations WHERE org <> '' AND scope <> '*'
ON CONFLICT (org, namespace) DO UPDATE
SET through_seq = GREATEST(f.through_seq, EXCLUDED.through_seq);

-- Each redaction an older build applied, for a reconcile after a ClickHouse restore and the
-- history reads of ClickHouse's rows. The partition worker deletes those past the journal's
-- horizon.
INSERT INTO loom.memory_redactions
    (org, memory_id, version, namespace, agent, user_id, session_id, redacted_at, reason)
SELECT org, memory_id, version, namespace, coalesce(agent, row->>'agent', ''), user_id,
       coalesce(session_id, row->>'session_id', ''),
       coalesce(redacted_at, row->>'redacted_at')::timestamp AT TIME ZONE 'UTC',
       coalesce(redaction_reason, row->>'redaction_reason', '')
FROM loom.memory_revisions
WHERE coalesce(redacted_at, row->>'redacted_at') IS NOT NULL
ON CONFLICT (org, memory_id, version) DO NOTHING;
