-- loom:online-index loom.jobs_by_thread ON loom.jobs (org, kind, namespace, (payload->>'thread_id')) WHERE (payload->>'thread_id') IS NOT NULL
CREATE INDEX CONCURRENTLY jobs_by_thread ON loom.jobs
USING btree (org COLLATE "C", kind COLLATE "C", namespace COLLATE "C", (payload->>'thread_id') COLLATE "C")
WHERE (payload->>'thread_id') IS NOT NULL;
