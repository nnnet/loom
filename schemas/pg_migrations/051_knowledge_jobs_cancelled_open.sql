-- loom:online-index loom.knowledge_jobs_cancelled_open ON loom.knowledge_jobs (org, namespace, source_uri, created_at, ingestion_id) WHERE cancel_requested_at IS NOT NULL AND (state = 'pending' OR state = 'processing')
CREATE INDEX CONCURRENTLY knowledge_jobs_cancelled_open ON loom.knowledge_jobs
USING btree (org COLLATE "C", namespace COLLATE "C", source_uri COLLATE "C", created_at, ingestion_id COLLATE "C")
WHERE cancel_requested_at IS NOT NULL AND (state = 'pending' OR state = 'processing');
