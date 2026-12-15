-- Under the Postgres authority, one row per verified upload
-- (server/knowledge/store/pg_uploads.py): the scoped identity a caller names in
-- knowledge.ingest, with loom.knowledge_uploads' columns. The bytes are an original in
-- loom.document_blobs; the row holds them from the originals sweep until `expires_at`, and
-- the retention sweep deletes it 7 days after that, as ClickHouse's TTL does. The first
-- boot under the Postgres authority copies the unexpired ClickHouse rows
-- (`server/knowledge/app/uploads_boot.py`).
CREATE TABLE IF NOT EXISTS loom.knowledge_uploads (
    org text COLLATE "C" NOT NULL,
    namespace text COLLATE "C" NOT NULL,
    upload_id uuid NOT NULL,
    sha256 text COLLATE "C" NOT NULL,
    size bigint NOT NULL,
    filename text NOT NULL DEFAULT '',
    content_type text NOT NULL DEFAULT '',
    format text NOT NULL DEFAULT '',
    agent text NOT NULL DEFAULT '-',
    user_id text COLLATE "C" NOT NULL DEFAULT '-',
    session_id text NOT NULL DEFAULT '-',
    actor text NOT NULL DEFAULT '',
    source_class text NOT NULL DEFAULT '',
    created_at timestamptz NOT NULL DEFAULT now(),
    expires_at timestamptz NOT NULL,
    PRIMARY KEY (org, namespace, upload_id)
);
-- The originals a namespace's unexpired uploads hold, and another user's of a pair.
CREATE INDEX IF NOT EXISTS knowledge_uploads_by_sha
    ON loom.knowledge_uploads (org, namespace, sha256);
-- A user erasure's uploads across the org's namespaces.
CREATE INDEX IF NOT EXISTS knowledge_uploads_by_user ON loom.knowledge_uploads (org, user_id);
-- The retention sweep, oldest expiry first.
CREATE INDEX IF NOT EXISTS knowledge_uploads_by_expiry ON loom.knowledge_uploads (expires_at);
-- Swept as a queue: vacuumed by a fixed count of dead rows.
ALTER TABLE loom.knowledge_uploads
    SET (autovacuum_vacuum_scale_factor = 0, autovacuum_vacuum_threshold = 1000);
