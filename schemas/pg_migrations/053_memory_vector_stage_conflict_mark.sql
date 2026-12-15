-- The conflict resolver's mark of the search document whose vectors a writer staged
-- (`loom.memory_embeddings.conflict_checked_at`): the publication lanes send the document
-- with it. NULL for a document that carries none. The stage is emptied by a crash, so a
-- row staged before this column existed has none either.
ALTER TABLE loom.memory_vector_stage ADD COLUMN IF NOT EXISTS conflict_checked_at timestamptz;
