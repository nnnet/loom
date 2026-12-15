-- loom.erasure_requests.storage_clear_at: when the rows a completed erasure deleted had
-- left every active part. An erasure deletes from the wide tables with a lightweight
-- delete, whose rows stay in their parts, and in every backup of them, until a rewrite. The
-- compaction pass (`erasure_reclaim`) rewrites every masked part and then stamps the
-- receipts of the erasures completed before it started, except those whose saga deletes a
-- table it left masked, which wait for a mask created after the erasure to finish there.
-- NULL until then; a run of the saga again writes rows without it, so a later pass stamps
-- again. The first pass after this build stamps the erasures completed before it.
ALTER TABLE loom.erasure_requests
    ADD COLUMN IF NOT EXISTS `storage_clear_at` Nullable(DateTime) DEFAULT NULL;
