-- The exact tombstones a completed heal or targeted backfill wrote at a Git head.
-- The branch comparison uses this evidence without treating any other writer's
-- tombstones as settled. This table is separate from the index status watermarks.
CREATE TABLE IF NOT EXISTS loom.code_repair_done
(
    `org` LowCardinality(String),
    `namespace` LowCardinality(String),
    `head` FixedString(40),
    `path` String,
    `source` LowCardinality(String),
    `model` LowCardinality(String),
    `qualified_name` String,
    `row_id` String,
    `version` UInt64
)
ENGINE = ReplacingMergeTree
ORDER BY (org, namespace, head, path, source, model, qualified_name, row_id, version)
SETTINGS index_granularity = 8192, non_replicated_deduplication_window = 1000;
