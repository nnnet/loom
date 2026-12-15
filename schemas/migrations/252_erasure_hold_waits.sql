-- Documents an erasure skipped because a legal hold covered them, until the release leg
-- runs the erasure's remaining steps for them (docs/architecture/legal-holds.md,
-- "Erasures and legal holds"). Addresses, hold numbers and the ledger's own scope values:
-- no title and no text. A row is written `waiting` by the saga's
-- `erasure_hold_waits.record` step and a new version `done` once the hold is released and
-- the steps ran; done rows are deleted by key, every version, 90 days after finished_at,
-- by the release leg. No TTL, which could leave an older `waiting` version as the FINAL
-- winner. No build before this one reads or writes the table.
CREATE TABLE IF NOT EXISTS loom.erasure_hold_waits
(
    `org` LowCardinality(String),
    `namespace` LowCardinality(String),
    `erasure_id` UUID,
    `source_uri` String,
    -- the document's first source: tag when recorded: attributes a waiting document to
    -- the holds covering it now
    `source_name` LowCardinality(String) DEFAULT '',
    `agent` LowCardinality(String) DEFAULT '-',
    -- a user_id scope: the erased user id (the ledger's own value)
    `user_id` String DEFAULT '-',
    `session_id` String DEFAULT '-',
    -- user_id | namespace | namespace_list | speaker
    `scope_type` LowCardinality(String),
    `reference` String DEFAULT '',
    -- the holds covering the document when recorded
    `hold_ids` Array(UInt32),
    `turns` UInt32 DEFAULT 0,
    `suppression_entry` String DEFAULT '',
    -- waiting | done
    `state` LowCardinality(String),
    `created_at` DateTime64(3, 'UTC') DEFAULT now64(3),
    `finished_at` Nullable(DateTime64(3, 'UTC')),
    `version` UInt64
)
ENGINE = ReplacingMergeTree(version)
ORDER BY (org, namespace, erasure_id, source_uri)
SETTINGS index_granularity = 1024, non_replicated_deduplication_window = 1000;
