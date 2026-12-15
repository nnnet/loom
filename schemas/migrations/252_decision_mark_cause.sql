-- A document can rest on a decision (`rests_on`) and be marked when it changes (`decision`).
-- Appending an enum value is a metadata change, also on a sorting-key column. The view's
-- query is applied again so its declared `kind` type follows the tables'.
ALTER TABLE loom.document_link_targets
    MODIFY COLUMN `kind` Enum8('derived_from' = 1, 'replaces' = 2, 'rests_on' = 3);
ALTER TABLE loom.document_links
    MODIFY COLUMN `kind` Enum8('derived_from' = 1, 'replaces' = 2, 'rests_on' = 3);
ALTER TABLE loom.document_link_targets_mv MODIFY QUERY
SELECT
    org,
    target_namespace,
    target_key,
    kind,
    namespace,
    source_uri,
    edge_id,
    agent,
    user_id,
    session_id,
    actor,
    target_user_id,
    tombstoned_at,
    version
FROM loom.document_links
WHERE target_key != 0;
ALTER TABLE loom.document_open_marks
    MODIFY COLUMN `cause` Enum8('code' = 1, 'source' = 2, 'decision' = 3);
ALTER TABLE loom.document_marks
    MODIFY COLUMN `cause` Enum8('code' = 1, 'source' = 2, 'decision' = 3);
ALTER TABLE loom.document_mark_events
    MODIFY COLUMN `cause` Enum8('code' = 1, 'source' = 2, 'decision' = 3);
