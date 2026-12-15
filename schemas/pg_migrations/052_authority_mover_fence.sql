-- The freeze and the fence `loom authority migrate --apply` puts on the deployment
-- (docs/architecture/authority-migration.md), on the copy's row: the epoch at which the
-- freeze records `migrating` in ClickHouse, written before that record, so `--abort`
-- undoes only a freeze of this copy; the user and the host lists it could connect
-- from, written once before the fence locks it, so a run after a stop gives back the
-- lists the user had before the first lock; and the ClickHouse time the lock held on
-- every server, from which the switch checks that no statement of the user ran.
-- `--abort` gives the user back these lists and deletes the row with the copy.
ALTER TABLE loom.authority_mover_copy
    ADD COLUMN IF NOT EXISTS frozen_epoch bigint,
    ADD COLUMN IF NOT EXISTS fenced_user text,
    ADD COLUMN IF NOT EXISTS fenced_hosts jsonb,
    ADD COLUMN IF NOT EXISTS fenced_at timestamptz
        CHECK (
            (fenced_user IS NULL) = (fenced_hosts IS NULL)
            AND (fenced_at IS NULL OR fenced_user IS NOT NULL)
        );
