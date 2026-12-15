"""Under the Postgres authority a compiler-tier upload (`code.scip_ingest`'s batch) is a job
(`loom.jobs`) of kind `code_scip`, with a hash row per recorded part
(`loom.job_part_hashes`). Its store, the apply worker and the retention sweep name both.
Pure."""

from __future__ import annotations

from uuid import UUID, uuid5

KIND = "code_scip"
# The TTL of loom.code_scip_batches under the ClickHouse authority: a job is deleted this
# long after its enqueue, whatever its state.
RETENTION_DAYS = 30  # not a setting: ClickHouse-only keeps the same TTL


def job_id(kind: str, batch_id: str, namespace: str) -> UUID:
    """The job of an upload batch: `loom.jobs` is keyed by (org, id) with no kind, so the
    kind and the namespace are in the id, and one client UUID sent by two upload ops, or
    by two namespaces of an org, names two jobs."""
    return uuid5(UUID(batch_id), f"{kind}/{namespace}")
