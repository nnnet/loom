"""The memory plane's part of `loom reconcile`: after a restore, what the restored store
lost is made whole from the other, and nothing forgotten after the restore point comes
back (docs/operations/backup-and-recovery.md).

After a ClickHouse restore Postgres holds every revision of the journal's horizon, which
reaches past every backup the runbook allows. Once the erasures after the point ran
again, the revisions ClickHouse may lack are republished in bulk (`republish`): those
committed after the point less the margin and `LATE_DELIVERY_S`, and those delivered late
after it less the margin; every head too when the journal may lack some of those
(`covers`). Then each redaction made after the point is run again (`replay_redaction`),
which scrubs what ClickHouse restored and the caches and precedents quoting it. After a
Postgres restore each redaction ClickHouse records after the point is run again on the
restored copy.
"""

from __future__ import annotations

from collections.abc import Mapping
from datetime import datetime
from typing import TYPE_CHECKING, Any

from server.memory.store import pg_journal, pg_memory, restore_backlog
from server.memory.store import redaction as redaction_store

if TYPE_CHECKING:
    from server.erasure.app.replay import Restored


async def covers(after: datetime) -> bool:
    """Whether the journal holds every revision a republication from `after` (the point
    less the margin) reads, those committed after `restore_backlog.window_start`: no
    namespace's floor says it may lack one (`pg_journal.lacks_through`)."""
    lacks = await pg_journal.lacks_through()
    return lacks is None or restore_backlog.window_start(after) >= lacks


async def republish(after: datetime, ch: Any) -> restore_backlog.Republished:
    """Republish in bulk what a ClickHouse restored to `after` plus the margin may lack
    (`restore_backlog.republish`): the journal's rows of the window, and every head when
    the journal does not cover it. Its stubs are written under the served embedder's
    model, which the embedding worker fills."""
    from server.embedding import get_embedder

    every_head = not await covers(after)
    model = get_embedder().model_name
    return await restore_backlog.republish(ch, after, every_head=every_head, model=model)


async def redactions_lost_by(restored: Restored, after: datetime) -> list[dict[str, Any]]:
    """The redactions a restore of `restored` to `after` may have lost, from the other
    store: (org, memory_id, version, redaction_reason), oldest first."""
    if restored == "clickhouse":
        return await pg_memory.redacted_since(after)
    return await redaction_store.redacted_since(after)


async def replay_redaction(entry: Mapping[str, Any], restored: Restored) -> str:
    """The redaction of the version run again with the reason and actor it was made with
    (stored as `reason|by`), past the op's gates (no lock refuses it: it was allowed when
    made): "redacted", "gone" when the version no longer exists, or "covered" for a
    redacted head the replay of its named version scrubs. After a Postgres restore the
    version may be the restored copy's live head again (the write that replaced it was
    lost): it is scrubbed in place, so its text is not served."""
    import server.memory.store as memory_repo
    from server.core.datetimes import naive_utc_now
    from server.memory.app.curation import redact_version

    org, memory_id, version = entry["org"], str(entry["memory_id"]), int(entry["version"])
    blob = str(entry.get("redaction_reason") or "")
    reason, _, by = blob.rpartition("|")
    target = await memory_repo.find_history_target(org, memory_id, version)
    if target is None:
        return "gone"
    out = await redact_version(
        org, target, version, memory_id=memory_id, reason=reason, redacted_by=by, gated=False
    )
    if out.redacted:
        return "redacted"
    if restored != "postgres":
        # Postgres holds the version as a redacted head (a profile key built from the
        # memory, which the redaction reached): the replay of the version it named
        # scrubs ClickHouse's copies of it.
        return "covered"
    key = (
        org,
        target.namespace,
        target.agent,
        target.user_id,
        target.session_id,
        target.memory_key,
    )
    profiles = await memory_repo.profile_keys_built_from(
        org, target.namespace, target.user_id, memory_id
    )
    await memory_repo.redact_versions(
        key,
        memory_id,
        version,
        when=naive_utc_now(),
        reason_blob=blob,
        head=(memory_id, version),
        profiles=[(str(p["session_id"]), str(p["memory_key"])) for p in profiles],
    )
    return "redacted"
