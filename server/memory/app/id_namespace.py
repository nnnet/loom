"""The namespace an op addressed by an org-wide memory id acts in, and the head it acts on."""

from __future__ import annotations

from typing import TYPE_CHECKING

from server.core.datetimes import naive_utc_now, to_naive_utc
from server.operations.base import Role

if TYPE_CHECKING:
    from server.memory.store import MemoryRow


async def namespace_for_id(
    org: str, memory_id: str, role: Role = Role.VIEWER, *, strong: bool
) -> str | None:
    """The one namespace holding a live head of `memory_id` (restored namespaces keep the
    ids) that the caller reaches with `role`; None when it reaches none or several, or a
    holder's grant could not be read. `strong`: the holders are read current."""
    import server.memory.store as memory_repo
    from server.auth.authz import row_reach
    from server.auth.fail_closed import note_answered_unverified

    reachable: list[str] = []
    for ns in await memory_repo.namespaces_of_id(org, memory_id, strong=strong):
        verdict = await row_reach(org, ns, role)
        if verdict is None:
            note_answered_unverified()
            return None
        if verdict:
            reachable.append(ns)
    return reachable[0] if len(reachable) == 1 else None


async def live_head_by_id(org: str, namespace: str, memory_id: str) -> MemoryRow | None:
    """The id's head in `namespace`, read current; None when it is gone or past its
    expiry, which a read by id does not filter."""
    import server.memory.store as memory_repo
    from server.identity.domain.read_scope import WHOLE_NAMESPACE

    row = await memory_repo.get_by_id(
        memory_id, org=org, namespace=namespace, fresh=True, strong=True, scope=WHOLE_NAMESPACE
    )
    expired = (
        row is not None
        and row.expires_at is not None
        and to_naive_utc(row.expires_at) <= naive_utc_now()
    )
    return None if expired else row
