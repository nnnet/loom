"""What the admission of a held write decides before it runs the write path.

Pure: the store reads the facts under the hold's locks and this module orders them: an
erasure that covers the write and ended after it was held drops it, before anything else;
then an erased memory it names; then an erasure still running in its scope defers it; then a
commit on its key since it was held supersedes it; then an older write of its key still
waiting makes it wait its turn. None of these: the write path decides, and its refusals (the
blacklist, an erasure's refused text) refuse the write. The state model
(`tests/unit/held_writes_model.py`, `admission_outcome`) checks the blacklist before
supersession; both are terminal, and a write its key has moved past is superseded here
rather than refused."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from typing import Literal

from server.erasure.domain.scopes import may_cover

Outcome = Literal["drop", "defer", "superseded", "skip"]
# A verdict recorded without a commit (`admitted` is recorded by the commit).
Verdict = Literal["refused", "merged", "superseded"]


@dataclass(frozen=True)
class Erasure:
    """An erasure ledger entry: its scope and when it ended (completed or abandoned),
    None while it runs."""

    scope_type: str
    scope_value: str
    ended_at: datetime | None


def covers(erasure: Erasure, *, namespace: str, user_id: str) -> bool:
    """Whether the erasure's scope reaches a write held in `namespace` under `user_id`. A
    namespace list it cannot read, or a scope of another kind, reaches it: an erasure is
    not undone by a scope this build does not read."""
    if erasure.scope_type == "user_id":
        return erasure.scope_value == user_id
    return may_cover(erasure.scope_type, erasure.scope_value, namespace)


def erasure_outcome(
    erasures: list[Erasure], *, namespace: str, user_id: str, held_at: datetime
) -> Outcome | None:
    """`drop` when an erasure reaching the write ended after it was held, `defer` when one
    reaching it still runs, else None. An erasure's end is the first time stamped after
    its Postgres step: one held before it may be one that step did not see."""
    if erasures_dropping(erasures, namespace=namespace, user_id=user_id, held_at=held_at):
        return "drop"
    running = any(
        e.ended_at is None and covers(e, namespace=namespace, user_id=user_id) for e in erasures
    )
    return "defer" if running else None


def erasures_dropping(
    erasures: list[Erasure], *, namespace: str, user_id: str, held_at: datetime
) -> list[Erasure]:
    """The erasures reaching the write that ended after it was held: each one's refusals
    take the text of the write they drop."""
    return [
        e
        for e in erasures
        if covers(e, namespace=namespace, user_id=user_id) and e.ended_at and held_at < e.ended_at
    ]


def refusal_scopes(erasures: list[Erasure]) -> set[str | None]:
    """The refusal scopes `erasures` record a dropped write's text under: a user erasure's
    user, None for the write's namespace."""
    return {e.scope_value if e.scope_type == "user_id" else None for e in erasures}


def outcome(
    erasures: list[Erasure],
    *,
    namespace: str,
    user_id: str,
    held_at: datetime,
    erased_id: bool,
    superseded: bool,
    older_waiting: bool,
) -> Outcome | None:
    """The admission's verdict before the write path runs, in the order above."""
    by_erasure = erasure_outcome(erasures, namespace=namespace, user_id=user_id, held_at=held_at)
    if by_erasure == "drop" or erased_id:
        return "drop"
    if by_erasure == "defer":
        return "defer"
    if superseded:
        return "superseded"
    if older_waiting:
        return "skip"
    return None
