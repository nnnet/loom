"""The consent policy the composition root supplies to erasure stores."""

from __future__ import annotations

from collections.abc import Awaitable, Callable, Mapping, Sequence
from dataclasses import dataclass
from typing import Any

from server.core.errors import BackendUnavailableError
from server.core.lease_writes import Exclusive
from server.core.repo_base import _CHClient


@dataclass(frozen=True)
class ConsentPolicy:
    fence: Callable[[str, str, str], Exclusive]
    lease_client: Callable[[_CHClient], _CHClient]
    lock_erasure: Callable[..., Awaitable[None]]
    lock_namespaces: Callable[..., Awaitable[None]]
    record_clickhouse: Callable[..., Awaitable[None]]
    record_postgres: Callable[..., Awaitable[list[dict[str, Any]]]]
    insert_clickhouse: Callable[..., Awaitable[None]]
    insert_postgres: Callable[..., Awaitable[None]]
    held_text_rows: Callable[[Sequence[Mapping[str, Any]]], list[dict[str, Any]]]


_policy: ConsentPolicy | None = None


def use_policy(policy: ConsentPolicy) -> None:
    global _policy
    _policy = policy


def current_policy() -> ConsentPolicy:
    if _policy is None:
        raise BackendUnavailableError("erasure consent policy is not wired")
    return _policy
