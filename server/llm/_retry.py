"""The retry policy every LLM provider client runs."""

from __future__ import annotations

from tenacity import AsyncRetrying

from server.clients import _retry


def retrying() -> AsyncRetrying:
    """`llm_retry_attempts` attempts, backoff capped at `llm_retry_max_wait_s`."""
    from server.settings import settings

    return _retry.retrying(
        attempts=settings.llm_retry_attempts, max_wait_s=settings.llm_retry_max_wait_s
    )
