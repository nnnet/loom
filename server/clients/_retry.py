"""The retry policy every HTTP provider client (LLM and embedding) runs: which
failures a second attempt can clear, the backoff between attempts, and what a
failure the retries could not clear is raised as. The attempt count and the
backoff cap are the caller's."""

from __future__ import annotations

from collections.abc import Iterator
from contextlib import contextmanager

import httpx
from tenacity import AsyncRetrying, retry_if_exception, stop_after_attempt, wait_exponential

from server.clients._http_errors import status_text
from server.core.errors import ProviderUnavailableError

# 408 request timeout, 409 conflict, 425 too early, 429 rate limited, the
# transient 5xx and 529 (Anthropic's "overloaded"). Any other 4xx (400, 401,
# 413, 422, …) is the request's problem: no retry.
RETRYABLE_STATUS: frozenset[int] = frozenset({408, 409, 425, 429, 500, 502, 503, 504, 529})


def is_retryable(exc: BaseException) -> bool:
    """A dropped connection or timeout at the transport, or a retryable status."""
    if isinstance(exc, httpx.TransportError):
        return True
    if isinstance(exc, httpx.HTTPStatusError):
        return exc.response.status_code in RETRYABLE_STATUS
    return False


def retrying(*, attempts: int, max_wait_s: float) -> AsyncRetrying:
    """`attempts` tries with exponential backoff (0.5 s doubling, capped at
    `max_wait_s`), on retryable failures only; the last failure is re-raised
    unchanged."""
    return AsyncRetrying(
        stop=stop_after_attempt(attempts),
        wait=wait_exponential(multiplier=0.5, max=max_wait_s),
        retry=retry_if_exception(is_retryable),
        reraise=True,
    )


@contextmanager
def unavailable_after_retries(provider: str, model: str) -> Iterator[None]:
    """Around a provider client's call and its retries: a failure they could not clear
    (`is_retryable`, or the client's own timeout) is raised as ProviderUnavailableError,
    the original as its cause, so an op that needed the answer refuses with a 503 of
    category `dependency` instead of a 500. Any other failure is raised as it was: a
    request or key the provider refused is not the provider being down."""
    try:
        yield
    except Exception as exc:
        if not (isinstance(exc, TimeoutError) or is_retryable(exc)):
            raise
        # Unquoted, so the request ledger's row keeps the model and the failure.
        raise ProviderUnavailableError(
            f"the {provider} model {model} did not answer after its retries ({_failure_text(exc)})",
            provider=provider,
            model=model,
        ) from exc


def _failure_text(exc: BaseException) -> str:
    """The status and the body's error code, else the error's class; never the error's
    text, which can quote the provider."""
    return status_text(exc) if isinstance(exc, httpx.HTTPStatusError) else type(exc).__name__


def last_failure(exc: BaseException) -> BaseException:
    """The failure a provider client's retries ended on: the cause of a
    ProviderUnavailableError, else `exc` itself."""
    if isinstance(exc, ProviderUnavailableError) and exc.__cause__ is not None:
        return exc.__cause__
    return exc
