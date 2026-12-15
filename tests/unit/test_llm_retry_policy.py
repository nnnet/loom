"""One retry policy for every HTTP provider client (LLM and embedding); what that
policy, or the client's own deadline, could not clear is raised as
ProviderUnavailableError, the outage the LLM fallback hands over on."""

from __future__ import annotations

import httpx
import pytest

from server.clients import _retry
from server.core.errors import ProviderUnavailableError
from server.llm.fallback import hands_over


def _status(code: int) -> httpx.HTTPStatusError:
    req = httpx.Request("POST", "https://api.example/v1")
    return httpx.HTTPStatusError(str(code), request=req, response=httpx.Response(code, request=req))


def _raised(exc: BaseException) -> BaseException:
    """What a provider client raises when its last try fails with `exc`."""
    with (
        pytest.raises((ProviderUnavailableError, type(exc))) as caught,
        _retry.unavailable_after_retries("openai", "gpt-4o-mini"),
    ):
        raise exc
    return caught.value


@pytest.mark.parametrize(
    ("code", "retried"),
    [
        (400, False),
        (401, False),
        (403, False),
        (404, False),
        (408, True),
        (409, True),
        (413, False),
        (422, False),
        (425, True),
        (429, True),
        (500, True),
        (501, False),
        (502, True),
        (503, True),
        (504, True),
        (529, True),
    ],
)
def test_one_status_table_for_llm_and_embedding(code: int, retried: bool) -> None:
    assert _retry.is_retryable(_status(code)) is retried
    # What the retries gave up on, and only that, is raised as an outage.
    assert isinstance(_raised(_status(code)), ProviderUnavailableError) is retried


def test_a_timeout_hands_over_without_being_a_retry_trigger() -> None:
    assert hands_over(_raised(TimeoutError())) and not _retry.is_retryable(TimeoutError())
    assert _retry.is_retryable(httpx.ReadTimeout("t"))
    assert _retry.is_retryable(httpx.ConnectError("down"))
    assert not _retry.is_retryable(ValueError("x"))


def test_the_providers_run_the_shared_policy() -> None:
    from server.embedding import _provider
    from server.llm import _retry as llm_retry
    from server.llm import anthropic, openai

    assert anthropic.retrying is llm_retry.retrying and openai.retrying is llm_retry.retrying
    assert llm_retry.retrying().retry.predicate is _retry.is_retryable  # type: ignore[attr-defined]
    assert _provider.retrying().retry.predicate is _retry.is_retryable  # type: ignore[attr-defined]
    assert llm_retry.retrying().stop.max_attempt_number == 4  # type: ignore[attr-defined]
    assert _provider.retrying().stop.max_attempt_number == 3  # type: ignore[attr-defined]
