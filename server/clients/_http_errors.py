"""A provider's HTTP error keeps the body's reason.

`httpx.Response.raise_for_status()` raises `Client error '400 Bad Request'
for url '…'` — the status line and the URL, nothing from the body. OpenAI
and Anthropic put the reason there (`error.code` / `error.type` /
`error.message`: `invalid_prompt`, `context_length_exceeded`,
`invalid_request_error` …), and by the time the exception reaches the ledger
(`bounded_error`) every quoted span is redacted, so the failure would read
`Client error '…' for url '…'` and say nothing about why.

`raise_for_status_with_detail` raises the same `httpx.HTTPStatusError` — same
`request`, same `response`, so every retry / outage predicate keeps working —
with a first line of the form

    400 Bad Request from openai:responses: code=invalid_prompt type=invalid_request_error msg=…

The fields are unquoted on purpose: the ledger's redaction keeps them.
"""

from __future__ import annotations

from typing import Any

import httpx

_MAX_DETAIL_CHARS = 160


def _error_fields(data: Any) -> dict[str, str]:
    """`code` / `type` / `msg` from an OpenAI- or Anthropic-shaped error body."""
    err = data.get("error") if isinstance(data, dict) else None
    if isinstance(err, str):
        return {"msg": err}
    if not isinstance(err, dict):
        return {}
    out: dict[str, str] = {}
    for key, name in (("code", "code"), ("type", "type"), ("message", "msg")):
        val = err.get(key)
        if isinstance(val, (str, int)) and str(val).strip():
            out[name] = " ".join(str(val).split())
    return out


def provider_error_detail(response: httpx.Response) -> str:
    """One bounded line naming the body's reason; '' when the body has none."""
    try:
        fields = _error_fields(response.json())
    except Exception:  # noqa: BLE001 — a non-JSON body has no fields
        fields = {}
    if not fields:
        return ""
    text = " ".join(f"{k}={v}" for k, v in fields.items())
    if len(text) > _MAX_DETAIL_CHARS:
        text = text[: _MAX_DETAIL_CHARS - 1] + "…"
    return text


def provider_error_code(exc: BaseException) -> str:
    """The body's `error.code` (else `error.type`) for a status error; ''
    otherwise. Low-cardinality: a metric label, not a message."""
    resp = getattr(exc, "response", None)
    if not isinstance(exc, httpx.HTTPStatusError) or resp is None:
        return ""
    try:
        fields = _error_fields(resp.json())
    except Exception:  # noqa: BLE001 — a non-JSON body has no code
        return ""
    code = fields.get("code") or fields.get("type") or ""
    return code[:64]


def status_text(exc: httpx.HTTPStatusError) -> str:
    """`HTTP <status>` and the body's error code, left out when it only repeats the
    status, as Gemini's and Vertex's `error.code` does."""
    status = exc.response.status_code
    code = provider_error_code(exc)
    return f"HTTP {status}" + (f" {code}" if code and code != str(status) else "")


# Gemini's ErrorInfo reason for a refused key; `refused_credentials` labels a refusal
# from either endpoint with it.
REFUSED_KEY_CODE = "API_KEY_INVALID"
_KEY_MESSAGES = ("api key", "please pass a valid api key")


def _google_refused_key(resp: httpx.Response) -> bool:
    """Gemini's 400 for a key it does not accept: the ErrorInfo reason its own API sends, or
    the compatible endpoint's `INVALID_ARGUMENT` with a message about the key, matched at
    its start and ignoring case so a message quoting an input is not read as one."""
    try:
        err = resp.json()["error"]
        reasons = {d.get("reason") for d in err.get("details") or () if isinstance(d, dict)}
        message = str(err.get("message", "")).lower()
        return REFUSED_KEY_CODE in reasons or (
            err.get("status") == "INVALID_ARGUMENT" and message.startswith(_KEY_MESSAGES)
        )
    except Exception:  # noqa: BLE001 — any other body names no key
        return False


def refused_credentials(exc: BaseException) -> str:
    """`HTTP <status> <error code>` when the provider refused the deployment's
    credentials, which every later call gets too until an operator fixes them; ''
    otherwise. A 403, a 401 outside the bearer mode, where a 401 makes the next
    call read the workload token file again, or Gemini's 400 for a key it does not
    accept, from its own API or its OpenAI-compatible endpoint. Never the body's
    message, which can quote part of the key."""
    from server.llm import gateway

    if not isinstance(exc, httpx.HTTPStatusError):
        return ""
    status = exc.response.status_code
    if status == 400 and _google_refused_key(exc.response):
        return f"HTTP 400 {REFUSED_KEY_CODE}"
    if status == 403 or (status == 401 and not gateway.bearing()):
        return status_text(exc)
    return ""


class CredentialsRefused(Exception):
    """The provider refused the key of an embed call (`refused_key`): it is not
    accepted, for the deployment or, behind a metering gateway, for one org. A
    background job leaves that work with no attempt spent. Carries the status and
    error code, never the provider's message, which can quote part of the key."""


def refused_key(exc: BaseException) -> str:
    """`refused_credentials` but for a 403, the answers that name the key itself: a
    proxy in front of the provider can answer one text's content 403."""
    status = getattr(getattr(exc, "response", None), "status_code", None)
    return "" if status == 403 else refused_credentials(exc)


def raise_for_status_with_detail(response: httpx.Response, provider: str) -> None:
    """`response.raise_for_status()` whose error's first line carries the
    provider's own reason. A body without one raises the original."""
    try:
        response.raise_for_status()
    except httpx.HTTPStatusError as exc:
        detail = provider_error_detail(response)
        if not detail:
            raise
        first = f"{response.status_code} {response.reason_phrase} from {provider}: {detail}"
        raise httpx.HTTPStatusError(
            f"{first}\n{exc}", request=exc.request, response=exc.response
        ) from None
