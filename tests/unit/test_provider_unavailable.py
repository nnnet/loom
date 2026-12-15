"""A provider failure its client's retries could not clear (a 503, a timeout, no
connection) raises PROVIDER_UNAVAILABLE, a 503 of category `dependency`: memory.set answers
it and writes nothing, and so does memory.ask when its synthesis call fails. A request the
provider refuses (a 400) still raises the provider's own error."""

from __future__ import annotations

from collections.abc import Callable
from typing import Any

import httpx
import pytest
import tenacity
from fastapi import FastAPI
from fastapi.testclient import TestClient

from server.clients._retry import unavailable_after_retries
from server.core.errors import ProviderUnavailableError, register_exception_handler
from server.embedding import compatible
from server.knowledge.api.models_knowledge import KnowledgeSearchOutput
from server.llm import openai as oa
from server.llm.local import LocalLLMClient
from server.memory.api.models_search import MemorySearchOutput, _MemorySearchHit
from server.memory.app import set_commit
from server.memory.app import write as write_mod
from server.observability.event_args import bounded_error
from server.operations.registry import OPERATIONS_BY_NAME
from server.settings import settings
from server.transport import http as http_mod
from tests.unit.ch_fake import RecordingCH
from tests.unit.checked_pack_fakes import install_pack_knowledge
from tests.unit.memory_store import MemoryStore, wire_memory_store

BODY = "the provider's own words"


def _failing(how: str, sent: list[str]) -> Callable[[httpx.Request], httpx.Response]:
    def handler(request: httpx.Request) -> httpx.Response:
        sent.append(str(request.url))
        if how == "timeout":
            raise httpx.ReadTimeout("read timed out", request=request)
        status = 400 if how == "refused" else 503
        return httpx.Response(status, json={"error": {"code": "overloaded", "message": BODY}})

    return handler


@pytest.fixture(autouse=True)
def _no_backoff(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr("server.clients._retry.wait_exponential", lambda **_: tenacity.wait_none())


@pytest.fixture
def provider(monkeypatch: pytest.MonkeyPatch) -> Callable[[str], list[str]]:
    """Points the embedding and LLM clients at a provider that fails as asked; each call
    returns the list of the URLs the clients then send to."""

    def fail(how: str) -> list[str]:
        sent: list[str] = []
        client = httpx.AsyncClient(transport=httpx.MockTransport(_failing(how, sent)))
        monkeypatch.setattr(compatible, "get_model_client", lambda: client)
        monkeypatch.setattr(oa, "_http_client", lambda: client)
        return sent

    return fail


def _embedder() -> compatible.CompatibleEmbedder:
    return compatible.CompatibleEmbedder(
        model="stub-trigram", dim=4, base_url="http://embedder.example/v1", api_key="k"
    )


def _check(err: ProviderUnavailableError, provider_name: str, model: str, how: str) -> None:
    detail = err.to_detail()
    assert detail["code"] == "PROVIDER_UNAVAILABLE" and err.status_code == 503
    assert (detail["provider"], detail["model"]) == (provider_name, model)
    assert BODY not in str(detail)
    assert isinstance(err.__cause__, httpx.HTTPError)
    # The request ledger's row keeps the model, the status and the provider's error code.
    failure = "HTTP 503 overloaded" if how == "503" else "ReadTimeout"
    assert bounded_error(err)[1] == (
        f"the {provider_name} model {model} did not answer after its retries ({failure})"
    )


@pytest.mark.asyncio
@pytest.mark.parametrize("how", ["503", "timeout"])
async def test_a_failing_embed_raises_provider_unavailable_after_the_retries(
    provider: Callable[[str], list[str]], how: str
) -> None:
    for call in ("embed", "embed_many"):
        sent = provider(how)
        embedder = _embedder()
        with pytest.raises(ProviderUnavailableError) as raised:
            if call == "embed":
                await embedder.embed(f"one text {call}")
            else:
                await embedder.embed_many([f"one text {call}"])
        _check(raised.value, "compatible", "stub-trigram", how)
        assert len(sent) == settings.embedding_retry_attempts, call


@pytest.mark.asyncio
@pytest.mark.parametrize("how", ["503", "timeout"])
async def test_a_failing_completion_raises_provider_unavailable_after_the_retries(
    provider: Callable[[str], list[str]], how: str
) -> None:
    sent = provider(how)
    with pytest.raises(ProviderUnavailableError) as raised:
        await LocalLLMClient("stub").complete("s", "u", max_tokens=10)
    _check(raised.value, "local", "stub", how)
    assert len(sent) == settings.llm_retry_attempts


@pytest.mark.asyncio
async def test_a_refused_request_keeps_the_providers_error(
    provider: Callable[[str], list[str]],
) -> None:
    sent = provider("refused")
    with pytest.raises(httpx.HTTPStatusError):
        await _embedder().embed_many(["a text the provider refuses"])
    assert len(sent) == 1
    sent = provider("refused")
    with pytest.raises(httpx.HTTPStatusError):
        await LocalLLMClient("stub").complete("s", "u", max_tokens=10)
    assert len(sent) == 1


def test_a_google_error_code_that_repeats_the_status_is_left_out() -> None:
    request = httpx.Request("POST", "https://provider.example/v1beta/models")
    body = {"error": {"code": 429, "message": BODY, "status": "RESOURCE_EXHAUSTED"}}
    response = httpx.Response(429, request=request, json=body)
    error = httpx.HTTPStatusError("429", request=request, response=response)
    with (
        pytest.raises(ProviderUnavailableError) as raised,
        unavailable_after_retries("gemini", "gemini-embedding-001"),
    ):
        raise error
    assert bounded_error(raised.value)[1] == (
        "the gemini model gemini-embedding-001 did not answer after its retries (HTTP 429)"
    )


def _answer(monkeypatch: pytest.MonkeyPatch, name: str, body: dict[str, Any]) -> dict[str, Any]:
    """What the HTTP transport answers for the registered op `name` called with `body`."""
    op = OPERATIONS_BY_NAME[name]
    monkeypatch.setattr(http_mod, "_emit_event", lambda *_a, **_k: None)
    monkeypatch.setattr(http_mod.settings, "auth_required", False)
    monkeypatch.setattr(
        type(http_mod.settings), "auth_actually_required", lambda self: False, raising=False
    )
    app = FastAPI()
    register_exception_handler(app)  # the server's own: it classes every coded error
    app.add_api_route(op.http_path, http_mod._make_endpoint(op), methods=["POST"])
    resp = TestClient(app, raise_server_exceptions=False).post(op.http_path, json=body)
    assert resp.status_code == 503, resp.text
    detail: dict[str, Any] = resp.json()["detail"]
    return detail


def _dependency(detail: dict[str, Any]) -> None:
    assert detail["code"] == "PROVIDER_UNAVAILABLE"
    assert (detail["category"], detail["retryable"]) == ("dependency", True)


@pytest.mark.parametrize("how", ["503", "timeout"])
def test_a_set_whose_embed_fails_answers_a_dependency_error_and_writes_nothing(
    monkeypatch: pytest.MonkeyPatch, provider: Callable[[str], list[str]], how: str
) -> None:
    store = MemoryStore()
    wire_memory_store(monkeypatch, store)
    monkeypatch.setattr(write_mod, "get_embedder", _embedder)
    monkeypatch.setattr(set_commit, "get_embedder", _embedder)
    sent = provider(how)
    write = {
        "org": "o",
        "namespace": "n",
        "agent": "a",
        "memory_key": "boats/tern",
        "value": "Edda Brandt sails a small boat called Tern.",
        "classify": False,
    }
    _dependency(_answer(monkeypatch, "memory.set", write))
    assert sent == ["http://embedder.example/v1/embeddings"] * settings.embedding_retry_attempts
    assert store.versions == [] and store.embeddings == []


def _hit() -> _MemorySearchHit:
    return _MemorySearchHit(
        memory_key="people/ilan/club",
        memory_type="semantic",
        content_excerpt="Ilan Reyes plays chess at the Rook Club.",
        distance=0.2,
        similarity=0.8,
        rank_score=0.8,
    )


def test_an_ask_whose_synthesis_fails_answers_a_dependency_error(
    monkeypatch: pytest.MonkeyPatch, provider: Callable[[str], list[str]]
) -> None:
    """memory.ask with retrieval, the cost gate and the knowledge read faked, as
    test_memory_ask runs it, and its synthesis model's provider down."""
    import server.llm.client as llm_client
    import server.memory.app.search as hsearch
    import server.observability.budget as budget

    async def search(_: Any) -> MemorySearchOutput:
        return MemorySearchOutput(results=[_hit()], embedding_model="fake-embed")

    async def under_cap(*_a: Any, **_k: Any) -> bool:
        return False

    async def knowledge(_: Any) -> KnowledgeSearchOutput:
        return KnowledgeSearchOutput(results=[], embedding_model="fake-embed")

    async def nothing_pending(*_a: Any, **_k: Any) -> int:
        return 0

    RecordingCH(strict=False).install(monkeypatch, "server.memory.app.working_memory")
    monkeypatch.setattr(hsearch, "handle_memory_search", search)
    monkeypatch.setattr(budget, "namespace_over_cap", under_cap)
    monkeypatch.setattr(llm_client, "get_llm_client", lambda: LocalLLMClient("stub"))
    install_pack_knowledge(monkeypatch, knowledge)
    monkeypatch.setattr("server.memory.app.pending_disclosure.pending_extraction", nothing_pending)
    sent = provider("503")
    ask = {"org": "o", "namespace": "n", "agent": "*", "query": "Where does Ilan play chess?"}
    _dependency(_answer(monkeypatch, "memory.ask", ask))
    assert len(sent) == settings.llm_retry_attempts
