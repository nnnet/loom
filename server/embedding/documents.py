"""Document embeddings for writes, including single-item and recovery paths."""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

from server.clients._retry import is_retryable
from server.core.errors import ProviderUnavailableError
from server.embedding._provider import MalformedEmbedding, vector

if TYPE_CHECKING:
    from server.embedding.embedder import Embedder

# Appended to a text cut short for embedding; the stored text keeps its whole content.
TRUNCATION_MARK = "\n…[truncated for embedding]"


async def document_vectors(embedder: Embedder, texts: list[str]) -> list[list[float]]:
    """Embed raw document text with one validated vector per input."""
    values = await embedder.embed_many(texts)
    if len(values) != len(texts):
        raise MalformedEmbedding(
            f"provider returned {len(values)} document vectors for {len(texts)} inputs"
        )
    return [vector(value, embedder.dim) for value in values]


async def document_vector(embedder: Embedder, text: str) -> list[float]:
    """A single stored document uses the same provider purpose as a batch."""
    return (await document_vectors(embedder, [text]))[0]


# httpx's HTTPStatusError carries only "Client error '400 Bad Request' for
# url ..." — the provider's "maximum context length" body never reaches the
# message. An embeddings endpoint's 400 is, in practice, a length rejection
# (the model name and key are fixed per process), so treat it as one: a
# genuinely different 400 shrinks a few times and then raises unchanged. A
# refused key is not (Gemini answers one with a 400): it raises at once.
_TOO_LONG_MARKERS = (
    "context length",
    "maximum context",
    "too large",
    "tokens",
    "400 bad request",
)


def looks_too_long(exc: BaseException) -> bool:
    # A rate limit or an overload is retried, never shrunk: OpenAI's tokens-per-minute
    # 429 names `type=tokens`, and a shorter text would succeed on the next call.
    if isinstance(exc, ProviderUnavailableError) or is_retryable(exc):
        return False
    msg = str(exc).lower()
    return any(m in msg for m in _TOO_LONG_MARKERS)


async def embed_shrinking(embedder: Any, text: str, *, attempts: int = 5) -> list[float]:
    """One stored vector for `text` (`embed_many`: the raw text, as ingest
    stores it; `embed` is the query path and normalises), halving the input on
    a provider "too long" rejection. Provider-driven on purpose: the local token counter degrades to
    len//4 without tiktoken and undercounts hex-heavy SQL threefold, so only
    the provider knows the true length. Non-length errors propagate at once."""
    last: BaseException | None = None
    for _ in range(attempts):
        try:
            vecs: list[list[float]] = await embedder.embed_many([text])
            if len(vecs) != 1:
                raise RuntimeError(f"embed_many returned {len(vecs)} vectors for 1 input")
            return vecs[0]
        except Exception as e:
            from server.clients._http_errors import refused_credentials

            if refused_credentials(e) or not looks_too_long(e) or len(text) <= 256:
                raise
            last = e
            text = text[: max(256, len(text) // 2)] + TRUNCATION_MARK
    assert last is not None
    raise last
