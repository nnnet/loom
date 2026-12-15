"""Wire models of `knowledge.citations.check`."""

from __future__ import annotations

from datetime import datetime
from typing import Any, Literal

from pydantic import BaseModel, Field, PrivateAttr, field_validator

from server.core.naming import NAMESPACE_MAX_LEN
from server.knowledge.api.models_discussion import DiscussionHit
from server.knowledge.api.models_query import MAX_LIST_BYTES
from server.knowledge.domain.discussion import CitedSpan

MAX_CITATIONS = 50  # not a setting: the wire contract's bound
MAX_QUOTE_CHARS = 2000  # not a setting: the wire contract's bound
# The shortest quote that is compared, counted after normalisation: a shorter one stands
# in most documents, so finding it says nothing.
MIN_QUOTE_CHARS = 12  # not a setting: the wire contract's bound
# The stored text of one document, in UTF-8 bytes: a larger one is not compared.
# not a setting: bounds how long one compared form holds the interpreter
MAX_DOCUMENT_BYTES = 512 * 1024

# `start:length:sha256` over the canonical text. The digit counts bound the work of one
# token (at most 99,999 characters to slice and hash) and leave no way to write a
# negative start.
_RECHECK = r"^(?:[0-9]{1,8}:[0-9]{1,5}:[0-9a-f]{64})?$"
_SHA256 = r"^(?:[0-9a-f]{64})?$"

Verdict = Literal["found", "not_in_cited_revision", "unchecked"]


class CitationRef(BaseModel):
    """What a citation points at: one revision of one document.

    Every text field is bounded, and a bounded text field refuses a lone surrogate, so
    a key or a quote that reaches the handler can be hashed."""

    kind: str = Field(
        default="document",
        max_length=32,
        description=(
            "What the citation points at; only `document` is checked, any other kind "
            "answers `unchecked`."
        ),
    )
    namespace: str = Field(
        default="",
        max_length=NAMESPACE_MAX_LEN,
        description=(
            "The namespace that holds the document: a knowledge hit's `namespace`; empty "
            "means the request's; `@me` is the caller's personal namespace."
        ),
    )
    # A document's address has no bound of its own where it is written or fetched: the
    # bound is what one statement parameter carries, which the handler holds in bytes.
    key: str = Field(
        min_length=1,
        max_length=MAX_LIST_BYTES,
        description="The document's address: a knowledge hit's `source_uri`.",
    )
    version: int = Field(
        default=0,
        ge=0,
        description=(
            "The revision the quote was read from: a knowledge hit's `revision`; 0 means "
            "not recorded."
        ),
    )
    sha256: str = Field(
        default="",
        pattern=_SHA256,
        description=(
            "The `text_sha256` an earlier `found` answer returned for this document; when "
            "set, it alone decides whether the cited text is still the live text."
        ),
    )


class Citation(BaseModel):
    """One citation to check: a reference and either the quoted words or a token."""

    ref: CitationRef = Field(description="The document revision the citation names.")
    quote: str = Field(
        default="",
        max_length=MAX_QUOTE_CHARS,
        description=(
            f"The quoted words, at least {MIN_QUOTE_CHARS} characters, matched exactly and "
            "on whole words at their edges; send this or `recheck`, not both."
        ),
    )
    recheck: str = Field(
        default="",
        pattern=_RECHECK,
        description=(
            "The `recheck` value an earlier `found` answer returned, sent back unchanged "
            "to check the same passage again without the quote."
        ),
    )

    @field_validator("ref", mode="before")
    @classmethod
    def _hit_field_names(cls, v: Any) -> Any:
        """A knowledge hit's own field names in `ref` are corrected, not ignored: a
        dropped `revision` would otherwise read as a reference that names none."""
        if isinstance(v, dict) and (
            ("source_uri" in v and "key" not in v) or ("revision" in v and "version" not in v)
        ):
            raise ValueError(
                "`ref` takes a knowledge hit's `source_uri` as `key` and its `revision` "
                "as `version`"
            )
        return v


class KnowledgeCitationsCheckInput(BaseModel):
    """Check, without a model, whether each quote is in the document revision it cites.

    A citation is a reference to a document (`ref`) and the quoted words (`quote`). The
    answer per citation is `found`, `not_in_cited_revision`, or `unchecked` with a reason.
    The quote is matched exactly, on whole words at its edges, in the live document's
    text after whitespace and Unicode compatibility forms are normalised. `found` says
    the words are there, not that they support the claim. No source text is returned and
    nothing is stored."""

    org: str
    namespace: str = Field(
        description="The request's namespace; it holds a reference that names none."
    )
    citations: list[Citation] = Field(
        min_length=1,
        max_length=MAX_CITATIONS,
        description=(
            f"The citations to check, 1 to {MAX_CITATIONS}; each answers at the same position."
        ),
    )
    include_turns: bool = Field(
        default=False,
        description=(
            "List every turn a found quote of a meeting or chat covers, up to 20, instead "
            "of the first and last; default false."
        ),
    )


class CitationAnswer(BaseModel):
    verdict: Verdict = Field(
        description=(
            "`found` (the cited text holds the words, on whole words), "
            "`not_in_cited_revision` (it was compared and does not) or "
            "`unchecked` (nothing was compared)."
        )
    )
    # The reasons of `unchecked`, then `partial_word`, which goes with
    # `not_in_cited_revision`: the quote's characters are in the cited text, and every
    # place they stand starts or ends inside a word.
    reason: str = Field(
        default="",
        description=(
            "Why: `superseded`, `missing`, `unreadable`, `revision_not_recorded`, "
            "`quote_too_short`, `too_large`, `over_budget`, `kind_not_checked` or "
            "`partial_word`."
        ),
    )
    recheck: str = Field(
        default="",
        description=(
            "Opaque; empty unless `found`. Store it and send it back unchanged to check "
            "this passage again without the quote. It is not a position in any text an "
            "op serves."
        ),
    )
    text_sha256: str = Field(
        default="",
        description=(
            "Hash of the document text the check compared; empty unless `found`. Store "
            "it as `ref.sha256`."
        ),
    )
    discussion: DiscussionHit | None = Field(
        default=None,
        description=(
            "Who said the quoted words and when, for a `found` quote of a meeting or chat, "
            "each turn's char range in the document's text; null otherwise."
        ),
    )
    # Not on the wire: the `content_sha256` of the document row a `found` answer was
    # compared with, for a caller inside the server that keeps a reference to it.
    _doc_sha256: str = PrivateAttr(default="")
    # Not on the wire: who wrote the document row a text was compared with, the class
    # of its content, when it was written and its revision, set beside every verdict
    # but `unchecked` for a caller inside the server that shows a reviewer what a quote
    # rests on. A reference that carries a text hash is compared with any revision that
    # holds that text, so the revision tells whether the writer is the cited one's.
    _doc_revision: int = PrivateAttr(default=0)
    _doc_actor: str = PrivateAttr(default="")
    _doc_source_class: str = PrivateAttr(default="")
    _doc_ingested_at: datetime | None = PrivateAttr(default=None)
    # Not on the wire: the text around the quote and the quote's place in it, set on a
    # `found` answer only for a caller inside the server that asked for passages.
    _passage: str = PrivateAttr(default="")
    _quote_spans: list[list[int]] = PrivateAttr(default_factory=list)
    # Not on the wire: where a `found` quote of a meeting or chat stands in the document's
    # text (None when its words cannot be placed), then that place with the document's
    # fields, which `discussion` is built from.
    _quote_doc_span: tuple[int, int] | None = PrivateAttr(default=None)
    _cited: CitedSpan | None = PrivateAttr(default=None)


class KnowledgeCitationsCheckOutput(BaseModel):
    citations: list[CitationAnswer] = Field(
        description="One answer per input citation, in the same order."
    )
    verdict_counts: dict[str, int] = Field(
        description=(
            "How many citations got each verdict: always the three verdicts as keys, "
            "summing to the number of citations."
        )
    )
    reason_counts: dict[str, int] = Field(
        default_factory=dict,
        description=(
            "How many citations got each reason that occurred; empty when no answer carries one."
        ),
    )
    note: str = Field(description="What the verdicts mean and do not mean; fixed text.")
