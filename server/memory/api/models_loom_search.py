"""search.query — one question over memory, profile, knowledge, conversations and
authorized tracker records. A scoped defect report gets a duplicate verdict.

The same fan-out the MCP `loom_search` tool answers with (the op's tool name
is `loom_search`; MCP serves it through a synthetic descriptor that keeps its
hand-written schema and renders a text summary and a lean result). Over HTTP
and the SDKs the op returns the assembled sections as they are.
"""

from __future__ import annotations

from datetime import datetime
from typing import Annotated, Any, Literal

from pydantic import (
    BaseModel,
    ConfigDict,
    Field,
    PrivateAttr,
    SerializerFunctionWrapHandler,
    StrictBool,
    ValidatorFunctionWrapHandler,
    WrapValidator,
    field_validator,
    model_serializer,
    with_config,
)
from typing_extensions import TypedDict

from server.core.past_time import Coverage
from server.knowledge.api.models_discussion import DiscussionHit
from server.memory.domain.use_guidance import UseGuidance


class SearchInput(BaseModel):
    """Search every plane of the caller's Loom content in one call.

    `namespace` is the namespace the search addresses (and is authorized
    against); `namespace_scope="all_mine"` also reads the caller's own
    memory-kind namespaces, see
    docs/concepts/identities-and-namespaces.md#reading-several-namespaces. `page` is a
    `memory.next_page` handle from an earlier answer."""

    org: str
    namespace: str
    agent: str = "-"
    # The question, searched in every plane at once.
    query: str = Field(min_length=1)
    # An exact phrase every conversation hit must hold, such as an error string; the
    # conversation section then lists the turns holding it, newest first, and a leading
    # home fact withholds none of them. The other sections ignore it.
    phrase: str | None = Field(default=None, min_length=1, max_length=200)
    # At most this many hits per section (1-100); tracker search caps it at 50,
    # duplicate checks at 10.
    top_k: int = Field(default=5, ge=1, le=100)
    # Tag filter for the memory and knowledge legs; profile and conversations ignore it.
    tags: list[str] = Field(default_factory=list)
    # The first page's memory rows whose `kind:<name>` tag names one of these come first,
    # around the rows that keep their places (the home fact that leads, rows placed by
    # something other than rank), each group in rank order; empty = rank order.
    kinds_first: list[str] = Field(default_factory=list, max_length=16)
    # Memory, knowledge, profile and conversation scope: `this` reads the addressed
    # namespace, `all_mine` adds readable memory-kind namespaces; unset is `all_mine`, or
    # `this` with a time field. Tracker search independently reads authorized tracker
    # namespaces.
    namespace_scope: Literal["this", "all_mine"] | None = None
    # ISO time: answer from what was recorded by then.
    known_as_of: datetime | None = None
    # ISO date: answer about what held on that date.
    as_of: datetime | None = None
    # Named `memory.search` preset for the memory leg (`fast`, `balanced`, `quality`, ...);
    # empty = the server's defaults.
    recipe: Literal["", "fast", "balanced", "quality", "verbatim", "code", "temporal", "graph"] = ""
    # What each memory hit carries: `excerpt` (the first 200 characters; a decision or a
    # constraint as stored), `full` (the stored clip; a `kind:summary` row its head, `next`
    # reads the rest), `none` (keys and scores only) or `unit` (whole values within a budget).
    bodies: Literal["full", "excerpt", "none", "unit"] = "excerpt"
    # Every section unwithheld, and the ranking terms of each memory hit.
    explain: bool = False
    # Search the asker's connected sources without storing their results; off by default.
    live: StrictBool = False
    # Keep only memory rows that a person other than their writer attested at their current
    # content. Only the memory section answers; `knowledge`, `profile` and `conversations`
    # answer `{"results": [], "skipped": "reviewed_only"}`, and the tracker section and live
    # sources are not run. Send it on every page call. Not combinable with `bodies: "unit"`
    # or a time field.
    reviewed_only: bool = False
    include_scoped: bool = Field(
        default=False,
        description=(
            "True also returns memories kept for one session, branch or person, each "
            "labelled; pass true when the user refers to this task, session or branch; "
            "default false leaves them out."
        ),
    )
    # A `memory.next_page` handle from an earlier answer, to read the memory leg's next page;
    # empty = the first page.
    page: str = Field(default="", max_length=120)
    # List every cited turn of a meeting or chat knowledge hit, up to 20; default false.
    include_turns: bool = False

    @field_validator("phrase")
    @classmethod
    def _blank_phrase_is_none(cls, v: str | None) -> str | None:
        if v is None:
            return None
        return v.strip() or None


class LiveSearchHit(BaseModel):
    """One ephemeral result from the asker's connected source."""

    model_config = ConfigDict(extra="forbid")

    id: str = Field(min_length=1, max_length=1024)
    title: str = Field(max_length=1024)
    url: str = Field(min_length=1, max_length=4096)
    provider: Literal["gdrive", "notion", "linear"]
    content: str = Field(default="", max_length=200)
    live: Literal[True] = True


class LiveSearchResults(BaseModel):
    """Connected-source results returned only in this response."""

    model_config = ConfigDict(extra="forbid")

    live: Literal[True] = True
    results: list[LiveSearchHit] = Field(default_factory=list, max_length=10)


def _preserve_section_order(value: Any, handler: ValidatorFunctionWrapHandler) -> dict[str, Any]:
    parsed: dict[str, Any] = handler(value)
    # Match the assembled response's wire order after validating newly typed fields.
    return {key: parsed[key] for key in value if key in parsed}


@with_config(ConfigDict(extra="allow", json_schema_extra={"additionalProperties": {}}))
class SearchSectionHit(TypedDict, total=False):
    """A plane's hit with guidance for the maintained revision it serves."""

    use_guidance: UseGuidance | None
    # A knowledge hit of a meeting or chat: who said the cited text and when.
    discussion: DiscussionHit | None


@with_config(ConfigDict(extra="allow", json_schema_extra={"additionalProperties": {}}))
class SearchSection(TypedDict, total=False):
    """A sparse plane result including its own fields, hits and leg errors."""

    results: list[Annotated[SearchSectionHit, WrapValidator(_preserve_section_order)]]
    error: str


class SearchOutput(BaseModel):
    """The sections, each `{"results": [...], ...}` as its plane's search
    returns it, or `{"error": ..., "results": []}` when that leg failed.
    `tracker` carries similar issues and PRs; a duplicate-check verdict leads for a
    defect report; `withheld` counts what the answer-first rules held back
    and why."""

    # The search models of `memory.results`, in their order. A dumped row has lost the
    # stored version its text came from, which the read receipt records. Private, never
    # on the wire.
    _memory_hits: list[Any] = PrivateAttr(default_factory=list)

    @model_serializer(mode="wrap")
    def _drop_absent_sections(self, handler: SerializerFunctionWrapHandler) -> dict[str, Any]:
        data: dict[str, Any] = handler(self)
        for key in ("tracker", "withheld", "live", "coverage"):
            if data.get(key) is None:
                data.pop(key, None)
        return data

    # What an answer for another time covers and what it may leave out: only memory of
    # the addressed namespace is searched then. Absent without a time field.
    coverage: Coverage | None = None
    # Issue/PR matches, less the `duplicate_dropped` rows that a served knowledge hit
    # names, or a scoped defect report's duplicate-check verdict even with no matches;
    # absent for empty general search or an unavailable, failed or timed-out leg. A match
    # is left out when its `url` is the hit's `source_link`; `duplicate_dropped` is absent
    # when none was.
    tracker: dict[str, Any] | None = None
    # Ephemeral connected-source hits; absent unless the optional live leg answered.
    live: LiveSearchResults | None = None
    # The `memory.search` result plus the scoped repository's decisions, rendered as a
    # reader block, without the hits the calibration flagged below its threshold
    # (unless every hit is flagged).
    memory: Annotated[SearchSection, WrapValidator(_preserve_section_order)] = {}
    # The `knowledge.search` result plus the scoped repository's documents, hits below
    # the knowledge similarity floor dropped.
    knowledge: Annotated[SearchSection, WrapValidator(_preserve_section_order)] = {}
    # Profile sections whose label or text matches the query words, then by meaning.
    profile: dict[str, Any] = Field(default_factory=dict)
    # The `conversation.search` hits under `results`.
    conversations: dict[str, Any] = Field(default_factory=dict)
    # Counts of hits held back per section by the answer-first rules, with `reason`;
    # absent when nothing was withheld or `explain` is set.
    withheld: dict[str, Any] | None = None
    # The caller's namespaces no leg read because the fan-out stops at
    # `memory_search_fanout_max_namespaces`; address one by name to search it.
    namespaces_skipped: list[str] = Field(default_factory=list)
