"""Every op output that serves a chunk, a passage or a quote's place carries `discussion`.
Walks server.operations.registry: every op's output model and every model it nests
(fields, list items, unions, TypedDict annotations)."""

from __future__ import annotations

from collections.abc import Iterator
from dataclasses import replace
from typing import Any, get_args, get_type_hints

import pytest
from pydantic import BaseModel, create_model
from typing_extensions import is_typeddict

from server.knowledge.api.models_discussion import DiscussionHit
from server.operations.base import Operation
from server.operations.registry import ALL_OPERATIONS, OPERATIONS_BY_NAME

EXEMPT_OPS = {
    "knowledge.grep": "serves matching lines, not chunks; loom docs grep is unchanged",
    "knowledge.outline": "serves a heading outline and one assembled section of a document the "
    "caller names, not ranked chunks; knowledge.get include_turns serves its turns",
}
EXEMPT_MODELS = {
    "RunReliancePassage": "a run's history of what it was served, not a citation",
    "KnowledgeLiveHit": "a live connected-source result, never a stored discussion chunk",
    "DocumentPassage": "served only by a past-time knowledge.get (past_time.get_past), which "
    "serves no turn map: include_turns is refused there",
}
# Passage-serving models a field scan cannot recognize: a quote's answer, the pack's text
# and the unified search's knowledge hit.
EXPLICIT = {
    "knowledge.citations.check": "CitationAnswer",
    "context.pack": "ContextPackOutput",
    "search.query": "SearchSectionHit",
}
CHUNK_INDEX_FIELDS = {"chunk_idx", "chunk_idxs", "section_chunk_idxs"}
CHUNK_TEXT_FIELDS = {"content", "text", "source_uri", "section_content"}


def _hints(model: Any) -> dict[str, Any]:
    if isinstance(model, type) and issubclass(model, BaseModel):
        return {name: f.annotation for name, f in model.model_fields.items()}
    return get_type_hints(model)


def _models_in(annotation: Any) -> Iterator[Any]:
    """The models and TypedDicts an annotation names: itself, list items, union arms."""
    # typing_extensions' check: the wire models declare their TypedDicts from there
    if (isinstance(annotation, type) and issubclass(annotation, BaseModel)) or is_typeddict(
        annotation
    ):
        yield annotation
    for arg in get_args(annotation):
        yield from _models_in(arg)


def reachable(model: Any) -> list[Any]:
    """`model` and every model it nests, each once, in the order they are found."""
    seen: dict[Any, None] = {}
    stack = [model]
    while stack:
        m = stack.pop()
        if m in seen:
            continue
        seen[m] = None
        for annotation in _hints(m).values():
            stack.extend(_models_in(annotation))
    return list(seen)


def serves_chunk(model: Any) -> bool:
    names = set(_hints(model))
    return bool(CHUNK_INDEX_FIELDS & names) and bool(CHUNK_TEXT_FIELDS & names)


def carries_discussion(model: Any) -> bool:
    annotation = _hints(model).get("discussion")
    if annotation is None:
        return False
    return any(
        m is DiscussionHit or (DiscussionHit in reachable(m)) for m in _models_in(annotation)
    )


def missing(ops: list[Operation], exempt_ops: dict[str, str]) -> list[str]:
    """`<op>: <model>` for each chunk-serving model an op serves without `discussion`."""
    found = []
    for op in ops:
        if op.name in exempt_ops:
            continue
        for model in reachable(op.output_model):
            if model.__name__ in EXEMPT_MODELS or not serves_chunk(model):
                continue
            if not carries_discussion(model):
                found.append(f"{op.name}: {model.__name__}")
    return found


def test_every_chunk_an_op_serves_carries_discussion() -> None:
    """Fails when an op serves a chunk of a meeting or chat with no `discussion`: an agent
    reading it could not tell who said the text, or when."""
    assert missing(ALL_OPERATIONS, EXEMPT_OPS) == []


@pytest.mark.parametrize(("op", "model"), sorted(EXPLICIT.items()))
def test_each_passage_serving_model_carries_discussion(op: str, model: str) -> None:
    by_name = {m.__name__: m for m in reachable(OPERATIONS_BY_NAME[op].output_model)}
    assert model in by_name, f"{op} no longer serves {model}"
    assert carries_discussion(by_name[model])


def _fixture_op(*fields: str) -> Operation:
    """A registered op's copy whose output nests a model with `fields` and no
    `discussion`."""
    inner = create_model("FixtureHit", **dict.fromkeys(fields, (Any, None)))  # type: ignore[call-overload]
    outer = create_model("FixtureOutput", results=(list[inner], []))  # type: ignore[valid-type]
    return replace(OPERATIONS_BY_NAME["knowledge.search"], name="fixture.op", output_model=outer)


@pytest.mark.parametrize(
    "fields",
    [
        ("source_uri", "chunk_idx", "content"),
        ("source_uri", "section_chunk_idxs", "section_content"),
    ],
)
def test_a_chunk_without_discussion_fails_the_walk(fields: tuple[str, ...]) -> None:
    assert missing([_fixture_op(*fields)], EXEMPT_OPS) == ["fixture.op: FixtureHit"]


def test_every_exemption_still_names_something() -> None:
    """Fails when an exempt op or model is renamed or removed: its entry would exempt
    nothing, and its replacement nothing would check."""
    assert set(EXEMPT_OPS) <= set(OPERATIONS_BY_NAME)
    served = {m.__name__ for op in ALL_OPERATIONS for m in reachable(op.output_model)}
    assert set(EXEMPT_MODELS) <= served


def test_the_walk_sees_the_outline() -> None:
    """Without its exemption knowledge.outline fails the walk: the walker reaches the
    op's assembled section."""
    without = {k: v for k, v in EXEMPT_OPS.items() if k != "knowledge.outline"}
    outline = [OPERATIONS_BY_NAME["knowledge.outline"]]
    assert missing(outline, without) == ["knowledge.outline: KnowledgeOutlineOutput"]
