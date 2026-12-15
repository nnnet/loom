"""An answer nested deeper than the encoder writes is served cut and noted: every array
and object below level 116 of the answer is null, `degraded` lists `answer: nesting_cut`,
and the handler's result is not changed. Any other answer is the dump it always was."""

from __future__ import annotations

import json
import types
import typing
from datetime import UTC, datetime
from typing import Annotated, Any, Union, get_args, get_origin

import pytest
from pydantic import BaseModel, ConfigDict, field_serializer
from typing_extensions import is_typeddict

from server.core.nesting import ANSWER_CUT, ANSWER_WRAP, MAX_NESTING
from server.observability import degradations
from server.operations.registry import ALL_OPERATIONS
from server.transport import arg_check
from tests.unit.nesting_transports import IDENT, arrays, depth_of, mixed, objects, probe, wire

_REAL = {op.name: op for op in ALL_OPERATIONS}
_NOTE = "answer: nesting_cut"
_CUT_AT = ANSWER_CUT

# An op per answer shape, with the fields that lead to a free-form one: on the answer,
# in a list of rows, in a nested model, and the deepest place any answer holds one.
_PATHS = {
    "memory.get": "value",
    "memory.list": "entries.value",
    "memory.history": "rows.value",
    "run.reliance": "items.revisions.served.value",
    "task.get": "task.brief",
    "conversation.get": "messages.metadata",
}


class _Read(BaseModel):
    org: str
    namespace: str
    agent: str = "-"


def _model_in(annotation: Any) -> tuple[type[BaseModel], bool]:
    """The model a field holds, and whether it holds a list of them."""
    if isinstance(annotation, type) and issubclass(annotation, BaseModel):
        return annotation, False
    if get_origin(annotation) is list:
        return _model_in(get_args(annotation)[0])[0], True
    for inner in get_args(annotation):
        if inner is not type(None):
            return _model_in(inner)
    raise AssertionError(annotation)


def _holding(model: type[BaseModel], path: list[str], value: Any) -> BaseModel:
    """The answer model with `value` at the end of `path`, as a handler builds it."""
    name, rest = path[0], path[1:]
    if not rest:
        return model.model_construct(**{name: value})
    inner, listed = _model_in(model.model_fields[name].annotation)
    child = _holding(inner, rest, value)
    return model.model_construct(**{name: [child] if listed else child})


def _answer(real: str, value: Any) -> BaseModel:
    return _holding(_REAL[real].output_model, _PATHS[real].split("."), value)


@pytest.fixture
def env(monkeypatch: pytest.MonkeyPatch) -> dict[str, Any]:
    held: dict[str, Any] = {}
    ran: list[str] = []

    def _handler(real: str) -> Any:
        async def _run(_inp: Any) -> Any:
            ran.append(real)
            return held[real]

        return _run

    ops = {
        real: probe(
            "test.cut_" + real.replace(".", "_"), _Read, _REAL[real].output_model, _handler(real)
        )
        for real in _PATHS
    }
    return {"ops": ops, "held": held, "ran": ran, "wired": wire(monkeypatch, list(ops.values()))}


def _frame(response: Any, *, batch: bool) -> dict[str, Any]:
    """The tool call's JSON-RPC result from a `/mcp` response."""
    assert response.status_code == 200, response.text
    frames = response.json() if batch else [response.json()]
    (frame,) = [f for f in frames if f["id"] == 1]
    assert frame["result"]["isError"] is False, frame
    return frame["result"]["structuredContent"]  # type: ignore[no-any-return]


@pytest.mark.parametrize("real", sorted(_PATHS))
def test_an_answer_holding_a_value_too_deep_to_encode_is_served_cut(
    env: dict[str, Any], real: str
) -> None:
    """Fails when such an answer is not served: over HTTP, in an MCP frame and in an MCP
    batch it answers with the note, nested to the cut and no deeper, from a copy."""
    value = mixed(300)
    answer = env["held"][real] = _answer(real, value)
    op, wired = env["ops"][real], env["wired"]

    over_http = wired.post(op, IDENT)
    assert over_http.status_code == 200, over_http.text
    bodies = [
        over_http.json(),
        _frame(wired.frames(op, IDENT, batch=False), batch=False),
        _frame(wired.frames(op, IDENT, batch=True), batch=True),
    ]
    shallow = arg_check.served(_answer(real, {"a": 1}))[1]
    for body in bodies:
        assert body["degraded"] == [_NOTE]
        assert depth_of(body) == _CUT_AT
        assert set(body) - {"degraded"} <= set(shallow)  # MCP leaves out empty fields
    assert set(bodies[0]) - {"degraded"} == set(shallow)
    # The handler's result is the object it returned, holding the value whole.
    assert env["held"][real] is answer and depth_of(value) == 300
    assert env["ran"] == [real] * 3


@pytest.mark.parametrize("real", sorted(_PATHS))
def test_an_answer_the_encoder_writes_is_its_dump_with_no_note(
    env: dict[str, Any], real: str
) -> None:
    """Fails when an answer the encoder writes is cut, noted or dumped another way: the
    encoded text is compared, which holds the order of the keys and each number's type."""
    for value in ({"a": [1, {"b": "text"}]}, mixed(200)):
        answer = env["held"][real] = _answer(real, value)
        dumped = answer.model_dump(mode="json")
        degradations.begin()
        served_answer, served_dump = arg_check.served(answer)
        assert served_answer is answer and json.dumps(served_dump) == json.dumps(dumped)
        assert degradations.current() == []
        over_http = env["wired"].post(env["ops"][real], IDENT)
        assert over_http.status_code == 200 and json.dumps(over_http.json()) == json.dumps(dumped)


@pytest.mark.parametrize("real", ["memory.get", "run.reliance"])
def test_every_depth_around_the_encoder_s_is_answered_on_both_transports(
    env: dict[str, Any], real: str
) -> None:
    """Fails when an answer near the depth the encoder writes is neither whole with no
    note nor cut with it, over HTTP, in an MCP frame or in an MCP batch."""
    op, wired = env["ops"][real], env["wired"]
    whole = []
    for depth in range(230, 261):
        env["held"][real] = _answer(real, mixed(depth))
        over_http = wired.post(op, IDENT)
        assert over_http.status_code == 200, (depth, over_http.text)
        bodies = [
            over_http.json(),
            _frame(wired.frames(op, IDENT, batch=False), batch=False),
            _frame(wired.frames(op, IDENT, batch=True), batch=True),
        ]
        notes = [body.get("degraded") for body in bodies]
        assert notes in ([None] * 3, [[_NOTE]] * 3), (depth, notes)
        if notes[0] is None:
            whole.append(depth)
            assert bodies[0] == env["held"][real].model_dump(mode="json")
        else:
            assert {depth_of(body) for body in bodies} == {_CUT_AT}
    # Whole up to one depth and cut from the next.
    assert whole == list(range(230, 230 + len(whole)))


def test_a_replay_answers_the_cut_body_and_its_note(env: dict[str, Any]) -> None:
    """Fails when the stored answer of a cut one is the whole value or lacks the note."""
    real = "memory.get"
    env["held"][real] = _answer(real, mixed(300))
    op, wired = env["ops"][real], env["wired"]
    first = wired.post(op, IDENT, "k")
    again = wired.post(op, IDENT, "k")
    assert first.status_code == 200 and again.headers.get("X-Idempotent-Replay") == "true"
    assert again.json() == first.json() and first.json()["degraded"] == [_NOTE]
    over_mcp = wired.call(op, IDENT, "k")
    assert over_mcp["_meta"]["idempotentReplay"] is True
    replayed = over_mcp["structuredContent"]
    assert replayed["degraded"] == [_NOTE] and depth_of(replayed) == _CUT_AT
    assert env["ran"] == [real]


# Values whose cut leaves a null as the only member of an object.
_OBJECTS_ONLY = {
    "objects": objects(300),
    "one-deep-member": {"title": "x", "wrap": objects(300)},
}


@pytest.mark.parametrize("shape", sorted(_OBJECTS_ONLY))
@pytest.mark.parametrize("real", ["memory.get", "memory.list", "task.get"])
def test_a_cut_value_is_served_over_mcp_as_it_is_over_http_and_a_write_refuses_it(
    env: dict[str, Any], real: str, shape: str
) -> None:
    """Fails when the MCP result leaves out a null of the cut, or an object it leaves
    empty: in a frame, in a batch and in a replay the value is the one HTTP serves,
    nested deeper than a write accepts, beside the note."""
    env["held"][real] = _answer(real, _OBJECTS_ONLY[shape])
    op, wired = env["ops"][real], env["wired"]

    def _value(body: dict[str, Any]) -> Any:
        for name in _PATHS[real].split("."):
            held = body[name]
            body = held[0] if isinstance(held, list) else held
        return body

    over_http = wired.post(op, IDENT).json()
    kept = _value(over_http)
    assert depth_of(kept) > MAX_NESTING
    first = wired.call(op, IDENT, "k")
    replayed = wired.call(op, IDENT, "k")
    assert first.get("_meta") is None and replayed["_meta"]["idempotentReplay"] is True
    for body in (
        _frame(wired.frames(op, IDENT, batch=False), batch=False),
        _frame(wired.frames(op, IDENT, batch=True), batch=True),
        first["structuredContent"],
        replayed["structuredContent"],
    ):
        assert body["degraded"] == [_NOTE]
        assert _value(body) == kept
        refused = arg_check.nesting_refusal(_REAL["memory.set"], {**IDENT, "value": _value(body)})
        assert refused is not None and refused["field"] == "value"


def _task_row(brief: Any) -> dict[str, Any]:
    """A task row as the store returns it, its brief the stored text of `brief`."""
    at = datetime(2030, 1, 1, tzinfo=UTC)
    return {
        "task_id": "00000000-0000-0000-0000-000000000001",
        "org": "o",
        "inbox": "i",
        "namespace": "n",
        "kind": "k",
        "priority": 2,
        "disclosure": "internal",
        "status": "todo",
        "title": "t",
        "brief": json.dumps(brief),
        "from_agent": "a",
        "outcome": json.dumps({"done": True}),
        "created_at": at,
        "updated_at": at,
        "version": 3,
    }


def test_a_task_list_holding_a_brief_too_deep_to_encode_is_served_cut(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Fails when the handler dumps its rows in JSON mode itself: the answer is built by
    the real handler from a stored row, and is served cut and noted on both transports,
    its brief nested deeper than a write accepts. A brief the encoder writes is listed
    as the JSON-mode dump of its task."""
    from server.tasks.api.models_task import TaskListInput
    from server.tasks.app import common, reads

    row = _task_row({"title": "x", "wrap": objects(300)})

    async def _rows(*_a: Any, **_k: Any) -> list[dict[str, Any]]:
        return [row]

    async def _inbox(*_a: Any, **_k: Any) -> dict[str, Any]:
        return {}

    monkeypatch.setattr(reads.repo, "list_tasks", _rows)
    monkeypatch.setattr(reads, "_load_readable_inbox", _inbox)
    listing = probe(
        "test.cut_task_list",
        _Read,
        _REAL["task.list"].output_model,
        lambda _inp: reads.handle_task_list(TaskListInput(**IDENT, inbox="i")),
        writes=False,
    )
    wired = wire(monkeypatch, [listing])
    over_http = wired.post(listing, IDENT)
    assert over_http.status_code == 200, over_http.text
    for body in (
        over_http.json(),
        _frame(wired.frames(listing, IDENT, batch=False), batch=False),
        _frame(wired.frames(listing, IDENT, batch=True), batch=True),
    ):
        assert body["degraded"] == [_NOTE] and depth_of(body) == _CUT_AT
        (task,) = body["tasks"]
        assert task["brief"]["title"] == "x" and depth_of(task["brief"]) > MAX_NESTING
        assert task["outcome"] == {"done": True} and task["version"] == 3

    row["brief"] = json.dumps({"a": [1, {"b": "text"}]})
    whole = wired.post(listing, IDENT).json()
    assert "degraded" not in whole
    assert json.dumps(whole["tasks"]) == json.dumps([common._payload(row).model_dump(mode="json")])


def test_a_stale_task_update_answers_its_409_with_the_current_task_cut(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Fails when the 409 of an edit made on a stale version cannot be encoded: it holds
    the current task from a copy cut as an answer is, its brief nested deeper than a
    write accepts, and a brief the encoder writes whole."""
    from server.tasks.api.models_task import TaskUpdateInput
    from server.tasks.app import common, transitions

    row = _task_row({"title": "x", "wrap": objects(300)})

    async def _task(*_a: Any, **_k: Any) -> dict[str, Any]:
        return row

    async def _owner_side(*_a: Any, **_k: Any) -> tuple[bool, bool]:
        return True, False

    monkeypatch.setattr(transitions, "_load_task", _task)
    monkeypatch.setattr(transitions, "_owner_check", _owner_side)
    stale = TaskUpdateInput(**IDENT, task_id=row["task_id"], if_match_version=2, title="new")
    update = probe(
        "test.cut_task_update",
        _Read,
        _REAL["task.update"].output_model,
        lambda _inp: transitions.handle_task_update(stale),
    )
    wired = wire(monkeypatch, [update])
    refused = wired.post(update, IDENT)
    assert refused.status_code == 409, refused.text
    detail = refused.json()["detail"]
    assert detail["code"] == "PRECONDITION_FAILED" and detail["current_version"] == 3
    brief = detail["current"]["brief"]
    assert brief["title"] == "x" and MAX_NESTING < depth_of(brief) == _CUT_AT - 1
    over_mcp = wired.call(update, IDENT)
    assert over_mcp["isError"] is True
    assert over_mcp["structuredContent"]["current"]["brief"] == brief

    row["brief"] = json.dumps({"a": [1, {"b": "text"}]})
    whole = wired.post(update, IDENT).json()["detail"]["current"]
    assert json.dumps(whole) == json.dumps(common._payload(row).model_dump(mode="json"))


def test_a_write_refuses_what_a_cut_answer_kept_of_a_value(env: dict[str, Any]) -> None:
    """Fails when the kept part of a cut value is one a write accepts: writing back what
    was read would store the cut value over the whole one."""
    degradations.begin()
    _, body = arg_check.served(_answer("memory.get", arrays(300)))
    assert depth_of(body["value"]) == _CUT_AT - 1 > MAX_NESTING
    refused = arg_check.nesting_refusal(_REAL["memory.set"], {**IDENT, "value": body["value"]})
    assert refused is not None and refused["field"] == "value"


class _Unencodable(BaseModel):
    value: Any = None

    @field_serializer("value")
    def _refuse(self, _value: Any) -> Any:
        raise ValueError("not a depth error")


def test_an_encode_error_that_is_not_depth_is_raised_and_noted_nowhere() -> None:
    """Fails when any encode error is taken for depth: the answer still fails."""
    degradations.begin()
    with pytest.raises(ValueError, match="not a depth error"):
        arg_check.served(_Unencodable(value=[1]))
    assert degradations.current() == []
    assert arg_check.served({"plain": arrays(300)})[0] == {"plain": arrays(300)}


def _levels_above_free_form(
    annotation: Any, level: int, on_path: frozenset[type], found: list[int], unwalked: list[Any]
) -> None:
    """Records, for each free-form field under `annotation`, how many arrays and objects
    of the answer enclose it, and each tuple or set that holds one and each model that
    allows extra fields."""
    origin = get_origin(annotation)
    if annotation is Any or annotation is object or isinstance(annotation, typing.TypeAliasType):
        found.append(level)
    elif origin is Annotated:
        _levels_above_free_form(get_args(annotation)[0], level, on_path, found, unwalked)
    elif origin in (Union, types.UnionType):
        for inner in get_args(annotation):
            _levels_above_free_form(inner, level, on_path, found, unwalked)
    elif isinstance(annotation, type) and issubclass(annotation, BaseModel):
        if annotation.model_config.get("extra") == "allow":
            unwalked.append(annotation)  # its extra fields are held outside its instance dict
        if annotation not in on_path:
            for info in annotation.model_fields.values():
                _levels_above_free_form(
                    info.annotation, level + 1, on_path | {annotation}, found, unwalked
                )
    elif is_typeddict(annotation):
        for inner in typing.get_type_hints(annotation).values():
            _levels_above_free_form(inner, level + 1, on_path, found, unwalked)
    elif origin in (list, dict) or annotation in (list, dict):
        held = get_args(annotation)[-1] if get_args(annotation) else Any
        if held is Any or held is object:
            found.append(level)  # the field itself is free-form
        else:
            _levels_above_free_form(held, level + 1, on_path, found, unwalked)
    elif origin is not None and origin is not typing.Literal:
        inside: list[int] = []
        for inner in get_args(annotation):
            _levels_above_free_form(inner, level + 1, on_path, inside, unwalked)
        if inside:
            unwalked.append(annotation)
    elif annotation in (tuple, set, frozenset):
        unwalked.append(annotation)


def test_every_answer_holds_its_free_form_fields_within_the_wrap_and_in_what_a_cut_descends() -> (
    None
):
    """Fails when an op's answer puts more arrays and objects above a free-form field
    than the wrap stands for (less the three of an MCP batch frame), or holds one inside
    a tuple or a set, or in a model that allows extra fields, which a cut does not
    descend."""
    deepest, unwalked = 0, []
    for op in ALL_OPERATIONS:
        found: list[int] = []
        held: list[Any] = []
        _levels_above_free_form(op.output_model, 0, frozenset(), found, held)
        deepest = max([deepest, *found])
        unwalked += [(op.name, annotation) for annotation in held]
    assert unwalked == []
    assert 1 <= deepest <= ANSWER_WRAP - 3


class _Open(BaseModel):
    model_config = ConfigDict(extra="allow")

    value: Any = None


def test_the_walk_of_an_answer_names_a_model_that_allows_extra_fields() -> None:
    """Fails when the walk passes such a model: its extra fields are held outside its
    instance dict, where a cut does not descend."""
    found: list[int] = []
    unwalked: list[Any] = []
    _levels_above_free_form(_Open, 0, frozenset(), found, unwalked)
    assert unwalked == [_Open] and found == [1]
