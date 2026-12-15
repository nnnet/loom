"""A head is compared by its stored text.

`MemoryRow.value` has two readings, by the statement that fed the row: the JSON type's
rendering for a row of the full projection (which carries the text beside it as
`value_text`), and the parsed text for a `SELECT *` row, a version row and a Postgres
head. The rendering drops a null member and an empty object member, serves a whole float
as an integer and nests a dotted key, so a comparison of one reading with the other
takes an unchanged head for a changed one. No ClickHouse.
"""

from __future__ import annotations

import json

import pytest

from server.memory.store import pg_memory, rows
from server.memory.store.delete_checks import checked_state_sha256
from server.memory.store.rows import MemoryRow
from tests.unit.test_version_row_value_bytes import _ch_row

# (the stored text, the JSON type's rendering of it)
_READINGS = [
    ('{"a": 1}', '{"a":1}'),
    ('{"a": 1.0}', '{"a":1}'),
    ('{"a": 1, "b": null}', '{"a":1}'),
    ('{"a": 1, "b": {}}', '{"a":1}'),
    ('{"a.b": 1}', '{"a":{"b":1}}'),
]


def _projected(text: str, rendered: str) -> MemoryRow:
    """The head as the full projection reads it: the rendering, the text beside it."""
    return rows._hydrate(_ch_row(value=rendered, value_text=text, value_json=rendered))


def _selected(text: str, **over: object) -> MemoryRow:
    """The head as a `SELECT *` reads it: the text alone."""
    return rows._hydrate(_ch_row(value=text, **over))


@pytest.mark.parametrize(("text", "rendered"), _READINGS)
def test_a_head_is_the_same_head_under_either_reading(text: str, rendered: str) -> None:
    """Fails when the compared value is the reading the statement gave: the projection's
    row then differs from its own version row and from the `SELECT *` row of one head,
    for every text but the first."""
    head = _projected(text, rendered)
    assert pg_memory.unchanged(head, rows.build_memory_version_row(head))
    assert rows.memory_head_state(head) == rows.memory_head_state(_selected(text))


@pytest.mark.parametrize(("text", "rendered"), _READINGS)
def test_the_checked_state_hash_is_one_hash_under_either_reading(text: str, rendered: str) -> None:
    """Fails when the hash a delete records from the projection's row is not the hash its
    recovery computes from the history's `SELECT *` row."""
    assert checked_state_sha256(_projected(text, rendered)) == checked_state_sha256(_selected(text))


def test_a_changed_text_or_version_is_a_changed_head() -> None:
    """Fails when the comparison takes two heads for one: another text, another version,
    or two texts that render alike."""
    head = _projected('{"a": 1, "b": null}', '{"a":1}')
    assert not pg_memory.unchanged(head, _selected('{"a": 2, "b": null}'))
    assert not pg_memory.unchanged(head, _selected('{"a": 1, "b": null}', version=101))
    assert not pg_memory.unchanged(head, _projected('{"a": 1}', '{"a":1}'))


def test_a_row_without_its_text_is_compared_by_its_value() -> None:
    """Fails when a row that carries no stored text (one built from a parsed value, a
    preview page's truncated row) is compared by anything but its `value`."""
    built = MemoryRow.from_snapshot({"value": {"b": None, "a": 1.0}})
    assert built.value_text == ""
    assert rows.compared_value(built) == '{"a":1.0,"b":null}'
    preview = rows._hydrate(_ch_row(value='{"a": 1', value_truncated=1))
    assert preview.value_text == ""
    assert rows.compared_value(preview) == json.dumps('{"a": 1')


def test_a_text_nested_past_the_parser_is_compared_as_its_text() -> None:
    """Fails when a stored text the parser refuses for its depth raises through the
    comparison."""
    deep = "[" * 100_000 + "]" * 100_000
    assert rows.compared_value(_projected(deep, '{"a":1}')) == json.dumps(deep)


def _nested(depth: int) -> str:
    """An object nested `depth` deep, as the comparison dumps it, whose innermost object
    holds two members."""
    return '{"a":' * (depth - 1) + '{"a":1,"b":2}' + "}" * (depth - 1)


def _parses(text: str) -> bool:
    try:
        rows.parse_memory_value(text)
    except RecursionError:
        return False
    return True


def _deepest_parsed() -> int:
    """The depth of the deepest `_nested` text the parser accepts, found by bisection."""
    accepted, refused = 1, 100_000
    assert _parses(_nested(accepted)) and not _parses(_nested(refused))
    while refused - accepted > 1:
        depth = (accepted + refused) // 2
        if _parses(_nested(depth)):
            accepted = depth
        else:
            refused = depth
    return accepted


def test_a_text_nested_to_the_parser_s_depth_is_compared_without_raising() -> None:
    """Fails when the dump of the parsed text is outside the handler: sorting the members
    of an object compares its keys one call deeper than the parser went, so the deepest
    text the parser accepts raises from the dump."""
    accepted = _deepest_parsed()
    for depth in range(accepted - 4, accepted + 5):
        text = _nested(depth)
        # The dump of the text's object is the text; past the depth, the text as a string.
        assert rows.compared_value(_projected(text, '{"a":1}')) in (text, json.dumps(text))


def test_a_read_serves_a_text_nested_past_the_parser_as_the_text() -> None:
    """Fails when a read of such a row raises: the parser's check still raises, and a
    read serves the text, as it serves a text that is not JSON."""
    from server.core.hashing import served_row_value

    text = "[" * 20_000 + "]" * 20_000
    with pytest.raises(RecursionError):
        rows.parse_memory_value(text)
    assert rows.read_memory_value(text) == text == rows.read_memory_value(text.encode())
    assert rows.read_memory_value('{"a": [1]}') == {"a": [1]}
    assert _selected(text).value == text
    rendered = '{"a":' * 20_000 + "1" + "}" * 20_000
    key = json.dumps({".".join("a" for _ in range(20_000)): 1})
    assert _projected(key, rendered).value == rendered
    assert served_row_value({"value": key, "value_json": rendered}) == rendered


def _served_as_text() -> list[MemoryRow]:
    """Heads whose text the parser cannot read: arrays, read as the text, and the object
    of one dotted key, read as the column's rendering."""
    key = json.dumps({".".join("a" for _ in range(20_000)): 1})
    return [
        _selected("[" * 20_000 + "]" * 20_000),
        _projected(key, '{"a":' * 20_000 + "1" + "}" * 20_000),
    ]


def test_a_head_served_as_a_string_its_stored_text_does_not_hold_is_told_apart() -> None:
    """Fails when a head whose text the parser cannot read is taken for one that holds a
    string, or when a head that holds a string, one that holds an object or one read
    without its text is taken for such a head."""
    for head in _served_as_text():
        assert isinstance(head.value, str) and rows.serves_unread_text(head)
    for text in ('"a string"', "no JSON", json.dumps("[" * 20_000), '"{\\"a\\": 1}"', "[1]"):
        assert not rows.serves_unread_text(_selected(text)), text[:20]
    assert not rows.serves_unread_text(_projected('{"a.b": 1}', '{"a":{"b":1}}'))
    preview = rows._hydrate(_ch_row(value="[" * 2_000, value_truncated=1))
    assert preview.value_text == "" and not rows.serves_unread_text(preview)


def test_an_update_or_a_move_that_keeps_the_value_refuses_a_string_the_row_does_not_hold() -> None:
    """Fails when an update or a move that sends no value stores the string a read served
    in place of the row's value: each answers the 422 of a write. One that sends its own
    value, or keeps a string the row holds, is not refused."""
    from fastapi import HTTPException

    from server.memory.api.models_crud import MemoryUpdateInput
    from server.memory.api.models_move import MemoryMoveInput
    from server.memory.app import move, update

    where = {"org": "test", "namespace": "ops-alerts"}
    tagged = MemoryUpdateInput(**where, memory_key="alert_3f9c", tags=["t"])
    moved = MemoryMoveInput(**where, agent="sre", from_key="alert_3f9c", to_key="renamed")
    for head in _served_as_text():
        for carry in (
            lambda head=head: update._revised_fields(tagged, head),
            lambda head=head: move._destination_input(moved, head),
        ):
            with pytest.raises(HTTPException) as refused:
                carry()
            assert refused.value.status_code == 422
            assert refused.value.detail == {
                "code": "VALIDATION_FAILED",
                "message": "the value to store nests arrays and objects more than 100 deep",
            }
        sent = tagged.model_copy(update={"value": "a new value"})
        assert update._revised_fields(sent, head)[0] == "a new value"
        renamed = moved.model_copy(update={"value": "a new value"})
        assert move._destination_input(renamed, head).value == "a new value"
    held = _selected(json.dumps("[" * 20_000))
    assert update._revised_fields(tagged, held)[0] == "[" * 20_000
    assert move._destination_input(moved, held).value == "[" * 20_000


def test_a_decoded_json_column_nested_past_the_encoder_is_read_as_the_text() -> None:
    """Fails when a row whose JSON column the client decoded raises where the column
    nests deeper than the encoder writes: the row serves its stored text, a column with
    no text beside it serves nothing, and a version row carries the text."""
    from server.core.hashing import served_row_value
    from server.memory.store import refusals

    parts = 20_000
    text = json.dumps({".".join("a" for _ in range(parts)): 1})
    column: object = 1
    for _ in range(parts):
        column = {"a": column}
    with pytest.raises(RecursionError):
        json.dumps(column)
    assert served_row_value({"value": text, "value_json": column}) == text
    assert served_row_value({"value_json": column}) is None
    assert refusals._readings({"value": text, "value_json": column}) == [text]
    head = _selected(text, value_json=column)
    assert head.value_json == text
    copy = rows.build_memory_version_row(head, version=head.version + 1)
    assert copy["value"] == text and copy["value_json"] == text
    # A column the encoder writes is carried as its JSON text.
    assert _selected('{"a": {"b": 1}}', value_json={"a": {"b": 1}}).value_json == '{"a": {"b": 1}}'


def _rendered(parts: int) -> str:
    return '{"a":' * parts + "1" + "}" * parts


@pytest.mark.parametrize("parts", [1_000, 1_500, 20_000])
def test_a_version_row_carries_a_json_column_the_store_parses(parts: int) -> None:
    """Fails when a copy of a row carries a rendering nested deeper than the JSON column
    parses, which the insert refuses: it carries the stored text of the object, which
    the column read when the row was written."""
    stored = json.dumps({".".join("a" for _ in range(parts)): 1})
    head = _projected(stored, _rendered(parts))
    copy = rows.build_memory_version_row(head, version=head.version + 1)
    assert copy["value"] == stored and copy["value_json"] == stored


def test_a_version_row_counts_the_arrays_a_dotted_key_holds() -> None:
    """Fails when only the objects of a rendering are counted: the column parses arrays
    and objects to one depth, so a key of 950 parts that holds 100 arrays renders nested
    1,050 with 950 objects, and its copy carries the stored text. One that renders
    nested 999 is carried as read."""

    def held(parts: int, arrays: int) -> tuple[str, str]:
        leaf = "[" * arrays + "1" + "]" * arrays
        stored = '{"' + ".".join("a" for _ in range(parts)) + '": ' + leaf + "}"
        return stored, '{"a":' * parts + leaf + "}" * parts

    stored, rendering = held(950, 100)
    head = _projected(stored, rendering)
    copy = rows.build_memory_version_row(head, version=head.version + 1)
    assert copy["value"] == stored and copy["value_json"] == stored
    stored, rendering = held(600, 399)
    head = _projected(stored, rendering)
    copy = rows.build_memory_version_row(head, version=head.version + 1)
    assert copy["value"] == stored and copy["value_json"] == rendering


def test_a_version_row_carries_the_json_column_as_read_where_the_store_parses_it() -> None:
    """Fails when the column of a copy is rewritten for a row the store parses: one
    nested as deep as the column parses, one of many objects nested nowhere deep, and
    one beside a text that is no object."""
    at_the_limit = _rendered(999)
    wide = json.dumps({"rows": [{"n": i} for i in range(2_000)]})
    beside_a_string = _rendered(1_500)
    for text, column in (
        (json.dumps({".".join("a" for _ in range(999)): 1}), at_the_limit),
        (wide, wide),
        ('"a string"', beside_a_string),
    ):
        head = _projected(text, column)
        copy = rows.build_memory_version_row(head, version=head.version + 1)
        assert copy["value"] == text and copy["value_json"] == column
