"""`served_row_value` reads the value a row serves as `SERVED_VALUE` reads it in SQL.

A row read from `loom.memory` carries its stored text beside its JSON column. The column of
a row stored with date inference on renders a string that reads as a date in another
spelling, and a read serves the string as the text holds it. Every other difference
between the text and the column (a null member, an empty object, a whole float, a float
past 2**53, the writer's spacing) is served as the column renders it, so the hash of a
version written without a new value is the hash its head serves. A column that is not the
object of its text, as a restore can store one, reads as the text's object.

A refusal record and a refusal check read both the served value and the column's object:
a build that reads the column alone records and checks by the column.
"""

from __future__ import annotations

import json
from datetime import datetime
from typing import Any

import pytest

from server.core.errors import ValidationError
from server.core.hashing import served_row_value, sha256_value
from server.memory.domain.proposal_review import served_sha256
from server.memory.store import refusals, shared, sql
from server.memory.store.rows import _hydrate, build_memory_version_row
from server.memory.store.sql import SERVED_VALUE
from tests.unit.test_memory_refusals import _Policy
from tests.unit.test_served_value_strings import ROWS, _run, needs_clickhouse

WRITTEN = {"day": "2024-1-1"}
# The row a read of `loom.memory` returns for `WRITTEN` stored with date inference on.
STORED = {"value": '{"day": "2024-1-1"}', "value_json": '{"day":"2024-01-01"}'}
# The column's object: what a build that reads the JSON column alone takes for the row.
RENDERED = {"day": "2024-01-01"}
_SCOPE = {
    "org": "o",
    "namespace": "n",
    "agent": "a",
    "user_id": "u",
    "session_id": "-",
    "memory_key": "k",
}

# (the stored text, the value a read serves, the JSON column's rendering)
SHAPES: dict[str, tuple[str, str, str]] = {
    "a date stored with inference on": (
        STORED["value"],
        '{"day":"2024-1-1"}',
        '{"day":"2024-01-01"}',
    ),
    "a whole float": ('{"score": 1.0}', '{"score":1}', '{"score":1}'),
    "a null member": ('{"note": null, "a": 1}', '{"a":1}', '{"a":1}'),
    "an empty object": ('{"meta": {}, "a": 1}', '{"a":1}', '{"a":1}'),
    "a float past 2**53": (
        '{"n": 1.8446744073709552e+19}',
        '{"n":18446744073709552000}',
        '{"n":18446744073709552000}',
    ),
}


def _canonical(value: Any) -> str:
    """The form `sha256_value` hashes: `1` and `1.0` differ in it."""
    return json.dumps(value, sort_keys=True, separators=(",", ":"))


def _parsed(text: str) -> Any:
    try:
        return json.loads(text)
    except json.JSONDecodeError:
        return text


def _head(text: str, served: str, column: str) -> Any:
    """The head the FINAL projection returns for a row, hydrated."""
    return _hydrate(
        {
            "memory_id": "00000000-0000-0000-0000-000000000001",
            "org": "o",
            "namespace": "n",
            "agent": "a",
            "user_id": "-",
            "session_id": "-",
            "memory_key": "k",
            "memory_type": "semantic",
            "value": served,
            "value_text": text,
            "value_json": column,
            "confidence": 1.0,
            "version": 7,
            "pinned": 0,
            "created_at": datetime(2030, 1, 1),
        }
    )


def test_an_object_is_read_with_its_strings_as_the_stored_text_spells_them() -> None:
    """Fails when the value of a row is its JSON column alone: the column of a row stored
    with date inference on spells `2024-1-1` as `2024-01-01`."""
    assert served_row_value(STORED) == WRITTEN
    assert served_sha256(STORED) == sha256_value(WRITTEN)


@pytest.mark.parametrize("shape", SHAPES)
def test_a_version_written_without_a_new_value_serves_the_hash_its_head_serves(shape: str) -> None:
    """Fails when a carried version reads another value than its head serves: the column
    alone differs for a date stored with inference on, and the text alone differs for a
    whole float, a null member, an empty object and a float past 2**53, which a read
    serves as the JSON type renders them. A commit check would then judge a pin, a lock
    or a new expiry as new content."""
    head = _head(*SHAPES[shape])
    carried = build_memory_version_row(head, pinned=1)
    assert (carried["value"], carried["value_json"]) == (SHAPES[shape][0], SHAPES[shape][2])
    assert _canonical(served_row_value(carried)) == _canonical(head.value)
    assert served_sha256(carried) == served_sha256(head)


@pytest.mark.parametrize(
    ("text", "column", "served"),
    [
        # The JSON type names a path by its keys joined with dots.
        ('{"a.b": "2024-1-1"}', '{"a":{"b":"2024-01-01"}}', {"a": {"b": "2024-1-1"}}),
        (
            '{"days": ["2024-1-1", null], "rows": [{"day": "2024-2-2", "none": null}, {}]}',
            '{"days":["2024-01-01",null],"rows":[{"day":"2024-02-02"},{}]}',
            {"days": ["2024-1-1", None], "rows": [{"day": "2024-2-2"}, {}]},
        ),
        # A text the JSON type does not parse to an object serves the column as it is.
        ('{"day": "x", "day": "2024-1-1"}', '{"day":"2024-01-01"}', {"day": "2024-01-01"}),
        (
            '{"a": {"b": "2024-1-1"}, "a.b": "2024-1-1"}',
            '{"a":{"b":"2024-01-01"}}',
            {"a": {"b": "2024-01-01"}},
        ),
        ('"2024-1-1"', '{"text":"2024-01-01"}', {"text": "2024-01-01"}),
        ("{not json", '{"day":"2024-01-01"}', {"day": "2024-01-01"}),
    ],
    ids=[
        "a dotted key",
        "arrays",
        "a repeated key",
        "a repeated path",
        "a string",
        "unparsed text",
    ],
)
def test_a_string_is_found_by_its_path_and_a_text_that_is_no_object_changes_nothing(
    text: str, column: str, served: Any
) -> None:
    """Fails when a string under a key that holds a dot or inside an array keeps the
    column's spelling, or when a text `SERVED_VALUE` serves the column for (a repeated
    key, a path named twice, a string, unparsed text) changes what the column holds."""
    assert _canonical(served_row_value({"value": text, "value_json": column})) == _canonical(served)


@pytest.mark.parametrize(
    ("text", "column"),
    [
        ('{"a": "x", "n": 2}', '{"b":"y","n":1}'),
        ('{"n": 2}', '{"n":1}'),
        ('{"policy": "p", "limit": 9000, "note": "x"}', '{"limit":30,"policy":"p"}'),
        # No double holds the column's number, so it is compared as the integer it is.
        ('{"n": 2}', '{"n":1' + "0" * 400 + "}"),
    ],
    ids=[
        "another member",
        "another number",
        "a member the column lacks",
        "an integer past the float range",
    ],
)
def test_a_column_that_holds_another_object_reads_as_the_text(text: str, column: str) -> None:
    """Fails when a row whose column is not the object of its text reads as the column. A
    restore stores a payload's `value` beside its `value_json`, and a read serves the
    text's object: the suite gate would take the row for a restatement of a head that
    serves the column's object, and the refusal check would miss a member only the text
    holds."""
    got = served_row_value({"value": text, "value_json": column})
    assert _canonical(got) == _canonical(json.loads(text))


@pytest.mark.parametrize(
    ("text", "column", "served"),
    [
        (
            '{"big": 12345678901234567890123, "day": "2024-1-1"}',
            '{"big":"12345678901234567890123","day":"2024-01-01"}',
            {"big": "12345678901234567890123", "day": "2024-1-1"},
        ),
        (
            '{"flags": [true, "2024-1-1"], "bits": [true, 2]}',
            '{"bits":[1,2],"flags":["true","2024-01-01"]}',
            {"bits": [1, 2], "flags": ["true", "2024-1-1"]},
        ),
        # The column renders the key twice and a parse keeps the last, as the parse of
        # what a read serves does.
        ('{"a": 1, "a.b": "2024-1-1"}', '{"a":1,"a":{"b":"2024-01-01"}}', {"a": {"b": "2024-1-1"}}),
        # The column holds a float as a double and renders one from 2**53 up as an integer
        # of its shortest digits, and an integer beside a float in an array as a double.
        (
            '{"n": 1.8446744073709552e+19}',
            '{"n":18446744073709552000}',
            {"n": 18446744073709552000},
        ),
        (
            '{"mixed": [9007199254740993, 0.5]}',
            '{"mixed":[9007199254740992,0.5]}',
            {"mixed": [9007199254740992, 0.5]},
        ),
    ],
    ids=[
        "an integer past 64 bits",
        "a boolean in an array",
        "a key that starts a dotted key",
        "a float past 2**53",
        "an integer past 2**53 beside a float",
    ],
)
def test_what_the_column_renders_otherwise_is_still_the_object_of_its_text(
    text: str, column: str, served: Any
) -> None:
    """Fails when a column ClickHouse parsed from the text is taken for another object
    because it renders a member that is no date-like string otherwise: the row would read
    as its text, and a version written without a new value would hash differently from
    its head."""
    assert _canonical(served_row_value({"value": text, "value_json": column})) == _canonical(served)


@pytest.mark.parametrize(
    ("text", "column", "read", "served"),
    [
        (
            '{"limit": 9000, "note": null, "meta": {}, "score": 1.0, "a.b": "x"}',
            '{"limit":30}',
            {"limit": 9000, "note": None, "meta": {}, "score": 1.0, "a.b": "x"},
            {"limit": 9000, "score": 1, "a": {"b": "x"}},
        ),
        ('{"a": 1, "tags": []}', '{"a":1}', {"a": 1}, {"a": 1, "tags": []}),
    ],
    ids=["members the JSON type drops or nests", "an empty array the column lacks"],
)
def test_a_column_that_holds_another_object_is_read_within_two_limits(
    text: str, column: str, read: Any, served: Any
) -> None:
    """The reading of a row whose `value_json` is not the object of its `value`, which
    only a restore of a payload that names the two apart stores, where it is not the
    `served` object `SERVED_VALUE` returns for the row. Fails when either limit moves: the
    text's object keeps a null member, an empty object, a whole float and a dotted key,
    which the cast drops, renders as an integer or nests; and an empty array is no leaf,
    so a column that differs from its text only by one reads as the column."""
    got = served_row_value({"value": text, "value_json": column})
    assert _canonical(got) == _canonical(read)
    assert _canonical(got) != _canonical(served)


def test_a_text_nested_past_what_the_parser_reads_serves_the_column() -> None:
    """Fails when a text the parser refuses for its depth raises through the helper: a
    restore's row carries any text beside its column, and the refusal check reads it."""
    deep = "[" * 100_000 + "]" * 100_000
    assert served_row_value({"value": deep, "value_json": '{"a":1}'}) == {"a": 1}


def test_a_column_nested_to_the_depth_the_parser_reads_is_served_without_raising() -> None:
    """Fails when a column that is not the object of its text raises where it nests to
    the depth the parser reads: the column is parsed a second time a call further down
    the stack. Every depth around the parser's serves the text's object or, from the
    depth the second parse stops at, the column's text."""

    def rendered(depth: int) -> str:
        return '{"a":' * depth + "1" + "}" * depth

    reads, stops = 1_000, 200_000
    while stops - reads > 1:
        middle = (reads + stops) // 2
        try:
            json.loads(rendered(middle))
            reads = middle
        except RecursionError:
            stops = middle
    for depth in range(reads - 8, reads + 3):
        column = rendered(depth)
        served = served_row_value({"value": '{"x": 1}', "value_json": column})
        assert served in ({"x": 1}, column), depth


@pytest.mark.parametrize("native", [False, True], ids=["clickhouse", "postgres"])
@pytest.mark.parametrize("recorded", [RENDERED, WRITTEN], ids=["the column", "as written"])
async def test_a_record_of_either_reading_refuses_the_row(native: bool, recorded: Any) -> None:
    """Fails when the refusal check inspects one reading of a row whose column spells a
    string otherwise. A build that reads the column alone recorded a deleted row under
    the digest of the column's object, so a restored or carried version of that row
    would be stored and served."""
    row = {**_SCOPE, **STORED}
    check = refusals.check_postgres if native else refusals.check_clickhouse
    with pytest.raises(ValidationError, match="refused"):
        await check(_Policy(recorded), [row])
    await check(_Policy({"day": "2024-02-02"}), [row])


async def test_every_refusal_read_inspects_both_readings(monkeypatch: pytest.MonkeyPatch) -> None:
    """Fails when the rows a caller leaves out, a promotion's source or a retired
    embedding row is checked by one reading: a record of the column's object would not
    match it. A refused row is named once."""
    store = _Policy(RENDERED)
    row = {**_SCOPE, **STORED}
    other = {**_SCOPE, "value": '{"day": "2024-3-3"}', "value_json": '{"day":"2024-03-03"}'}
    assert await refusals.refused_rows(store, [other, row]) == [1]
    # A record this build takes holds both digests, so both readings of the row match.
    assert await refusals.refused_rows(_Policy(RENDERED, WRITTEN), [other, row]) == [1]
    assert await refusals._shared_values_refused(store, None, [row])
    assert not await refusals._shared_values_refused(store, None, [other])

    async def deleted(*_: Any) -> None:
        return None

    monkeypatch.setattr(refusals, "_delete_old_vector", deleted)
    retired: list[dict[str, Any]] = []
    tombstone = {**_SCOPE, "version": 8, "tombstoned_at": datetime(2030, 1, 1)}
    kept = await refusals._embedding_retirements(store, [tombstone], [row], lambda _: None, retired)
    assert (kept, retired) == ([], [tombstone])


def test_a_refusal_record_holds_the_digest_of_both_readings(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Fails when the record of a deleted row holds one reading: a replica that reads the
    column alone checks a row by the column's object, and this build checks a row stored
    again with its value as written by the written object. A row whose column is its
    text records one digest."""
    monkeypatch.setattr(refusals, "_writer", lambda: "process:test")

    def digests(row: dict[str, Any]) -> list[str]:
        return sorted(r["digest"] for r in refusals._policy([{**_SCOPE, **row}]))

    assert digests(STORED) == sorted([sha256_value(WRITTEN), sha256_value(RENDERED)])
    text = json.dumps(WRITTEN)
    assert digests({"value": text, "value_json": text}) == [sha256_value(WRITTEN)]


def test_a_row_built_for_a_new_value_reads_as_the_value_its_writer_sent() -> None:
    """Fails when the row a write builds, whose column is the text of its value, loses a
    null member, an empty object or a whole float: the refusal check and the review rule
    would read another value than the writer's."""
    sent = {"note": None, "meta": {}, "score": 1.0, "day": "2024-1-1"}
    text = json.dumps(sent)
    assert _canonical(served_row_value({"value": text, "value_json": text})) == _canonical(sent)


async def test_a_shared_copy_is_hashed_from_its_text(monkeypatch: pytest.MonkeyPatch) -> None:
    """Fails when the permit of a promotion or the hash of a shared hit reads a shared copy
    from anything but its text. `loom.shared` holds no JSON column: the copy's text is the
    value its source served, with its strings as written."""
    copy = {"org": "o", "namespace": "n", "memory_key": "k", "value": json.dumps(WRITTEN)}
    permit = refusals._shared_permit.set(("o", "n", "k", sha256_value(WRITTEN)))
    try:
        refusals.assert_shared_publication(copy)
        with pytest.raises(ValidationError):
            refusals.assert_shared_publication({**copy, "value": STORED["value_json"]})
    finally:
        refusals._shared_permit.reset(permit)

    async def rows(*_: Any, **__: Any) -> list[dict[str, Any]]:
        return [{"namespace": "n", "memory_key": "k", "value": copy["value"], "version": 1}]

    monkeypatch.setattr(shared, "query_all_sliced", rows)
    monkeypatch.setattr(shared, "_default_client", lambda: None)
    hit = (await shared.guidance_heads("o", [("n", "k")]))[("n", "k")]
    assert hit["content_sha256"] == sha256_value(WRITTEN)


@needs_clickhouse
def test_the_python_reading_serves_what_the_statement_serves() -> None:
    """Fails when `served_row_value` over a row a statement returns differs from what
    `SERVED_VALUE` serves for it, for any row of `ROWS`: the row with its stored text, the
    row with the served projection as its `value`, and the version row built from the
    head the FINAL projection returns. No row is excepted."""
    read = _run(
        f"SELECT memory_key, {SERVED_VALUE} AS served, memory.value AS text, "
        "toString(value_json) AS column FROM loom.memory ORDER BY memory_key"
    )
    heads = _run(f"SELECT * FROM ({sql._MEMORY_FINAL_PROJECTION}) ORDER BY memory_key")
    assert set(read) == set(heads) == set(ROWS)
    for key, row in read.items():
        served = _canonical(_parsed(row["served"]))
        for value in (row["text"], row["served"]):
            got = served_row_value({"value": value, "value_json": row["column"]})
            assert _canonical(got) == served, key
        head = _hydrate(heads[key])
        assert _canonical(head.value) == served, key
        assert _canonical(served_row_value(build_memory_version_row(head))) == served, key
