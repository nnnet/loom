"""The shared session protection vectors: the Python client's walk gives each vector with
an envelope its outcome, a bound transport gives each vector with a body its outcome, the
file has the form every client's reader expects, and the rows of an escape and of nested
objects hold the bytes they name."""

from __future__ import annotations

import copy
import json
from pathlib import Path
from typing import Any

import httpx
import pytest
from loom.session_protection import SessionProtection, SessionProtectionUnavailable
from loom.transport import Transport

from server.core.paths import REPO_ROOT

_FILE = REPO_ROOT / "sdk/testdata/session_protection_vectors.json"
_DOCUMENT: dict[str, Any] = json.loads(_FILE.read_text())
_VECTORS: list[dict[str, Any]] = _DOCUMENT["vectors"]
_ENVELOPES = [vector for vector in _VECTORS if "body" not in vector]
_BODIES = [vector for vector in _VECTORS if "body" in vector]
_OUTCOMES = {"mirrored", "clean", "refused"}


def _envelope(vector: dict[str, Any]) -> dict[str, Any]:
    """The vector's envelope with each fill applied in order. A filled array holds
    separate copies: the walk refuses a node it meets twice."""
    envelope: dict[str, Any] = copy.deepcopy(vector["envelope"])
    for fill in vector.get("fill", []):
        value = dict(fill["value"])
        repeat = fill.get("text_repeat")
        if repeat is not None:
            value["text"] = repeat["unit"] * repeat["count"]
        envelope[fill["key"]] = [copy.deepcopy(value) for _ in range(fill["count"])]
    return envelope


def _body(vector: dict[str, Any]) -> bytes:
    """The bytes of the vector's answer: a string is its UTF-8 bytes, an integer one byte,
    and an object its unit's UTF-8 bytes ``count`` times."""
    parts: list[bytes] = []
    for part in vector["body"]:
        if isinstance(part, str):
            parts.append(part.encode())
        elif isinstance(part, int):
            parts.append(bytes([part]))
        else:
            parts.append(part["unit"].encode() * part["count"])
    return b"".join(parts)


@pytest.mark.parametrize("vector", _ENVELOPES, ids=[vector["name"] for vector in _ENVELOPES])
def test_the_python_walk_gives_each_vector_its_outcome(
    vector: dict[str, Any], tmp_path: Path
) -> None:
    """Fails when the Python walk and the shared file disagree on one vector: every
    client's walk is tested against the same file, so one of the two is wrong."""
    family = SessionProtection.create(base=tmp_path / "state")
    envelope = _envelope(vector)
    if vector["expect"] == "refused":
        with pytest.raises(SessionProtectionUnavailable):
            family.observe(envelope)
        assert family.protected
        return
    assert family.observe(envelope) is envelope
    assert family.protected is (vector["expect"] == "mirrored")


@pytest.mark.asyncio
@pytest.mark.parametrize("vector", _BODIES, ids=[vector["name"] for vector in _BODIES])
async def test_a_bound_transport_gives_each_body_its_outcome(
    vector: dict[str, Any], tmp_path: Path
) -> None:
    """Fails when the Python client and the shared file disagree on the bytes of one
    answer: a bound client of every language is sent the same bytes, so one of the two
    is wrong."""
    family = SessionProtection.create(base=tmp_path / "state")
    body = _body(vector)
    transport = Transport("http://inert.invalid", session_protection=family)
    transport._client._transport = httpx.MockTransport(
        lambda request: httpx.Response(
            200, content=body, headers={"content-type": "application/json"}
        )
    )
    try:
        if vector["expect"] == "refused":
            with pytest.raises(SessionProtectionUnavailable):
                await transport.post("/v1/knowledge.get", {})
            assert family.protected
            return
        assert isinstance(await transport.post("/v1/knowledge.get", {}), dict)
        assert family.protected is (vector["expect"] == "mirrored")
    finally:
        await transport.close()


def test_the_rows_of_an_escape_and_of_nested_objects_hold_the_bytes_they_name() -> None:
    """Fails when one of these rows is absent or joins into other bytes: an escape the
    file's own parser reads sends a client the plain name, a count off by one sends
    another depth, and the row then pins nothing."""
    bodies = {vector["name"]: _body(vector) for vector in _BODIES}
    assert bodies["body-escaped-mark-key"] == b'{"\\u006dirrored":true}'
    assert bodies["body-text-escaped-block-type-marked"] == (
        b'{"content":[{"type":"\\u0074ext","text":"{\\"mirrored\\":true}"}]}'
    )
    for levels in (512, 513):
        nested = b'{"a":' * (levels - 1) + b"{}" + b"}" * (levels - 1)
        assert bodies[f"body-objects-nested-{levels}"] == nested


def test_every_vector_is_well_formed() -> None:
    """Fails on a key a reader does not know, a repeated name, an outcome outside the
    three, a vector that holds both an envelope and a body or neither, a fill beside a
    body, a part of a body that is none of the three kinds, or a fill of a key its
    envelope lacks: each client's reader refuses those."""
    assert set(_DOCUMENT) == {"description", "vectors"}
    assert isinstance(_DOCUMENT["description"], str) and _DOCUMENT["description"]
    names = [vector["name"] for vector in _VECTORS]
    assert len(names) == len(set(names)) and names
    assert _FILE.read_text().isascii()
    for vector in _VECTORS:
        name = vector["name"]
        assert set(vector) <= {"name", "envelope", "body", "expect", "fill"}, name
        assert {"name", "expect"} <= set(vector), name
        assert ("envelope" in vector) != ("body" in vector), name
        assert vector["expect"] in _OUTCOMES, name
        if "body" in vector:
            assert "fill" not in vector, name
            assert isinstance(vector["body"], list) and vector["body"], name
            for part in vector["body"]:
                if isinstance(part, dict):
                    assert set(part) == {"unit", "count"}, name
                    assert isinstance(part["unit"], str) and part["unit"], name
                    assert type(part["count"]) is int and part["count"] > 0, name
                elif type(part) is int:
                    assert 0 <= part <= 255, name
                else:
                    assert isinstance(part, str), name
            continue
        assert isinstance(vector["envelope"], dict), name
        for fill in vector.get("fill", []):
            assert set(fill) <= {"key", "count", "value", "text_repeat"}, name
            assert {"key", "count", "value"} <= set(fill), name
            assert fill["key"] in vector["envelope"], name
            assert type(fill["count"]) is int and fill["count"] > 0, name
            assert isinstance(fill["value"], dict), name
            if "text_repeat" in fill:
                assert set(fill["text_repeat"]) == {"unit", "count"}, name
                assert isinstance(fill["text_repeat"]["unit"], str), name
                assert type(fill["text_repeat"]["count"]) is int, name
