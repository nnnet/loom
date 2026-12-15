"""An op's body from the field tokens of a command line.

`loom call <op> name=text name:=json` and every command that takes the same tokens build
the body here. A token is typed from the op table of the installed SDK (`loom.ops`):
`name=text` is sent as the type the op's body declares for `name`, a list field takes one
token per element, `a.b=text` sets a key inside an object and `name=@file` reads the text
from a file. `with_flags` joins the fields a command's flags set with its tokens, and
`forms` names each field of an op with how to write it.

The name and type checks are the client's convenience. `--data` and a `/path` target pass
anything through, and the server validates every call itself.
"""

from __future__ import annotations

import copy
import difflib
import json
import math
import sys
import types
import typing
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from typing import Any, Literal, NamedTuple, Union

from loom import ops

# The keys any op's body may carry: the SDK stamps the first six on every call, and the
# server's transports read the last two off the raw body and never report them as ignored.
ANY_OP_KEYS = (
    "org",
    "namespace",
    "agent",
    "user_id",
    "session_id",
    "run_id",
    "consumer",
    "traffic_class",
)


class FieldError(Exception):
    """A usage error in a field token. Its text quotes only what the person typed."""


class UnknownField(FieldError):
    """A token names no field of `op`'s body. Its text ends where the route's command
    follows, which the caller that holds the run's options prints."""

    def __init__(self, text: str, op: str) -> None:
        super().__init__(text)
        self.op = op


@dataclass(frozen=True)
class FieldForm:
    """How one field of an op's body is written as a token."""

    field: str
    # "text", "int", "float" or "bool": `name=text` is sent as that type. "json": the field
    # is written `name:=json`.
    form: str
    # A list field that takes one `name=text` token per element, each typed as `form`.
    repeat: bool
    # The hint in words: `str`, `list[int]`, `object`, `str | int`.
    type: str
    required: bool
    # The values a text field takes (a list field: each element), when the op names them.
    choices: tuple[str, ...]


class _Shape(NamedTuple):
    """What a hint alone says of a `FieldForm`."""

    form: str
    repeat: bool
    type: str
    choices: tuple[str, ...]


class _AnyKey(NamedTuple):
    """An object that takes any key, each typed as `value`."""

    value: Any


_SCALARS: dict[Any, _Shape] = {
    bool: _Shape("bool", False, "bool", ()),
    int: _Shape("int", False, "int", ()),
    float: _Shape("float", False, "float", ()),
    str: _Shape("text", False, "str", ()),
    Any: _Shape("text", False, "any", ()),
}


def _members(hint: Any) -> tuple[Any, ...]:
    """The members of a union without `None`, so `Optional[X]` reads as `X`; any other
    hint is its own one member."""
    if typing.get_origin(hint) in (Union, types.UnionType):
        return tuple(m for m in typing.get_args(hint) if m is not type(None))
    return (hint,)


def _shape(hint: Any) -> _Shape:
    """How a field of this hint is written: the one rule `build_body` and `forms` share."""
    members = _members(hint)
    if len(members) != 1:
        # A union that admits text keeps the text as typed: `memory_key=2024` is no number.
        shapes = [_shape(m) for m in members]
        text = any(s.form == "text" and not s.repeat for s in shapes)
        return _Shape("text" if text else "json", False, " | ".join(s.type for s in shapes), ())
    (one,) = members
    origin = typing.get_origin(one)
    if one in _SCALARS:
        return _SCALARS[one]
    if origin is Literal:
        values = typing.get_args(one)
        if all(isinstance(v, str) for v in values):
            return _Shape("text", False, "str", values)
        return _Shape(
            "json", False, " | ".join(dict.fromkeys(type(v).__name__ for v in values)), ()
        )
    if origin is list:
        element = _shape(typing.get_args(one)[0])
        words = f"list[{element.type}]"
        if element.form == "json" or element.repeat:
            return _Shape("json", False, words, ())
        return _Shape(element.form, True, words, element.choices)
    if origin is tuple:
        inside = ", ".join(_shape(m).type for m in typing.get_args(one) if m is not ...)
        return _Shape("json", False, f"list[{inside}]", ())
    if origin is dict or typing.is_typeddict(one):
        return _Shape("json", False, "object", ())
    return _Shape("json", False, getattr(one, "__name__", "any"), ())


def _object(hint: Any) -> Mapping[str, Any] | _AnyKey | None:
    """What may stand under a field of this hint: a TypedDict's own keys with their hints;
    any key, typed as `V` under `dict[str, V]` and as text under `Any` or a union with an
    object member; None when the hint is not an object."""
    members = _members(hint)
    if len(members) != 1:
        return _AnyKey(Any) if any(_object(m) is not None for m in members) else None
    (one,) = members
    if typing.is_typeddict(one):
        return typing.get_type_hints(one)
    if typing.get_origin(one) is dict:
        return _AnyKey(typing.get_args(one)[1])
    return _AnyKey(Any) if one is Any else None


def _is_list(hint: Any) -> bool:
    members = _members(hint)
    return len(members) == 1 and typing.get_origin(members[0]) is list


def _unknown(op: str, path: Sequence[str], depth: int, keys: Sequence[str]) -> UnknownField:
    """The refusal of `path`, whose segment at `depth` is none of `keys`."""
    near = difflib.get_close_matches(path[depth], keys, n=1)
    guess = f"; did you mean {'.'.join([*path[:depth], *near])!r}?" if near else "."
    return UnknownField(
        f"{op} has no field {'.'.join(path[: depth + 1])!r}{guess} A field this SDK does "
        "not know goes in --data, or call the route, which fills in and types nothing",
        op,
    )


def _hint_at(op: str, path: Sequence[str]) -> Any:
    """The hint of the field at `path`, each segment checked against the object above it.
    A body that declares no field takes any first segment."""
    hint = getattr(ops, ops.OPS[op].body)
    for depth, segment in enumerate(path):
        inside = _object(hint)
        if inside is None:
            if depth:
                raise FieldError(f"{'.'.join(path)}: {'.'.join(path[:depth])} is not an object")
            inside = _AnyKey(Any)
        if isinstance(inside, _AnyKey):
            hint = inside.value
        elif segment in inside:
            hint = inside[segment]
        elif not depth and segment in ANY_OP_KEYS:
            hint = str
        else:
            raise _unknown(op, path, depth, [*inside, *(() if depth else ANY_OP_KEYS)])
    return hint


def _holder(body: dict[str, Any], path: Sequence[str]) -> dict[str, Any]:
    """The object of `body` that holds the last segment of `path`, made where the body has
    none."""
    at = body
    for depth, segment in enumerate(path[:-1], 1):
        held = at.get(segment)
        if held is None:
            held = at[segment] = {}
        elif not isinstance(held, dict):
            raise FieldError(f"{'.'.join(path)}: {'.'.join(path[:depth])} is not an object")
        at = held
    return at


def _read(name: str, path: str) -> tuple[str, str]:
    """The text a value written `@path` names, and what a refusal calls where it came
    from. `@-` is standard input."""
    source = "standard input" if path == "-" else path
    try:
        if path == "-":
            return sys.stdin.read(), source
        with open(path, encoding="utf-8") as f:
            return f.read(), source
    except UnicodeDecodeError:
        raise FieldError(f"{name}: {source} is not UTF-8 text") from None
    except OSError as e:
        raise FieldError(
            f"{name}: cannot read {source}: {e.strerror or 'not readable'}; a text that "
            f"starts with @ is written {name}:='\"@...\"'"
        ) from None


def _typed(name: str, form: str, text: str, source: str) -> Any:
    """`text` as the type `form` names. A refusal quotes the text the person typed and
    never what a file or standard input (`source`) held."""
    got = f" in {source}" if source else f", got {text!r}"
    if form == "bool":
        if text not in ("true", "false"):
            raise FieldError(f"{name}: expected true or false{got}")
        return text == "true"
    if form == "int":
        try:
            return int(text)
        except ValueError:
            raise FieldError(f"{name}: expected a whole number{got}") from None
    if form == "float":
        try:
            number = float(text)
        except ValueError:
            number = math.nan
        if not math.isfinite(number):
            raise FieldError(f"{name}: expected a number{got}")
        return number
    return text


def _apply(op: str, body: dict[str, Any], token: str, given: set[str], stdin_taken: bool) -> bool:
    """Apply one token to `body`; whether standard input is taken after it. Every check
    that needs no value runs before a file or standard input is read."""
    name, equals, raw = token.partition("=")
    as_json = name.endswith(":")
    name = name[:-1] if as_json else name
    path = name.split(".")
    if not equals or not all(path):
        raise FieldError(f"expected name=text or name:=json, got {token!r}")
    hint = _hint_at(op, path)
    shape = _shape(hint)
    if shape.form == "json" and not as_json:
        raise FieldError(f"{name} takes JSON, not text: write {name}:=<json>")
    if name in given and not _is_list(hint):
        raise FieldError(f"{name} was given twice and is not a list")
    given.add(name)
    holder = _holder(body, path)
    source = ""
    if raw.startswith("@"):
        if raw == "@-":
            if stdin_taken:
                raise FieldError("standard input can be read once: by --data - or by one field")
            stdin_taken = True
        raw, source = _read(name, raw[1:])
    if as_json:
        try:
            holder[path[-1]] = json.loads(raw)
        except ValueError:
            why = f"{source} does not hold JSON" if source else f"not JSON: {raw!r}"
            raise FieldError(f"{name}: {why}") from None
        return stdin_taken
    value = _typed(name, shape.form, raw.removesuffix("\n") if source else raw, source)
    if shape.repeat:
        held = holder.get(path[-1])
        if not isinstance(held, list):
            held = holder[path[-1]] = []
        held.append(value)
    else:
        holder[path[-1]] = value
    return stdin_taken


def build_body(
    op: str,
    tokens: Sequence[str],
    data: Mapping[str, Any] | None = None,
    *,
    stdin_taken: bool = False,
) -> dict[str, Any]:
    """The body of a call of `op`: a deep copy of `data` with each token applied in order,
    so a token wins over `data` and a list token appends to the list `data` holds. The
    keys of `data` are not checked. `stdin_taken` says the caller read standard input
    already. Raises `FieldError` for a token that cannot be applied, and `KeyError` for an
    op the installed table lacks."""
    if op not in ops.OPS:
        raise KeyError(op)
    body: dict[str, Any] = copy.deepcopy(dict(data)) if data else {}
    given: set[str] = set()
    for token in tokens:
        stdin_taken = _apply(op, body, token, given, stdin_taken)
    return body


def with_flags(flags: Mapping[str, Any], token_fields: Mapping[str, Any]) -> dict[str, Any]:
    """The body of a command that sets some fields from flags and takes the rest as
    tokens: a new dict of both. Raises `FieldError` for the first name of `flags` that
    `token_fields` also holds, a list field included: a token never replaces or adds to
    what a flag set."""
    for name in flags:
        if name in token_fields:
            raise FieldError(f"{name} is set by a flag and by a field; give it once")
    return {**flags, **token_fields}


def forms(op: str) -> list[FieldForm]:
    """One `FieldForm` per field of `op`'s body, in the body's order; none for a body that
    declares no field."""
    body = getattr(ops, ops.OPS[op].body)
    if not typing.is_typeddict(body):
        return []
    listed = []
    for field, hint in typing.get_type_hints(body).items():
        form, repeat, words, choices = _shape(hint)
        required = field in body.__required_keys__
        listed.append(FieldForm(field, form, repeat, words, required, choices))
    return listed
