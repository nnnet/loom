"""An argument the op does not know is named, never dropped.

Every op's input model ignores keys it has no field for, over HTTP and over
MCP alike, so a misnamed argument would vanish with a 200: `task.complete`
with ``result: {...}`` (the field is ``outcome``) would answer ``done`` and
store an empty outcome. This module names such keys so the transports can say so:

- ``ignored_args``: the top-level keys the op's model has no field (or alias)
  for, minus the keys the transport itself reads (consumer, traffic class,
  explain, the idempotency key), plus the fields the op itself reports it did
  not apply (its result's ``ignored_args``), listed first;
- ``did_you_mean``: for each, the closest field name when one is close.

An op that changes state (any op that is not ``Operation.read_only``: WRITER
or above, audited, or marked ``writes``) refuses a key that is a close match
for one of its fields (`refusal`): the caller meant that field, and the write
it would have made is not the one it asked for. Every other unknown key is
served and reported — a client a release behind the server keeps working.

The names a call may carry (`known_fields`, `TRANSPORT_KEYS`, `IDENTITY_KEYS`) are
defined in `server.operations.arguments`, which `skill.check` reads too.

MCP's `loom_search` answer names one more: the `namespace` the screen dropped from the
call (`search_ignored_block`).

An identity field UTF-8 cannot encode is refused by name (`unencodable_identity`).

An argument nested deeper than `MAX_NESTING` is refused by name (`nesting_refusal`), and
an answer nested deeper than the encoder writes is served cut and noted (`served`).
"""

from __future__ import annotations

import difflib
import json
from contextvars import ContextVar
from typing import Any
from urllib.parse import quote

from pydantic import BaseModel, TypeAdapter

from server.core.errors import ValidationError
from server.core.hashing import valid_unicode
from server.core.nesting import ANSWER_CUT, ANSWER_WRAP, MAX_NESTING, cut_copy, nests_past
from server.operations.arguments import IDENTITY_KEYS, TRANSPORT_KEYS, known_fields


def asks_namespace(op_name: str) -> bool:
    """Whether MCP asks a call of `op_name` for its `namespace` instead of filling it: a
    tracker op's names a tracker index, which no default fills (a code op's comes from the
    connection's code scope or the code plane). The listed schema, `loom_op` help, the
    validation feedback and the defaults fill read it."""
    return op_name.startswith("tracker.")


def unencodable_identity(args: Any) -> ValidationError | None:
    """The 422 for a call whose identity field holds a lone surrogate (half of a UTF-16
    pair, which JSON can carry and UTF-8 cannot encode), else None. It names the first
    such field in alphabetical order and never the value: no stored row holds such a
    name, and no ledger row can carry it. A value that is not a string is the model's to
    refuse."""
    if not isinstance(args, dict):
        return None
    for name in sorted(IDENTITY_KEYS):
        value = args.get(name)
        if isinstance(value, str) and not valid_unicode(value):
            return ValidationError(
                f"`{name}` holds a lone surrogate (half of a UTF-16 pair), which UTF-8 "
                "cannot encode",
                field=name,
            )
    return None


# difflib ratio at or above which an unknown key is read as a misspelling of
# a field ("namepsace" → "namespace", "tag" → "tags", "memory_keys" →
# "memory_key"). Below it the key is reported without a suggestion.
CLOSE_MATCH_CUTOFF = 0.8


def unknown_args(model: type[BaseModel], args: Any) -> list[str]:
    """The top-level keys of `args` that `model` would silently drop."""
    if not isinstance(args, dict) or not args:
        return []
    known = known_fields(model)
    if known is None:
        return []
    skip = TRANSPORT_KEYS | IDENTITY_KEYS
    return sorted(k for k in args if isinstance(k, str) and k not in known and k not in skip)


# Reserve a fixed share of a private op's response for argument names.
_PRIVATE_IGNORED_ARGUMENT_BYTES = 1024
PRIVATE_ARGUMENT_NAME_ERROR = "Ignored argument names are invalid or too large"


def bounded_json_string_size(value: str, budget: int) -> int | None:
    """The value's escaped JSON size, or None if it cannot be echoed."""
    if len(value) > budget:
        return None
    try:
        value.encode("utf-8")
    except UnicodeEncodeError:
        return None
    size = len(json.dumps(value, ensure_ascii=True))
    return size if size <= budget else None


# The ", " between echoed names, counted for each name.
_NAME_SEPARATOR_BYTES = 2


def private_argument_names_fit(model: type[BaseModel], args: dict[str, Any]) -> bool:
    """Bound the unknown names echoed in a private op's response by their escaped JSON
    size. A name's `did_you_mean` copy and its percent-encoded header form can each add
    about as much again, so the budget limits the echo's order of size, not its exact
    bytes."""
    return names_fit(unknown_args(model, args))


def names_fit(names: list[str]) -> bool:
    """Whether `names` can be echoed: each encodes as UTF-8, and together they stay within
    `_PRIVATE_IGNORED_ARGUMENT_BYTES` of escaped JSON."""
    budget = _PRIVATE_IGNORED_ARGUMENT_BYTES
    for name in names:
        size = bounded_json_string_size(name, budget - _NAME_SEPARATOR_BYTES)
        if size is None:
            return False
        budget -= size + _NAME_SEPARATOR_BYTES
    return True


# Synonyms models send for a field the op has (seen in session transcripts
# and the `ignored_args` log). A synonym only counts where the op has the
# target field.
SYNONYMS: dict[str, tuple[str, ...]] = {
    "query": ("text",),  # tracker.similar
    "text": ("addition",),  # working_memory.append
    "limit": ("top_k",),  # tracker.similar
    "key_prefix": ("prefix",),  # memory.list
}
# Prefixes a model adds to a field's name that the field itself leaves off
# ("memory_keys" for ApplyTarget.keys, "key_prefix" for prefix).
_STEM_PREFIXES: tuple[str, ...] = ("memory_", "block_", "key_")


def _stem(name: str) -> str:
    for p in _STEM_PREFIXES:
        if name.startswith(p) and len(name) > len(p):
            name = name[len(p) :]
            break
    return name[:-1] if name.endswith("s") and len(name) > 3 else name


def _tokens(name: str) -> frozenset[str]:
    return frozenset(t for t in name.split("_") if t)


def _unique(cands: list[str]) -> str | None:
    return cands[0] if len(cands) == 1 else None


def closest_field(key: str, fields: list[str]) -> str | None:
    """The field `key` most likely meant, or None. In order: a close spelling
    (difflib), a known synonym, the same stem once a model prefix
    and a plural are dropped (memory_keys → keys), and one field whose name
    words contain the key's or are contained in them (block → block_key,
    key_prefix → prefix). The last two count only when one field matches."""
    match = difflib.get_close_matches(key, fields, n=1, cutoff=CLOSE_MATCH_CUTOFF)
    if match:
        return match[0]
    for target in SYNONYMS.get(key, ()):
        if target in fields:
            return target
    stem = _stem(key)
    hit = _unique([f for f in fields if _stem(f) == stem])
    if hit:
        return hit
    kt = _tokens(key)
    return _unique([f for f in fields if (kt < _tokens(f) or _tokens(f) < kt)])


def did_you_mean(model: type[BaseModel], keys: list[str]) -> dict[str, str]:
    """Closest field name for each key that has one (`closest_field`)."""
    fields = sorted(model.model_fields)
    out: dict[str, str] = {}
    for k in keys:
        match = closest_field(k, fields)
        if match:
            out[k] = match
    return out


def ignored_block(op: Any, args: Any) -> dict[str, Any]:
    """``{ignored_args, did_you_mean?}`` for a response, or ``{}``."""
    keys = unknown_args(op.input_model, args)
    if not keys:
        return {}
    block: dict[str, Any] = {"ignored_args": keys}
    guesses = did_you_mean(op.input_model, keys)
    if guesses:
        block["did_you_mean"] = guesses
    return block


# Whether the MCP screen dropped this call's `namespace`: `loom_search` reads the
# caller's home and own memory namespaces, never one it names
# (`server.transport.mcp_auth._screen_tool_call`, which sets it for every call).
SEARCH_NAMESPACE_DROPPED: ContextVar[bool] = ContextVar(
    "loom_search_namespace_dropped", default=False
)


def search_ignored_block(op: Any, args: Any) -> dict[str, Any]:
    """`ignored_block` for a `loom_search` call over MCP, with the `namespace` the screen
    dropped named first. `namespace` is an identity key, which `unknown_args` never names,
    so it cannot be there twice."""
    block = ignored_block(op, args)
    if not SEARCH_NAMESPACE_DROPPED.get():
        return block
    return {**block, "ignored_args": ["namespace", *block.get("ignored_args", [])]}


def refusal(op: Any, block: dict[str, Any]) -> dict[str, Any] | None:
    """The 422 detail for a write whose unknown key is a close match for a
    field it has, else None (the call is served and the block reported)."""
    guesses = block.get("did_you_mean") or {}
    if not guesses or op.read_only:
        return None
    pairs = ", ".join(f"{k!r} → {v!r}" for k, v in sorted(guesses.items()))
    return {
        "code": "UNKNOWN_ARGUMENT",
        "message": (
            f"{op.name} has no argument {', '.join(repr(k) for k in sorted(guesses))}; "
            f"did you mean {pairs}? Nothing was written."
        ),
        "ignored_args": block["ignored_args"],
        "did_you_mean": guesses,
    }


def attach(result: Any, block: dict[str, Any]) -> Any:
    """`result` (a dumped dict) with the block merged in; a non-dict result
    is returned as is."""
    if not block or not isinstance(result, dict):
        return result
    merged = _merged(result.get("ignored_args") or [], block["ignored_args"])
    return {**result, **block, "ignored_args": merged}


def _merged(own: list[Any], unknown: list[str]) -> list[str]:
    """The fields an op did not apply itself, then the unknown keys it has no field
    for, each named once."""
    names = [str(k) for k in own]
    return [*names, *(k for k in unknown if k not in names)]


class ArgumentRefused:
    """A refusal made before validation (an argument nested too deep, a time field the op
    cannot honour, a write's close-match unknown key), raised by the transports as a 422."""

    def __init__(self, detail: dict[str, Any]) -> None:
        self._detail = detail

    def error_detail(self) -> dict[str, Any]:
        return dict(self._detail)


# The fields that ask for an answer at another time. An op without one of them would
# serve today's state and only name the field in `ignored_args`.
PAST_TIME_FIELDS: tuple[str, ...] = ("known_as_of", "as_of", "as_of_basis")


def past_time_refusal(op: Any, args: Any) -> dict[str, Any] | None:
    """The 422 detail for a call that carries a non-null time field the op's input has no
    field for, else None. Read and write ops alike: a time the op cannot honour is
    refused, never dropped."""
    if not isinstance(args, dict):
        return None
    known = known_fields(op.input_model, include_forbidden=True)
    if known is None:
        return None
    named = [k for k in PAST_TIME_FIELDS if args.get(k) is not None and k not in known]
    if not named:
        return None
    return {
        "code": "PAST_TIME_UNSUPPORTED",
        "message": (
            f"{op.name} cannot answer for another time: it has no argument "
            f"{', '.join(repr(k) for k in named)}. Send the call without "
            f"{'it' if len(named) == 1 else 'them'} to read today's state."
        ),
        "unsupported_args": named,
    }


def nesting_refusal(op: Any, args: Any) -> dict[str, Any] | None:
    """The 422 detail for a call with an argument that nests arrays and objects more than
    `MAX_NESTING` deep, each dot in an object's key counted as a level (`nests_past`),
    else None. Every op, read or write, and an argument the op has no field for alike. It
    names the first such argument in sorted order and never its value. A name that cannot
    be echoed (`names_fit`) is not named."""
    if not isinstance(args, dict):
        return None
    for name in sorted(args):
        if not nests_past(args[name], MAX_NESTING):
            continue
        told = f"nests arrays and objects more than {MAX_NESTING} deep"
        if not names_fit([name]):
            return ValidationError(f"{op.name}: an argument {told}").to_detail()
        return ValidationError(f"{op.name}: argument {name!r} {told}", field=name).to_detail()
    return None


def named_argument_error(op: Any, args: Any) -> Any:
    """The 422 a call must answer before validation, or None: an argument nested too
    deep, a time field the op cannot honour, or a write's misspelled argument."""
    refused = (
        nesting_refusal(op, args)
        or past_time_refusal(op, args)
        or refusal(op, ignored_block(op, args))
    )
    return ArgumentRefused(refused) if refused is not None else None


_NOTED: set[tuple[str, str]] = set()


def _note(op: Any, keys: list[str]) -> None:
    """One INFO line per (op, key) per process: the operator sees which
    clients lose which fields without a line per call."""
    import logging

    if op.retains_no_payload:
        return
    op_name = op.name
    fresh = [k for k in keys if (op_name, k) not in _NOTED]
    if not fresh:
        return
    if len(_NOTED) < 4096:
        _NOTED.update((op_name, k) for k in fresh)
    logging.getLogger("server.transport.arg_check").info(
        "ignored_args %s %s", op_name, ",".join(fresh)
    )


_ANY = TypeAdapter[Any](Any)
# The note of an answer served cut, as `degraded` lists it.
_NESTING_CUT = "answer: nesting_cut"


def _json_dump(result: Any) -> Any:
    """`result` in JSON mode, by the encoder the route itself uses, dumped inside
    `ANSWER_WRAP` arrays: an answer the route's own encode would refuse for its depth
    is refused here."""
    wrapped = result
    for _ in range(ANSWER_WRAP):
        wrapped = [wrapped]
    body = _ANY.dump_python(wrapped, mode="json")
    for _ in range(ANSWER_WRAP):
        body = body[0]
    return body


def served(result: Any) -> tuple[Any, Any]:
    """The result an answer is built from and its JSON-mode dump. An answer nested deeper
    than the encoder writes is served from a copy in which every array and object below
    level `ANSWER_CUT` is null (the answer object is level 1), noted
    `answer: nesting_cut`: an argument nests at most `MAX_NESTING`, so only a value stored
    without that bound is cut, and what is left of it is deeper than a write accepts. The
    handler's result is not changed. Any other encode error is raised as it is. A result
    that is no model is returned as it is."""
    from server.observability import degradations

    if not hasattr(result, "model_dump"):
        return result, result
    try:
        return result, _json_dump(result)
    except ValueError:
        kept, cut = cut_copy(result, ANSWER_CUT)
        if not cut:
            raise
        degradations.partial("answer", "nesting_cut")
        return kept, _json_dump(kept)


def served_cut(body: Any) -> bool:
    """Whether `body` is the dump of an answer `served` cut, by its note: a replay knows
    the answer by its stored body alone."""
    return isinstance(body, dict) and _NESTING_CUT in (body.get("degraded") or ())


def response_body(op: Any, args: Any, result: Any) -> Any:
    """The dumped result a transport returns, with `ignored_args` /
    `did_you_mean` when the call carried keys the op does not read, and `degraded`
    when the request served a fallback or a partial read."""
    from server.core.request_work import flag_response
    from server.observability.degradations import on_response
    from server.transport.epoch_nulls import scrub

    _, body = served(result)
    body = scrub(op.output_model, body)  # a zero date is "never"
    block = ignored_block(op, args)
    if block:
        _note(op, block["ignored_args"])
    body = on_response(attach(body, block))
    return flag_response(body) if isinstance(body, dict) else body


def header_value(op: Any, args: Any, result: Any) -> str:
    """`X-Loom-Ignored-Args` for an HTTP answer ("" when none): the fields the op
    itself did not apply (its result's `ignored_args`), then the unknown keys."""
    own = (
        result.get("ignored_args")
        if isinstance(result, dict)
        else getattr(result, "ignored_args", None)
    )
    return ",".join(
        quote(name, safe="") for name in _merged(own or [], unknown_args(op.input_model, args))
    )
