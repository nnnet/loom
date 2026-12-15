"""Canonical SHA-256 helpers for memory value hashes.

- `sha256_value`: the hash of a Python value.
- `sha256_value_json`: the hash of an already-serialized JSON string.
- `StringRuns`: `sha256_value` of runs of one list of strings, for the refusal check.
- `served_content_sha256`: the hash memory.get serves for a decoded value, which every
  read, write precondition and citation compares.

They agree byte-for-byte: `if_match_sha256` and `content_sha256` are compared on the
wire, and the canonical form (`sort_keys=True`, compact separators) lives here so no
caller can drift.

The text forms those hashes and comparisons read live here too: `canonical_document_text`
for documents and chunks, `query_text` and `valid_unicode` for a query, which the
knowledge-gap grouping and the term leg read alike, `as_valid_unicode` for text a
store or a printed line must be able to encode, and `index_email` for the address the
router's email-to-org index keys.
"""

from __future__ import annotations

import hashlib
import json
import unicodedata
from collections.abc import Iterator, Mapping
from typing import Any


def sha256_text(text: str) -> str:
    """Hex SHA-256 of `text` as UTF-8."""
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


def sha256_value(value: Any) -> str:
    """Hash of `json.dumps(value, sort_keys=True, compact)`."""
    return hashlib.sha256(
        json.dumps(value, sort_keys=True, separators=(",", ":")).encode("utf-8"),
    ).hexdigest()


class StringRuns:
    """`sha256_value(strings[start : start + units])` for runs of one list of strings, cut
    from a single encoding of the list (`sha256_value`'s compact form), so a run costs one
    hash call rather than a serialization of its strings."""

    def __init__(self, strings: list[str]) -> None:
        encoded = [json.dumps(s).encode("utf-8") for s in strings]
        self._joined = b",".join(encoded)
        self._starts = [0]
        for e in encoded:
            self._starts.append(self._starts[-1] + len(e) + 1)
        self.size = len(strings)

    def digest(self, start: int, units: int) -> str:
        run = self._joined[self._starts[start] : self._starts[start + units] - 1]
        return hashlib.sha256(b"[" + run + b"]").hexdigest()


def sha256_value_json(value_json: str) -> str:
    """Hash of an already-serialized JSON string.

    Re-parses + re-serializes with sort_keys so a row written without
    sort_keys still produces the same hash as the client-side computation.
    Falls back to hashing the raw bytes when the string isn't valid JSON
    (shouldn't happen in practice; defensive).
    """
    try:
        return sha256_value(json.loads(value_json))
    except json.JSONDecodeError:
        return hashlib.sha256(value_json.encode("utf-8")).hexdigest()


def served_content_sha256(value: Any) -> str:
    """The content hash memory.get serves for a decoded value: '' for none."""
    return "" if value is None else sha256_value_json(json.dumps(value, default=str))


def served_row_value(row: Mapping[str, Any]) -> Any:
    """The value the row serves, as `SERVED_VALUE` of `memory.store.sql` reads it, never a
    display excerpt or stored hash. `value` is the stored text or the served projection. A
    row built for a new value, whose column is its text, reads as the value sent."""
    encoded = row.get("value_json") or "{}"
    text = row.get("value")
    if isinstance(encoded, dict):
        try:
            encoded = json.dumps(encoded)
        except RecursionError:
            # A decoded column nested deeper than the encoder writes: served as the text.
            return text or None
    # The native JSON column holds objects, while strings and other scalar values live
    # in the text column.
    column = len(str(encoded)) > 2
    raw = str(encoded) if column else text
    if not raw:
        return None
    try:
        value = json.loads(raw)
    except (json.JSONDecodeError, ValueError, TypeError, RecursionError):
        return raw  # no JSON, or nested deeper than the parser reads: served as the text
    if column and isinstance(text, str) and text != raw:
        try:
            return _spell_as_written(value, text, raw)
        except RecursionError:
            # The column nests to the depth the parser reads, and its second parse runs
            # a call further down: served as the text, as one nested deeper is.
            return raw
    return value


def _spell_as_written(value: Any, text: str, encoded: str) -> Any:
    """`value`, a row's JSON column `encoded` parsed, with each string in the spelling it
    has at the same path of `text`, the text stored beside the column. The column of a row
    stored with ClickHouse's date inference on renders a string that reads as a date in
    another spelling, and `SERVED_VALUE` serves the string as the text holds it. A text
    the JSON type does not parse to an object (a string, unparsed text, a repeated key or
    path) leaves the column as it is, which is what `SERVED_VALUE` serves for it. A column
    that is not the object of the text, as a restore can store one, gives the text as
    `json.loads` reads it: the object `SERVED_VALUE` casts, with the null members, empty
    objects, whole floats and dotted keys the cast drops, renders as integers or nests."""
    try:
        written = json.loads(text, object_pairs_hook=_no_repeated_key)
    except (ValueError, RecursionError):
        return value
    if not isinstance(written, dict):
        return value
    named = [(path, part) for path, _, _, part in _leaves(written)]
    theirs = dict(named)
    if len(theirs) != len(named):
        return value
    ours = list(_leaves(value))
    # The column renders as a string what no number type of it holds, so a string is
    # compared by its path alone.
    same = len(ours) == len(theirs) and all(
        path in theirs and (isinstance(part, str) or _same_number(part, theirs[path]))
        for path, _, _, part in ours
    )
    if not same and not _repeats_a_key(encoded):
        return written
    for path, holder, place, part in ours:
        spelled = theirs.get(path)
        if isinstance(part, str) and isinstance(spelled, str):
            holder[place] = spelled
    return value


def _same_number(ours: Any, theirs: Any) -> bool:
    """Whether `ours`, a number or boolean of the column, is `theirs`, the leaf of the text
    at its path. The column holds a float, and an integer beside a float in an array, as
    a double, and renders a whole one from 2**53 up as an integer of its shortest digits,
    so two numbers that differ are compared as doubles."""
    if ours == theirs:
        return True
    try:
        return isinstance(theirs, (int, float)) and float(ours) == float(theirs)
    except OverflowError:
        # An integer no double holds, which only a column not parsed from the text has.
        return False


def _no_repeated_key(members: list[tuple[str, Any]]) -> dict[str, Any]:
    parsed = dict(members)
    if len(parsed) != len(members):
        raise ValueError("a repeated key")
    return parsed


def _repeats_a_key(encoded: str) -> bool:
    """Whether the column's rendering names a key twice: the JSON type renders a key that
    is also the start of a dotted key once for each, and a parse keeps the last, so the
    leaves of such a column are not those of its text."""
    try:
        json.loads(encoded, object_pairs_hook=_no_repeated_key)
    except ValueError:
        return True
    return False


def _leaves(value: Any) -> Iterator[tuple[tuple[Any, ...], Any, Any, Any]]:
    """Each leaf of a parsed JSON value: its path, the object or array that holds it, its
    place there, and the leaf. A key is split at its dots, as the JSON type names a path,
    so `{"a.b": "x"}` and the `{"a":{"b":"x"}}` the column renders name one path. A null
    is no leaf: the JSON type keeps no null member. An empty object or array holds no
    leaf, so two values that differ only by one have the same leaves."""
    pending: list[tuple[tuple[Any, ...], Any, Any, Any]] = [((), None, None, value)]
    while pending:
        path, holder, place, part = pending.pop()
        if isinstance(part, dict):
            pending.extend((path + tuple(k.split(".")), part, k, v) for k, v in part.items())
        elif isinstance(part, list):
            pending.extend(((*path, at), part, at, v) for at, v in enumerate(part))
        elif part is not None and holder is not None:
            yield path, holder, place, part


def canonical_document_text(text: str) -> str:
    """Canonicalize a document for hash dedup: NFKC, strip, collapse whitespace.

    Callers pass `f"{title}\n{content}"` for a document and the bare text for
    a chunk."""
    norm = unicodedata.normalize("NFKC", text.strip())
    return " ".join(norm.split())


def index_email(email: str) -> str:
    """An email as the router's email-to-org index keys it (NFKC, trimmed, lowercased), and
    as a cell compares addresses for it, so the two never disagree."""
    return unicodedata.normalize("NFKC", email).strip().lower()


def query_text(text: str) -> str:
    """The form a query and a name are compared in: format characters (Unicode category
    Cf) dropped, then `canonical_document_text`."""
    return canonical_document_text("".join(c for c in text if unicodedata.category(c) != "Cf"))


def valid_unicode(text: str) -> bool:
    """Whether `text` encodes as UTF-8 (holds no lone surrogate)."""
    try:
        text.encode("utf-8")
    except UnicodeEncodeError:
        return False
    return True


def as_valid_unicode(text: str) -> str:
    """`text` with each lone surrogate (JSON can hold one; UTF-8 cannot) as `?`, so
    `valid_unicode` holds of it."""
    return text.encode("utf-8", "replace").decode("utf-8")


def sha256_document_text(text: str) -> str:
    """The `content_sha256` of a loom.documents / loom.chunks row: hex SHA-256
    of the canonicalized text. Empty in → empty out (callers short-circuit
    dedup queries on content-less rows)."""
    if not text:
        return ""
    return sha256_text(canonical_document_text(text))


def hash_text(value: object) -> str:
    """A content hash as read back from ClickHouse, as text.

    `content_sha256` columns are FixedString(64); the native client returns
    them as `bytes`, and `str(b"…")` is the repr `"b'…'"`, which never equals
    the hex the write path computed. Every read that compares a stored hash
    goes through here."""
    if value is None:
        return ""
    if isinstance(value, (bytes, bytearray)):
        return bytes(value).decode("utf-8", "replace").rstrip("\x00")
    return str(value)
