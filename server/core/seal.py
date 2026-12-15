"""Content sealed under a content key: AES-256-GCM over its compressed JSON
(storage-authority.md, "Content keys").

A sealed row keeps its metadata plain and holds the fields it seals as one ciphertext in
`enc`. Every row a writer stores is sealed, and the boot seals the rows an earlier build or
the authority copy stored plain (`server/core/content_keys.py`), so a reader opens one
form. The key is a row of `loom.content_keys`. Pure: no I/O.
"""

from __future__ import annotations

import base64
import hashlib
import json
import os
import zlib
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from typing import Any
from uuid import UUID

from cryptography.hazmat.primitives.ciphers.aead import AESGCM

# A sealed row's ciphertext.
SEALED = "enc"
_NONCE_BYTES = 12
# A content id's key, a row of `loom.content_keys`: its (org, namespace, key_id).
KeyRef = tuple[str, str, UUID]


def seal(content: Any, key: bytes) -> str:
    """`content`'s JSON, compressed, sealed under `key` with a fresh nonce, in base64.
    Compressed first: Postgres compresses a large plain value, but not ciphertext."""
    nonce = os.urandom(_NONCE_BYTES)
    # Level 1: a document's text can be megabytes, compressed on the event loop.
    plain = zlib.compress(json.dumps(content).encode(), 1)
    return base64.b64encode(nonce + AESGCM(key).encrypt(nonce, plain, None)).decode()


def unseal(sealed: str, key: bytes) -> Any:
    """`seal`'s content back."""
    blob = base64.b64decode(sealed)
    plain = AESGCM(key).decrypt(blob[:_NONCE_BYTES], blob[_NONCE_BYTES:], None)
    return json.loads(zlib.decompress(plain))


def seal_fields(row: Mapping[str, Any], fields: tuple[str, ...], key: bytes) -> dict[str, Any]:
    """`row` with the `fields` it holds sealed under `key` into `enc`, the rest plain."""
    out = {c: v for c, v in row.items() if c not in fields}
    out[SEALED] = seal({f: row[f] for f in fields if f in row}, key)
    return out


def ciphertext(stored: Any, field: str = SEALED) -> str:
    """The ciphertext a stored sealed value holds in `field`. A value stored plain fails,
    whatever its JSON type, or a projection of one that selected a missing `field` as null:
    the boot seals every one before anything serves."""
    sealed = stored.get(field) if isinstance(stored, Mapping) else None
    if not isinstance(sealed, str):
        raise RuntimeError("a row stored plain was read; the boot seal did not run")
    return sealed


def open_fields(row: Mapping[str, Any], key: bytes | None) -> dict[str, Any]:
    """`row` with what `seal_fields` sealed back in place. A row stored plain, or read
    without its key, fails."""
    sealed = ciphertext(row)
    if key is None:
        raise RuntimeError("a sealed row was read without its content key")
    out = {c: v for c, v in row.items() if c != SEALED}
    out.update(unseal(sealed, key))
    return out


def name_key_id(name: str) -> UUID:
    """The content key id of the content stored under `name` (a document's source address,
    a replay answer's key): the first 16 bytes of its UTF-8 SHA-256."""
    return UUID(hashlib.sha256(name.encode()).hexdigest()[:32])


def name_key_id_sql(name: str) -> str:
    """`name_key_id` of the SQL text expression `name`, in SQL."""
    return f"substr(encode(sha256(convert_to({name}, 'UTF8')), 'hex'), 1, 32)::uuid"


@dataclass(frozen=True, kw_only=True)
class SealedTable:
    """A table whose writer stores `column` sealed, a JSON object holding `enc`: the boot
    seals the rows it finds stored plain (`content_keys.seal_plain`)."""

    # The table, in schema `loom`.
    table: str
    # Its primary key's columns, each with its Postgres type.
    key: tuple[tuple[str, str], ...]
    # The column a writer seals.
    column: str
    # A row's content key, from its key and `extra` columns.
    key_ref: Callable[[Any], KeyRef]
    # A value stored plain, sealed under its key.
    seal: Callable[[Any, bytes], Any]
    # The columns `key_ref` reads beside the key.
    extra: tuple[str, ...] = ()
