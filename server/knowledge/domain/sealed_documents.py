"""A stored knowledge document row's text, sealed under its source's content key
(storage-authority.md, "Content keys").

Under the Postgres authority a head's `row` and a delivery's hold the document's text
(`CONTENT_FIELDS`) sealed in `enc`, and every other column plain: the keys, hashes,
spans, permissions and metadata the statements read in SQL, and the text's stored size
(`CONTENT_BYTES`), which the head revision read measures. The list's preview and the
description are sealed again apart (`LISTED`), so a listing reads them without the
whole text. The key is the source's in its namespace: one row of `loom.content_keys`
per source address, which every version of the source is sealed under, so an erasure
that leaves no row of the source deletes it. Pure: no I/O.
"""

from __future__ import annotations

import base64
import json
from collections.abc import Mapping
from typing import Any
from uuid import UUID

from server.core.seal import (
    SealedTable,
    ciphertext,
    name_key_id,
    name_key_id_sql,
    open_fields,
    seal,
    seal_fields,
    unseal,
)

# The document's text and the description its writer gave it. The title, like a memory's
# key, stays plain: listings read it before they admit a caller to the text.
CONTENT_FIELDS = ("content", "description")
# A sealed row's `text_bytes`, plain beside its ciphertext.
CONTENT_BYTES = "content_bytes"
# A sealed row's list fields, sealed apart from its text under the same key: the
# preview (`content_preview`, the first `PREVIEW_BYTES` of the text) and the description.
LISTED = "enc_listed"
# The preview's bytes, as ClickHouse materializes a document's `content_preview`.
PREVIEW_BYTES = 220


def key_ref(org: str, namespace: str, source_uri: str) -> tuple[str, str, UUID]:
    """The key of a source's rows: its org, namespace and the id of its address."""
    return (org, namespace, name_key_id(source_uri))


def key_sql(alias: str) -> str:
    """The content key of the head or delivery aliased `alias`, selected beside its row
    (as `content_key`); NULL when it has none."""
    return (
        f"(SELECT ck.key FROM loom.content_keys ck WHERE ck.org = {alias}.org "
        f"AND ck.namespace = {alias}.namespace "
        f"AND ck.key_id = {name_key_id_sql(f'{alias}.source_uri')})"
    )


def text_bytes(content: Any) -> int:
    """The size of a stored row's `content` as Postgres's `octet_length` gives it: its UTF-8
    bytes, or those of the JSON text of its base64 form."""
    if content is None:
        return 0
    return len((content if isinstance(content, str) else json.dumps(content)).encode())


def preview(content: Any) -> str:
    """The list's preview of a stored row's `content`: its first `PREVIEW_BYTES` UTF-8
    bytes, of text kept in base64 (`pg_documents.keep_text`) too."""
    if isinstance(content, dict):
        text = base64.b64decode(content["$loom_base64"])
    elif isinstance(content, str):
        text = content.encode()
    else:
        text = b""
    return text[:PREVIEW_BYTES].decode("utf-8", "replace")


def seal_document(row: Mapping[str, Any], key: bytes) -> dict[str, Any]:
    """A stored row (`pg_documents.encode_row`'s) with its text sealed under `key`."""
    listed = {"content_preview": preview(row.get("content")), "description": row.get("description")}
    return {
        **seal_fields(row, CONTENT_FIELDS, key),
        CONTENT_BYTES: text_bytes(row.get("content")),
        LISTED: seal(listed, key),
    }


def open_document(row: Mapping[str, Any], key: bytes | None) -> dict[str, Any]:
    """A stored row with its text in place, opened with `key`, its source's content key."""
    out = open_fields(row, key)
    out.pop(CONTENT_BYTES, None)
    out.pop(LISTED, None)
    return out


def open_listed(row: Mapping[str, Any], key: bytes | None) -> dict[str, Any]:
    """A row of list fields with its `LISTED` opened in place with `key`, its source's
    content key, `content_preview` among them. A plain row, or one read without its key,
    fails."""
    listed = ciphertext(row, LISTED)
    if key is None:
        raise RuntimeError("a sealed row was read without its content key")
    out = {c: v for c, v in row.items() if c != LISTED}
    return {**out, **unseal(listed, key)}


# The key `k` of a source `p` (namespace, uri) of org $1 that no head or owed delivery
# holds any more. A settled delivery is never opened without its head, which an owed
# again one is copied from. A user's erasure leaves another user's rows of a source, and
# the key they are sealed under.
_UNHELD = (
    f"k.org = $1 AND k.namespace = p.namespace AND k.key_id = {name_key_id_sql('p.uri')} "
    "AND NOT EXISTS (SELECT 1 FROM loom.knowledge_heads h WHERE h.org = $1 "
    "AND h.namespace = p.namespace AND h.source_uri = p.uri) "
    "AND NOT EXISTS (SELECT 1 FROM loom.knowledge_deliveries d WHERE d.org = $1 "
    "AND d.namespace = p.namespace AND d.source_uri = p.uri AND NOT d.settled)"
)
_SOURCES = "unnest($2::text[], $3::text[]) AS p(namespace, uri)"
# Delete the unheld keys of the sources ($2 namespaces, $3 addresses). Its caller holds
# the namespaces' document lock alone, so no commit is between making a key and
# committing the rows sealed under it.
DROP_KEYS = f"DELETE FROM loom.content_keys k USING {_SOURCES} WHERE {_UNHELD}"
# Which of the sources have an unheld key, read without the lock: the namespaces whose
# lock a deleter must take.
UNHELD_KEYS = f"SELECT p.namespace, p.uri FROM {_SOURCES} JOIN loom.content_keys k ON {_UNHELD}"


def _row_key(row: Any) -> tuple[str, str, UUID]:
    return key_ref(str(row["org"]), str(row["namespace"]), str(row["source_uri"]))


# The knowledge tables the boot seals, in key order as a commit locks heads.
HEADS = SealedTable(
    table="knowledge_heads",
    key=(("org", "text"), ("namespace", "text"), ("source_uri", "text")),
    column="row",
    key_ref=_row_key,
    seal=seal_document,
)
DELIVERIES = SealedTable(
    table="knowledge_deliveries",
    key=(("org", "text"), ("namespace", "text"), ("source_uri", "text"), ("version", "bigint")),
    column="row",
    key_ref=_row_key,
    seal=seal_document,
)
