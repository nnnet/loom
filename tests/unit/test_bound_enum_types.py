"""Statements that bind an enum column's value spell its type out, and must spell the
type the table declares: an older spelling binds a value the column cannot hold, so the
keyed read or delete stops matching once a row holds a newer value. These fail when an
enum is appended to and a bound type is not."""

from __future__ import annotations

import re

from server.core.paths import SCHEMA_SQL
from server.erasure.store import steps_living_documents
from server.knowledge.store import document_links, document_purge


def _column_type(table: str, column: str) -> str:
    schema = SCHEMA_SQL.read_text(encoding="utf-8")
    body = schema.split(f"CREATE TABLE IF NOT EXISTS {table}\n", 1)[1].split(")\nENGINE", 1)[0]
    found = re.search(rf"^\s*`{column}` (Enum8\(.*?\))", body, re.MULTILINE)
    assert found is not None, (table, column)
    return found.group(1)


def test_bound_link_kind_and_cause_types_match_the_schema() -> None:
    kind = _column_type("loom.document_links", "kind")
    assert kind == _column_type("loom.document_link_targets", "kind")
    assert document_purge._KIND == kind
    assert kind in document_links._KEY_TUPLE
    assert kind in steps_living_documents._EDGE_KEY
    cause = _column_type("loom.document_open_marks", "cause")
    assert dict(document_purge.DOCUMENT_KEYS["loom.document_open_marks"])["cause"] == cause
