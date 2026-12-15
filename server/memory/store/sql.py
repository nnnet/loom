"""Statement fragments and the read-your-writes switch shared by the reads
and writes of the package: the served-value expression, the full-row projection
over loom.memory FINAL, the reads of heads in one step or by sort key, the
sequential-consistency suffix, and the identity-key tuple type.
"""

from __future__ import annotations

import sys
import unicodedata
from typing import Any


def _served_value(text: str) -> str:
    """The value memory.get serves, `text` naming the stored `value` column. An object is
    the stored text parsed as the JSON column parses it, with every string kept as
    written (`ch.JSON_STRINGS_AS_WRITTEN`): the column of a row stored with date inference
    on holds a string that reads as a date as a Date, and renders it in another spelling.
    The column serves a row whose text is no object (an import keeps one beside a
    string), and a text the JSON type cannot parse; any other value is the stored text."""
    parsed = f"toString(accurateCastOrNull({text}, 'JSON'))"
    return f"if(length(toString(value_json)) > 2, ifNull({parsed}, toString(value_json)), {text})"


SERVED_VALUE = _served_value("value")
# The file projection also names its display column `value`. Read the stored column here.
_PROCEDURE_BODY = _served_value("memory.value")


# Preserve short scalar values for the classifier without transferring arbitrary JSON.
# not a setting: the classifier reads scalars only, a wider field is substituted
PROCEDURE_FIELD_MAX_BYTES = 128
# not a setting: mirrors Python's own int() digit limit
PROCEDURE_TOTAL_MAX_DIGITS = sys.get_int_max_str_digits()

# Normalize the characters Python accepts in integer strings before checking the
# ASCII grammar. ASCII control characters accepted by str.isspace() can fail int().
_DECIMAL_DIGITS = tuple(ch for ch in map(chr, range(128, sys.maxunicode + 1)) if ch.isdecimal())
_INTEGER_WHITESPACE = "\t\n\v\f\r" + "".join(
    ch for ch in map(chr, range(128, 0x3001)) if ch.isspace()
)
PROCEDURE_INTEGER_SOURCE_HEX = ("".join(_DECIMAL_DIGITS) + _INTEGER_WHITESPACE).encode().hex()
PROCEDURE_INTEGER_TARGET = "".join(
    str(unicodedata.decimal(ch)) for ch in _DECIMAL_DIGITS
) + " " * len(_INTEGER_WHITESPACE)


def _procedure_field(path: str, oversized: str) -> str:
    raw = f"JSONExtractRaw({_PROCEDURE_BODY}, {path})"
    integer = (
        f"trimBoth(translateUTF8(JSONExtractString({raw}), "
        f"unhex('{PROCEDURE_INTEGER_SOURCE_HEX}'), '{PROCEDURE_INTEGER_TARGET}'))"
    )
    substitute = oversized.format(raw=raw, string=integer)
    return (
        f"if(length({raw}) > {PROCEDURE_FIELD_MAX_BYTES}, {substitute}, "
        f"ifNull(nullIf({raw}, ''), 'null'))"
    )


_PROCEDURE_TEMPLATE = _procedure_field(
    "'template'", "if(toFloat64OrNull({raw}) = 0, 'false', 'true')"
)
_PROCEDURE_TOTAL = _procedure_field(
    "'run_stats', 'total'",
    f"""if(isNotNull(toFloat64OrNull({{raw}})),
        if(toFloat64OrNull({{raw}}) >= 1, '1', '0'),
        arrayMap(digits -> if(
            match(digits, '^[+-]?[0-9]+(_[0-9]+)*$')
                AND ({PROCEDURE_TOTAL_MAX_DIGITS} = 0 OR
                    length(replaceRegexpAll(digits, '[+_-]', '')) <= {PROCEDURE_TOTAL_MAX_DIGITS}),
            if(NOT startsWith(digits, '-') AND match(digits, '[1-9]'), '1', '0'),
            '"invalid"'), [{{string}}])[1])""",
)
_PROCEDURE_TAGS = _procedure_field("'tags'", "'true'")

PROCEDURE_GUIDANCE_FIELDS = f"""
    if(memory_type = 'procedural' AND JSONType({_PROCEDURE_BODY}) = 'Object',
        concat(
            '{{"quarantined":',
                if(JSONType({_PROCEDURE_BODY}, 'quarantined') = 'Object', '{{}}', 'null'),
            ',"template":', {_PROCEDURE_TEMPLATE},
            ',"run_stats":',
                if(JSONType({_PROCEDURE_BODY}, 'run_stats') = 'Object',
                   concat('{{"total":', {_PROCEDURE_TOTAL}, '}}'),
                   {_procedure_field("'run_stats'", "'true'")}),
            ',"tags":',
                if(JSONType({_PROCEDURE_BODY}, 'tags') IN ('Array', 'Object', 'String'),
                    if(arrayExists(tag -> JSONExtractString(tag) = 'mined',
                                   JSONExtractArrayRaw({_PROCEDURE_BODY}, 'tags'))
                       OR JSONHas({_PROCEDURE_BODY}, 'tags', 'mined')
                       OR position(JSONExtractString({_PROCEDURE_BODY}, 'tags'), 'mined') > 0,
                       '["mined"]', '[]'),
                    {_PROCEDURE_TAGS}),
            '}}'
        ), '') AS procedure_fields
"""


# A high row is reachable by key, never pushed into a code or edit prompt.
FILE_LISTING_VISIBLE = """
    tombstoned_at IS NULL
    AND (expires_at IS NULL OR expires_at > now())
    AND (valid_to IS NULL OR valid_to > now())
    AND sensitivity != 'high'
"""

# Full-row projection over loom.memory FINAL, shared by get_by_key/get_by_id.
# Mirrors every column build_memory_version_row carries forward (single read
# source of truth — keep in sync with the builder in `rows`).
_MEMORY_FINAL_PROJECTION = f"""
        SELECT
            memory_id,
            org, namespace, agent, user_id, session_id,
            memory_key, memory_type,
            {SERVED_VALUE} AS value,
            -- The stored bytes, for version rows: the form above is a rendering,
            -- not what the writer wrote. Named by its table: a bare `value` here
            -- reads the alias above.
            memory.value AS value_text,
            toString(value_json) AS value_json,
            confidence, version, pinned,
            created_at, updated_at, expires_at, valid_at, valid_to, invalid_at,
            status, requires_review, run_id, source_trace,
            tags, entities, recall_count, last_recalled_at, char_limit,
            tombstoned_at,
            redacted_at, redaction_reason,
            conflict_with, duplicate_of, evidence_count,
            cross_promoted_from_memory_id, cross_promoted_from_namespace,
            superseded_by, rejection_reason,
            temporal_anchor, temporal_confidence,
            reinforcement_count, last_reinforced_at, mentioned_at,
            source_resource_id, content_sha256,
            files, concepts,
            verified_by, verified_at, verified_sha256,
            sensitivity, actor, source_class,
            grounding, evidence,
            lock_mode, lock_reason, lock_until, locked_by, locked_at,
            on_expire, expire_reason, capture_origin, capture_sha256
        FROM loom.memory FINAL"""


# `loom.memory`'s sort key after (org, namespace).
ROW_KEY = "agent, user_id, session_id, memory_key"


def heads_sql(columns: str, found: str, kept: str) -> str:
    """A read of `columns` of heads in two steps. The first reads, without FINAL, the
    sort keys of the stored versions that match `found`. The second reads the heads of
    those keys under FINAL, which merges only their granules, and keeps those that
    match `kept` (every one when it is empty). Read by an id or a key name alone, FINAL
    merges every head of the namespace. A key's head can carry another id than an
    older version of that key, so a condition on ids in `found` is repeated in
    `kept`. One on the sort key is not: every key the second step reads passed it."""
    where = f"\n            WHERE {kept}" if kept else ""
    return f"""
            SELECT {columns}
            FROM loom.memory FINAL
            PREWHERE org = {{org:String}} AND namespace = {{ns:String}}
              AND ({ROW_KEY}) IN (
                  SELECT {ROW_KEY} FROM loom.memory
                  WHERE org = {{org:String}} AND namespace = {{ns:String}}
                    AND {found}){where}"""


def final_sql(columns: str, where: str) -> str:
    """A read of `columns` of the heads that match `where` in one step, FINAL over the
    namespace. A write reads its own few rows this way: `heads_sql` measured slower for them
    in a small namespace, the chain read included."""
    return f"""
            SELECT {columns}
            FROM loom.memory FINAL
            WHERE org = {{org:String}} AND namespace = {{ns:String}}
              AND {where}"""


def attested_sql(alias: str = "") -> str:
    """ClickHouse form of `memory.domain.trust.attests`: the row's attestation binds
    its current content (an actor, an attested hash that is set, and equal to
    the row's content hash). `alias` prefixes the columns (`"m."`)."""
    a = alias
    return (
        f"({a}verified_by != '' AND {a}verified_sha256 NOT IN ('', '0')"
        f" AND {a}verified_sha256 = {a}content_sha256)"
    )


# On ClickHouse Cloud (Shared*MergeTree, several replicas) a SELECT that lands
# on a different replica than the INSERT can miss a row written moments ago,
# even with synchronous inserts. `select_sequential_consistency = 1` forces a fresh
# metadata snapshot so the row is visible; it costs latency, so a read path
# pays it only on a MISS, only once, and only where the caller says the row may
# be fresh, or where a write acts on what it reads. A no-op on single-node
# MergeTree.
_SEQUENTIAL = "SETTINGS select_sequential_consistency = 1"

# The keys a subquery may hand the primary index. ClickHouse prepares such a set
# for the index at a cost that grows faster than the set (9.3 s and 859 MiB for
# 200,000 keys); past this many it filters by the set unpruned.
# not a setting: follows the cost of ClickHouse's index set, not a deployment's load
_INDEX_SET_MAX_KEYS = 10_000
# Ends a statement whose key-tuple pass finds the keys holding a pinned version: past the
# cap the keys filter it unpruned.
PINNED_KEYS_CAP = f"SETTINGS use_index_for_in_with_subqueries_max_values = {_INDEX_SET_MAX_KEYS}"


def read_your_writes_enabled() -> bool:
    from server.settings import settings

    return bool(settings.ch_read_your_writes)


def _is_full_row(row: dict[str, Any] | None) -> bool:
    """A client that answers the whole row to a locating read (tests, a
    future combined read) short-circuits the fetch."""
    return row is not None and "value" in row


_IDENTITY_KEY_TUPLE = "Array(Tuple(String, String, String, String, String, String))"
