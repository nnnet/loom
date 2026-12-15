"""Decision handlers: record, precedents, chain, outcome.

Composition over new storage: a decision is a typed record (schema
`decision`, registered on first use per namespace) plus a searchable memory
row under the same key plus authored edges. Precedents = memory.search over
memory_type="decision"; the chain = BFS over loom.operator_edges; the
outcome = a record revision that also credits the deciding run's memories.
"""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Mapping, Sequence
from datetime import datetime
from typing import Any, NamedTuple

from fastapi import HTTPException

from server.core import scan_slots
from server.core.ch import get_client, own_write_reads, sequential_reads
from server.core.ch_errors import is_connection_failure
from server.core.datetimes import naive_utc_now as _now
from server.core.errors import (
    DependsOnNotLinkedError,
    LoomServerError,
    NotFoundError,
    PreconditionFailedError,
    ValidationError,
)
from server.core.naming import SENTINEL, named
from server.core.ttl_cache import TtlCache
from server.identity.app.request_scope import request_scope
from server.identity.domain.read_scope import row_in_read_scope
from server.knowledge.app.readable import readable_namespaces
from server.memory.api.models_crud import MemorySetInput
from server.memory.api.models_decision import (
    ChainNodeRow,
    DecisionChainInput,
    DecisionChainOutput,
    DecisionOutcomeInput,
    DecisionOutcomeOutput,
    DecisionPrecedentsInput,
    DecisionPrecedentsOutput,
    DecisionRecordInput,
    DecisionRecordOutput,
    DecisionRow,
)
from server.memory.api.models_graph import MemoryLinkInput
from server.memory.api.models_records import (
    MemoryRecordWriteInput,
    MemorySchemaRegisterInput,
    SchemaFieldInput,
)
from server.memory.api.models_search import MemorySearchInput
from server.memory.app import decisions as svc
from server.memory.app import upstream_settle
from server.memory.app.answer_provenance import record_provenance
from server.memory.app.sensitivity_level import decoded_text, resolve_level
from server.memory.app.set_commit import count_attribute_tags, count_write
from server.memory.app.upstream import RowRef
from server.memory.domain.decision_provenance import DecisionProvenance, known_answered_via
from server.memory.domain.decision_schema import (
    DECISION_TAG,
    FAILURE_TAG,
    OUTCOME_KNOWN_TAG,
    PROPOSED_TAG,
    SCHEMA_FIELDS,
    SCHEMA_NAME,
    SUCCESS_TAG,
)
from server.memory.domain.decision_statement import alternatives, memory_value
from server.memory.domain.provenance import DeclaredSourceClass, is_declarable
from server.memory.domain.sensitivity import (
    ATTRIBUTE_TAG_PREFIX,
    SENSITIVITY_TAG_PREFIX,
    Sensitivity,
    attribute_tags,
)
from server.memory.domain.upstream import watches_upstream
from server.memory.store import (
    Identity,
    MemoryRow,
    WriterRecord,
    active_decision_records,
    active_record,
    decision_keys_for_runs,
    decision_record_versions,
    get_by_key,
    live_writer_record,
    memory_rows_by_identity_keys,
    next_version,
    tombstone_decision_records,
)
from server.observability.budget_shape import note_budget_shape

log = logging.getLogger(__name__)


# ------------------------------------------------------------------ schema


# The active `decision` schemas that hold every optional SCHEMA_FIELDS name, after any
# missing ones were added, by (org, namespace, schema_id): their fields are not read again
# for ten minutes.
_COMPLETE: TtlCache[tuple[str, str, str], bool] = TtlCache(
    600.0, name="memory.decision_schema_fields", maxsize=10_000
)


async def ensure_schema(org: str, namespace: str) -> None:
    """Register the built-in `decision` schema the first time a namespace records one, or
    add to its active schema the optional SCHEMA_FIELDS it lacks (a build that predates
    them registered it). Never by registering the schema again: a re-registration mints a
    new schema_id that replaces the old one, and until its field rows land a record write
    reads a schema with no fields. A caller that writes a record next reads under
    `own_write_reads()`, so the record write's schema read sees the rows this call
    inserted."""
    from server.memory.app.records import (
        _schema_by_name,
        _schema_fields,
        add_schema_fields,
        handle_memory_schema_register,
    )

    existing = await _schema_by_name(org, namespace, SCHEMA_NAME)
    if existing and str(existing.get("status")) == "active":
        sid = str(existing["schema_id"])
        if _COMPLETE.get((org, namespace, sid)):
            return
        stored = {str(f["field_name"]) for f in await _schema_fields(org, namespace, sid)}
        # Optional fields only: a schema that lacks a required one was registered by hand
        # under the name, and the record write refuses its decisions as it always has.
        missing = [
            SchemaFieldInput(**f)
            for f in SCHEMA_FIELDS
            if f["name"] not in stored and not (f.get("required") or f.get("identity"))
        ]
        if missing:
            await add_schema_fields(org, namespace, sid, missing)
        _COMPLETE.put((org, namespace, sid), True)
        return
    registered = await handle_memory_schema_register(
        MemorySchemaRegisterInput(
            org=org,
            namespace=namespace,
            name=SCHEMA_NAME,
            description="Built-in: a decision as a first-class record.",
            fields=[SchemaFieldInput(**f) for f in SCHEMA_FIELDS],
            created_by="loom:decision",
            status="active",
        )
    )
    _COMPLETE.put((org, namespace, registered.schema_id), True)


# -------------------------------------------------------------------- reads


async def _decision_records(
    ch: Any, org: str, namespace: str, keys: list[str]
) -> dict[str, dict[str, Any]]:
    """Active decision records by key: {memory_key: record_json + made_at + stage}.
    `made_at` is when the decision was made (`DecisionRecord.made_at`), an ISO string."""
    if not keys:
        return {}
    rows = await active_decision_records(org, namespace, keys, ch=ch)
    out: dict[str, dict[str, Any]] = {}
    for r in rows:
        rec = svc.parse_record_json(r.record_json)
        rec["made_at"] = r.made_at.isoformat()
        rec["stage"] = svc.stage_of(r.proposed, rec)
        rec["record_id"] = r.record_id
        # The writer's, read by `_decision_rows` and `decisions_at_keys`; `_row` drops it.
        rec["_identity"] = r.identity
        out[r.memory_key] = rec
    return out


async def _writer_heads(
    org: str, namespace: str, recs: Mapping[str, dict[str, Any]]
) -> dict[str, MemoryRow]:
    """The live row of each record's writer, by memory key, in one read. A record whose
    writer's row is gone, or lies outside the read scope, is absent: that row is never
    read, since its id would tell of it."""
    idents = {key: (org, namespace, *rec["_identity"], key) for key, rec in recs.items()}
    scope = request_scope()
    found = await memory_rows_by_identity_keys(
        [i for i in idents.values() if row_in_read_scope(scope, i[3], i[4])]
    )
    return {key: found[i] for key, i in idents.items() if i in found}


async def _decision_rows(
    org: str,
    namespace: str,
    recs: Mapping[str, dict[str, Any]],
    sims: Mapping[str, float],
    heads: Mapping[str, MemoryRow] | None = None,
) -> dict[str, DecisionRow]:
    """The decisions read from `recs` with their writers' live rows' ids and trust fields:
    one `trust_fields` call for the page, over `heads` (`_writer_heads` of `recs`, read
    here when None). A record with no head serves `memory_id` '', and its origin from its
    edges when the extractor wrote it."""
    from server.memory.app.decision_trust import apply_trust, trust_fields, unread_row_origins
    from server.memory.app.write import served_sha256

    if heads is None:
        heads = await _writer_heads(org, namespace, recs)
    headless = {k: (namespace, *rec["_identity"], k) for k, rec in recs.items() if k not in heads}
    trust, unread = await asyncio.gather(
        trust_fields(org, [heads[key] for key in recs if key in heads], with_links=True),
        unread_row_origins(org, list(headless.values())),
    )
    rows: dict[str, DecisionRow] = {}
    for key, rec in recs.items():
        rows[key] = row = _row(key, rec, sims.get(key, 0.0), namespace=namespace)
        head = heads.get(key)
        if head is None:
            apply_trust(row, unread.get(headless[key]))
            continue
        row.memory_id, row.version = str(head.memory_id), head.version
        row.content_sha256 = served_sha256(head)
        apply_trust(row, trust.get(row.memory_id))
    return rows


def _row(key: str, rec: dict[str, Any], similarity: float = 0.0, *, namespace: str) -> DecisionRow:
    """The decision read from `rec`, an active record `_decision_records` read in
    `namespace`."""
    conf = rec.get("confidence")
    succ = rec.get("success")
    return DecisionRow(
        memory_key=key,
        namespace=namespace,
        category=str(rec.get("category") or ""),
        scenario=str(rec.get("scenario") or ""),
        reasoning=str(rec.get("reasoning") or ""),
        outcome=str(rec.get("outcome") or ""),
        alternatives=alternatives(rec),
        confidence=float(conf) if isinstance(conf, (int, float)) else None,
        decision_maker=str(rec.get("decision_maker") or ""),
        run_id=str(rec.get("run_id") or ""),
        realized_outcome=str(rec.get("realized_outcome") or ""),
        success=bool(succ) if isinstance(succ, bool) else None,
        made_at=str(rec.get("made_at") or ""),
        stage=rec["stage"],
        similarity=float(similarity),
        answered_via=known_answered_via(rec.get("answered_via")),
        addressed_to=str(rec.get("addressed_to") or ""),
        question_id=str(rec.get("question_id") or ""),
        record_id=str(rec.get("record_id") or ""),
    )


async def decisions_for_runs(
    org: str, namespace: str, run_ids: Sequence[str], *, per_run: int = 50
) -> dict[str, list[DecisionRow]]:
    """The decisions recorded under each of `run_ids` in the namespace, the `per_run` made
    last a run, newest made first (`made_at`, as the key read caps them); a run with none
    has no entry. Call this once per namespace with all of its runs, never once per run."""
    if not run_ids:
        return {}
    ch = get_client()
    keys = await decision_keys_for_runs(org, namespace, run_ids, per_run=per_run, ch=ch)
    records = await _decision_records(ch, org, namespace, list(dict.fromkeys(k for _, k in keys)))
    decisions = await _decision_rows(org, namespace, records, {})
    found: dict[str, list[DecisionRow]] = {}
    for run_id, key in keys:
        if key in decisions:
            found.setdefault(run_id, []).append(decisions[key])
    for rows in found.values():
        rows.sort(key=lambda row: row.made_at, reverse=True)
    return found


class AtKey(NamedTuple):
    row: DecisionRow  # the key's current decision, read from its active record
    writer: tuple[str, str, str]  # (agent, user_id, session_id) that wrote that record


async def decisions_at_keys(org: str, namespace: str, keys: Sequence[str]) -> dict[str, AtKey]:
    """The current decision at each of `keys` in the namespace (its active record) with the
    identity that wrote it, from one record read; a key with none has no entry. No writer
    head and no trust field is read, as `decisions_for_runs` reads them."""
    records = await _decision_records(get_client(), org, namespace, sorted(set(keys)))
    return {
        key: AtKey(_row(key, rec, namespace=namespace), rec["_identity"])
        for key, rec in records.items()
    }


async def decision_versions(
    org: str, namespace: str, refs: Sequence[tuple[str, str]]
) -> dict[str, DecisionRow]:
    """The decision record versions `refs` name as `(memory_key, record_id)` pairs, by
    record id as `refs` spell it: active or superseded, never tombstoned. Each is the
    version one answer wrote, which a later answer to the same question text supersedes
    but leaves readable. A plain read first; the ids it missed are read once more with
    sequential consistency, for a version written a moment ago on another replica."""
    wanted = {(k, r) for k, r in refs if k and r}
    if not wanted:
        return {}
    found = await decision_record_versions(org, namespace, sorted(wanted))
    found_ids = {v.record_id for v in found}
    missed = sorted((k, r) for k, r in wanted if r not in found_ids)
    if missed:
        with sequential_reads():
            found += await decision_record_versions(org, namespace, missed)
    out: dict[str, DecisionRow] = {}
    for v in found:
        rec = svc.parse_record_json(v.record_json)
        rec["made_at"] = v.made_at.isoformat()
        rec["stage"] = "decided"
        rec["record_id"] = v.record_id
        out[v.record_id] = _row(v.memory_key, rec, namespace=namespace)
    return out


# ------------------------------------------------------------------ tags


# The server-set tags an outcome's rewrite drops from the row before rebuilding: those of
# `_decision_tags`, and the stage tag, since an outcome records that the decision was acted
# on. The caller's tags are kept as the row carries them.
_OUTCOME_DROPPED_TAGS = (DECISION_TAG, OUTCOME_KNOWN_TAG, SUCCESS_TAG, FAILURE_TAG, PROPOSED_TAG)


def _category_tag(category: str) -> str:
    return f"decision:category:{category.strip().lower()}"


def _decision_tags(
    category: str, *, outcome_known: bool = False, success: bool | None = None
) -> list[str]:
    """The `decision` tags of a decision's memory row: the marker and the category, and
    after `decision.outcome` the outcome-known mark and its success or failure."""
    tags = [DECISION_TAG, _category_tag(category)]
    if outcome_known:
        tags.append(OUTCOME_KNOWN_TAG)
        if success is not None:
            tags.append(SUCCESS_TAG if success else FAILURE_TAG)
    return tags


# ------------------------------------------------------------------ handlers


def _pin_refusal(e: HTTPException) -> dict[str, Any] | None:
    """The refusal's detail when memory.set refused because the writer's row is pinned. A
    decision's conflict check never refuses for a pinned peer, so it is always that row."""
    detail: dict[str, Any] = e.detail if isinstance(e.detail, dict) else {}
    return detail if detail.get("code") == "PINNED_CONFLICT" else None


async def _write_decision(
    *,
    org: str,
    namespace: str,
    agent: str,
    user_id: str,
    session_id: str,
    run_id: str,
    key: str,
    payload: dict[str, Any],
    tags: list[str],
    valid_at: datetime | None,
    files: list[str] | None,
    source_class: DeclaredSourceClass | None,
    source_resource_id: str,
    if_match_sha256: str = "",
    pinned: bool = False,
    revises: WriterRecord | None = None,
) -> str:
    """Memory row + record under one key; returns the record_id. The row goes first: a
    delete keeps the record only while its writer's row is live, so that row must exist
    before the record does. `if_match_sha256` makes the row write conditional on the live
    row's hash (memory.set answers 409 PRECONDITION_FAILED otherwise); `pinned` keeps a
    pinned row's pin. `revises` is the record an outcome read: a re-record since then may
    leave the row's hash as it was, so the record is checked again before the row and
    before the record are written.

    The record holds every SCHEMA_FIELDS name, so the schema gains the fields it lacks
    first, for an outcome as for a record. The schema reads, there and in the record
    write, are sequential: the record write validates against the field rows a moment's
    evolution inserted, in this process or another."""
    from server.memory.app.records import handle_memory_record_write
    from server.memory.app.write import handle_memory_set

    with own_write_reads():
        await ensure_schema(org, namespace)
    statement, sensitivity, added = await _checked_statement(org, namespace, payload, tags)

    async def check_revised() -> None:
        if revises is None:
            return
        live = await live_writer_record(org, namespace, key, ch=get_client())
        if live is None:
            raise _no_active_decision(org, namespace, key)
        if live != revises:
            raise _decision_changed()

    await check_revised()
    conf = payload.get("confidence")
    await handle_memory_set(
        MemorySetInput(
            org=org,
            namespace=namespace,
            agent=agent,
            user_id=user_id or "-",
            session_id=session_id or "-",
            run_id=run_id or "-",
            memory_key=key,
            memory_type="decision",
            value=statement,
            tags=[*tags, *added],
            confidence=float(conf) if isinstance(conf, (int, float)) and conf > 0 else 1.0,
            source_trace=f"run:{run_id}" if named(run_id) else "decision",
            valid_at=valid_at,
            files=files,
            source_class=source_class,
            source_resource_id=source_resource_id,
            sensitivity=sensitivity,
            if_match_sha256=if_match_sha256,
            pinned=pinned,
        )
    )
    count_attribute_tags(added)
    await check_revised()
    with own_write_reads():
        rec_out = await handle_memory_record_write(
            MemoryRecordWriteInput(
                org=org,
                namespace=namespace,
                schema_name=SCHEMA_NAME,
                memory_key=key,
                agent=agent,
                user_id=user_id or "-",
                session_id=session_id or "-",
                fields=svc.record_fields(payload),  # type: ignore[arg-type]
                valid_at=valid_at,
            )
        )
    # Retire the record if the writer's row was deleted before the record landed.
    try:
        await tombstone_decision_records(org, namespace, [key], version=next_version())
    except Exception as e:  # noqa: BLE001 — the decision is written
        log.warning("decision: closing record check failed for %s: %s", key, e)
    return str(rec_out.record_id)


async def _checked_statement(
    org: str, namespace: str, payload: dict[str, Any], tags: list[str]
) -> tuple[str, Sensitivity, list[str]]:
    """Run memory.set's blacklist, sensitivity and attribute checks on the whole decision
    before the record is written, since the row's statement leaves some fields out. Returns
    (statement, sensitivity, attribute labels to add). A blacklisted decision raises."""
    from server.memory.app.blacklist_guard import enforce_on_insert

    # The stage rides the row's tag, not the record.
    statement = memory_value(payload, proposed=PROPOSED_TAG in tags)
    try:
        # Every field: the statement leaves out the category, maker and run, and memory.set
        # checks only it.
        full_text = "\n".join(svc.blacklist_fields(payload))
        await enforce_on_insert(org=org, namespace=namespace, value=full_text)
    except HTTPException:
        count_write("blacklisted")
        raise
    except Exception:
        # An accounting hook, as in memory.set: an outage counts as `error`, re-raised.
        count_write("error")
        raise
    fields = svc.label_fields(payload)
    sensitivity = await resolve_level("", await decoded_text([*fields, statement]))
    added: list[str] = []
    for field in fields:
        added += attribute_tags(field, [*tags, *added])
    return statement, sensitivity, added


# not a setting: the longest depends_on key decision.record takes
DEPENDS_ON_KEY_CHARS = 1024


def _depends_on_keys(raw: Sequence[str], key: str) -> list[str]:
    """The depends_on keys stripped and each once; an empty or over-long key, or the
    decision's own, refuses the call before anything is written."""
    keys = list(dict.fromkeys(k.strip() for k in raw))
    bad = [k for k in keys if not k or len(k) > DEPENDS_ON_KEY_CHARS or k == key]
    if bad:
        raise ValidationError(
            "depends_on takes memory keys of other memories, each 1 to "
            f"{DEPENDS_ON_KEY_CHARS} characters; nothing was written",
            reason="field_invalid",
            field="depends_on",
            keys=bad,
        )
    return keys


def _write_status(e: BaseException) -> int:
    """The status a failed edge write answers under: a server error's own, 503 when
    ClickHouse did not answer or timed out, else 500; never a 4xx, which would read as the
    request's fault."""
    if isinstance(e, LoomServerError) and e.status_code >= 500:
        return e.status_code
    if isinstance(e, TimeoutError) or is_connection_failure(e):
        return 503
    return 500


def _edge_input(
    input: DecisionRecordInput,
    from_key: str,
    to_key: str,
    relation: str,
    explanation: str,
    evidence: list[str],
) -> MemoryLinkInput:
    """A decision's edge, with the call as its evidence."""
    return MemoryLinkInput(
        org=input.org,
        namespace=input.namespace,
        from_key=from_key,
        to_key=to_key,
        relation=relation,
        explanation=explanation,
        evidence=evidence,
        confidence=float(input.confidence) if input.confidence > 0 else 1.0,
        run_id=named(input.run_id) or SENTINEL,
    )


async def _link_depends_on(
    input: DecisionRecordInput, key: str, keys: Sequence[str], outcome: str, evidence: list[str]
) -> dict[str, BaseException]:
    """Write a `depends_on` edge from the decision to each of `keys`; the failed ones, each
    with its error."""
    from server.memory.app.ops import edge_author, edge_row, link_edge

    author = edge_author()
    failed: dict[str, BaseException] = {}
    for dep in keys:
        why = f"the decision {outcome[:120]!r} rests on {dep}"
        link = _edge_input(input, key, dep, "depends_on", why, evidence)
        try:
            await link_edge(edge_row(link, key, dep, "depends_on", author))
        except Exception as e:  # noqa: BLE001 — every premise is tried; the call fails after
            log.warning("decision.record: edge %s -depends_on-> %s failed: %s", key, dep, e)
            failed[dep] = e
    return failed


async def _link_causes(
    input: DecisionRecordInput, key: str, outcome: str, evidence: list[str]
) -> int:
    """Write the `caused` and `influenced` edges into the decision; how many were written.
    A failed one is logged and skipped."""
    from server.memory.app.ops import handle_memory_link

    edges = 0
    for rel, keys in (("caused", input.caused_by), ("influenced", input.influenced_by)):
        for src in dict.fromkeys(k.strip() for k in keys if k and k.strip()):
            if src == key:
                continue
            why = f"{src} {rel} the decision {outcome[:120]!r}"
            try:
                await handle_memory_link(_edge_input(input, src, key, rel, why, evidence))
                edges += 1
            except Exception as e:  # noqa: BLE001 — an edge never fails the record
                log.warning("decision.record: edge %s -%s-> %s failed: %s", src, rel, key, e)
    return edges


def _not_linked(
    failed: dict[str, BaseException], key: str, record_id: str
) -> DependsOnNotLinkedError:
    return DependsOnNotLinkedError(
        f"decision {key} is recorded; the edges to these depends_on keys were not written: "
        "call decision.record again with the same fields, which restates the decision and "
        "writes them, or add them with memory.link",
        status=max(_write_status(e) for e in failed.values()),
        memory_key=key,
        record_id=record_id,
        depends_on_failed=list(failed),
    )


async def handle_decision_record(
    input: DecisionRecordInput, *, provenance: DecisionProvenance | None = None
) -> DecisionRecordOutput:
    """Record a decision. The transport passes `input` alone, and the server works out how
    the answer came from the call (`record_provenance`); a handler that answers a
    question in process passes the `provenance` it proved."""
    empty = svc.fields_without_key_text(input.category, input.scenario)
    if empty:
        raise HTTPException(
            status_code=400,
            detail={
                "code": "MISSING_IDENTITY_FIELD",
                "message": f"category and scenario need a letter or digit to key on: {empty}",
                "fields": empty,
            },
        )
    key = svc.decision_key(input.category, input.scenario)
    depends_on = _depends_on_keys(input.depends_on, key)
    not_applied: list[str] = []
    if provenance is None:
        provenance, not_applied = await record_provenance(
            input.org, input.namespace, input.run_id, input.answered_via
        )
    ch = get_client()
    # superseded_prior needs only whether an active record exists.
    prior = await active_record(input.org, input.namespace, SCHEMA_NAME, key, ch=ch)
    made_at = (input.valid_at or _now()).isoformat()
    payload: dict[str, Any] = {
        "category": input.category.strip(),
        "scenario": input.scenario.strip(),
        "reasoning": input.reasoning.strip(),
        "outcome": input.outcome.strip(),
        "alternatives": svc.clean_alternatives(input.alternatives),
        "confidence": float(input.confidence) if input.confidence > 0 else None,
        "decision_maker": provenance.decision_maker or input.decision_maker.strip() or input.agent,
        "run_id": named(input.run_id),
        "made_at": made_at,
        # Absent from the record when not known (`record_fields`).
        "answered_via": provenance.answered_via or None,
        "addressed_to": provenance.addressed_to or None,
        "question_id": provenance.question_id or None,
    }
    # A caller's own decision:proposed tag never stands in for the stage.
    # Compared as a later tags-only write stores it: in lower case.
    caller_tags = [t for t in input.tags if t and t.strip().lower() != PROPOSED_TAG]
    stage_tags = [PROPOSED_TAG] if input.stage == "proposed" else []
    tags = [*_decision_tags(payload["category"]), *caller_tags, *stage_tags]
    writer = RowRef(
        input.namespace, input.agent, input.user_id or "-", input.session_id or "-", key
    )
    statement = memory_value(payload, proposed=PROPOSED_TAG in tags)
    check = await upstream_settle.check_depends_on(input.org, writer, depends_on, statement)
    record_id = await _record(input, key, payload, tags)
    evidence = [f"decision.record: {payload['scenario'][:200]}"]
    failed = await _link_depends_on(input, key, depends_on, payload["outcome"], evidence)
    edges = await _link_causes(input, key, payload["outcome"], evidence)
    if failed:
        raise _not_linked(failed, key, record_id)
    return DecisionRecordOutput(
        memory_key=key,
        record_id=record_id,
        superseded_prior=prior is not None,
        edges_written=edges,
        depends_on_linked=depends_on,
        depends_on_unknown=list(check.unknown),
        upstream_not_live=list(check.not_live),
        watches_upstream=bool(depends_on)
        and watches_upstream("depends_on", key, named(input.run_id) or SENTINEL),
        notes_settled=check.settled(),
        answered_via=provenance.answered_via,
        addressed_to=provenance.addressed_to,
        ignored_args=not_applied,
        next=(
            f"decision {key} recorded. When the outcome is known, call "
            "decision.outcome(memory_key, realized_outcome, success) — it also credits "
            "the memories the run relied on. Before a similar decision, call "
            "decision.precedents."
        ),
    )


async def _record(
    input: DecisionRecordInput, key: str, payload: dict[str, Any], tags: list[str]
) -> str:
    """The decision's row and record, written; its record id. A pinned row refuses with
    the advice to unpin it."""
    try:
        return await _write_decision(
            org=input.org,
            namespace=input.namespace,
            agent=input.agent,
            user_id=input.user_id,
            session_id=input.session_id,
            run_id=input.run_id,
            key=key,
            payload=payload,
            tags=tags,
            valid_at=input.valid_at,
            # Unset: the files the decision's text names, never its realized outcome's.
            files=input.files if input.files is not None else svc.decision_files(payload),
            source_class=input.source_class,
            source_resource_id=input.source_resource_id,
        )
    except HTTPException as e:
        refusal = _pin_refusal(e)
        if refusal is None:
            raise
        # memory.set's advice (memory.update, a pinned memory.set) would change the row,
        # not the record.
        raise HTTPException(
            status_code=409,
            detail={
                **refusal,
                "message": f"decision {key!r} is pinned; an admin unpins it with memory.unpin "
                "before it can be recorded again",
            },
        ) from None


async def handle_decision_precedents(input: DecisionPrecedentsInput) -> DecisionPrecedentsOutput:
    """The decisions of `namespace` and of each readable namespace `namespaces` names most
    like the query, searched side by side and merged by similarity; a tie keeps the
    namespace order, then each search's rank. AuthInsufficientError for the first named
    namespace the caller may not read."""
    names = await readable_namespaces(input.org, input.namespace, input.namespaces)
    if len(names) > 1:
        note_budget_shape("namespaces")
    # Under the Postgres authority every namespace's search counts on one scan slot claim.
    with scan_slots.counting(input.org):
        found = await asyncio.gather(*(_precedents_in(input, ns) for ns in names))
    rows = sorted((r for rs, _ in found for r in rs), key=lambda r: -r.similarity)
    return DecisionPrecedentsOutput(precedents=rows[: input.top_k], embedding_model=found[0][1])


async def _precedents_in(
    input: DecisionPrecedentsInput, namespace: str
) -> tuple[list[DecisionRow], str]:
    """The `top_k` precedents of one namespace, most similar first, and the embedder its
    search used."""
    from server.memory.app.search import handle_memory_search
    from server.memory.app.search.scoring import one_per_key, per_key_fetch

    ch = get_client()
    tags = [_category_tag(input.category)] if input.category.strip() else []
    want = max(input.top_k * 2, 10)  # room for records without an outcome
    res = await handle_memory_search(
        MemorySearchInput(
            org=input.org,
            namespace=namespace,
            agent=input.agent or "*",
            query=input.query,
            top_k=per_key_fetch(want),
            memory_type="decision",
            tags=tags,
            namespace_scope="this",
            auto_touch=False,
        )
    )
    best = one_per_key(res.results, namespace, want)
    sims = {h.memory_key: float(getattr(h, "similarity", 0.0) or 0.0) for h in best}
    records = await _decision_records(ch, input.org, namespace, list(sims))
    kept = {
        key: records[key]
        for key in sims
        if key in records and (records[key].get("realized_outcome") or not input.with_outcome_only)
    }
    heads = await _writer_heads(input.org, namespace, kept)
    # A record whose writer's row is gone is no precedent to act on. The trust read, with
    # its links, is made for the served `top_k` alone.
    served = [key for key in kept if key in heads][: input.top_k]
    rows = await _decision_rows(input.org, namespace, {k: kept[k] for k in served}, sims, heads)
    return list(rows.values()), res.embedding_model


async def handle_decision_chain(input: DecisionChainInput) -> DecisionChainOutput:
    ch = get_client()

    async def fetch(frontier: list[str], direction: str) -> list[tuple[str, str, str]]:
        # The frontier's column: a causal edge's downstream end is its to_key, a dependency
        # edge's its from_key (`svc.chain_ends`). One SELECT per column, so each reads
        # through its own index (the sort key for from_key, the bloom filter for to_key);
        # an OR of the two would read the namespace's every edge.
        upward = direction == "upstream"
        causal, rests = ("to_key", "from_key") if upward else ("from_key", "to_key")
        rows = await ch.query_all(
            f"""
            (SELECT from_key, to_key, relation FROM loom.operator_edges FINAL
             WHERE org = {{org:String}} AND namespace = {{ns:String}}
               AND {causal} IN {{keys:Array(String)}} AND relation IN {{causal:Array(String)}}
               AND tombstoned_at IS NULL
             LIMIT 1000)
            UNION ALL
            (SELECT from_key, to_key, relation FROM loom.operator_edges FINAL
             WHERE org = {{org:String}} AND namespace = {{ns:String}}
               AND {rests} IN {{keys:Array(String)}} AND relation IN {{rests:Array(String)}}
               AND tombstoned_at IS NULL
             LIMIT 1000)
            """,
            params={
                "org": input.org,
                "ns": input.namespace,
                "keys": list(frontier),
                "causal": [r for r in svc.CHAIN_RELATIONS if r not in svc.UPSTREAM_IS_TO],
                "rests": sorted(svc.UPSTREAM_IS_TO),
            },
        )
        return [(str(r["from_key"]), str(r["to_key"]), str(r["relation"])) for r in rows]

    nodes = await svc.walk_chain(
        input.memory_key, fetch=fetch, direction=input.direction, max_hops=input.max_hops
    )
    records = await _decision_records(
        ch, input.org, input.namespace, [input.memory_key, *(n.memory_key for n in nodes)]
    )
    rows = await _decision_rows(input.org, input.namespace, records, {})
    return DecisionChainOutput(
        seed=input.memory_key,
        seed_decision=rows.get(input.memory_key),
        nodes=[
            ChainNodeRow(
                memory_key=n.memory_key,
                hop=n.hop,
                relation=n.relation,
                direction=n.direction,
                via=n.via,
                decision=rows.get(n.memory_key),
            )
            for n in nodes
        ],
    )


def _outcome_payload(input: DecisionOutcomeInput, writer: WriterRecord) -> dict[str, Any]:
    """The writer's record with the outcome applied."""
    payload = svc.parse_record_json(writer.record_json)
    payload["realized_outcome"] = input.realized_outcome.strip()
    if input.success is not None:
        payload["success"] = input.success
    payload["made_at"] = writer.created_at.isoformat()
    return payload


def _outcome_tags(row: MemoryRow, payload: dict[str, Any]) -> list[str]:
    """The decision tags rebuilt for the outcome, then the caller's tags the row carries,
    without the stage tag (an outcome means the decision was acted on); the server's
    sensitivity and attribute labels are worked out again on the write."""
    category = str(payload.get("category") or "")
    rebuilt = {*_OUTCOME_DROPPED_TAGS, _category_tag(category)}
    server_labels = (SENSITIVITY_TAG_PREFIX, ATTRIBUTE_TAG_PREFIX)
    kept = [t for t in row.tags if t not in rebuilt and not t.startswith(server_labels)]
    success = payload.get("success")
    return [*_decision_tags(category, outcome_known=True, success=success), *kept]


def _decision_changed() -> PreconditionFailedError:
    return PreconditionFailedError(
        "the decision changed while its outcome was being written; call decision.outcome again"
    )


def _no_active_decision(org: str, namespace: str, key: str) -> NotFoundError:
    return NotFoundError(f"no active decision {key!r} in {org}/{namespace}", memory_key=key)


async def handle_decision_outcome(input: DecisionOutcomeInput) -> DecisionOutcomeOutput:
    from server.memory.app.write import served_sha256

    ch = get_client()

    # Only the record's live writer revises it; record and writer come from one read.
    writer = await live_writer_record(input.org, input.namespace, input.memory_key, ch=ch)
    if writer is None:
        raise _no_active_decision(input.org, input.namespace, input.memory_key)
    payload = _outcome_payload(input, writer)
    identity = Identity(
        org=input.org,
        namespace=input.namespace,
        agent=writer.agent,
        user_id=writer.user_id,
        session_id=writer.session_id,
    )

    async def read_row() -> Any:
        row = await get_by_key(
            identity, input.memory_key, fresh=True, strong=True, scope=request_scope()
        )
        # A superseded row keeps its record but is out of service: a write over it would
        # serve it again and undo the resolution that kept another row.
        return None if row is None or row.status == "superseded" else row

    row = await read_row()
    if row is None:
        raise _no_active_decision(input.org, input.namespace, input.memory_key)
    # Conditional on the row read with the record, so a delete since then is not written back.
    try:
        await _write_decision(
            org=input.org,
            namespace=input.namespace,
            agent=writer.agent,
            user_id=writer.user_id,
            session_id=writer.session_id,
            run_id=str(payload.get("run_id") or "-"),
            key=input.memory_key,
            payload=payload,
            tags=_outcome_tags(row, payload),
            # When the decision took effect (a mined meeting decision: when it was said)
            # stays; the outcome records what happened since.
            valid_at=row.valid_at,
            # The record holds neither files nor source: the row keeps its own, so the
            # outcome's text cannot swap them.
            files=row.files,
            source_class=row.source_class if is_declarable(row.source_class) else None,
            source_resource_id=row.source_resource_id,
            if_match_sha256=served_sha256(row),
            pinned=row.pinned,
            revises=writer,
        )
    except HTTPException as e:
        # memory.set's hash mismatch, its write fence finding the key deleted since the
        # check, or a pin since the read; the lease's busy PreconditionFailedError passes.
        mismatch = isinstance(e.detail, dict) and e.detail.get("code") == "PRECONDITION_FAILED"
        if not mismatch and _pin_refusal(e) is None:
            raise
        if await read_row() is None:
            raise _no_active_decision(input.org, input.namespace, input.memory_key) from None
        raise _decision_changed() from None

    # Close the loop: the memories the deciding run relied on earn (or lose)
    # credit from the realized outcome — the feedback every decision log lacks.
    credited = 0
    run_id = str(payload.get("run_id") or "")
    if input.success is not None and named(run_id):
        try:
            from server.memory.api.models_temporal import MemoryOutcomeRunInput
            from server.memory.app.ops import handle_memory_outcome_run

            run_row = await ch.query_one(
                """
                SELECT memories_used FROM loom.agent_runs FINAL
                WHERE org = {org:String} AND namespace = {ns:String} AND run_id = {rid:String}
                LIMIT 1
                """,
                params={"org": input.org, "ns": input.namespace, "rid": run_id},
            )
            used = [str(k) for k in ((run_row or {}).get("memories_used") or [])]
            if used:
                out = await handle_memory_outcome_run(
                    MemoryOutcomeRunInput(
                        org=input.org,
                        namespace=input.namespace,
                        outcome="positive" if input.success else "negative",
                        memory_keys=used,
                        run_id=run_id,
                        source=f"decision:{input.memory_key}",
                    )
                )
                credited = int(getattr(out, "applied", 0) or 0) if input.success else len(used)
        except Exception as e:  # noqa: BLE001 — credit is additive
            log.warning("decision.outcome: run credit skipped for %s: %s", run_id, e)
    return DecisionOutcomeOutput(
        memory_key=input.memory_key, updated=True, memories_credited=credited
    )
