"""`entity.decide`: a namespace admin records that two stored names are the same entity
(`same`), that they are not (`different`), that a name is not an entity (`not_entity`),
or revokes such a decision. A dry run, the default, answers what the decision would
change and writes nothing.

Every check runs on a strict identity read (`identity.resolve_stored(strict=True)`):
each check passes on the empty view a degraded read leaves, so a failed or slow read
answers 503 `identity_unavailable` and writes nothing. Then the preview: the clusters
before and after, and in the time left the fact counts, the values that stop being
current, the type conflict and the rows a separation cannot reach; a count the slice
ends before, whose read fails or passes its cap, answers null and is named in
`preview_incomplete`, never 0.

A commit writes, in this order and each fatal: the audit row, the namespace's identity
key (a read on any replica that starts after the answer reads decisions sequentially),
the graph mark (remembered walks drop), then the decision's rows, bounded by
`DECIDE_INSERT_S`. The decision's id is deterministic (`entity_identity.decision_id`), so
a retry or two admins deciding at once write one decision. Nothing writes a memory
version, a map row or a graph row."""

from __future__ import annotations

import asyncio
import logging
import time
import uuid
from collections.abc import Awaitable, Mapping, Sequence
from dataclasses import fields
from datetime import datetime
from typing import Any, Final

from server.core import namespace_write_marks
from server.core.ch import get_client, sequential_reads, statement_timeout
from server.core.datetimes import naive_utc_now_ms
from server.core.errors import (
    BackendUnavailableError,
    NotFoundError,
    PreconditionFailedError,
    ValidationError,
)
from server.memory.api.models_entity import (
    EntityDecideInput,
    EntityDecideOutput,
    FactCounts,
    NoLongerCurrent,
    PreviewCount,
)
from server.memory.app import graph_support, graph_write_marks
from server.memory.app import identity as identity_app
from server.memory.app.entity_resolution import entity_similarity, sharing_a_key
from server.memory.app.entity_views import (
    by_id,
    by_parts,
    cluster_view,
    decision_view,
    stored_name,
)
from server.memory.app.facts import read_cluster_types
from server.memory.app.provenance import label_actor
from server.memory.domain import entity_identity as algebra
from server.memory.domain.entity_identity import (
    Cluster,
    Decision,
    Facts,
    clusters,
    not_current_across_names,
)
from server.memory.domain.graph_quality import identifier_mismatch, is_single_valued_relation
from server.memory.domain.provenance import source_class_for
from server.memory.domain.upstream import claim_text
from server.memory.store import entity_identity as store
from server.observability import audit, degradations
from server.settings import settings

log = logging.getLogger(__name__)

OP: Final = "entity.decide"
# The preview counts' slice once the strict read is done: the other half of the op's budget.
# not a setting: `latency_budget_multiplier` scales it with the op's budget
PREVIEW_S: Final = 0.150
# not a setting: a quarter of the read-your-writes window, so the rows land well inside it
DECIDE_INSERT_S: Final = 5.0
# not a setting: the values that stop being current a preview lists
NO_LONGER_CURRENT_SHOWN: Final = 20
# not a setting: the nearest stored names an unknown name is answered with
DID_YOU_MEAN: Final = 5
# not a setting: the whole-name and word matches of an unknown name scored for it
_SPELLINGS_READ: Final = 50


def _refuse_fields(input: EntityDecideInput, entity: str, other: str) -> None:
    """The refusals no read is needed for."""
    kind = input.decision
    if not input.dry_run and not input.reason.strip():
        raise ValidationError(
            "send a reason with dry_run: false; a dry run takes none",
            reason="reason_missing",
            field="reason",
        )
    if input.keep is not None and kind != "same":
        raise ValidationError(
            "keep is read only with decision: same", reason="field_not_allowed", field="keep"
        )
    if input.keep not in (None, "entity", "other"):
        raise ValidationError(
            "send keep: entity or keep: other", reason="field_invalid", field="keep"
        )
    if input.decision_id is not None and kind != "revoke":
        raise ValidationError(
            "decision_id is read only with decision: revoke",
            reason="field_not_allowed",
            field="decision_id",
        )
    if kind == "revoke":
        if input.decision_id is not None and (entity or other):
            raise ValidationError(
                "send decision_id or the decision's names, not both",
                reason="field_not_allowed",
                field="entity" if entity else "other",
            )
        if input.decision_id is None and not entity:
            raise ValidationError(
                "send decision_id, or entity (and other) naming the decision",
                reason="field_missing",
                field="decision_id",
            )
        return
    if not entity:
        raise ValidationError(f"{kind} needs entity", reason="field_missing", field="entity")
    if kind == "not_entity" and other:
        raise ValidationError(
            "not_entity names one name; send other only with same or different",
            reason="field_not_allowed",
            field="other",
        )
    if kind in ("same", "different"):
        if not other:
            raise ValidationError(f"{kind} needs other", reason="field_missing", field="other")
        if other == entity:
            raise ValidationError(
                "entity and other are one stored name", reason="field_invalid", field="other"
            )


async def _checked[T](read: Awaitable[T]) -> T:
    """`read`'s answer; any failure answers 503 `identity_unavailable`."""
    try:
        return await read
    except Exception as e:  # no check runs on a partial view: answered 503
        raise BackendUnavailableError(
            "identity could not be read; nothing was decided, retry",
            operation=OP,
            reason="identity_unavailable",
            retry_after_s=1,
        ) from e


def _blocked(
    rows: Sequence[store.DecisionRow], message: str, reason: str
) -> PreconditionFailedError:
    return PreconditionFailedError(
        message,
        reason=reason,
        blocking_decisions=[
            {
                "decision_id": r.decision_id,
                "decision": r.kind,
                "names": list(r.decision().names()),
                "actor": r.actor,
                "decided_at": r.decided_at.isoformat(),
                "reason": r.reason,
            }
            for r in rows
        ],
    )


async def _made(ch: Any, org: str, namespace: str, names: Sequence[str]) -> list[store.DecisionRow]:
    """Every person decision naming `names`, revoked ones included, with its words, each
    once: what a repeat, a revoke by names and the next decision id are judged on."""
    with sequential_reads():
        rows = await store.decisions_naming(
            ch, org=org, namespace=namespace, names=names, include_revoked=True, detail=True
        )
    return list(by_id(rows).values())


async def _did_you_mean(ch: Any, org: str, namespace: str, name: str) -> list[str]:
    """The stored names nearest an unknown name: those sharing a blocking key with it,
    and those whose whole name or a word of it starts with it, by `entity_similarity`."""
    shared, whole, parts = await asyncio.gather(
        sharing_a_key(ch, org, namespace, name),
        store.prefix_names(
            ch, org=org, namespace=namespace, kind="w", prefix=name, limit=_SPELLINGS_READ
        ),
        store.prefix_names(
            ch, org=org, namespace=namespace, kind="t", prefix=name, limit=_SPELLINGS_READ
        ),
    )
    near = (shared | set(whole) | set(parts)) - {name}
    return sorted(near, key=lambda n: (-entity_similarity(name, n), n))[:DID_YOU_MEAN]


async def _strict_identity(
    ch: Any, org: str, namespace: str, names: Sequence[str]
) -> tuple[identity_app.EntityIdentity, dict[str, bool]]:
    """The names' identity, every statement sequential, and whether each is stored: has
    a map row, which the first round reads and every stored name has."""
    identity = await _checked(
        identity_app.resolve_stored(org, namespace, names, strict=True, op=OP, ch=ch)
    )
    return identity, {n: n in identity.facts.forward for n in names}


async def handle_entity_decide(input: EntityDecideInput) -> EntityDecideOutput:
    entity, other = stored_name(input.entity, "entity"), stored_name(input.other, "other")
    _refuse_fields(input, entity, other)
    ch = get_client()
    if input.decision == "revoke":
        return await _revoke(input, entity, other, ch)
    return await _decide(input, entity, other, ch)


async def _decide(input: EntityDecideInput, entity: str, other: str, ch: Any) -> EntityDecideOutput:
    org, ns, kind = input.org, input.namespace, input.decision
    names = (entity, other) if other else (entity,)
    (identity, known), made = await asyncio.gather(
        _strict_identity(ch, org, ns, names), _checked(_made(ch, org, ns, names))
    )
    answer = EntityDecideOutput(dry_run=input.dry_run, known=known)
    unknown = [n for n in names if not known[n]]
    if unknown:
        answer.did_you_mean = {n: await _checked(_did_you_mean(ch, org, ns, n)) for n in unknown}
        if not input.allow_unknown:
            raise ValidationError(
                f"no stored rows name {', '.join(unknown)}; send allow_unknown: true to decide "
                "before the name is written",
                reason="unknown_name",
                known=known,
                did_you_mean=answer.did_you_mean,
            )
        answer.warnings.append("unknown_name")
    keep = (input.keep or "other") if kind == "same" else ""
    kept = {"entity": entity, "other": other}.get(keep, "")
    if kind == "same":
        _check_identifiers(input, entity, other, answer)

    def same_decision(r: store.DecisionRow) -> bool:
        d = r.decision()
        return r.kind == kind and set(d.names()) == set(names) and (d.display() == kept or not kept)

    in_force = [r for r in made if same_decision(r) and r.revoked_at is None]
    cluster = identity.by_name.get(entity)
    if kind == "same" and cluster is not None and cluster.display_name != kept:
        # The cluster shows another name: a later `same` set it, and this one, no repeat,
        # sets its name again with the next generation (or the kept name is hidden, which
        # `blocking_for_same` refuses).
        in_force = []
    # The newest, so a retry of a `same` made again answers the one it wrote.
    repeat = max(in_force, key=lambda r: (r.decided_at, r.decision_id), default=None)
    if repeat is not None:
        return _repeated(answer, identity, entity, names, repeat)
    _check_clusters(kind, identity, entity, other, answer)
    actor = label_actor()
    now = naive_utc_now_ms()
    generation = sum(1 for r in made if same_decision(r))
    made_id = algebra.decision_id(org, ns, kind, names, kept, generation)
    decision = Decision(made_id, kind, entity, other, keep, actor, now)
    if kind == "same":
        blocking = algebra.blocking_for_same(identity.facts, identity.by_name, entity, other)
        if blocking:
            ids = ", ".join(d.decision_id for d in blocking)
            raise _blocked(
                await _rows_of(ch, org, ns, blocking),
                f"a decision in force refuses this; revoke {ids} first "
                "(decision: revoke, decision_id)",
                "blocking_decisions",
            )
    elif kind == "different":
        blocking = algebra.blocking_for_different(identity.facts, identity.by_name, decision)
        if blocking:
            ids = ", ".join(d.decision_id for d in blocking)
            raise _blocked(
                await _rows_of(ch, org, ns, blocking),
                f"a person recorded these as the same entity; revoke {ids} instead",
                "blocking_decisions",
            )
    after = algebra.with_decisions(identity.facts, [decision])
    await _preview(answer, ch, input, names, identity, after)
    if input.dry_run:
        answer.next = "nothing written; send dry_run: false to record it"
        return answer
    rows = store.decision_rows(
        org=org,
        namespace=ns,
        decision_id=made_id,
        kind=kind,
        entity=entity,
        other=other,
        keep=keep,
        reason=input.reason.strip(),
        actor=actor,
        source_class=source_class_for(default="asserted"),
        decided_at=now,
        version=time.time_ns(),
    )
    await _commit(input, ch, rows, made_id)
    answer.applied = True
    answer.decision_id = made_id
    answer.decision = decision_view(_as_read(rows[0]))
    answer.next = f"recorded as {made_id}; to undo it send decision: revoke with that decision_id"
    return answer


def _check_identifiers(
    input: EntityDecideInput, entity: str, other: str, answer: EntityDecideOutput
) -> None:
    """Two different commits or versions never join; any other pair the identifier gate
    refuses joins only with the acknowledgement."""
    if algebra.identifiers_differ(entity, other):
        raise ValidationError(
            "two different commits (or versions) are never one entity",
            reason="identifiers_differ",
        )
    if identifier_mismatch(entity, other) and not input.allow_identifier_mismatch:
        if not input.dry_run:
            raise ValidationError(
                "these look like different identifiers; send allow_identifier_mismatch: true "
                "with the reason if they are one thing",
                reason="identifier_mismatch",
            )
        answer.warnings.append("identifier_mismatch")


def _check_clusters(
    kind: str,
    identity: identity_app.EntityIdentity,
    entity: str,
    other: str,
    answer: EntityDecideOutput,
) -> None:
    """A capped gather is no basis for a check that walks clusters: `same` and
    `different` are refused (no retry changes it), `not_entity` warns."""
    merged = {n for name in (entity, other) if (c := identity.by_name.get(name)) for n in c.names}
    too_large = identity.capped or (kind == "same" and len(merged) > identity_app.NAME_CAP)
    if not too_large:
        return
    if kind == "not_entity":
        answer.warnings.append("identity_capped")
        return
    raise PreconditionFailedError(
        "the names' clusters are too large to check this decision against",
        reason="cluster_too_large",
    )


async def _rows_of(
    ch: Any, org: str, namespace: str, made: Sequence[Decision]
) -> list[store.DecisionRow]:
    """The decisions `made` with their words, read by id."""
    with sequential_reads():
        rows = await _checked(
            asyncio.gather(
                *(
                    store.decision_by_id(
                        ch, org=org, namespace=namespace, decision_id=d.decision_id
                    )
                    for d in made
                )
            )
        )
    return [r for r in rows if r is not None]


def _repeated(
    answer: EntityDecideOutput,
    identity: identity_app.EntityIdentity,
    entity: str,
    names: Sequence[str],
    repeat: store.DecisionRow,
) -> EntityDecideOutput:
    """A decision already in force: nothing to write, on a dry run or not."""
    view = cluster_view(identity.facts, identity.by_name, entity, names)
    answer.decision_id = repeat.decision_id
    answer.decision = decision_view(repeat)
    answer.cluster_before = answer.cluster_after = view
    answer.facts_no_longer_current_total = 0
    answer.rows_not_separated = 0
    answer.next = f"already in force as {repeat.decision_id}; nothing to record"
    return answer


async def _revoke(input: EntityDecideInput, entity: str, other: str, ch: Any) -> EntityDecideOutput:
    org, ns = input.org, input.namespace
    target = await _revoked_target(input, entity, other, ch)
    answer = EntityDecideOutput(dry_run=input.dry_run, decision_id=target.decision_id)
    if target.revoked_at is not None:
        answer.decision = decision_view(target)
        answer.next = f"already revoked on {target.revoked_at:%Y-%m-%d}; nothing to revoke"
        return answer
    revoked = target.decision()
    names = revoked.names()
    identity, answer.known = await _strict_identity(ch, org, ns, names)
    if identity.capped:
        answer.warnings.append("identity_capped")
    after = algebra.with_decisions(identity.facts, removed=revoked.decision_id)
    await _preview(answer, ch, input, names, identity, after)
    answer.decision = decision_view(target)
    if input.dry_run:
        answer.next = "nothing written; send dry_run: false to revoke it"
        return answer
    now = naive_utc_now_ms()
    rows = store.decision_rows(
        org=org,
        namespace=ns,
        decision_id=target.decision_id,
        kind=target.kind,
        entity=target.entity,
        other=target.other,
        keep=target.keep,
        reason=target.reason,
        actor=target.actor,
        source_class=target.source_class,
        decided_at=target.decided_at,
        version=max(time.time_ns(), target.version + 1),
        revoked_at=now,
        revoked_by=label_actor(),
        revoke_reason=input.reason.strip(),
    )
    await _commit(input, ch, rows, target.decision_id)
    answer.applied = True
    answer.decision = decision_view(_as_read(rows[0]))
    answer.next = f"revoked {target.decision_id}"
    return answer


async def _revoked_target(
    input: EntityDecideInput, entity: str, other: str, ch: Any
) -> store.DecisionRow:
    """The decision a revoke names: by id, or the one in force on those names (with
    `entity` alone, any naming it), else the latest revoked one."""
    org, ns = input.org, input.namespace
    if input.decision_id is not None:
        try:
            asked = str(uuid.UUID(input.decision_id))
        except ValueError:
            raise NotFoundError(f"no decision {input.decision_id} in this namespace") from None
        with sequential_reads():
            row = await _checked(store.decision_by_id(ch, org=org, namespace=ns, decision_id=asked))
        if row is None:
            raise NotFoundError(f"no decision {input.decision_id} in this namespace")
        return row
    names = (entity, other) if other else (entity,)
    made = await _checked(_made(ch, org, ns, names))
    if other:
        matching = [r for r in made if set(r.decision().names()) == {entity, other}]
    else:
        matching = [r for r in made if entity in r.decision().names()]
    in_force = [r for r in matching if r.revoked_at is None]
    if len(in_force) > 1:
        raise _blocked(
            in_force,
            "more than one decision in force names these; send decision_id",
            "ambiguous_decision",
        )
    if in_force:
        return in_force[0]
    if not matching:
        raise NotFoundError("no decision on these names")
    return max(matching, key=lambda r: (r.revoked_at or r.decided_at, r.version))


def _as_read(row: Mapping[str, Any]) -> store.DecisionRow:
    """A written decision row as a read gives it."""
    return store.DecisionRow(
        **{f.name: row[f.name] for f in fields(store.DecisionRow) if f.name in row}
    )


async def _commit(
    input: EntityDecideInput, ch: Any, rows: list[dict[str, Any]], made_id: str
) -> None:
    """The audit row, the identity key, the graph mark, then the rows: each fatal, so a
    decision a read on another replica could miss is never answered."""
    org, ns = input.org, input.namespace
    try:
        await audit.emit_strict(
            OP,
            org=org,
            namespace=ns,
            actor=label_actor(),
            subject={**audit.input_subject(input), "decision_id": made_id},
        )
    except Exception as e:  # a decision must not land without its record
        raise BackendUnavailableError(
            "the decision could not be recorded; nothing was decided, retry", operation=OP
        ) from e
    try:
        await namespace_write_marks.land_identity_key(org, ns, ch=ch)
        await graph_write_marks.record_write_now(org, ns)
        with statement_timeout(DECIDE_INSERT_S):
            await store.insert_decision_rows(ch, rows)
    except Exception as e:  # a retry writes the same decision: its id is deterministic
        raise BackendUnavailableError(
            "the decision may not be recorded; retry, which writes the same decision",
            operation=OP,
            outcome_unknown=True,
        ) from e


async def _preview(
    answer: EntityDecideOutput,
    ch: Any,
    input: EntityDecideInput,
    names: Sequence[str],
    identity: identity_app.EntityIdentity,
    after_facts: Facts,
) -> None:
    """The clusters before and after, then the counts in the time left: each one the
    slice ends before, or that fails, is null and named in `preview_incomplete`. The type
    conflict is read only when the decision joins its two names' clusters, and the rows
    not separated only when it separates them."""
    before, facts = identity.by_name, identity.facts
    after = clusters(after_facts, before)
    first = names[0]
    answer.cluster_before = cluster_view(facts, before, first, names)
    answer.cluster_after = cluster_view(after_facts, after, first, names)
    shown = list(
        dict.fromkeys(
            m.name for v in (answer.cluster_before, answer.cluster_after) for m in v.members
        )
    )
    spanned = sorted(
        {n for name in names for c in (before.get(name), after.get(name)) if c for n in c.names}
    )
    org, ns = input.org, input.namespace
    reads: dict[PreviewCount, Awaitable[Any]] = {
        "facts_by_name": store.link_counts(ch, org=org, namespace=ns, names=shown),
        "facts_no_longer_current": _no_longer_current(ch, org, ns, identity, spanned, after),
    }
    joined_before, joined_after = _joined(before, names), _joined(after, names)
    if joined_after and not joined_before:
        reads["type_conflict"] = _type_conflict(ch, input, names, identity)
    separates = joined_before and not joined_after
    if separates:
        reads["rows_not_separated"] = _residue(ch, org, ns, (names[0], names[1]))
    counted = await _counted(reads)
    links = counted.get("facts_by_name")
    if links is not None:
        answer.facts_by_name = {}
        for n in shown:
            triples, rows = links.get(n, (0, 0))
            answer.facts_by_name[n] = FactCounts(triples=triples, rows=rows)
    gone = counted.get("facts_no_longer_current")
    if gone is not None:
        answer.facts_no_longer_current = gone[:NO_LONGER_CURRENT_SHOWN]
        answer.facts_no_longer_current_total = len(gone)
    answer.type_conflict = counted.get("type_conflict")
    if answer.type_conflict:
        answer.warnings.append("type_conflict")
    answer.rows_not_separated = counted.get("rows_not_separated", None if separates else 0)
    answer.preview_incomplete = [name for name in reads if name not in counted]


def _joined(by_name: Mapping[str, Cluster], names: Sequence[str]) -> bool:
    """Whether a decision's two names read as one cluster in `by_name`."""
    cluster = by_name.get(names[0])
    return len(names) == 2 and cluster is not None and names[1] in cluster.names


async def _counted(reads: Mapping[PreviewCount, Awaitable[Any]]) -> dict[PreviewCount, Any]:
    """The answer of each read that ends within `PREVIEW_S` (scaled) without failing."""
    slice_s = PREVIEW_S * settings.latency_budget_multiplier
    with statement_timeout(slice_s):
        tasks = {name: asyncio.ensure_future(read) for name, read in reads.items()}
    done, pending = await asyncio.wait(tasks.values(), timeout=slice_s)
    for task in pending:
        task.cancel()
    out: dict[PreviewCount, Any] = {}
    for name, task in tasks.items():
        if task not in done:
            continue
        if (e := task.exception()) is not None:
            # A read that fails at every call (a statement error) must not pass for one
            # the slice cut.
            degradations.partial(OP, f"{name}_unread", e)
            log.warning("%s: preview count %s unread (%s)", OP, name, type(e).__name__)
            continue
        out[name] = task.result()
    return out


async def _no_longer_current(
    ch: Any,
    org: str,
    namespace: str,
    identity: identity_app.EntityIdentity,
    names: Sequence[str],
    after: Mapping[str, Cluster],
) -> list[NoLongerCurrent]:
    """The values of single-valued relations whose subject is one of `names` that
    `facts.list` serves as current before the decision and not after: its relations,
    read as it reads them (under its support test once that applies), less those naming
    a name hidden on that side, judged by its rule (`not_current_across_names`). Raises
    past the read's cap, so the count is named incomplete rather than answered short."""
    from server.identity.app.namespace_ontology import load_relation_cardinality

    supported = await graph_support.applies(org, namespace)
    parts, declared = await asyncio.gather(
        by_parts(
            lambda part: store.subject_facts(
                ch, org=org, namespace=namespace, names=part, supported=supported
            ),
            names,
        ),
        load_relation_cardinality(org, namespace),
    )
    if any(len(part) > store.SUBJECT_FACTS_CAP for part in parts):
        raise OverflowError(f"more than {store.SUBJECT_FACTS_CAP} relations name the clusters")
    single = [f for part in parts for f in part if is_single_valued_relation(f[1], declared)]
    before = identity.by_name
    # The objects the gather did not reach: their hidden state is the same on both sides.
    # Read strictly, so an unread far side names the count incomplete.
    far = await identity_app.hidden_among(
        identity, {f[2] for f in single if f[2] not in before}, op=OP, ch=ch, strict=True
    )

    def served(by_name: Mapping[str, Cluster]) -> list[tuple[str, str, str, datetime]]:
        def hidden(name: str) -> bool:
            cluster = by_name.get(name)
            return name in cluster.hidden if cluster else name in far

        return [f for f in single if not hidden(f[0]) and not hidden(f[2])]

    served_before = served(before)
    # The values `facts.list` serves as current before the decision.
    not_current = not_current_across_names(served_before, before)
    current = {f[:3] for f in served_before if f[:3] not in not_current}
    gone = [
        NoLongerCurrent(subject=s, relation=r, losing_value=o, winning_value=winner)
        for (s, r, o), (_, winner) in not_current_across_names(served(after), after).items()
        if (s, r, o) in current
    ]
    return sorted(gone, key=lambda f: (f.subject, f.relation, f.losing_value))


async def _type_conflict(
    ch: Any, input: EntityDecideInput, names: Sequence[str], identity: identity_app.EntityIdentity
) -> dict[str, list[str]] | None:
    """Each entity type of the two clusters a decision joins and the names of it, when
    both have a type and they differ; None otherwise. Raises when the read fails, so the
    count is named incomplete rather than read as types that agree."""
    types = await read_cluster_types(ch, input, names, identity)
    if len(types) < len(names) or len(set(types.values())) < 2:
        return None
    out: dict[str, list[str]] = {}
    for name, entity_type in types.items():
        out.setdefault(entity_type, []).append(name)
    return out


async def _residue(ch: Any, org: str, namespace: str, pair: tuple[str, str]) -> int:
    """The served rows a separation of `pair` cannot reach. Raises past the read's cap,
    so the count is named incomplete rather than answered short."""
    heads = await store.pair_residue_heads(ch, org=org, namespace=namespace, pair=pair)
    if len(heads) > store.RESIDUE_CAP:
        raise OverflowError(f"more than {store.RESIDUE_CAP} rows name the pair")
    # Judged on the decoded text, as the one-time pass judges a value (`entity_redecide`).
    return sum(
        1 for value, entities in heads if algebra.is_residue(claim_text(value), entities, pair)
    )
