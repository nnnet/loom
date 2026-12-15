"""`loom instance import`: a consolidation bundle into this deployment, by a reviewed plan.

The plan (`instance_plan`) is computed against the target as it is now and refused while it
has problems; `--apply` takes the digest the dry run printed and refuses a plan that has
changed since, or a different bundle. Each namespace the plan lands is one landing: an
`instance.import` audit row (`instance.import.merge` for a merge) naming its source before
its first row, and an `instance.import.done` row once its grants, memories, documents and
the source's deletion refusals are written. A rerun skips a finished landing whole, so
nothing the target's owners changed since comes back; an unfinished one resumes, writing
no memory key, document or setting the target holds in any state, and no grant the person
holds at that role or higher or was revoked from.

A created namespace receives its memories as a restore does (every column,
`source_class=imported`, the importing command as `actor`); a merged one through
`memory.bulk_set`, with its admission. Either receives only keys the target namespace
never held. Documents go through `knowledge.upsert` with their originals, so the
target's embedder embeds them; `memory.bulk_set` embeds a merged namespace's memories as
it writes them, and a created one's are queued for the embedding worker as they are
written. Every model call is made for the target org.
"""

from __future__ import annotations

import asyncio
import base64
import contextlib
import json
import logging
import time
import uuid
from collections import Counter
from collections.abc import AsyncIterable, AsyncIterator, Iterable, Mapping
from datetime import datetime, timedelta
from itertools import batched
from typing import TYPE_CHECKING, Any, NamedTuple

from server.cli.instance_bundle import (
    SECTIONS,
    Bundle,
    BundleError,
    TransferRefused,
)
from server.cli.instance_export import (
    PG_PAGE,
    REFUSAL_COLUMNS,
    revocations,
    revoked_among,
)
from server.cli.instance_plan import (
    NsDecision,
    Plan,
    TargetOrg,
    gate_fold,
    gate_keys,
    is_account,
    landed_row,
    legacy_name,
    plan,
    proposal_yaml,
    revoked_subject,
    takes_approval,
)
from server.core.ch_stream import stream_rows
from server.core.datetimes import (
    as_aware_utc,
    naive_utc_now_seconds,
    to_naive_utc,
    to_naive_utc_second,
    utc_now,
)
from server.core.grant_sql import LIVE_GRANT
from server.core.naming import is_anonymous_user
from server.core.principals import USER
from server.core.retention_stamps import FOREVER_DAYS
from server.core.shielded import in_thread
from server.identity.domain.instance_map import MapFile
from server.memory.domain.grounding import CITED
from server.memory.domain.memory_types import is_namespace_definition
from server.memory.domain.provenance import cli_actor
from server.memory.domain.trust import fold_principal, subject_of
from server.memory.store.rows import KeyInNamespace, key_in_namespace, parse_memory_value

if TYPE_CHECKING:
    from server.storage import retention_state

log = logging.getLogger(__name__)

LANDED = "instance.import"
MERGED = "instance.import.merge"  # a merge lands in the target's own namespace
DONE = "instance.import.done"
_BATCH = 500  # not a setting: rows per write call; each writer bounds its statements
# Bundle keys per held-key read, bound in parts one form field carries (`_held_keys`).
# Ceiling: a read filters on org and namespace, the head of loom.memory's sort key, and on
# the memory_key ngram index, which cannot rule out a granule for a key under three
# characters: a chunk holding one reads the whole namespace, so those keys share the
# first chunks.
_KEYS_PER_READ = 1000
_Ref = tuple[str, str, str]  # a source head: (source org, source namespace, memory id)
# Settings that name the source's own services or rows: cleared, the target's owners set
# them again.
_CLEARED: dict[str, Any] = {
    "rerank_endpoint": "",
    "classify_endpoint": "",
    "released_aliases": [],
    "budget_alert_inbox": "",
    "reminder_inbox": "",
}


def source_key(bundle: Bundle, org: str, name: str) -> str:
    return f"{bundle.manifest['source']['deployment_id']}/{org}/{name}"


def carried(bundle: Bundle) -> set[tuple[str, str]]:
    """The (org, namespace) pairs whose content the bundle holds. An account a
    `--namespace` export brought for its grants or ownership is a row only: its landing
    stays unfinished, so a later bundle that selects it brings its content."""
    return {(o, n) for o, names in bundle.manifest["content"].items() for n in names}


# Whom each email signs in as: the owner of every active row whose contact it is, the rows
# single sign-on (`login.resolve_identity_for_email`) and password login read.
SIGNS_IN = (
    "SELECT lower(contact_email) AS email, org, owner_email AS holder FROM loom.namespaces "
    "FINAL WHERE contact_email != '' AND active"
)


async def load_target(
    ch: Any, target_orgs: Iterable[str]
) -> tuple[dict[str, TargetOrg], dict[str, list[tuple[str, str]]]]:
    """Each target org's state the plan reads, and by lower-cased email the
    `(org, subject)` each signs in as on the deployment (`SIGNS_IN`)."""
    orgs = sorted(set(target_orgs))
    p = {"orgs": orgs, "events": [LANDED, MERGED, DONE]}
    rows = await ch.query_all(
        "SELECT org, namespace, kind, active, owner_email, password_hash != '' AS password_hash, "
        "released_aliases, created_at, join_policy, visibility, requires_approval "
        "FROM loom.namespaces FINAL WHERE org IN {orgs:Array(String)}",
        params=p,
    )
    grants = await ch.query_all(
        "SELECT DISTINCT org, subject FROM loom.namespace_grants FINAL "
        "WHERE org IN {orgs:Array(String)} AND " + LIVE_GRANT,
        params=p,
    )
    landings = await ch.query_all(
        "SELECT DISTINCT event_type, org, namespace AS name, "
        "JSONExtractString(subject, 'source') AS source, "
        "JSONExtractString(subject, 'created_at') AS created_at FROM loom.audit_log "
        "WHERE org IN {orgs:Array(String)} AND event_type IN {events:Array(String)}",
        params=p,
    )
    lowered = sorted({str(r["name"]).lower() for r in landings if r["event_type"] == LANDED})
    # By org, each live account handle, grant subject and owner.
    named: dict[str, set[str]] = {org: set() for org in orgs}
    for r in rows:
        if r["active"] and is_account(r):
            named[r["org"]].add(str(r["namespace"]))
        if r["active"] and r.get("owner_email"):
            named[r["org"]].add(str(r["owner_email"]))
    for g in grants:
        named[g["org"]].add(str(g["subject"]))
    # Who signs no one in on the target, as its sign-in reads it (`revocations`): a subject
    # revoked outright, in any case, and an address SCIM deactivated or whose account is
    # revoked. A map names none of them, as it names no deleted account.
    keys = sorted({n.lower() for ns in named.values() for n in ns} | set(lowered))
    barred = {str(r["subject"]) for r in await revocations(ch, keys)}
    gone = frozenset(barred & set(lowered))
    out: dict[str, TargetOrg] = {}
    for org in orgs:
        mine = [r for r in rows if r["org"] == org]
        # A deleted account signs no one in under any spelling the gate matches to it.
        deleted = {
            k
            for r in mine
            if not r["active"] and is_account(r)
            for k in gate_keys(str(r["namespace"]))
        }
        names: dict[str, Mapping[str, Any]] = {str(r["namespace"]): r for r in mine}
        for r in mine:  # a released alias still redirects to its account
            for alias in r.get("released_aliases") or []:
                names.setdefault(str(alias), {"kind": "alias", "active": False})

        def pairs(event: str, org: str = org) -> frozenset[tuple[str, str]]:
            return frozenset(
                (str(r["name"]), str(r["source"]))
                for r in landings
                if r["org"] == org and r["event_type"] == event
            )

        out[org] = TargetOrg(
            namespaces=names,
            subjects=frozenset(
                s for s in named[org] if gate_fold(s) not in deleted and s.lower() not in barred
            ),
            landed={
                (str(r["name"]), str(r["source"])): str(r["created_at"])
                for r in landings
                if r["org"] == org and r["event_type"] == LANDED
            },
            merged=pairs(MERGED),
            done=pairs(DONE),
            revoked=gone,
        )
    signs_in: dict[str, list[tuple[str, str]]] = {}
    async for r in stream_rows(ch, SIGNS_IN, {}):
        signs_in.setdefault(str(r["email"]), []).append((str(r["org"]), str(r["holder"])))
    return out, signs_in


def build_plan(
    bundle: Bundle,
    rules: MapFile,
    targets: Mapping[str, TargetOrg],
    signs_in: Mapping[str, list[tuple[str, str]]],
) -> Plan:
    rows = list(bundle.records("namespaces"))
    named: dict[str, dict[str, dict[str, set[str]]]] = {}

    def add(row: Any, kind: str, subject: Any) -> None:
        by_ns = named.setdefault(str(row["org"]), {}).setdefault(str(row["namespace"]), {})
        by_ns.setdefault(kind, set()).add(str(subject))

    for g in bundle.records("grants"):
        add(g, "grant", g["subject"])
    for r in rows:
        if not is_account(r) and r.get("owner_email"):
            add(r, "owner", r["owner_email"])
    for m in bundle.records("memories"):  # an end user's rows follow their decision
        if not is_anonymous_user(str(m.get("user_id") or "")):
            add(m, "user", f"{USER}{m['user_id']}")
        for col in ("verified_by", "locked_by"):  # they land under the mapped subject (`_row`)
            if who := subject_of(str(m.get(col) or "")):
                add(m, "actor", who)
    for table, c in _CARRIED.items():  # so do the settings' writers (`_carry`)
        for r in bundle.records(table):
            for col in c.writers:
                if who := subject_of(str(r.get(col) or "")):
                    add(r, "actor", who)
    # An end user's deletion refusals follow their decision too, which an erased user may
    # have nothing else left of: a user erasure's reach the whole org, so they are named
    # under no namespace ('').
    for r in bundle.records("memory_refusals"):
        org_wide = r["scope_kind"] == "user_id"
        user = str(r["scope_value" if org_wide else "user_id"])
        if r["scope_kind"] != "namespace" and not is_anonymous_user(user):
            where = {"org": r["org"], "namespace": "" if org_wide else r["scope_value"]}
            add(where, "user", f"{USER}{user}")
    return plan(
        bundle=bundle.digest,
        source=bundle.manifest["source"]["deployment_id"],
        rules=rules,
        namespace_rows=rows,
        selected=bundle.manifest["namespaces"],
        subjects_by_namespace=named,
        revoked=_revoked(bundle),
        targets=targets,
        signs_in=signs_in,
    )


def _revoked(bundle: Bundle) -> set[str]:
    return {str(r["subject"]).lower() for r in bundle.records("revoked")}


async def _name_problems(
    ch: Any, bundle: Bundle, p: Plan, targets: Mapping[str, TargetOrg]
) -> None:
    """`check`'s created names the target holds no row of: one in use there, as the apply
    tests it (`directory().in_use`), or an account handle that holds access there or that
    the target revoked outright, is a problem with another name proposed (`legacy_name`)."""
    from fastapi import HTTPException

    from server.auth.directory import directory
    from server.auth.self_signup import refuse_empowered

    # A name the target holds is this import's own row (else the plan refused it).
    fresh = [
        d
        for d in p.namespaces
        if d.action == "create"
        and d.target not in targets[d.target_org].namespaces
        and (d.target, source_key(bundle, d.source_org, d.source)) not in targets[d.target_org].done
    ]
    # One the source revoked lands with no way to sign in, whatever the target revoked.
    revoked = _revoked(bundle)
    lowered = sorted(
        {d.target.lower() for d in fresh if d.account and d.source.lower() not in revoked}
    )
    gone = {str(r["subject"]) for r in await revoked_among(ch, lowered)}
    for d in fresh:
        if await directory().in_use(d.target_org, d.target, ch=ch):
            why = (
                "is in use on the target with no namespace row (it holds data, or a "
                "grant, a source, an erasure or a setting names it)"
            )
        elif not d.account:
            continue
        elif d.source.lower() not in revoked and d.target.lower() in gone:
            why = "is revoked on the target, in every org: no token for it would sign in"
        else:
            try:
                await refuse_empowered(ch, d.target_org, d.target.lower())
                continue
            except HTTPException:
                why = (
                    "already holds access on the target (a grant, a namespace, a token, a task "
                    "or a setting names it)"
                )
        key = f"{d.source_org}/{d.source}"
        proposed = legacy_name(d.target, account=d.account)
        if d.account:
            p.problems.append(f"{d.source_org}: account {d.source!r}: {d.target!r} {why}")
            p.proposals.setdefault("subjects", {})[key] = {"claim": proposed}
        else:
            p.problems.append(f"{d.source_org}: namespace {d.source!r}: {d.target!r} {why}")
            p.proposals.setdefault("namespaces", {})[key] = {"rename": proposed}


async def check(ch: Any, bundle: Bundle, p: Plan, targets: Mapping[str, TargetOrg]) -> None:
    """What the plan cannot see without reading the target: a created name in use there
    with no namespace row, an account handle that already holds access there (a setting
    such as `LOOM_PLATFORM_ADMINS` names it, or it holds a grant, a namespace, a token or
    a task, as self-signup refuses it) or that the target revoked outright, so no token
    for it would sign in (`_name_problems`), a refusal this deployment cannot compile, a
    created namespace whose refusals would pass the scope's RE2 instruction cap, a memory
    the target cannot store or a merge would lose the expiry action of
    (`_landing_problem`), a document whose address the Postgres authority cannot store,
    an original missing from the bundle or changed since the export, a document past the
    chunks one source may hold, under the Postgres authority more live memories or
    documents than a target org's limit leaves room for, or, on a ClickHouse-only
    deployment, created namespaces whose own retention would render a table's TTL past
    max_query_size (`_retention_problems`). Each is added as a problem."""
    from pydantic import ValidationError as ModelError

    from server.core import org_quota
    from server.core.errors import ValidationError
    from server.memory.app.blacklist_guard import (
        REGEX_PROGRAM_PER_SCOPE,
        compile_regex,
        scope_program,
    )

    await _name_problems(ch, bundle, p, targets)
    regexes = [b for b in bundle.records("blacklist") if b["pattern_type"] == "regex"]
    todo: dict[tuple[str, str], NsDecision] = {}
    for d in p.namespaces:
        key = source_key(bundle, d.source_org, d.source)
        if d.action == "skip" or (d.target, key) in targets[d.target_org].done:
            continue
        todo[(d.source_org, d.source)] = d
        reach = [b for b in regexes if _reaches(b, d)]
        # A merge stores none; a created namespace holds those an earlier run stored.
        stored = await _stored(ch, [_pattern_id(b, d) for b in reach if d.action == "create"])
        size = 0
        for b in reach:
            try:
                program = compile_regex(b["pattern"]).programsize
            except ValidationError as e:
                p.problems.append(
                    f"{d.source_org}/{d.source}: the source's refusal {b['pattern']!r} does not "
                    f"compile on the target ({e}): remove it on the source and export again"
                )
                continue
            if d.action == "create" and _pattern_id(b, d) not in stored:
                size += program
        if size and size + await scope_program("namespace", d.target_org, d.target) > (
            REGEX_PROGRAM_PER_SCOPE
        ):
            p.problems.append(
                f"{d.source_org}/{d.source}: the source's regex refusals that reach it would "
                f"pass {REGEX_PROGRAM_PER_SCOPE} RE2 instructions on {d.target_org}/{d.target}: "
                "remove some on the source and export again"
            )
    # The apply stops at a row the target refuses, at every run: named here instead.
    run = _Run(ch, bundle, p, targets)
    # (target org, unit) → the live rows the apply writes there, each counted as new: a
    # merged row over a live key too, so the count may refuse one the limit would take.
    landing: Counter[tuple[str, str]] = Counter()
    async for m in bundle.arecords("memories"):
        if (into := todo.get((m["org"], m["namespace"]))) is None:
            continue
        try:
            row = _row(run, into, m)
            if _lands(into, row, run.now):
                landing[(into.target_org, org_quota.MEMORIES)] += 1
            if row is not None and (why := await _landing_problem(into, row, run.now)):
                p.problems.append(
                    f"{into.source_org}/{into.source} memory {m['memory_key']!r}: {why}"
                )
        except (ModelError, ValidationError) as e:
            err = e.errors()[0] if isinstance(e, ModelError) else None
            why = f"{'.'.join(map(str, err['loc']))}: {err['msg']}" if err else str(e)
            p.problems.append(
                f"{into.source_org}/{into.source} memory {m.get('memory_key')!r}: the target "
                f"refuses it ({why}): change it on the source and export again"
            )
    await _document_problems(bundle, todo, p, landing)
    await _quota_problems(p, landing)
    await _retention_problems(ch, bundle, p, todo, targets)


async def _document_problems(
    bundle: Bundle,
    todo: Mapping[tuple[str, str], NsDecision],
    p: Plan,
    landing: Counter[tuple[str, str]],
) -> None:
    """`check`'s documents: an address or a size the target refuses, an original missing
    from the bundle or changed since the export; each live one counted in `landing`."""
    from server.core import org_quota
    from server.core.errors import ValidationError
    from server.knowledge.app.writes import chunk_text
    from server.knowledge.store.documents import check_storable

    async for doc in bundle.arecords("documents"):
        if (into := todo.get((doc["org"], doc["namespace"]))) is None:
            continue
        if doc.get("superseded_at") is None:
            landing[(into.target_org, org_quota.DOCUMENTS)] += 1
        try:  # under the Postgres authority, an address it cannot store
            check_storable([{**doc, "org": into.target_org, "namespace": into.target}])
            # The apply chunks and embeds it again, under this deployment's chunk cap.
            chunk_text(str(doc.get("content") or ""))
        except ValidationError as e:
            p.problems.append(
                f"{doc['org']}/{doc['namespace']} document {doc['source_uri']!r}: the target "
                f"refuses it ({e}): change it on the source and export again"
            )
        sha = doc.get("blob_path")
        if sha and not doc.get("blob_erased_at"):
            try:
                await in_thread(bundle.original, str(sha))  # a read and a hash
            except BundleError as e:
                p.problems.append(
                    f"{doc['org']}/{doc['namespace']} document {doc['source_uri']!r}: {e}: "
                    "copy the whole bundle"
                )


async def _quota_problems(p: Plan, landing: Counter[tuple[str, str]]) -> None:
    """A target org the import would take past its memories or documents limit, by the
    org's count under the Postgres authority. An org not counted yet is not checked, as
    its commits are not, and a ClickHouse-only deployment checks none."""
    from server.core import org_quota

    for (org, unit), n in sorted(landing.items()):
        room = await org_quota.room(org, unit, read=True)
        if room is not None and n > room:
            p.problems.append(
                f"{org}: the import writes {n} live {unit}, past the {max(room, 0)} the org's "
                "limit leaves: a platform admin raises it (/v1/admin/tenant_quota.set) first"
            )


async def _retention_problems(
    ch: Any,
    bundle: Bundle,
    p: Plan,
    todo: Mapping[tuple[str, str], NsDecision],
    targets: Mapping[str, TargetOrg],
) -> None:
    """On a ClickHouse-only deployment, the created namespaces whose own retention_days
    and warm_days would render a table's TTL past the target's max_query_size, as
    `namespace.register` refuses them. A row an earlier run wrote was admitted then.
    Under the Postgres authority the clauses read each row's stamps: their size does
    not grow with the namespaces."""
    from server.storage import retention_admission, retention_state

    if retention_state.stamped_clauses():
        return
    created = {
        source: d
        for source, d in todo.items()
        if d.action == "create" and d.target not in targets[d.target_org].namespaces
    }
    values = []
    async for row in bundle.arecords("namespaces"):
        if (d := created.get((row["org"], row["namespace"]))) is None:
            continue
        days, warm, _ = await _own_retention(ch, row)
        if days or warm:
            values.append(
                {
                    "org": d.target_org,
                    "namespace": d.target,
                    "retention_days": days,
                    "warm_days": warm,
                }
            )
    if not values or not (past := await retention_admission.named_overflow(ch, values)):
        return
    p.problems.append(
        f"{len(values)} created namespaces with their own retention_days or warm_days would "
        f"render the TTL of {past.table} past the target's max_query_size ({past.limit} "
        "bytes): raise max_query_size, or clear on the source the values its namespaces no "
        "longer need and export again (a cleared value that lengthened leaves that "
        "namespace's rows to the table's shorter default), then plan again"
    )


async def _own_retention(ch: Any, row: Mapping[str, Any]) -> tuple[int, int, bool]:
    """A created namespace's own retention_days and warm_days as it lands, and whether
    its warm_days was cleared: a target where no managed table has the warm volume, as
    on ClickHouse Cloud, could not apply it. A warm tier only moves rows between disks,
    so clearing it deletes nothing."""
    from server.settings import settings
    from server.storage.retention_overrides import warm_volume_tables

    days, warm = int(row.get("retention_days") or 0), int(row.get("warm_days") or 0)
    if warm and not await warm_volume_tables(ch, settings):
        return days, 0, True
    return days, warm, False


async def _landing_problem(d: NsDecision, row: Any, now: datetime) -> str | None:
    """Build source row `row` as the apply writes it into `d`'s namespace, raising where the
    target refuses it; returns what a merge would lose of it, else None."""
    from server.core.errors import ValidationError
    from server.memory.api.models_bulk import _BulkSetEntry
    from server.memory.app import snapshot_rows as snap
    from server.memory.app.expiry import DEFAULT_ACTION, effective_action
    from server.memory.app.sensitivity_level import decoded_text, resolve_level
    from server.memory.domain.sensitive_retention import sensitive_retention
    from server.settings import settings

    if d.action == "merge":
        if not _live(row, now):
            return None  # left out
        # The entry holds the parsed value: a text no read parses is refused first.
        snap.refuse_unreadable_value(row.value, memory_id=row.memory_id, memory_key=row.memory_key)
        _BulkSetEntry.model_validate(entry := _bulk_entry(row))
        # memory.bulk_set takes no expiry action. It gives the row the target's action
        # for the sensitivity level it grades the row at: a source action other than
        # deletion would be lost.
        if row.expires_at is not None and (mine := effective_action(row)) != DEFAULT_ACTION:
            text = await decoded_text(json.dumps(entry["value"]))
            _, theirs, _ = sensitive_retention(
                sensitivity=await resolve_level(row.sensitivity, text),
                expires_at=row.expires_at,
                on_expire="",
                now=now,
                settings=settings,
            )
            if (theirs or DEFAULT_ACTION) != mine:
                return (
                    f"a merge expires it by {theirs or DEFAULT_ACTION!r}, not its own {mine!r} "
                    "(memory.bulk_set takes no expiry action): land the namespace as a "
                    "created one, which keeps it"
                )
        # As memory.bulk_set measures it, which refuses the whole call.
        if (
            entry["char_limit"] is not None
            and len(json.dumps(entry["value"])) > entry["char_limit"]
        ):
            raise ValidationError(f"its value is longer than its char_limit {entry['char_limit']}")
    # Checked as a restore row: the columns a merge writes are among its columns.
    snap.checked_rows(
        snap.restore_rows(
            [row],
            org=d.target_org,
            target_namespace=d.target,
            rebind_agent=None,
            version_base=1,
            actor="",
        )
    )
    return None


def _reaches(b: Mapping[str, Any], d: NsDecision) -> bool:
    """Whether a source refusal applies to the source namespace of `d`."""
    return b["org"] == "*" or (b["org"] == d.source_org and b["namespace"] in ("*", d.source))


def _pattern_id(b: Mapping[str, Any], d: NsDecision) -> str:
    """A source refusal's id on the namespace `d` creates: one per pattern and landing, so
    a pattern the target's owners removed is not added back."""
    return str(uuid.uuid5(uuid.UUID(str(b["pattern_id"])), f"{d.target_org}/{d.target}"))


async def _stored(ch: Any, ids: list[str]) -> set[str]:
    """Those of `ids` the target's blacklist holds, removed ones included."""
    from server.core.ch_params import chunks

    sql = (
        "SELECT DISTINCT toString(pattern_id) AS id FROM loom.blacklist "
        "WHERE pattern_id IN {ids:Array(UUID)}"
    )
    return {
        str(r["id"]) for part in chunks(ids) for r in await ch.query_all(sql, params={"ids": part})
    }


def merge_patterns(patterns: Iterable[Mapping[str, Any]], d: NsDecision) -> list[Any]:
    """The source refusals that reach a merged namespace, for the guard's `match_value`: a
    merge applies them to the rows it brings and stores none, since the target namespace
    is not the source's to refuse for."""
    from server.memory.app.blacklist_guard import BlacklistPattern, compile_regex

    return [
        BlacklistPattern(
            pattern_id=str(b["pattern_id"]),
            org=str(b["org"]),
            namespace=str(b["namespace"]),
            pattern=str(b["pattern"]),
            pattern_type=str(b["pattern_type"]),
            scope=str(b.get("scope") or ""),
            reason=str(b.get("reason") or ""),
            compiled=compile_regex(b["pattern"]) if b["pattern_type"] == "regex" else None,
        )
        for b in patterns
        if _reaches(b, d)
    ]


async def _typed(run: _Run, table: str, rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Bundle rows (JSON values) as the typed insert takes them: the columns this
    deployment's table has, read once a run, each DateTime read back from its ISO text."""
    from server.core import ch_names

    if (types := run.types.get(table)) is None:
        cols = await run.ch.query_all(
            "SELECT name, type FROM system.columns WHERE database = {db:String} "
            "AND table = {t:String} AND default_kind NOT IN ('MATERIALIZED', 'ALIAS')",
            params={"db": ch_names.database(), "t": table},
        )
        types = run.types[table] = {str(r["name"]): str(r["type"]) for r in cols}
    out = []
    for r in rows:
        row = {}
        for c, t in types.items():
            if c in r:
                v = r[c]
                row[c] = datetime.fromisoformat(v) if "DateTime" in t and isinstance(v, str) else v
        out.append(row)
    return out


# The owner a landed namespace takes when no one of the bundle lands to own it, whoever
# runs the import (an operator's CLI, the transfer worker): `_replanned` and the plan tell
# such a row by it.
IMPORT_OWNER = cli_actor("instance")


class _Run:
    """One run of the import: the plan, the bundle and, for the apply's receipt, what was
    written. The dry run's row checks build one too (`check`)."""

    def __init__(self, ch: Any, bundle: Bundle, p: Plan, targets: Mapping[str, TargetOrg]) -> None:
        from server.memory.app.provenance import writer_actor

        self.ch = ch
        self.bundle = bundle
        self.plan = p
        self.targets = targets
        self.actor = writer_actor()
        self.subjects = p.subject_map()
        self.version = time.time_ns()
        self.now = naive_utc_now_seconds()
        self.revoked = _revoked(bundle)
        self.digests = {"bundle": bundle.digest, "plan": p.digest}
        self.counts: dict[str, dict[str, int]] = {}
        self.by_source: dict[tuple[str, str], NsDecision] = {}  # the landings this run writes
        self.types: dict[str, dict[str, str]] = {}  # table → column → type (`_typed`)
        # Per merge: the source refusals. Per target namespace: its rows of the bundle's
        # keys, each with whether it is a namespace definition, and under newest_wins each
        # (user, key) a same-key write retires a row of, None for any user.
        self.refusals: dict[tuple[str, str], list[Any]] = {}
        self.held: dict[tuple[str, str], dict[KeyInNamespace, bool]] = {}
        self.reach: dict[tuple[str, str], set[tuple[str | None, str]]] = {}
        self.org_days: dict[str, int] = {}  # each target org's default retention, once read

    def next_version(self) -> int:
        self.version += 1
        return self.version

    def key(self, org: str, name: str) -> str:
        return source_key(self.bundle, org, name)

    def count(self, d: NsDecision, what: str, n: int = 1) -> None:
        per = self.counts.setdefault(f"{d.target_org}/{d.target}", {})
        per[what] = per.get(what, 0) + n

    def subject(self, org: str, s: str) -> str | None:
        """The target subject of source subject `s`; None when dropped or never planned."""
        return self.subjects.get((org, s))

    def user_id(self, org: str, u: str) -> str | None:
        """A row's user as the plan decided `user:<id>`; None when dropped."""
        if is_anonymous_user(u):
            return u
        t = self.subject(org, f"{USER}{u}")
        return None if t is None else t.removeprefix(USER)

    async def audit(
        self, event: str, org: str, namespace: str, source: str, created_at: str = ""
    ) -> None:
        from server.observability import audit

        subject = {"source": source, **self.digests}
        if created_at:
            subject["created_at"] = created_at
        await audit.emit_strict(
            event_type=event, org=org, namespace=namespace, actor=self.actor, subject=subject
        )


def _identity() -> Any:
    from server.auth.authz import identity_write

    return identity_write()


def _for(d: NsDecision) -> Any:
    """Model calls (embedding, extraction) made for the target namespace's org."""
    from server.llm import customer

    return customer.for_org(d.target_org, namespace=d.target)


async def _land(run: _Run, d: NsDecision, row: dict[str, Any]) -> int:
    """Record the landing, then, for a created namespace, write its row, or narrow the
    row an earlier run wrote as the plan now asks (`_replanned`). Its settings are the
    source's, less the ones naming the source's services; an account keeps its password
    hash and email (claimable) unless the source revoked it. Its own retention passes
    `namespace.register`'s admission (`_retention`). Returns the created namespace's
    retention_days, 0 for a merge, which keeps the target's row."""
    from fastapi import HTTPException

    from server.auth.directory import directory
    from server.auth.grant_claims import account_change
    from server.auth.jit import JIT_TAG
    from server.auth.self_signup import refuse_empowered
    from server.core import grant_cache
    from server.identity.store import namespaces as namespaces_repo

    key = run.key(d.source_org, d.source)
    target = run.targets[d.target_org]
    if d.action == "merge":
        if (d.target, key) not in target.merged:
            await run.audit(MERGED, d.target_org, d.target, key)
        return 0
    recorded = target.landed.get((d.target, key))
    in_use = TransferRefused(f"{d.target_org}/{d.target} is in use on the target: plan again")
    async with account_change(d.target_org, d.target):
        existing = await namespaces_repo.fetch_row(d.target_org, d.target, ch=run.ch)
        if existing is not None:
            # An earlier run's row, or a name someone took since its audit row: the plan's test.
            if not landed_row(existing, recorded):
                raise in_use
            if change := _replanned(run, d, existing, row):
                # ReplacingMergeTree(updated_at): later than the row it replaces, whatever
                # this host's clock says or who wrote that row since the run began.
                after = to_naive_utc_second(existing["updated_at"]) + timedelta(seconds=1)
                at = max(naive_utc_now_seconds(), after)
                with _identity():
                    await run.ch.insert(
                        "loom.namespaces", [{**existing, **change, "updated_at": at}]
                    )
                await grant_cache.changed(d.target_org)
            return int(existing.get("retention_days") or 0)
        if await directory().in_use(d.target_org, d.target, ch=run.ch):
            raise in_use
        if d.account:
            try:
                await refuse_empowered(run.ch, d.target_org, d.target.lower())
            except HTTPException:
                raise TransferRefused(
                    f"{d.target_org}/{d.target} holds access on the target: plan again"
                ) from None
        if recorded is None:
            # The row's created_at tells a later plan this landing's row from one a name
            # registered since has, whichever bundle it reads.
            recorded = str(row["created_at"])
            await run.audit(LANDED, d.target_org, d.target, key, created_at=recorded)
        owner = d.target if d.account else (run.subject(d.source_org, row["owner_email"]) or "")
        new = {**row, **_CLEARED, "org": d.target_org, "namespace": d.target}
        new.update(owner_email=owner or IMPORT_OWNER, updated_at=run.now, created_at=recorded)
        # Single sign-on here never finishes the source's provisioning of it: that would
        # give back an owner grant the source revoked, since revoked grants do not move.
        new["tags"] = [t for t in new.get("tags") or [] if t != JIT_TAG]
        if takes_approval(d, None):
            new["join_policy"] = "approval"
        if not d.account or d.source.lower() in run.revoked:
            # Only an account the source did not revoke keeps a hash and an email: another
            # row's email would name its owner, and a revoked one's would sign someone in.
            new.update(password_hash="", contact_email="")
        new.update(await _retention(run, d, row))
        await _insert_admitted(run, d, new)
    await grant_cache.changed(d.target_org)
    run.count(d, "namespace")
    return int(new["retention_days"])


async def _insert_admitted(run: _Run, d: NsDecision, new: dict[str, Any]) -> None:
    """Write a created namespace's row under `namespace.register`'s retention admission:
    on a ClickHouse-only deployment, under the claim that keeps two writers from each
    fitting a value both together would push past max_query_size."""
    from server.core.errors import PreconditionFailedError
    from server.identity.app.namespace import retention_admitted

    try:
        async with retention_admitted(new, None, False, run.ch):
            with _identity():
                await run.ch.insert("loom.namespaces", await _typed(run, "namespaces", [new]))
    except PreconditionFailedError as e:
        raise TransferRefused(f"{d.target_org}/{d.target}: {e}: plan again") from None


async def _retention(run: _Run, d: NsDecision, row: Mapping[str, Any]) -> dict[str, Any]:
    """A created namespace's own retention. Its change times are the landing's time,
    judged against the target as `namespace.register` judges them: the source's were
    judged against its own defaults. Nothing lengthened: under the Postgres authority a
    namespace's retention reaches no table the import writes, so no row needs a hold, and
    on a ClickHouse-only deployment nothing reads that time."""
    from server.identity.app.namespace import retention_change
    from server.identity.store import retention as retention_repo
    from server.settings import settings
    from server.storage import retention_state
    from server.storage.retention_overrides import lowers_retention

    days, warm, cleared = await _own_retention(run.ch, row)
    if cleared:
        run.count(d, "warm_days_cleared")
    lowers = False
    if days:
        org = d.target_org
        # Org defaults exist only under the Postgres authority (`org.set_retention`).
        if retention_state.stamped_clauses() and org not in run.org_days:
            run.org_days[org] = (await retention_repo.org_days([org], ch=run.ch)).get(org, 0)
        lowers = lowers_retention(settings, 0, days, run.org_days.get(org, 0))
    times = retention_change(None, (days, warm), run.now, lowered=lowers, lengthened=False)
    return {"retention_days": days, "warm_days": warm, **times}


def _replanned(
    run: _Run, d: NsDecision, existing: Mapping[str, Any], row: Mapping[str, Any]
) -> dict[str, Any]:
    """What the row an earlier run of an unfinished landing wrote takes from the plan
    since: self-join by approval where it is open and the target org now serves others,
    and the owner the map now names in place of the import's. Nothing else: the target's
    admins may have changed the row since, and no decision opens it."""
    change: dict[str, Any] = {}
    if takes_approval(d, existing):
        change["join_policy"] = "approval"
    if (
        not d.account
        and existing.get("owner_email") == IMPORT_OWNER
        and (owner := run.subject(d.source_org, row["owner_email"]))
    ):
        change["owner_email"] = owner
    return change


class _Carried(NamedTuple):
    """How `_carry` lands one table of a created namespace's own rows."""

    key: str  # what the target is checked by
    writers: tuple[str, ...] = ()  # who wrote a row, mapped as the plan maps it (`_actor`)
    # any row the target holds leaves the namespace's rows out: a guide's highest revision
    # is the guide
    whole: bool = False
    folded: bool = False  # writers stored case-folded, as a user erasure matches them


_CARRIED = {
    "namespace_types": _Carried("memory_type"),
    "namespace_policies": _Carried("policy_id", ("created_by",)),
    "namespace_guides": _Carried("revision", ("updated_by",), whole=True),
    "entity_decisions": _Carried("decision_id", ("actor", "revoked_by"), folded=True),
}


async def _carry(run: _Run, d: NsDecision) -> None:
    """A created namespace's per-type settings, policies, guide revisions and identity
    decisions: a merged one keeps the target's. A row the target holds under the same key,
    in any state, is left as it is, and a namespace that holds any guide revision takes
    none: a run writes them all in one insert, so one held is that insert's or its owners'
    guide. A resumed run never writes back what they changed."""
    for table, c in _CARRIED.items():
        have = await run.ch.query_all(
            f"SELECT DISTINCT toString({c.key}) AS k FROM loom.{table} "
            "WHERE org = {org:String} AND namespace = {ns:String}",
            params={"org": d.target_org, "ns": d.target},
        )
        held = {str(r["k"]) for r in have}
        if held and c.whole:
            continue
        rows = [
            {**t, "org": d.target_org, "namespace": d.target}
            for t in run.bundle.records(table)
            if (t["org"], t["namespace"]) == (d.source_org, d.source) and str(t[c.key]) not in held
        ]
        for r in rows:
            for col in c.writers:
                actor = _actor(run, d.source_org, r[col])
                r[col] = fold_principal(actor) if c.folded else actor
        if rows:
            await run.ch.insert(
                f"loom.{table}",
                await _typed(run, table, rows),
                settings={"async_insert": 0, "wait_for_async_insert": 1},
            )
            run.count(d, table, len(rows))


async def _blacklist(run: _Run, d: NsDecision, patterns: list[dict[str, Any]]) -> None:
    """The source's refusals that reach a created namespace's source (its own, its org's
    and the deployment-wide ones), each narrowed to the namespace it lands on: the
    target's other namespaces are not the source's to refuse for."""
    from server.memory.api.models_blacklist import BlacklistAddInput
    from server.memory.app import blacklist

    reach = [b for b in patterns if _reaches(b, d)]
    present = await _stored(run.ch, [_pattern_id(b, d) for b in reach])
    for b in reach:
        pid = _pattern_id(b, d)
        if pid in present:
            continue
        await blacklist.add(
            BlacklistAddInput.model_validate(
                {
                    "org": d.target_org,
                    "namespace": d.target,
                    "pattern": b["pattern"],
                    "pattern_type": b["pattern_type"],
                    "scope": "namespace",
                    "reason": b.get("reason") or "",
                    "created_by": run.actor,
                }
            ),
            pid,
        )
        run.count(d, "refusals")


async def _grants(run: _Run) -> None:
    """Each live source grant under its mapped subject, by the import, on a created
    namespace and on a merged one that carries its grants, as "Grants" in
    docs/operations/consolidation.md says: written as `grants.create` writes one, with
    the person matched as the gate matches them (`gate_fold`). Its version is above the
    row's as read and as this run last wrote it, so a change made since the run began
    does not outrank it, while one made after the read does."""
    from server.auth.aliases import canonical_subject, spellings, verified_spellings
    from server.identity.store import grants as grants_repo
    from server.operations.base import grant_rank

    held = await run.ch.query_all(
        "SELECT org, namespace, subject, role, pending_role, pending_since, version, "
        f"revoked_at IS NOT NULL AS revoked, ({LIVE_GRANT}) AS live "
        "FROM loom.namespace_grants FINAL WHERE org IN {orgs:Array(String)}",
        params={"orgs": sorted({d.target_org for d in run.by_source.values()})},
    )
    have: dict[tuple[str, str, str], str] = {}  # "" when revoked, else the highest live role
    asked: dict[tuple[str, str, str], tuple[str, Any]] = {}  # by the row's own subject
    read: dict[tuple[str, str, str], int] = {}  # each row's last version, by its own subject
    for r in held:
        row_key = (str(r["org"]), str(r["namespace"]), str(r["subject"]))
        read[row_key] = int(r["version"])
        if r["live"] and r["pending_role"]:
            asked[row_key] = (str(r["pending_role"]), r["pending_since"])
        k = (str(r["org"]), str(r["namespace"]), gate_fold(str(r["subject"])))
        if r["revoked"] or have.get(k) == "":
            have[k] = ""
        elif r["live"] and (k not in have or grant_rank(str(r["role"])) > grant_rank(have[k])):
            have[k] = str(r["role"])
    spelled: dict[tuple[str, str], tuple[str, set[str], set[str]]] = {}
    rows = []
    async for g in run.bundle.arecords("grants"):
        d = run.by_source.get((g["org"], g["namespace"]))
        subject = run.subject(g["org"], g["subject"])
        if d is None or subject is None or (d.action == "merge" and not d.grants):
            continue
        if revoked_subject(run.revoked, g["org"], g["subject"]):
            run.count(d, "grants_of_revoked")
            continue
        if (d.target_org, subject) not in spelled:
            stored = await canonical_subject(d.target_org, subject)
            verified = await verified_spellings(d.target_org, subject)
            every = await spellings(d.target_org, subject)
            spelled[(d.target_org, subject)] = (
                stored,
                {k for n in (stored, *verified) for k in gate_keys(n)},
                {k for n in (stored, *every) for k in gate_keys(n)},
            )
        stored, admits, reaches = spelled[(d.target_org, subject)]
        if any(have.get((d.target_org, d.target, n)) == "" for n in reaches):
            run.count(d, "grants_revoked_on_target")
            continue
        held_roles = [have.get((d.target_org, d.target, n)) for n in admits]
        if any(r and grant_rank(r) >= grant_rank(g["role"]) for r in held_roles):
            continue
        have[(d.target_org, d.target, gate_fold(stored))] = str(g["role"])
        row = (d.target_org, d.target, stored)
        pending, since = asked.get(row, (None, None))
        if pending is not None and grant_rank(g["role"]) >= grant_rank(pending):
            pending, since = None, None
        # A later grant to the row has a higher role: it must outrank this one.
        read[row] = version = max(run.next_version(), read.get(row, -1) + 1)
        rows.append(
            {
                "org": d.target_org,
                "namespace": d.target,
                "subject": stored,
                "role": g["role"],
                "granted_at": run.now,
                "granted_by": run.actor,
                "revoked_at": None,
                "version": version,
                "status": "active",
                "pending_role": pending,
                "pending_since": since,
            }
        )
        run.count(d, "grants")
    # One statement per target org, in order: an org's watermark move that raises stops
    # the run before the next org's rows, which the rerun then writes and announces.
    with _identity():
        for org in sorted({r["org"] for r in rows}):
            await grants_repo.insert_rows([r for r in rows if r["org"] == org], ch=run.ch)


async def _links(run: _Run) -> None:
    """Under `sso_same_issuer`, each landed account's single sign-on links, but a revoked
    account's; a link the target holds in any state is the target's."""
    held_links = await run.ch.query_all(
        "SELECT DISTINCT email, org, namespace FROM loom.sso_links "
        "WHERE org IN {orgs:Array(String)}",
        params={"orgs": sorted({d.target_org for d in run.by_source.values()})},
    )
    linked = {(r["email"], r["org"], r["namespace"]) for r in held_links}
    links = []
    for link in run.bundle.records("sso_links"):
        d = run.by_source.get((link["org"], link["namespace"]))
        if (
            d is None
            or not d.account
            or d.source.lower() in run.revoked
            # One the target holds in any state, unlinked included, is the target's.
            or (link["email"], d.target_org, d.target) in linked
        ):
            continue
        links.append(
            {
                **link,
                "org": d.target_org,
                "namespace": d.target,
                "linked_by": run.actor,
                "version": run.next_version(),
            }
        )
        run.count(d, "sso_links")
    if links:
        from server.core import grant_cache

        # A link verifies its account's email, which the gate's grant map reads: each
        # org's watermark moves, as the link writer moves it, a lost reply's too, and
        # every org's even when another's raises.
        async with contextlib.AsyncExitStack() as announced:
            for org in sorted({link["org"] for link in links}):
                await announced.enter_async_context(grant_cache.announced(org))
            with _identity():
                await run.ch.insert("loom.sso_links", await _typed(run, "sso_links", links))


async def _held_uri(ch: Any, org: str, namespace: str, uri: str) -> bool:
    """Whether the namespace holds or has held `uri`, deleted too, under the Postgres
    authority its heads as well: one committed since its last publication to ClickHouse
    is there only."""
    # not served: the head's version alone
    from server.core import pg
    from server.knowledge.store import pg_documents

    if await ch.query_all(
        "SELECT 1 FROM loom.documents WHERE org = {org:String} AND namespace = {ns:String} "
        "AND source_uri = {uri:String} LIMIT 1",
        params={"org": org, "ns": namespace, "uri": uri},
    ):
        return True
    return pg.enabled() and bool(
        await pg_documents.heads(org, namespace, [uri], columns=("version",))
    )


async def _memories(run: _Run) -> None:
    """Each source head the run keeps (`_kept`). A created namespace takes them as a
    restore does, the first head of a key landing; a merged one, of the rows one write
    would retire, the one "Rows of one key" in docs/operations/consolidation.md names,
    counting the others as `memories_superseded`. The rows of one identity compete first,
    and a namespace definition that wins is written before them."""
    await _load_held(run)
    batch: dict[tuple[str, str], list[Any]] = {}
    exact: dict[tuple[Any, ...], tuple[tuple[datetime, int], _Ref, bool]] = {}
    scoped: dict[tuple[Any, ...], tuple[tuple[datetime, int], _Ref]] = {}
    merged: Counter[tuple[str, str]] = Counter()  # merged rows kept, per source namespace
    i = 0
    async for m in run.bundle.arecords("memories"):
        i += 1
        if (got := await _kept(run, m)) is None:
            continue
        d, row = got
        k, t = (d.source_org, d.source), (d.target_org, d.target)
        if d.action == "create":
            run.held[t][key_in_namespace(row)] = is_namespace_definition(row)
            await _batched(run, batch, d, row)
            continue
        merged[k] += 1
        rank = (to_naive_utc(row.valid_at or row.created_at) or run.now, -i)
        ref = (*k, str(m["memory_id"]))
        identity = (t, key_in_namespace(row))
        if identity not in exact or rank > exact[identity][0]:
            exact[identity] = (rank, ref, is_namespace_definition(row))
    alone: set[_Ref] = set()  # the definitions under newest_wins, every winner elsewhere
    for (target, (_, user, _, key)), (best, winner, definition) in exact.items():
        if target not in run.reach or definition:
            alone.add(winner)
            continue
        group = (target, None if is_anonymous_user(user) else user, key)
        if group not in scoped or best > scoped[group][0]:
            scoped[group] = (best, winner)
    first = {ref for (_, user, _), (_, ref) in scoped.items() if user is None}
    then = {ref for (_, user, _), (_, ref) in scoped.items() if user is not None}
    won = Counter(ref[:2] for ref in alone | first | then)
    for k, n in merged.items():
        if n > won[k]:
            run.count(run.by_source[k], "memories_superseded", n - won[k])
    for wave in (alone, first, then):  # a read each: a merge's rows are known once all is read
        if wave:
            async for m in run.bundle.arecords("memories"):
                if (m["org"], m["namespace"], str(m["memory_id"])) in wave:
                    d = run.by_source[(m["org"], m["namespace"])]
                    await _batched(run, batch, d, _row(run, d, m))
        for k, rows in batch.items():
            if rows:
                await _write_memories(run, run.by_source[k], rows)
                rows.clear()


def _row(run: _Run, d: NsDecision, m: dict[str, Any]) -> Any:
    """Source head `m` under its target user, parsed; None when the plan dropped its user.
    Its verifier and locker name a subject as the plan maps it, which decides each
    (`build_plan`): one it drops names no one, so no source subject's act lands as a
    target subject's."""
    from server.identity.api.models import _SnapshotMemoryRow

    user = run.user_id(d.source_org, str(m.get("user_id") or "-"))
    if user is None:
        return None
    m["user_id"] = user
    for col in ("verified_by", "locked_by"):
        m[col] = _actor(run, d.source_org, m.get(col))
    return _SnapshotMemoryRow.model_validate(
        {k: v for k, v in m.items() if k not in ("org", "namespace")}
    )


def _actor(run: _Run, org: str, value: Any) -> str:
    """A source actor (`human:<subject>`, `process:<subject>`) under the subject the plan
    maps, else no one (""): no source subject's act lands as a target subject's. A
    pipeline's own actor, or text of neither kind, names no subject, and stays as it is."""
    actor = str(value or "")
    if not (who := subject_of(actor)):
        return actor
    to = run.subject(org, who)
    return f"{actor.removesuffix(who)}{to}" if to else ""


async def _kept(run: _Run, m: dict[str, Any]) -> tuple[NsDecision, Any] | None:
    """The landing and row of source head `m`; None, counted, when the run leaves it out:
    a dropped user's, one a merge does not carry (`_live`), one whose key the target
    namespace holds or has held ("Held keys" in docs/operations/consolidation.md), one a
    refusal refuses."""
    from server.memory.app import blacklist_guard

    if (d := run.by_source.get((m["org"], m["namespace"]))) is None:
        return None
    if (row := _row(run, d, m)) is None:
        run.count(d, "memories_of_dropped_users")
        return None
    if d.action == "merge" and not _live(row, run.now):
        run.count(d, "memories_not_live")
        return None
    t = (d.target_org, d.target)
    if _holds(run.held[t], run.reach.get(t, set()) if d.action == "merge" else set(), row):
        run.count(d, "memories_the_target_holds")
        return None
    # The text its writer checks: `memory.bulk_set` its entry's JSON, a restore its stored
    # text.
    text = json.dumps(parse_memory_value(row.value)) if d.action == "merge" else row.value
    if await blacklist_guard.find_match(
        org=d.target_org, namespace=d.target, value=text
    ) or blacklist_guard.match_value(run.refusals.get((d.source_org, d.source), []), text):
        run.count(d, "memories_refused")
        return None
    return d, row


async def _load_held(run: _Run) -> None:
    """Per target namespace, its rows of the bundle's keys (`_held_keys`) and, under
    `newest_wins`, how far they reach (`_reach`), read in chunks of the bundle's own keys:
    what the run holds grows with the target's rows of those keys, not with the rest of
    the namespace."""
    from server.memory.app.conflicts import namespace_conflict_policy

    keys: dict[tuple[str, str], set[str]] = {}
    async for m in run.bundle.arecords("memories"):
        if (d := run.by_source.get((m["org"], m["namespace"]))) is not None:
            keys.setdefault((d.target_org, d.target), set()).add(str(m["memory_key"]))
    for t, of_t in keys.items():
        run.held[t] = {}
        for chunk in batched(sorted(of_t, key=lambda k: (len(k) >= 3, k)), _KEYS_PER_READ):
            run.held[t].update(await _held_keys(run.ch, *t, keys=list(chunk)))
        if await namespace_conflict_policy(*t, ch=run.ch) == "newest_wins":
            run.reach[t] = _reach(run.held[t])


def _reach(held: Mapping[KeyInNamespace, bool]) -> set[tuple[str | None, str]]:
    """How far a namespace's keys reach under `newest_wins`: a named write of a key
    retires that user's rows of it, a write with no user every row of it. A namespace
    definition (`held` maps each key to whether it is one) reaches no row: a same-key
    write never retires one (`same_key_victims`)."""
    return {
        r
        for (_, u, _, k), definition in held.items()
        if not definition
        for r in ((u, k), (None, k))
    }


def _holds(held: Mapping[Any, bool], reach: set[tuple[str | None, str]], row: Any) -> bool:
    """Whether a namespace holding `held` (and `reach`, from `_reach` under `newest_wins`)
    holds the key of `row`."""
    writer = None if is_anonymous_user(row.user_id) else row.user_id
    return key_in_namespace(row) in held or (writer, row.memory_key) in reach


async def _batched(
    run: _Run, batch: dict[tuple[str, str], list[Any]], d: NsDecision, row: Any
) -> None:
    rows = batch.setdefault((d.source_org, d.source), [])
    rows.append(row)
    if len(rows) >= _BATCH:
        await _write_memories(run, d, rows)
        rows.clear()


async def _write_memories(run: _Run, d: NsDecision, kept: list[Any]) -> None:
    from server.memory.app import snapshot_rows as snap
    from server.memory.app.entity_resolution import resolve_entities_for_write
    from server.memory.domain import review_policy

    # The rows were served in the instance they came from: the target's review rule,
    # which the command's own writes would meet as no person's, does not judge them.
    with _for(d), review_policy.restoring():
        if d.action == "merge":
            await _merge_memories(run, d, kept)
            return
        kept, erased = await snap.without_erased(d.target_org, d.target, kept)
        run.count(d, "memories_erased", erased)
        # Read again just before the write, as a merge does: a key someone wrote in the
        # namespace since `_kept` read it stays theirs, whichever clock drew its version.
        keys = sorted({m.memory_key for m in kept})
        held = await _held_keys(run.ch, d.target_org, d.target, keys=keys) if keys else {}
        fresh = [m for m in kept if key_in_namespace(m) not in held]
        if n := len(kept) - len(fresh):
            run.count(d, "memories_the_target_holds", n)
        kept = fresh
        rows = snap.checked_rows(
            snap.restore_rows(
                kept,
                org=d.target_org,
                target_namespace=d.target,
                rebind_agent=None,
                version_base=run.next_version(),
                actor=run.actor,
            )
        )
        run.version += len(rows)
        if rows := await _not_forgotten(run, d, rows, rows):
            await snap.insert_version_rows(rows, ch=run.ch)
            # The alias map is the source's resolution, which the bundle leaves behind:
            # built again from the names the rows carry, as their writes built it.
            await resolve_entities_for_write(
                run.ch,
                org=d.target_org,
                namespace=d.target,
                entity_texts=[e for r in rows for e in r.get("entities") or ()],
            )
        run.count(d, "memories", len(rows))


async def _not_forgotten(run: _Run, d: NsDecision, items: list[Any], rows: list[Any]) -> list[Any]:
    """`items` less those whose row in `rows`, as its writer's fence checks it, holds a
    value the target's writers deleted (`refusals.without_forgotten`), counted as
    `memories_forgotten`: the deletion is the target's decision. A deletion after the
    read stops the run at the fence, and the next run leaves the row out."""
    from server.memory.store import refusals

    kept, gone = await refusals.without_forgotten(run.ch, items, rows)
    if gone:
        run.count(d, "memories_forgotten", len(gone))
    return kept


async def _held_keys(
    ch: Any, org: str, namespace: str, keys: list[str]
) -> dict[KeyInNamespace, bool]:
    """Every (agent, user, session, key) of `keys` the namespace holds or has held, a
    deleted one included, each with whether its latest version is a namespace
    definition: the import only adds keys, so it never revises a fact written there, nor
    brings back one its owners deleted. Under the Postgres authority its heads count too,
    and answer last: one committed since its last publication to ClickHouse is there
    only."""
    from server.core import pg
    from server.core.ch_params import chunks
    from server.memory.store import pg_memory

    sql = (
        "SELECT agent, user_id, session_id, memory_key, "
        "argMax(memory_type, version) AS memory_type FROM loom.memory "
        "WHERE org = {org:String} AND namespace = {ns:String} "
        "AND memory_key IN {keys:Array(String)} GROUP BY agent, user_id, session_id, memory_key"
    )
    held: dict[KeyInNamespace, bool] = {}
    for part in chunks(keys):  # a key has no length cap
        for r in await ch.query_all(sql, params={"org": org, "ns": namespace, "keys": part}):
            held[key_in_namespace(r)] = is_namespace_definition(r)
    if pg.enabled():
        after = None
        while True:
            page = await pg_memory.held_in(org, namespace, after=after, limit=PG_PAGE, keys=keys)
            held.update(page)
            if len(page) < PG_PAGE:
                break
            after = page[-1][0]
    return held


def _lands(d: NsDecision, row: Any, now: datetime) -> bool:
    """Whether the apply may write source head `row` as a live head in `d`'s namespace: a
    created namespace takes every head the export read, a merge only the live ones
    (`_kept`)."""
    return row is not None and (d.action == "create" or _live(row, now))


def _live(m: Any, now: datetime) -> bool:
    """Whether a merge carries source head `m`: a row reads serve (active or conflicted,
    which the target's admission judges again), not redacted (its value is the
    placeholder, which no read serves), and not past its expiry at `now`, the run's start,
    so every pass of a run decides it alike."""
    from server.memory.domain.temporal_sql import SERVED_STATUSES

    return (
        m.status in SERVED_STATUSES
        and m.redacted_at is None
        and (m.expires_at is None or to_naive_utc(m.expires_at) > now)
    )


def _bulk_entry(m: Any) -> dict[str, Any]:
    """A live source head (`_live`) as a `memory.bulk_set` entry. Its time of writing
    becomes the import's; its validity, sensitivity, expiry and temporal anchor stay the
    source's. A pin is not carried: it would refuse the target owners' own later writes
    of a close fact. Neither are the grade and the references of a `cited` head: they
    name documents of the source, and an entry cannot claim the grade."""
    cited = m.grounding == CITED
    ttl = None
    if m.expires_at is not None:  # from the write; a row that expired since lands, and expires
        ttl = max(1, int((as_aware_utc(m.expires_at) - utc_now()).total_seconds()))
    return {
        "memory_key": m.memory_key,
        "memory_type": m.memory_type,
        "value": parse_memory_value(m.value),
        "confidence": m.confidence,
        "source_trace": m.source_trace,
        "source_class": "imported",
        "ttl_seconds": ttl,
        "tags": m.tags,
        "entities": m.entities,
        "temporal_anchor": m.temporal_anchor.isoformat() if m.temporal_anchor else None,
        "temporal_confidence": m.temporal_confidence,
        "valid_at": m.valid_at or m.created_at,
        "valid_to": m.valid_to,
        "char_limit": m.char_limit,
        "files": m.files,
        "concepts": m.concepts,
        "evidence": "" if cited else m.evidence,
        "grounding": "" if cited else m.grounding,
        "sensitivity": m.sensitivity,
    }


async def _merge_memories(run: _Run, d: NsDecision, memories: list[Any]) -> None:
    """Into a namespace the target already serves: through `memory.bulk_set`, so conflict
    surfacing, pinned peers and the skip of an unchanged restatement hold, as
    `memory.import` writes outside facts: every entry checked, oldest first (the later of
    two statements of one attribute in a call retires the earlier), no update detection
    on facts the source already distilled, and no reinforcement, which each rerun would
    add again."""
    from server.core.pg_lease import PublicationPending
    from server.memory.api.models_bulk import MemoryBulkSetInput
    from server.memory.app.bulk_set import handle_memory_bulk_set
    from server.memory.store.refusals import content_policy_row

    t = (d.target_org, d.target)
    groups: dict[tuple[str, str, str], list[Any]] = {}
    # Each live at the run's start (`_kept`); at most _BATCH, one call per agent, user and
    # session.
    for m in memories:
        groups.setdefault((m.agent, m.user_id, m.session_id), []).append(m)
    for (agent, user_id, session_id), rows in groups.items():
        # Read again just before the call: a key the target's owners wrote since `_kept`
        # read the namespace, or since an earlier call, stays theirs.
        held = await _held_keys(run.ch, *t, keys=sorted({m.memory_key for m in rows}))
        reach = _reach(held) if t in run.reach else set()
        entries = [_bulk_entry(m) for m in rows if not _holds(held, reach, m)]
        if n := len(rows) - len(entries):
            run.count(d, "memories_the_target_holds", n)
        scope = {"org": d.target_org, "namespace": d.target, "agent": agent}
        scope |= {"user_id": user_id, "session_id": session_id}
        policy = [content_policy_row(scope, e["value"]) for e in entries]
        if not (entries := await _not_forgotten(run, d, entries, policy)):
            continue
        entries.sort(key=lambda e: to_naive_utc(e["valid_at"]) or run.now)  # stable
        try:
            out = await handle_memory_bulk_set(
                MemoryBulkSetInput.model_validate(
                    {**scope, "detect_updates": False, "entries": entries}
                ),
                conflict_check_cap=len(entries),
                reinforce=False,
            )
        except PublicationPending:  # committed, its answer lost; the worker publishes it
            run.count(d, "memories_publication_pending", len(entries))
            continue
        written = sum(1 for w in out.written if w.version)
        run.count(d, "memories", written)
        # Held by a required regression suite of the target until it has passing results.
        if refused := len(out.skipped_checks_required):
            run.count(d, "memories_checks_required", refused)
        # A pinned peer, or a restatement it merged.
        if declined := len(entries) - written - refused:
            run.count(d, "memories_not_admitted", declined)


def _deletion_refusal(
    run: _Run, firsts: Mapping[str, NsDecision], r: Mapping[str, Any]
) -> tuple[NsDecision, dict[str, Any] | None] | None:
    """Source refusal `r` where the writes it refuses on the source now land ("Deletion
    refusals" in docs/operations/consolidation.md), with the landing it is counted under
    (its namespace's, else the org's first), or None in place of the row when that
    landing leaves it out; None when none of this run's landings takes it."""
    org, kind = str(r["org"]), str(r["scope_kind"])
    org_wide = kind == "user_id"
    d = run.by_source.get((org, str(r["namespace" if org_wide else "scope_value"])))
    if org_wide and d is None:
        d = firsts.get(org)
    if d is None:
        return None
    # The user it binds: a user erasure's is its scope, not the erased row's writer.
    bound = str(r["scope_value" if org_wide else "user_id"])
    if d.action == "merge" and (kind == "namespace" or is_anonymous_user(bound)):
        return d, None
    user = run.user_id(org, str(r["user_id"]))
    scope = run.user_id(org, str(r["scope_value"])) if org_wide else d.target
    if scope is None or (user is None and kind != "namespace" and not org_wide):
        return d, None
    row = {c: r[c] for c in REFUSAL_COLUMNS}
    row |= {"org": d.target_org, "namespace": d.target, "user_id": user or "-"}
    row |= {"scope_value": scope, "actor": run.actor, "source_class": "imported"}
    return d, row


async def _deletion_refusals(run: _Run) -> None:
    """The source's deletion refusals (`_deletion_refusal`), written once the content is,
    each once: not one the target holds, nor one the bundle holds twice (a ClickHouse
    source keeps repeats) or two source rows land as. The receipt counts each source row
    of a landing this run writes once: landed, held by the target before the run, or
    left out."""
    firsts: dict[str, NsDecision] = {}
    for (org, _), d in run.by_source.items():
        firsts.setdefault(org, d)
    # Hashes of the refusals this run wrote, for the counts only: a collision miscounts one.
    # Grows with the refusals a run lands, about 70 bytes each.
    written: set[int] = set()
    refusals = run.bundle.arecords("memory_refusals")
    taken = (t async for r in refusals if (t := _deletion_refusal(run, firsts, r)) is not None)
    async for part in _parts(taken, _BATCH):
        fresh: dict[str, dict[tuple[str, ...], dict[str, Any]]] = {}
        landed: list[tuple[NsDecision, tuple[str, ...]]] = []
        for d, row in part:
            if row is None:
                run.count(d, "deletion_refusals_left_out")
                continue
            key = (d.target_org, *_refusal_key(row))
            fresh.setdefault(d.target_org, {}).setdefault(key[1:], row)
            landed.append((d, key))
        held: set[tuple[str, ...]] = set()
        for org, rows in fresh.items():
            there = await _held_refusals(run.ch, org, list(rows))
            await _write_refusals(run, [row for k, row in rows.items() if k not in there])
            held |= {(org, *k) for k in there}
        for d, key in landed:
            ours = key not in held or hash(key) in written
            run.count(d, "deletion_refusals" if ours else "deletion_refusals_the_target_holds")
        written |= {hash(key) for _, key in landed if key not in held}


async def _parts[T](rows: AsyncIterable[T], n: int) -> AsyncIterator[list[T]]:
    """`itertools.batched` of an async iterable, as lists."""
    part: list[T] = []
    async for row in rows:
        part.append(row)
        if len(part) == n:
            yield part
            part = []
    if part:
        yield part


def _refusal_key(row: Mapping[str, Any]) -> tuple[str, ...]:
    """A refusal's identity in its org: the Postgres table's key less the org."""
    return tuple(
        str(row[c]) for c in ("scope_kind", "scope_value", "user_id", "kind", "units", "digest")
    )


async def _held_refusals(ch: Any, org: str, keys: list[tuple[str, ...]]) -> set[tuple[str, ...]]:
    """Those of `keys` org `org` holds, on the memory authority."""
    from server.core import pg
    from server.core.ch_params import chunks

    if pg.enabled():
        rows = await pg.fetch(
            "SELECT scope_kind, scope_value, user_id, kind, units, digest "
            "FROM loom.memory_refusals WHERE org = $1 AND "
            "(scope_kind, scope_value, user_id, kind, units, digest) IN (SELECT * FROM "
            "unnest($2::text[], $3::text[], $4::text[], $5::text[], $6::integer[], $7::text[]))",
            org,
            *([k[i] for k in keys] for i in range(4)),
            [int(k[4]) for k in keys],
            [k[5] for k in keys],
        )
        return {_refusal_key(r) for r in rows}
    held: set[tuple[str, ...]] = set()
    typed = [(*k[:4], int(k[4]), k[5]) for k in keys]
    for part in chunks(typed):
        for r in await ch.query_all(
            "SELECT scope_kind, scope_value, user_id, kind, units, toString(digest) AS digest "
            "FROM loom.memory_refusals WHERE org = {org:String} AND "
            "(scope_kind, scope_value, user_id, kind, units, digest) IN "
            "{keys:Array(Tuple(String,String,String,String,UInt32,FixedString(64)))}",
            params={"org": org, "keys": part},
        ):
            held.add(_refusal_key(r))
    return held


async def _write_refusals(run: _Run, rows: list[dict[str, Any]]) -> None:
    from server.core import pg
    from server.memory.store import refusals

    if not rows:
        return
    if pg.enabled():
        for row in rows:
            row["created_at"] = as_aware_utc(datetime.fromisoformat(str(row["created_at"])))
        async with pg.transaction() as conn:
            await refusals.insert_postgres(conn, rows)
        return
    await run.ch.insert(
        "loom.memory_refusals",
        await _typed(run, "memory_refusals", rows),
        settings={"async_insert": 0, "wait_for_async_insert": 1},
    )


async def _documents(run: _Run) -> None:
    """Each document through `knowledge.upsert`, with its original and the passages the
    original hid (none in a bundle of a build before them): chunked and embedded by the
    target's embedder, each hidden passage apart and left out of agent reads. A
    source_uri the target namespace serves or has served is left as it is, whether an
    earlier run wrote it or the target's owners did, before the run or during it: each
    is read just before its write. A document a required regression suite of the target
    holds is left out and counted `documents_checks_required`, and the import goes on."""
    from server.core.errors import ChecksRequiredError
    from server.core.pg_lease import PublicationPending
    from server.knowledge.api.models_knowledge import KnowledgeUpsertInput
    from server.knowledge.app.writes import handle_knowledge_upsert
    from server.knowledge.domain import hidden_text

    written: dict[tuple[str, str], set[str]] = {}
    async for doc in run.bundle.arecords("documents"):
        d = run.by_source.get((doc["org"], doc["namespace"]))
        if d is None:
            continue
        t, uri = (d.target_org, d.target), str(doc["source_uri"])
        # Two source namespaces may merge into one: the first copy of an address stays.
        if uri in written.setdefault(t, set()) or await _held_uri(run.ch, *t, uri):
            run.count(d, "documents_present")
            continue
        written[t].add(uri)
        original = None
        if doc.get("blob_path") and not doc.get("blob_erased_at"):
            data = await in_thread(run.bundle.original, doc["blob_path"])  # a read and a hash
            original = base64.b64encode(data).decode()
        request = KnowledgeUpsertInput(
            org=d.target_org,
            namespace=d.target,
            source_uri=doc["source_uri"],
            content=doc["content"],
            title=doc.get("title") or "",
            description=doc.get("description") or "",
            tags=doc.get("tags") or [],
            metadata=json.loads(doc.get("metadata") or "{}"),
            original_bytes_b64=original,
            original_filename=doc.get("original_filename") or "",
            blob_content_type=doc.get("blob_content_type") or "",
            agent="" if doc.get("agent") in (None, "-") else doc["agent"],
            session_id="" if doc.get("session_id") in (None, "-") else doc["session_id"],
            source_class="imported",
        )
        hidden = hidden_text.stored(
            doc["content"], doc.get("hidden_json") or "", doc.get("hidden_checked") or 0
        )
        try:
            # PublicationPending: committed, and the delivery worker publishes it.
            with _for(d), contextlib.suppress(PublicationPending):
                await handle_knowledge_upsert(
                    request, review_route="instance.import", hidden=hidden
                )
        except ChecksRequiredError:
            # Held by a required regression suite of the target until it has passing
            # results: nothing of it was stored, so the address is free for a later copy.
            written[t].discard(uri)
            run.count(d, "documents_checks_required")
            continue
        run.count(d, "documents")


def plan_lines(bundle: Bundle, p: Plan, targets: Mapping[str, TargetOrg]) -> list[str]:
    """The plan as the dry run prints it, and the transfer worker stores it."""
    lines: list[str] = []
    content = carried(bundle)
    owners = {
        (r["org"], r["namespace"]): str(r.get("owner_email") or "")
        for r in bundle.records("namespaces")
    }
    subjects = p.subject_map()
    for d in p.namespaces:
        land = "skip" if d.action == "skip" else f"{d.action} {d.target_org}/{d.target}"
        account = f" (account, {d.account})" if d.account else ""
        done = (d.target, source_key(bundle, d.source_org, d.source)) in targets[d.target_org].done
        # A row an earlier run wrote (the plan refused any other) keeps an owner it landed,
        # and takes approval only where it is still open.
        landed = targets[d.target_org].namespaces.get(d.target) if d.action == "create" else None
        joins = ""
        if not done and takes_approval(d, landed):
            joins = " (lands with self-join by approval: the target org serves others)"
        note = ""
        if done:
            note = " (an earlier run finished it: skipped)"
        elif d.action != "skip" and (d.source_org, d.source) not in content:
            note = " (its row only: a bundle that selects it brings its content)"
        owner = owners.get((d.source_org, d.source), "")
        kept = landed is not None and landed.get("owner_email") != IMPORT_OWNER
        if d.action == "create" and not (
            d.account or done or kept or subjects.get((d.source_org, owner))
        ):
            note += " (owned by the import: no owner lands)"
        lines.append(f"  namespace {d.source_org}/{d.source} → {land}{account}{joins}{note}")
    for s in p.subjects:
        to = f" → {s.target}" if s.action in ("map", "claim") else ""
        note = f"  [{s.note}]" if s.note else ""
        lines.append(f"  subject {s.source_org}/{s.subject}: {s.action}{to}{note}")
    if n := bundle.rows("blacklist"):
        lines.append(
            f"  refusals: {n} source pattern(s), each on the created namespaces above that it "
            "reaches; a merge refuses the rows it brings by them"
        )
    if n := bundle.rows("memory_refusals"):
        lines.append(
            f"  deletion refusals: {n} source row(s), each with the namespace it reaches once "
            "its content lands; a merge stores only a named user's, and the receipt counts the "
            "rest as deletion_refusals_left_out"
        )
    for section in ("service_accounts", "bots", "connected_accounts"):
        if n := bundle.rows(section):
            lines.append(f"  {section}: {n} to set up again on the target (listed by --apply)")
    left = bundle.manifest["left_behind"]
    counted: dict[str, int] = {}
    for r in left["rows"]:
        counted[r["kind"]] = counted.get(r["kind"], 0) + r["n"]
    for kind in ("code_repos", "knowledge_sources"):
        if n := len(left[kind]):
            lines.append(f"  left behind: {kind}: {n} to register again")
    for kind, n in sorted(counted.items()):
        lines.append(f"  left behind: {kind}: {n} row(s)")
    if p.problems:
        lines.append(f"{len(p.problems)} problem(s): the plan is refused")
        for problem in p.problems:
            lines.append(f"  ✗ {problem}")
        if p.proposals:
            lines.append("map entries that settle them (edit, add to --map, plan again):")
            lines.append(proposal_yaml(p))
        return lines
    lines.append(f"plan {p.digest}")
    return lines


# The tables whose rows of a created namespace keep the source's created_at, which their
# TTL reads: its memories land as a restore writes them, and their search documents and
# vectors copy the memory's created_at. Every other row the import writes carries the
# import's own time, which no table default (a day at least) reaches before the reconcile
# pass.
_SOURCE_TIMED = (
    "loom.memory",
    "loom.memory_versions",
    "loom.memory_embeddings",
    "loom.memory_vectors",
)
_CHECK_EVERY_S = 10  # not a setting: how soon the run sees the reconcile pass, not what is kept
_sleep = asyncio.sleep
_clock = time.monotonic


async def _await_clauses(
    run: _Run, landed: list[tuple[NsDecision, int]], *, owns_store: bool
) -> None:
    """On a ClickHouse-only deployment, wait until the installed TTL of each table in
    `_SOURCE_TIMED` gives each created namespace in `landed` whose retention_days lengthens
    that table's default its own value. Its memories, their search documents and vectors
    keep the source's created_at, and until the leader's reconcile pass installs the case
    naming the namespace they follow the default: a TTL merge could delete rows the source
    kept. Refused once three reconcile intervals pass, with no content written; a rerun
    resumes. A process that owns the store (`apply`) installs the clauses itself, and only
    with the table defaults the server last installed (`_refuse_other_defaults`). Under
    the Postgres authority no namespace's retention reaches these tables."""
    from server.settings import settings
    from server.storage import retention_overrides, retention_state

    if retention_state.stamped_clauses() or not landed:
        return
    states = await retention_state.table_states(run.ch)
    waits: dict[str, list[tuple[NsDecision, int]]] = {}
    for target in retention_overrides.TARGETS:
        if target.table not in _SOURCE_TIMED:
            continue
        # The default as this process's settings say and as the leader's last pass recorded
        # it: a CLI may run with settings other than the servers'.
        recorded = states.get(target.table, retention_state.TableState(target.table))
        defaults = (target.retention_days(settings), recorded.default_days)
        shortest = min((n for n in defaults if 0 < n < FOREVER_DAYS), default=0)
        if lengthening := [(d, days) for d, days in landed if shortest and days > shortest]:
            waits[target.table] = lengthening
    if not waits:
        return
    if owns_store:
        _refuse_other_defaults(states, settings)
        await retention_overrides.apply(settings, run.ch, leader=True)
    cases = {
        (table, d): await retention_overrides.retention_case(
            run.ch, table, d.target_org, d.target, days
        )
        for table, lengthening in waits.items()
        for d, days in lengthening
    }
    deadline = _clock() + 3 * settings.retention_reconcile_interval_seconds
    while True:
        for table in list(waits):
            installed = await retention_overrides.installed_ttl(run.ch, table)
            if left := [
                (d, days)
                for d, days in waits[table]
                if not retention_overrides.carries(installed, cases[(table, d)])
            ]:
                waits[table] = left
            else:
                del waits[table]
        if not waits:
            return
        if owns_store or _clock() >= deadline:
            break
        await _sleep(_CHECK_EVERY_S)
    names = {(d.target_org, d.target) for lengthening in waits.values() for d, _ in lengthening}
    tables = ", ".join(sorted(waits))
    what = (
        f"the retention TTL of {tables} does not yet carry the retention_days of {len(names)} "
        "created namespaces, which lengthen the table default: content written now would be "
        "deleted by the shorter default"
    )
    if owns_store:
        raise TransferRefused(f"{what}; the ALTER this run sent did not install it (see its log)")
    raise TransferRefused(
        f"{what}; check that the server runs with retention_reconcile_enabled and its reconcile "
        "pass succeeds (loom.retention.ttl_unapplied), then run again"
    )


def _refuse_other_defaults(states: Mapping[str, retention_state.TableState], settings: Any) -> None:
    """Refuse when this process's table defaults differ from those the server last
    installed: the pass it runs rewrites every table's TTL with them, for every namespace.
    A shorter default deletes rows the server keeps; a longer one makes the server's next
    start recalculate every partition."""
    from server.storage import retention_overrides

    other = sorted(
        t.table
        for t in retention_overrides.TARGETS
        if (recorded := states.get(t.table)) is not None
        and recorded.default_days
        and recorded.default_days != (max(0, t.retention_days(settings)) or FOREVER_DAYS)
    )
    if other:
        raise TransferRefused(
            f"this run's retention defaults for {', '.join(other)} differ from the ones the "
            "server last installed: run the import with the server's settings (for Loom "
            "Lite, LOOM_ENV_FILE=<data directory>/loom.env)"
        )


class Planned(NamedTuple):
    plan: Plan
    targets: dict[str, TargetOrg]
    orgs: list[str]  # the target orgs, which an apply writes
    lines: list[str]  # the plan as the dry run prints it


async def _reindex(orgs: list[str]) -> None:
    """The router's email-to-org index for the orgs an import wrote accounts, links and
    grants into, which post nothing on their own (`identity_reindex`). An org the router
    cannot reconcile now is left to the daily worker, and the import stands."""
    from server.auth import identity_index
    from server.core.errors import LoomServerError
    from server.identity.app import identity_reindex

    if not identity_index.on():
        return
    for org in orgs:
        try:
            await identity_reindex.reconcile_org(org)
        except LoomServerError as e:
            log.warning(
                "instance import: %s's identity index is left to its worker: %s", org, e.code
            )


async def plan_import(ch: Any, bundle: Bundle, rules: MapFile) -> Planned:
    """The plan of importing `bundle` by `rules`, checked against the target: the CLI's
    and the transfer worker's, which write it with `apply`."""
    # The orgs the plan reads: the manifest's namespaces name them.
    orgs = sorted({rules.orgs.get(o, o) for o in bundle.manifest["namespaces"]})
    targets, signs_in = await load_target(ch, orgs)
    # A scan of the bundle's sections, which holds no await: off the event loop.
    p = await in_thread(build_plan, bundle, rules, targets, signs_in)
    await check(ch, bundle, p, targets)
    # Every other section is read whole before any write, some of them a second time, so a
    # record the reader refuses stops the plan rather than an apply part way. The check
    # above read memories and documents whole.
    for name in sorted(SECTIONS - {"memories", "documents"}):
        async for _ in bundle.arecords(name):
            pass
    return Planned(p, targets, orgs, await in_thread(plan_lines, bundle, p, targets))


async def apply(
    ch: Any,
    bundle: Bundle,
    p: Plan,
    targets: Mapping[str, TargetOrg],
    *,
    owns_store: bool = False,
) -> dict[str, Any]:
    """Write the plan; return the receipt. `owns_store`: this process is the only one on
    the store, as the CLI on chDB is, so no server runs the reconcile pass
    (`_await_clauses`)."""
    run = _Run(ch, bundle, p, targets)
    rows = {(str(r["org"]), str(r["namespace"])): r async for r in bundle.arecords("namespaces")}
    patterns = list(bundle.records("blacklist"))
    todo = []
    for d in p.namespaces:
        if d.action == "skip":
            continue
        if (d.target, run.key(d.source_org, d.source)) in targets[d.target_org].done:
            run.count(d, "already_imported")
            continue
        todo.append(d)
    run.by_source = {(d.source_org, d.source): d for d in todo}
    content = carried(bundle)
    landed: list[tuple[NsDecision, int]] = []  # created namespaces with content, own retention
    for d in todo:  # every landing and its refusals before any content
        with _for(d):
            days = await _land(run, d, rows[(d.source_org, d.source)])
            if days and (d.source_org, d.source) in content:
                landed.append((d, days))
            if d.action == "create":
                await _carry(run, d)
                await _blacklist(run, d, patterns)
            else:
                run.refusals[(d.source_org, d.source)] = merge_patterns(patterns, d)
    await _grants(run)
    if p.sso_same_issuer:
        await _links(run)
    await _await_clauses(run, landed, owns_store=owns_store)
    await _memories(run)
    await _documents(run)
    await _deletion_refusals(run)
    for d in todo:  # a row-only landing stays unfinished: a later bundle brings its content
        if (d.source_org, d.source) in content:
            await run.audit(DONE, d.target_org, d.target, run.key(d.source_org, d.source))
    await _reindex(sorted({d.target_org for d in todo}))
    return {
        **run.digests,
        "counts": run.counts,
        "set_up_again": {
            s: [r for r in bundle.records(s) if r["org"] in p.orgs]
            for s in ("service_accounts", "bots", "connected_accounts")
        },
        "left_behind": bundle.manifest["left_behind"],
    }
