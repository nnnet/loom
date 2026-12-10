"""`loom instance export`: one deployment's orgs as a consolidation bundle.

The export runs where the source deployment's servers run, with their settings, and only
reads. Each section is the rows of one kind for the selected orgs. Embeddings, the code
index, caches, traces and rollups are left out: the target builds them again, and the
manifest lists the repositories and sources whose owners register them again.

What is never exported: tokens (none are stored), signing keys, the connected accounts'
encrypted credentials, provider settings, runtime overrides. Password hashes of accounts
are exported (argon2id, no deployment secret mixed in), so the bundle is as sensitive as
the accounts table: it is written with owner-only permissions.
"""

from __future__ import annotations

import json
from collections.abc import AsyncIterator, Callable, Iterable, Mapping, Sequence
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from server.auth.revocation import SCIM_PREFIX
from server.cli.instance_bundle import BundleWriter, TransferRefused
from server.core.ch import sequential_reads
from server.core.grant_sql import LIVE_GRANT
from server.core.shielded import in_thread
from server.erasure.domain.ledger_sql import LIVE_SESSION_ROWS
from server.identity.domain.instance_map import org_refusal, quoted
from server.knowledge.domain.sources import SYNC_WORKER_ACTOR
from server.memory.domain.entity_identity import PERSON_KINDS
from server.memory.domain.temporal_sql import TYPE_HOLDER_SQL
from server.memory.domain.trust import subject_of

# SCIM's revocation key prefix as a SQL literal: its NUL escaped, as ClickHouse reads it.
_SCIM = SCIM_PREFIX.replace("\x00", "\\0")
# The subjects among {lowered} revoked outright, by an operator or by SCIM and under any
# case (grants fold case), read through `revoked_among`.
REVOKED = (
    f"SELECT lowerUTF8(replaceOne(jti, '{_SCIM}', '')) AS subject, reason "
    "FROM loom.revoked_tokens FINAL "
    f"WHERE lowerUTF8(replaceOne(jti, '{_SCIM}', '')) IN {{lowered:Array(String)}} "
    "AND issued_before IS NULL AND expires_at > now()"
)
# The registry rows naming one of {emails} (lower-cased) as their contact, in any org
# and any state (a deleted row keeps it), for `revocations`.
_NAMING = (
    "SELECT lowerUTF8(contact_email) AS email, namespace, owner_email, active "
    "FROM loom.namespaces FINAL WHERE lowerUTF8(contact_email) IN {emails:Array(String)}"
)
# The SCIM users among {ids} (`scim.user_id` of an email) it deactivated, deleted ones too,
# as `scim.any_deactivated` reads them.
_DEACTIVATED = "SELECT id FROM loom.scim_users FINAL WHERE id IN {ids:Array(String)} AND active = 0"
PG_PAGE = 5000  # not a setting: rows per Postgres read; every size reads the same rows
# A knowledge source's copy that a source registered there writes again, or one removed
# with its copies retires: it keeps only its own copies, those its `source:<name>` tag
# (`source_tag`) marks (`source_sync.ours`), of a source of {orgs} that is registered or
# removed with its copies to retire. A recording source lists its last weeks only and its
# transcripts are settled when written, so its copies move, as do those of a source removed
# with its copies kept, which no source writes again.
_RESYNCED = (
    "actor = {sync:String} AND JSONExtractString(metadata, 'source_kind') != 'recording' "
    "AND hasAny(arrayMap(t -> concat(org, '/', namespace, '/', t), tags), "
    "(SELECT groupArray(concat(org, '/', namespace, '/source:', name)) "
    "FROM loom.knowledge_sources FINAL WHERE org IN {orgs:Array(String)} "
    "AND (active OR pending_delete)))"
)
_STREAM_SETTINGS = {
    "max_execution_time": 0,
    # UTC with its zone: a plain DateTime would read in the source server's time zone.
    "date_time_output_format": "iso",
    "output_format_json_quote_64bit_integers": 0,
    "output_format_json_named_tuples_as_objects": 0,
}


async def stream_rows(
    ch: Any, sql: str, params: dict[str, Any], *, settings: dict[str, Any] | None = None
) -> AsyncIterator[dict[str, Any]]:
    """A SELECT's rows one at a time off one streamed JSONEachRow response: a table of
    millions of rows is read once, never paged and never held, with no time limit. A
    short keyed lookup takes `ch.query_all` and its limits instead."""
    buf = bytearray()
    async with ch.raw_stream(
        f"{sql}\nFORMAT JSONEachRow", params, settings={**_STREAM_SETTINGS, **(settings or {})}
    ) as stream:
        async for chunk in stream:
            buf += chunk
            start = 0
            while (end := buf.find(b"\n", start)) >= 0:
                if end > start:
                    yield json.loads(buf[start:end])
                start = end + 1
            del buf[:start]
    if buf.strip():
        yield json.loads(buf)


async def _deployment_id(ch: Any) -> str:
    row = await ch.query_one("SELECT deployment_id FROM loom.storage_authority FINAL LIMIT 1")
    if not row or not row.get("deployment_id"):
        raise TransferRefused("this ClickHouse records no deployment id: start a server on it once")
    return str(row["deployment_id"])


async def _erasures(ch: Any, orgs: Sequence[str]) -> list[dict[str, Any]]:
    """Every erasure of `orgs`, completed ones too (they expire after 90 days), a session
    saga's for 6 days (`LIVE_SESSION_ROWS`: an older checkpoint its TTL left is not one)."""
    rows: list[dict[str, Any]] = await ch.query_all(
        f"""
        SELECT toString(id) AS id, org, scope_type, toString(status) AS state
        FROM loom.erasure_requests FINAL
        WHERE org IN {{orgs:Array(String)}} AND {LIVE_SESSION_ROWS}
        """,
        params={"orgs": list(orgs)},
    )
    return rows


def _listed(rows: list[dict[str, Any]]) -> str:
    return ", ".join(f"{r['id']} ({r['org']} {r['scope_type']}, {r['state']})" for r in rows)


async def refuse_unfinished_erasures(ch: Any, orgs: Sequence[str]) -> set[str]:
    """An export reads rows an unfinished erasure may still delete, and the target would
    keep them: finish or settle every erasure of the selected orgs first. Returns the ids
    of all their erasures, for `refuse_new_erasures`."""
    rows = await _erasures(ch, orgs)
    if unfinished := [r for r in rows if r["state"] != "completed"]:
        raise TransferRefused(
            f"erasures that have not completed reach the selected orgs: {_listed(unfinished)}. "
            "Export once each completes "
            "(loom erasure-re-verify lists the failed ones; --resume runs them again)."
        )
    return {r["id"] for r in rows}


async def refuse_new_erasures(ch: Any, orgs: Sequence[str], seen: set[str]) -> None:
    """An erasure of the selected orgs that is not in `seen`, whatever its status and
    whenever it was stamped, may have deleted rows the export read after the first check."""
    if new := [r for r in await _erasures(ch, orgs) if r["id"] not in seen]:
        raise TransferRefused(
            f"erasures requested while the export read reach the selected orgs: {_listed(new)}. "
            "The bundle may hold what they delete: export again once each completes."
        )


async def refuse_unpublished_documents(selected: dict[str, list[str]]) -> None:
    """Under the Postgres authority the documents are read from their ClickHouse
    projection: a commit whose publication is owed would be missed, or a deleted head
    moved. Export once every selected namespace's deliveries settle."""
    from server.core import pg
    from server.knowledge.store import pg_documents

    if not pg.enabled():
        return
    owed = []
    for org, names in selected.items():
        for ns in names:
            pending, parked = await pg_documents.unpublished(org, ns)
            if pending or parked:
                owed.append(f"{org}/{ns} ({pending} owed, {parked} parked)")
    if owed:
        raise TransferRefused(
            "document publications have not finished: " + ", ".join(owed) + ". Stop writes "
            "and export once they settle (parked ones need the delivery worker's repair)."
        )


async def refuse_held_writes(selected: dict[str, list[str]]) -> None:
    """The bundle carries committed memories only: a write the Postgres authority holds is
    not in it. Export once every selected namespace's held writes are decided."""
    from server.core import pg
    from server.memory.store import pg_held

    if not pg.enabled():
        return
    waiting = []
    for org, names in selected.items():
        for ns in names:
            if n := await pg_held.undecided(org, ns):
                waiting.append(f"{org}/{ns} ({n})")
    if waiting:
        raise TransferRefused(
            "held writes wait for their verdict: " + ", ".join(waiting) + ". Stop writes "
            "and export once the held_admission worker has decided them."
        )


def select_namespaces(
    rows: list[dict[str, Any]],
    grants: list[dict[str, Any]],
    wanted: list[str] | None,
) -> dict[str, list[str]]:
    """Per org, the namespaces the bundle carries: every exported namespace, or the
    `wanted` ones together with the accounts that own them or hold grants on them, by
    handle or by contact email, so the plan can place every subject they name: on the
    source, single sign-on by an account's contact email reaches that account (a link's
    email is the contact of the account it links). A stored owner or subject is folded as
    the gate folds it (`gate_fold`), and matched to each spelling the gate holds for an
    account (`gate_keys`)."""
    from server.cli.instance_plan import exported_namespace, gate_fold, gate_keys, is_account

    out: dict[str, set[str]] = {}
    for r in rows:
        if exported_namespace(r) and (wanted is None or r["namespace"] in wanted):
            out.setdefault(str(r["org"]), set()).add(str(r["namespace"]))
    if wanted is not None:
        named: dict[str, set[str]] = {}
        for r in rows:
            if r["namespace"] in out.get(str(r["org"]), set()):
                named.setdefault(str(r["org"]), set()).add(
                    gate_fold(str(r.get("owner_email") or ""))
                )
        for g in grants:
            if g["namespace"] in out.get(str(g["org"]), set()):
                named.setdefault(str(g["org"]), set()).add(gate_fold(str(g["subject"])))
        for r in rows:
            org, name = str(r["org"]), str(r["namespace"])
            spelled = gate_keys(name) | gate_keys(str(r.get("contact_email") or ""))
            if is_account(r) and exported_namespace(r) and (spelled - {""}) & named.get(org, set()):
                out.setdefault(org, set()).add(name)
    return {org: sorted(names) for org, names in out.items()}


def _write(w: BundleWriter, section: str, rows: Iterable[dict[str, Any]]) -> None:
    with w.section(section) as sink:
        for r in rows:
            sink.write(r)


async def _table(
    w: BundleWriter,
    ch: Any,
    section: str,
    sql: str,
    params: dict[str, Any],
    keep: Callable[[Mapping[str, Any]], bool] | None = None,
) -> None:
    with w.section(section) as sink:
        async for r in stream_rows(ch, sql, params):
            if keep is None or keep(r):
                sink.write(r)


async def revocations(ch: Any, keys: list[str]) -> list[dict[str, Any]]:
    """The deployment's outright revocations of `keys` (lower-cased), and each email
    among them its single sign-on refuses, read as its sign-in reads them
    (`server.auth.oauth._account_for`); "Revoked accounts" in
    docs/operations/consolidation.md lists the cases. Every org is read: single sign-on
    may make the account in one the export cannot know (`jit._provision_jit`). The export
    carries the source's (`_revocation_keys`); the import reads the target's."""
    from server.auth.scim import user_id
    from server.cli.instance_plan import is_email
    from server.core.ch_params import chunks

    emails = [k for k in keys if is_email(k)]
    naming: dict[str, list[tuple[bool, set[str]]]] = {}
    for part in chunks(emails):
        for r in await ch.query_all(_NAMING, params={"emails": part}):
            subjects = {str(r["namespace"]).lower(), str(r["owner_email"]).lower()} - {""}
            naming.setdefault(str(r["email"]), []).append((bool(r["active"]), subjects))
    reached = set().union(*(s for rows in naming.values() for _, s in rows))
    revoked = await revoked_among(ch, sorted(set(keys) | reached))
    gone = {str(r["subject"]) for r in revoked}
    reasons: dict[str, str] = {}
    by_id = {user_id(e): e for e in emails}
    for part in chunks(sorted(by_id)):
        for r in await ch.query_all(_DEACTIVATED, params={"ids": part}):
            reasons[by_id[str(r["id"])]] = "deactivated by SCIM"
    for email, rows in naming.items():
        # Two active rows naming one address: either one revoked refuses it.
        deciding = [s for active, s in rows if active] or [s for _, s in rows]
        if any(s & gone for s in deciding):
            reasons.setdefault(email, "the contact of a revoked row")
    wanted = set(keys)
    return [r for r in revoked if r["subject"] in wanted] + [
        {"subject": e, "reason": reasons[e]} for e in sorted(reasons.keys() - gone)
    ]


async def revoked_among(ch: Any, lowered: Sequence[str]) -> list[dict[str, Any]]:
    """`REVOKED` over `lowered`, in parts one form field carries (`ch_params.chunks`)."""
    from server.core.ch_params import chunks

    return [
        r for part in chunks(lowered) for r in await ch.query_all(REVOKED, params={"lowered": part})
    ]


async def _identity_sections(
    w: BundleWriter,
    ch: Any,
    orgs: list[str],
    selected: dict[str, list[str]],
    content: dict[str, list[str]],
) -> set[tuple[str, str]]:
    """The deployment's identity and settings rows of the orgs; returns each (org, subject)
    that wrote a policy, a guide revision or an identity decision the bundle carries."""
    p: dict[str, Any] = {"orgs": orgs}
    in_orgs = "org IN {orgs:Array(String)}"
    # The namespaces of the orgs, kept here: a list of them could pass what one parameter
    # carries, and these tables hold an org's few rows per namespace. Per-type settings,
    # policies and guides come with a namespace's content, so the bundle that brings it
    # lands them (`instance_import._carry`); blacklist entries and single sign-on links
    # with its row.
    row_pairs = {(org, ns) for org, names in selected.items() for ns in names}
    content_pairs = {(org, ns) for org, names in content.items() for ns in names}

    def with_row(r: Mapping[str, Any]) -> bool:
        return (r["org"], r["namespace"]) in row_pairs

    def with_content(r: Mapping[str, Any]) -> bool:
        return (r["org"], r["namespace"]) in content_pairs

    writers: set[tuple[str, str]] = set()

    def written(*by: str) -> Callable[[Mapping[str, Any]], bool]:
        def keep(r: Mapping[str, Any]) -> bool:
            if with_content(r):
                for col in by:
                    if who := subject_of(str(r.get(col) or "")):
                        writers.add((str(r["org"]), who))
            return with_content(r)

        return keep

    await _table(
        w,
        ch,
        "namespace_types",
        f"SELECT * FROM loom.namespace_types FINAL WHERE {in_orgs}",
        p,
        with_content,
    )
    # A policy only restricts: carried as written, it never widens what a caller may do.
    await _table(
        w,
        ch,
        "namespace_policies",
        f"SELECT * FROM loom.namespace_policies FINAL WHERE {in_orgs} AND tombstoned_at IS NULL",
        p,
        written("created_by"),
    )
    await _table(
        w,
        ch,
        "namespace_guides",
        f"SELECT * FROM loom.namespace_guides WHERE {in_orgs}",
        p,
        written("updated_by"),
    )
    # The identity decisions people made about the namespace's names, a revoked one too:
    # nothing rebuilds them. The one-time pass's rows stay, and the import's resolver
    # builds a created namespace's alias map again.
    await _table(
        w,
        ch,
        "entity_decisions",
        f"SELECT * FROM loom.entity_decisions FINAL WHERE {in_orgs} "
        "AND kind IN {kinds:Array(String)}",
        {**p, "kinds": list(PERSON_KINDS)},
        written("actor", "revoked_by"),
    )
    await _table(
        w,
        ch,
        "sso_links",
        f"SELECT * FROM loom.sso_links FINAL WHERE {in_orgs} AND linked = 1",
        p,
        with_row,
    )
    # Listed for their owners to set up again: credentials the source issued or encrypted,
    # and trust it placed in an outside issuer, never move.
    await _table(
        w,
        ch,
        "service_accounts",
        "SELECT org, name, sa_subject, kind, created_by, namespaces, roles "
        f"FROM loom.service_accounts FINAL WHERE {in_orgs} AND revoked_at IS NULL "
        "AND (expires_at IS NULL OR expires_at > now())",
        p,
    )
    await _table(
        w,
        ch,
        "bots",
        "SELECT org, name, issuer, ns_roles, updated_by FROM loom.machine_identities FINAL "
        f"WHERE {in_orgs} AND active",
        p,
    )
    await _table(
        w,
        ch,
        "connected_accounts",
        f"SELECT org, subject, kind FROM loom.connected_accounts FINAL WHERE {in_orgs} AND active",
        p,
    )
    # The namespaces' refusals, the org's, and the deployment-wide ones ('*'), which the
    # importer narrows to the namespaces it lands: a source's wider refusal is not the
    # target's to impose on namespaces it did not bring.
    await _table(
        w,
        ch,
        "blacklist",
        f"SELECT * FROM loom.blacklist FINAL WHERE ({in_orgs} OR org = '*') "
        "AND tombstoned_at IS NULL",
        p,
        lambda r: r["org"] == "*" or r["namespace"] == "*" or with_row(r),
    )
    return writers


def _revocation_keys(
    rows: Iterable[Any],
    grants: Iterable[Any],
    users: Iterable[tuple[str, str]],
    actors: Iterable[tuple[str, str]],
) -> list[str]:
    """The keys the source may have revoked a subject the bundle brings under, lower-cased
    as `REVOKED` compares them: each namespace's name (an account's) and owner, each grant's
    subject and each end user of the rows, an end user's under its org
    (`end_user_revocation_subject`), as no token's is revoked bare."""
    from server.core.principals import USER, end_user_revocation_subject

    named = {(str(r["org"]), str(r["namespace"])) for r in rows}
    named |= {(str(r["org"]), str(r["owner_email"])) for r in rows if r.get("owner_email")}
    named |= {(str(g["org"]), str(g["subject"])) for g in grants}
    named |= {(org, f"{USER}{user}") for org, user in users}
    named |= set(actors)
    return sorted(
        {
            (end_user_revocation_subject(org, s) if s.lower().startswith(USER) else s).lower()
            for org, s in named
        }
    )


Counts = dict[str, dict[str, dict[str, int]]]  # org → namespace → section → rows


def _count(counts: Counts, org: str, ns: str, section: str) -> None:
    per = counts.setdefault(org, {}).setdefault(ns, {})
    per[section] = per.get(section, 0) + 1


async def _memories(
    w: BundleWriter, ch: Any, selected: dict[str, list[str]], counts: Counts
) -> tuple[set[tuple[str, str]], set[tuple[str, str]]]:
    """Every live head of each namespace, as the snapshot payload's rows plus their org
    and namespace; returns each (org, user id) of an end user they name, and each (org,
    subject) of a verifier or locker."""
    from server.core.naming import is_anonymous_user
    from server.identity.api.models import _SnapshotMemoryRow
    from server.memory.app import snapshot_rows as snap

    keep = _SnapshotMemoryRow.model_fields
    users: set[tuple[str, str]] = set()
    actors: set[tuple[str, str]] = set()
    with w.section("memories") as sink:
        for org, names in selected.items():
            for ns in names:
                async for r in memory_heads(ch, org, ns):
                    sink.write({"org": org, "namespace": ns, **snap.snapshot_fields(r, keep)})
                    _count(counts, org, ns, "memories")
                    if not is_anonymous_user(user := str(r.get("user_id") or "")):
                        users.add((org, user))
                    for col in ("verified_by", "locked_by"):
                        if who := subject_of(str(r.get(col) or "")):
                            actors.add((org, who))
    return users, actors


async def memory_heads(ch: Any, org: str, ns: str) -> AsyncIterator[dict[str, Any]]:
    """A namespace's live heads: from the authority under Postgres (ClickHouse may lag a
    committed delete), one streamed read of ClickHouse otherwise."""
    from server.core import pg
    from server.core.usage_counters import usage_join
    from server.memory.app.snapshot_rows import SNAPSHOT_SELECT
    from server.memory.store import pg_memory
    from server.memory.store.rows import identity_key

    if pg.enabled():
        after = None
        while True:
            page = await pg_memory.live_heads_in(org, ns, after=after, limit=PG_PAGE)
            for r in page:
                yield r
            if len(page) < PG_PAGE:
                return
            after = identity_key(page[-1])
    async for r in stream_rows(
        ch,
        f"SELECT toString(memory_id) AS memory_id, {SNAPSHOT_SELECT} FROM loom.memory FINAL "
        f"{usage_join('namespace')} "
        "WHERE org = {org:String} AND namespace = {ns:String} AND tombstoned_at IS NULL",
        {"org": org, "ns": ns},
    ):
        yield r


async def _documents(
    w: BundleWriter, ch: Any, selected: dict[str, list[str]], counts: Counts
) -> None:
    """Each namespace's live documents and the originals they serve. An original the
    source cannot read back fails the export: a bundle that silently drops it would leave
    the target serving 410 for a document the source still serves."""
    from server.knowledge.store import blobs

    originals: list[tuple[str, str, str, str]] = []
    with w.section("documents") as sink:
        for org, names in selected.items():
            for ns in names:
                # An end user's document stays behind: the writer takes its user from the
                # caller's token only, so the target could not erase it as theirs. So does
                # a synced copy while a source of its namespace writes it again or retires it
                # (`_RESYNCED`).
                async for d in stream_rows(
                    ch,
                    "SELECT * FROM loom.documents FINAL WHERE org = {org:String} "
                    "AND namespace = {ns:String} AND superseded_at IS NULL AND user_id = '-' "
                    f"AND NOT ({_RESYNCED})",
                    {"org": org, "ns": ns, "sync": SYNC_WORKER_ACTOR, "orgs": [org]},
                ):
                    if d.get("blob_path") and not d.get("blob_erased_at"):
                        originals.append((org, ns, str(d["blob_path"]), str(d["source_uri"])))
                    sink.write(d)
                    _count(counts, org, ns, "documents")
    # Read after each stream is closed: a slow object read never stalls an open response.
    for org, ns, sha, uri in originals:
        stored = await blobs.locate(org, ns, sha, ch=ch)
        data = await blobs.read(org, ns, sha, stored=stored, ch=ch) if stored else None
        if data is None or await in_thread(w.original, data) != sha:  # a hash and a write
            raise TransferRefused(
                f"{org}/{ns} document {uri!r}: its original {sha} cannot be read back as "
                "stored; repair it or erase the document"
            )


# A refusal row's columns, as the bundle carries them.
REFUSAL_COLUMNS = (
    "org",
    "namespace",
    "agent",
    "user_id",
    "session_id",
    "scope_kind",
    "scope_value",
    "actor",
    "source_class",
    "kind",
    "units",
    "digest",
    "created_at",
)
# The scopes a write into a namespace checks besides its users' org-wide ones
# (`memory.store.refusals._CH_SCOPE`).
_NAMESPACE_SCOPES = ("identity", "erased_identity", "namespace")


async def _deletion_refusals(w: BundleWriter, ch: Any, content: dict[str, list[str]]) -> None:
    """Every deletion refusal a write into an exported namespace checks: those of the
    namespace and of its users there, and the org-wide ones of a user erasure. From the
    memory authority: Postgres stores them beside canonical memory."""
    from server.core import pg
    from server.core.ch_params import chunks

    cols = ", ".join(REFUSAL_COLUMNS)
    as_text = ", ".join(
        "toString(digest) AS digest" if c == "digest" else c for c in REFUSAL_COLUMNS
    )
    with w.section("memory_refusals") as sink:
        for org, names in content.items():
            if pg.enabled():
                # Hint rows stay behind: the importer's insert writes its own.
                async with pg.transaction() as conn:
                    async for r in conn.cursor(
                        f"SELECT {cols} FROM loom.memory_refusals WHERE org = $1 AND "
                        "kind <> 'unmarked' AND (scope_kind = 'user_id' OR "
                        "(scope_kind = ANY($2::text[]) AND scope_value = ANY($3::text[])))",
                        org,
                        list(_NAMESPACE_SCOPES),
                        names,
                        prefetch=PG_PAGE,
                    ):
                        sink.write(dict(r))
                continue
            p = {"org": org, "kinds": list(_NAMESPACE_SCOPES)}
            sql = f"SELECT {as_text} FROM loom.memory_refusals WHERE org = {{org:String}} AND "
            async for r in stream_rows(ch, sql + "scope_kind = 'user_id'", p):
                sink.write(r)
            for part in chunks(names):
                async for r in stream_rows(
                    ch,
                    sql + "scope_kind IN {kinds:Array(String)} "
                    "AND scope_value IN {names:Array(String)}",
                    {**p, "names": part},
                ):
                    sink.write(r)


# A type row whose row holds the value that gave it (`TYPE_HOLDER_SQL`), whatever its
# type; the reads count only the types the namespace accepts now. The memory rows are
# found by the identity the counted scope's type rows carry, `loom.memory`'s sort key,
# as the type read finds them. `_SCOPE` stands for that scope.
_SCOPE = "<scope>"
_TYPED_LIVE_VALUE = (
    "(memory_id, content_sha256) IN (SELECT memory_id, content_sha256 FROM loom.memory FINAL "
    "WHERE (org, namespace, agent, user_id, session_id, memory_key) IN ("
    "SELECT org, namespace, agent, user_id, session_id, memory_key FROM loom.entity_type_rows "
    f"WHERE {_SCOPE}) AND {TYPE_HOLDER_SQL})"
)
# What the import does not write, counted per namespace: (kind, table, its live rows).
_LEFT_BEHIND = (
    # Content
    ("conversations", "loom.conversations", "tombstoned_at IS NULL"),
    ("session_briefs", "loom.session_briefs FINAL", "tombstoned_at IS NULL"),
    ("tasks", "loom.tasks FINAL", "is_deleted = 0"),
    ("shared", "loom.shared FINAL", "tombstoned_at IS NULL"),
    ("memory_records", "loom.memory_records FINAL", "tombstoned_at IS NULL"),
    ("memory_evidence", "loom.memory_evidence", "tombstoned_at IS NULL"),  # a key per insert
    ("working_memory", "loom.working_memory FINAL", "tombstoned_at IS NULL"),
    ("memory_links", "loom.operator_edges FINAL", "tombstoned_at IS NULL"),
    ("memory_categories", "loom.memory_categories FINAL", "tombstoned_at IS NULL"),
    # A model gave them, so nothing rebuilds them; those of live values.
    ("entity_types", "loom.entity_type_rows FINAL", _TYPED_LIVE_VALUE),
    ("documents_of_end_users", "loom.documents FINAL", "superseded_at IS NULL AND user_id != '-'"),
    (
        "documents_of_sources",
        "loom.documents FINAL",
        f"superseded_at IS NULL AND user_id = '-' AND {_RESYNCED}",
    ),
    # Settings, for the owners to set up again
    ("extraction_policies", "loom.extraction_policies FINAL", "deleted = 0"),
    ("conflict_allowlist", "loom.conflict_allowlist FINAL", "tombstoned_at IS NULL"),
    ("namespace_ontology", "loom.namespace_ontology FINAL", "true"),
    ("profile_schemas", "loom.profile_schemas FINAL", "tombstoned_at IS NULL"),
    ("memory_webhooks", "loom.memory_webhooks FINAL", "is_deleted = 0"),
    ("categories", "loom.categories FINAL", "tombstoned_at IS NULL"),
    (
        "memory_schemas",
        "loom.memory_schemas FINAL",
        "tombstoned_at IS NULL AND status != 'tombstoned'",
    ),
    ("dataset_approvals", "loom.datasets FINAL", "approved_at IS NOT NULL"),
)


async def _left_behind(
    ch: Any, orgs: list[str], only: dict[str, list[str]] | None
) -> dict[str, Any]:
    """What the target rebuilds or its owners redo, named in the manifest for the plan: of
    the whole orgs, or with `--namespace` of the exported namespaces (org → names) only."""
    # An org's own settings (namespace '') reach each of its namespaces.
    keys = [f"{o}/{n}" for o, names in (only or {}).items() for n in [*names, ""]]
    p = {"orgs": orgs, "keys": keys, "sync": SYNC_WORKER_ACTOR}
    scope = "org IN {orgs:Array(String)}" + (
        " AND concat(org, '/', namespace) IN {keys:Array(String)}" if only is not None else ""
    )
    repos = await ch.query_all(
        f"SELECT org, namespace, repo, git_remote FROM loom.code_repos FINAL WHERE {scope} "
        "AND active",
        params=p,
    )
    to_register = await ch.query_all(
        "SELECT org, namespace, name, kind FROM loom.knowledge_sources FINAL "
        f"WHERE {scope} AND active AND NOT pending_delete",
        params=p,
    )
    legs = " UNION ALL ".join(
        f"SELECT '{kind}' AS kind, org, namespace, count() AS n FROM {table} "
        f"WHERE {scope} AND {live.replace(_SCOPE, scope)} GROUP BY org, namespace"
        for kind, table, live in _LEFT_BEHIND
    )
    rows = await ch.query_all(f"SELECT * FROM ({legs}) ORDER BY kind, org, namespace", params=p)
    return {"code_repos": repos, "knowledge_sources": to_register, "rows": rows}


async def export(
    ch: Any, *, orgs: list[str], namespaces: list[str] | None, out: Path
) -> dict[str, Any]:
    """Write the bundle; return its manifest. Every read sees the source's latest writes,
    on whichever replica it lands: an erasure's, and the deletions of one that completed."""
    for org in orgs:  # a bundle naming one is refused by every import
        if reason := org_refusal(org):
            raise TransferRefused(f"{quoted(org)}: {reason}")
    with sequential_reads():
        return await _export(ch, orgs=orgs, namespaces=namespaces, out=out)


async def _export(
    ch: Any, *, orgs: list[str], namespaces: list[str] | None, out: Path
) -> dict[str, Any]:
    from server.core import pg

    erasures = await refuse_unfinished_erasures(ch, orgs)
    source = await _deployment_id(ch)
    p = {"orgs": orgs}
    in_orgs = "WHERE org IN {orgs:Array(String)}"
    rows = [r async for r in stream_rows(ch, f"SELECT * FROM loom.namespaces FINAL {in_orgs}", p)]
    grants = [
        r
        async for r in stream_rows(
            ch,
            f"SELECT * FROM loom.namespace_grants FINAL {in_orgs} AND {LIVE_GRANT}",
            p,
        )
    ]
    selected = select_namespaces(rows, grants, namespaces)
    # An account pulled in for the grants it holds brings its row, not its content.
    content = {
        org: [n for n in names if namespaces is None or n in namespaces]
        for org, names in selected.items()
    }
    found = {n for names in content.values() for n in names}
    missing = sorted(set(orgs) - set(content)) + sorted(set(namespaces or ()) - found)
    if missing:
        raise TransferRefused(f"no memory namespace to export: {', '.join(missing)}")
    await refuse_unpublished_documents(content)
    await refuse_held_writes(content)
    async with BundleWriter(out) as w:
        rows = [r for r in rows if r["namespace"] in selected.get(r["org"], ())]
        grants = [g for g in grants if g["namespace"] in content.get(g["org"], ())]
        _write(w, "namespaces", rows)
        _write(w, "grants", grants)
        writers = await _identity_sections(w, ch, orgs, selected, content)
        counts: Counts = {}
        users, actors = await _memories(w, ch, content, counts)
        await _documents(w, ch, content, counts)
        await _deletion_refusals(w, ch, content)
        # No grant of a subject the source revoked lands, and an account it revoked lands with
        # no password (`instance_import._grants`, `_land`).
        keys = _revocation_keys(rows, grants, users, actors | writers)
        _write(w, "revoked", await revocations(ch, keys))
        left = await _left_behind(ch, orgs, None if namespaces is None else content)
        # After the last read: one requested while the export read may have deleted rows
        # the bundle holds.
        await refuse_new_erasures(ch, orgs, erasures)
        # It hashes every section the export wrote: off the event loop.
        return await in_thread(
            w.finish,
            {
                "source": {
                    "deployment_id": source,
                    "authority": "postgres" if pg.enabled() else "clickhouse",
                },
                "exported_at": datetime.now(UTC).isoformat(),
                "orgs": orgs,
                "namespaces": selected,
                "content": content,  # the namespaces whose content moves; the rest are rows only
                "counts": counts,
                "left_behind": left,
            },
        )
