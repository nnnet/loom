"""The saga's steps: the ordered (step name, store function) tables of the
user, namespace and session sagas, the few steps with logic of their own (the code
index purge, the documents and their blobs), and the residue census that ends
every saga. `server.erasure.app.saga` runs them in order and checkpoints
each."""

from __future__ import annotations

import asyncio
import logging
from collections.abc import AsyncIterator, Awaitable, Callable, Sequence
from contextlib import AsyncExitStack, asynccontextmanager
from datetime import UTC, datetime
from typing import Any

from server.auth.grant_claims import account_change, collections_change, group_change
from server.code.app.index import erasing
from server.code.app.index.retire import code_tables_keyed_by_namespace, refresh_code_views
from server.core import grant_cache
from server.core.ch import sequential_reads
from server.core.errors import caller_text
from server.core.naming import is_mirror_name
from server.core.principals import personal_name
from server.core.repo_base import _CHClient
from server.core.vectors.index import state as index_state
from server.core.vectors.index.domain import (
    DROP_DONE,
    DROP_PENDING,
    RESET_ERASURE,
    SEARCH_HOLD_SECONDS,
    IndexSpec,
)
from server.erasure.domain.held_scope import DocFilter
from server.erasure.store import census as erasure_census
from server.erasure.store import refusals as refusal_steps
from server.erasure.store import steps_discussion_turns as discussion_turn_steps
from server.erasure.store import steps_graph as graph_steps
from server.erasure.store import steps_held as held_steps
from server.erasure.store import steps_index_vectors as index_vector_steps
from server.erasure.store import steps_ledgers as ledger_steps
from server.erasure.store import steps_lineage as lineage_steps
from server.erasure.store import steps_living_documents as living_steps
from server.erasure.store import steps_memory as memory_steps
from server.erasure.store import steps_pg as pg_steps
from server.erasure.store import steps_principals as principal_steps
from server.erasure.store.mutations import (
    current_doc_filter,
    current_saga,
    doc_filter_scope,
    namespaces_of,
    recorded,
    recorded_at,
)
from server.knowledge.app import mirrors as knowledge_mirrors
from server.knowledge.app.mcp_worker_credentials import REVOKE_WAIT_S, revoke_for_namespaces
from server.knowledge.app.sources import retire_sources_of
from server.knowledge.domain.vector_index import DOCUMENT_INDEX
from server.memory.app import run_feedback
from server.memory.app.code_links import queue_lease
from server.memory.domain.vector_index import MEMORY_INDEX
from server.observability import budget
from server.workers.registry import DEADLINE_CAP_SECONDS

log = logging.getLogger(__name__)

_NS = str | Sequence[str]


class ErasureResidueError(RuntimeError):
    """The post-erasure census found live rows in scope. Raised inside the
    verify step so the step is NOT recorded as completed: the recovery
    worker re-runs the incomplete steps and verifies again."""

    def __init__(self, per_table: dict[str, int]) -> None:
        self.per_table = per_table
        self.count = sum(per_table.values())
        residue = {t: n for t, n in per_table.items() if n}
        super().__init__(f"residue after erasure: {residue}")


class ErasureStepError(RuntimeError):
    """A saga step failed. Names the step and `caller_text` of the cause, which the
    ledger's `failure_reason` and the `erasure.failed` audit event carry to the
    requester. A backend's text (a statement, an address, a remote's response) stays
    in the log; a residue failure keeps its census counts, since they name what is left."""

    def __init__(self, step: str, cause: BaseException) -> None:
        self.step = step
        self.cause = cause
        detail = caller_text(cause)
        if isinstance(cause, ErasureResidueError) and (counts := str(cause).strip()):
            detail = f"{type(cause).__name__}: {counts}"
        super().__init__(f"{step}: {detail}")


async def _step_verify_residue(
    org: str, scope_type: str, scope_value: str | Sequence[str], holder: dict[str, Any]
) -> int:
    """Verified forgetting: count what is still live in scope across every
    substrate the read paths touch. Fills `holder` for the terminal
    checkpoint; zero is the only pass."""
    spellings = await census_spellings(org, scope_type, scope_value)
    per_table = await erasure_census.residue_census(
        org, scope_type, scope_value, spellings=spellings
    )
    if scope_type == "namespace":  # and the scope's objects left in the document bucket
        per_table[erasure_census.OBJECT_RESIDUE] = await erasure_census.object_residue(
            org, scope_value
        )
    holder["per_table"] = per_table
    holder["count"] = sum(per_table.values())
    holder["verified_at"] = datetime.now(UTC).replace(tzinfo=None)
    if holder["count"]:
        raise ErasureResidueError(per_table)
    return 0


async def _step_purge_code_index_by_ns(org: str, namespace: _NS) -> int:
    """A code namespace's repository index — every
    loom.code_* table keyed by (org, namespace) — leaves with the namespace, once no
    work begun before the erasure was recorded may still write it."""
    await erasing.refuse_while_in_use(org, namespaces_of(namespace), recorded())
    return await memory_steps.purge_code_index_by_namespace(
        org,
        namespace,
        code_tables=code_tables_keyed_by_namespace,
        refresh_views=refresh_code_views,
    )


# how long a code-link erasure waits for a linking pass to give up the queue lease: longer
# than the link worker's pass deadline (a test holds it so)
_LINK_PASS_WAIT_S = DEADLINE_CAP_SECONDS
_SOURCE_RETIRE_WAIT_S = 30.0  # not a setting: well inside a request and the recovery pass


async def census_spellings(org: str, scope_type: str, scope_value: object) -> list[str]:
    """The spellings a census of the scope counts misses under: the user's, for a user
    scope (`folded_spellings`), and none for any other."""
    if scope_type != "user_id":
        return []
    return await folded_spellings(org, str(scope_value))


async def folded_spellings(org: str, user_id: str) -> list[str]:
    """Every spelling the directory ties to the user (`aliases.spellings`, unverified
    ties included, as a revocation reaches), so a miss stored under any of them, folded
    when the tie stood differently, is found. A failed directory read raises: the step
    fails closed and the saga retries it."""
    from server.auth.aliases import spellings

    # Lower-cased, as MISS_ASKER compares them; spellings includes the user id.
    return sorted({s.lower() for s in await spellings(org, user_id)})


async def _step_delete_search_misses_by_user(org: str, user_id: str) -> int:
    """The user's misses, and first the gap builds of the namespaces they asked in, found
    through those misses: derived rows the next pass rebuilds without the user."""
    spellings = await folded_spellings(org, user_id)
    n = await ledger_steps.delete_knowledge_gaps_by_user(org, spellings)
    return n + await ledger_steps.delete_search_misses_by_user(org, spellings)


async def _step_delete_code_search_trace_by_user(org: str, user_id: str) -> int:
    """The user's code traces and outcome rows: those filed under the user id, and those
    made with a token of any of the user's spellings (`CODE_CALLER`)."""
    return await ledger_steps.delete_code_search_trace_by_user(
        org, user_id, await folded_spellings(org, user_id)
    )


async def _step_delete_run_ledger_by_user(org: str, user_id: str) -> int:
    """The rows of the user's runs: those filed under the user id, and those whose person
    is one of the user's spellings (`CODE_CALLER`)."""
    return await ledger_steps.delete_run_ledger_by_user(
        org, user_id, await folded_spellings(org, user_id)
    )


async def _step_delete_knowledge_reports_by_user(org: str, user_id: str) -> int:
    """The reports the user filed, and the user's name on the reports they took."""
    return await ledger_steps.delete_knowledge_reports_by_user(
        org, await folded_spellings(org, user_id)
    )


async def _step_delete_corrections_by_user(org: str, user_id: str) -> int:
    """The corrections that rest on the user, and the user's name on those they decided."""
    return await ledger_steps.delete_corrections_by_user(org, await folded_spellings(org, user_id))


async def _step_delete_read_receipts_by_user(org: str, user_id: str) -> int:
    """The receipts of the user's reads: as the end user, or as the token's subject under
    any spelling the directory ties to the user."""
    return await ledger_steps.delete_read_receipts_by_user(
        org, await folded_spellings(org, user_id)
    )


async def _step_delete_code_links_by_user(org: str, user_id: str) -> int:
    """The user's code links, erased under the link worker's queue lease, which every
    cursor write is under: no pass then publishes a cursor it read before the erasure."""
    async with queue_lease(wait_s=_LINK_PASS_WAIT_S):
        return await memory_steps.delete_code_links_by_user(org, user_id)


async def _step_delete_code_links_by_ns(org: str, namespace: _NS) -> int:
    """The namespace's code links, as `_step_delete_code_links_by_user`."""
    async with queue_lease(wait_s=_LINK_PASS_WAIT_S):
        return await memory_steps.delete_code_links_by_namespace(org, namespace)


async def _step_delete_living_documents_by_user(org: str, user_id: str) -> int:
    """The parse records, anchors, marks and links of the documents the user wrote, by
    whole key, under any spelling the directory ties to the user, and the links naming
    the user's documents, with the user's name blanked where a namespace's anchor rules
    or a repository's documents options record them as a setter; the anchor reconcile
    then parses the documents still live again, so another writer's anchors and marks
    come back from the text, and observes the pages built from the user's documents,
    which find them gone. The rows deleted, not those rewritten."""
    from server.knowledge.app import anchor_reconcile

    deleted, documents = await living_steps.delete_by_user(
        org, await folded_spellings(org, user_id)
    )
    await anchor_reconcile.focus(org, documents=sorted(documents), live_only=True)
    return deleted


async def _step_delete_living_documents_by_ns(org: str, namespace: _NS) -> int:
    """The namespace's parse records, anchors, marks, anchor rules and links, and the
    links naming its documents; the anchor reconcile then observes the pages of other
    namespaces built from them, which find them gone."""
    from server.knowledge.app import anchor_reconcile

    deleted, scrubbed = await living_steps.delete_by_namespace(org, namespace)
    await anchor_reconcile.focus(org, documents=sorted(scrubbed), live_only=True)
    return deleted


async def _step_delete_document_drafts_by_user(org: str, user_id: str) -> int:
    """Every version of each document draft the user wrote, decided or authorized, under
    any spelling the directory ties to the user."""
    return await living_steps.delete_drafts_by_user(org, await folded_spellings(org, user_id))


async def _step_delete_document_drafts_by_ns(org: str, namespace: _NS) -> int:
    """The namespace's document drafts."""
    return await living_steps.delete_drafts_by_namespace(org, namespace)


async def _step_release_erased(org: str, namespace: _NS) -> int:
    """The namespace's legal holds placed by the second the erasure was recorded in:
    active ones marked `erased_at` (they keep enforcing, and a release writes them
    scrubbed), released ones scrubbed to their numbers. A hold placed later is neither."""
    from server.knowledge.app import legal_holds

    cut = recorded_at()
    marked = await legal_holds.mark_erased(org, namespaces_of(namespace), placed_before=cut)
    return marked + await ledger_steps.scrub_released_holds_by_namespace(
        org, namespace, placed_before=cut
    )


async def _step_delete_discussion_turns_by_user(org: str, user_id: str) -> int:
    """The turn maps of the documents the user wrote, by whole key, under any spelling the
    directory ties to the user."""
    return await discussion_turn_steps.delete_by_user(org, await folded_spellings(org, user_id))


async def _step_delete_discussion_turns_by_ns(org: str, namespace: _NS) -> int:
    """The namespace's turn maps."""
    return await discussion_turn_steps.delete_by_namespace(org, namespace)


async def _step_delete_documents_by_ns(org: str, namespace: _NS) -> int:
    """Erase the namespace's uploaded originals, then delete its
    whole-document rows. The originals go first, while
    the rows their erasure is stamped on still exist. One step owns both, so
    the census rows for loom.documents and loom.document_blobs re-open it."""
    await _step_erase_blobs_by_ns(org, namespace)
    await memory_steps.delete_ingestions_by_namespace(org, namespace)
    return await memory_steps.delete_documents_by_namespace(org, namespace)


async def _step_delete_usage_events_by_ns(org: str, namespace: _NS) -> int:
    """The namespace's usage events, under its credit-retraction claim, which a
    retraction holds until its compensation can no longer land: none lands after this."""
    saga, _ = current_saga()
    async with run_feedback.retractions_held(org, namespaces_of(namespace), saga=saga):
        return await ledger_steps.delete_usage_events_by_namespace(org, namespace)


async def _step_scrub_events_by_user(org: str, user_id: str) -> int:
    """The user's ledger rows and spend rollup rows, then this process's cached spend of
    the org, which may hold the user's figure (`budget.forget_org`)."""
    scrubbed = await memory_steps.scrub_events_by_user(org, user_id)
    budget.forget_org(org)
    return scrubbed


async def _step_scrub_usage_labels_by_user(org: str, user_id: str) -> int:
    """The usage labels the user posted, under every spelling of their principal, in the
    namespaces that held one when read, each under its credit-retraction claim as for a
    namespace. A label posted in another namespace after the read is left alone: the
    census counts the user's labels across the org, so the saga runs the step again, and
    the rerun claims that namespace."""
    spellings = await folded_spellings(org, user_id)
    namespaces = await ledger_steps.usage_label_namespaces(org, spellings)
    if not namespaces:
        return 0
    saga, _ = current_saga()
    async with run_feedback.retractions_held(org, namespaces, saga=saga):
        return await ledger_steps.scrub_usage_labels_by_user(org, spellings, namespaces)


async def _step_scrub_stewardship_by_user(org: str, user_id: str) -> int:
    """The user as a steward and as the principal that assigned or reviewed, under every
    spelling the directory ties to them. The items stay, unassigned."""
    return await ledger_steps.scrub_stewardship_by_user(org, await folded_spellings(org, user_id))


async def _step_scrub_decision_reviews_by_user(org: str, user_id: str) -> int:
    """The user as the reviewer of a decision, under every spelling the directory ties to
    them, with their reason and note. The records stay, by `<erased>`."""
    return await ledger_steps.scrub_decision_reviews_by_user(
        org, await folded_spellings(org, user_id)
    )


async def _step_delete_person_tasks_by_user(org: str, user_id: str) -> int:
    """The reminder tasks whose brief names the user and the questions addressed to them
    or posted by their token, under every spelling the directory ties to them."""
    return await ledger_steps.delete_person_tasks_by_user(org, await folded_spellings(org, user_id))


async def _step_scrub_schema_checks_by_user(org: str, user_id: str) -> int:
    """The user as the principal that wrote a schema-check row, under every spelling the
    directory ties to them. The rows stay."""
    return await ledger_steps.scrub_schema_checks_by_user(org, await folded_spellings(org, user_id))


async def _step_scrub_entity_decisions_by_user(org: str, user_id: str) -> int:
    """The user as the principal that made or revoked an identity decision, under every
    spelling the directory ties to them. The decisions stay, in force or revoked as they
    were."""
    return await ledger_steps.scrub_entity_decisions_by_user(
        org, await folded_spellings(org, user_id)
    )


async def _step_revoke_grants_by_user(org: str, user_id: str) -> int:
    """Every grant naming the user as a principal, `user:<user_id>`, revoked
    (which moves the watermark) and then deleted; then the user's id off the
    grants they gave others and the invitations they made. Returns the grants revoked."""
    from server.identity.app.grants import forget_granter, revoke_subject
    from server.identity.app.invites import forget_maker
    from server.memory.app.provenance import writer_actor

    principal = "user:" + user_id
    revoked = await revoke_subject(org, principal, actor=writer_actor("-"))
    await forget_granter(org, principal)
    await forget_maker(org, principal)
    await principal_steps.delete_grant_rows_of_user(org, user_id)
    return revoked


async def _step_remove_from_groups_by_user(org: str, user_id: str) -> int:
    """Each group under the claim a SCIM change of it holds, so a PATCH that
    read the group first cannot put the user back."""
    removed = 0
    groups = await principal_steps.groups_of_user(org, user_id)
    if not groups:
        return 0
    async with grant_cache.announced(org, kind=grant_cache.GROUPS):
        for group_id in groups:
            async with group_change(org, group_id):
                removed += await principal_steps.remove_from_group(org, group_id, user_id)
    return removed


async def _step_retire_personal_collection_by_user(org: str, user_id: str) -> int:
    """Under its directory row's claim, which `namespace.delete` holds too."""
    from server.auth.authz import identity_write

    async with account_change(org, personal_name(org, "user:" + user_id)):
        with identity_write(org):
            return await principal_steps.retire_personal_collection_by_user(org, user_id)


async def _step_retire_knowledge_sources_by_ns(org: str, namespace: _NS) -> int:
    """First of all, so no source writes back what the later steps erase."""
    return await retire_sources_of(org, namespaces_of(namespace), wait_s=_SOURCE_RETIRE_WAIT_S)


async def _step_revoke_worker_credentials_by_ns(org: str, namespace: _NS) -> int:
    """Before the step that deletes the namespace's worker account rows, the only record
    of where a person's upstream token is: each account's worker deletes the token, and
    the step fails, to run again, while one has not confirmed. The account table exists
    only under the Postgres authority."""
    from server.core import pg

    if not pg.enabled():
        return 0
    return await revoke_for_namespaces(org, namespaces_of(namespace), wait_s=REVOKE_WAIT_S)


async def _mirrors_of(
    org: str, namespace: _NS, *, live_only: bool = False, ch: _CHClient | None = None
) -> dict[str, str]:
    """The named namespaces' mirrors (`knowledge_mirrors.mirrors_of`), read from every
    replica's writes; a mirror has none of its own."""
    if not (named := [ns for ns in namespaces_of(namespace) if not is_mirror_name(ns)]):
        return {}
    with sequential_reads():
        return await knowledge_mirrors.mirrors_of(org, named, live_only=live_only, ch=ch)


@asynccontextmanager
async def erased_scope(
    org: str, scope_type: str, scope_value: _NS, *, ch: _CHClient | None = None
) -> AsyncIterator[_NS]:
    """The scope a namespace step erases and a census counts: when it holds a mirror,
    every named namespace and every mirror they have had."""
    names = namespaces_of(scope_value) if scope_type == "namespace" else []
    mirrors = list(await _mirrors_of(org, names, ch=ch))
    if not mirrors and not any(is_mirror_name(ns) for ns in names):
        yield scope_value
        return
    # A scope that names one of its own mirrors lists it once.
    yield list(dict.fromkeys([*names, *mirrors]))


async def _step_forget_mirrors_by_ns(org: str, namespace: _NS) -> int:
    """After every Loom step that erases a mirror's rows, before the backends and the
    census: writes the named namespaces' live mirrors `deleted`, so the name registered
    again gets a new one; a scope of only mirrors forgets none."""
    found = await _mirrors_of(org, namespace, live_only=True)
    await knowledge_mirrors.forget_mirrors(org, found)
    return len(found)


async def _step_forget_collection_owner_by_user(org: str, user_id: str) -> int:
    """Under each directory row's claim, then the tree's, so neither a
    `namespace.delete` nor a move that lands meanwhile writes back what it read."""
    from server.auth.authz import identity_write

    async with AsyncExitStack() as held:
        for namespace in await principal_steps.collections_created_by(org, user_id):
            await held.enter_async_context(account_change(org, namespace))
        await held.enter_async_context(collections_change(org))
        # The tree cache holds parents; the person memo also reads these owners.
        with identity_write(org):
            return await principal_steps.forget_collection_owner_by_user(org, user_id)


async def _step_delete_documents_by_user(org: str, user_id: str) -> int:
    """The user's originals first, as `_step_delete_documents_by_ns`, then the documents
    they wrote, then their name where another writer's document names them as its
    publisher from a draft, its protector or the reviewer of its hidden passages: in the
    Postgres authority's heads and owed rows first, then on ClickHouse's versions."""
    await memory_steps.erase_blobs_by_user(org, user_id)
    await memory_steps.delete_ingestions_by_user(org, user_id)
    n = await memory_steps.delete_documents_by_user(org, user_id)
    spellings = await folded_spellings(org, user_id)
    # Both scrubs carry the legal-hold filter: a held document keeps the names.
    await pg_steps.scrub_pg_document_people(org, spellings)
    return n + await living_steps.scrub_document_people(org, spellings)


async def _step_scrub_decision_sources_by_user(org: str, user_id: str) -> int:
    return await lineage_steps.scrub_user_edges(org, user_id)


async def _step_delete_decision_sources_by_ns(org: str, namespace: _NS) -> int:
    """Delete the edges of the namespace's decisions, then stamp the other namespaces'
    edges quoting its documents."""
    deleted = await lineage_steps.delete_edges_by_namespace(org, namespace)
    return deleted + await lineage_steps.scrub_cross_edges(org, namespace)


async def _step_erase_blobs_by_ns(org: str, namespace: _NS) -> int:
    """Delete the uploaded originals of the namespace(s), stamp
    `blob_erased_at` on their documents, then delete the record of who
    uploaded them. Returns the originals deleted."""
    n = await memory_steps.delete_document_blobs_by_namespace(org, namespace)
    await memory_steps.stamp_blobs_erased(org, namespace)
    await memory_steps.delete_blob_uploads_by_namespace(org, namespace)
    return n


_INDEX_RESET_ACTOR = "process:erasure"
_Sleep = Callable[[float], Awaitable[None]]


async def _wait_out_fill(
    spec: IndexSpec, org: str, namespaces: Sequence[str] | None, sleep: _Sleep
) -> None:
    """Wait until no fill statement of these namespaces' index builds can still commit,
    or of every namespace of the org for None: one that read a source row before the
    step that removed it ended would write its vector back after the drop. Nothing,
    unless a build filled inside the statement's time limit."""
    wait_s = await index_state.fill_wait_seconds(spec, org, namespaces)
    if wait_s > 0:
        await sleep(wait_s)


async def _drop_index_by_user(spec: IndexSpec, org: str, user_id: str, sleep: _Sleep) -> int:
    """The whole index of every namespace that holds a vector of the user, asked to be
    built again before the drop and after it. The first request stops the build's
    fill and marks the drop as to come; the second makes a build that overlapped the
    drop one no search may use. A saga that stopped between the two finds its
    namespaces by the first request when it resumes. Before it reads which namespaces
    hold the user's vectors it waits out every fill statement of the org: one that
    read the user's source rows before the earlier steps removed them has then
    committed, so the namespace it filled is among them, and one that started later
    copies no row of the user. That is the step's one wait for a fill, a fill time limit
    at most: a statement that commits after the drop holds no vector of the user, and
    the build the second request starts drops what it wrote. Between the first request
    and the drop the step waits `SEARCH_HOLD_SECONDS`: a search that read the state
    before that request may still read the index, and a dropped partition would answer
    it with none of the other users' rows. The user's own rows are retired by then, so
    no search returns one meanwhile."""
    table = spec.index_table
    await _wait_out_fill(spec, org, None, sleep)
    namespaces = sorted(
        {
            *await index_vector_steps.namespaces_of_user(org, user_id, table=table),
            *await index_state.pending_drops(spec, org),
        }
    )
    if not namespaces:
        return 0
    await index_state.request_reset(
        spec, org, namespaces, RESET_ERASURE, actor=_INDEX_RESET_ACTOR, drop=DROP_PENDING
    )
    await sleep(SEARCH_HOLD_SECONDS)
    dropped = await index_vector_steps.drop_partitions_by_namespace(org, namespaces, table=table)
    await index_state.request_reset(
        spec, org, namespaces, RESET_ERASURE, actor=_INDEX_RESET_ACTOR, drop=DROP_DONE
    )
    return dropped


async def _drop_index_by_ns(spec: IndexSpec, org: str, namespace: _NS, sleep: _Sleep) -> int:
    """The namespace's whole index, after the same wait, then its index state: no
    method row is left to say the erased namespace has an index."""
    await _wait_out_fill(spec, org, namespaces_of(namespace), sleep)
    dropped = await index_vector_steps.drop_partitions_by_namespace(
        org, namespace, table=spec.index_table
    )
    await ledger_steps.delete_index_state_by_namespace(org, namespace, table=spec.state_table)
    return dropped


async def _wait_out_terms_fill(org: str, namespaces: Sequence[str] | None, sleep: _Sleep) -> None:
    """Wait until no fill statement of the postings worker in these namespaces can
    still write a posting, or in any namespace of the org for None: one that read a
    chunk before `chunks.supersede` ended would write its postings after the delete.
    The worker records each fill statement's start before it sends it, and a statement
    that starts later reads no erased chunk. Nothing, unless a namespace filled inside
    the fence."""
    wait_s = await memory_steps.chunk_terms_fill_wait_seconds(org, namespaces)
    if wait_s > 0:
        await sleep(wait_s)


async def _step_erase_chunk_terms_by_user(
    org: str, user_id: str, *, sleep: _Sleep = asyncio.sleep
) -> int:
    """The postings of the user's chunks, once no fill statement of the org that began
    before the chunk step ended can still write one."""
    await _wait_out_terms_fill(org, None, sleep)
    return await memory_steps.delete_chunk_terms_by_user(org, user_id)


async def _step_erase_chunk_terms_by_ns(
    org: str, namespace: _NS, *, sleep: _Sleep = asyncio.sleep
) -> int:
    """The namespace's postings, after the same wait on its own fill statements."""
    await _wait_out_terms_fill(org, namespaces_of(namespace), sleep)
    return await memory_steps.delete_chunk_terms_by_namespace(org, namespace)


async def delete_chunk_terms_of_fill(
    org: str, namespace: str, *, ch: _CHClient | None = None
) -> bool:
    """Every posting of the namespace, for the postings worker's answer to a reset: the
    term rows, then every row once none is left, as the namespace's erasure deletes
    them. The rows are derived from chunks `loom.chunks` still holds, and the worker
    writes them again. False when a chunk written during the delete kept term rows: the
    chunk rows stay, and a sweep would read their chunks as filled."""
    _rows, every = await memory_steps.delete_namespace_chunk_terms(org, namespace, ch=ch)
    return every


async def _step_drop_chunk_vectors_by_user(
    org: str, user_id: str, *, sleep: _Sleep = asyncio.sleep
) -> int:
    """The document index of every namespace that holds a chunk of the user
    (`_drop_index_by_user`), after `chunks.supersede`."""
    return await _drop_index_by_user(DOCUMENT_INDEX, org, user_id, sleep)


async def _step_drop_chunk_vectors_by_ns(
    org: str, namespace: _NS, *, sleep: _Sleep = asyncio.sleep
) -> int:
    """The namespace's document index and its state (`_drop_index_by_ns`). A namespace
    with an active legal hold keeps its index state: its partitions are dropped and the
    build refills them from the chunks the hold kept (`rebuild_document_index`). No
    statement deletes a vector row: the table is partitioned by namespace and carries an
    HNSW index, so a row delete would rewrite every part."""
    names = namespaces_of(namespace)
    f = current_doc_filter()
    if f is not None and f.mode == "include":
        held = names
    else:
        held = await held_steps.held_namespaces(org, "namespace", names)
    if not held:
        return await _drop_index_by_ns(DOCUMENT_INDEX, org, namespace, sleep)
    others = [n for n in names if n not in held]
    dropped = await rebuild_document_index(org, held, sleep=sleep)
    if others:
        dropped += await _drop_index_by_ns(DOCUMENT_INDEX, org, others, sleep)
    return dropped


async def rebuild_document_index(
    org: str, namespaces: Sequence[str], *, sleep: _Sleep = asyncio.sleep
) -> int:
    """Drop the document index of `namespaces` and have it built again from their live
    chunks, keeping its state: the sequence `_drop_index_by_user` runs (a fill wait, a
    reset request marking the drop, `SEARCH_HOLD_SECONDS`, the partition drop, the
    request that makes an overlapping build one no search uses). For a namespace whose
    held documents stay while the erasure or a release deletes the others."""
    names = sorted(set(namespaces))
    if not names:
        return 0
    spec = DOCUMENT_INDEX
    await _wait_out_fill(spec, org, names, sleep)
    await index_state.request_reset(
        spec, org, names, RESET_ERASURE, actor=_INDEX_RESET_ACTOR, drop=DROP_PENDING
    )
    await sleep(SEARCH_HOLD_SECONDS)
    dropped = await index_vector_steps.drop_partitions_by_namespace(
        org, names, table=spec.index_table
    )
    await index_state.request_reset(
        spec, org, names, RESET_ERASURE, actor=_INDEX_RESET_ACTOR, drop=DROP_DONE
    )
    return dropped


# The steps that delete rows of a document table (`mutations.DOC_FILTER_KINDS`): every one
# runs beside legal holds, and the release runner runs exactly these for released
# documents (`chunk_vectors.drop` aside, which keeps a held namespace's index state).
DOCUMENT_STEPS: frozenset[str] = frozenset(
    {
        "pg_knowledge.delete",
        "chunks.supersede",
        "chunk_terms.erase",
        "chunk_vectors.drop",
        "documents.tombstone",
        "living_documents.delete",
        "document_drafts.delete",
        "discussion_turns.delete",
        "discussion_turns.delete_by_user",
    }
)


async def beside_holds(
    org: str,
    scope_type: str,
    scope: str | Sequence[str],
    run: Callable[[], Awaitable[int]],
    *,
    user_id: str = "",
    ch: _CHClient | None = None,
) -> int:
    """Run a document step so that it skips the documents a legal hold covers: with no
    held document as it always ran; with the held ones' keys fitting one filter, once
    under it; else once outside the held namespaces and once per page of their erasable
    documents. HoldsUnreadable when the holds cannot be read: the step fails, and the
    saga runs it again. `ch`: the client the step itself writes through."""
    held_ns = await held_steps.held_namespaces(org, scope_type, scope, ch=ch)
    if not held_ns:
        return await run()
    spellings = await folded_spellings(org, user_id) if scope_type == "user_id" else []
    held = await held_steps.held_scope(
        org, scope_type, scope, user_id=user_id, spellings=spellings, held_ns=held_ns, ch=ch
    )
    if held.empty():
        return await run()
    if (f := held_steps.exclusion(held)) is not None:
        with doc_filter_scope(f):
            return await run()
    with doc_filter_scope(DocFilter(mode="outside", namespaces=held.namespaces)):
        n = await run()
    async for page in held_steps.erasable_pages(
        org, scope_type, scope, held, user_id=user_id, spellings=spellings, ch=ch
    ):
        with doc_filter_scope(page):
            n += await run()
    return n


async def record_held_waits(
    org: str,
    scope_type: str,
    scope: str | Sequence[str],
    *,
    erasure_id: str,
    user_id: str = "",
) -> int:
    """The `erasure_hold_waits.record` step: one wait row per held document of the scope
    that still holds a row in it, with the holds covering it, so the release leg finishes
    the erasure for it once they are released. The rows written."""
    from server.erasure.app import hold_waits
    from server.knowledge.app import legal_holds

    user = scope_type == "user_id"
    kind = "user_id" if user else "namespace"
    held_ns = await held_steps.held_namespaces(org, kind, scope)
    if not held_ns:
        return 0
    spellings = await folded_spellings(org, user_id) if user else []
    held = await held_steps.held_scope(
        org, kind, scope, user_id=user_id, spellings=spellings, held_ns=held_ns
    )
    written = 0
    for ns in held.namespaces:
        names = {uri: name for ns_, uri, name in held.docs if ns_ == ns}
        if not names:
            continue
        hs = await legal_holds.held_set(org, ns)
        by_tags = await legal_holds.held_documents(org, ns, sorted(names), held=hs)
        holds = {
            uri: by_tags.get(uri) or hs.covers(name or None, uri) for uri, name in names.items()
        }
        written += await hold_waits.record_waits(
            org,
            ns,
            erasure_id,
            scope_type,
            holds,
            reference="",
            user_id=user_id if user else "-",
            source_names=names,
        )
    return written


async def _step_drop_memory_vectors_by_user(
    org: str, user_id: str, *, sleep: _Sleep = asyncio.sleep
) -> int:
    """The memory index of every namespace that holds a vector or a memory row of the
    user (`_drop_index_by_user`): a summary or a shared copy built from the user's
    memories is a search document of another identity in their namespace."""
    return await _drop_index_by_user(MEMORY_INDEX, org, user_id, sleep)


async def _step_drop_memory_vectors_by_ns(
    org: str, namespace: _NS, *, sleep: _Sleep = asyncio.sleep
) -> int:
    """The namespace's memory index and its state (`_drop_index_by_ns`)."""
    return await _drop_index_by_ns(MEMORY_INDEX, org, namespace, sleep)


async def drop_chunk_vectors_without_index(org: str, namespace: str) -> int:
    """The index rows of a namespace that has no index: what a write left that put its
    rows in after the step above, or under a method that was turned off and whose
    index the build has dropped since. No search reads them and no build fills them,
    so there is no wait, and no reset unless the caller finds the method turned on
    once the drop is done. The caller leaves an index the build has still to drop to
    the build (`vector_index.drop_to_come`): a search may still read that one."""
    return await index_vector_steps.drop_partitions_by_namespace(org, namespace)


async def drop_chunk_vectors_of_build(org: str, namespace: str) -> int:
    """Every partition of the namespace in the index table, for the index build: before
    it copies the namespace's chunks again, once the method is turned off, and for a
    namespace that holds index rows and no method row. The build waits out its own
    fill statements before it calls this; the rows are copies of chunks `loom.chunks`
    still holds."""
    return await index_vector_steps.drop_partitions_by_namespace(org, namespace)


async def delete_chunk_vector_build_row(org: str, namespace: str) -> None:
    """The `build` row of a namespace that holds no `method` row: what an index build
    left that wrote it after an erasure deleted the namespace's state."""
    await ledger_steps.delete_index_build_row(org, namespace)


async def drop_memory_vectors_of_build(org: str, namespace: str) -> int:
    """Every partition of the namespace in `loom.memory_vectors`, for the memory index
    build, as `drop_chunk_vectors_of_build` is for the document index: the rows are
    copies of vectors `loom.memory_embeddings` still holds."""
    return await index_vector_steps.drop_partitions_by_namespace(
        org, namespace, table=MEMORY_INDEX.index_table
    )


async def delete_memory_vector_build_row(org: str, namespace: str) -> None:
    """The memory index's `build` row of a namespace that holds no `method` row."""
    await ledger_steps.delete_index_build_row(org, namespace, table=MEMORY_INDEX.state_table)


UserStep = tuple[str, Callable[[str, str], Awaitable[int]]]
NamespaceStep = tuple[str, Callable[[str, _NS], Awaitable[int]]]
# A session step takes (org, namespace, session id).
SessionStep = tuple[str, Callable[[str, str, str], Awaitable[int]]]


async def _step_forget_copy_by_ns(org: str, namespace: _NS) -> int:
    """The namespace's rows out of a `loom authority migrate` pre-copy, if one exists."""
    from server.core import authority_copy

    if (copy := await authority_copy.marker()) is None:
        return 0
    return await authority_copy.forget(
        copy, org, [namespace] if isinstance(namespace, str) else namespace
    )


async def _step_forget_copy_by_user(org: str, user_id: str) -> int:
    """The user's namespaces out of a `loom authority migrate` pre-copy, if one exists;
    counts the user's own rows."""
    from server.core import authority_copy

    if (copy := await authority_copy.marker()) is None:
        return 0
    return await authority_copy.forget_user(copy, org, user_id)


# The steps that run after the memory steps; each deletes its own tables.
_LATE_STEPS_NS: tuple[NamespaceStep, ...] = (
    ("conversations.tombstone", ledger_steps.delete_conversations_by_namespace),
    ("context_blobs.tombstone", ledger_steps.delete_context_blobs_by_namespace),
    ("session_briefs.delete", ledger_steps.delete_session_briefs_by_namespace),
    ("memory_exposures.delete", ledger_steps.delete_memory_exposures_by_namespace),
    ("read_receipts.delete", ledger_steps.delete_read_receipts_by_namespace),
    ("memory_usage_events.delete", _step_delete_usage_events_by_ns),
    ("search_trace_log.delete", ledger_steps.delete_search_trace_log_by_namespace),
    ("code_search_trace.delete", ledger_steps.delete_code_search_trace_by_namespace),
    ("search_misses.delete", ledger_steps.delete_search_misses_by_namespace),
    ("knowledge_gaps.delete", ledger_steps.delete_knowledge_gaps_by_namespace),
    ("knowledge_reports.delete", ledger_steps.delete_knowledge_reports_by_namespace),
    ("corrections.delete", ledger_steps.delete_corrections_by_namespace),
    ("events.delete", ledger_steps.delete_events_by_namespace),
    ("memory_drops.delete", ledger_steps.delete_memory_drops_by_namespace),
    ("delete_version_checks.delete", ledger_steps.delete_delete_version_checks_by_namespace),
    ("memory_webhook_outbox.delete", ledger_steps.delete_memory_webhook_outbox_by_namespace),
    ("learnings_queue.delete", ledger_steps.delete_learnings_queue_by_namespace),
    ("namespace_guides.delete", ledger_steps.delete_namespace_guides_by_namespace),
    ("stewardship.delete", ledger_steps.delete_stewardship_by_namespace),
    ("decision_reviews.delete", ledger_steps.delete_decision_reviews_by_namespace),
    ("schema_checks.delete", ledger_steps.delete_schema_checks_by_namespace),
    ("skills.delete", ledger_steps.delete_skills_by_namespace),
    ("knowledge_suites.delete", ledger_steps.delete_knowledge_suites_by_namespace),
    ("tasks.delete", ledger_steps.delete_tasks_by_namespace),
    ("agent_runs.delete", ledger_steps.delete_agent_runs_by_namespace),
    ("run_ledger.delete", ledger_steps.delete_run_ledger_by_namespace),
    ("curation.tombstone", ledger_steps.delete_curation_by_namespace),
    ("consolidation_runs.delete", ledger_steps.delete_consolidation_runs_by_namespace),
    ("projection_failures.delete", ledger_steps.delete_projection_failures_by_namespace),
    ("idempotency.delete", ledger_steps.delete_idempotency_by_namespace),
    ("instance_transfers.drop", ledger_steps.drop_instance_transfers),
    ("code_index.purge", _step_purge_code_index_by_ns),
)
_LATE_STEPS_USER: tuple[UserStep, ...] = (
    ("tasks.delete", ledger_steps.delete_task_events_by_user),
    ("conversations.tombstone", ledger_steps.delete_conversations_by_user),
    ("context_blobs.tombstone", ledger_steps.delete_context_blobs_by_user),
    ("session_briefs.delete", ledger_steps.delete_session_briefs_by_user),
    ("memory_exposures.delete", ledger_steps.delete_memory_exposures_by_user),
    ("read_receipts.delete", _step_delete_read_receipts_by_user),
    ("code_search_trace.delete", _step_delete_code_search_trace_by_user),
    ("search_misses.delete", _step_delete_search_misses_by_user),
    ("knowledge_reports.delete", _step_delete_knowledge_reports_by_user),
    ("corrections.delete", _step_delete_corrections_by_user),
    ("events.delete", ledger_steps.delete_events_by_user),
    ("delete_version_checks.delete", ledger_steps.delete_delete_version_checks_by_user),
    ("memory_webhook_outbox.delete", ledger_steps.delete_memory_webhook_outbox_by_user),
    ("agent_runs.delete", ledger_steps.delete_agent_runs_by_user),
    ("run_ledger.delete", _step_delete_run_ledger_by_user),
    ("learnings_queue.delete", ledger_steps.delete_learnings_queue_by_user),
    ("consolidation_runs.delete", ledger_steps.delete_consolidation_runs_by_user),
    ("projection_failures.delete", ledger_steps.delete_projection_failures_by_user),
    # Org-wide, not by the stamped subject: a replay a service account stored
    # while acting for the user carries the user's text under the account's
    # subject. A cache, so deleting more costs only misses.
    ("idempotency.delete", ledger_steps.delete_idempotency_by_user),
    # Org-wide: a stored bundle holds the user's rows among the org's others.
    ("instance_transfers.drop", ledger_steps.drop_instance_transfers),
)


# The Postgres authority's own steps, each marking itself in `erasure_ledger.pg_steps`.
PG_ONLY_STEPS = frozenset(
    {"pg_memory.delete", "pg_knowledge.delete", "pg_cell_jobs.delete", "pg_suites.delete"}
)

# The steps only a Postgres-authority saga runs: those, the capture of what the
# deliveries `pg_memory.delete` removed landed, and the revocation of the worker
# credentials its account rows name. The last marks nothing in Postgres and no restore
# replays it: a worker's secret mount is not a restored store.
PG_AUTHORITY_STEPS = PG_ONLY_STEPS | {"memory.refusals.delivered", "worker_credentials.revoke"}


# The steps only a ClickHouse-authority saga runs: the removal from a `loom authority
# migrate` pre-copy, which under the Postgres authority is the authority itself.
CH_AUTHORITY_STEPS = frozenset({"authority_copy.forget"})


def authority_steps[StepT: tuple[str, Any]](steps: tuple[StepT, ...]) -> list[StepT]:
    """The steps a saga runs: each authority's own steps only under that authority."""
    from server.core import pg

    other = CH_AUTHORITY_STEPS if pg.enabled() else PG_AUTHORITY_STEPS
    return [s for s in steps if s[0] not in other]


# The loom-side steps of a user erasure over (org, user_id), in saga order.
# The step names are stored in the ledger's `steps_completed`: renaming one
# makes a resumed saga run it again.
USER_STEPS: tuple[UserStep, ...] = (
    ("memory.refusals", refusal_steps.capture_user),
    # First: the authority's copy, then the wait for its publishers, so every
    # ClickHouse copy the steps below look for has landed.
    ("pg_memory.delete", pg_steps.delete_pg_memory_by_user),
    # The one capture of what a delivery writes, once nothing a removed delivery sent can
    # still land.
    ("memory.refusals.delivered", refusal_steps.capture_delivered_by_user),
    ("pg_knowledge.delete", pg_steps.delete_pg_knowledge_by_user),
    # The jobs carrying the user's content, before any ClickHouse step: it waits out the
    # leases of the runs it fences.
    ("pg_cell_jobs.delete", pg_steps.delete_pg_cell_jobs_by_user),
    ("memory.tombstone", memory_steps.tombstone_memory_by_user),
    # The summaries built from the user's memories, under another identity: retired
    # with the user's rows, before the steps that remove what was derived from either.
    ("consolidated.tombstone", graph_steps.tombstone_consolidated_dependents_by_user),
    # The search rows of the user, of those summaries and of the shared copies of either,
    # once neither can be promoted again: the copies' are found through the copies.
    ("memory_embeddings.tombstone", graph_steps.delete_search_rows_by_user),
    ("code_links.delete", _step_delete_code_links_by_user),
    ("working_memory.tombstone", memory_steps.delete_working_memory_by_user),
    # The copies' search rows again, then the copies: a checkpoint that names
    # `memory_embeddings.tombstone` from a build where it took only the user's own rows
    # leaves the copies' rows to this step.
    ("shared.tombstone", memory_steps.delete_shared_by_user),
    # The history a read at a past record time serves a shared copy from.
    ("shared_versions.delete", memory_steps.delete_shared_versions_by_user),
    # The memory index's partitions of every namespace that holds a vector or a memory
    # row of the user, after the last step that removes the search documents they are
    # copies of, and before `memory.retire`, which deletes those memory rows.
    ("memory_vectors.drop", _step_drop_memory_vectors_by_user),
    ("agent_events.scrub", _step_scrub_events_by_user),
    ("memory_usage_events.scrub", _step_scrub_usage_labels_by_user),
    ("derived_facts.delete", memory_steps.delete_derived_facts_by_user),
    ("memory_reinforcement.delete", memory_steps.delete_memory_reinforcement_by_user),
    ("raw_evidence.delete", memory_steps.delete_raw_evidence_by_user),
    ("memory_chunks.tombstone", memory_steps.delete_memory_chunks_by_user),
    ("source_links.tombstone", graph_steps.delete_source_links_by_user),
    ("entity_vectors.delete", graph_steps.delete_entity_vectors_by_user),
    # The alias map rows and upgrade entries of the names only the user's rows held, read
    # from those rows before the links below and `memory.retire` delete them.
    ("entity_names.prune", memory_steps.prune_entity_names_by_user),
    # With the links, the triples, edges and community rows only this user's memories (or
    # summaries of them) carried, read from the links first.
    ("graph_links.delete", graph_steps.delete_graph_links_by_user),
    # The answer text that quoted the user's memories or a summary of them: the
    # exact-prompt cache, the precedents and code.ask's answer cache, by the keys each
    # row was shown. After the summaries' tombstone, so no new answer can quote one.
    ("llm_response_cache.delete", graph_steps.delete_llm_response_cache_by_user),
    ("ask_precedents.delete", graph_steps.delete_ask_precedents_by_user),
    ("code_answers.delete", graph_steps.delete_code_answers_by_user),
    # After the cache steps, which read a summary's history.
    ("memory_versions.delete", memory_steps.delete_memory_versions_by_user),
    ("summaries.tombstone", graph_steps.delete_summaries_by_user),
    ("records.tombstone", graph_steps.delete_records_by_user),
    ("session_outcomes.delete", memory_steps.delete_session_outcomes_by_user),
    # Last of the steps that find rows by the user's memory keys: the memory rows are
    # deleted here, not in `memory.tombstone`, so those steps can read them. It also deletes
    # the search rows and shared copies written since, the user's included, then rebuilds
    # the spelling counts of the user's namespaces.
    ("memory.retire", graph_steps.retire_memory_by_user),
    # The knowledge the user wrote, in any namespace of the org; chunks first, as for a
    # namespace.
    ("chunks.supersede", memory_steps.delete_chunks_by_user),
    # The postings of the user's chunks, found by their chunk rows and not through
    # loom.chunks, whose rows the step above deleted. The step first waits out a fill
    # statement of the postings worker that began before the step above ended.
    ("chunk_terms.erase", _step_erase_chunk_terms_by_user),
    # The index table's partitions of every namespace that holds a row of the user,
    # after the chunks they are copies of.
    ("chunk_vectors.drop", _step_drop_chunk_vectors_by_user),
    # The lineage edges quoting the user's documents, stamped `erasure` with no text:
    # after the chunks (nothing new is mined from them) and before the documents step,
    # while the documents still name an edge written before its `doc_user_id` was known.
    ("decision_sources.scrub", _step_scrub_decision_sources_by_user),
    ("documents.tombstone", _step_delete_documents_by_user),
    # After the documents, as the parse records: a draft held after this step is residue
    # the census finds, and a resumed saga runs it again.
    ("document_drafts.delete", _step_delete_document_drafts_by_user),
    # After the documents: a parse that read a document before its delete and wrote
    # after this step is residue the census finds, and a resumed saga runs it again.
    ("living_documents.delete", _step_delete_living_documents_by_user),
    # After the documents, as the step above: a map written by a write that read its
    # document before the tombstone is residue the census finds.
    ("discussion_turns.delete_by_user", _step_delete_discussion_turns_by_user),
    # The user as a principal (`user:<user_id>`): what a grant, a group or the
    # tree still says about them.
    ("grants.revoke", _step_revoke_grants_by_user),
    # An assignment made after the step can name the user again: the census counts that
    # row, and a resumed saga runs the step again.
    ("stewardship.scrub", _step_scrub_stewardship_by_user),
    # A review written after the step can name the user again: the census counts that
    # row, and a resumed saga runs the step again.
    ("decision_reviews.scrub", _step_scrub_decision_reviews_by_user),
    # A definition written after the step can name the user again: the census counts
    # that row, and a resumed saga runs the step again.
    ("schema_checks.scrub", _step_scrub_schema_checks_by_user),
    # An identity decision made after the step can name the user again: the census counts
    # that row, and a resumed saga runs the step again.
    ("entity_decisions.scrub", _step_scrub_entity_decisions_by_user),
    # The reminder and question tasks that name the user. A transition a person makes
    # after the step can write a row version that still holds the brief: the census
    # counts it, and a resumed saga runs the step again.
    ("tasks.person_delete", _step_delete_person_tasks_by_user),
    ("groups.remove_member", _step_remove_from_groups_by_user),
    ("personal.retire", _step_retire_personal_collection_by_user),
    ("collections.forget_owner", _step_forget_collection_owner_by_user),
    # Last of the counted steps, after the scrub: a refresh of the table that
    # read the ledger before the scrub landed has most likely finished by now.
    # That is a bound in time, not an order: one still running could write the
    # row back, and the user's later calls write a new one.
    ("subject_last_seen.delete", memory_steps.delete_last_seen_by_user),
    *_LATE_STEPS_USER,
    # After every step that removes memory content: the pre-copy's next pass copies the
    # user's namespaces again from what they left.
    ("authority_copy.forget", _step_forget_copy_by_user),
)

# The loom-side steps of a namespace erasure over (org, namespace or list), in
# saga order. Names as for USER_STEPS.
NAMESPACE_STEPS: tuple[NamespaceStep, ...] = (
    ("memory.refusals", refusal_steps.capture_namespace),
    ("knowledge_sources.retire", _step_retire_knowledge_sources_by_ns),
    ("knowledge_source_push.delete", ledger_steps.delete_source_push_by_namespace),
    ("pg_memory.delete", pg_steps.delete_pg_memory_by_namespace),
    ("memory.refusals.delivered", refusal_steps.capture_delivered_by_namespace),
    # Before `pg_knowledge.delete` removes the account rows that name the tokens.
    ("worker_credentials.revoke", _step_revoke_worker_credentials_by_ns),
    ("pg_knowledge.delete", pg_steps.delete_pg_knowledge_by_namespace),
    ("pg_cell_jobs.delete", pg_steps.delete_pg_cell_jobs_by_namespace),
    ("query_history_sources.delete", ledger_steps.delete_query_history_by_namespace),
    ("memory.tombstone", memory_steps.delete_memory_by_namespace),
    ("memory_embeddings.tombstone", memory_steps.delete_embeddings_by_namespace),
    ("shared.tombstone", memory_steps.delete_shared_by_namespace),
    ("shared_versions.delete", memory_steps.delete_shared_versions_by_namespace),
    ("memory_versions.delete", memory_steps.delete_memory_versions_by_namespace),
    ("code_links.delete", _step_delete_code_links_by_ns),
    ("working_memory.tombstone", memory_steps.delete_working_memory_by_namespace),
    (
        "entity_canonical_map.tombstone",
        memory_steps.delete_entity_canonical_map_by_namespace,
    ),
    ("entity_name_keys.delete", memory_steps.delete_entity_name_keys_by_namespace),
    ("entity_decisions.delete", memory_steps.delete_entity_decisions_by_namespace),
    ("derived_facts.delete", memory_steps.delete_derived_facts_by_namespace),
    ("memory_reinforcement.delete", memory_steps.delete_memory_reinforcement_by_namespace),
    ("raw_evidence.delete", memory_steps.delete_raw_evidence_by_namespace),
    ("memory_chunks.tombstone", memory_steps.delete_memory_chunks_by_namespace),
    ("source_links.tombstone", graph_steps.delete_source_links_by_namespace),
    ("graph_links.delete", graph_steps.delete_graph_links_by_namespace),
    ("entity_graph.delete", graph_steps.delete_entity_graph_by_namespace),
    ("entity_vectors.delete", graph_steps.delete_entity_vectors_by_namespace),
    ("summaries.tombstone", graph_steps.delete_summaries_by_namespace),
    ("records.tombstone", graph_steps.delete_records_by_namespace),
    # The lineage edges of the namespace's decisions, and the text other namespaces'
    # edges quote of its documents.
    ("decision_sources.delete", _step_delete_decision_sources_by_ns),
    ("entity_communities.delete", graph_steps.delete_entity_communities_by_namespace),
    ("ask_precedents.delete", graph_steps.delete_ask_precedents_by_namespace),
    ("llm_response_cache.delete", graph_steps.delete_llm_response_cache_by_namespace),
    ("code_answers.delete", graph_steps.delete_code_answers_by_namespace),
    ("procedure_runs.delete", memory_steps.delete_procedure_runs_by_namespace),
    ("query_nodes.delete", memory_steps.delete_query_nodes_by_namespace),
    ("session_outcomes.delete", memory_steps.delete_session_outcomes_by_namespace),
    ("term_aggregates.delete", memory_steps.delete_term_aggregates_by_namespace),
    # The chunks go first; documents.tombstone then deletes the original blob bytes and
    # the whole-document rows.
    ("chunks.supersede", memory_steps.delete_chunks_by_namespace),
    # The postings of the namespace's chunks: the words of the text the step above deleted.
    ("chunk_terms.erase", _step_erase_chunk_terms_by_ns),
    ("chunk_vectors.drop", _step_drop_chunk_vectors_by_ns),
    ("memory_vectors.drop", _step_drop_memory_vectors_by_ns),
    ("documents.tombstone", _step_delete_documents_by_ns),
    ("document_drafts.delete", _step_delete_document_drafts_by_ns),
    ("living_documents.delete", _step_delete_living_documents_by_ns),
    ("legal_holds.release_erased", _step_release_erased),
    ("discussion_turns.delete", _step_delete_discussion_turns_by_ns),
    *_LATE_STEPS_NS,
    # The suites' Postgres rows, after `knowledge_suites.delete` deleted their ClickHouse
    # rows: a page of the boot's copy that read one of those has committed its copy by the
    # time this step holds the suite locks.
    ("pg_suites.delete", pg_steps.delete_pg_suites_by_namespace),
    # After every step that removes memory content: the pre-copy's next pass copies the
    # namespace again from what they left.
    ("authority_copy.forget", _step_forget_copy_by_ns),
    ("knowledge_source_listings.delete", ledger_steps.delete_source_listings_by_namespace),
    ("knowledge_group_members.delete", ledger_steps.delete_group_members_by_namespace),
    ("knowledge_mirrors.forget", _step_forget_mirrors_by_ns),
    # Last: a rule saved while the saga ran is deleted by it.
    ("copy_rules.delete", ledger_steps.delete_copy_rules_by_namespace),
)


async def _step_drop_transfers_of_session(org: str, namespace: str, session_id: str) -> int:
    """The org's stored instance-transfer bundles, as every erasure drops them: a bundle is
    one tar of the org's rows, this session's turns among them."""
    del session_id  # a bundle is dropped whole
    return await ledger_steps.drop_instance_transfers(org, namespace)


# The steps of a session erasure over (org, namespace, session id), in saga order. The
# names are those the namespace and user scopes use for the same tables, so a census row
# has one owner name in every scope. None is an authority's own step: a session's raw
# turns are only in ClickHouse, under either authority.
SESSION_STEPS: tuple[SessionStep, ...] = (
    ("conversations.tombstone", ledger_steps.delete_conversations_by_session),
    ("raw_evidence.delete", memory_steps.delete_raw_evidence_by_session),
    ("run_ledger.delete", ledger_steps.delete_run_ledger_by_session),
    ("instance_transfers.drop", _step_drop_transfers_of_session),
)
