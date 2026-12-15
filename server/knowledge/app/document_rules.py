"""A namespace's rules for its documents: the repository its documents describe when
nothing in a document names one (`document_repo`), whether automatic anchors are on
(`document_auto_anchors`), the address prefixes under which only a person may change a
document (`protected_prefixes`), and whether agents' text writes are held as drafts for a
person (`document_review`); and the review every document act passes (`judge`).

Every parse reads the anchor rules (`anchor_rules_of`); every agent's document act reads
the review rules (`rules_for_many`), never from a cache. `namespace.register` resolves the
rules a call names before it stores the namespace (`rules_change`), then sets those that
differ under the namespace's rules lease and records who switched automatic anchors and
who set each prefix; the anchor worker's reconcile leg then brings the namespace's
documents to the new rules, closing the marks of anchors the switch turned off in that
setter's name.

A person is a `human:` actor (`review_actor`, `document_review.is_person`): protection
holds agents' writes only. The acts only a person may take (changing protection, Agent
drafts or a collection's document rules, deciding a draft, reading hidden text with
`include_hidden`, choosing the hidden passages agents read with `hidden_visible`) pass
one test, `require_person`: the acting actor is a person and the call came over HTTP.
"""

from __future__ import annotations

import logging
from collections.abc import AsyncIterator, Collection, Iterable, Mapping, Sequence
from contextlib import asynccontextmanager, nullcontext
from dataclasses import dataclass
from datetime import datetime
from typing import Any, Literal

from server.auth import authz
from server.auth.machines import fleet_at
from server.auth.single_user import single_user_person
from server.code.app.repo_scope import repositories_by_id
from server.code.domain.index.remote import written_ref
from server.code.domain.index.repos import RegistryUnread
from server.core import ch_params, leases
from server.core.ch import get_client, sequential_reads
from server.core.datetimes import as_aware_utc, naive_utc_now_ms
from server.core.errors import (
    AuthInsufficientError,
    DocumentLockedError,
    LoomServerError,
    OverloadedError,
    ValidationError,
)
from server.knowledge.api.models_anchors import DocumentRulesOut, ProtectedPrefixOut
from server.knowledge.app import link_targets
from server.knowledge.app.code_readers import CodeReaders, readable_repo, repo_display_names
from server.knowledge.app.link_targets import Address, LinkPlan, ResolvedTarget
from server.knowledge.domain import document_review, mark_notes, review_rules
from server.knowledge.domain.document_review import (
    NO_RULES,
    ReviewRules,
    ScopeAct,
    Verdict,
    normalized_prefixes,
)
from server.knowledge.domain.mark_notes import ReaderVerdict
from server.knowledge.domain.sources import json_object
from server.knowledge.domain.text_owner import TextOwner, text_owner
from server.knowledge.store import document_anchors, document_rules, documents
from server.knowledge.store.document_rules import RULES_LEASE, RulesRow
from server.knowledge.store.documents import DocumentRow
from server.memory.app import provenance
from server.memory.domain import trust
from server.observability import audit, degradations, invocation, metrics
from server.operations.base import Role
from server.settings import settings

log = logging.getLogger(__name__)

RULES_LEASE_TTL_S = 30  # not a setting: one read and one insert
RULES_LEASE_WAIT_S = 5  # not a setting: another setter of the same namespace
RULES_UNREAD_RETRY_S = 5  # not a setting: the wait an unread rules row answers
ROLLOUT_RETRY_S = 30  # not a setting: the wait while a replica runs an older build

# The acts only a person may take, and the reason and text (a `mark_notes.REFUSALS` key)
# each act's refusal answers; a `person_only` refusal names its act in `refused_action`.
PersonAct = Literal[
    "protection", "prefixes", "include_hidden", "hidden_visible", "policy", "draft", "rules"
]
PersonRefusal = Literal["person_only", "include_hidden_person_only"]
_PERSON_REFUSALS: Mapping[PersonAct, tuple[PersonRefusal, str]] = {
    "protection": ("person_only", "protection_person_only"),
    "prefixes": ("person_only", "protection_person_only"),
    "include_hidden": ("include_hidden_person_only", "include_hidden_person_only"),
    "hidden_visible": ("person_only", "hidden_visible_person_only"),
    "policy": ("person_only", "policy_person_only"),
    "draft": ("person_only", "draft_person_only"),
    "rules": ("person_only", "rules_person_only"),
}


@dataclass(frozen=True)
class NamespaceAnchorRules:
    """What a namespace's rules decide about its documents' anchors."""

    document_repo: str = ""  # a repository id; '' none
    auto_anchors: bool = True
    set_by: str = ""  # who last switched `auto_anchors`
    set_at: datetime | None = None
    channel: str = ""
    document_repo_ref: str = ""  # `document_repo` as the administrator wrote it

    @classmethod
    def of(cls, row: RulesRow | None) -> NamespaceAnchorRules:
        if row is None:
            return cls()
        return cls(
            document_repo=row["document_repo"],
            auto_anchors=bool(row["document_auto_anchors"]),
            set_by=row["auto_anchors_set_by"],
            set_at=row["auto_anchors_set_at"],
            channel=row["auto_anchors_channel"],
            document_repo_ref=row["document_repo_ref"],
        )


async def anchor_rules_of(org: str, namespace: str) -> NamespaceAnchorRules:
    """The namespace's rules; a namespace without a row has no default repository and
    automatic anchors on."""
    return NamespaceAnchorRules.of((await document_rules.read(org, [namespace])).get(namespace))


@dataclass(frozen=True)
class RulesChange:
    """The rules a call sets, its repository resolved and its prefixes normalized; None
    keeps the stored value."""

    repo: Mapping[str, str] | None  # the `document_repo` columns; '' values clear it
    auto_anchors: bool | None
    protected_prefixes: Sequence[str] | None
    document_review: str | None = None


async def rules_change(
    org: str,
    *,
    document_repo: str | None,
    document_auto_anchors: bool | None,
    protected_prefixes: Sequence[str] | None,
    document_review: str | None = None,
) -> RulesChange | None:
    """The rules a call names ('' clears the repository); None when it names none. A
    repository the caller cannot read is refused as an unknown one is, and a prefix that
    is no address with 422 `prefixes` (`document_review.normalized_prefixes`)."""
    named = (document_repo, document_auto_anchors, protected_prefixes, document_review)
    if all(v is None for v in named):
        return None
    repo = await _repo_fields(org, document_repo) if document_repo is not None else None
    prefixes = None
    if protected_prefixes is not None:
        prefixes = normalized_prefixes(protected_prefixes)
    return RulesChange(repo, document_auto_anchors, prefixes, document_review)


async def set_namespace_rules(
    org: str, namespace: str, change: RulesChange, *, actor: str, channel: str
) -> DocumentRulesOut:
    """Store the rules `change` sets that differ from the stored ones under the
    namespace's rules lease, as the caller's identity tuple with `actor`
    (`review_setter`) as the setter, and have the reconcile leg bring its documents to
    changed anchor rules; a change that differs in nothing writes nothing. An agent's
    change that would close marks on protected documents or documents held for review is
    refused (`judge_scope_change`), and only a person changes the protected prefixes or
    Agent drafts. OverloadedError `rules_busy` while another setter holds the lease."""
    # it imports anchoring, which reads these rules
    from server.knowledge.app import anchor_reconcile

    async with _rules_held(org, namespace) as existing:
        now = naive_utc_now_ms()
        fields, prefixes = await _judged(org, namespace, existing, change, actor=actor, at=now)
        if not fields:
            return await served(existing, namespace)
        # the reconcile leg anchors by these two; the prefixes change no anchor
        anchors_changed = "document_repo" in fields or "document_auto_anchors" in fields
        if "document_auto_anchors" in fields:
            fields |= {
                "auto_anchors_set_by": actor,
                "auto_anchors_set_at": now,
                "auto_anchors_channel": channel,
            }
        if "document_review" in fields:
            fields |= {"review_set_by": actor, "review_set_at": now, "review_channel": channel}
        row = await _store_rules(org, namespace, existing, fields, actor=actor, at=now)
    if prefixes is not None and prefixes.changed:
        await audit.emit(
            "knowledge.protected_prefixes",
            org=org,
            namespace=namespace,
            actor=actor,
            subject={
                "added": list(prefixes.added),
                "removed": list(prefixes.removed),
                "channel": channel,
            },
        )
    if "document_review" in fields:
        await audit.emit(
            "knowledge.document_review",
            org=org,
            namespace=namespace,
            actor=actor,
            subject={
                "from": existing["document_review"] if existing is not None else "off",
                "to": fields["document_review"],
                "channel": channel,
            },
        )
    if anchors_changed:
        await anchor_reconcile.focus(org, namespace=namespace)
    return await served(row, namespace)


async def admit_rules_change(org: str, namespace: str, change: RulesChange, *, actor: str) -> None:
    """Refuse `change` as `set_namespace_rules` would, before its call stores anything:
    `namespace.register` stores the namespace before its rules, and the setter judges
    the change again under the lease, over the row it replaces."""
    with sequential_reads():
        existing = (await document_rules.read(org, [namespace])).get(namespace)
    await _judged(org, namespace, existing, change, actor=actor, at=naive_utc_now_ms())


@asynccontextmanager
async def _rules_held(org: str, namespace: str) -> AsyncIterator[RulesRow | None]:
    """Hold the namespace's rules lease and yield its stored rules row, read with
    sequential consistency. OverloadedError `rules_busy` while another setter holds it."""
    lease = RULES_LEASE.format(org=org, namespace=namespace)
    async with leases.holding(lease, ttl_s=RULES_LEASE_TTL_S, wait_s=RULES_LEASE_WAIT_S) as held:
        if not held:
            raise OverloadedError(
                "another change of these document rules is being stored; retry",
                retry_after_s=2,
                reason="rules_busy",
            )
        with sequential_reads():
            existing = (await document_rules.read(org, [namespace])).get(namespace)
        yield existing


async def _store_rules(
    org: str,
    namespace: str,
    existing: RulesRow | None,
    fields: Mapping[str, Any],
    *,
    actor: str,
    at: datetime,
) -> RulesRow:
    """Write `fields` over `existing` as the caller's identity tuple, `actor` the setter;
    the row written."""
    from server.knowledge.app.writes import authorship_of  # writes imports these rules

    author = authorship_of(agent="", session_id="", source_class=None)
    identity = {k: author[k] for k in ("agent", "user_id", "session_id")}
    row = document_rules.rules_row(
        org, namespace, existing, **fields, **identity, updated_by=actor, updated_at=at
    )
    await document_rules.write(row)
    return row


async def _judged(
    org: str,
    namespace: str,
    existing: RulesRow | None,
    change: RulesChange,
    *,
    actor: str,
    at: datetime,
) -> tuple[dict[str, Any], review_rules.PrefixesChange | None]:
    """The columns `change` sets to other values than `existing` holds, and what it does
    to the protected prefixes (None when it sends none), once judged: refused when it
    closes marks on protected documents for an agent (`_judge_rules_change`), or changes
    the prefixes or Agent drafts where only a person may (`_prefixes_change`,
    `_admit_policy`)."""
    stored = document_rules.rules_row(org, namespace, existing, updated_at=at)
    fields = _differing(stored, change)
    await _judge_rules_change(org, namespace, fields, actor=actor)
    prefixes = None
    if change.protected_prefixes is not None:
        prefixes = await _prefixes_change(
            stored["protected_prefixes"], change.protected_prefixes, actor=actor, at=at
        )
        if prefixes.changed:
            fields["protected_prefixes"] = list(prefixes.stored)
    if "document_review" in fields:
        await _admit_policy(fields["document_review"], actor=actor)
    return fields, prefixes


def _differing(stored: RulesRow, change: RulesChange) -> dict[str, Any]:
    """The anchor-rule and policy columns `change` sets to another value than `stored`
    holds."""
    wanted: dict[str, Any] = dict(change.repo or {})
    if change.auto_anchors is not None:
        wanted["document_auto_anchors"] = int(change.auto_anchors)
    if change.document_review is not None:
        wanted["document_review"] = change.document_review
    return {k: v for k, v in wanted.items() if stored[k] != v}  # type: ignore[literal-required]


async def _judge_rules_change(
    org: str, namespace: str, fields: Mapping[str, Any], *, actor: str
) -> None:
    """`judge_scope_change` for each change of `fields` that closes marks on the
    namespace's documents: automatic anchors turned off, the repository changed."""
    if fields.get("document_auto_anchors") == 0:
        await judge_scope_change(
            org, act="document_auto_anchors_off", actor=actor, namespaces=[namespace]
        )
    if "document_repo" in fields:
        await judge_scope_change(org, act="document_repo", actor=actor, namespaces=[namespace])


async def _prefixes_change(
    stored: Sequence[review_rules.StoredPrefix],
    normalized: Sequence[str],
    *,
    actor: str,
    at: datetime,
) -> review_rules.PrefixesChange:
    """What storing the `normalized` prefixes does to the stored ones: refused when it
    changes them and the caller is no person, or adds one before every replica enforces
    them."""
    change = review_rules.prefixes_change(stored, normalized, actor=actor, at=at)
    if change.changed:
        require_person("prefixes", actor=actor)
    if change.added:
        await require_review_ready(migration=document_review.PROTECTION_MIGRATION)
    return change


async def _admit_policy(sent: str, *, actor: str) -> None:
    """Refuse changing Agent drafts to `sent` when the caller is no person, or turning it
    on before every replica holds drafts."""
    require_person("policy", actor=actor)
    if sent != "off":
        await require_review_ready(migration=document_review.POLICY_MIGRATION)


async def _repo_fields(org: str, ref: str) -> dict[str, str]:
    """The stored form of a `document_repo` value: its id and the reference as written."""
    if not ref.strip():
        return {"document_repo": "", "document_repo_ref": ""}
    repo = await readable_repo(org, ref)
    if repo is None:
        raise ValidationError(
            f"document_repo: {written_ref(ref)} is unknown to this server, or you cannot read it",
            reason="repository_unknown",
            field="document_repo",
        )
    return {"document_repo": repo.repo_id, "document_repo_ref": written_ref(ref)}


CHILDREN_WITHOUT_MAX = 100  # not a setting: the child collections one answer names
_CHILDREN_PAGE = 500  # not a setting: the child collections one rules read covers


async def copy_rules(org: str, parent: str, namespace: str, *, actor: str, channel: str) -> bool:
    """Give the new collection `namespace` the rules of `parent`, its parent ('' at the top
    level), as the caller's identity tuple: the defaults when the parent holds none, so the
    name does not keep a row a create of it cut short after its copy left. False, writing
    nothing, when neither holds a row. Called by `collection.create` before the
    collection's tree row, so nothing admits a write to it before it holds them."""
    with sequential_reads():  # rules set on the parent a moment ago, on any replica
        rows = await document_rules.read(org, [parent, namespace] if parent else [namespace])
    if not rows:
        return False
    # every rule column, with who set it; a parent without a row holds the defaults
    defaults = document_rules.default_rules()
    source: Mapping[str, Any] = rows.get(parent) or defaults
    async with _rules_held(org, namespace) as existing:
        fields = {c: source[c] for c in defaults}
        await _store_rules(org, namespace, existing, fields, actor=actor, at=naive_utc_now_ms())
    await _audit_copy(
        org,
        namespace,
        existing,
        source,
        actor=actor,
        copied={"copied_from": parent, "channel": channel},
    )
    return True


async def _audit_copy(
    org: str,
    namespace: str,
    existing: RulesRow | None,
    source: Mapping[str, Any],
    *,
    actor: str,
    copied: Mapping[str, str],
) -> None:
    """Audit the prefixes and the policy the copy of `source` over `existing` changed, as
    a set does, with `copied`."""
    held = [p["prefix"] for p in existing["protected_prefixes"]] if existing else []
    taken = [p["prefix"] for p in source["protected_prefixes"]]
    added, removed = [p for p in taken if p not in held], [p for p in held if p not in taken]
    if added or removed:
        await audit.emit(
            "knowledge.protected_prefixes",
            org=org,
            namespace=namespace,
            actor=actor,
            subject={"added": added, "removed": removed, **copied},
        )
    was = existing["document_review"] if existing else "off"
    if source["document_review"] != was:
        await audit.emit(
            "knowledge.document_review",
            org=org,
            namespace=namespace,
            actor=actor,
            subject={"from": was, "to": source["document_review"], **copied},
        )


async def children_without(
    org: str, namespace: str, rules: DocumentRulesOut, fields: Collection[str]
) -> list[str]:
    """The collections below `namespace`, at any depth, that the caller reaches and that
    lack a rule `rules` holds in one of `fields` (the rule fields a call set, `_lacks`):
    nearest first, then by name, at most CHILDREN_WITHOUT_MAX. A collection's rules cover
    it alone, so these hold the rule only once someone sets it on them."""
    from server.auth import sharing
    from server.auth.context import current_auth

    tree = await sharing.tree(org)
    below: list[str] = []
    level, seen = [namespace], {namespace}
    for _ in range(sharing.MAX_DEPTH):
        level = sorted(c for ns in level for c in tree.children.get(ns, ()) if c not in seen)
        if not level:
            break
        seen.update(level)
        below += level
    if below and (auth := current_auth()) is not None:
        reach = await sharing.roles(auth, org, below)
        below = [ns for ns in below if reach.get(ns) is not None]
    wanted = rule_values(rules)
    out: list[str] = []
    for start in range(0, len(below), _CHILDREN_PAGE):
        page = below[start : start + _CHILDREN_PAGE]
        with sequential_reads():  # rules Apply to child collections set a moment ago
            rows = await document_rules.read(org, page)
        out += [ns for ns in page if _lacks(_held_values(rows.get(ns), ns), wanted, fields)]
        if len(out) >= CHILDREN_WITHOUT_MAX:
            break
    return out[:CHILDREN_WITHOUT_MAX]


def rule_values(rules: DocumentRulesOut) -> dict[str, Any]:
    """The four rule fields a call sets, as compared and audited: the prefixes sorted, so
    their order is no change."""
    return {
        "document_review": rules.document_review,
        "protected_prefixes": sorted(p.prefix for p in rules.protected_prefixes),
        "document_auto_anchors": rules.document_auto_anchors,
        "document_repo": rules.document_repo,
    }


def _held_values(row: RulesRow | None, namespace: str) -> dict[str, Any]:
    """`rule_values` of a stored rules row; a collection without one holds the defaults."""
    return rule_values(
        _served(row, namespace, "") if row else DocumentRulesOut(namespace=namespace)
    )


def _lacks(held: Mapping[str, Any], wanted: Mapping[str, Any], fields: Collection[str]) -> bool:
    """Whether a collection holding `held` lacks a rule `wanted` holds in one of `fields`."""
    return any(_lacks_rule(f, held[f], wanted[f]) for f in fields)


def _lacks_rule(field: str, held: Any, wanted: Any) -> bool:
    """A prefix it does not protect, Agent drafts it does not hold, or another automatic
    anchors switch or repository: holding more than `wanted` lacks nothing."""
    if field == "protected_prefixes":
        return not set(wanted) <= set(held)
    if field == "document_review":
        return bool(wanted != "off" and held == "off")
    return bool(held != wanted)


async def served_of(org: str, namespace: str) -> DocumentRulesOut:
    """The namespace's rules as the caller is served them, read with sequential
    consistency: a change that replaces the whole prefix list is built on this read, and
    one that missed a prefix set a moment ago would drop it."""
    with sequential_reads():
        row = (await document_rules.read(org, [namespace])).get(namespace)
    return await served(row, namespace)


async def stored_values(org: str, namespace: str) -> dict[str, Any]:
    """`rule_values` of the namespace's stored rules, read with sequential consistency."""
    with sequential_reads():
        row = (await document_rules.read(org, [namespace])).get(namespace)
    return _held_values(row, namespace)


async def served(row: RulesRow | None, namespace: str) -> DocumentRulesOut:
    """The rules as the caller is served them: the repository's name only to a caller
    who reads it."""
    if row is None:
        return DocumentRulesOut(namespace=namespace)
    return _served(row, namespace, await _readable_name(row["org"], row["document_repo"]))


async def served_rows(org: str, namespaces: Sequence[str]) -> dict[str, DocumentRulesOut]:
    """namespace -> its rules as `served` serves them, for those of `namespaces` that hold
    a rules row, in one read; each repository's readability is asked once."""
    rows = await document_rules.read(org, namespaces)
    names = {
        repo: await _readable_name(org, repo)
        for repo in sorted({r["document_repo"] for r in rows.values()} - {""})
    }
    return {ns: _served(row, ns, names.get(row["document_repo"], "")) for ns, row in rows.items()}


def _served(row: RulesRow, namespace: str, repo_name: str) -> DocumentRulesOut:
    return DocumentRulesOut(
        namespace=namespace,
        document_repo=row["document_repo"],
        document_repo_name=repo_name,
        document_repo_ref=row["document_repo_ref"],
        document_auto_anchors=bool(row["document_auto_anchors"]),
        auto_anchors_set_by=row["auto_anchors_set_by"],
        auto_anchors_set_at=row["auto_anchors_set_at"],
        protected_prefixes=[ProtectedPrefixOut(**p) for p in row["protected_prefixes"]],
        document_review="off" if row["document_review"] == "off" else "agent_drafts",
        review_set_by=row["review_set_by"],
        review_set_at=row["review_set_at"],
        updated_by=row["updated_by"],
        updated_at=row["updated_at"],
    )


async def _readable_name(org: str, repo_id: str) -> str:
    """The repository's owner/name when the caller reads it; '' otherwise, and while the
    registry is unread."""
    try:
        repo = repositories_by_id(org).get(repo_id) if repo_id else None
    except RegistryUnread:
        return ""
    if repo is None or not await CodeReaders(org).reads(repo.code_namespace):
        return ""
    return repo.name


def text_owner_of(
    prior: DocumentRow | None, *, uri: str, write_tags: Sequence[str] = ()
) -> TextOwner:
    """Where the text of the document an act changes is owned: its newest row's (a deleted
    one too: a tombstone keeps its tags), else, for a create, the address's with the
    write's tags. A repository is named by its id: only a refusal names it, and resolves
    its display name then."""
    if prior is None:
        return text_owner(
            source_uri=uri,
            tags=write_tags,
            metadata={},
            actor="",
            fmt="",
            ingestion_id="",
            source_link="",
            repo_names={},
        )
    return text_owner(
        source_uri=prior.source_uri,
        tags=prior.tags,
        metadata=json_object(prior.metadata),
        actor=prior.actor,
        fmt=prior.format,
        ingestion_id=prior.ingestion_id,
        source_link="",
        repo_names={},
    )


async def rules_note(org: str, namespace: str, rules: DocumentRulesOut) -> str:
    """What namespace.get tells a caller whose token writes as a person where documents
    are protected or Agent drafts holds: both hold agents' writes, so that token's writes
    pass them."""
    actor = review_actor()
    if not document_review.is_person(actor):
        return ""
    held = rules.protected_prefixes or rules.document_review != "off"
    if not held and not await documents.holds_protected(org, namespace):
        return ""
    return mark_notes.refusal_text(
        "person_token_rules", subject=actor.removeprefix(trust.HUMAN_PREFIX), ns=namespace
    )


def review_actor() -> str:
    """Who a document act is judged as: the token's actor; on a single-user server, the
    user on their own HTTP call from this machine and their agent on any other
    (`provenance.acting_actor`)."""
    return provenance.acting_actor()


def review_setter() -> str:
    """`review_actor()` as a setting records its setter: case-folded, as
    `provenance.setter_actor` folds one, so a user erasure finds it."""
    return trust.fold_principal(review_actor())


def _rules_unread(namespace: str = "") -> OverloadedError:
    """503 `rules_unread`, naming `namespace`; without one, naming none."""
    n = RULES_UNREAD_RETRY_S
    text = (
        mark_notes.refusal_text("rules_unread", ns=namespace, n=n)
        if namespace
        else mark_notes.refusal_text("rules_unread_many", n=n)
    )
    return OverloadedError(text, retry_after_s=n, reason="rules_unread")


async def rules_for_many(
    org: str, namespaces: Collection[str], *, consistent: bool = True
) -> dict[str, ReviewRules]:
    """Each namespace's review rules (NO_RULES for one without a row), in one statement,
    never cached. A write's read is `consistent`, with sequential consistency: a changed
    rule is in the table before its setter's call answers, so the next write through any
    replica reads it. A read path's is not: it only words a note, which is not worth a
    Keeper round trip on every read. OverloadedError 503 `rules_unread` when the read
    fails: a write refuses rather than publish past a rule it could not read; a read path
    degrades."""
    try:
        with sequential_reads() if consistent else nullcontext():
            rows = await document_rules.read(org, list(namespaces))
    except Exception as e:  # an unread rule refuses the write, never reads as off
        log.warning("review rules of %d namespaces unread: %s", len(namespaces), type(e).__name__)
        raise _rules_unread(next(iter(namespaces)) if len(namespaces) == 1 else "") from e
    return {
        ns: (
            review_rules.review_rules_of(
                rows[ns]["protected_prefixes"], rows[ns]["document_review"]
            )
            if ns in rows
            else NO_RULES
        )
        for ns in namespaces
    }


async def rules_for_reader(
    org: str, namespaces: Collection[str], *, op: str
) -> dict[str, ReviewRules]:
    """`rules_for_many` for a read path: NO_RULES for each namespace when the read fails,
    after a degradation note, so a protected document still reads as protected and
    only its prefixes go unshown. A note is not a write: the read is not sequential."""
    try:
        return await rules_for_many(org, namespaces, consistent=False)
    except OverloadedError:
        degradations.partial(op, "review_rules_unread")
        return dict.fromkeys(namespaces, NO_RULES)


async def rules_for_agent(
    org: str, namespaces: Collection[str], *, op: str
) -> dict[str, ReviewRules] | None:
    """`rules_for_reader` for an agent caller, whose notes word the verdict its write
    would get; None for a person, whose write they never decide, and for no namespaces."""
    if not namespaces or document_review.is_person(review_actor()):
        return None
    return await rules_for_reader(org, namespaces, op=op)


@dataclass(frozen=True)
class ReaderDoc:
    """A document a reader is shown, as `reader_verdict` judges it."""

    namespace: str
    source_uri: str
    owner_kind: str
    protected_by: str = ""


def reader_verdict(doc: ReaderDoc, rules: ReviewRules, *, actor: str) -> ReaderVerdict:
    """The verdict `actor`'s write would get on `doc`, a live document, which its notes,
    get line and edit lines tell the reader: judged on the route that writes it,
    `knowledge.ingest` for an ingested document (refused under Agent drafts) and
    `knowledge.upsert` for any other (held as a draft)."""
    if doc.owner_kind == "repository":  # its mode does not depend on it
        return "publish"
    route_name = "knowledge.ingest" if doc.owner_kind == "file" else "knowledge.upsert"
    verdict = document_review.decide(
        route_name,
        actor=actor,
        owner_kind=doc.owner_kind,
        uri=doc.source_uri,
        exists=True,
        protected_by=doc.protected_by,
        rules=rules,
    )
    decision = verdict.decision
    return "publish" if decision == "mirrored" else decision


async def read_verdicts(
    org: str, docs: Sequence[ReaderDoc], *, actor: str, op: str
) -> dict[tuple[str, str], ReaderVerdict]:
    """`reader_verdict` for each of `docs`, by (namespace, source_uri), reading the rules
    of their namespaces once (`rules_for_reader`); none read for a person, who passes,
    or for repository documents."""
    judged = [d for d in docs if d.owner_kind != "repository"]
    if not judged or document_review.is_person(actor):
        return {}
    rules = await rules_for_reader(org, {d.namespace for d in judged}, op=op)
    return verdicts_under(judged, rules, actor=actor)


def verdicts_under(
    docs: Iterable[ReaderDoc], rules: Mapping[str, ReviewRules], *, actor: str
) -> dict[tuple[str, str], ReaderVerdict]:
    """`reader_verdict` for each of `docs` under its namespace's `rules`, by (namespace,
    source_uri)."""
    return {
        (d.namespace, d.source_uri): reader_verdict(d, rules[d.namespace], actor=actor)
        for d in docs
    }


def require_person(act: PersonAct, *, actor: str | None = None) -> None:
    """403 AUTH_INSUFFICIENT with the act's refusal (`_PERSON_REFUSALS`) unless a person
    takes `act` over HTTP: an agent (`actor`, else `review_actor()`, is no person) and any
    call not served over HTTP (MCP, or an internal call that bound no transport) are
    refused, whatever the token: an agent reaches MCP with a person's token too. Runs
    before any read the act makes; counted in `loom.knowledge.person_only_refusals`."""
    if not document_review.is_person(review_actor() if actor is None else actor):
        why = "agent"
    elif invocation.call_transport() != "http":
        why = "mcp"
    else:
        return
    metrics.record_person_only_refusal(act=act, why=why)
    reason, text = _PERSON_REFUSALS[act]
    named = {"refused_action": act} if reason == "person_only" else {}
    raise AuthInsufficientError(mark_notes.refusal_text(text), reason=reason, **named)


async def require_review_ready(*, migration: int) -> None:
    """Refuse turning protection or Agent drafts on where it would not hold: 422
    `signed_out` when the server neither requires sign-in nor answers its single user on
    their own HTTP call (anyone could write as the person), and 503 `rollout_incomplete`
    until every live replica runs `migration` (an older build writes past it)."""
    if not settings.auth_actually_required() and not single_user_person():
        raise ValidationError(
            "This server does not require sign-in, so document review would not hold; turn "
            "sign-in on.",
            reason="signed_out",
        )
    if not await fleet_at(get_client(), migration):
        raise OverloadedError(
            mark_notes.refusal_text("rollout_incomplete"),
            retry_after_s=ROLLOUT_RETRY_S,
            reason="rollout_incomplete",
        )


async def judge(
    route_name: str,
    *,
    org: str,
    namespace: str,
    uri: str,
    actor: str,
    prior: DocumentRow | None,
    write_tags: Sequence[str] = (),
    confirm: bool = False,
    rules: ReviewRules | None = None,
    links: LinkPlan | None = None,
    replaces_existing: bool = False,
    text: str | None = None,
) -> Verdict:
    """The review verdict on `actor`'s act through `route_name` on the document at `uri`
    of `namespace`, whose newest row is `prior` (None for a create, which `write_tags`
    describe): publish or draft, or the refusal raised: DocumentLockedError 423
    `mirrored_from_repository` for new text on a repository's document by anyone but its
    mirror, 423 `document_protected` for an agent's act on a protected document or under
    a protected prefix, then for a protected document the write's `links` newly replace
    (`replaced_refusal`), AuthInsufficientError 403 `review_required` for an agent's
    change under Agent drafts that cannot be held as a draft, OverloadedError 503
    `rules_unread` when the rules could not be read. Reads the rules only for an agent's
    act that they decide, those of the namespace and of the newly replaced documents' in
    one read, unless the caller read them already (`rules`: a batch's rules of its
    namespace). Where it reads them, the documents the frontmatter of `text` (the text
    the write stores) replaces are judged with `links`' (`link_targets.judged`).
    `replaces_existing` says whether the write's `replaces` names a live document, for a
    batch, which judges its entries' `replaces` apart (`replaced_refusals`) and sends no
    `links`. Every text route judges twice: before it embeds, from the row it read then,
    and inside the source's claim, from the head read there."""
    owner = text_owner_of(prior, uri=uri, write_tags=write_tags)
    read: dict[str, ReviewRules] | None = None
    if rules is None:
        needed = document_review.needs_rules(route_name, actor=actor, owner_kind=owner.kind)
        if needed and text is not None:
            declared = await link_targets.declared_of((namespace, uri), write_tags, text)
            (links,) = await link_targets.judged(org, [declared], [links])
        if needed:
            read = await rules_of_writes(
                route_name, org=org, namespace=namespace, plans=[links], actor=actor
            )
        rules = read[namespace] if read is not None else NO_RULES
    verdict = document_review.decide(
        route_name,
        actor=actor,
        owner_kind=owner.kind,
        uri=uri,
        exists=prior is not None and prior.superseded_at is None,
        protected_by=prior.protected_by if prior is not None else "",
        protected_at=prior.protected_at if prior is not None else None,
        rules=rules,
        replaces_existing=replaces_existing or replaces_live(links),
    )
    if verdict.decision in ("publish", "draft"):
        await replaced_refusal(org, links, route_name=route_name, actor=actor, rules=read)
        return verdict
    if verdict.decision == "mirrored":
        raise _mirrored(org, uri, owner)
    if verdict.decision == "review_required":
        raise review_required(route_name, namespace, confirm=confirm)
    created = prior is None or (prior.superseded_at is not None and not prior.protected_by)
    raise _locked(
        route_name, verdict, namespace=namespace, uri=uri, created=created, confirm=confirm
    )


def review_required(
    route_name: str, namespace: str, *, confirm: bool = False
) -> AuthInsufficientError:
    """403 `review_required`: an agent's change under Agent drafts that no draft holds."""
    return AuthInsufficientError(
        mark_notes.refusal_text("review_required", op=route_name, ns=namespace),
        reason="review_required",
        refused_action=document_review.refused_action(route_name, confirm=confirm),
    )


REFUSED_URIS_MAX = 10  # not a setting: the addresses a whole-call refusal names


async def judge_all(
    route_name: str,
    *,
    org: str,
    namespace: str,
    targets: Sequence[tuple[str, DocumentRow | None]],
    actor: str,
) -> None:
    """`judge` on each (source_uri, newest row) of `targets`, with one rules read, for a
    call refused whole: the first refusal raised, naming up to REFUSED_URIS_MAX refused
    addresses (`source_uris`)."""
    read = await rules_of_writes(route_name, org=org, namespace=namespace, plans=(), actor=actor)
    rules = read.get(namespace, NO_RULES)
    refusals: list[tuple[str, DocumentLockedError]] = []
    for uri, prior in targets:
        try:
            await judge(
                route_name,
                org=org,
                namespace=namespace,
                uri=uri,
                actor=actor,
                prior=prior,
                rules=rules,
            )
        except DocumentLockedError as e:
            refusals.append((uri, e))
    if refusals:
        first = refusals[0][1]
        first.extra["source_uris"] = [uri for uri, _ in refusals[:REFUSED_URIS_MAX]]
        raise first


def replaces_live(links: LinkPlan | None) -> bool:
    """Whether `links`' `replaces` newly names a live document: under Agent drafts an
    agent's write that does so is held for review (FR-51)."""
    return any(not t.head.deleted for t in _newly_replaced(links))


def _newly_replaced(links: LinkPlan | None) -> list[ResolvedTarget]:
    """The documents `links`' `replaces` names that no live edge of the page names
    already: an entry sent again closes none of its document's marks."""
    return [t for t in links.replaces or () if not t.linked] if links is not None else []


async def rules_of_writes(
    route_name: str,
    *,
    org: str,
    namespace: str,
    plans: Iterable[LinkPlan | None],
    actor: str,
) -> dict[str, ReviewRules]:
    """The rules `judge` and `replaced_refusals` read for `actor`'s writes in `namespace`
    through `route_name`, whose link `plans` name documents to replace: the namespace's
    and the newly replaced documents' namespaces', in one read; none where they decide
    nothing (`document_review.rules_decide`)."""
    if not document_review.rules_decide(route_name, actor=actor):
        return {}
    named = {t.namespace for links in plans for t in _newly_replaced(links)}
    return await rules_for_many(org, {namespace, *named})


async def replaced_refusals(
    org: str,
    plans: Sequence[LinkPlan | None],
    *,
    route_name: str,
    actor: str,
    rules: Mapping[str, ReviewRules] | None = None,
) -> list[DocumentLockedError | None]:
    """For each write's link plan, the 423 `document_protected` (`refused_action`
    `replaces`, `declared` the entry as sent) of the first document its `replaces` newly
    names that a person protected or that a protected prefix of its namespace covers,
    else None (FR-49): a newly replaced document's marks close and it is served as
    replaced, a change only a person makes to a protected one. A document the page
    replaces already is not judged: sending it again changes nothing of it. Nothing is
    read where the rules cannot decide `actor`'s acts through `route_name`
    (`document_review.rules_decide`); else one rules read of the named documents'
    namespaces unless `rules` holds them (503 `rules_unread` when it fails) and one
    protection read per namespace and per form field's worth of its addresses."""
    named = [_newly_replaced(links) for links in plans]
    targets = {(t.namespace, t.source_uri) for group in named for t in group}
    if not targets or not document_review.rules_decide(route_name, actor=actor):
        return [None] * len(plans)
    if rules is None:
        rules = await rules_for_many(org, {ns for ns, _ in targets})
    shields = await _protections(org, targets)

    def first_locked(group: Sequence[ResolvedTarget]) -> DocumentLockedError | None:
        for t in group:
            # absent: erased since it was resolved
            shield = shields.get((t.namespace, t.source_uri), _UNPROTECTED)
            verdict = document_review.protection(
                actor=actor,
                uri=t.source_uri,
                protected_by=shield.protected_by,
                protected_at=shield.protected_at,
                rules=rules[t.namespace],
            )
            if verdict.decision == "locked":
                refusal = _protected(
                    verdict, "replaces_protected", "replaces", op=route_name, declared=t.declared
                )
                refusal.extra["declared"] = t.declared
                return refusal
        return None

    return [first_locked(group) for group in named]


async def replaced_refusal(
    org: str,
    links: LinkPlan | None,
    *,
    route_name: str,
    actor: str,
    rules: Mapping[str, ReviewRules] | None = None,
) -> None:
    """Raise `replaced_refusals`' refusal of one write's `links`, wherever the route
    judges its own document (`judge`): a text route before it embeds and again inside
    the source's claim, `update_metadata` inside the claim."""
    refusal = (
        await replaced_refusals(org, [links], route_name=route_name, actor=actor, rules=rules)
    )[0]
    if refusal is not None:
        raise refusal


_UNPROTECTED = documents.Protection("", None)


async def _protections(org: str, targets: Iterable[Address]) -> dict[Address, documents.Protection]:
    """The protection of each of `targets` that holds a document."""
    found: dict[Address, documents.Protection] = {}
    for ns, uris in link_targets.by_namespace(targets).items():
        for part in ch_params.chunks(uris):
            got = await documents.protections(org, ns, part)
            found |= {(ns, uri): p for uri, p in got.items()}
    return found


def _mirrored(org: str, uri: str, owner: TextOwner) -> DocumentLockedError:
    return DocumentLockedError(
        mark_notes.refusal_text(
            "mirrored_from_repository",
            uri=uri,
            repo_path=owner.repo_path,
            repo=repo_display_names(org).get(owner.repo, owner.repo),
        ),
        reason="mirrored_from_repository",
        repo=owner.repo,
        repo_path=owner.repo_path,
    )


def _locked(
    route_name: str, verdict: Verdict, *, namespace: str, uri: str, created: bool, confirm: bool
) -> DocumentLockedError:
    """423 `document_protected`; worded as a refused create when no live or protected
    document is at `uri` and a prefix covers it, the prefix '' as the whole namespace, and
    naming no one when the protector is blank or erased."""
    if not created:
        key, fields = "document_protected", {"op": route_name, "uri": uri}
    elif verdict.prefix:
        key, fields = "prefix_protected", {"prefix": verdict.prefix}
    else:
        key, fields = "namespace_protected", {"ns": namespace}
    action = document_review.refused_action(route_name, confirm=confirm)
    return _protected(verdict, key, action, **fields)


def _protected(verdict: Verdict, key: str, action: str, **fields: str) -> DocumentLockedError:
    """423 `document_protected` worded by the text `key`, or by its `_no_actor` form when
    the protector is blank or erased (a user erasure blanks a prefix's setter and writes
    `<erased>` for a document's protector)."""
    person = mark_notes.actor_label(verdict.protected_by)
    return DocumentLockedError(
        mark_notes.refusal_text(key if person else f"{key}_no_actor", person=person, **fields),
        reason="document_protected",
        protected_by=verdict.protected_by,
        protected_at=_iso(verdict.protected_at),
        refused_action=action,
        prefix=verdict.prefix,
    )


def _setter_op(act: ScopeAct) -> str:
    """The op whose setting change `act` is."""
    return next(op for op, a in document_review.SCOPE_SETTERS if a == act)


def _person_only_scope(act: ScopeAct) -> AuthInsufficientError:
    """403 `person_only` for a scope change, naming nothing of the scope."""
    return AuthInsufficientError(
        mark_notes.refusal_text("scope_person_only", op=_setter_op(act)),
        reason="person_only",
        refused_action=act,
    )


def _iso(at: datetime | None) -> str:
    return as_aware_utc(at).isoformat() if at is not None else ""


async def judge_scope_change(
    org: str,
    *,
    act: ScopeAct,
    actor: str,
    namespaces: Collection[str] = (),
    code_namespace: str = "",
) -> None:
    """Refuse an agent's setting change that would close marks on protected documents or
    on documents held for review, before the setter stores it: one judged as a confirm on
    every document of its scope (`document_review.SCOPE_SETTERS`). The scope is
    `namespaces`, or, with `code_namespace`, every namespace holding a live anchor in that
    repository, a superset of the documents whose marks would close. A person passes with
    no read. In namespace order, the first namespace under Agent drafts (403
    `review_required`), with a protected prefix or with a live protected document (423
    `document_protected`, naming no document: the caller may not read it) refuses; 403
    `person_only` naming nothing of it when the caller cannot read that namespace, or when
    the repository's anchors reach more namespaces than one read lists or one parameter
    binds (none of them is judged, so none passes). 503 `rules_unread` naming no
    namespace when the rules could not be read."""
    if document_review.is_person(actor):
        return
    reached = (
        await document_anchors.namespaces_of(org, code_namespace) if code_namespace else namespaces
    )
    if reached is None:
        raise _person_only_scope(act)
    scope = sorted(set(reached))
    if not scope:
        return
    try:
        rules = await rules_for_many(org, scope)
    except OverloadedError as e:  # the scope may hold a namespace the caller cannot read
        raise _rules_unread() from e
    refusals: list[tuple[str, Verdict]] = []
    held = next((ns for ns in scope if document_review.policy_on(rules[ns])), None)
    if held is not None:
        refusals.append((held, Verdict("review_required")))
    prefixed = next((ns for ns in scope if rules[ns].protected_prefixes), None)
    if prefixed is not None:
        first = min(rules[prefixed].protected_prefixes, key=lambda p: p.prefix)
        refusals.append((prefixed, Verdict("locked", first.set_by, first.set_at, first.prefix)))
    protected = await documents.protected_in(org, scope)
    if protected is not None:
        verdict = Verdict("locked", protected.protected_by, protected.protected_at)
        refusals.append((protected.namespace, verdict))
    if refusals:
        # within a namespace, its policy first, then its prefix
        ns, verdict = min(refusals, key=lambda r: r[0])
        raise await _scope_refusal(org, ns, verdict, act=act)


async def _scope_refusal(
    org: str, namespace: str, verdict: Verdict, *, act: ScopeAct
) -> LoomServerError:
    """The refusal of a scope change `namespace` refuses; one naming nothing of the
    namespace when the caller cannot read it (an unverified answer reads as no)."""
    if not await authz.row_reach(org, namespace, Role.VIEWER):
        return _person_only_scope(act)
    if verdict.decision == "review_required":
        return AuthInsufficientError(
            mark_notes.refusal_text("scope_review_required", op=_setter_op(act), ns=namespace),
            reason="review_required",
            refused_action=act,
        )
    return DocumentLockedError(
        mark_notes.refusal_text("scope_protected", op=_setter_op(act), ns=namespace),
        reason="document_protected",
        protected_by=verdict.protected_by,
        protected_at=_iso(verdict.protected_at),
        refused_action=act,
        prefix=verdict.prefix,
    )
