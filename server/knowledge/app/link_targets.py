"""What a write's `derived_from` and `replaces` name, and which targets a caller may know of.

The only place that decides "may this caller know of this target": `resolve` checks a
write's sources and replaced documents before anything is embedded,
`frontmatter_targets` checks what a document's frontmatter replaces at each parse,
`judged` adds those to what the review judges a write by, `newly_replaced` lists what a
draft's publish marks replaced, and `readable` decides what a read names and which
sources a confirm may name. A source that is missing, unreadable, named at a revision
above its live one, the page itself or named twice is refused with one text, and so is a
replaced document that is missing, in a namespace the writer cannot write, deleted where
`usable_target` says no, malformed, the document itself or named twice: the answer never
says which.
"""

from __future__ import annotations

import asyncio
from collections import defaultdict
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass

from server.auth.authz import Role, row_reach
from server.auth.context import current_auth
from server.auth.gateway import personal_namespace
from server.code.domain.index.repo_documents import repo_document_of
from server.core import ch_params
from server.core.errors import BackendUnavailableError, ValidationError
from server.knowledge.api.models_anchors import DerivedFromIn
from server.knowledge.app import copy_freshness, frontmatter_reads
from server.knowledge.domain import document_links as rules
from server.knowledge.domain.document_links import (
    EdgeFacts,
    Kind,
    LinkKey,
    LinkWarning,
    ResolvedFacts,
    SentSource,
    TargetHead,
)
from server.knowledge.domain.mark_notes import refusal_text
from server.knowledge.store import document_links, document_parses, documents
from server.knowledge.store.document_links import BOTH_KINDS
from server.observability.invocation import call_transport

Address = tuple[str, str]  # (namespace, source_uri)
_Entry = tuple[LinkKey, str, Address]  # a replaces entry: its key, as written, its address
UNVERIFIED = "a permission of a linked document could not be checked; retry"
_REPLACES: tuple[Kind, ...] = ("replaces",)


@dataclass(frozen=True)
class ResolvedSource:
    """One `derived_from` entry, checked: the address it names and the head it holds."""

    index: int  # position in the request's derived_from
    namespace: str
    source_uri: str
    key: int
    revision: int
    head: TargetHead

    def sent(self) -> SentSource:
        return SentSource(self.namespace, self.source_uri, self.key, self.revision, self.head)


@dataclass(frozen=True)
class ResolvedTarget:
    """One `replaces` entry of a write, checked: the document it names and its head."""

    index: int  # position in the request's replaces
    namespace: str
    source_uri: str
    key: int
    head: TargetHead
    declared: str  # as written
    # a live replaces edge of the page names it already: the write closes none of its marks
    linked: bool = False

    def facts(self) -> ResolvedFacts:
        return ResolvedFacts(self.namespace, self.source_uri, self.key, self.head.user_id)


@dataclass(frozen=True)
class LinkPlan:
    """A write's resolved link fields; None for a field the write did not send."""

    derived_from: tuple[ResolvedSource, ...] | None = None  # () ends every link
    replaces: tuple[ResolvedTarget, ...] | None = None  # () ends every field-declared one


def _refused(field: str, index: int, entry: int | None) -> ValidationError:
    """The one refusal of an unusable `derived_from` or `replaces` entry."""
    named = f"{field}[{index}]"
    named = named if entry is None else f"entries[{entry}].{named}"
    extra = {"index": index} | ({"entry": entry} if entry is not None else {})
    reason = f"{field}_unknown"
    return ValidationError(refusal_text(reason, field=named), reason=reason, **extra)


def by_namespace(targets: Iterable[Address]) -> dict[str, list[str]]:
    out: dict[str, list[str]] = defaultdict(list)
    for ns, uri in sorted(set(targets)):
        out[ns].append(uri)
    return out


async def document_heads(
    org: str, targets: Iterable[Address], *, deleted: bool = False
) -> dict[Address, documents.DocumentHead]:
    """The stored heads of `targets` (deleted ones too with `deleted`), no permission
    checked (workers, effects, erasure): one read per namespace and per form field's worth
    of its addresses."""
    found: dict[Address, documents.DocumentHead] = {}
    for ns, uris in by_namespace(targets).items():
        for part in ch_params.chunks(uris):
            got = await documents.document_heads(org, ns, part, deleted=deleted)
            found |= {(ns, uri): h for uri, h in got.items()}
    return found


async def heads(org: str, targets: Iterable[Address]) -> dict[Address, TargetHead]:
    """The heads of `targets`, deleted ones included, no permission checked (workers and
    effects): each with the first revision of its live text, from its current parse
    record (0 when the record is not current)."""
    found = await document_heads(org, targets, deleted=True)
    records = await document_parses.currency(org, sorted(found))
    out: dict[Address, TargetHead] = {}
    for key, h in found.items():
        rec = records.get(key)
        current = document_parses.is_current(
            rec, content_sha256=h.content_sha256, version=h.version
        )
        since = int(rec["revision"]) if rec is not None and current else 0
        out[key] = TargetHead(h.revision, h.content_sha256, h.user_id, h.deleted, since)
    return out


async def _reach(
    org: str, namespaces: Iterable[str], role: Role = Role.VIEWER, *, verified: bool = False
) -> dict[str, bool | None]:
    """Whether the caller holds `role` on each namespace; None where the refusal was
    unverified, or with `verified` a retryable 503."""
    names = sorted(set(namespaces))
    answers = await asyncio.gather(*(row_reach(org, ns, role) for ns in names))
    if verified and None in answers:
        raise BackendUnavailableError(UNVERIFIED, retry_after_s=1)
    return dict(zip(names, answers, strict=True))


async def _not_withheld(org: str, targets: Iterable[Address]) -> set[Address]:
    out: set[Address] = set()
    for ns, uris in by_namespace(targets).items():
        out |= {(ns, uri) for uri in await copy_freshness.served(org, ns, uris)}
    return out


async def readable(org: str, targets: Iterable[Address], *, verified: bool = False) -> set[Address]:
    """The targets the current caller may know of: it reads their namespace and the
    address is not a copy withheld from reads. A refusal that could not be verified counts
    as unreadable, or with `verified` raises a retryable 503 (a confirm, whose 403 would
    be a final answer)."""
    wanted = set(targets)
    reach = await _reach(org, (ns for ns, _ in wanted), verified=verified)
    return await _not_withheld(org, (t for t in wanted if reach[t[0]]))


def address(org: str, page_namespace: str, namespace: str | None, source_uri: str) -> Address:
    """The source a caller names: in `namespace` (`@me` their personal one), else in the
    page's. ValueError for `@me` from a caller who has no personal namespace."""
    ns = personal_namespace(current_auth(), org, namespace) if namespace else page_namespace
    return (ns, source_uri)


@dataclass(frozen=True)
class LinkEntry:
    """One write's link fields as sent: its address, its tags (a repository's own
    document names paths in its repository) and each field, None when not sent."""

    source_uri: str
    derived_from: Sequence[DerivedFromIn] | None = None
    replaces: Sequence[str] | None = None
    tags: Sequence[str] = ()


def _addresses(
    org: str, page: Address, sent: Sequence[DerivedFromIn], entry: int | None
) -> list[Address]:
    """Each entry's address; a personal alias of a caller who has none, the page itself
    or a second entry for one address is refused."""
    out: list[Address] = []
    for i, s in enumerate(sent):
        try:
            at = address(org, page[0], s.namespace, s.source_uri)
        except ValueError:
            raise _refused("derived_from", i, entry) from None
        if at == page or at in out:
            raise _refused("derived_from", i, entry)
        out.append(at)
    return out


def _owner(source_uri: str, tags: Sequence[str]) -> tuple[str, str]:
    """(repository id, path) of a repository's own document, ('', '') for any other."""
    return repo_document_of(source_uri, tags) or ("", "")


def parsed(page: Address, raw: str, tags: Sequence[str]) -> Address | str:
    """A replaces entry of the document at `page` as an address, or why it is none."""
    repo, path = _owner(page[1], tags)
    return rules.parse_address(
        raw, namespace=page[0], source_uri=page[1], repo=repo, repo_path=path
    )


def _replaced_addresses(page: Address, e: LinkEntry, entry: int | None) -> list[Address]:
    """Each `replaces` entry's address; a malformed one, the document itself or a second
    entry for one address is refused."""
    out: list[Address] = []
    for i, raw in enumerate(e.replaces or ()):
        at = parsed(page, raw, e.tags)
        if isinstance(at, str) or at in out:
            raise _refused("replaces", i, entry)
        out.append(at)
    return out


def usable_source(head: TargetHead, revision: int, *, carried: bool) -> bool:
    """Whether a page may name `revision` of the source `head` heads: at its live revision
    or below; a deleted one, or a revision past the head, only where a live edge of the
    page already names it at that revision (`carried`: the page keeps it)."""
    return carried or (not head.deleted and revision <= head.revision)


def usable_target(
    declaring: Address, target: Address, head: TargetHead | None, *, linked: bool
) -> bool:
    """Whether a document may be replaced: it is live; or deleted, and either `linked` (a
    live replaces edge of the declaring document names it, and only the replacer's drop
    or delete ends a link) or in the declaring document's namespace and held by no one
    user (a rename that deleted it first; a user erasure deletes the links to the user's
    documents, which are never linked again)."""
    if head is None:
        return False
    if not head.deleted or linked:
        return True
    return target[0] == declaring[0] and head.user_id == "-"


@dataclass(frozen=True)
class _Reads:
    """What one or more writes' resolution read: readable and writable namespaces,
    withheld addresses, heads and the targets of the declaring documents' live edges."""

    reach: Mapping[str, bool | None]
    writes: Mapping[str, bool | None]
    served: set[Address]
    heads: Mapping[Address, TargetHead]
    carried: Mapping[Address, set[tuple[Address, int]]]  # declaring doc -> (source, revision)
    replacing: Mapping[Address, set[Address]]  # declaring doc -> the documents it replaces


async def _read(
    org: str,
    namespace: str,
    declaring: Sequence[Address],
    sources: set[Address],
    replaced: set[Address],
) -> _Reads:
    """Sources need a read grant on their namespace, replaced documents a write grant;
    the write's own namespace grants both."""
    reach, writes = await asyncio.gather(
        _reach(org, {ns for ns, _ in sources} - {namespace}, verified=True),
        _reach(org, {ns for ns, _ in replaced} - {namespace}, Role.WRITER, verified=True),
    )
    reach[namespace] = writes[namespace] = True
    visible = {t for t in sources if reach[t[0]]} | {t for t in replaced if writes[t[0]]}
    served, found, edges = await asyncio.gather(
        _not_withheld(org, visible),
        heads(org, visible),
        document_links.of_documents(org, declaring, kinds=BOTH_KINDS),
    )
    carried: dict[Address, set[tuple[Address, int]]] = defaultdict(set)
    replacing: dict[Address, set[Address]] = defaultdict(set)
    for e in edges:
        doc, target = (e["namespace"], e["source_uri"]), (e["target_namespace"], e["target_uri"])
        if e["kind"] == "replaces":
            replacing[doc].add(target)
        else:
            carried[doc].add((target, int(e["target_revision"])))
    return _Reads(reach, writes, served, found, carried, replacing)


_NO_READS = _Reads({}, {}, set(), {}, {}, {})


def _checked_sources(
    reads: _Reads,
    declaring: Address,
    addresses: Sequence[Address],
    sent: Sequence[DerivedFromIn],
    *,
    org: str,
    entry: int | None,
) -> tuple[ResolvedSource, ...]:
    """The sources of one write, or the refusal of its first unusable entry. A source named
    at its live revision or below is usable; a deleted one only at the revision a live
    edge of the page already names (the page keeps it)."""
    out: list[ResolvedSource] = []
    for i, (address, s) in enumerate(zip(addresses, sent, strict=True)):
        head = reads.heads.get(address)
        if head is None or address not in reads.served:
            raise _refused("derived_from", i, entry)
        carried = (address, s.revision) in reads.carried.get(declaring, set())
        if not usable_source(head, s.revision, carried=carried):
            raise _refused("derived_from", i, entry)
        key = rules.target_key(org, *address)
        out.append(ResolvedSource(i, address[0], address[1], key, s.revision, head))
    return tuple(out)


def _checked_replaced(
    reads: _Reads,
    declaring: Address,
    addresses: Sequence[Address],
    sent: Sequence[str],
    *,
    org: str,
    entry: int | None,
) -> tuple[ResolvedTarget, ...]:
    """The replaced documents of one write, or the refusal of its first unusable entry.
    The write grant is checked here: `served` also holds the sources, which need only
    a read grant."""
    out: list[ResolvedTarget] = []
    linked = reads.replacing.get(declaring, set())
    for i, (address, raw) in enumerate(zip(addresses, sent, strict=True)):
        head, kept = reads.heads.get(address), address in linked
        if not (
            reads.writes.get(address[0])
            and address in reads.served
            and usable_target(declaring, address, head, linked=kept)
        ):
            raise _refused("replaces", i, entry)
        assert head is not None  # a usable target has a head
        key = rules.target_key(org, *address)
        out.append(ResolvedTarget(i, address[0], address[1], key, head, raw, kept))
    return tuple(out)


async def resolve(
    org: str,
    namespace: str,
    source_uri: str,
    *,
    derived_from: Sequence[DerivedFromIn] | None,
    replaces: Sequence[str] | None = None,
    tags: Sequence[str] = (),
) -> LinkPlan | None:
    """The write's `derived_from` and `replaces`, checked before anything is embedded;
    None when neither field was sent. Raises the one 422 for an unusable entry, and 503
    when a permission could not be verified."""
    e = LinkEntry(source_uri, derived_from, replaces, tags)
    return (await _resolve(org, namespace, [e], bulk=False))[0]


async def resolve_many(
    org: str, namespace: str, entries: Sequence[LinkEntry]
) -> list[LinkPlan | None]:
    """Each bulk entry's plan, in order. The first refusal names its entry: an entry's
    address fault (the page itself, an address named twice, a malformed address, `@me`
    from a caller with no personal namespace) before any entry's unusable document, which
    only the reads find."""
    return await _resolve(org, namespace, entries, bulk=True)


async def _resolve(
    org: str, namespace: str, entries: Sequence[LinkEntry], *, bulk: bool
) -> list[LinkPlan | None]:
    """Reads shared by every entry: one permission check per target namespace other than
    the page's (a read grant for a source, a write grant for a replaced document); per
    target namespace, a withheld-copy read when it names a copy address and a heads read
    per form field's worth of its addresses; a parse-record read per form field's worth of
    the targets found (`heads`); the declaring pages' live edges."""
    sources: list[list[Address]] = []
    replaced: list[list[Address]] = []
    for i, e in enumerate(entries):  # both lists of an entry before the next entry's
        page, at = (namespace, e.source_uri), i if bulk else None
        sources.append(_addresses(org, page, e.derived_from or (), at))
        replaced.append(_replaced_addresses(page, e, at))
    wanted = {a for group in sources for a in group}
    named = {a for group in replaced for a in group}
    declaring = [(namespace, e.source_uri) for e in entries if e.derived_from or e.replaces]
    reads = await _read(org, namespace, declaring, wanted, named) if wanted | named else _NO_READS
    out: list[LinkPlan | None] = []
    for i, (e, src, rep) in enumerate(zip(entries, sources, replaced, strict=True)):
        page, at = (namespace, e.source_uri), i if bulk else None
        derived = (
            None
            if e.derived_from is None
            else _checked_sources(reads, page, src, e.derived_from, org=org, entry=at)
        )
        replaces = (
            None
            if e.replaces is None
            else _checked_replaced(reads, page, rep, e.replaces, org=org, entry=at)
        )
        out.append(None if derived is None and replaces is None else LinkPlan(derived, replaces))
    return out


@dataclass(frozen=True)
class Declared:
    """One document's frontmatter replaces, as its parse read them."""

    key: Address
    tags: Sequence[str]
    links: Sequence[tuple[str, str]]  # (frontmatter key, entry as written)


@dataclass(frozen=True)
class FrontmatterTargets:
    """What each document's frontmatter replaces resolve to: the targets linked, and a
    warning for each entry that is not."""

    resolved: Mapping[Address, list[ResolvedFacts]]
    warnings: Mapping[Address, list[LinkWarning]]


def _key(name: str) -> LinkKey:
    return "supersedes" if name == "supersedes" else "replaces"


def _bounded(d: Declared, warnings: list[LinkWarning]) -> list[_Entry]:
    """The first REPLACES_MAX entries that name a document, each address once; a warning
    for a malformed entry and one for the entries past the bound."""
    if len(d.links) > rules.REPLACES_MAX:
        first = _key(d.links[rules.REPLACES_MAX][0])
        warnings.append(LinkWarning("limit_exceeded", first, "", str(len(d.links))))
    out: list[_Entry] = []
    for name, raw in d.links[: rules.REPLACES_MAX]:
        at = parsed(d.key, raw, d.tags)
        if isinstance(at, str):
            warnings.append(LinkWarning("bad_syntax", _key(name), raw, at))
        elif all(a != at for _, _, a in out):
            out.append((_key(name), raw, at))
    return out


async def frontmatter_targets(
    org: str, docs: Sequence[Declared], stored: Mapping[Address, Sequence[EdgeFacts]]
) -> FrontmatterTargets:
    """The frontmatter replaces of `docs` (each against its `stored` live replaces
    edges), with one heads read per target namespace. Never refuses: an entry not linked
    is a warning. A document in the declaring namespace needs no grant; one in another
    namespace a write grant, checked only inside a request: a worker's parse keeps a
    stored edge to it, else warns that the next save links it. A deleted document a
    stored edge names stays linked (`usable_target`)."""
    warnings: dict[Address, list[LinkWarning]] = {d.key: [] for d in docs}
    found = {d.key: _bounded(d, warnings[d.key]) for d in docs}
    named = {(key, at) for key, entries in found.items() for _, _, at in entries}
    others = {at[0] for key, at in named if at[0] != key[0]}
    writes = await _reach(org, others, Role.WRITER) if others and call_transport() else {}
    checkable = {at for key, at in named if at[0] == key[0] or writes.get(at[0])}
    served, held = (
        await asyncio.gather(_not_withheld(org, checkable), heads(org, checkable))
        if checkable
        else (set(), {})
    )
    resolved: dict[Address, list[ResolvedFacts]] = {}
    for key, entries in found.items():
        kept = {(e.target_namespace, e.target_uri): e for e in stored.get(key, ())}
        resolved[key] = []
        for name, raw, at in entries:
            granted = True if at[0] == key[0] else writes.get(at[0])  # None: unverified
            head = held.get(at)
            if (
                granted
                and at in served
                and head is not None
                and usable_target(key, at, head, linked=at in kept)
            ):
                resolved[key].append(ResolvedFacts(*at, rules.target_key(org, *at), head.user_id))
            elif granted is None and at in kept:
                resolved[key].append(rules.stored_facts(kept[at]))
            else:
                detail = rules.UNVERIFIED if granted is None else ""
                warnings[key].append(LinkWarning("replaces_unknown", name, raw, detail))
    return FrontmatterTargets(resolved, warnings)


async def declared_of(key: Address, tags: Sequence[str], text: str) -> Declared:
    """The frontmatter replaces of `text`, written at `key` with `tags`."""
    return Declared(key, tags, (await frontmatter_reads.read(text)).links)


async def _usable_targets(
    org: str, found: Mapping[Address, Sequence[_Entry]]
) -> dict[Address, list[ResolvedTarget]]:
    """The documents each declaring document's entries in `found` name that its links
    would hold (`frontmatter_targets`' rule), each `linked` when a live replaces edge of
    the document names it already; 503 when a write grant could not be verified, as
    `resolve` does."""
    named = {(key, at) for key, entries in found.items() for _, _, at in entries}
    if not named:
        return {}
    writes = await _reach(
        org, {at[0] for key, at in named if at[0] != key[0]}, Role.WRITER, verified=True
    )
    checkable = {at for key, at in named if at[0] == key[0] or writes[at[0]]}
    served, held, edges = await asyncio.gather(
        _not_withheld(org, checkable),
        heads(org, checkable),
        document_links.of_documents(org, list(found), kinds=_REPLACES),
    )
    linked = {
        ((e["namespace"], e["source_uri"]), (e["target_namespace"], e["target_uri"])) for e in edges
    }
    out: dict[Address, list[ResolvedTarget]] = {}
    for key, entries in found.items():
        for i, (_, raw, at) in enumerate(entries):
            kept, head = (key, at) in linked, held.get(at)
            if at in served and head is not None and usable_target(key, at, head, linked=kept):
                target = ResolvedTarget(i, *at, rules.target_key(org, *at), head, raw, kept)
                out.setdefault(key, []).append(target)
    return out


async def declaring_replaces(org: str, docs: Sequence[Address]) -> set[Address]:
    """The documents of `docs` that hold a live replaces link their `replaces` field
    declared, in one read; none for no documents."""
    if not docs:
        return set()
    edges = await document_links.of_documents(org, docs, kinds=_REPLACES)
    return {(e["namespace"], e["source_uri"]) for e in edges if e["declared_by"] == "field"}


def _field(doc: Declared, field: Sequence[str]) -> list[_Entry]:
    """The entries of a write of `doc` that sends `replaces` `field`, read as its
    frontmatter's are."""
    return _bounded(Declared(doc.key, doc.tags, [("replaces", raw) for raw in field]), [])


def named(doc: Declared, field: Sequence[str] | None) -> tuple[set[Address], set[Address] | None]:
    """The documents the frontmatter of `doc` names, and those the `replaces` `field` of
    its write names (None when not sent)."""
    frontmatter = {at for _, _, at in _bounded(doc, [])}
    return frontmatter, None if field is None else {at for _, _, at in _field(doc, field)}


async def newly_replaced(
    org: str, doc: Declared, field: Sequence[str]
) -> tuple[list[ResolvedTarget], list[Address]]:
    """The documents a write of `doc` that sends `replaces` `field` would newly mark
    replaced: each one the field or the frontmatter names that its links would hold
    (`_usable_targets`), once, unless a live replaces edge of the document names it
    already; and the addresses of the field's entries they would not hold, each of which
    refuses the write (`resolve`)."""
    sent = _field(doc, field)
    entries: dict[Address, _Entry] = {}
    for entry in (*sent, *_bounded(doc, [])):
        entries.setdefault(entry[2], entry)
    found = await _usable_targets(org, {doc.key: list(entries.values())})
    usable = found.get(doc.key, [])
    held = {(t.namespace, t.source_uri) for t in usable}
    return [t for t in usable if not t.linked], [at for _, _, at in sent if at not in held]


async def judged(
    org: str, docs: Sequence[Declared], plans: Sequence[LinkPlan | None]
) -> list[LinkPlan | None]:
    """Each write's resolved `plans` as the review judges it: its `replaces` with the
    documents its text's frontmatter replaces (`docs`, in the same order) that the field
    does not name, so that a declaration in the text is judged as the field is. Only the
    review reads these plans; the write applies its own."""
    found = await _usable_targets(org, {d.key: _bounded(d, []) for d in docs})
    out: list[LinkPlan | None] = []
    for d, plan in zip(docs, plans, strict=True):
        field = (plan.replaces or ()) if plan is not None else ()
        sent = {(t.namespace, t.source_uri) for t in field}
        more = tuple(t for t in found.get(d.key, ()) if (t.namespace, t.source_uri) not in sent)
        derived = plan.derived_from if plan is not None else None
        out.append(LinkPlan(derived, (*field, *more)) if more else plan)
    return out
