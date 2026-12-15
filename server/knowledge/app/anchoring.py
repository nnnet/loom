"""Parse a published revision and record its sections and anchors.

`plan_revision` runs under the document's claim, after the publish, and inserts nothing:
it reads the previous parse record and the stored anchor rows, parses the text, resolves
the declarations that need it on the code index of the repositories the writer reads,
and merges the result (`anchor_plan.plan`). The plans of a wave share their record, open
mark and scope reads (`WaveReads`). `write_plans` inserts a wave's plans, one insert per
table, anchors before parse records: the record is the next write's previous revision,
so it lands last. A metadata-only write in an unchanged scope plans nothing. `dry_run`
plans a text the same way and inserts nothing: the document check of a checkout's
Markdown.

Resolution reads only repositories the writer reads. A declaration in one the writer
cannot read is stored refused (`resolvable = 0`), as is one found in none they read when
the scope names one they cannot read; a row another writer resolved there is kept, and a
name written as code finds no automatic anchor there. The record stores the warnings its
rows draw, whoever resolved them; the write answers a writer who does not read every
scope repository as an unknown repository would, so the rows another writer resolved
there tell them nothing.

Automatic anchors: in the sections a parse finds again, the first
AUTOMATIC_PER_SECTION_MAX names written as code that resolve to one definition become
anchors; a qualified name no definition names, or any name while the index trails the
fetched tip, waits as `pending` in a slot left. A part closed because a switch turned
them off is closed in the name of who set that switch.
"""

from __future__ import annotations

import asyncio
import json
from collections import defaultdict
from collections.abc import Awaitable, Callable, Collection, Iterable, Mapping, Sequence
from dataclasses import asdict, dataclass, field, replace
from datetime import datetime, timedelta
from functools import cached_property
from typing import Any, TypeGuard, cast

from server.code.app import memory_links
from server.code.app.repo_scope import (
    AnchorTarget,
    anchor_targets,
    namespace_repo_tag,
    repositories_by_id,
    resolve_repository,
    trunk_namespace_of,
)
from server.code.domain.anchor import Definition, bare_name, names_symbol, resolve
from server.code.domain.anchor_globs import stored_name
from server.code.domain.declaration import CONTAINER_KINDS
from server.code.domain.index.remote import repo_id_of
from server.code.domain.index.repo_documents import repo_path_of
from server.core.ch import sequential_reads
from server.core.datetimes import utc_now
from server.core.tombstone_purge import TOMBSTONE_DAYS
from server.knowledge.api.models_anchors import MarkRef
from server.knowledge.app import client_channel, frontmatter_reads, mark_refs
from server.knowledge.app.document_rules import (
    NamespaceAnchorRules,
    anchor_rules_of,
    text_owner_of,
)
from server.knowledge.app.mark_writes import MarkWrites, WavePlan, write_wave
from server.knowledge.domain import anchor_grammar as grammar
from server.knowledge.domain import check_rules, hidden_text, md_links
from server.knowledge.domain.anchor_grammar import (
    AnchorRules,
    AnchorWarning,
    AutoPolicy,
    Declared,
    ParsedDocument,
    RepoAnchorOptions,
    RepoScope,
)
from server.knowledge.domain.anchor_plan import (
    AnchorPlan,
    AnchorRowIn,
    MarkPlanInput,
    PlanInput,
    Resolve,
    Wanted,
    derived,
    plan,
    plan_marks,
    to_resolve,
)
from server.knowledge.domain.anchor_rows import AnchorRow, anchor_row, tombstones, version_after
from server.knowledge.domain.decision_links import FM_KEY as DECISIONS_KEY
from server.knowledge.domain.document_links import LinkWarning
from server.knowledge.domain.frontmatter import LINK_KEYS, Frontmatter
from server.knowledge.domain.marks import (
    ClientChannel,
    Close,
    CloseHow,
    Mark,
    actor_kind,
    carried_open,
    close_parts,
    open_parts,
    rekeyed,
    reopened,
    stored_channel,
)
from server.knowledge.domain.md_links import TextLinks
from server.knowledge.domain.sections import DOCUMENT_KEY, DocSection, SectionLookup, from_record
from server.knowledge.domain.sections import to_record as sections_to_record
from server.knowledge.domain.sources import REPO_DOCUMENTS_ACTOR, SYNC_WORKER_ACTOR
from server.knowledge.store import document_anchors, document_links, document_marks, document_parses
from server.knowledge.store.document_links import LinkRow
from server.knowledge.store.document_marks import DocIdentity
from server.knowledge.store.document_parses import ParseRow
from server.knowledge.store.documents import DocumentRow

# not a setting: above this many characters a parse runs off the event loop
_PARSE_IN_THREAD_CHARS = 16_384

WriterReads = Callable[[str], Awaitable[bool]]
Links = tuple[tuple[str, str], ...]  # a parse's frontmatter replaces: (key, entry)


@dataclass(frozen=True)
class AnchorOutcome:
    """What a write answers about its anchors and its links."""

    warnings: list[AnchorWarning] = field(default_factory=list)
    properties_skipped: list[str] = field(default_factory=list)
    marks_cleared: list[MarkRef] = field(default_factory=list)  # the parts this write closed
    marks_open: list[MarkRef] = field(default_factory=list)  # the marks open after it
    deferred: bool = False  # the effects did not run, so the lists say nothing
    link_warnings: list[LinkWarning] = field(default_factory=list)  # frontmatter replaces
    links_changed: bool = False  # an edge or a source part changed


@dataclass(frozen=True)
class RevisionPlan:
    """Everything one document's anchoring inserts."""

    namespace: str
    source_uri: str
    anchors: list[AnchorRow]  # new rows, versions and tombstones
    parse: ParseRow | None  # None: the record stays current (a metadata-only write)
    outcome: AnchorOutcome
    anchor_commit: Mapping[str, str] = field(default_factory=dict)  # code namespace -> commit
    read_index: bool = False  # resolution read a repository's code index
    marks: MarkWrites = field(default_factory=MarkWrites)  # the marks this write closes or opens
    fm_links: Links | None = None  # the frontmatter replaces of the text; None: a delete
    previous_fm_links: Links | None = None  # the previous record's; () when none
    # the previous record an older parse version wrote: its build may have left
    # frontmatter edges its text no longer names
    older_record: bool = False
    # the text has no `decisions` key while the previous record named decisions: the
    # rests_on edges a later build linked end here (`drops_decisions`)
    drops_decisions: bool = False
    # the current record a write keeps (`parse` None), as its next version: written only
    # when the write's link warnings differ from it
    kept: ParseRow | None = None

    # (mark_id, part key) of every open part this write closes
    cleared_parts: frozenset[tuple[str, str]] = frozenset()

    def with_link_warnings(self, warnings: Sequence[LinkWarning]) -> RevisionPlan:
        """The plan with its parse record holding the frontmatter replaces not linked. A
        kept record is written again when they changed: the writer's grants decide them."""
        text = json.dumps([asdict(w) for w in warnings])
        if self.parse is not None:
            return replace(self, parse=cast(ParseRow, {**self.parse, "link_warnings": text}))
        if self.kept is None or self.kept["link_warnings"] == text:
            return self
        return replace(self, parse=cast(ParseRow, {**self.kept, "link_warnings": text}))


@dataclass(frozen=True)
class _Index:
    """What resolution read of one repository's index."""

    repo_id: str
    code_namespace: str
    head: str
    by_name: Mapping[str, list[Definition]]
    defined: Mapping[str, set[str]]  # path -> the names of by_name defined there
    present: set[str]
    globs: set[int]


def frontmatter_repo_id(org: str, ref: str) -> str:
    """The id of the repository a `loom-repo:` value names: an id form needs no registry,
    any other spelling is looked up; '' when none is configured. RegistryUnread
    propagates: an unread registry never reads as an unknown name."""
    if rid := repo_id_of(ref):
        return rid
    found = resolve_repository(org, ref)
    return found.repo_id if found is not None else ""


def _trunk_repo(org: str, namespace: str) -> str:
    """The id of the repository whose trunk code namespace `namespace` is; ''."""
    if trunk_namespace_of(org, namespace) != namespace:
        return ""
    return namespace_repo_tag(org, namespace).removeprefix("repo:")


def worker_reads(org: str, namespace: str, row: DocumentRow, scope: RepoScope) -> WriterReads:
    """What a write without a principal may resolve against: the trunk a document is a
    file of, the default repository its namespace's administrator set, and the tagged
    repositories of a source sync's copy."""
    trunk = trunk_namespace_of(org, namespace) == namespace

    async def reads(code_namespace: str) -> bool:
        if trunk and code_namespace == namespace:
            return True
        if scope.via == "default":
            return True
        return row.actor == SYNC_WORKER_ACTOR and scope.via == "tag"

    return reads


@dataclass(frozen=True)
class _ScopeInputs:
    """What beside the text decides a document's repository scope, read once a write."""

    trunk_repo: str  # the repository whose trunk the document is a file of; ''
    frontmatter_repo_id: str  # the repository its `loom-repo:` names; ''
    rules: NamespaceAnchorRules  # its namespace's default repository and switch

    @classmethod
    def of(
        cls, org: str, namespace: str, fm: Frontmatter, rules: NamespaceAnchorRules
    ) -> _ScopeInputs:
        fid = frontmatter_repo_id(org, fm.repo) if fm.repo else ""
        return cls(_trunk_repo(org, namespace), fid, rules)

    def scope(self, row: DocumentRow, fm: Frontmatter) -> RepoScope:
        """The scope the parse will find, capped as it caps it."""
        return grammar.capped_scope(
            grammar.repository_scope(
                trunk_repo=self.trunk_repo,
                tags=row.tags,
                frontmatter_repo=fm.repo,
                frontmatter_repo_id=self.frontmatter_repo_id,
                document_repo=self.rules.document_repo,
                document_repo_ref=self.rules.document_repo_ref,
            )
        )


def rules_of(rules: NamespaceAnchorRules, targets: Mapping[str, AnchorTarget]) -> AnchorRules:
    """The rules a parse runs under: the namespace's, and the switches of the scope
    repositories that are indexed."""
    return AnchorRules(
        rules.document_repo,
        rules.auto_anchors,
        {rid: RepoAnchorOptions.of(t.options) for rid, t in targets.items() if t.head},
        rules.document_repo_ref,
    )


async def rules_now(org: str, namespace: str, repo_ids: Sequence[str]) -> AnchorRules:
    """The rules a parse of a document of `namespace` scoped to `repo_ids` runs under
    now: what the reconcile leg compares a record's digest with."""
    namespace_rules, targets = await asyncio.gather(
        anchor_rules_of(org, namespace), anchor_targets(org, repo_ids)
    )
    return rules_of(namespace_rules, targets)


@dataclass(frozen=True)
class _Setting:
    """What a revision is parsed in: its stored record, its frontmatter, what decides its
    repository scope, the scope, the anchor rules it is parsed under, and the scope's
    repositories, all and those the writer reads."""

    rec: ParseRow | None
    fm: Frontmatter
    inputs: _ScopeInputs
    scope: RepoScope
    targets: Mapping[str, AnchorTarget]
    rules: AnchorRules
    readable: dict[str, AnchorTarget]

    @classmethod
    async def read(
        cls, row: DocumentRow, wave: WaveReads, writer_reads: WriterReads | None
    ) -> _Setting:
        org, ns = row.org, row.namespace
        fm = await frontmatter_reads.read(row.content)
        inputs = _ScopeInputs.of(org, ns, fm, await wave.rules(org, ns))
        scope = inputs.scope(row, fm)
        targets = await wave.targets(org, scope.repo_ids)
        readable = await _readable(targets, writer_reads or worker_reads(org, ns, row, scope))
        return cls(
            wave.record(org, ns, row.source_uri),
            fm,
            inputs,
            scope,
            targets,
            rules_of(inputs.rules, targets),
            readable,
        )


def decode_warnings(text: str) -> list[AnchorWarning]:
    """The warnings a parse record stores."""
    return [AnchorWarning(**w) for w in json.loads(text or "[]")]


def _unknown_now_readable(org: str, rec: ParseRow, readable: Collection[str]) -> bool:
    """Whether a repository a stored `repository_unknown` warning names is one the writer
    reads now (`readable`, repo ids): the record then holds refused rows this writer can
    resolve."""
    return any(
        w.code == "repository_unknown"
        and bool(w.declared)
        and frontmatter_repo_id(org, w.declared) in readable
        for w in decode_warnings(rec["anchor_warnings"])
    )


def _current(
    org: str,
    row: DocumentRow,
    rec: ParseRow | None,
    *,
    scope: RepoScope,
    rules: AnchorRules,
    readable: Collection[str],
) -> ParseRow | None:
    """The stored record when it already says everything this revision would: the same
    title and text (`content_sha256` hashes both), parse version, inputs, rules and
    scope, and no refused repository the writer now reads; else None."""
    if rec is None or not document_parses.is_current(
        rec, content_sha256=row.content_sha256, version=row.version
    ):
        return None
    same = (
        rec["parse_version"] >= grammar.PARSE_VERSION
        and rec["inputs_sha256"]
        == grammar.row_inputs(row.tags, row.auto_anchors_off, row.hidden_json)
        and rec["rules_digest"] == rules.digest()
        and list(scope.repo_ids) == list(rec["repo_ids"])
    )
    return rec if same and not _unknown_now_readable(org, rec, readable) else None


def _links(rec: ParseRow | None) -> Links:
    """A live record's frontmatter replaces; () for none. A later build's record also
    holds `decisions` pairs (`_decision_pairs`), which name no document."""
    if rec is None or rec["tombstoned_at"] is not None:
        return ()
    return tuple((k, a) for k, a in rec["fm_links"] if k in LINK_KEYS)


def _decision_pairs(rec: ParseRow | None) -> list[str]:
    """The decision addresses a later build's live record holds as `decisions` pairs."""
    if rec is None or rec["tombstoned_at"] is not None:
        return []
    return [a for k, a in rec["fm_links"] if k == DECISIONS_KEY]


def drops_decisions(fm: Frontmatter, rec: ParseRow | None) -> bool:
    """Whether a revision whose frontmatter is `fm` removed the whole `decisions` key that
    the previous record `rec` named, in any form: a later build's pairs, or this build's
    property or skipped entry. Only such a record can sit beside live rests_on edges,
    which the build that links them would never re-plan for a record naming none."""
    if grammar.names_decisions(fm.properties, fm.skipped) or rec is None:
        return False
    return bool(_decision_pairs(rec)) or grammar.names_decisions(
        rec["properties"], rec["properties_skipped"]
    )


def _unchanged(
    row: DocumentRow,
    rec: ParseRow,
    warnings: list[AnchorWarning],
    open_marks: Sequence[Mark],
    *,
    writer: str,
    at: datetime,
) -> RevisionPlan:
    """The plan of a write its current record already describes: nothing to insert
    unless its link warnings changed, and `open_marks`, the document's, still open."""
    _, still = mark_refs.settled(open_marks, (), from_record(rec["sections"]))
    outcome = AnchorOutcome(warnings, list(rec["properties_skipped"]), marks_open=still)
    links = _links(rec)
    return RevisionPlan(
        row.namespace,
        row.source_uri,
        anchors=[],
        parse=None,
        outcome=outcome,
        fm_links=links,
        previous_fm_links=links,
        kept=cast(ParseRow, {**rec, "actor": writer, "version": version_after(rec["version"], at)}),
    )


class WaveReads:
    """The reads the plans of one wave share: every document's parse record and open
    marks, read before the plans start with one statement per namespace and one per org,
    and each repository scope's anchor targets and each namespace's rules, read once for
    all the plans that name them. The marks are read whatever the record holds: a page
    built from sources holds its source mark without any anchor."""

    def __init__(
        self,
        records: Mapping[tuple[str, str, str], ParseRow],
        marks: Mapping[tuple[str, str, str], list[Mark]],
    ) -> None:
        self._records = records  # (org, namespace, source_uri) -> its record
        self._marks = marks  # (org, namespace, source_uri) -> its open marks
        self._targets: dict[tuple[str, tuple[str, ...]], dict[str, AnchorTarget]] = {}
        self._rules: dict[tuple[str, str], NamespaceAnchorRules] = {}
        # Concurrent plans of one scope or namespace wait for the first one's read.
        self._reading: defaultdict[tuple[str, str | tuple[str, ...]], asyncio.Lock] = defaultdict(
            asyncio.Lock
        )

    @classmethod
    async def read(cls, documents: Iterable[tuple[str, str, str]]) -> WaveReads:
        """The records and open marks of `documents`, each an (org, namespace,
        source_uri)."""
        uris: defaultdict[tuple[str, str], list[str]] = defaultdict(list)
        keys: defaultdict[str, list[tuple[str, str]]] = defaultdict(list)
        for org, ns, uri in documents:
            uris[org, ns].append(uri)
            keys[org].append((ns, uri))
        with sequential_reads():
            found, held = await asyncio.gather(
                asyncio.gather(
                    *(document_parses.records(org, ns, u) for (org, ns), u in uris.items())
                ),
                asyncio.gather(*(document_marks.open_of_documents(o, k) for o, k in keys.items())),
            )
        return cls(
            {
                (org, ns, uri): rec
                for (org, ns), recs in zip(uris, found, strict=True)
                for uri, rec in recs.items()
            },
            {
                (org, ns, uri): ms
                for org, marks in zip(keys, held, strict=True)
                for (ns, uri), ms in marks.items()
            },
        )

    def record(self, org: str, namespace: str, source_uri: str) -> ParseRow | None:
        return self._records.get((org, namespace, source_uri))

    def open_marks(self, org: str, namespace: str, source_uri: str) -> list[Mark]:
        return self._marks.get((org, namespace, source_uri), [])

    def marks_of(self, org: str) -> dict[tuple[str, str], list[Mark]]:
        """The open marks of the wave's documents of `org`, by (namespace, source_uri)."""
        return {(ns, uri): ms for (o, ns, uri), ms in self._marks.items() if o == org}

    async def targets(self, org: str, repo_ids: Sequence[str]) -> Mapping[str, AnchorTarget]:
        key = (org, tuple(repo_ids))
        async with self._reading[key]:
            if key not in self._targets:
                self._targets[key] = await anchor_targets(org, repo_ids)
        return self._targets[key]

    async def rules(self, org: str, namespace: str) -> NamespaceAnchorRules:
        key = (org, namespace)
        async with self._reading[key]:
            if key not in self._rules:
                self._rules[key] = await anchor_rules_of(org, namespace)
        return self._rules[key]


async def plan_revision(
    row: DocumentRow,
    *,
    writer: str,
    writer_reads: WriterReads | None,
    at: datetime,
    close: Close,
    prior: DocumentRow | None = None,
    wave: WaveReads | None = None,
    anchor_at: Mapping[str, str] | None = None,
    draft_clears: frozenset[tuple[str, str]] | None = None,
) -> RevisionPlan:
    """What anchoring `row` (just published, under its claim) inserts. Reads only, so a
    draft's write runs it as the dry run of its publish. `writer_reads` says whether the
    writer reads a code namespace; None for a write no principal makes, which reads what
    `worker_reads` allows. `close` is how the parts this revision closes read
    (`close_of`). `wave`: the reads of the wave `row` is planned in; without one, the
    plan reads its own. A draft's publish passes the commit its dry run anchored each
    code namespace at (`anchor_at`) and the (mark, part) pairs it closed
    (`draft_clears`): re-anchored rows start at those commits, and a changed text closes
    no other open part, which keeps its follow state."""
    org, ns, uri = row.org, row.namespace, row.source_uri
    wave = wave or await WaveReads.read([(org, ns, uri)])
    setting = await _Setting.read(row, wave, writer_reads)
    readable = setting.readable
    reads_scope = not _unread(setting.scope, readable)
    current = _current(
        org, row, setting.rec, scope=setting.scope, rules=setting.rules, readable=readable
    )
    held = wave.open_marks(org, ns, uri)
    if current is not None and reads_scope:
        warnings = decode_warnings(current["anchor_warnings"])
        return _unchanged(row, current, warnings, held, writer=writer, at=at)
    parsed, text, stored = await _parsed_and_stored(row, setting, prior, held)
    if current is not None:  # the record's warnings may name what this writer cannot read
        answered = _answered(parsed, [], stored.anchors, readable)
        return _unchanged(row, current, answered, stored.marks, writer=writer, at=at)
    return await _plan_parsed(
        row,
        parsed,
        stored,
        setting,
        writer=writer,
        at=at,
        prior=prior,
        close=close,
        text=text,
        anchor_at=anchor_at,
        draft_clears=draft_clears,
    )


async def marks_open(org: str, namespace: str, source_uri: str) -> list[MarkRef]:
    """The document's open marks with their open anchors, in text order, read now: what a
    write that changed no text answers."""
    wave = await WaveReads.read([(org, namespace, source_uri)])
    rec = wave.record(org, namespace, source_uri)
    sections = from_record(rec["sections"]) if rec is not None else []
    return mark_refs.settled(wave.open_marks(org, namespace, source_uri), (), sections)[1]


@dataclass(frozen=True)
class DryRun:
    """What writing a text would anchor, with nothing written."""

    parsed: ParsedDocument
    anchors: list[AnchorRow]  # the live rows after the write
    warnings: list[AnchorWarning]  # what the write would answer its writer
    links: TextLinks
    readable: frozenset[str]  # the code namespaces resolution read


async def dry_run(
    row: DocumentRow, *, prior: DocumentRow | None, writer_reads: WriterReads, wave: WaveReads
) -> DryRun:
    """What writing `row` over `prior`, the row at its address (None for none), would
    anchor, planned as `plan_revision` plans it and inserting nothing. The record and rows
    stored at its address are merged with, as the write would merge them: a section keeps
    its key, a muted anchor stays muted and a pending name stays pending."""
    setting = await _Setting.read(row, wave, writer_reads)
    parsed, text, stored = await _parsed_and_stored(row, setting, prior, [])
    anchored = await _anchored(
        row, parsed, stored.anchors, setting, writer=row.actor, at=utc_now(), prior=prior
    )
    return DryRun(
        parsed,
        list(anchored.merged.live),
        anchored.answered,
        text.links,
        frozenset(t.repository.code_namespace for t in setting.readable.values()),
    )


@dataclass(frozen=True)
class _Stored:
    """What the document holds now: its anchor rows, tombstones included, and its open
    marks."""

    anchors: list[AnchorRow]
    marks: list[Mark]


async def _parsed_and_stored(
    row: DocumentRow, setting: _Setting, prior: DocumentRow | None, marks: list[Mark]
) -> tuple[ParsedDocument, TextFacts, _Stored]:
    """The parse, its links and sizes, and what it merges with, beside `marks`, the open
    marks the wave read. The rows are read beside the parse when the record may hold
    anchors, else only once the text declares some or names code an automatic anchor may
    follow (a tombstone of an earlier one may hold its key): a document without anchors
    costs no row read."""
    rec, scope = setting.rec, setting.scope
    parse = _parse(row, setting.fm, setting.inputs, setting.rules, rec, prior)
    if _holds_anchors(rec):
        (parsed, text), anchors = await asyncio.gather(parse, _stored(row, rec, scope))
        return parsed, text, _Stored(anchors, marks)
    parsed, text = await parse
    named = parsed.explicit or parsed.automatic
    return parsed, text, _Stored(await _stored(row, rec, scope) if named else [], marks)


def _holds_anchors(rec: ParseRow | None) -> TypeGuard[ParseRow]:
    """Whether `rec`'s document may hold anchor rows: those of the declarations it
    counts (`explicit_anchors`), or automatic ones, which exist only in a repository
    scope."""
    return rec is not None and (rec["explicit_anchors"] > 0 or bool(rec["repo_ids"]))


def close_of(row: DocumentRow, writer: str, at: datetime, *, channel: ClientChannel) -> Close:
    """How a write of `row` by `writer` through `channel` closes the parts it closes: its
    revision, and for a repository document the commit that last changed the file and
    its author. Only the repository documents mirror writes those: another writer's
    metadata keys of the same names are not read, so no client names the commit a close
    records."""
    meta = json.loads(row.metadata or "{}") if row.actor == REPO_DOCUMENTS_ACTOR else {}
    return Close(
        how="text_changed",
        by=writer,
        by_kind=actor_kind(writer),
        channel=channel,
        at=at,
        revision=row.revision,
        commit=str(meta.get("repo_commit_changed") or ""),
        commit_author=str(meta.get("repo_commit_author") or ""),
    )


def _mark_writes(
    org: str, identity: DocIdentity, changes: Sequence[tuple[Mark | None, Mark]], *, actor: str
) -> MarkWrites:
    out = MarkWrites()
    for before, after in changes:
        out.add(org, identity, before=before, after=after, actor=actor)
    return out


@dataclass(frozen=True)
class TextFacts:
    """What the document check reads of a parsed text: the links it follows, and the
    text's UTF-8 bytes and each section's (`check_rules.sizes`)."""

    links: TextLinks
    content_bytes: int
    section_bytes: Sequence[int]


async def _parse(
    row: DocumentRow,
    fm: Frontmatter,
    inputs: _ScopeInputs,
    rules: AnchorRules,
    rec: ParseRow | None,
    prior: DocumentRow | None,
) -> tuple[ParsedDocument, TextFacts]:
    """The revision's parse, the links of its text the document check follows and its
    sizes."""
    previous = from_record(rec["sections"]) if rec is not None else []
    same_text = (
        prior is not None and rec is not None and prior.content_sha256 == rec["content_sha256"]
    )
    hidden = hidden_text.row_ranges(row)
    kwargs: dict[str, Any] = {
        "text": row.content,
        "frontmatter": fm,
        "source_uri": row.source_uri,
        "tags": row.tags,
        "trunk_repo": inputs.trunk_repo,
        "frontmatter_repo_id": inputs.frontmatter_repo_id,
        "repo_path": repo_path_of(row.source_uri, row.tags),
        "rules": rules,
        "document_flag_off": bool(row.auto_anchors_off),
        "previous_sections": previous,
        "previous_text": prior.content if same_text and prior is not None else "",
        "hidden": hidden,
    }
    owner = text_owner_of(row, uri=row.source_uri)

    def parse() -> tuple[ParsedDocument, TextFacts]:
        parsed = grammar.parse_document(**kwargs)
        found = md_links.links(
            row.content,
            parsed.sections,
            source_uri=row.source_uri,
            owner=owner.kind,
            repo=owner.repo,
            repo_path=owner.repo_path,
            hidden=hidden,
        )
        total, by_section = check_rules.sizes(row.content, parsed.sections)
        return parsed, TextFacts(found, total, by_section)

    if len(row.content) > _PARSE_IN_THREAD_CHARS:
        return await asyncio.to_thread(parse)
    return parse()


def _code_namespaces(org: str, repo_ids: Sequence[str]) -> set[str]:
    """The trunk code namespaces of the configured repositories among `repo_ids`; the
    registry is not read for none."""
    if not repo_ids:
        return set()
    by_id = repositories_by_id(org)
    return {by_id[rid].code_namespace for rid in repo_ids if rid in by_id}


async def _stored(row: DocumentRow, rec: ParseRow | None, scope: RepoScope) -> list[AnchorRow]:
    """The document's stored rows, tombstones included, in every repository its previous
    record or its scope now names, and in none ('')."""
    ids = [*scope.repo_ids, *(rec["repo_ids"] if rec is not None else [])]
    cns = _code_namespaces(row.org, ids) | {""}
    with sequential_reads():
        found = await document_anchors.for_documents(
            row.org, row.namespace, [row.source_uri], code_namespaces=sorted(cns)
        )
    return found.get(row.source_uri, [])


async def _readable(
    targets: Mapping[str, AnchorTarget], writer_reads: WriterReads
) -> dict[str, AnchorTarget]:
    ids = list(targets)
    answers = await asyncio.gather(
        *(writer_reads(targets[rid].repository.code_namespace) for rid in ids)
    )
    return {rid: targets[rid] for rid, ok in zip(ids, answers, strict=True) if ok}


def _anchor_commit(row: DocumentRow, heads: Mapping[str, _Head]) -> dict[str, str]:
    """code namespace -> the commit re-anchored rows take: the repository documents
    mirror's own commit for a copy in its trunk, else the head resolution read."""
    commits = {h.code_namespace: h.commit for h in heads.values()}
    if row.actor == REPO_DOCUMENTS_ACTOR and row.namespace in commits:
        commit = str(json.loads(row.metadata or "{}").get("repo_commit") or "")
        if commit:
            commits[row.namespace] = commit
    return commits


@dataclass(frozen=True)
class _Head:
    code_namespace: str
    commit: str  # the fetched tip, else the indexed head


@dataclass(frozen=True)
class _Anchored:
    """A parse's anchors resolved and merged with the stored rows."""

    inp: PlanInput
    heads: Mapping[str, _Head]  # the indexed scope repositories the writer reads
    merged: AnchorPlan
    warnings: list[AnchorWarning]  # what the record stores
    answered: list[AnchorWarning]  # what the write answers its writer
    read_index: bool  # resolution read a repository's code index


async def _anchored(
    row: DocumentRow,
    parsed: ParsedDocument,
    stored: list[AnchorRow],
    setting: _Setting,
    *,
    writer: str,
    at: datetime,
    prior: DocumentRow | None,
    held: frozenset[str] = frozenset(),
    anchor_at: Mapping[str, str] | None = None,
) -> _Anchored:
    """`parsed`'s anchors resolved and merged with `stored`. `held`: the open parts a
    draft's publish leaves open; `anchor_at`: the commit its dry run anchored each code
    namespace at."""
    targets, readable, rec = setting.targets, setting.readable, setting.rec
    heads = {
        rid: _Head(t.repository.code_namespace, t.tip or t.head)
        for rid, t in readable.items()
        if t.head
    }
    refused = _unread(parsed.scope, readable)
    unread = frozenset(targets[rid].repository.code_namespace for rid in refused if rid in targets)
    commits = _anchor_commit(row, heads) | dict(anchor_at or {})
    inp = _plan_input(row, parsed, stored, rec, setting.rules, commits, writer, unread, prior=prior)
    inp = replace(inp, held=held)
    need = to_resolve(inp)
    wanted = {w.anchor_key for w in need.explicit}
    explicit = [d for d in parsed.explicit if d.anchor_key in wanted]
    resolution = await resolve_anchors(
        row.org,
        parsed,
        explicit,
        heads={rid: h.commit for rid, h in heads.items()},
        readable=set(readable),
        targets=targets,
        need=need,
        stored=stored,
    )
    merged = plan(inp, need, resolution.rows, at=at)
    limits = [*resolution.warnings, *_kept_limits(parsed, rec, need)]
    if merged.dropped:
        limits.append(_rows_bound())
    warnings = _warnings(parsed, limits, merged.live, refused)
    if refused:
        resolved = {r["anchor_key"] for r in resolution.rows}
        answered = _answered(parsed, resolution.warnings, merged.live, readable, resolved)
    else:
        answered = warnings
    return _Anchored(inp, heads, merged, warnings, answered, resolution.read_index)


async def _plan_parsed(
    row: DocumentRow,
    parsed: ParsedDocument,
    stored: _Stored,
    setting: _Setting,
    *,
    writer: str,
    at: datetime,
    prior: DocumentRow | None,
    close: Close,
    text: TextFacts,
    anchor_at: Mapping[str, str] | None = None,
    draft_clears: frozenset[tuple[str, str]] | None = None,
) -> RevisionPlan:
    held = _held(stored.marks, draft_clears)
    anchored = await _anchored(
        row,
        parsed,
        stored.anchors,
        setting,
        writer=writer,
        at=at,
        prior=prior,
        held=held,
        anchor_at=anchor_at,
    )
    rec, merged, inp = setting.rec, anchored.merged, anchored.inp
    # the setter of a switch closes the parts only when the switch changed since the
    # previous parse; a scope change is the writer's own act
    switched = inp.rules_changed and inp.previous_scope == inp.scope
    auto_close = _auto_close(
        parsed.auto, setting.inputs.rules, setting.targets, close, switched=switched
    )
    mark_input = replace(
        _mark_input(row, parsed, rec, merged, inp, stored.marks, close, auto_close), held=held
    )
    marked = plan_marks(mark_input, at=at)
    if marked.opens and await _replaced(row):
        marked = plan_marks(replace(mark_input, replaced=True), at=at)
    identity = DocIdentity(row.agent, row.user_id, row.session_id)
    cleared, still = mark_refs.settled(stored.marks, marked.changes, parsed.sections)
    return RevisionPlan(
        row.namespace,
        row.source_uri,
        anchors=marked.anchors,
        parse=record_of(
            row,
            parsed,
            setting.rules,
            anchored.warnings,
            writer=writer,
            at=at,
            rec=rec,
            auto_anchors=_auto_found(inp, anchored.heads),
            text=text,
        ),
        outcome=AnchorOutcome(anchored.answered, list(parsed.frontmatter.skipped), cleared, still),
        anchor_commit=inp.anchor_commit,
        read_index=anchored.read_index,
        marks=_mark_writes(row.org, identity, marked.changes, actor=writer),
        fm_links=parsed.frontmatter.links,
        previous_fm_links=_links(rec),
        older_record=rec is not None and rec["parse_version"] < grammar.PARSE_VERSION,
        drops_decisions=drops_decisions(parsed.frontmatter, rec),
        cleared_parts=_cleared_parts(marked.changes),
    )


def _auto_found(inp: PlanInput, heads: Mapping[str, _Head]) -> bool:
    """Whether the record says the document's automatic anchors are found: they are on,
    and the writer reads an index of the scope, or the previous record found them in the
    same scope (a writer who reads none cannot tell). Until a record says so, the next
    parse that reads an index finds every section again: after a repository's first
    index, or after a worker that reads no scope repository parsed the document."""
    carried = inp.previous_auto is True and inp.previous_scope == inp.scope
    return inp.auto and (bool(heads) or carried)


async def _replaced(row: DocumentRow) -> bool:
    """Whether a live document replaces `row`'s: then the write opens no part."""
    with sequential_reads():
        found = await document_links.replaced(row.org, [(row.namespace, row.source_uri)])
    return bool(found)


def _held(
    open_marks: Sequence[Mark], draft_clears: frozenset[tuple[str, str]] | None
) -> frozenset[str]:
    """The open parts' keys a draft's publish leaves open: those its dry run did not close;
    none for any other write."""
    if draft_clears is None:
        return frozenset()
    return frozenset(
        p["key"]
        for m in open_marks
        for p in open_parts(m)
        if (m.mark_id, p["key"]) not in draft_clears
    )


def _cleared_parts(changes: Sequence[tuple[Mark | None, Mark]]) -> frozenset[tuple[str, str]]:
    """(mark_id, part key) of each part open before a change and closed by it."""
    out: set[tuple[str, str]] = set()
    for before, after in changes:
        if before is None:
            continue
        was = {p["key"] for p in open_parts(before)}
        out |= {
            (after.mark_id, p["key"]) for p in after.parts if p["closed_at"] and p["key"] in was
        }
    return frozenset(out)


def automatic_allowed(parsed: ParsedDocument) -> bool:
    """Whether the document's automatic anchors are on: every switch allows them and no
    marker above its first heading turns them off."""
    return parsed.auto.allowed and DOCUMENT_KEY not in parsed.auto_off_sections


def _auto_close(
    auto: AutoPolicy,
    rules: NamespaceAnchorRules,
    targets: Mapping[str, AnchorTarget],
    close: Close,
    *,
    switched: bool,
) -> Close:
    """How a part closes when automatic anchors were turned off: in the name of who set
    the namespace's or the repository's switch that turned them off when that switch
    changed since the previous parse (`switched`), else as the write closes (a scope
    change, the document's switch, its frontmatter key, a marker)."""
    by, channel = "", ""
    if switched and auto.off_by == "namespace":
        by, channel = rules.set_by, rules.channel
    elif switched and auto.off_by in ("repository", "excluded_path") and auto.off_repo in targets:
        options = targets[auto.off_repo].options
        by, channel = options.auto_anchors_set_by, options.auto_anchors_channel
    if not by:
        return replace(close, how="auto_anchors_off")
    return replace(
        close,
        how="auto_anchors_off",
        by=by,
        by_kind=actor_kind(by),
        channel=stored_channel(channel),
    )


def _mark_input(
    row: DocumentRow,
    parsed: ParsedDocument,
    rec: ParseRow | None,
    merged: AnchorPlan,
    inp: PlanInput,
    open_marks: Sequence[Mark],
    close: Close,
    auto_close: Close,
) -> MarkPlanInput:
    live_rec = rec if rec is not None and rec["tombstoned_at"] is None else None
    previous = from_record(live_rec["sections"]) if live_rec is not None else []
    return MarkPlanInput(
        org=row.org,
        namespace=row.namespace,
        source_uri=row.source_uri,
        anchor_plan=merged,
        sections_after=parsed.sections,
        previous_tokens={s.key: s.token_sha256 for s in previous},
        open_marks=open_marks,
        anchor_commit=inp.anchor_commit,
        close=close,
        doc_version=row.version,
        auto_close=auto_close,
    )


def _previous_off(
    live_rec: ParseRow | None,
    previous: Sequence[DocSection],
    parsed: ParsedDocument,
    *,
    text_changed: bool,
    prior: DocumentRow | None,
) -> frozenset[str] | None:
    """The sections a marker turned automatic anchors off in at the live record, read
    from its text: the new one, or `prior`'s; None when neither is that text (the
    record trails an earlier write)."""
    if live_rec is None:
        return frozenset()
    if not text_changed:
        return parsed.auto_off_sections
    if prior is not None and prior.content_sha256 == live_rec["content_sha256"]:
        return grammar.auto_off_sections(hidden_text.row_shape(prior), previous)
    return None


def _plan_input(
    row: DocumentRow,
    parsed: ParsedDocument,
    stored: list[AnchorRow],
    rec: ParseRow | None,
    rules: AnchorRules,
    anchor_commit: Mapping[str, str],
    writer: str,
    unread: frozenset[str],
    *,
    prior: DocumentRow | None,
) -> PlanInput:
    """What the merge reads; every version it writes carries `writer`, the actor of this
    write."""
    live_rec = rec if rec is not None and rec["tombstoned_at"] is None else None
    previous = from_record(live_rec["sections"]) if live_rec is not None else []
    predates = live_rec is not None and live_rec["parse_version"] < grammar.AUTO_SINCE_PARSE_VERSION
    text_changed = not document_parses.is_current(
        live_rec, content_sha256=row.content_sha256, version=row.version
    )
    return PlanInput(
        identity={
            "org": row.org,
            "namespace": row.namespace,
            "source_uri": row.source_uri,
            "agent": row.agent,
            "user_id": row.user_id,
            "session_id": row.session_id,
            "actor": writer,
        },
        sections=parsed.sections,
        previous_hashes={s.key: s.text_hash for s in previous},
        previous_scope=tuple(live_rec["repo_ids"]) if live_rec is not None else None,
        scope=parsed.scope.repo_ids,
        text_changed=text_changed,
        rules_changed=live_rec is not None and live_rec["rules_digest"] != rules.digest(),
        wanted=[
            Wanted(d.anchor_key, d.section_key, d.channel, d.kind, d.declared)
            for d in parsed.explicit
        ],
        stored=stored,
        anchor_commit=anchor_commit,
        # a record parsed before automatic anchors stored them off, whatever its switches
        previous_auto=(
            bool(live_rec["auto_anchors"]) if live_rec is not None and not predates else None
        ),
        auto=automatic_allowed(parsed),
        auto_off_sections=parsed.auto_off_sections,
        automatic=frozenset(parsed.automatic),
        previous_off=_previous_off(
            live_rec, previous, parsed, text_changed=text_changed, prior=prior
        ),
        predates_auto=predates,
        unread=unread,
    )


async def _read_index(
    org: str,
    repo_id: str,
    code_namespace: str,
    head: str,
    explicit: Sequence[Declared],
    files: Sequence[str],
    names: Sequence[str],
) -> _Index:
    globs = [(d.glob.prefix, d.glob.re2) for d in explicit if d.glob is not None]
    found, present, hits = await asyncio.gather(
        memory_links.candidates(org, code_namespace, names=list(names)) if names else _ready([]),
        memory_links.present_paths(org, code_namespace, files) if files else _ready(set()),
        memory_links.glob_hits(org, code_namespace, globs) if globs else _ready(set()),
    )
    by_name: dict[str, list[Definition]] = {}
    defined: dict[str, set[str]] = {}
    for c in found:
        name = c.name or bare_name(c.qualified_name)
        by_name.setdefault(name, []).append(c)
        defined.setdefault(c.path, set()).add(name)
    return _Index(repo_id, code_namespace, head, by_name, defined, present, hits)


async def _ready[T](value: T) -> T:
    """`value`, in a gather slot whose read is not needed."""
    return value


@dataclass(frozen=True)
class _Lookup:
    """What one resolution asks every scope index: the names, the files."""

    names: list[str]
    files: list[str]

    @classmethod
    def of(
        cls,
        parsed: ParsedDocument,
        explicit: Sequence[Declared],
        automatic: Collection[str],
        cited: Collection[str],
    ) -> _Lookup:
        """The bare names of the symbols and of the automatic candidates of the sections
        `automatic`, and the names the sections of file anchors cite (a file anchor
        tracks those its file defines); the files of the file anchors, and of the
        document-level ones, whose rows in the sections `cited` need the names those
        cite."""
        names = {bare_name(d.name) for d in explicit if d.kind == "symbol"}
        names.update(bare_name(n) for key, n in parsed.automatic if key in automatic)
        files = {d.path for d in explicit if d.kind == "file"}
        for d in explicit:
            if d.kind == "file" and d.section_key != DOCUMENT_KEY:
                names.update(parsed.cited.get(d.section_key, ()))
        if cited and (documents := _document_files(parsed)):
            files.update(d.path for d in documents)
            for key in cited:
                names.update(parsed.cited.get(key, ()))
        return cls(sorted(names), sorted(files))


def _is_document_file(d: Declared) -> bool:
    """A frontmatter file anchor, whose per-section rows track the names its file
    defines in each section."""
    return d.kind == "file" and d.channel == "frontmatter"


def _document_files(parsed: ParsedDocument) -> list[Declared]:
    return [d for d in parsed.explicit if _is_document_file(d)]


@dataclass(frozen=True)
class Resolution:
    """What resolution found: a row for each declaration, automatic anchor and
    per-section row of a document-level file, and the automatic sections past their
    bound."""

    rows: list[AnchorRowIn] = field(default_factory=list)
    warnings: list[AnchorWarning] = field(default_factory=list)
    read_index: bool = False  # it read a repository's code index


async def resolve_anchors(
    org: str,
    parsed: ParsedDocument,
    explicit: Sequence[Declared],
    *,
    heads: Mapping[str, str],
    readable: set[str],
    targets: Mapping[str, AnchorTarget],
    need: Resolve,
    stored: Sequence[AnchorRow] = (),
) -> Resolution:
    """A row for each of `explicit`, resolved on the index of the scope repositories the
    writer reads (`heads`: repo id -> the commit to anchor at), the automatic anchors and
    per-section rows of the sections `need` names, and their other file anchors with the
    names they track now. A declaration none of the repositories the writer reads holds
    is stored refused when the scope names one they cannot read, since it may be there;
    one in a scope with no repository, or with no indexed one, unresolved with the
    reason. Names written as code find anchors only in an index the writer reads."""
    on = automatic_allowed(parsed)
    sections = need.sections if on else frozenset()
    # a document-level file anchor resolved again gets its rows in every section
    again = on and any(_is_document_file(d) for d in explicit)
    cited = {s.key for s in parsed.sections} if again else sections
    recite = _recited(parsed, explicit, need, stored)
    lookup = _Lookup.of(parsed, [*explicit, *(d for d, _ in recite)], sections, cited)
    if not explicit and not recite and not (heads and (lookup.names or lookup.files)):
        return Resolution()
    indexes = await asyncio.gather(
        *(
            _read_index(
                org,
                rid,
                targets[rid].repository.code_namespace,
                heads[rid],
                explicit,
                lookup.files,
                lookup.names,
            )
            for rid in parsed.scope.repo_ids
            if rid in heads
        )
    )
    known = {rid: t.repository.code_namespace for rid, t in targets.items()}
    trails = {t.repository.code_namespace for t in targets.values() if t.tip and t.tip != t.head}
    resolver = _Resolver(parsed, explicit, list(indexes), readable, known)
    automatic = _Automatic(resolver, need, trails, stored)
    rows = [
        r for key in sorted(sections, key=lambda k: resolver.order[k]) for r in automatic.of(key)
    ]
    resolver.automatic_names = automatic.names
    rows += [resolver.row(d) for d in explicit]
    rows += [r for d, p in recite if (r := resolver.recited(d, p)) is not None]
    rows += resolver.companions(explicit, sections)
    return Resolution(rows, automatic.warnings, bool(indexes))


def _recited(
    parsed: ParsedDocument, explicit: Sequence[Declared], need: Resolve, stored: Sequence[AnchorRow]
) -> list[tuple[Declared, AnchorRow]]:
    """The section file anchors of the sections `need` finds again that are not resolved
    again, each with its resolved stored row: the names they track follow the switches."""
    again = {d.anchor_key for d in explicit}
    live = {
        r["anchor_key"]: r for r in stored if r["tombstoned_at"] is None and r["resolvable"] == 1
    }
    return [
        (d, live[d.anchor_key])
        for d in parsed.explicit
        if d.kind == "file"
        and d.section_key != DOCUMENT_KEY
        and d.section_key in need.sections
        and d.anchor_key not in again
        and d.anchor_key in live
    ]


def _in(r: AnchorRowIn, idx: _Index) -> AnchorRowIn:
    """`r` placed in the repository `idx` read, at the head it read."""
    return {**r, "repo_id": idx.repo_id, "code_namespace": idx.code_namespace, "head": idx.head}


def _as_found(p: AnchorRow) -> AnchorRowIn:
    """A stored row as resolution answers one, at the commit it was last checked."""
    found = {k: p[k] for k in AnchorRowIn.__annotations__ if k != "head"}  # type: ignore[literal-required]
    return cast(AnchorRowIn, {**found, "head": p["checked_commit"]})


class _Resolver:
    """One declaration's row, by the scope, what the writer reads and the indexes."""

    def __init__(
        self,
        parsed: ParsedDocument,
        explicit: Sequence[Declared],
        indexes: list[_Index],
        readable: set[str],
        known: Mapping[str, str],
    ) -> None:
        self.parsed = parsed
        # each glob's place in the list `_read_index` asked about
        globs = [d.anchor_key for d in explicit if d.glob is not None]
        self.glob_at = {key: i for i, key in enumerate(globs)}
        self.indexes = indexes
        self.readable = readable
        self.unread = _unread(parsed.scope, readable)
        self.known = known  # repo id -> trunk code namespace, for the configured ones
        self.sections = {s.key: s for s in parsed.sections}
        self.order = {s.key: i for i, s in enumerate(parsed.sections)}
        # section key -> the bare names it anchors as symbols, which its file anchors do
        # not track; the automatic ones are added once found
        self.symbols: dict[str, set[str]] = {}
        for d in parsed.explicit:
            if d.kind == "symbol":
                self.symbols.setdefault(d.section_key, set()).add(bare_name(d.name))
        self.automatic_names: Mapping[str, set[str]] = {}
        self.on = automatic_allowed(parsed)

    def allowed(self, section_key: str) -> bool:
        """Whether the section's names written as code may anchor, and so its file
        anchors track the names they define."""
        return self.on and section_key not in self.parsed.auto_off_sections

    def base(self, d: Declared) -> AnchorRowIn:
        section = self.sections.get(d.section_key)
        glob = d.glob
        return AnchorRowIn(
            anchor_key=d.anchor_key,
            section_key=d.section_key,
            section_path=list(section.path) if section is not None else [],
            section_sha256=section.text_hash if section is not None else "",
            channel=d.channel,
            declared_in=d.declared_in,
            kind=d.kind,
            declared=d.declared,
            repo_id="",
            code_namespace="",
            path=glob.prefix if glob is not None else (d.path if d.kind == "file" else ""),
            qualified_name=stored_name(glob)
            if glob is not None
            else ("*" if d.kind == "symbol" else ""),
            start_line=0,
            end_line=0,
            state="unresolved",
            reason="",
            resolvable=1,
            tracks=1 if d.kind == "symbol" else 0,
            cited_names=[],
            glob_class=glob.cls if glob is not None else "",
            glob_key=glob.key if glob is not None else "",
            glob_re2=glob.re2 if glob is not None else "",
            glob_rank=glob.rank if glob is not None else 0,
            def_kind="",
            head="",
        )

    def row(self, d: Declared) -> AnchorRowIn:
        r = self.base(d)
        scope = self.parsed.scope
        if not scope.repo_ids:
            if scope.via == "frontmatter":  # a name no repository holds: refused, as unreadable
                return self.refused(r)
            return {**r, "reason": "no_repository_scope"}
        if not self.readable:
            return self.refused(r)
        if not self.indexes:
            first = next(rid for rid in scope.repo_ids if rid in self.readable)
            return {
                **r,
                "reason": "not_indexed",
                "repo_id": first,
                "code_namespace": self.known[first],
            }
        return self.found(d, r)

    def refused(self, r: AnchorRowIn) -> AnchorRowIn:
        """`r` refused, placed in the first configured scope repository the writer cannot
        read, else in none."""
        first = next((rid for rid in self.unread if rid in self.known), "")
        return {
            **r,
            "resolvable": 0,
            "reason": "repository_unknown",
            "repo_id": first,
            "code_namespace": self.known.get(first, ""),
        }

    def matches(self, d: Declared, idx: _Index) -> list[Definition | None]:
        """The targets `d` names in one repository: definitions for a symbol, one entry
        when a file or a glob is there."""
        if d.kind == "file":
            return [None] if d.path in idx.present else []
        if d.glob is not None:
            return [None] if self.glob_at[d.anchor_key] in idx.globs else []
        return self.symbol_targets(d, idx)

    def found(self, d: Declared, r: AnchorRowIn) -> AnchorRowIn:
        hits = [(idx, m) for idx in self.indexes if (m := self.matches(d, idx))]
        if len(hits) > 1:  # in several repositories: none of them is the one
            return {**r, "reason": "ambiguous"}
        if not hits:
            if self.unread:  # it may be in a scope repository the writer cannot read
                return self.refused(r)
            r = _in(r, self.indexes[0])
            return {**r, "reason": "not_found"} if d.kind == "symbol" else {**r, "state": "missing"}
        idx, targets = hits[0]
        if len(targets) > 1:
            return {**_in(r, idx), "reason": "ambiguous"}
        return self.resolved(d, {**_in(r, idx), "state": "fresh"}, idx, targets[0])

    def symbol_targets(self, d: Declared, idx: _Index) -> list[Definition | None]:
        """The distinct definitions `d` names: in its file exactly when it names one
        (`path#Name`, never a tail match), else anywhere."""
        named = {
            (c.path, c.qualified_name): c
            for c in idx.by_name.get(bare_name(d.name), [])
            if names_symbol(d.name, c.qualified_name, c.path) and (not d.path or c.path == d.path)
        }
        return list(named.values())

    def resolved(
        self, d: Declared, r: AnchorRowIn, idx: _Index, target: Definition | None
    ) -> AnchorRowIn:
        if d.kind == "file":
            cited = self.file_cited(d.section_key, d.path, idx)
            return {**r, "cited_names": cited, "tracks": 1 if cited else 0}
        if target is None:  # a glob that matches a file at the head
            return r
        container = target.kind in CONTAINER_KINDS
        cited = self.cited(d.section_key)
        return {
            **r,
            "path": target.path,
            "qualified_name": target.qualified_name,
            "start_line": target.start_line,
            "end_line": target.end_line,
            "def_kind": "container" if container else "leaf",
            "cited_names": cited if container else [],
        }

    @cached_property
    def where(self) -> SectionLookup:
        return SectionLookup(self.parsed.sections)

    @cached_property
    def _document_cited(self) -> list[str]:
        """Every name the sections cite, gathered once for however many containers the
        document level anchors."""
        return grammar.cited_in(self.parsed.cited, DOCUMENT_KEY)

    def cited(self, section_key: str) -> list[str]:
        """The names a section cites as code, sorted; for the document level, every
        section's."""
        if section_key == DOCUMENT_KEY:
            return list(self._document_cited)
        return grammar.cited_in(self.parsed.cited, section_key)

    def file_cited(self, section_key: str, path: str, idx: _Index) -> list[str]:
        """The names a section cites that the file at `path` defines and the section does
        not anchor as symbols, explicitly or automatically; none at the document level
        and none where automatic anchors are off."""
        if section_key == DOCUMENT_KEY or not self.allowed(section_key):
            return []
        anchored = self.symbols.get(section_key, set()) | self.automatic_names.get(
            section_key, set()
        )
        defined = idx.defined.get(path, set())
        cited = (n for n in self.parsed.cited.get(section_key, ()) if n not in anchored)
        return sorted(n for n in cited if n in defined)[: grammar.CITED_NAMES_MAX]

    def recited(self, d: Declared, p: AnchorRow) -> AnchorRowIn | None:
        """The row of a section's file anchor `p` that is not resolved again, with the
        names it tracks under the switches now: found again in its own repository where
        the writer reads it; else, where automatic anchors are now off, `p` tracking
        none; else None, kept as it is (which names it tracks only a reader can tell)."""
        idx = next((i for i in self.indexes if i.code_namespace == p["code_namespace"]), None)
        if idx is not None:
            r = _in(self.base(d), idx)
            if d.path not in idx.present:
                return {**r, "state": "missing"}
            return self.resolved(d, {**r, "state": "fresh"}, idx, None)
        if self.allowed(d.section_key) or not p["tracks"]:
            return None
        return {**_as_found(p), "tracks": 0, "cited_names": []}

    def companions(
        self, explicit: Sequence[Declared], sections: Collection[str]
    ) -> list[AnchorRowIn]:
        """The per-section rows of the document-level file anchors: one in each section
        that cites names its file defines, for every section when the declaration is
        resolved again, else for `sections`."""
        again = {d.anchor_key for d in explicit}
        rows: list[AnchorRowIn] = []
        for d in _document_files(self.parsed):
            hits = [idx for idx in self.indexes if d.path in idx.present]
            if len(hits) != 1:
                continue
            keys = self.order if d.anchor_key in again else sections
            for key in sorted(keys, key=lambda k: self.order[k]):
                if cited := self.file_cited(key, d.path, hits[0]):
                    each = replace(d, section_key=key)
                    r = {**_in(self.base(each), hits[0]), "state": "fresh"}
                    rows.append(cast(AnchorRowIn, {**r, "cited_names": cited, "tracks": 1}))
        return rows


class _Automatic:
    """The automatic anchors of the sections resolution finds again: per section, the
    first AUTOMATIC_PER_SECTION_MAX names that resolve to one definition, then, in the
    slots left, the names that wait (`pending`) and those followed once that the
    changed text still names but no definition matches."""

    def __init__(
        self,
        resolver: _Resolver,
        need: Resolve,
        trails: Collection[str],
        stored: Sequence[AnchorRow],
    ) -> None:
        self.r = resolver
        self.lost = need.lost
        self.trails = trails  # code namespaces whose index trails the fetched tip
        self.names: dict[str, set[str]] = {}  # section key -> bare names anchored
        self.warnings: list[AnchorWarning] = []
        self.candidates: dict[str, list[str]] = {}  # section key -> its names, in order
        for key, name in resolver.parsed.automatic:
            self.candidates.setdefault(key, []).append(name)
        for p in stored:
            if (
                p["tombstoned_at"] is None
                and p["channel"] == "automatic"
                and p["section_key"] not in need.sections
                and p["qualified_name"] != "*"
            ):
                self.names.setdefault(p["section_key"], set()).add(bare_name(p["declared"]))

    def of(self, section_key: str) -> list[AnchorRowIn]:
        if not self.r.allowed(section_key) or not self.r.indexes:
            return []
        cap = grammar.AUTOMATIC_PER_SECTION_MAX
        prefer = self.prefer(section_key)
        found: list[AnchorRowIn] = []
        waiting: list[AnchorRowIn] = []
        resolvable = 0
        for name in self.candidates.get(section_key, ()):
            d = Declared(section_key, "automatic", "symbol", name, "", name, None)
            hits = [(idx, t) for idx in self.r.indexes if (t := self.target(name, idx, prefer))]
            if len(hits) == 1:
                resolvable += 1
                if len(found) < cap:
                    idx, t = hits[0]
                    found.append(
                        self.r.resolved(d, {**_in(self.r.base(d), idx), "state": "fresh"}, idx, t)
                    )
            elif (row := self.waiting(d, ambiguous=bool(hits))) is not None:
                waiting.append(row)
        if resolvable > cap:
            where = self.r.where.address(section_key)
            self.warnings.append(
                AnchorWarning(
                    "limit_exceeded", "", "automatic", where, f"automatic:{cap}/{resolvable}"
                )
            )
        self.names[section_key] = {bare_name(r["declared"]) for r in found}
        return found + waiting[: cap - len(found)]

    def prefer(self, section_key: str) -> list[str]:
        """The files a name is looked for first: the section's file anchors, then the
        document's."""
        return [
            d.path
            for d in self.r.parsed.explicit
            if d.kind == "file" and d.section_key in (section_key, DOCUMENT_KEY)
        ]

    @staticmethod
    def target(name: str, idx: _Index, prefer: Sequence[str]) -> Definition | None:
        return resolve(name, idx.by_name.get(bare_name(name), []), prefer)

    def waiting(self, d: Declared, *, ambiguous: bool) -> AnchorRowIn | None:
        """The row of a name that resolves to no one definition: the one it was followed
        at, when the changed text still names it; for a name no definition names,
        `pending` while it is qualified or an index trails the fetched tip, in the first
        trailing index (the one whose catching up may define it); else none. A name
        that resolves to nothing while a definition names it has several, in one
        repository or across them, and is ambiguous rather than waiting."""
        if (code_namespace := self.lost.get(d.anchor_key)) is not None:
            return self.lost_row(d, code_namespace, ambiguous=ambiguous)
        indexes = self.r.indexes
        if ambiguous or any(
            names_symbol(d.name, c.qualified_name, c.path)
            for i in indexes
            for c in i.by_name.get(bare_name(d.name), [])
        ):
            return None
        trailing = [i for i in indexes if i.code_namespace in self.trails]
        if not trailing and d.name == bare_name(d.name):
            return None
        return {**_in(self.r.base(d), trailing[0] if trailing else indexes[0]), "state": "pending"}

    def lost_row(self, d: Declared, code_namespace: str, *, ambiguous: bool) -> AnchorRowIn | None:
        """The row of a followed name the changed text still names, judged in the
        repository it was followed in: `ambiguous` when several definitions there or
        several repositories match it, else `not_found`. None when the writer does not
        read that repository: the stored row then stays as it is (`derived_kept`)."""
        idx = next((i for i in self.r.indexes if i.code_namespace == code_namespace), None)
        if idx is None:
            return None
        several = ambiguous or len(self.r.symbol_targets(d, idx)) > 1
        return {**_in(self.r.base(d), idx), "reason": "ambiguous" if several else "not_found"}


def _row_warning(r: AnchorRow, *, multi: bool) -> tuple[grammar.WarningCode, str] | None:
    """The code and detail of the warning one live row draws; None when it draws none."""
    state, reason = r["state"], r["reason"]
    if state == "missing" and not r["anchored_commit"]:
        return "glob_matches_nothing", "repositories" if multi else r["checked_commit"]
    if state != "unresolved" or reason not in ("not_found", "ambiguous"):
        return None
    if reason == "ambiguous" and not r["repo_id"]:  # found in several scope repositories
        symbol = r["kind"] == "symbol"
        return ("symbol_unresolved" if symbol else "glob_matches_nothing"), "ambiguous_repositories"
    if r["qualified_name"] == "*":
        return "symbol_unresolved", f"{reason}@{r['checked_commit']}"
    return None


def _row_warnings(parsed: ParsedDocument, rows: Sequence[AnchorRow]) -> list[AnchorWarning]:
    """The warnings live rows draw: a file or a glob that matched nothing, a symbol with
    no definition or several, and any anchor found in more than one scope repository. A
    name written as code draws none."""
    multi = len(parsed.scope.repo_ids) > 1
    where = SectionLookup(parsed.sections)
    found: list[AnchorWarning] = []
    for r in rows:
        if r["channel"] == "automatic":
            continue
        if drawn := _row_warning(r, multi=multi):
            code, detail = drawn
            channel = cast(grammar.Channel, r["channel"])
            section = where.address(r["section_key"])
            found.append(AnchorWarning(code, r["declared"], channel, section, detail))
    return found


def _unread(scope: RepoScope, readable: Collection[str]) -> list[str]:
    """The scope's repositories the writer does not read, unknown ones included."""
    return [rid for rid in scope.repo_ids if rid not in readable]


def _unknown_references(scope: RepoScope, refused: Sequence[str]) -> list[AnchorWarning]:
    if scope.via in ("frontmatter", "default"):
        return [AnchorWarning("repository_unknown", scope.ref, detail=scope.via)]
    if scope.via == "tag":
        return [AnchorWarning("repository_unknown", f"repo:{rid}", detail="tag") for rid in refused]
    return []


def _warnings(
    parsed: ParsedDocument,
    limits: Sequence[AnchorWarning],
    rows: Sequence[AnchorRow],
    refused: Sequence[str],
) -> list[AnchorWarning]:
    """The warnings the record stores: the text's, the bounds resolution met (`limits`),
    those the final live `rows` draw, and, when a row is refused, one
    `repository_unknown` per reference the writer could not resolve, worded alike for an
    unknown and an unreadable one."""
    unknown = (
        _unknown_references(parsed.scope, refused)
        if any(r["resolvable"] == 0 for r in rows)
        else []
    )
    return _bounded([*parsed.warnings, *limits, *_row_warnings(parsed, rows), *unknown])


def _answered(
    parsed: ParsedDocument,
    limits: Sequence[AnchorWarning],
    rows: Sequence[AnchorRow],
    readable: Mapping[str, AnchorTarget],
    resolved: Collection[str] = (),
) -> list[AnchorWarning]:
    """The warnings a writer who does not read every scope repository is answered, worded
    as an unknown repository would draw them: only the bounds this write's own resolution
    met (`limits`). Rows of a repository they cannot read draw none, nor does a name
    written as code. A row in no repository draws its warning only when this write
    resolved it (`resolved`, anchor keys), on the repositories the writer reads: one an
    earlier reader resolved may be ambiguous because of a repository this writer cannot
    read. When the document holds live declarations, each reference to a repository the
    writer does not read draws one `repository_unknown`, whether the rows there are
    refused or kept: a mistyped tag beside a good one is told, and an unreadable one
    reads the same."""
    read = {t.repository.code_namespace for t in readable.values()}
    live = [r for r in rows if r["tombstoned_at"] is None and not derived(r)]
    seen = [
        r
        for r in live
        if r["code_namespace"] in read or (not r["code_namespace"] and r["anchor_key"] in resolved)
    ]
    scope = parsed.scope
    unknown = _unknown_references(scope, _unread(scope, readable)) if live else []
    return _bounded([*parsed.warnings, *limits, *_row_warnings(parsed, seen), *unknown])


def _rows_bound() -> AnchorWarning:
    """The warning of a document whose rows past ANCHOR_ROWS_MAX were left out."""
    return AnchorWarning("limit_exceeded", detail=f"anchor_rows:{grammar.ANCHOR_ROWS_MAX}")


def _kept_limits(
    parsed: ParsedDocument, rec: ParseRow | None, need: Resolve
) -> list[AnchorWarning]:
    """The bounds the previous record met that this parse leaves standing: the automatic
    bound of each section not found again, under the section's address now, and the row
    bound while any section is not found again, since the record does not say which
    sections' rows were left out and only a section found again gets them back."""
    if rec is None or rec["tombstoned_at"] is not None:
        return []
    then = from_record(rec["sections"])
    where = SectionLookup(then)
    key_at = {where.address(s.key): s.key for s in then}
    now = SectionLookup(parsed.sections)
    unfound = {s.key for s in parsed.sections} - need.sections
    rows_bound = _rows_bound()
    kept: list[AnchorWarning] = []
    for w in decode_warnings(rec["anchor_warnings"]):
        key = key_at.get(w.section)
        if w.channel == "automatic" and key in unfound:
            kept.append(replace(w, section=now.address(key)))
        elif w == rows_bound and unfound:
            kept.append(w)
    return kept


def _bounded(warnings: Sequence[AnchorWarning]) -> list[AnchorWarning]:
    """`warnings` each once, in order, at most WARNINGS_MAX."""
    unique = list(dict.fromkeys(warnings))
    if len(unique) <= grammar.WARNINGS_MAX:
        return unique
    kept = unique[: grammar.WARNINGS_MAX - 1]
    left = len(unique) - len(kept)
    return [*kept, AnchorWarning("limit_exceeded", detail=f"warnings:{left}")]


def _tristate(value: bool | None) -> int:
    return -1 if value is None else int(value)


def record_of(
    row: DocumentRow,
    parsed: ParsedDocument,
    rules: AnchorRules,
    warnings: Sequence[AnchorWarning],
    *,
    writer: str,
    at: datetime,
    rec: ParseRow | None,
    auto_anchors: bool,
    text: TextFacts,
) -> ParseRow:
    """The parse record of `row`, with its links and sizes from `text`; `auto_anchors`:
    whether its automatic anchors are found (`_auto_found`). A re-parse of the live
    record's title and text (its `content_sha256`) keeps the revision it was first parsed
    at; after a delete the text is parsed anew."""
    fm = parsed.frontmatter
    same_text = document_parses.is_current(
        rec, content_sha256=row.content_sha256, version=row.version
    )
    return ParseRow(
        org=row.org,
        namespace=row.namespace,
        source_uri=row.source_uri,
        agent=row.agent,
        user_id=row.user_id,
        session_id=row.session_id,
        actor=writer,
        doc_version=row.version,
        revision=rec["revision"] if same_text and rec is not None else row.revision,
        content_sha256=row.content_sha256,
        parse_version=grammar.PARSE_VERSION,
        rules_digest=rules.digest(),
        inputs_sha256=grammar.row_inputs(row.tags, row.auto_anchors_off, row.hidden_json),
        repo_ids=list(parsed.scope.repo_ids),
        scope_via=parsed.scope.via,
        scope_ref=parsed.scope.ref,
        auto_anchors=int(auto_anchors),
        sections=sections_to_record(parsed.sections),
        properties=dict(fm.properties),
        properties_skipped=list(fm.skipped),
        fm_links=list(fm.links),
        md_links=[link.as_column() for link in text.links.found],
        md_links_cut=int(text.links.cut),
        fm_auto_anchors=_tristate(fm.auto_anchors),
        fm_check=_tristate(fm.check),
        content_bytes=text.content_bytes,
        section_bytes=list(text.section_bytes),
        anchor_warnings=json.dumps([w.as_json() for w in warnings]),
        link_warnings="[]",
        explicit_anchors=len(parsed.explicit),
        parsed_at=at,
        tombstoned_at=None,
        version=version_after(rec["version"] if rec is not None else 0, at),
    )


def housekeeping_close(
    how: CloseHow, writer: str, at: datetime, *, channel: ClientChannel
) -> Close:
    """How a delete or a move (`how`) by `writer` through `channel` closes the document's
    open parts."""
    return Close(
        how=how,
        by=writer,
        by_kind=actor_kind(writer),
        channel=channel,
        at=at,
    )


async def delete_plan(
    org: str,
    namespace: str,
    source_uri: str,
    *,
    writer: str,
    identity: DocIdentity,
    at: datetime,
    channel: ClientChannel,
    wave: WaveReads | None = None,
) -> RevisionPlan:
    """Tombstones of a deleted document's live anchor rows and of its parse record, each
    written by `writer`, the deleter, and its open marks, a source mark too, closed
    `document_deleted` by `writer` through `channel`. A record that holds no anchors
    costs no anchor read, as on the write path. `wave`: as `plan_revision`'s."""
    wave = wave or await WaveReads.read([(org, namespace, source_uri)])
    rec = wave.record(org, namespace, source_uri)
    stored = await _anchor_rows(rec, with_tombstones=False) if _holds_anchors(rec) else []
    open_marks = wave.open_marks(org, namespace, source_uri)
    live = rec if rec is not None and rec["tombstoned_at"] is None else None
    gone = tombstones(stored, at, actor=writer)
    marked = plan_marks(
        MarkPlanInput(
            org=org,
            namespace=namespace,
            source_uri=source_uri,
            anchor_plan=AnchorPlan(tuple(gone), (), (), (), frozenset()),
            sections_after=(),
            previous_tokens={},
            open_marks=open_marks,
            anchor_commit={},
            close=housekeeping_close("document_deleted", writer, at, channel=channel),
            deleted=True,
        ),
        at=at,
    )
    sections = from_record(rec["sections"]) if rec is not None else []
    cleared, _ = mark_refs.settled(open_marks, marked.changes, sections)
    return RevisionPlan(
        namespace,
        source_uri,
        anchors=gone,
        parse=document_parses.tombstone(live, at, actor=writer) if live is not None else None,
        outcome=AnchorOutcome(marks_cleared=cleared),
        marks=_mark_writes(org, identity, marked.changes, actor=writer),
    )


async def write_plans(plans: Sequence[RevisionPlan], *, links: WavePlan | None = None) -> None:
    """Insert `plans` under their claims in one write wave, with the wave's edges and
    source marks (`links`): marks, then anchors and edges with the write stamps of the
    repositories they touched, then parse records (a record names the revision its anchors
    were written for, so it lands last)."""
    wave = WavePlan()
    if links is not None:
        wave.extend(links)
    for p in plans:
        wave.marks.extend(p.marks)
        wave.anchors += p.anchors
        wave.parses += [p.parse] if p.parse is not None else []
    wave.touched = {(a["org"], a["code_namespace"]) for a in wave.anchors if a["code_namespace"]}
    await write_wave(wave)


async def _anchor_rows(rec: ParseRow, *, with_tombstones: bool) -> list[AnchorRow]:
    """The anchor rows of `rec`'s document in every repository the record names, and in
    none ('')."""
    org, ns, uri = rec["org"], rec["namespace"], rec["source_uri"]
    cns = _code_namespaces(org, rec["repo_ids"]) | {""}
    with sequential_reads():
        found = await document_anchors.for_documents(
            org, ns, [uri], code_namespaces=sorted(cns), with_tombstones=with_tombstones
        )
    return found.get(uri, [])


async def _held_record(
    org: str, namespace: str, source_uri: str, *, with_tombstones: bool
) -> tuple[ParseRow | None, list[AnchorRow]]:
    """A document's parse record and, when the record holds anchors, its anchor rows,
    read under its claim."""
    with sequential_reads():
        rec = (await document_parses.records(org, namespace, [source_uri])).get(source_uri)
    rows = await _anchor_rows(rec, with_tombstones=with_tombstones) if _holds_anchors(rec) else []
    return rec, rows


async def _held_state(
    org: str, namespace: str, source_uri: str
) -> tuple[ParseRow | None, list[AnchorRow], list[Mark]]:
    """A document's parse record, its live anchor rows (`_held_record`) and its open
    marks, read under its claim."""
    key = (namespace, source_uri)
    with sequential_reads():
        (rec, rows), held = await asyncio.gather(
            _held_record(org, namespace, source_uri, with_tombstones=False),
            document_marks.open_of_documents(org, [key]),
        )
    return rec, rows, held.get(key, [])


def _identity(row: DocumentRow) -> DocIdentity:
    return DocIdentity(row.agent, row.user_id, row.session_id)


def _moved_to(
    row: Any, dst: DocumentRow, actor: str, version: int, **fields: Any
) -> dict[str, Any]:
    return {
        **row,
        "namespace": dst.namespace,
        "source_uri": dst.source_uri,
        "agent": dst.agent,
        "user_id": dst.user_id,
        "session_id": dst.session_id,
        "actor": actor,
        "version": version,
        **fields,
    }


async def carry_code_state(
    src: DocumentRow,
    dst: DocumentRow,
    *,
    actor: str,
    at: datetime,
    edges: Sequence[LinkRow] = (),
    edge_ids: Mapping[str, str] | None = None,
) -> None:
    """A moved document's code state, carried to where it went (under both claims, after
    the destination's publish and before its effects): its anchor rows with their follow
    state and baselines, each open mark as a new episode there, and its parse record, which
    the destination's parse then reads as its previous one, so nothing re-anchors. The
    source's rows are tombstoned and its open marks close `moved`. `edges` are its links
    copied to `dst` and the ends of those `dst` held (`link_effects.carry_on_move`); the
    carried source mark's parts take the new ids (`edge_ids`, old -> new)."""
    org = src.org
    rec, rows, open_marks = await _held_state(org, src.namespace, src.source_uri)
    if rec is None and not edges:
        return
    wave = WavePlan(links=list(edges))
    close = housekeeping_close(
        "moved", actor, at, channel=client_channel.resolve(None, actor=actor)
    )
    holder: dict[str, str] = {}
    for m in open_marks:
        carried = replace(
            carried_open(m, org=org, namespace=dst.namespace, source_uri=dst.source_uri, at=at),
            version=0,
        )
        if m.cause == "source":
            carried = rekeyed(carried, edge_ids or {})
        wave.marks.add(org, _identity(dst), before=None, after=carried, actor=actor)
        if closed := close_parts(m, {p["key"] for p in open_parts(m)}, close):
            wave.marks.add(org, _identity(src), before=m, after=closed, actor=actor)
        holder |= {p["key"]: carried.mark_id for p in open_parts(carried)}
    copies = [
        cast(
            AnchorRow,
            _moved_to(
                r,
                dst,
                actor,
                version_after(r["version"], at),
                mark_id=holder.get(r["anchor_key"], ""),
            ),
        )
        for r in rows
    ]
    wave.anchors = copies + tombstones(rows, at, actor=actor)
    wave.touched = {(org, r["code_namespace"]) for r in copies if r["code_namespace"]}
    if rec is not None and rec["tombstoned_at"] is None:
        wave.parses = [
            cast(
                ParseRow,
                _moved_to(
                    rec, dst, actor, version_after(rec["version"], at), doc_version=dst.version
                ),
            )
        ]
    await write_wave(wave, at=at)


async def revive(doc: DocumentRow, restored: DocumentRow, *, actor: str, at: datetime) -> None:
    """A restored document's state as its delete left it (under the claim, after the
    restore's publish and before its effects): the anchor rows and the parse record that
    delete tombstoned live again, and the episodes it closed `document_deleted` open again.

    The delete's effects wrote every tombstone and close at one instant, which the parse
    record's tombstone keeps to the millisecond. The document's own tombstone
    (`doc.superseded_at`) is stored to the second and taken before its effects ran, so a
    record tombstoned before it is an older delete's, and no code state is revived. Nor
    is it for a delete within a day of the tombstone purge: the purge pages each table on
    its own, so it may have taken the anchors and left the record, and a record revived
    without them would read current. The restore's effects parse the text again instead.
    A page's source mark and a decision mark open again in every case: the purge takes
    no episode, and the restore's effects raise a part only on a change they observe."""
    deleted_at = doc.superseded_at
    if deleted_at is None:
        return
    org, ns, uri = doc.org, doc.namespace, doc.source_uri
    rec, rows = await _held_record(org, ns, uri, with_tombstones=True)
    gone_at = _code_gone_at(rec, deleted_at, at)
    with sequential_reads():
        closed = await document_marks.closed_by_delete(org, ns, uri, gone_at or deleted_at)
    wave = WavePlan()
    if rec is not None and gone_at is not None:
        gone = [r for r in rows if r["tombstoned_at"] == gone_at]
        wave.anchors = [
            anchor_row(r, version=version_after(r["version"], at), actor=actor, tombstoned_at=None)
            for r in gone
        ]
        wave.parses = [
            cast(
                ParseRow,
                {
                    **rec,
                    "actor": actor,
                    "tombstoned_at": None,
                    "doc_version": restored.version,
                    "version": version_after(rec["version"], at),
                },
            )
        ]
        wave.touched = {(org, r["code_namespace"]) for r in gone if r["code_namespace"]}
    for m in closed:
        if gone_at is not None or m.cause in ("source", "decision"):
            reopen = reopened(m, at=at)
            wave.marks.add(org, _identity(restored), before=None, after=reopen, actor=actor)
    if wave.parses or wave.marks:
        await write_wave(wave, at=at)


def _code_gone_at(rec: ParseRow | None, deleted_at: datetime, at: datetime) -> datetime | None:
    """The instant the delete a restore at `at` undoes tombstoned `rec`, when its code
    state comes back: None for no record, one an older delete tombstoned (before
    `deleted_at`, the document's own tombstone) and one `_REVIVE_WITHIN` or more old."""
    gone_at = rec["tombstoned_at"] if rec is not None else None
    if gone_at is None or gone_at < deleted_at or gone_at <= at - _REVIVE_WITHIN:
        return None
    return gone_at


# a day inside the tombstone purge's horizon, so no table's purge has run on a younger
# delete's tombstones whatever this host's clock and ClickHouse's read
_REVIVE_WITHIN = timedelta(days=TOMBSTONE_DAYS - 1)
