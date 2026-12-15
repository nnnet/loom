"""What a document's text declares about code: its anchors and its repository scope.

An anchor names the code a section describes: a symbol (`#Name`, `path#Name`), a file or
a glob. It is declared in the frontmatter (`paths:`, `globs:`, `applyTo:`,
`fileMatchPattern:`, `covers:`; the document level) or by an inline marker
(`<!-- loom:covers src/billing/** -->`; the section it sits in), or, automatically, is
a name a section writes as code. The repository scope says which repositories those
names live in: the trunk a document is a file of, then its `repo:` tags, then its
`loom-repo:` frontmatter key, then its namespace's default repository.

Anchors never refuse a write: what this module cannot read becomes an `AnchorWarning`.
Resolving the declarations on the code index is app code (`knowledge.app.anchoring`).

Pure: no I/O.
"""

from __future__ import annotations

import hashlib
import json
import re
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from typing import Literal

from server.code.domain.anchor import (
    IDENT,
    Mention,
    bare_name,
    cited_names,
    code_spans,
    mention_worthy,
)
from server.code.domain.anchor_globs import (
    CompiledGlob,
    GlobSyntax,
    compile_glob,
    is_glob,
    matches,
    path_fault,
)
from server.code.domain.index.remote import repo_id_of
from server.code.domain.index.repo_documents import Options
from server.knowledge.domain.decision_links import FM_KEY
from server.knowledge.domain.frontmatter import TOO_LARGE, Frontmatter
from server.knowledge.domain.hidden_text import blank_ranges
from server.knowledge.domain.section_split import blank_markers, marker_lines
from server.knowledge.domain.sections import DOCUMENT_KEY, DocSection, SectionLookup, keyed
from server.memory.domain import pr_block
from server.memory.domain.instruction_lines import LEARNED, MARKER_RE, SETUP_END, SETUP_START

# Raised by one each time what a parse yields changes, so stored records re-parse.
PARSE_VERSION = 6
# The first version whose records found automatic anchors and say whether they were on.
AUTO_SINCE_PARSE_VERSION = 2
EXPLICIT_ANCHORS_MAX = 500  # not a setting: bounds one document's declarations and its write
PREFIXLESS_GLOBS_MAX = 8  # not a setting: each prefix-less glob scans a repository's paths
AUTOMATIC_PER_SECTION_MAX = 16  # not a setting: automatic anchors one section keeps
AUTOMATIC_CANDIDATES_MAX = 64  # not a setting: names one section sends to resolution
ANCHOR_ROWS_MAX = 4_000  # not a setting: bounds one document's rows and its write
SCOPE_REPOS_MAX = 8  # not a setting: bounds the index reads of one write
ENTRY_CHARS_MAX = 1_024  # not a setting: a bound on hostile input
CITED_NAMES_MAX = 64  # not a setting: memory's bound on the names one file link follows
WARNINGS_MAX = 100  # not a setting: bounds the answer and the record
# The anchors run to the last `-->`, found by a greedy run backing off from the line's end:
# a lazy run before `[ \t]*-->` would scan each long blank run once per character.
INLINE_COVERS = re.compile(r"^[ \t]{0,3}<!--[ \t]*loom:covers[ \t](?P<anchors>.*)-->[ \t]*\r?$")
INLINE_AUTO_OFF = re.compile(r"^[ \t]{0,3}<!--[ \t]*loom:auto-anchors[ \t]+off[ \t]*-->[ \t]*\r?$")
_TOKEN = re.compile(r'"([^"]*)"|\'([^\']*)\'|(\S+)')
_REPO_TAG = re.compile(r"repo:[0-9a-f]{10}")
# A repository reference as `--repo` takes it: an id, a remote URL, host/owner/name,
# owner/name or a code namespace. Anything else is no reference at all.
_REPO_REF = re.compile(r"[\w.@:/+~-]{1,256}")
_QUOTES = ('"', "'", "`")
# A setup block's first line: the start marker, alone or with a note after a space.
_SETUP_START_LINE = re.compile(rf"{re.escape(SETUP_START)}(?:[ \t][^\n]*)?-->")

Channel = Literal["frontmatter", "inline", "automatic"]
AnchorKind = Literal["symbol", "file", "glob"]
WarningCode = Literal[
    "bad_syntax",
    "no_repository_scope",
    "limit_exceeded",
    "glob_matches_nothing",
    "repository_unknown",
    "symbol_unresolved",
]
ScopeVia = Literal["none", "trunk", "tag", "frontmatter", "default"]
# the switch that turned a document's automatic anchors off, by level
AutoOffBy = Literal["repository", "excluded_path", "namespace", "document", "frontmatter"]


@dataclass(frozen=True)
class AnchorWarning:
    code: WarningCode
    declared: str = ""  # the entry as written; '' for a document-wide warning
    channel: Channel | Literal[""] = ""
    section: str = ""  # the section's address; '' the document level
    detail: str = ""  # machine detail: the rule, the limit, the commit

    def as_json(self) -> dict[str, str]:
        return {
            "code": self.code,
            "declared": self.declared,
            "channel": self.channel,
            "section": self.section,
            "detail": self.detail,
        }


@dataclass(frozen=True)
class Declared:
    section_key: str
    channel: Channel
    kind: AnchorKind
    declared: str  # the entry normalized: stripped, quotes removed, leading './' and '/' removed
    path: str  # the file, or the file of a symbol ('' for `#Name`); the glob text for a glob
    name: str  # the symbol's name; ''
    glob: CompiledGlob | None
    declared_in: str = ""  # the frontmatter key that declared it; '' inline

    @property
    def anchor_key(self) -> str:
        return anchor_key(self.section_key, self.channel, self.declared)


@dataclass(frozen=True)
class RepoScope:
    repo_ids: tuple[str, ...]
    via: ScopeVia
    # the reference as written when via is frontmatter (the `loom-repo:` value) or default
    # (the namespace's `document_repo`): it names the repository to a reader who cannot
    # read it
    ref: str = ""


@dataclass(frozen=True)
class RepoAnchorOptions:
    """A repository's switches for the automatic anchors of the documents it scopes."""

    auto_anchors: bool = True
    exclude: tuple[CompiledGlob, ...] = ()

    @classmethod
    def of(cls, options: Options) -> RepoAnchorOptions:
        """The options a `repo_documents` row stores; a glob Loom no longer reads is
        left out."""
        globs = []
        for text in options.auto_anchor_exclude:
            try:
                globs.append(compile_glob(text))
            except GlobSyntax:
                continue
        return cls(options.auto_anchors, tuple(globs))


@dataclass(frozen=True)
class AnchorRules:
    """What outside the text decides a parse: the namespace's default repository and
    switch, and the switches of the scope repositories that are configured and indexed
    (a repository's first index resolves what waited for it). `document_repo_ref` names
    the default to a reader and decides nothing, so the digest leaves it out."""

    document_repo: str = ""
    namespace_auto_anchors: bool = True
    repos: Mapping[str, RepoAnchorOptions] = field(default_factory=dict)
    document_repo_ref: str = ""

    def digest(self) -> str:
        canonical = json.dumps(
            {
                "document_repo": self.document_repo,
                "namespace_auto_anchors": self.namespace_auto_anchors,
                "repos": {
                    rid: {"auto_anchors": o.auto_anchors, "exclude": [g.text for g in o.exclude]}
                    for rid, o in self.repos.items()
                },
            },
            sort_keys=True,
            separators=(",", ":"),
        )
        return hashlib.sha256(canonical.encode("utf-8")).hexdigest()[:16]


@dataclass(frozen=True)
class AutoPolicy:
    """Whether a document's names written as code become anchors: only when every level
    allows it. `off_by` is the first level that does not; '' with no repository scope."""

    allowed: bool
    off_by: AutoOffBy | Literal[""] = ""
    excluded_by: str = ""  # the exclusion glob, when off_by is excluded_path
    off_repo: str = ""  # the repository whose switch or exclusion turned them off


@dataclass(frozen=True)
class ParsedDocument:
    frontmatter: Frontmatter
    sections: list[DocSection]
    scope: RepoScope
    explicit: list[Declared]  # frontmatter and inline, at most EXPLICIT_ANCHORS_MAX
    # section key -> the bare names the section writes as code, at most CITED_NAMES_MAX,
    # for the sections resolution may read them of (all of them with automatic anchors
    # on, else `_citing`)
    cited: Mapping[str, tuple[str, ...]] = field(default_factory=dict)
    warnings: list[AnchorWarning] = field(default_factory=list)  # from the text alone
    auto: AutoPolicy = AutoPolicy(False)
    # (section key, name) candidates for automatic anchors, in text order, at most
    # AUTOMATIC_CANDIDATES_MAX a section
    automatic: list[tuple[str, str]] = field(default_factory=list)
    # sections holding `<!-- loom:auto-anchors off -->` ('' when above the first heading)
    auto_off_sections: frozenset[str] = frozenset()


def anchor_key(section_key: str, channel: Channel, declared: str) -> str:
    """The key of one declaration: the same section, channel and text are one anchor."""
    seed = f"{section_key}\0{channel}\0{declared}"
    return "a" + hashlib.sha256(seed.encode("utf-8")).hexdigest()[:23]


def _bad(entry: str, detail: str) -> AnchorWarning:
    return AnchorWarning("bad_syntax", declared=entry, detail=detail)


def _unquoted(entry: str) -> str:
    e = entry.strip()
    if len(e) >= 2 and e[0] == e[-1] and e[0] in _QUOTES:
        return e[1:-1].strip()
    return e


def parse_entry(entry: str) -> Declared | AnchorWarning:
    """One anchor entry as a declaration (its section key and channel are the caller's),
    or the `bad_syntax` warning it draws."""
    e = _unquoted(entry)
    if len(e) > ENTRY_CHARS_MAX:
        return _bad(e[:ENTRY_CHARS_MAX], "too_long")
    if fault := path_fault(e):
        return _bad(e, fault)
    e = e.removeprefix("./").removeprefix("/")
    if not e:
        return _bad(entry.strip(), "empty")
    if "#" in e:
        left, _, right = e.partition("#")
        right = right.removesuffix("()")
        if not IDENT.fullmatch(right):
            return _bad(e, "bad_name")
        if is_glob(left):
            return _bad(e, "glob_symbol")
        return Declared(DOCUMENT_KEY, "frontmatter", "symbol", e, left, right, None)
    if is_glob(e) or e.endswith("/"):
        try:
            glob = compile_glob(e)
        except GlobSyntax as g:
            return _bad(e, g.reason)
        return Declared(DOCUMENT_KEY, "frontmatter", "glob", e, glob.text, "", glob)
    return Declared(DOCUMENT_KEY, "frontmatter", "file", e, e, "", None)


def repo_ref_shape(value: str) -> bool:
    """Whether `value` is written as a repository reference: an id form, a git remote
    URL, host/owner/name, owner/name or a code namespace name."""
    v = value.strip()
    return bool(repo_id_of(v)) or (
        _REPO_REF.fullmatch(v) is not None and any(c.isalnum() for c in v)
    )


def repository_scope(
    *,
    trunk_repo: str,
    tags: Sequence[str],
    frontmatter_repo: str,
    frontmatter_repo_id: str,
    document_repo: str = "",
    document_repo_ref: str = "",
) -> RepoScope:
    """The repositories a document's names live in; the first level that applies wins:
    the trunk the document is a file of, its `repo:` tags (all of them), its `loom-repo:`
    value, its namespace's `document_repo`. `frontmatter_repo_id` is the id the app
    resolved the `loom-repo:` value to ('' none). A well-formed value applies resolved or
    not, so a name the registry lacks and a repository the writer cannot read answer
    alike, and neither falls through to the default."""
    if trunk_repo:
        return RepoScope((trunk_repo,), "trunk")
    if ids := sorted({t.removeprefix("repo:") for t in tags if _REPO_TAG.fullmatch(t)}):
        return RepoScope(tuple(ids), "tag")
    if frontmatter_repo_id:
        return RepoScope((frontmatter_repo_id,), "frontmatter", ref=frontmatter_repo)
    if frontmatter_repo and repo_ref_shape(frontmatter_repo):
        return RepoScope((), "frontmatter", ref=frontmatter_repo)
    if document_repo:
        return RepoScope((document_repo,), "default", ref=document_repo_ref)
    return RepoScope((), "none")


def capped_scope(scope: RepoScope) -> RepoScope:
    """`scope` with its first `SCOPE_REPOS_MAX` repositories."""
    return RepoScope(scope.repo_ids[:SCOPE_REPOS_MAX], scope.via, scope.ref)


def names_decisions(properties: Mapping[str, str], properties_skipped: Sequence[str]) -> bool:
    """Whether a frontmatter read at this parse version has a `decisions` key: kept as a
    property, or skipped as one (`"decisions: not a single value"` for a list)."""
    return FM_KEY in properties or any(s.startswith(f"{FM_KEY}:") for s in properties_skipped)


def row_inputs(tags: Sequence[str], auto_anchors_off: int | bool, hidden_json: str) -> str:
    """The SHA-256 of what of the document row beside its text decides a parse: the
    sorted `repo:` tags, the document's automatic-anchors switch and its hidden spans
    (a row without spans digests as before they were stored, so an older build's
    digest of it agrees)."""
    repo_tags = sorted(t for t in tags if _REPO_TAG.fullmatch(t))
    seed = "\n".join([*repo_tags, f"auto_anchors_off={int(auto_anchors_off)}"])
    if hidden_json not in ("", "[]"):
        seed += "\nhidden_json=" + hidden_json
    return hashlib.sha256(seed.encode("utf-8")).hexdigest()


def auto_policy(
    *,
    scope: RepoScope,
    source_uri: str,
    repo_path: str,
    rules: AnchorRules,
    document_flag_off: bool,
    frontmatter: bool | None,
) -> AutoPolicy:
    """Whether automatic anchors are allowed, checked from the widest level down: a
    scope repository's switch, its exclusions (matched against `repo_path` for a
    repository's own document, else the `source_uri`), the namespace's switch, the
    document's, its `loom-auto-anchors:` key. A scope repository `rules` does not hold
    (unknown or not indexed) blocks nothing."""
    if not scope.repo_ids:
        return AutoPolicy(False)
    held = [(rid, rules.repos[rid]) for rid in scope.repo_ids if rid in rules.repos]
    if off := next((rid for rid, o in held if not o.auto_anchors), None):
        return AutoPolicy(False, "repository", off_repo=off)
    path = repo_path or source_uri
    for rid, o in held:
        if glob := next((g for g in o.exclude if matches(g, path)), None):
            return AutoPolicy(False, "excluded_path", glob.text, rid)
    if not rules.namespace_auto_anchors:
        return AutoPolicy(False, "namespace")
    if document_flag_off:
        return AutoPolicy(False, "document")
    if frontmatter is False:
        return AutoPolicy(False, "frontmatter")
    return AutoPolicy(True)


def code_names(body: str) -> list[str]:
    """Every name `body` writes as code, in text order, each once, if `mention_worthy`."""
    spans, _ = code_spans(blank_markers(body))
    return list(dict.fromkeys(s.name for s in spans if mention_worthy(s.name)))


def automatic_names(body: str) -> list[str]:
    """The names a section sends to resolution as automatic anchors: those it writes as
    code, the first AUTOMATIC_CANDIDATES_MAX. Resolution keeps the first
    AUTOMATIC_PER_SECTION_MAX that resolve."""
    return code_names(body)[:AUTOMATIC_CANDIDATES_MAX]


def auto_off_sections(text: str, sections: Sequence[DocSection]) -> frozenset[str]:
    """The keys of the sections holding a `<!-- loom:auto-anchors off -->` marker,
    DOCUMENT_KEY for one above the first heading."""
    if "loom:auto-anchors" not in text:  # most texts hold none: no line scan
        return frozenset()
    where = SectionLookup(sections)
    off: set[str] = set()
    for offset, line in marker_lines(text):
        if INLINE_AUTO_OFF.match(line):
            section = where.at(offset)
            off.add(section.key if section is not None else DOCUMENT_KEY)
    return frozenset(off)


def _tokens(anchors: str) -> list[str]:
    return [next(g for g in m.groups() if g is not None) for m in _TOKEN.finditer(anchors)]


def _instruction_marker(line: str) -> bool:
    """Whether a marker line is one Loom writes into an instruction file (the learned
    section's start, a setup block's ends, a rule's memory marker): no anchor and no
    typo, and the writer cannot drop it without breaking the instruction sync."""
    s = line.strip()
    return s in (LEARNED, SETUP_END) or any(p.fullmatch(s) for p in (_SETUP_START_LINE, MARKER_RE))


class _Declarations:
    """The declarations and text warnings `parse_document` gathers, in text order."""

    def __init__(self, sections: list[DocSection]) -> None:
        self.sections = SectionLookup(sections)
        self.found: list[Declared] = []
        self.warnings: list[AnchorWarning] = []

    def add(self, entry: str, section_key: str, channel: Channel, *, declared_in: str = "") -> None:
        parsed = parse_entry(entry)
        if isinstance(parsed, AnchorWarning):
            where = self.sections.address(section_key)
            self.warnings.append(
                AnchorWarning(parsed.code, parsed.declared, channel, where, parsed.detail)
            )
            return
        self.found.append(
            Declared(
                section_key,
                channel,
                parsed.kind,
                parsed.declared,
                parsed.path,
                parsed.name,
                parsed.glob,
                declared_in,
            )
        )

    def frontmatter(self, fm: Frontmatter) -> None:
        if fm.fault:
            detail = "frontmatter_too_large" if fm.fault == TOO_LARGE else f"frontmatter:{fm.fault}"
            self.warnings.append(AnchorWarning("bad_syntax", "", "frontmatter", "", detail))
        for key, reason in fm.bad_entries:
            self.warnings.append(AnchorWarning("bad_syntax", key, "frontmatter", "", reason))
        for key, entries in fm.anchors:
            for entry in entries:
                self.add(entry, DOCUMENT_KEY, "frontmatter", declared_in=key)

    def inline(self, text: str) -> None:
        for offset, line in marker_lines(text):
            section = self.sections.at(offset)
            section_key = section.key if section is not None else DOCUMENT_KEY
            if INLINE_AUTO_OFF.match(line):
                continue  # read by `auto_off_sections`
            covers = INLINE_COVERS.match(line)
            if covers is None and (_instruction_marker(line) or pr_block.is_marker_line(line)):
                continue  # a marker Loom writes, which declares no anchor
            entries = _tokens(covers["anchors"]) if covers is not None else []
            if not entries:
                where = self.sections.address(section_key)
                detail = "unknown_marker" if covers is None else "empty"
                self.warnings.append(
                    AnchorWarning("bad_syntax", line.strip(), "inline", where, detail)
                )
                continue
            for entry in entries:
                self.add(entry, section_key, "inline")

    def bounded(self) -> list[Declared]:
        """The declarations, each key once (the first wins), within the document's bounds."""
        seen: set[str] = set()
        unique: list[Declared] = []
        for d in self.found:
            if d.anchor_key not in seen:
                seen.add(d.anchor_key)
                unique.append(d)
        if len(unique) > EXPLICIT_ANCHORS_MAX:
            unique = unique[:EXPLICIT_ANCHORS_MAX]
            self.limit(f"explicit_anchors:{EXPLICIT_ANCHORS_MAX}")
        kept: list[Declared] = []
        prefixless = 0
        for d in unique:
            if d.glob is not None and not d.glob.prefix:
                prefixless += 1
                if prefixless > PREFIXLESS_GLOBS_MAX:
                    continue
            kept.append(d)
        if prefixless > PREFIXLESS_GLOBS_MAX:
            self.limit(f"prefixless_globs:{PREFIXLESS_GLOBS_MAX}")
        return kept

    def limit(self, detail: str) -> None:
        self.warnings.append(AnchorWarning("limit_exceeded", detail=detail))


def _citing(sections: Sequence[DocSection], explicit: Sequence[Declared]) -> list[DocSection]:
    """The sections whose cited names a resolved anchor reads: those that declare a file
    or a symbol, and every one when the document level declares a symbol (a container
    there follows the names of every section). A document without such an anchor has
    none, so its write tokenizes nothing."""
    if any(d.kind == "symbol" and d.section_key == DOCUMENT_KEY for d in explicit):
        return list(sections)
    keys = {d.section_key for d in explicit if d.kind != "glob"}
    return [s for s in sections if s.key in keys]


def cited_by_section(text: str, sections: Sequence[DocSection]) -> dict[str, tuple[str, ...]]:
    """section key -> the bare names its own body writes as code, at most CITED_NAMES_MAX."""
    cited: dict[str, tuple[str, ...]] = {}
    for s in sections:
        names = cited_names([Mention(n, False) for n in code_names(text[s.start : s.end])])
        if names:
            cited[s.key] = tuple(names[:CITED_NAMES_MAX])
    return cited


def cited_in(cited: Mapping[str, Sequence[str]], section_key: str) -> list[str]:
    """The names a section cites as code (`cited_by_section`), sorted, at most
    CITED_NAMES_MAX; for the document level, every section's: what a container anchored
    there follows."""
    if section_key == DOCUMENT_KEY:
        names = {n for section in cited.values() for n in section}
    else:
        names = set(cited.get(section_key, ()))
    return sorted(names)[:CITED_NAMES_MAX]


def _automatic(
    text: str,
    sections: Sequence[DocSection],
    explicit: Sequence[Declared],
    off: frozenset[str],
) -> list[tuple[str, str]]:
    """(section key, name) of each section's automatic candidates, but in the sections
    an auto-anchors-off marker turns off and the names a section anchors as symbols."""
    if DOCUMENT_KEY in off:
        return []
    anchored: dict[str, set[str]] = {}
    for d in explicit:
        if d.kind == "symbol":
            anchored.setdefault(d.section_key, set()).add(bare_name(d.name))
    return [
        (s.key, name)
        for s in sections
        if s.key not in off
        for name in automatic_names(text[s.start : s.end])
        if bare_name(name) not in anchored.get(s.key, ())
    ]


def parse_document(
    *,
    text: str,
    frontmatter: Frontmatter,
    source_uri: str,
    tags: Sequence[str],
    trunk_repo: str,
    frontmatter_repo_id: str,
    repo_path: str,
    rules: AnchorRules,
    document_flag_off: bool,
    previous_sections: Sequence[DocSection],
    previous_text: str = "",
    hidden: Sequence[tuple[int, int]] = (),
) -> ParsedDocument:
    """The sections (keys carried from `previous_sections`), the repository scope, the
    explicit anchors, the automatic candidates and the text warnings of one revision.
    `frontmatter` is `read_frontmatter(text)`, read once by the caller; `repo_path` the
    file's path for a repository's own document ('' otherwise). `hidden`: the ranges of
    the passages the original hid (`hidden_text.row_ranges`), the ranges its chunks were
    cut apart at. Headings, markers and names are read with them blanked, so hidden text
    opens no section and declares or anchors nothing; bodies and their hashes come from
    `text`."""
    seen = blank_ranges(text, hidden)  # `text` itself when nothing is hidden
    sections = keyed(source_uri, text, previous_sections, previous_text=previous_text, shape=seen)
    fm = frontmatter
    scope = repository_scope(
        trunk_repo=trunk_repo,
        tags=tags,
        frontmatter_repo=fm.repo,
        frontmatter_repo_id=frontmatter_repo_id,
        document_repo=rules.document_repo,
        document_repo_ref=rules.document_repo_ref,
    )
    decl = _Declarations(sections)
    decl.frontmatter(fm)
    if fm.repo and not frontmatter_repo_id and not repo_ref_shape(fm.repo):
        decl.warnings.append(AnchorWarning("bad_syntax", fm.repo, "frontmatter", "", "loom-repo"))
    if len(scope.repo_ids) > SCOPE_REPOS_MAX:
        scope = capped_scope(scope)
        decl.limit(f"repositories:{SCOPE_REPOS_MAX}")
    decl.inline(seen)
    explicit = decl.bounded()
    if explicit and scope.via == "none":
        decl.warnings.append(AnchorWarning("no_repository_scope"))
    auto = auto_policy(
        scope=scope,
        source_uri=source_uri,
        repo_path=repo_path,
        rules=rules,
        document_flag_off=document_flag_off,
        frontmatter=fm.auto_anchors,
    )
    off = auto_off_sections(seen, sections)
    # with automatic anchors on, any section's names may be read: a candidate that
    # resolves to a container follows them, and a frontmatter file tracks them
    cited = cited_by_section(seen, sections if auto.allowed else _citing(sections, explicit))
    return ParsedDocument(
        fm,
        sections,
        scope,
        explicit,
        cited,
        decl.warnings,
        auto,
        _automatic(seen, sections, explicit, off) if auto.allowed else [],
        off,
    )
