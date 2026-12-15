"""The review gate every document act calls (`document_rules.judge`), the person test of
protection (`require_person`, `require_review_ready`), the verdicts a reader's notes are
worded for (`read_verdicts`) and the refusal of a setting change that would close marks
on protected documents (`judge_scope_change`), and of a write whose `replaces` names a
protected document (`replaced_refusals`).

A defect these fail on: a person's act reading rules or refused, an agent's act read
from a cache or published past rules it could not read, an outline reading rules for a
document with no open mark, a refusal that names a person's tool, lacks who protected
the document, words a blank setter or names an erased protector, an MCP call or an agent
token changing protection, a person-only act refused with another act's answer,
protection turned on before every replica enforces it, a scope refusal that names a
namespace the caller cannot read, a scope too wide to judge passed, an agent's
`replaces` newly naming a protected document passed, or one the page replaces already
refused. That each setter judges before it stores is `test_scope_setters.py`."""

from __future__ import annotations

from collections.abc import Sequence
from datetime import datetime
from typing import Any, get_args

import pytest

from server.code.domain.index.repo_documents import KIND_TAG
from server.core.ch import sequential_reads_active
from server.core.errors import (
    AuthInsufficientError,
    DocumentLockedError,
    OverloadedError,
    ValidationError,
)
from server.erasure.domain.scopes import ERASED
from server.knowledge.app import document_reads, document_rules, link_targets
from server.knowledge.app.link_targets import LinkPlan, ResolvedTarget
from server.knowledge.app.marks_read import DocumentMarks, Key, PageMarks
from server.knowledge.domain import document_review, mark_notes
from server.knowledge.domain.document_links import TargetHead
from server.knowledge.store import document_anchors, documents
from server.knowledge.store.documents import DocumentRow, ProtectedDoc

pytestmark = pytest.mark.review_rules

ORG, NS = "acme", "docs"
AGENT, PERSON = "process:ci-bot", "human:dana"
AT = datetime(2026, 1, 2, 3, 4, 5)
MIGRATION = document_review.PROTECTION_MIGRATION


def _doc(uri: str = "a.md", **fields: Any) -> DocumentRow:
    base: dict[str, Any] = {
        "org": ORG,
        "namespace": NS,
        "source_uri": uri,
        "doc_id": "d",
        "content": "text",
        "version": 1,
        "ingested_at": AT,
    }
    return DocumentRow(**(base | fields))


def _prefixes(*prefixes: str) -> list[dict[str, Any]]:
    return [{"prefix": p, "set_by": "human:ada", "set_at": AT} for p in prefixes]


class _Rules:
    """`loom.document_rules` as the store reads it, counting reads."""

    def __init__(self, rows: dict[str, list[dict[str, Any]]] | None = None) -> None:
        self.rows = rows or {}
        self.reads: list[list[str]] = []
        self.sequential: list[bool] = []  # whether each read was sequentially consistent
        self.fail = False

    async def read(self, org: str, namespaces: Sequence[str], **_: Any) -> dict[str, Any]:
        self.reads.append(sorted(namespaces))
        self.sequential.append(sequential_reads_active())
        if self.fail:
            raise ConnectionError("down")
        return {
            ns: {"protected_prefixes": prefixes, "document_review": "off"}
            for ns, prefixes in self.rows.items()
            if ns in namespaces
        }


@pytest.fixture
def rules(monkeypatch: pytest.MonkeyPatch) -> _Rules:
    fake = _Rules()
    monkeypatch.setattr(document_rules.document_rules, "read", fake.read)
    monkeypatch.setattr(document_rules, "repo_display_names", lambda _org: {})
    return fake


async def _judge(name: str, prior: DocumentRow | None, actor: str = AGENT, **kw: Any) -> None:
    uri = kw.pop("uri", prior.source_uri if prior is not None else "a.md")
    await document_rules.judge(name, org=ORG, namespace=NS, uri=uri, actor=actor, prior=prior, **kw)


async def test_a_person_passes_with_no_read(rules: _Rules) -> None:
    rules.rows = {NS: _prefixes("")}
    await _judge("knowledge.upsert", _doc(protected_by=PERSON), actor=PERSON)  # publishes
    assert rules.reads == []


async def test_an_agent_write_reads_rules_once_sequentially(rules: _Rules) -> None:
    """A rule changed through one replica is read by the next write through any other: an
    agent's write reads its namespace's rules once, with sequential consistency. A read
    path's note reads them without it (no Keeper round trip on every read)."""
    await _judge("knowledge.upsert", _doc())
    assert (rules.reads, rules.sequential) == ([[NS]], [True])
    await document_rules.rules_for_reader(ORG, [NS], op="knowledge.get")
    assert rules.sequential == [True, False]


async def test_an_agents_write_to_a_protected_document_is_refused(rules: _Rules) -> None:
    with pytest.raises(DocumentLockedError) as refused:
        await _judge("knowledge.upsert", _doc(protected_by=PERSON, protected_at=AT))
    extra = refused.value.extra
    assert extra == {
        "reason": "document_protected",
        "protected_by": PERSON,
        "protected_at": "2026-01-02T03:04:05+00:00",
        "refused_action": "upsert",
        "prefix": None,  # as knowledge.get's protected_prefix: no prefix covers it
    }
    assert "protected by dana (person)" in refused.value.message
    assert "Library" not in refused.value.message  # no person's tool is named to an agent
    assert rules.reads == [[NS]]


async def test_a_create_under_a_prefix_says_the_prefix_and_its_setter(rules: _Rules) -> None:
    rules.rows = {NS: _prefixes("policies/")}
    with pytest.raises(DocumentLockedError) as refused:
        await _judge("knowledge.upsert", None, uri="policies/new.md")
    assert refused.value.message.startswith("Not created: documents under policies/")
    assert refused.value.extra["protected_by"] == "human:ada"
    assert refused.value.extra["prefix"] == "policies/"


async def test_a_create_under_the_empty_prefix_names_the_namespace(rules: _Rules) -> None:
    rules.rows = {NS: _prefixes("")}
    with pytest.raises(DocumentLockedError) as refused:
        await _judge("knowledge.upsert", None, uri="new.md")
    assert refused.value.message.startswith("Not created: every document in docs is protected")
    assert refused.value.extra["prefix"] == ""


@pytest.mark.parametrize(
    ("prefix", "prior", "text"),
    [
        (
            "policies/",
            _doc("policies/new.md"),
            "knowledge.upsert refused: policies/new.md is protected; only a person can change it.",
        ),
        ("policies/", None, "Not created: documents under policies/ are protected; tell"),
        ("", None, "Not created: every document in docs is protected; tell"),
    ],
    ids=["document", "prefix", "namespace"],
)
async def test_a_prefix_whose_setter_was_erased_refuses_naming_no_one(
    rules: _Rules, prefix: str, prior: DocumentRow | None, text: str
) -> None:
    """A user erasure blanks a protected prefix's setter (`scrub_rules`) and the prefix
    stays protected: the refusal names no setter rather than a blank one."""
    rules.rows = {NS: [{"prefix": prefix, "set_by": "", "set_at": AT}]}
    with pytest.raises(DocumentLockedError) as refused:
        await _judge("knowledge.upsert", prior, uri=f"{prefix}new.md")
    assert refused.value.message.startswith(text)
    assert refused.value.extra["protected_by"] == ""


async def test_a_document_whose_protector_was_erased_refuses_naming_no_one(
    rules: _Rules,
) -> None:
    """A user erasure writes `<erased>` over the protector's name and the document stays
    protected: the refusal names no one rather than an agent called `<erased>`."""
    with pytest.raises(DocumentLockedError) as refused:
        await _judge("knowledge.upsert", _doc(protected_by=ERASED, protected_at=AT))
    assert refused.value.message.startswith(
        "knowledge.upsert refused: a.md is protected; only a person can change it."
    )
    assert refused.value.extra["protected_by"] == ERASED


async def test_a_deleted_protected_document_stays_protected(rules: _Rules) -> None:
    gone = _doc(protected_by=PERSON, superseded_at=AT)
    with pytest.raises(DocumentLockedError) as refused:
        await _judge("knowledge.restore", gone)
    assert refused.value.extra["refused_action"] == "restore"
    assert "is protected by" in refused.value.message


async def test_unread_rules_refuse_with_503_and_store_nothing(rules: _Rules) -> None:
    rules.fail = True
    with pytest.raises(OverloadedError) as refused:
        await _judge("knowledge.upsert", _doc())
    assert refused.value.extra == {"retry_after_s": 5, "reason": "rules_unread"}
    assert refused.value.message.startswith("Could not read docs's review settings")


async def test_no_rules_row_is_off(rules: _Rules) -> None:
    await _judge("knowledge.delete", _doc())  # publishes


async def test_rules_are_read_on_every_act_never_from_a_cache(rules: _Rules) -> None:
    await _judge("knowledge.upsert", _doc())
    rules.rows = {NS: _prefixes("")}
    with pytest.raises(DocumentLockedError):
        await _judge("knowledge.upsert", _doc())
    assert rules.reads == [[NS], [NS]]


async def test_new_text_on_a_repository_document_reads_no_rules(rules: _Rules) -> None:
    repo_doc = _doc("repo-doc:r1:docs/a.md", tags=[KIND_TAG], protected_by=PERSON)
    with pytest.raises(DocumentLockedError) as refused:
        await _judge("knowledge.upsert", repo_doc)
    assert refused.value.extra["reason"] == "mirrored_from_repository"
    assert rules.reads == []


async def test_a_call_refused_whole_names_its_refused_documents(rules: _Rules) -> None:
    targets = [(f"d{i}.md", _doc(f"d{i}.md", protected_by=PERSON)) for i in range(12)]
    with pytest.raises(DocumentLockedError) as refused:
        await document_rules.judge_all(
            "knowledge.bulk_delete",
            org=ORG,
            namespace=NS,
            targets=[("free.md", _doc("free.md")), *targets],
            actor=AGENT,
        )
    assert refused.value.extra["source_uris"] == [f"d{i}.md" for i in range(10)]
    assert rules.reads == [[NS]]


async def test_an_exempt_route_refused_whole_reads_no_rules(rules: _Rules) -> None:
    """FR-53: an exempt route is never refused, so an unread rule cannot refuse it."""
    rules.fail = True
    await document_rules.judge_all(
        "internal:source-retire",
        org=ORG,
        namespace=NS,
        targets=[("a.md", _doc(protected_by=PERSON))],
        actor=AGENT,
    )
    assert rules.reads == []


class _Protections:
    """`documents.protections` over a map of protected addresses, counting reads."""

    def __init__(self, protected: dict[tuple[str, str], str] | None = None) -> None:
        self.protected = protected or {}
        self.reads: list[tuple[str, list[str]]] = []

    async def read(self, org: str, ns: str, uris: list[str], **_: Any) -> dict[str, Any]:
        self.reads.append((ns, sorted(uris)))
        return {
            u: documents.Protection(
                self.protected.get((ns, u), ""), AT if (ns, u) in self.protected else None
            )
            for u in uris
        }


@pytest.fixture
def shields(monkeypatch: pytest.MonkeyPatch) -> _Protections:
    fake = _Protections()
    monkeypatch.setattr(document_rules.documents, "protections", fake.read)
    return fake


def _replacing(*targets: tuple[str, str], linked: Sequence[tuple[str, str]] = ()) -> LinkPlan:
    """A write's link plan whose `replaces` names `targets`, each a (namespace, uri) sent
    as its address (`knowledge:<namespace>/<uri>` outside NS); the page replaces those
    in `linked` already."""
    head = TargetHead(1, "sha", "-", False)
    return LinkPlan(
        replaces=tuple(
            ResolvedTarget(
                i,
                ns,
                uri,
                0,
                head,
                uri if ns == NS else f"knowledge:{ns}/{uri}",
                (ns, uri) in linked,
            )
            for i, (ns, uri) in enumerate(targets)
        )
    )


async def test_a_replaces_naming_a_protected_document_is_refused_naming_it(
    rules: _Rules, shields: _Protections
) -> None:
    """FR-49: an agent's `replaces` would close a protected document's marks. The first
    protected document it names refuses the write, as `replaces`, by the entry as sent;
    the rules of every named namespace are read once, and protection once per
    namespace."""
    shields.protected = {("other", "c.md"): PERSON}
    links = _replacing((NS, "free.md"), ("other", "c.md"), (NS, "b.md"))
    with pytest.raises(DocumentLockedError) as refused:
        await document_rules.replaced_refusal(ORG, links, route_name="knowledge.add", actor=AGENT)
    assert refused.value.extra == {
        "reason": "document_protected",
        "protected_by": PERSON,
        "protected_at": "2026-01-02T03:04:05+00:00",
        "refused_action": "replaces",
        "prefix": None,
        "declared": "knowledge:other/c.md",
    }
    assert refused.value.message.startswith(
        "knowledge.add refused: knowledge:other/c.md is protected by dana (person), and only "
        "a person can mark it replaced. Leave it out of replaces"
    )
    assert rules.reads == [[NS, "other"]] and rules.sequential == [True]
    assert sorted(shields.reads) == [(NS, ["b.md", "free.md"]), ("other", ["c.md"])]


async def test_a_protected_document_the_page_replaces_already_is_not_judged(
    rules: _Rules, shields: _Protections
) -> None:
    """Sending the stored `replaces` again closes none of its documents' marks: a
    protected document the page replaces already passes, and alone reads nothing."""
    shields.protected = {(NS, "b.md"): PERSON, (NS, "c.md"): PERSON}
    kept = _replacing((NS, "b.md"), linked=[(NS, "b.md")])
    await document_rules.replaced_refusal(ORG, kept, route_name="knowledge.upsert", actor=AGENT)
    assert (rules.reads, shields.reads) == ([], [])
    added = _replacing((NS, "b.md"), (NS, "c.md"), linked=[(NS, "b.md")])
    with pytest.raises(DocumentLockedError) as refused:
        await document_rules.replaced_refusal(
            ORG, added, route_name="knowledge.upsert", actor=AGENT
        )
    assert refused.value.extra["declared"] == "c.md"
    assert shields.reads == [(NS, ["c.md"])]


async def test_the_frontmatter_a_write_stores_is_judged_as_its_replaces(
    rules: _Rules, shields: _Protections, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A declaration in the text cannot bypass review: an agent's write judges the
    documents its frontmatter replaces (`link_targets.judged`) as its `replaces` field,
    and a person's reads nothing of them."""
    shields.protected = {(NS, "old.md"): PERSON}
    declared: list[tuple[Any, Any]] = []

    async def targets(_org: str, found: dict[Any, Any]) -> dict[Any, Any]:
        declared.extend(found.items())
        plan = _replacing((NS, "old.md"))
        return {key: list(plan.replaces or ()) for key in found}

    monkeypatch.setattr(link_targets, "_usable_targets", targets)
    text = "---\nsupersedes: old.md\n---\n# New\n"
    with pytest.raises(DocumentLockedError) as refused:
        await _judge("knowledge.add", None, uri="new.md", text=text)
    assert refused.value.extra["declared"] == "old.md"
    assert declared == [((NS, "new.md"), [("supersedes", "old.md", (NS, "old.md"))])]
    await _judge("knowledge.add", None, actor=PERSON, uri="new.md", text=text)
    assert len(declared) == 1


async def test_a_write_and_the_documents_it_replaces_share_one_rules_read(
    rules: _Rules, shields: _Protections
) -> None:
    """`judge` reads the rules of the write's namespace and of the documents it replaces
    in one sequential read, and judges its own document first; a batch reads them once
    for every entry (`rules_of_writes`) and hands them in."""
    rules.rows = {"other": _prefixes("p/")}
    links = _replacing((NS, "free.md"), ("other", "p/a.md"))
    with pytest.raises(DocumentLockedError) as refused:
        await _judge("knowledge.upsert", _doc(), links=links)
    assert refused.value.extra["refused_action"] == "replaces"
    assert (rules.reads, rules.sequential) == ([[NS, "other"]], [True])
    with pytest.raises(DocumentLockedError) as own:
        await _judge("knowledge.upsert", _doc(protected_by=PERSON), links=links)
    assert own.value.extra["refused_action"] == "upsert"
    assert len(shields.reads) == 2  # only the first write read the replaced documents
    plans = [links, None]
    read = await document_rules.rules_of_writes(
        "knowledge.bulk_add", org=ORG, namespace=NS, plans=plans, actor=AGENT
    )
    got = await document_rules.replaced_refusals(
        ORG, plans, route_name="knowledge.bulk_add", actor=AGENT, rules=read
    )
    assert got[0] is not None and got[1] is None
    assert rules.reads[2:] == [[NS, "other"]]


async def test_a_replaced_document_under_a_prefix_of_its_namespace_refuses_each_entry(
    rules: _Rules, shields: _Protections
) -> None:
    """A prefix of the named document's namespace covers it, whatever namespace the write
    is in; a bulk add answers each entry's refusal, a blank setter named by no one."""
    rules.rows = {"other": [{"prefix": "p/", "set_by": "", "set_at": AT}]}
    plans = [_replacing(("other", "p/a.md")), None, _replacing((NS, "p/a.md"))]
    got = await document_rules.replaced_refusals(
        ORG, plans, route_name="knowledge.bulk_add", actor=AGENT
    )
    assert got[1:] == [None, None]
    assert got[0] is not None and got[0].extra["prefix"] == "p/"
    assert got[0].message.startswith(
        "knowledge.bulk_add refused: knowledge:other/p/a.md is protected, and"
    )


@pytest.mark.parametrize(
    ("route_name", "actor", "links"),
    [
        ("knowledge.upsert", PERSON, _replacing((NS, "b.md"))),
        ("internal:source-sync", AGENT, _replacing((NS, "b.md"))),
        ("knowledge.upsert", AGENT, LinkPlan(replaces=())),
        ("knowledge.upsert", AGENT, None),
    ],
    ids=["person", "exempt-route", "no-target", "no-links"],
)
async def test_a_replaces_the_rules_cannot_refuse_reads_nothing(
    rules: _Rules, shields: _Protections, route_name: str, actor: str, links: LinkPlan | None
) -> None:
    rules.fail = True
    shields.protected = {(NS, "b.md"): PERSON}
    await document_rules.replaced_refusal(ORG, links, route_name=route_name, actor=actor)
    assert (rules.reads, shields.reads) == ([], [])


async def test_unread_rules_refuse_a_replaces_with_503(
    rules: _Rules, shields: _Protections
) -> None:
    rules.fail = True
    with pytest.raises(OverloadedError) as refused:
        await document_rules.replaced_refusal(
            ORG, _replacing((NS, "b.md")), route_name="knowledge.upsert", actor=AGENT
        )
    assert refused.value.extra["reason"] == "rules_unread"


async def test_reader_verdicts_read_once_and_degrade(
    rules: _Rules, monkeypatch: pytest.MonkeyPatch
) -> None:
    docs = [
        document_rules.ReaderDoc(NS, "policies/a.md", "loom"),
        document_rules.ReaderDoc(NS, "b.md", "file", PERSON),
        document_rules.ReaderDoc(NS, "c.md", "source"),
        document_rules.ReaderDoc(NS, "repo-doc:r:x.md", "repository", PERSON),
    ]
    rules.rows = {NS: _prefixes("policies/")}
    got = await document_rules.read_verdicts(ORG, docs, actor=AGENT, op="knowledge.get")
    assert got == {
        (NS, "policies/a.md"): "locked",
        (NS, "b.md"): "locked",
        (NS, "c.md"): "publish",
    }
    assert rules.reads == [[NS]]
    assert await document_rules.read_verdicts(ORG, docs, actor=PERSON, op="knowledge.get") == {}
    rules.fail = True
    degraded = await document_rules.read_verdicts(ORG, docs, actor=AGENT, op="knowledge.get")
    assert degraded[(NS, "b.md")] == "locked"  # its own protection needs no rules
    assert degraded[(NS, "policies/a.md")] == "publish"


@pytest.mark.document_anchors  # the real marks half of the outline, which the unit fixture stubs
async def test_an_outline_without_open_marks_reads_no_rules(
    rules: _Rules, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The rules only word mark notes, so an agent's outline of a document with no open
    mark reads none."""

    async def marks_for(org: str, keys: Sequence[Key], **_: Any) -> PageMarks:
        return PageMarks(org, {k: DocumentMarks(k, None, (), ()) for k in keys}, {}, {}, {})

    monkeypatch.setattr(document_reads.marks_read, "marks_for", marks_for)
    monkeypatch.setattr(document_rules, "review_actor", lambda: AGENT)
    rules.rows = {NS: _prefixes("")}
    assert await document_reads._outline_marks(_doc()) == []
    assert rules.reads == []


@pytest.mark.parametrize(
    ("actor", "transport"),
    [(AGENT, "http"), (PERSON, "mcp"), (PERSON, ""), ("", "http")],
)
def test_only_a_person_over_http_changes_protection(
    monkeypatch: pytest.MonkeyPatch, actor: str, transport: str
) -> None:
    monkeypatch.setattr(document_rules.invocation, "call_transport", lambda: transport)
    with pytest.raises(AuthInsufficientError) as refused:
        document_rules.require_person("protection", actor=actor)
    assert refused.value.extra == {"reason": "person_only", "refused_action": "protection"}
    assert refused.value.message == "Only a person can change protection. Tell the user."


# Each person-only act: the reason, `refused_action` and text its refusal answers.
_PERSON_REFUSALS = [
    (
        "protection",
        {"reason": "person_only", "refused_action": "protection"},
        "protection_person_only",
    ),
    ("prefixes", {"reason": "person_only", "refused_action": "prefixes"}, "protection_person_only"),
    ("include_hidden", {"reason": "include_hidden_person_only"}, "include_hidden_person_only"),
    (
        "hidden_visible",
        {"reason": "person_only", "refused_action": "hidden_visible"},
        "hidden_visible_person_only",
    ),
    ("policy", {"reason": "person_only", "refused_action": "policy"}, "policy_person_only"),
    ("draft", {"reason": "person_only", "refused_action": "draft"}, "draft_person_only"),
    ("rules", {"reason": "person_only", "refused_action": "rules"}, "rules_person_only"),
]


def test_every_person_only_act_has_its_refusal_checked() -> None:
    assert sorted(act for act, *_ in _PERSON_REFUSALS) == sorted(get_args(document_rules.PersonAct))


@pytest.mark.parametrize(("act", "extra", "text"), _PERSON_REFUSALS)
def test_a_refused_person_only_act_answers_its_own_refusal(
    monkeypatch: pytest.MonkeyPatch, act: Any, extra: dict[str, str], text: str
) -> None:
    """Fails when the act does not decide its refusal: a hidden-text read told that only
    a person can change protection, or a protection change answered without
    `refused_action`."""
    monkeypatch.setattr(document_rules.invocation, "call_transport", lambda: "http")
    with pytest.raises(AuthInsufficientError) as refused:
        document_rules.require_person(act, actor=AGENT)
    assert refused.value.extra == extra
    assert refused.value.message == mark_notes.refusal_text(text)


def test_a_person_over_http_changes_protection(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(document_rules.invocation, "call_transport", lambda: "http")
    document_rules.require_person("prefixes", actor=PERSON)


def test_the_single_user_acts_as_the_person_on_their_own_http_call(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(document_rules.provenance, "acting_actor", lambda: "human:you")
    monkeypatch.setattr(document_rules.invocation, "call_transport", lambda: "http")
    document_rules.require_person("protection")
    monkeypatch.setattr(document_rules.provenance, "acting_actor", lambda: "process:you")
    with pytest.raises(AuthInsufficientError):
        document_rules.require_person("protection")


async def test_protection_is_turned_on_only_where_it_holds(monkeypatch: pytest.MonkeyPatch) -> None:
    fleet = {"at": False}

    async def fleet_at(_ch: Any, _migration: int) -> bool:
        return fleet["at"]

    monkeypatch.setattr(document_rules, "fleet_at", fleet_at)
    monkeypatch.setattr(document_rules, "get_client", lambda: None)
    monkeypatch.setattr(type(document_rules.settings), "auth_actually_required", lambda _s: False)
    monkeypatch.setattr(document_rules, "single_user_person", lambda: "")
    with pytest.raises(ValidationError) as signed_out:
        await document_rules.require_review_ready(migration=MIGRATION)
    assert signed_out.value.extra["reason"] == "signed_out"
    monkeypatch.setattr(document_rules, "single_user_person", lambda: "you")
    with pytest.raises(OverloadedError) as rolling:
        await document_rules.require_review_ready(migration=MIGRATION)
    assert rolling.value.extra == {"retry_after_s": 30, "reason": "rollout_incomplete"}
    fleet["at"] = True
    await document_rules.require_review_ready(migration=MIGRATION)


class _Scope:
    def __init__(
        self, monkeypatch: pytest.MonkeyPatch, *, protected: ProtectedDoc | None, reach: bool | None
    ) -> None:
        self.protected, self.reach = protected, reach
        # The namespaces the repository's anchors reach; None: more than one read lists.
        self.reached: list[str] | None = ["zeta", "alpha"]
        self.protected_reads: list[list[str]] = []
        self.reach_asked: list[str] = []
        monkeypatch.setattr(documents, "protected_in", self.protected_in)
        monkeypatch.setattr(document_rules.documents, "protected_in", self.protected_in)
        monkeypatch.setattr(document_rules.authz, "row_reach", self.row_reach)
        monkeypatch.setattr(document_rules.document_anchors, "namespaces_of", self.namespaces_of)

    async def protected_in(self, org: str, namespaces: Sequence[str]) -> ProtectedDoc | None:
        self.protected_reads.append(list(namespaces))
        return self.protected

    async def row_reach(self, org: str, namespace: str, role: Any) -> bool | None:
        self.reach_asked.append(namespace)
        return self.reach

    async def namespaces_of(self, org: str, cns: str) -> list[str] | None:
        return self.reached


async def _scope_change(actor: str = AGENT, **scope: Any) -> None:
    await document_rules.judge_scope_change(ORG, act="auto_anchors_off", actor=actor, **scope)


async def test_a_scope_change_over_a_protected_document_is_refused_naming_no_document(
    rules: _Rules, monkeypatch: pytest.MonkeyPatch
) -> None:
    scope = _Scope(monkeypatch, protected=ProtectedDoc("alpha", "x.md", PERSON, AT), reach=True)
    with pytest.raises(DocumentLockedError) as refused:
        await _scope_change(code_namespace="code-r")
    assert refused.value.extra == {
        "reason": "document_protected",
        "protected_by": PERSON,
        "protected_at": "2026-01-02T03:04:05+00:00",
        "refused_action": "auto_anchors_off",
        "prefix": None,
    }
    assert "x.md" not in refused.value.message and "alpha" in refused.value.message
    assert (rules.reads, scope.protected_reads, scope.reach_asked) == (
        [["alpha", "zeta"]],
        [["alpha", "zeta"]],
        ["alpha"],
    )


async def test_the_first_namespace_decides_and_its_prefix_comes_first(
    rules: _Rules, monkeypatch: pytest.MonkeyPatch
) -> None:
    rules.rows = {"zeta": _prefixes("b/", "a/")}
    _Scope(monkeypatch, protected=ProtectedDoc("zeta", "x.md", PERSON, AT), reach=True)
    with pytest.raises(DocumentLockedError) as refused:
        await _scope_change(namespaces=["zeta", "alpha"])
    assert refused.value.extra["prefix"] == "a/"
    assert refused.value.extra["protected_by"] == "human:ada"


@pytest.mark.parametrize("reach", [False, None])
async def test_a_scope_refusal_names_nothing_of_a_namespace_the_caller_cannot_read(
    rules: _Rules, monkeypatch: pytest.MonkeyPatch, reach: bool | None
) -> None:
    rules.rows = {"alpha": _prefixes("secret/")}
    _Scope(monkeypatch, protected=None, reach=reach)
    with pytest.raises(AuthInsufficientError) as refused:
        await _scope_change(code_namespace="code-r")
    assert refused.value.extra == {"reason": "person_only", "refused_action": "auto_anchors_off"}
    for leak in ("alpha", "secret/", "ada"):
        assert leak not in refused.value.message


async def test_a_repository_reaching_too_many_namespaces_to_list_is_refused_to_an_agent(
    rules: _Rules, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A scope the anchors read cannot list whole is judged nowhere, so it fails closed: an
    agent is refused naming nothing, and a person changes it."""
    scope = _Scope(monkeypatch, protected=None, reach=True)
    scope.reached = None
    with pytest.raises(AuthInsufficientError) as refused:
        await _scope_change(code_namespace="code-r")
    assert refused.value.extra == {"reason": "person_only", "refused_action": "auto_anchors_off"}
    assert (rules.reads, scope.protected_reads) == ([], [])
    await _scope_change(actor=PERSON, code_namespace="code-r")


async def test_the_anchors_read_says_when_it_cannot_list_every_namespace(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """None when the names are too long together for the one parameter the rules and
    protection reads bind them in, and past NAMESPACES_OF_MAX namespaces."""

    class _Anchors:
        def __init__(self, held: int, width: int = 1) -> None:
            self.held, self.width = held, width

        async def query_all(self, sql: str, params: dict[str, Any]) -> list[dict[str, str]]:
            held = min(self.held, params["n"])
            return [{"namespace": f"{i:0{self.width}}"} for i in range(held)]

    async def listed(anchors: _Anchors) -> list[str] | None:
        return await document_anchors.namespaces_of(ORG, "code-r", ch=anchors)  # type: ignore[arg-type]

    assert await listed(_Anchors(100, width=600)) is not None
    assert await listed(_Anchors(200, width=600)) is None  # 200 x 600 bytes: past one field
    monkeypatch.setattr(document_anchors, "NAMESPACES_OF_MAX", 3)
    assert await listed(_Anchors(3)) == ["0", "1", "2"]
    assert await listed(_Anchors(4)) is None


async def test_a_person_changes_the_scope_with_no_read(
    rules: _Rules, monkeypatch: pytest.MonkeyPatch
) -> None:
    scope = _Scope(monkeypatch, protected=ProtectedDoc("alpha", "x.md", PERSON, AT), reach=True)
    await _scope_change(actor=PERSON, code_namespace="code-r")
    assert (rules.reads, scope.protected_reads) == ([], [])


@pytest.mark.parametrize("scope", [{"namespaces": [NS]}, {"code_namespace": "code-r"}])
async def test_a_scope_change_fails_closed_naming_no_namespace_when_rules_are_unread(
    rules: _Rules, monkeypatch: pytest.MonkeyPatch, scope: dict[str, Any]
) -> None:
    """The repository's anchors may reach one namespace, which the caller cannot read:
    the 503 names it no more than a refusal would (D-162)."""
    reached = _Scope(monkeypatch, protected=None, reach=False)
    reached.reached = ["alpha"]
    rules.fail = True
    with pytest.raises(OverloadedError) as refused:
        await _scope_change(**scope)
    assert refused.value.extra == {"retry_after_s": 5, "reason": "rules_unread"}
    assert refused.value.message.startswith("Could not read the review settings of the")
    for name in ("alpha", NS):
        assert name not in refused.value.message


async def test_a_scope_without_protection_passes(
    rules: _Rules, monkeypatch: pytest.MonkeyPatch
) -> None:
    scope = _Scope(monkeypatch, protected=None, reach=True)
    await _scope_change(namespaces=[NS])
    assert scope.reach_asked == []
