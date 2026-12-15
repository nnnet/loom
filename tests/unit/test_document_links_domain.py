"""The rules of `derived_from` and `replaces` edges, as pure functions: what an edge is now against its
source's head, what a write that sends `derived_from` does to the stored edges and the
source mark, and what a reader is told.

A defect these fail on: a reindex or a title edit at the same revision read as a new
source text; a revised source that moved on again with no new part; a deleted source
whose `revision_now` is 0, so a confirm cannot name it; a scrubbed edge that keeps its
address; a rebuild at the live revision that leaves its part open; a dropped source
whose part stays open; an older revision linked as live; a replaces link the field still
names ended by an edit of the frontmatter; a repository path that leaves its repository
read as an address."""

from __future__ import annotations

import json
from collections.abc import Callable
from dataclasses import replace
from itertools import count
from typing import NamedTuple

import pytest

from server.knowledge.domain import document_links as rules
from server.knowledge.domain.document_links import EdgeFacts, SentSource, TargetHead

ORG, NS = "acme", "docs"
SOURCE = "kb/a.md"
KEY = rules.target_key(ORG, NS, SOURCE)


def _edge(**over: object) -> EdgeFacts:
    base = EdgeFacts(
        edge_id="e1",
        kind="derived_from",
        target_namespace=NS,
        target_uri=SOURCE,
        target_key=KEY,
        target_revision=3,
        target_sha256="h3",
        target_user_id="-",
        state="live",
        target_revision_now=3,
        declared_by="field",
        row_version=7,
    )
    return replace(base, **over)  # type: ignore[arg-type]


def _head(revision: int = 3, sha: str = "h3", **over: object) -> TargetHead:
    return replace(TargetHead(revision, sha, "-", False), **over)  # type: ignore[arg-type]


def _sent(revision: int, head: TargetHead, uri: str = SOURCE) -> SentSource:
    return SentSource(NS, uri, rules.target_key(ORG, NS, uri), revision, head)


def _ids() -> Callable[[], str]:
    n = count(1)
    return lambda: f"new{next(n)}"


def test_target_key_is_stable_and_never_zero() -> None:
    assert rules.target_key(ORG, NS, SOURCE) == KEY
    assert rules.target_key(ORG, "other", SOURCE) != KEY
    assert rules.target_key(ORG, NS, "kb/b.md") != KEY
    assert all(rules.target_key(ORG, NS, f"kb/{i}.md") != 0 for i in range(1000))


@pytest.mark.parametrize(
    ("edge", "head", "state", "now", "part"),
    [
        pytest.param(_edge(), _head(), "live", 3, None, id="same-revision"),
        pytest.param(_edge(), _head(4, "h4"), "revised", 4, "revised", id="revised"),
        pytest.param(_edge(), _head(4, "h3"), "live", 4, None, id="reindex-same-text"),
        pytest.param(_edge(), _head(3, "title-edit"), "live", 3, None, id="same-revision-edit"),
        pytest.param(
            _edge(target_sha256=""), _head(4, "h3"), "revised", 4, "revised", id="hash-unknown"
        ),
        pytest.param(
            _edge(state="revised", target_revision_now=4),
            _head(5, "h5"),
            "revised",
            5,
            "revised",
            id="revised-again",
        ),
        pytest.param(
            _edge(state="revised", target_revision_now=4),
            _head(4, "h4"),
            "revised",
            4,
            None,
            id="revised-unmoved",
        ),
        pytest.param(_edge(), _head(4, "h4", deleted=True), "deleted", 4, "deleted", id="deleted"),
        pytest.param(
            _edge(state="deleted", target_revision_now=4),
            _head(5, "h3"),
            "live",
            5,
            "returned",
            id="restored-same-text",
        ),
        pytest.param(_edge(target_key=0), _head(), "gone", 0, "gone", id="scrubbed"),
        pytest.param(_edge(), None, "gone", 0, "gone", id="no-head"),
    ],
)
def test_observe(
    edge: EdgeFacts, head: TargetHead | None, state: str, now: int, part: str | None
) -> None:
    o = rules.observe(edge, head)
    assert (o.state, o.revision_now) == (state, now)
    assert (o.part.state if o.part else None) == part
    if o.part is not None:
        assert (o.part.key, o.part.revision_used, o.part.revision_now) == ("e1", 3, now)
        assert o.part.row_version == 7


def test_an_edge_with_no_row_left_is_scrubbed_and_a_scrubbed_one_writes_nothing_again() -> None:
    o = rules.observe(_edge(), None)
    assert o.scrub and o.changed
    assert rules.observed_fields(o) == {
        "state": "gone",
        "target_revision_now": 0,
        "target_user_id": "",
        "target_namespace": "",
        "target_uri": "",
        "target_key": 0,
        "target_sha256": "",
    }
    again = rules.observe(
        _edge(target_key=0, state="gone", target_revision_now=0, target_user_id=""), None
    )
    assert not again.changed and again.part is None


def test_a_new_writer_of_the_source_changes_the_edge_without_a_part() -> None:
    o = rules.observe(_edge(), _head(user_id="ada"))
    assert o.changed and o.part is None and o.target_user_id == "ada"


def test_observe_all_writes_only_transitions() -> None:
    edges = [_edge(), _edge(edge_id="e2")]
    diff = rules.observe_all(edges, {"e1": _head(), "e2": _head(4, "h4")})
    assert [w.prior.edge_id for w in diff.writes if w.prior] == ["e2"]
    assert [p.key for p in diff.raise_parts] == ["e2"]


def test_plan_derived_links_a_new_source_at_its_live_revision() -> None:
    diff = rules.plan_derived([], [_sent(3, _head())], (), new_id=_ids())
    (w,) = diff.writes
    assert w.prior is None and not w.end
    assert w.fields == {
        "edge_id": "new1",
        "kind": "derived_from",
        "declared_by": "field",
        "target_namespace": NS,
        "target_uri": SOURCE,
        "target_key": KEY,
        "target_revision": 3,
        "target_sha256": "h3",
        "state": "live",
        "target_revision_now": 3,
        "target_user_id": "-",
    }
    assert diff.raise_parts == ()


def test_plan_derived_links_an_older_revision_as_revised_and_opens_its_part() -> None:
    diff = rules.plan_derived([], [_sent(2, _head())], (), new_id=_ids())
    (w,) = diff.writes
    assert (w.fields["state"], w.fields["target_sha256"], w.fields["target_revision"]) == (
        "revised",
        "",
        2,
    )
    (p,) = diff.raise_parts
    assert (p.key, p.state, p.revision_used, p.revision_now) == ("new1", "revised", 2, 3)


def test_a_reindexed_source_named_at_the_old_revision_links_live() -> None:
    head = _head(4, "h3", text_since=3)
    diff = rules.plan_derived([], [_sent(3, head)], (), new_id=_ids())
    (w,) = diff.writes
    assert (w.fields["state"], w.fields["target_sha256"]) == ("live", "h3")
    assert diff.raise_parts == ()


def test_plan_derived_carries_a_resent_source_at_the_same_revision() -> None:
    diff = rules.plan_derived([_edge()], [_sent(3, _head())], (), new_id=_ids())
    assert diff.empty()


def test_plan_derived_keeps_a_deleted_source_resent_at_its_revision() -> None:
    stored = _edge(state="deleted", target_revision_now=4)
    head = _head(4, "h4", deleted=True)
    diff = rules.plan_derived([stored], [_sent(3, head)], ("e1",), new_id=_ids())
    assert diff.empty()


def test_a_rebuild_at_the_live_revision_closes_its_part_rebuilt() -> None:
    stored = _edge(state="revised", target_revision_now=4)
    diff = rules.plan_derived([stored], [_sent(4, _head(4, "h4"))], ("e1",), new_id=_ids())
    (w,) = diff.writes
    assert w.prior == stored
    assert w.fields == {
        "target_revision": 4,
        "target_sha256": "h4",
        "state": "live",
        "target_revision_now": 4,
        "target_user_id": "-",
    }
    assert diff.close == {"rebuilt": ("e1",), "source_dropped": ()}
    assert diff.raise_parts == ()


def test_a_resend_at_another_older_revision_retargets_the_edge_with_a_new_part() -> None:
    stored = _edge(target_revision=4, target_sha256="h4", target_revision_now=5)
    diff = rules.plan_derived([stored], [_sent(3, _head(5, "h5"))], (), new_id=_ids())
    (w,) = diff.writes
    assert (w.fields["state"], w.fields["target_revision"], w.fields["target_sha256"]) == (
        "revised",
        3,
        "",
    )
    (p,) = diff.raise_parts
    assert (p.key, p.revision_used, p.revision_now, p.row_version) == ("e1", 3, 5, 7)


def test_a_dropped_source_ends_its_edge_and_closes_its_part() -> None:
    a, b = (
        _edge(),
        _edge(edge_id="e2", target_uri="kb/b.md", target_key=rules.target_key(ORG, NS, "kb/b.md")),
    )
    diff = rules.plan_derived([a, b], [_sent(3, _head())], ("e2",), new_id=_ids())
    (w,) = diff.writes
    assert w.prior == b and w.end and w.fields == {}
    assert diff.close == {"source_dropped": ("e2",)}


def test_a_gone_edge_matches_no_send_and_ends() -> None:
    gone = _edge(target_key=0, target_uri="", target_namespace="", state="gone")
    diff = rules.plan_derived([gone], [_sent(3, _head())], ("e1",), new_id=_ids())
    new, ended = diff.writes
    assert new.prior is None and new.fields["edge_id"] == "new1"
    assert ended.prior == gone and ended.end
    assert diff.close["source_dropped"] == ("e1",)


def test_a_new_episode_never_opens_with_a_return() -> None:
    returned = rules.observe(_edge(state="revised", target_revision_now=4), _head(4, "h3")).part
    revised = rules.observe(_edge(edge_id="e2"), _head(4, "h4")).part
    assert returned is not None and revised is not None
    assert rules.opener([returned]) is None
    assert rules.opener([returned, revised]) == revised


def test_display_names_another_namespace() -> None:
    assert rules.display(NS, SOURCE, NS) == SOURCE
    assert rules.display("team", SOURCE, NS) == f"team/{SOURCE}"


def test_served_state_reads_a_scrubbed_edge_as_gone() -> None:
    assert rules.served_state(_edge(target_key=0, state="deleted")) == "gone"
    assert rules.served_state(_edge(state="revised")) == "revised"


@pytest.mark.parametrize(
    ("open_states", "has_sources", "expected"),
    [
        ((), False, None),
        ((), True, "unchanged"),
        (("revised",), True, "changed"),
        (("returned",), True, "changed"),
        (("revised", "deleted"), True, "missing"),
        (("gone",), False, "missing"),
    ],
)
def test_built_from_state(
    open_states: tuple[str, ...], has_sources: bool, expected: str | None
) -> None:
    assert rules.built_from_state(open_states, has_sources=has_sources) == expected


def _replaces(uri: str, *, by: str = "field", edge_id: str = "r1", **over: object) -> EdgeFacts:
    fields: dict[str, object] = {
        "edge_id": edge_id,
        "kind": "replaces",
        "target_uri": uri,
        "target_key": rules.target_key(ORG, NS, uri),
        "target_revision": 0,
        "target_sha256": "",
        "target_revision_now": 0,
        "declared_by": by,
    }
    return _edge(**(fields | over))


def _named(uri: str) -> rules.ResolvedFacts:
    return rules.ResolvedFacts(NS, uri, rules.target_key(ORG, NS, uri), "-")


def _summary(diff: rules.LinkDiff) -> list[tuple[str, str, str]]:
    """Each write as (edge id or 'new', target, what it does)."""
    out = []
    for w in diff.writes:
        if w.prior is None:
            out.append(("new", str(w.fields["target_uri"]), str(w.fields["declared_by"])))
        else:
            what = "end" if w.end else str(w.fields.get("declared_by", "same"))
            out.append((w.prior.edge_id, w.prior.target_uri, what))
    return sorted(out)


def test_plan_replaces_links_the_union_of_both_declarers_and_the_field_wins_a_tie() -> None:
    diff = rules.plan_replaces(
        [],
        field=[_named("kb/old.md")],
        frontmatter=[_named("kb/old.md"), _named("kb/older.md")],
        new_id=_ids(),
    )
    assert _summary(diff) == [("new", "kb/old.md", "field"), ("new", "kb/older.md", "frontmatter")]
    assert sorted(t for _, t in diff.newly_replaced()) == [(NS, "kb/old.md"), (NS, "kb/older.md")]


def test_plan_replaces_ends_a_frontmatter_link_the_text_dropped() -> None:
    current = [_replaces("kb/old.md", by="frontmatter")]
    diff = rules.plan_replaces(current, field=None, frontmatter=[], new_id=_ids())
    assert _summary(diff) == [("r1", "kb/old.md", "end")]
    assert diff.newly_replaced() == []


def test_a_field_resend_without_a_link_the_frontmatter_holds_keeps_it_as_frontmatter() -> None:
    current = [_replaces("kb/old.md", by="field")]
    diff = rules.plan_replaces(current, field=[], frontmatter=[_named("kb/old.md")], new_id=_ids())
    assert _summary(diff) == [("r1", "kb/old.md", "frontmatter")]


def test_none_keeps_what_that_declarer_linked() -> None:
    current = [
        _replaces("kb/a.md", by="field", edge_id="r1"),
        _replaces("kb/b.md", by="frontmatter", edge_id="r2"),
    ]
    assert rules.plan_replaces(current, field=None, frontmatter=None, new_id=_ids()).empty()
    kept = rules.plan_replaces(current, field=None, frontmatter=[], new_id=_ids())
    assert _summary(kept) == [("r2", "kb/b.md", "end")]


def test_a_scrubbed_or_repeated_replaces_edge_ends() -> None:
    current = [
        _replaces("kb/a.md", edge_id="r1"),
        _replaces("kb/a.md", edge_id="r2"),
        _replaces("kb/gone.md", edge_id="r3", target_key=0),
    ]
    diff = rules.plan_replaces(current, field=None, frontmatter=None, new_id=_ids())
    assert _summary(diff) == [("r2", "kb/a.md", "end"), ("r3", "kb/gone.md", "end")]


def test_end_all_ends_every_edge() -> None:
    diff = rules.end_all([_replaces("kb/a.md"), _edge()])
    assert all(w.end for w in diff.writes) and len(diff.writes) == 2


REPO = "r1"
OWN = "repo-doc:r1:docs/guide/intro.md"


@pytest.mark.parametrize(
    ("raw", "repo", "expected"),
    [
        pytest.param("kb/old.md", "", (NS, "kb/old.md"), id="same-namespace"),
        pytest.param("  kb/old.md\n", "", (NS, "kb/old.md"), id="whitespace"),
        pytest.param("knowledge:team/kb/old.md", "", ("team", "kb/old.md"), id="knowledge-form"),
        pytest.param("knowledge:Bad Name/x.md", "", "not a namespace", id="invalid-namespace"),
        pytest.param("knowledge:@me/x.md", "", "not a namespace", id="personal-alias"),
        pytest.param("knowledge:team/", "", "no address after the namespace", id="no-address"),
        pytest.param("", "", "empty", id="empty"),
        pytest.param("old.md", REPO, (NS, "repo-doc:r1:docs/guide/old.md"), id="repo-relative"),
        pytest.param("../api.md", REPO, (NS, "repo-doc:r1:docs/api.md"), id="repo-parent"),
        pytest.param("/README.md", REPO, (NS, "repo-doc:r1:README.md"), id="repo-root"),
        pytest.param("../../../x.md", REPO, "leaves the repository", id="leaves-repository"),
        pytest.param("/../x.md", REPO, "leaves the repository", id="root-escape"),
        pytest.param(
            "repo-doc:r2:docs/x.md", REPO, (NS, "repo-doc:r2:docs/x.md"), id="absolute-repo-doc"
        ),
        pytest.param("intro.md", REPO, "names this document", id="self-relative"),
    ],
)
def test_parse_address(raw: str, repo: str, expected: object) -> None:
    source_uri = OWN if repo else "kb/page.md"
    got = rules.parse_address(
        raw, namespace=NS, source_uri=source_uri, repo=repo, repo_path="docs/guide/intro.md"
    )
    assert got == expected


def test_parse_address_refuses_the_document_itself() -> None:
    got = rules.parse_address(
        "kb/page.md", namespace=NS, source_uri="kb/page.md", repo="", repo_path=""
    )
    assert got == "names this document"


def test_ended_names_each_live_link_a_write_ends_as_the_plans_end_it() -> None:
    """Fails when a draft's review would hide a link its publish ends, or list one it
    keeps: a sent `replaces` subset ends the field's other links (`plan_replaces`), the
    frontmatter's own end when the text drops them, an address the frontmatter still
    names stays, a `derived_from` subset ends the sources it leaves out (`plan_derived`),
    a field not sent keeps its links, and a scrubbed edge names nothing to show."""
    current = [
        _replaces("kb/a.md", by="field", edge_id="r1"),
        _replaces("kb/b.md", by="field", edge_id="r2"),
        _replaces("kb/c.md", by="field", edge_id="r3"),
        _replaces("kb/d.md", by="frontmatter", edge_id="r4"),
        _edge(edge_id="s1"),
        _edge(edge_id="s2", target_uri="kb/other.md"),
        _edge(edge_id="s3", target_key=0, target_uri=""),
    ]

    def ended(sources: set[str] | None, field: set[str] | None, frontmatter: set[str]) -> list[str]:
        def at(uris: set[str]) -> set[tuple[str, str]]:
            return {(NS, u) for u in uris}

        return [
            e.edge_id
            for e in rules.ended(
                current,
                sources=None if sources is None else at(sources),
                field=None if field is None else at(field),
                frontmatter=at(frontmatter),
            )
        ]

    assert ended({SOURCE}, {"kb/a.md"}, {"kb/c.md"}) == ["r2", "r4", "s2"]
    assert ended(None, None, {"kb/d.md"}) == []
    assert ended(set(), None, set()) == ["r4", "s1", "s2"]


class _Owner(NamedTuple):
    team_live: bool
    last_user_id: str


@pytest.mark.parametrize(
    ("owner", "user"),
    [
        (_Owner(True, "u1"), "-"),  # a team row is live beside u1's
        # u1's row alone is live, or none is and the key's newest row is u1's
        (_Owner(False, "u1"), "u1"),
        (_Owner(False, ""), ""),  # the key holds no row
    ],
)
def test_edge_user(owner: _Owner, user: str) -> None:
    """Fails when a user's erasure could delete another writer's link to a live team
    decision, or miss the link to its own departed one."""
    assert rules.edge_user(owner) == user


def test_decode_link_warnings_skips_what_this_build_does_not_know() -> None:
    """Fails when a newer build's stored warning fails the read of a record."""
    text = json.dumps(
        [
            {"code": "bad_syntax", "key": "replaces", "declared": "x", "detail": "why"},
            {"code": "not_linked_yet", "key": "decisions", "declared": "decision:a"},
            {"code": "a_later_code", "key": "replaces", "declared": "y"},
            {"code": "unknown", "key": "a_later_key", "declared": "z"},
        ]
    )
    got = rules.decode_link_warnings(text)
    assert [(w.code, w.key) for w in got] == [
        ("bad_syntax", "replaces"),
        ("not_linked_yet", "decisions"),
    ]
    assert rules.decode_link_warnings("") == []
