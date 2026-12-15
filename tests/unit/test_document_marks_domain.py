"""Marks of stale sections, as pure functions: an episode's id, a part's life from its
open to its close, and the rows a mark is stored as.

A defect these fail on: a crash retry that writes a second episode, or a later opening
that reuses the first one's id; a close that leaves the mark open with no open part, or
one that closes a part another close already closed; a relocated section whose parts
keep their old keys; a `returned` part that demotes its section; a source mark whose
close writes no `closed` event; a mark that does not survive its row encoding."""

from __future__ import annotations

from dataclasses import replace
from datetime import datetime, timedelta
from typing import get_args

from server.knowledge.domain import marks
from server.knowledge.domain.marks import Close, Mark, PartChange
from server.knowledge.store import document_marks
from server.knowledge.store.document_marks import DocIdentity, DocRow

AT = datetime(2026, 11, 2, 9, 30)
ORG, NS, URI = "acme", "docs", "doc://billing.md"


def _change(key: str = "k1", *, state: str = "changed", commit: str = "c1", row_version: int = 7):
    return PartChange(
        key=key,
        kind="symbol",
        channel="inline",
        declared="src/billing.py#charge",
        state=state,  # type: ignore[arg-type]
        change_kind="body" if state == "changed" else "",
        commit=commit,
        author="ada",
        place=None,
        was=None,
        repo_id="r1",
        code_namespace="acme-billing",
        def_kind="leaf",
        row_version=row_version,
    )


def _raised(*changes: PartChange, mark: Mark | None = None, at: datetime = AT) -> Mark:
    out = marks.raise_parts(
        mark,
        list(changes),
        namespace=NS,
        source_uri=URI,
        cause="code",
        section_key="s1",
        section_path=("Guide", "Billing"),
        section_sha256="h1",
        at=at,
        mark_id=marks.episode_id(ORG, NS, URI, "s1", "code", marks.opened_by(changes[0])),
    )
    assert out is not None
    return out


def _close(how: str = "text_changed", *, at: datetime = AT + timedelta(hours=1)) -> Close:
    return Close(how=how, by="human:ada", by_kind="person", channel="", at=at)  # type: ignore[arg-type]


def test_a_retry_of_the_same_open_derives_the_same_episode_and_a_later_one_another() -> None:
    first = marks.opened_by(_change(row_version=7))
    assert marks.episode_id(ORG, NS, URI, "s1", "code", first) == marks.episode_id(
        ORG, NS, URI, "s1", "code", marks.opened_by(_change(row_version=7))
    )
    # the same code change read again from a newer row (a part reopened at the same
    # commit) is a new episode
    again = marks.opened_by(_change(row_version=8))
    assert marks.episode_id(ORG, NS, URI, "s1", "code", again) != marks.episode_id(
        ORG, NS, URI, "s1", "code", first
    )


def test_a_source_reopened_without_a_new_revision_gets_a_new_episode() -> None:
    source = replace(_change(commit=""), revision_now=3)
    first = marks.opened_by(source)
    assert first.endswith("@r3#7")
    later = marks.opened_by(replace(source, row_version=9))
    assert marks.episode_id(ORG, NS, URI, "s1", "source", first) != marks.episode_id(
        ORG, NS, URI, "s1", "source", later
    )


def test_the_opening_order_puts_the_oldest_commit_first_and_unranked_changes_last() -> None:
    newest, oldest, unranked = _change("b", commit="c2"), _change("c", commit="c1"), _change("a")
    rank = {"c2": 0, "c1": 1}
    assert marks.opening_order([newest, replace(unranked, commit=""), oldest], rank) == [
        oldest,
        newest,
        replace(unranked, commit=""),
    ]


def test_a_mark_opens_with_one_part_per_anchor_and_closes_with_its_last_part() -> None:
    m = _raised(_change("k1"), _change("k2", state="missing"))
    assert m.open and [p["key"] for p in marks.open_parts(m)] == ["k1", "k2"]
    assert m.repo_ids == ("r1",) and m.code_namespaces == ("acme-billing",)
    assert marks.worst_state(m) == "missing"
    half = marks.close_parts(m, {"k1"}, _close())
    assert half is not None and half.open and [p["key"] for p in marks.open_parts(half)] == ["k2"]
    done = marks.close_parts(half, {"k2"}, _close("section_removed"))
    assert done is not None and not done.open
    assert (done.closed_how, done.closed_by) == ("section_removed", "human:ada")
    assert done.repo_ids == ("r1",)  # every part's repository, once closed
    # a part already closed is not closed again
    assert marks.close_parts(done, {"k1"}, _close("anchor_changed")) is None


def test_format_only_is_kept_only_on_a_text_change() -> None:
    m = _raised(_change("k1"), _change("k2"))
    text = marks.close_parts(m, {"k1"}, replace(_close(), format_only=True))
    assert text is not None
    assert [p["format_only"] for p in text.parts] == [True, False]
    removed = marks.close_parts(m, {"k1"}, replace(_close("section_removed"), format_only=True))
    assert removed is not None and removed.parts[0]["format_only"] is False


def test_an_unchanged_change_writes_no_version_and_a_new_state_advances_the_part() -> None:
    m = _raised(_change("k1"))
    assert (
        marks.raise_parts(
            m,
            [_change("k1")],
            namespace=NS,
            source_uri=URI,
            cause="code",
            section_key="s1",
            section_path=("Guide", "Billing"),
            section_sha256="h1",
            at=AT,
            mark_id=m.mark_id,
        )
        is None
    )
    worse = _raised(_change("k1", state="missing", commit="c2"), mark=m)
    assert worse.mark_id == m.mark_id and marks.worst_state(worse) == "missing"
    assert (worse.first_commit, worse.latest_commit) == ("c1", "c2")


def test_a_part_whose_code_returned_stays_open_and_demotes_nothing() -> None:
    m = _raised(_change("k1"))
    back = _raised(_change("k1", state="returned", commit=""), mark=m)
    (part,) = marks.open_parts(back)
    assert part["returned_at"] is not None and marks.returned_only(back)
    assert not marks.demotes(back, body_marks={}) and marks.sorts_last(back, body_marks={})


def test_a_relocated_sections_open_parts_take_the_new_keys() -> None:
    m = _raised(_change("k1"), _change("k2"))
    closed = marks.close_parts(m, {"k2"}, _close())
    assert closed is not None
    moved = marks.rekeyed(closed, {"k1": "n1", "k2": "n2"})
    assert [p["key"] for p in moved.parts] == ["n1", "k2"]  # a closed part keeps its key


def test_a_restore_reopens_the_parts_the_delete_closed() -> None:
    m = _raised(_change("k1"), _change("k2"))
    fixed = marks.close_parts(m, {"k1"}, _close(at=AT + timedelta(hours=1)))
    assert fixed is not None
    gone = marks.close_parts(fixed, {"k2"}, _close("document_deleted", at=AT + timedelta(hours=2)))
    assert gone is not None and not gone.open
    back = marks.reopened(gone, at=AT + timedelta(hours=3))
    assert back.open and [p["key"] for p in marks.open_parts(back)] == ["k2"]
    assert (back.closed_at, back.closed_how) == (None, "")


def test_what_raises_a_part() -> None:
    base = {"tracks": True, "muted": False, "resolvable": True, "companion": False}
    assert marks.raises(kind="symbol", state="changed", **base)
    assert not marks.raises(kind="symbol", state="fresh", **base)
    assert not marks.raises(kind="symbol", state="changed", **{**base, "muted": True})
    # a frontmatter file anchor's per-section row raises only a change; its document
    # row raises the move
    assert marks.raises(kind="file", state="changed", **{**base, "companion": True})
    assert not marks.raises(kind="file", state="moved", **{**base, "companion": True})
    assert marks.raises(kind="glob", state="missing", **base)
    assert not marks.raises(kind="glob", state="changed", **base)


def test_a_signature_change_is_told_from_a_body_change() -> None:
    assert marks.change_kind("def f(a)", "def f(a, b)") == "signature"
    assert marks.change_kind("def f(a)", "def f(a)") == "body"
    assert marks.change_kind("", "def f(a)") == "body"  # an unprinted head says nothing


def test_who_closed_a_part() -> None:
    assert marks.actor_kind("worker:code-doc-anchors") == "worker"
    assert marks.closer_of("worker:code-repo-documents", "worker") == "mirror"
    assert marks.closer_of("human:ada", "cli") == "person"
    assert marks.closer_of("svc:pipeline", "mcp") == "agent"
    # A person through the CLI without a terminal is counted with agents.
    assert marks.closer_of("human:ada", "cli_unattended") == "agent"


def test_a_mark_survives_its_rows() -> None:
    m = _raised(_change("k1"), _change("k2", state="missing"))
    m = marks.close_parts(m, {"k1"}, _close()) or m
    whose = DocRow(ORG, DocIdentity("agent-1", "ada", "-"), "human:ada", {}, 123)
    episode = document_marks.mark_row(m, whose)
    open_row = document_marks.open_row(m, whose)
    for row in (episode, open_row):
        back = document_marks.mark_of(row)
        assert back.parts == m.parts and back.mark_id == m.mark_id
        assert (back.open, back.version) == (True, 123)
    assert episode["worst_state"] == "missing" and episode["demotes"] == 1
    assert open_row["tombstoned_at"] is None
    assert (open_row["user_id"], open_row["agent"]) == ("ada", "agent-1")


def test_a_new_episode_writes_its_opened_and_part_events() -> None:
    m = _raised(_change("k1"))
    opened = document_marks.event_rows(
        None, m, org=ORG, identity=DocIdentity("-", "ada", "-"), actor="human:ada"
    )
    assert [(e["event"], e["repo_id"]) for e in opened] == [("opened", "r1")]
    done = marks.close_parts(m, {"k1"}, _close())
    assert done is not None
    closed = document_marks.event_rows(
        m, done, org=ORG, identity=DocIdentity("-", "ada", "-"), actor="human:ada"
    )
    assert sorted(e["event"] for e in closed) == ["closed", "part_closed"]
    (part,) = [e for e in closed if e["event"] == "part_closed"]
    assert (part["how"], part["closer"], part["state"]) == ("text_changed", "person", "changed")


def test_a_source_mark_writes_its_opened_and_closed_events_under_no_repository() -> None:
    change = replace(
        _change(state="revised", commit=""), repo_id="", code_namespace="", revision_now=3
    )
    m = marks.raise_parts(
        None,
        [change],
        namespace=NS,
        source_uri=URI,
        cause="source",
        section_key="s1",
        section_path=("Guide",),
        section_sha256="h1",
        at=AT,
        mark_id="m-source",
    )
    assert m is not None
    who = DocIdentity("-", "ada", "-")
    opened = document_marks.event_rows(None, m, org=ORG, identity=who, actor="human:ada")
    assert [(e["event"], e["repo_id"]) for e in opened] == [("opened", "")]
    done = marks.close_parts(m, {"k1"}, _close())
    assert done is not None
    closed = document_marks.event_rows(m, done, org=ORG, identity=who, actor="human:ada")
    assert sorted((e["event"], e["repo_id"]) for e in closed) == [
        ("closed", ""),
        ("part_closed", ""),
    ]


def test_a_close_through_the_cli_without_a_terminal_is_stored_as_an_agents() -> None:
    """The event keeps no channel, so the closer it stores is the only record that
    nobody may have read what a person's unattended confirm closed."""
    m = _raised(_change("k1"))
    done = marks.close_parts(m, {"k1"}, replace(_close("confirmed"), channel="cli_unattended"))
    assert done is not None
    closed = document_marks.event_rows(
        m, done, org=ORG, identity=DocIdentity("-", "ada", "-"), actor="human:ada"
    )
    (part,) = [e for e in closed if e["event"] == "part_closed"]
    assert (part["how"], part["closer"]) == ("confirmed", "agent")


# The encoding of `_change("k1")`'s part as the build before the decision cause wrote it.
_CODE_PART_JSON = (
    '[{"anchored_commit":"","change_kind":"body","channel":"inline",'
    '"code_namespace":"acme-billing","declared":"src/billing.py#charge","declared_in":"",'
    '"def_kind":"leaf","first_commit":"c1","key":"k1","kind":"symbol","latest_author":"ada",'
    '"latest_commit":"c1","opened_at":"2026-11-02T09:30:00.000+00:00","repo_id":"r1",'
    '"state":"changed"}]'
)
ADDRESS_A, ADDRESS_B, ADDRESS_C = (f"team-arch/decision:{c * 16}" for c in ("a", "b", "c"))


def _decision(key: str = ADDRESS_A, *, state: str = "revised", successor: str = "") -> PartChange:
    return PartChange(
        key=key,
        kind="decision",
        channel="frontmatter",
        declared="",
        state=state,  # type: ignore[arg-type]
        change_kind="superseded" if successor else "outcome_recorded",
        commit="",
        author="",
        place=None,
        was=None,
        revision_used=3,
        revision_now=4,
        successor=successor,
        worked=None if successor else False,
        changed_at="2026-11-02T09:00:00.000+00:00",
    )


def _decision_mark(*changes: PartChange) -> Mark:
    out = marks.raise_parts(
        None,
        list(changes),
        namespace=NS,
        source_uri=URI,
        cause="decision",
        section_key="",
        section_path=(),
        section_sha256="",
        at=AT,
        mark_id="m-decision",
    )
    assert out is not None
    return out


def test_decision_parts_round_trip_and_code_parts_encode_as_before() -> None:
    """Fails when the decision fields change how a code part is stored, which a build
    before them would read back differently."""
    assert marks.encode_parts(_raised(_change("k1")).parts) == _CODE_PART_JSON
    m = _decision_mark(_decision(), _decision(ADDRESS_B, state="deleted", successor=ADDRESS_C))
    back = marks.decode_parts(marks.encode_parts(m.parts))
    assert back == m.parts
    assert [(p["successor"], p["worked"], p["changed_at"]) for p in back] == [
        ("", False, "2026-11-02T09:00:00.000+00:00"),
        (ADDRESS_C, None, "2026-11-02T09:00:00.000+00:00"),
    ]


def test_worst_state_of_a_decision_mark() -> None:
    m = _decision_mark(_decision(), _decision(ADDRESS_B, state="deleted", successor=ADDRESS_C))
    assert marks.worst_state(m) == "deleted"


def test_close_order_names_every_close_how() -> None:
    assert set(marks.CLOSE_ORDER) == set(get_args(marks.CloseHow))
    assert len(marks.CLOSE_ORDER) == len(set(marks.CLOSE_ORDER))


def test_scrub_addresses() -> None:
    """Fails when an erased decision's address survives in a part's key or successor, or
    when two scrubbed parts of one mark share a key."""
    m = _decision_mark(
        _decision(ADDRESS_A),
        _decision(ADDRESS_B, state="deleted", successor=ADDRESS_A),
        _decision(ADDRESS_C),
    )
    m = marks.close_parts(m, {ADDRESS_B}, _close("confirmed")) or m
    out = marks.scrub_addresses(m, {ADDRESS_A})
    a, b, c = out.parts
    assert (a["key"], a["closed_at"]) == ("erased:0", None)
    assert (b["key"], b["successor"]) == (ADDRESS_B, "")
    assert c == m.parts[2]
    assert len({p["key"] for p in out.parts}) == 3
    assert marks.scrub_addresses(m, {"other/decision:" + "d" * 16}) is m
