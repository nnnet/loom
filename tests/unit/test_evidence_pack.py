from dataclasses import replace

from server.memory.domain.evidence_pack import EvidenceItem, cut_to_fit, pack_evidence


def test_pack_evidence_dedupes_citations_and_groups_sources() -> None:
    packed = pack_evidence(
        [
            EvidenceItem("memory:ns/a", "first", source="fact", group="g1", score=0.9),
            EvidenceItem("memory:ns/a", "duplicate", source="fact", group="g1", score=0.8),
            EvidenceItem("chunk:s1:0", "raw", source="chunk", group="g2", score=0.7),
        ],
        char_budget=1000,
    )

    assert packed.citations == ["memory:ns/a", "chunk:s1:0"]
    assert packed.groups == ["g1", "g2"]
    assert "duplicate" not in packed.rendered


def test_pack_evidence_enforces_budget() -> None:
    packed = pack_evidence(
        [
            EvidenceItem("a", "x" * 80, score=1.0),
            EvidenceItem("b", "y" * 80, score=0.9),
        ],
        char_budget=90,
    )

    assert packed.source_count == 0 or packed.source_count == 1
    assert packed.truncated is True
    assert len(packed.rendered) <= 90


def test_pack_evidence_measures_a_line_as_its_section_stores_it() -> None:
    # The section escapes `<` and `>` when it stores the list, in a label as in a text.
    item = EvidenceItem("memory:ns/map<k>", "a<b", score=1.0)
    line = "- [memory:ns/map<k>] a<b"
    stored = len(line) + 3 * 3
    assert pack_evidence([item], char_budget=stored - 1).rendered == ""
    packed = pack_evidence([item, EvidenceItem("b", "y", score=0.9)], char_budget=stored)
    assert (packed.rendered, packed.truncated) == (line, True)


def test_pack_evidence_limits_each_group_before_overflow() -> None:
    packed = pack_evidence(
        [
            EvidenceItem("a1", "a1", group="a", score=1.0),
            EvidenceItem("a2", "a2", group="a", score=0.9),
            EvidenceItem("b1", "b1", group="b", score=0.8),
        ],
        char_budget=1000,
        max_per_group=1,
    )

    first_b = packed.rendered.find("[b1")
    second_a = packed.rendered.find("[a2")
    assert first_b != -1 and second_a != -1
    assert first_b < second_a


def test_a_line_left_out_takes_its_sentence_with_it() -> None:
    """Room for what was compared is taken with the line it is about: a list that leaves
    its only unlinked line out has the whole budget for its other lines."""
    plain = [
        EvidenceItem(citation=f"memory:ns/{key}", text=key * 40, score=score)
        for key, score in (("a", 3.0), ("b", 2.0))
    ]
    past = EvidenceItem(citation="memory:ns/c", text="c" * 40, score=1.0, code_state="unlinked")
    both = pack_evidence(plain, char_budget=10_000).rendered
    packed = pack_evidence([*plain, past], char_budget=len(both))
    assert packed.rendered == both and packed.truncated
    # with room for the line and its sentence the list opens with it
    whole = pack_evidence([*plain, past], char_budget=10_000).rendered.splitlines()
    assert whole[0] == "Loom shows no code comparison for memories marked unlinked."
    assert len(whole) == 4


def test_a_line_names_the_day_it_is_given_under_the_label_of_that_day() -> None:
    """A search hit's line says when the text it serves was written, a line read from a
    memory's row when the memory was first written; a line with no code state says neither."""
    hit = EvidenceItem("memory:ns/a", "a", code_state="moved", code_written="2026-04-01T08:00:00")
    row = EvidenceItem(
        "memory:ns/b", "b", code_state="changed@c0ffee", code_first_written="2026-03-02T10:00:00"
    )
    plain = EvidenceItem("memory:ns/c", "c", code_first_written="2026-03-02T10:00:00")
    assert pack_evidence([hit, row, plain], char_budget=10_000).rendered.splitlines()[1:] == [
        "- [memory:ns/a code_state=moved written=2026-04-01] a",
        "- [memory:ns/b code_state=changed@c0ffee first_written=2026-03-02] b",
        "- [memory:ns/c] c",
    ]


_LINK = {"code_rev": "ba5e" * 10, "code_written": "2026-04-01T08:00:00"}


def test_a_line_carries_only_the_labels_a_reader_acts_on() -> None:
    """A plain fact names no source and a fresh link no state, commit or day, and the list
    then opens with no sentence about them. Any other source, a writer, and a link that
    is not fresh are on the line in full."""
    fresh = EvidenceItem("memory:ns/a", "a", code_state="fresh", score=3.0, **_LINK)
    assert pack_evidence([fresh], char_budget=10_000).rendered == "- [memory:ns/a] a"
    theirs = EvidenceItem("memory:ns/b", "b", author=" by=human:bob", score=2.0)
    chunk = EvidenceItem("memory:ns/c#s1", "c", source="chunk", score=1.0)
    assert pack_evidence([fresh, theirs, chunk], char_budget=10_000).rendered.splitlines() == [
        "- [memory:ns/a] a",
        "- [memory:ns/b by=human:bob] b",
        "- [memory:ns/c#s1 source=chunk] c",
    ]
    for state, label in (
        ("changed@c0ffee", "changed@c0ffee"),
        ("moved", "moved"),
        ("missing@c0ffee", "missing@c0ffee"),
        ("unresolved", "unresolved"),
    ):
        stale = EvidenceItem("memory:ns/d", "d", code_state=state, **_LINK)
        assert pack_evidence([fresh, stale], char_budget=10_000).rendered.splitlines() == [
            "code_state and rev describe the repository as indexed, not your checkout.",
            "- [memory:ns/a] a",
            f"- [memory:ns/d code_state={label} rev=ba5eba5eba5e written=2026-04-01] d",
        ]


def test_cut_to_fit_gives_every_item_a_line_inside_the_budget() -> None:
    """Fails when a line longer than the budget hides the lines after it, when the lines
    and the sentence the list opens with are longer than the budget, when a short line's
    unused share is lost, when a share too small for the call's mark has no line, or when
    an item whose label fills its share keeps one."""
    long = EvidenceItem("memory:ns/long", "word " * 200, score=0.9, code_state="moved")
    short = EvidenceItem("memory:ns/short", "A short line.", score=0.8)

    fitted = cut_to_fit([long, short], ["memory.get(long)", "memory.get(short)"], char_budget=600)
    packed = pack_evidence(fitted, char_budget=600)
    opening, first, second = packed.rendered.splitlines()
    assert opening == "code_state and rev describe the repository as indexed, not your checkout."
    assert first.startswith("- [memory:ns/long code_state=moved] word word ")
    assert first.endswith(" word [cut here: memory.get(long) reads the whole record]")
    assert second == "- [memory:ns/short] A short line."
    assert fitted[1] == short and packed.truncated is False
    assert len(packed.rendered) == 600

    # No call reads the whole record: the cut line ends with the bare mark.
    bare = pack_evidence(cut_to_fit([long, short], ["", ""], char_budget=600), char_budget=600)
    assert bare.rendered.splitlines()[1].endswith(" word [cut here]")
    assert len(bare.rendered) == 599  # the cut fell after a space, which is given up

    # Lines that fit are the items as given, without the space a text ends with.
    whole = replace(long, text=long.text.rstrip())
    assert cut_to_fit([long, short], ["", ""], char_budget=4000) == [whole, short]

    # A share that holds no text beside the label and the call's mark: the bare mark.
    other = EvidenceItem("memory:ns/other", "term " * 200, score=0.8, code_state="moved")
    calls = ["memory.get(long)", "memory.get(other)"]
    tight = pack_evidence(cut_to_fit([long, other], calls, char_budget=200), char_budget=200)
    assert tight.rendered.splitlines()[1:] == [
        "- [memory:ns/long code_state=moved] word word word [cut here]",
        "- [memory:ns/other code_state=moved] term term term [cut here]",
    ]
    assert len(tight.rendered) <= 200 and tight.truncated is False

    # A share the label fills with the bare mark: the item is left out.
    none = cut_to_fit([long, other], calls, char_budget=160)
    assert [item.text for item in none] == ["", ""]
    assert pack_evidence(none, char_budget=160).rendered == ""


def test_cut_to_fit_shares_the_budget_by_the_stored_line() -> None:
    """Fails when a label or a text that holds `<` or `>` is shared its room as written:
    its stored line passes its share, and the line after it is left out whole."""
    for first in (
        EvidenceItem("memory:ns/map<k>", "x" * 900, score=0.9, author=" by=a<b>"),
        EvidenceItem("memory:ns/long", "<" * 900, score=0.9),
    ):
        second = EvidenceItem("memory:ns/other", "y" * 900, score=0.8)
        fitted = cut_to_fit([first, second], ["", ""], char_budget=1200)
        packed = pack_evidence(fitted, char_budget=1200)
        assert packed.citations == [first.citation, "memory:ns/other"]
        assert packed.truncated is False
        stored = packed.rendered.replace("<", "&lt;").replace(">", "&gt;")
        assert 1200 - 4 < len(stored) <= 1200
        assert all(line.endswith(" [cut here]") for line in packed.rendered.splitlines())


def test_cut_to_fit_measures_a_text_as_its_line_prints_it() -> None:
    """Fails when the space a text ends with is counted as cut from its line: a final
    line break prints nothing, so the line stays longer than its share and the item
    after it is left out. Fails too when a text that fits without that space is cut, or
    keeps a share for it that a longer line could use."""
    short = EvidenceItem("memory:ns/short", "A short line.", score=0.8)
    for end in ("\n", "\r\n", "\r\n\r\n", "\n\n\n", " \t\n "):
        long = EvidenceItem("memory:ns/long", "x" * 900 + end, score=0.9)
        for call, mark in (
            ("", "[cut here]"),
            ("g(long)", "[cut here: g(long) reads the whole record]"),
        ):
            fitted = cut_to_fit([long, short], [call, ""], char_budget=600)
            packed = pack_evidence(fitted, char_budget=600)
            first, second = packed.rendered.splitlines()
            assert first.startswith("- [memory:ns/long] xxx") and first.endswith(f"x {mark}")
            assert second == "- [memory:ns/short] A short line."
            assert len(packed.rendered) == 600 and packed.truncated is False

    # A cut that falls among the line breaks inside a text ends at the text before them.
    inside = EvidenceItem("memory:ns/long", "x" * 481 + "\r\n" * 40 + "y" * 900, score=0.9)
    packed = pack_evidence(cut_to_fit([inside, short], ["", ""], char_budget=600), char_budget=600)
    assert packed.rendered.splitlines() == [
        f"- [memory:ns/long] {'x' * 481} [cut here]",
        "- [memory:ns/short] A short line.",
    ]

    # Only the space at its end is over the share: the text is whole, with no mark.
    spaced = EvidenceItem("memory:ns/long", "x" * 540 + "\n" * 5, score=0.9)
    packed = pack_evidence(
        cut_to_fit([spaced, short], ["g(long)", ""], char_budget=600), char_budget=600
    )
    assert packed.rendered.splitlines() == [
        f"- [memory:ns/long] {'x' * 540}",
        "- [memory:ns/short] A short line.",
    ]

    # The space a short text ends with has no share: the longer line is cut to the rest.
    ended = EvidenceItem("memory:ns/long", "a" * 250 + "\n" * 20, score=0.9)
    other = EvidenceItem("memory:ns/other", "b" * 900, score=0.8)
    packed = pack_evidence(cut_to_fit([ended, other], ["", ""], char_budget=600), char_budget=600)
    assert packed.rendered.splitlines() == [
        f"- [memory:ns/long] {'a' * 250}",
        f"- [memory:ns/other] {'b' * 299} [cut here]",
    ]
    assert len(packed.rendered) == 600


_SAID = "(undecided, said=assistant)"


def _labelled(
    citation: str, text: str, score: float = 1.0, author: str = "", **kw: str
) -> EvidenceItem:
    return EvidenceItem(
        citation=citation, text=text, served_label=_SAID, score=score, author=author, **kw
    )


def test_label_prints_before_the_text_under_one_legend() -> None:
    from server.memory.domain import served_label

    items = [
        _labelled("memory:app/a", "Run pytest", temporal_anchor="2026-12-09"),
        _labelled("memory:app/b", "Pin versions", score=0.5),
        EvidenceItem(citation="memory:app/c", text="plain", score=0.1),
    ]
    out = pack_evidence(items, char_budget=4000)
    lines = out.rendered.splitlines()
    assert lines[0] == served_label.legend([_SAID])
    assert lines[1] == f"- [memory:app/a date=2026-12-09] {_SAID} Run pytest"
    assert lines[3] == "- [memory:app/c] plain"
    assert sum(served_label.SAID_PART in line for line in lines) == 1
    # a line that names its writer adds the writer clause
    by = pack_evidence([_labelled("memory:app/a", "x", author=" by=dana")], char_budget=4000)
    assert served_label.WRITER_CLAUSE in by.rendered.splitlines()[0]
    assert served_label.WRITER_CLAUSE not in out.rendered


def test_legend_counted_in_the_budget() -> None:
    item = _labelled("memory:app/a", "Run pytest")
    whole = pack_evidence([item], char_budget=4000).rendered
    assert pack_evidence([item], char_budget=len(whole)).rendered == whole
    assert pack_evidence([item], char_budget=len(whole) - 1).rendered == ""


def test_label_survives_cut() -> None:
    long = _labelled("memory:app/a", "word " * 300)
    fitted = cut_to_fit([long], [""], char_budget=400)
    out = pack_evidence(fitted, char_budget=400).rendered
    assert f"] {_SAID} word" in out and len(out) <= 400


_TURNS = " speaker=Ben,Ana at=14:12Z offset=12:34 link=https://zoom.us/rec/share/xyz"


def _meeting(text: str) -> EvidenceItem:
    return EvidenceItem(
        citation="knowledge:team/https://api.zoom.us/v2/meetings/abc/recordings#00:00",
        text=text,
        source="knowledge",
        temporal_anchor="2026-11-03T14:12:05+00:00",
        discussion_labels=_TURNS,
    )


def test_a_meeting_line_names_its_turns_after_its_day() -> None:
    """Fails when a line cited from a meeting leaves out who said it and where, or prints
    those labels outside the bracket or without the legend that explains them."""
    from server.memory.domain import served_label

    lines = pack_evidence([_meeting("Ben: Drop the Redis session cache")], char_budget=4000)
    first, line = lines.rendered.splitlines()
    assert first == served_label.legend([_TURNS])
    assert line == (
        "- [knowledge:team/https://api.zoom.us/v2/meetings/abc/recordings#00:00 source=knowledge"
        f" date=2026-11-03{_TURNS}] Ben: Drop the Redis session cache"
    )
    # a line with the time and offset of a turn no one is named for explains those two
    unnamed = replace(_meeting("x"), discussion_labels=" at=14:12Z offset=12:34")
    opening = pack_evidence([unnamed], char_budget=4000).rendered.splitlines()[0]
    assert opening == f"{served_label.AT_PART}; {served_label.OFFSET_PART}."


def test_a_cut_meeting_line_keeps_its_turn_labels() -> None:
    fitted = cut_to_fit([_meeting("Ben: " + "word " * 300)], [""], char_budget=600)
    out = pack_evidence(fitted, char_budget=600).rendered
    assert f"{_TURNS}] Ben: word" in out and len(out) <= 600
