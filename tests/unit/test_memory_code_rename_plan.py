"""The edits that bring a memory's text up to a rename its link followed: which
spellings are edited, which withhold the whole memory and why, what the listing
namespace.validate reads returns, which memories the link pass revises itself, and
what it keeps of a link whose code changed."""

from __future__ import annotations

import json
from collections import defaultdict
from types import SimpleNamespace
from typing import Any

import pytest
from fastapi import HTTPException

from server.code.domain.anchor import Definition
from server.core.errors import BackendUnavailableError, ModelCallRefused, PreconditionFailedError
from server.core.hashing import served_content_sha256
from server.core.pg_lease import PublicationPending
from server.llm import customer
from server.memory.api.models_crud import MemoryUpdateByIdOutput
from server.memory.app import code_link_pass, code_link_reads, code_renames, update
from server.memory.app import provenance as app_provenance
from server.memory.domain.code_rename import REASONS, Plan, plan, revised, written_as
from server.memory.store import key_write_lock
from server.workers import pass_context

RULES = "rules-1"
PATH = "src/io/reader.py"
OLD = "src.io.reader::Reader::read_rows"
NEW = "src.io.reader::Reader::fetch_rows"


def _d(path: str, qn: str) -> Definition:
    return Definition(path=path, qualified_name=qn, name=qn.replace("::", ".").split(".")[-1])


def _link(path: str, qn: str, *, was: tuple[str, str] | None = None, **fields: Any) -> dict:
    """A link at (path, qn), written against `was`: `moved` when that is elsewhere."""
    was_path, was_name = was or (path, qn)
    row = {
        "path": path,
        "qualified_name": qn,
        "state": "moved" if (was_path, was_name) != (path, qn) else "fresh",
        "complete": 1,
        "carried": 0,
        "body_hash": "h1",
        "checked_hash": "h1",
        "fingerprint_version": RULES,
        "anchored_commit": "c0",
        "anchored_path": was_path,
        "anchored_name": was_name,
        "baseline_commit": "",
        "changed_since": "",
        "former": [],
        "code_namespace": "code",
        "suggestion": "",
        "judged_hash": "",
        "policy_due": 0,
        "version": 7,
    }
    return row | fields


RENAMED = _link(PATH, NEW, was=(PATH, OLD))


def _plan(
    text: Any,
    *,
    links: list[dict] | None = None,
    defs: list[Definition] | None = None,
    gone: tuple[str, ...] = (),
    **memory: Any,
) -> Plan:
    by_name: dict[str, list[Definition]] = defaultdict(list)
    for d in [_d(PATH, NEW)] if defs is None else defs:
        by_name[d.name].append(d)
    keeps_links = bool(memory.pop("keeps_links", False))
    return plan(
        text,
        memory,
        [RENAMED] if links is None else links,
        by_name,
        gone=gone,
        rules=RULES,
        keeps_links=keeps_links,
    )


def _revised(text: str, **kw: Any) -> str:
    """`text` with its planned edits applied; the plan offers some."""
    planned = _plan(text, **kw)
    assert planned.reason == "" and planned.edits, planned
    return revised(text, planned.edits)


@pytest.mark.parametrize(
    ("text", "want"),
    [
        ("`read_rows` retries twice.", "`fetch_rows` retries twice."),
        ("`read_rows()` retries twice.", "`fetch_rows()` retries twice."),
        ("`Reader.read_rows` retries.", "`Reader.fetch_rows` retries."),
        ("`Reader::read_rows` retries.", "`Reader::fetch_rows` retries."),
        ("Reader::read_rows retries.", "Reader::fetch_rows retries."),
        ("Reader.read_rows() retries.", "Reader.fetch_rows() retries."),
        ("Call read_rows() once.", "Call fetch_rows() once."),
        (
            "`src.io.reader.Reader.read_rows` retries.",
            "`src.io.reader.Reader.fetch_rows` retries.",
        ),
        (
            "`read_rows` retries; so does Reader.read_rows().",
            "`fetch_rows` retries; so does Reader.fetch_rows().",
        ),
    ],
)
def test_every_explicit_spelling_is_edited_at_its_own_depth_and_separator(
    text: str, want: str
) -> None:
    planned = _plan(text)
    assert revised(text, planned.edits) == want
    assert planned.sha256 == served_content_sha256(text)
    for e in planned.edits:
        assert text[e.start : e.end] == e.old


def test_text_outside_the_edits_is_byte_identical() -> None:
    text = "Ünïcode — get_read_rows_fast and read_rowsx stay;\n\t`read_rows` goes.\r\n"
    planned = _plan(text)
    (edit,) = planned.edits
    assert (edit.old, edit.new) == ("read_rows", "fetch_rows")
    assert text[: edit.start] + edit.new + text[edit.end :] == revised(text, planned.edits)
    assert revised(text, planned.edits) == text.replace("`read_rows`", "`fetch_rows`")


def test_an_edit_is_positioned_in_unicode_code_points() -> None:
    """A character outside the Basic Multilingual Plane before the edit is one position,
    not the two UTF-16 units or four bytes it takes elsewhere."""
    text = "\U0001f680 `read_rows` retries."
    (edit,) = _plan(text).edits
    assert (edit.start, edit.end, edit.old) == (3, 12, "read_rows")
    assert text[edit.start : edit.end] == edit.old
    utf16 = text.encode("utf-16-le")
    assert utf16[2 * edit.start : 2 * edit.end].decode("utf-16-le") == "`read_row"
    assert revised(text, [edit]) == "\U0001f680 `fetch_rows` retries."


def test_planning_the_revised_text_again_offers_no_edit() -> None:
    text = "`Reader.read_rows` retries; `read_rows` backs off."
    after = _revised(text)
    # with the links not yet made again, and once the link pass has made them from it
    assert _plan(after).edits == ()
    assert _plan(after, links=[_link(PATH, NEW)]) == Plan(reason="no_code_token")


@pytest.mark.parametrize(
    ("text", "reason"),
    [
        # a word of the prose, which the link pass reads inside the memory's files
        ("read_rows retries twice.", "prose_occurrence"),
        ("`read_rows` retries; read_rows backs off.", "prose_occurrence"),
        ("pass --read_rows to `read_rows`", "prose_occurrence"),
        ("read_rows.py holds `read_rows`", "prose_occurrence"),
        # quoted code
        ("see https://example.org/api/read_rows for `read_rows`", "quoted_or_literal"),
        ('the "read_rows" key feeds `read_rows`', "quoted_or_literal"),
        ("```\nread_rows(conn)\n```\n`read_rows` is hot", "quoted_or_literal"),
        ("`rows = read_rows(conn)` then `read_rows`", "quoted_or_literal"),
        # written as code through something the index does not define
        ("`read_rows` retries; call cfg.read_rows() once.", "old_name_remains"),
        ("`Reader.read_rows` retries; wrap `conn.read_rows()` in a try.", "old_name_remains"),
        # the sentence is about the name, or about a point in time
        ("We should rename `read_rows` to something shorter.", "about_naming"),
        ("`read_rows`, formerly the slow path, retries.", "about_naming"),
        ("`read_rows` was called from the loader.", "about_naming"),
        ("`read_rows` is a bad name for this.", "about_naming"),
        ("Never name a helper `read_rows`: it collides with the fixture.", "about_naming"),
        ("The loader names it `read_rows`.", "about_naming"),
        ("The naming of `read_rows` follows the loader.", "about_naming"),
        ("The helper is called `read_rows`.", "about_naming"),
        ("`read_rows` is an alias of the loader.", "about_naming"),
        # a wrapped line and a one-letter abbreviation do not end the sentence
        ("The loader was formerly named\n`read_rows`.", "about_naming"),
        ("It was renamed, e.g. `read_rows` retries.", "about_naming"),
        ("`read_rows` regressed in a1b2c3d4e5.", "dated_claim"),
        ("`read_rows` retries since v2.3.", "dated_claim"),
        ("`read_rows` retries, see #1234.", "dated_claim"),
        ("In March `read_rows` retried twice.", "dated_claim"),
        ("In May `read_rows` retried twice.", "dated_claim"),
        # the new name is there already
        ("`read_rows` calls `fetch_rows`.", "new_name_present"),
        ("`read_rows` and the fetch_rows helper.", "new_name_present"),
        # written through its receiver, with no file that says whose
        ("`self.read_rows()` leaks.", "receiver_form"),
    ],
)
def test_a_spelling_or_sentence_that_cannot_be_swapped_withholds_the_memory(
    text: str, reason: str
) -> None:
    assert _plan(text) == Plan(reason=reason)


def test_a_cue_in_another_sentence_does_not_withhold() -> None:
    for text in (
        "The loader was renamed in 2019. `read_rows` retries twice.\nSee #12 for the loader.",
        # a blank line and a list item end a sentence that has no full stop
        "The loader was renamed\n\n`read_rows` retries twice",
        "The loader was renamed\r\n\r\n`read_rows` retries twice",
        "- the loader was renamed\n- `read_rows` retries twice\n3. see #12",
    ):
        assert _revised(text) == text.replace("read_rows", "fetch_rows")


def test_a_longer_word_that_holds_a_cue_or_a_call_of_the_code_does_not_withhold() -> None:
    for text in (
        "`read_rows` reads the filename, the hostname and the namespace.",
        "The worker calls `read_rows` twice.",
        "`read_rows` may retry twice.",
        "May `read_rows` retry twice?",
    ):
        assert _revised(text) == text.replace("read_rows", "fetch_rows")


def test_a_cue_inside_the_edited_name_itself_does_not_withhold() -> None:
    was, now = "src/v2/reader2019.py", "src/v2/read2019.py"
    link = _link(now, "", was=(was, ""))
    text = "`src/v2/reader2019.py` holds the retry loop."
    planned = _plan(text, links=[link], defs=[], gone=(was,), files=["read2019.py"])
    assert revised(text, planned.edits) == "`src/v2/read2019.py` holds the retry loop."


def test_a_cue_inside_a_name_the_edit_leaves_does_not_withhold() -> None:
    """A file moved under `src/`: the dotted name still holds, the path is edited, and
    the module called `legacy` in that name is no word about naming."""
    was, now = "_pytest/mark/legacy.py", "src/_pytest/mark/legacy.py"
    link = _link(
        now, "src._pytest.mark.legacy::matchkeyword", was=(was, "_pytest.mark.legacy::matchkeyword")
    )
    kw: dict[str, Any] = {"links": [link], "defs": [_d(now, link["qualified_name"])]}
    text = "`_pytest.mark.legacy.matchkeyword` in `_pytest/mark/legacy.py` keeps its order."
    assert _revised(text, gone=(was,), files=[was], **kw) == text.replace(was, now)
    # the word in the prose of the sentence still marks it
    text = "The legacy matcher `_pytest.mark.legacy.matchkeyword` is in `_pytest/mark/legacy.py`."
    assert _plan(text, gone=(was,), files=[was], **kw).reason == "about_naming"


# a file renamed with its class, the old one kept or gone: where the link is
READ_WAS, READ_NOW = "src/io/reader.py", "src/io/read.py"
READ = _link(READ_NOW, "src.io.read::Reader::get", was=(READ_WAS, "src.io.reader::Reader::get"))
READ_DEFS = [_d(READ_NOW, "src.io.read::Reader::get")]
FLAGS = "src/io/flags.py"


@pytest.mark.parametrize(
    ("text", "bearer", "reason"),
    [
        ("Since `abc1234`, `Reader.get` in `src/io/reader.py` retries.", "abc1234", "dated_claim"),
        ("As of `v2`, `Reader.get` in `src/io/reader.py` retries twice.", "v2", "dated_claim"),
        ("`Reader.get` in `src/io/reader.py` is `deprecated`.", "deprecated", "about_naming"),
        (
            "The `name` of `Reader.get` in `src/io/reader.py` is fixed.",
            "Flags::name",
            "about_naming",
        ),
    ],
)
def test_a_backticked_word_is_a_cue_like_any_other_whatever_the_trunk_defines(
    text: str, bearer: str, reason: str
) -> None:
    """A commit hash, a version tag or a word in backticks is an identifier by its
    shape only: beside an edit it marks the sentence as the same word of the prose
    does. So does a word some definition on the trunk bears: `name`, `before` and
    `deprecated` are common names of code."""
    kw: dict[str, Any] = {"links": [READ], "files": [READ_WAS], "keeps_links": True}
    assert _plan(text, defs=READ_DEFS, gone=(READ_WAS,), **kw).reason == reason
    # the file is still there: a word the index has no definition for may name code of it
    assert _plan(text, defs=READ_DEFS, **kw).reason == "old_name_remains"
    # a definition of another file bears the word: the path is edited, the word marks
    named = [*READ_DEFS, _d(FLAGS, f"src.io.flags::{bearer}")]
    for gone in ((READ_WAS,), ()):
        assert _plan(text, defs=named, gone=gone, **kw).reason == reason, gone


def test_a_dotted_name_hides_a_cue_only_where_it_names_a_definition() -> None:
    kw: dict[str, Any] = {"links": [READ], "files": [READ_WAS], "keeps_links": True}
    gone = (READ_WAS,)
    # `v2.x` has the shape of a dotted name, and a definition called `x` does not make it one
    text = "As of `v2.x`, `Reader.get` in `src/io/reader.py` retries."
    for defs in (READ_DEFS, [*READ_DEFS, _d(FLAGS, "src.io.flags::x")]):
        assert _plan(text, defs=defs, gone=gone, **kw).reason == "dated_claim"
    # the method `Flags.name` is part of a name, as the module `legacy` of `pkg.legacy.match`
    text = "`Reader.get` in `src/io/reader.py` reads `Flags.name` first."
    named = [*READ_DEFS, _d(FLAGS, "src.io.flags::Flags::name")]
    for left in (gone, ()):
        assert _revised(text, defs=named, gone=left, **kw) == text.replace(READ_WAS, READ_NOW)
    # the trunk has no such method: the word is read as the prose is
    assert _plan(text, defs=READ_DEFS, gone=gone, **kw).reason == "about_naming"


def test_a_plain_word_or_a_part_of_a_longer_name_is_not_an_occurrence() -> None:
    # `close` renamed: the prose word stays and withholds; a longer name is another name
    link = _link(PATH, "src.io.reader::Reader::shut", was=(PATH, "src.io.reader::Reader::close"))
    defs = [_d(PATH, "src.io.reader::Reader::shut")]
    assert _plan("`close` runs when files close.", links=[link], defs=defs).reason == (
        "old_name_remains"
    )
    text = "`close` runs; close_all and unclose do not."
    assert _revised(text, links=[link], defs=defs) == "`shut` runs; close_all and unclose do not."


def test_a_receiver_form_is_edited_when_the_files_name_its_file() -> None:
    assert _revised("`self.read_rows()` leaks.", files=[PATH]) == "`self.fetch_rows()` leaks."
    assert _revised("cls.read_rows() leaks.", files=["reader.py"]) == "cls.fetch_rows() leaks."


def test_an_old_name_another_definition_still_bears_withholds() -> None:
    homonym = _d("src/io/writer.py", "src.io.writer::Writer::read_rows")
    defs = [_d(PATH, NEW), homonym]
    assert _plan("`read_rows` retries.", defs=defs).reason == "old_name_still_defined"
    # the spelling decides: `Reader.read_rows` names no other definition
    assert _revised("`Reader.read_rows` retries.", defs=defs) == "`Reader.fetch_rows` retries."
    # a definition in a scope the index numbers (a second `impl`) is still that name
    numbered = [_d(PATH, NEW), _d(PATH, "src.io.reader::Reader#2::read_rows")]
    assert _plan("`Reader.read_rows` retries.", defs=numbered).reason == "old_name_still_defined"


def test_a_name_another_definition_is_written_by_is_left_alone() -> None:
    other = _d("src/io/writer.py", "src.io.writer::Writer::read_rows")
    text = "`Writer.read_rows` buffers; `Reader.read_rows` retries."
    links = [RENAMED, _link("src/io/writer.py", other.qualified_name)]
    assert _revised(text, links=links, defs=[_d(PATH, NEW), other]) == (
        "`Writer.read_rows` buffers; `Reader.fetch_rows` retries."
    )
    # renamed as well, under its own link: each link edits its own name
    now = _d("src/io/writer.py", "src.io.writer::Writer::fetch_rows")
    links = [RENAMED, _link(now.path, now.qualified_name, was=(other.path, other.qualified_name))]
    assert _revised(text, links=links, defs=[_d(PATH, NEW), now]) == (
        "`Writer.fetch_rows` buffers; `Reader.fetch_rows` retries."
    )
    # the head no longer defines it and no link follows it
    assert _plan(text).reason == "old_name_remains"


def test_a_new_name_that_does_not_resolve_to_the_link_withholds() -> None:
    homonym = _d("src/io/writer.py", "src.io.writer::Writer::fetch_rows")
    assert _plan("`read_rows` retries.", defs=[_d(PATH, NEW), homonym]).reason == "would_unlink"
    # inside the memory's files it is one definition
    assert _plan("`read_rows` retries.", defs=[_d(PATH, NEW), homonym], files=[PATH]).edits
    # the index does not have the new definition yet
    assert _plan("`read_rows` retries.", defs=[]).reason == "would_unlink"


def test_an_edit_that_would_drop_another_link_withholds() -> None:
    # the update relinks the memory from its text: a link no name of it resolves to goes
    other = _link("src/io/writer.py", "src.io.writer::Writer::flush")
    assert _plan("`read_rows` retries.", links=[RENAMED, other]).reason == "would_unlink"
    defs = [_d(PATH, NEW), _d("src/io/writer.py", "src.io.writer::Writer::flush")]
    text = "`read_rows` retries before `Writer.flush`."
    assert _plan(text, links=[RENAMED, other], defs=defs).reason == "about_naming"  # "before"
    text = "`read_rows` retries and `Writer.flush` runs."
    assert _revised(text, links=[RENAMED, other], defs=defs).startswith("`fetch_rows`")


@pytest.mark.parametrize(
    ("fields", "reason"),
    [
        ({"state": "pending", "path": "", "qualified_name": "pkg.later"}, "link_not_settled"),
        ({"state": "changed"}, "link_not_settled"),
        ({"state": "unresolved"}, "link_not_settled"),
        ({"state": "missing"}, "link_not_settled"),
        ({"carried": 1}, "link_not_settled"),
        ({"checked_hash": "h2"}, "link_not_settled"),
        ({"fingerprint_version": "rules-0"}, "link_not_settled"),
        ({"complete": 0}, "incomplete"),
    ],
)
def test_a_link_that_is_not_settled_or_was_cut_withholds(fields: dict, reason: str) -> None:
    other = _link("src/io/writer.py", "src.io.writer::Writer::flush") | fields
    assert _plan("`read_rows` retries.", links=[RENAMED, other]).reason == reason


# a rename with an edit, and a method its renamed class carried: at the new name, `changed`
EDITED = RENAMED | {"state": "changed", "checked_hash": "h2", "changed_since": "c1"}
CARRIED = RENAMED | {"state": "changed", "carried": 1, "changed_since": "c1"}


@pytest.mark.parametrize("link", [EDITED, CARRIED])
def test_a_changed_link_is_revised_only_by_the_writer_that_keeps_it(link: dict) -> None:
    """Where the definition is and whether its text changed are two facts: the link pass
    keeps the link as it is, so it names the new place; any other write makes the link
    again, which would read `fresh`, so its plan withholds."""
    text = "`Reader.read_rows` retries twice."
    # no `moved` link names anything old: nothing is offered, and nothing listed
    assert _plan(text, links=[link]).reason == "no_code_token"
    assert _revised(text, links=[link], keeps_links=True) == "`Reader.fetch_rows` retries twice."
    # a link edited where it is withholds nothing from the one that moved
    other = _link("src/io/writer.py", "src.io.writer::Writer::flush")
    edited = other | {"state": "changed", "checked_hash": "h2"}
    defs = [_d(PATH, NEW), _d("src/io/writer.py", "src.io.writer::Writer::flush")]
    text = "`read_rows` retries and `Writer.flush` runs."
    assert _plan(text, links=[RENAMED, edited], defs=defs).reason == "link_not_settled"
    kept = _revised(text, links=[RENAMED, edited], defs=defs, keeps_links=True)
    assert kept == "`fetch_rows` retries and `Writer.flush` runs."


def test_a_changed_link_renamed_beside_another_bearer_of_its_old_name_withholds() -> None:
    """Followed on a close text, not token for token: a definition that still bears the
    old bare name (a copy kept, the definition nested in a new one, a sibling class's
    method) may be the one the memory is about."""
    text = "`src.io.reader.Reader.read_rows` retries twice."
    copy = _d("src/io/legacy.py", "src.io.legacy::Reader::read_rows")
    defs = [_d(PATH, NEW), copy]
    planned = _plan(text, links=[EDITED], defs=defs, keeps_links=True)
    assert planned.reason == "old_name_still_defined"
    renamed = "`src.io.reader.Reader.fetch_rows` retries twice."
    # its tokens tell it: a `moved` link, and a method its class carried as it was written
    assert _revised(text, links=[RENAMED], defs=defs) == renamed
    assert _revised(text, links=[CARRIED], defs=defs, keeps_links=True) == renamed
    # carried and edited: its class's successor is the only evidence
    carried = CARRIED | {"checked_hash": "h2"}
    planned = _plan(text, links=[carried], defs=defs, keeps_links=True)
    assert planned.reason == "old_name_still_defined"
    # its name inside the module tells one moved with an edit
    there = "src.io.read::Reader::read_rows"
    moved = _link("src/io/read.py", there, was=(PATH, OLD)) | {"state": "changed"}
    moved |= {"checked_hash": "h2"}
    kw: dict[str, Any] = {"links": [moved], "defs": [_d("src/io/read.py", there), copy]}
    kept = _revised(text, gone=(PATH,), keeps_links=True, **kw)
    assert kept == "`src.io.read.Reader.read_rows` retries twice."


@pytest.mark.parametrize(
    "fields",
    [
        {"state": "pending", "path": "", "qualified_name": "pkg.later"},
        {"state": "unresolved"},
        {"state": "missing"},
        {"state": "changed", "fingerprint_version": "rules-0"},
        # a link to a file is made again from the names the text cites
        {"state": "changed", "path": "src/io/writer.py", "qualified_name": ""},
    ],
)
def test_a_link_the_writer_cannot_keep_still_withholds(fields: dict) -> None:
    other = _link("src/io/writer.py", "src.io.writer::Writer::flush") | fields
    planned = _plan("`read_rows` retries.", links=[RENAMED, other], keeps_links=True)
    assert planned.reason == "link_not_settled"


def test_the_writer_that_keeps_links_swaps_a_gone_path_in_files() -> None:
    was, now = "src/io/reader.py", "src/io/read.py"
    link = _link(now, "src.io.read::Reader::get", was=(was, "src.io.reader::Reader::get"))
    defs = [_d(now, "src.io.read::Reader::get")]
    kw: dict[str, Any] = {"links": [link], "defs": defs, "gone": (was,), "files": [was]}
    text = "`Reader.get` in `src/io/reader.py` retries."
    # memory.update keeps `files`: a principal's edit would leave the old entry
    assert _plan(text, **kw).reason == "named_in_files"
    planned = _plan(text, keeps_links=True, **kw)
    assert revised(text, planned.edits) == "`Reader.get` in `src/io/read.py` retries."
    assert planned.files == (now,)
    # nothing to swap: the plan names no `files`
    assert _plan(text, keeps_links=True, **kw | {"files": []}).files is None
    assert _plan(text, keeps_links=True, **kw | {"files": [now, "docs/io.md"]}).files is None
    # an entry beside the new path already: once
    both = _plan(text, keeps_links=True, **kw | {"files": [was, now]})
    assert both.files == (now,)
    # the old file is still there and the text gives the name that path: both follow
    stays = _plan(text, keeps_links=True, **kw | {"gone": ()})
    assert (revised(text, stays.edits), stays.files) == (
        "`Reader.get` in `src/io/read.py` retries.",
        (now,),
    )
    # named apart from the name, the text may be about the file, and `files` holds
    apart = "`Reader.get` retries; see `src/io/reader.py`."
    assert _plan(apart, keeps_links=True, **kw | {"gone": ()}).reason == "old_name_remains"
    # a file link follows its file: the entry that named it names it again
    file_link = _link(now, "", was=(was, ""))
    kw = {"links": [file_link], "defs": [], "gone": (was,), "files": [was]}
    planned = _plan("`src/io/reader.py` holds the retry loop.", keeps_links=True, **kw)
    assert planned.files == (now,) and planned.reason == ""
    # two definitions of one gone file went to two files: the entry names neither
    one = _link("src/a.py", "src.a::get", was=(was, "src.io.reader::get"))
    two = _link("src/b.py", "src.b::put", was=(was, "src.io.reader::put"))
    kw = {"links": [one, two], "defs": [_d("src/a.py", "src.a::get"), _d("src/b.py", "src.b::put")]}
    text = "`reader.get` and `reader.put` share a lock."
    assert _plan(text, gone=(was,), files=[was], keeps_links=True, **kw).reason == "named_in_files"


def test_an_ordinal_name_withholds() -> None:
    numbered = "src.io.reader::Reader#2::fetch_rows"
    for was, now in ((OLD + "#2", NEW), (OLD, NEW + "#2"), (OLD, numbered)):
        link = _link(PATH, now, was=(PATH, was))
        assert _plan("`Reader.read_rows` retries.", links=[link]).reason == "overloaded"


def test_a_value_that_is_not_one_string_is_not_text() -> None:
    assert _plan(None) == Plan(reason="not_text")
    # what the listing passes for a stored object, list or number
    for value in ({"claim": "`read_rows` retries."}, ["`read_rows`"], 7):
        assert code_renames.link_pass.claim_of(json.dumps(value)) is None


def test_the_old_name_in_the_key_or_a_tag_withholds() -> None:
    text = "`read_rows` retries."
    assert _plan(text, memory_key="repo/lesson/read_rows-retry").reason == "named_in_key_or_tags"
    assert _plan(text, tags=["repo:x", "Read_Rows"]).reason == "named_in_key_or_tags"
    assert _plan(text, memory_key="repo/lesson/read_rows_twice", tags=["thread_rows"]).edits


def test_a_dated_memory_withholds() -> None:
    for column in ("valid_to", "invalid_at", "temporal_anchor"):
        assert _plan("`read_rows` retries.", **{column: "2031-01-01 00:00:00"}).reason == (
            "dated_claim"
        )


def test_one_name_two_links_wrote_withholds() -> None:
    # two definitions moved apart under one written name
    a = _link("src/a.py", "src.a::load_all", was=("src/a.py", "src.a::load"))
    b = _link("src/b.py", "src.b::load_some", was=("src/b.py", "src.b::load"))
    defs = [_d("src/a.py", "src.a::load_all"), _d("src/b.py", "src.b::load_some")]
    assert _plan("`load` is slow.", links=[a, b], defs=defs).reason == "names_several"


def test_a_scope_change_edits_only_the_spellings_that_name_the_old_scope() -> None:
    # the class was renamed and its own link followed it: the bare name still holds
    link = _link(PATH, "src.io.reader::Loader", was=(PATH, "src.io.reader::Reader"))
    defs = [_d(PATH, "src.io.reader::Loader")]
    assert _revised("`Reader` wraps the socket.", links=[link], defs=defs) == (
        "`Loader` wraps the socket."
    )
    # a member written through the old class is not this link's to rename
    for text in ("`Reader` wraps; `Reader.get` reads.", "`Reader` wraps; `~Reader` closes."):
        assert _plan(text, links=[link], defs=defs).reason == "old_name_remains"
    # moved to another module under its own name: only a qualified spelling changes
    moved = _link(
        "src/net/util.py", "src.net.util::backoff", was=("src/io/util.py", "src.io.util::backoff")
    )
    defs = [_d("src/net/util.py", "src.net.util::backoff")]
    assert _plan("`backoff` doubles.", links=[moved], defs=defs) == Plan(reason="no_code_token")
    assert _revised("`io.util.backoff` doubles.", links=[moved], defs=defs) == (
        "`net.util.backoff` doubles."
    )
    text = "`io.util.backoff` doubles; io.util.backoff is shared."
    assert _plan(text, links=[moved], defs=defs).reason == "old_name_remains"


def test_a_whole_name_with_no_module_part_becomes_the_whole_new_name() -> None:
    # C++ names carry no path: the whole old name gains the namespace the new one has
    path = "src/reader.cpp"
    link = _link(path, "ns::io::Reader::get", was=(path, "ns::Reader::get"))
    kw: dict[str, Any] = {"links": [link], "defs": [_d(path, "ns::io::Reader::get")]}
    assert _revised("`ns::Reader::get` retries.", **kw) == "`ns::io::Reader::get` retries."
    assert _revised("ns.Reader.get() retries.", **kw) == "ns.io.Reader.get() retries."
    # a shorter spelling still names the new one: nothing to edit
    assert _plan("`Reader::get` retries.", **kw) == Plan(reason="no_code_token")
    back = _link(path, "ns::Reader::get", was=(path, "ns::io::Reader::get"))
    kw = {"links": [back], "defs": [_d(path, "ns::Reader::get")]}
    assert _revised("`ns::io::Reader::get` retries.", **kw) == "`ns::Reader::get` retries."
    assert _revised("`io::Reader::get` retries.", **kw) == "`ns::Reader::get` retries."


def test_the_module_a_definition_left_withholds_where_no_edit_reaches_it() -> None:
    was, now = "src/io/util.py", "src/net/util.py"
    moved = _link(now, "src.net.util::backoff", was=(was, "src.io.util::backoff"))
    defs = [_d(now, "src.net.util::backoff")]
    for text, reason in (
        ("`io.util.backoff` doubles; `from src.io.util import backoff`.", "quoted_or_literal"),
        ("`io.util.backoff` doubles; it lives in the io.util module.", "old_name_remains"),
        ("`io.util.backoff` doubles; see `src.io.util`.", "old_name_remains"),
        ("`backoff` doubles; it lives in src::io::util.", "old_name_remains"),
    ):
        assert _plan(text, links=[moved], defs=defs).reason == reason, text
    # the part both modules end in is not the old one, and one segment may be a word
    text = "`io.util.backoff` doubles; util and io hold the rest."
    assert _revised(text, links=[moved], defs=defs).startswith("`net.util.backoff`")
    # two definitions that left one module are both edited: each covers its own module
    jitter = _link(now, "src.net.util::jitter", was=(was, "src.io.util::jitter"))
    text = "`src.io.util.backoff` and `src.io.util.jitter` double."
    both = [*defs, _d(now, "src.net.util::jitter")]
    assert _revised(text, links=[moved, jitter], defs=both) == (
        "`src.net.util.backoff` and `src.net.util.jitter` double."
    )
    # a name written as code that the old module still defines holds as it is
    text = "`io.util.backoff` doubles; `io.util.helper` and src::io::util::helper() do not."
    stays = [*defs, _d(was, "src.io.util::helper")]
    assert _revised(text, links=[moved], defs=stays) == text.replace(
        "io.util.backoff", "net.util.backoff"
    )
    # the index defines no such name: the text may be about the place
    assert _plan(text, links=[moved], defs=defs).reason == "old_name_remains"


def test_a_renamed_file_edits_its_whole_path_once_the_old_one_is_gone() -> None:
    was, now = "src/io/reader.py", "src/io/read.py"
    link = _link(now, "src.io.read::Reader::get", was=(was, "src.io.reader::Reader::get"))
    defs = [_d(now, "src.io.read::Reader::get")]
    kw: dict[str, Any] = {"links": [link], "defs": defs, "gone": (was,)}
    text = "`Reader.get` in `src/io/reader.py` retries (see src/io/reader.py)."
    assert _revised(text, **kw) == "`Reader.get` in `src/io/read.py` retries (see src/io/read.py)."
    assert _revised("`reader.Reader.get` retries.", **kw) == "`read.Reader.get` retries."
    for text, reason in (
        # the old file is still there: a path not given to the name may be about the file
        ("`Reader.get` retries (see src/io/reader.py).", "old_name_remains"),
        ("`Reader.get` in `src/io/reader.py` retries (see src/io/reader.py).", "old_name_remains"),
    ):
        assert _plan(text, links=[link], defs=defs).reason == reason
    for text, reason in (
        ("`Reader.get` at src/io/reader.py:120 retries.", "old_name_remains"),
        ("`Reader.get` in reader.py retries.", "old_name_remains"),
        ("`Reader.get` in lib/src/io/reader.py retries.", "old_name_remains"),
        ("`python src/io/reader.py` runs `Reader.get`.", "quoted_or_literal"),
        ("see https://example.org/src/io/reader.py for `Reader.get`", "quoted_or_literal"),
        ("`src/io/reader.py` became `src/io/read.py`.", "new_name_present"),
    ):
        assert _plan(text, **kw).reason == reason, text


# a method whose class moved to another file, the old file kept: where the link is
LEFT_WAS, LEFT_NOW = "tornado/test/options_test.py", "tornado/test/log_test.py"
LEFT = _link(
    LEFT_NOW,
    "tornado.test.log_test::LogTest::test_unicode_logging",
    was=(LEFT_WAS, "tornado.test.options_test::LogTest::test_unicode_logging"),
)
LEFT_DEFS = [_d(LEFT_NOW, "tornado.test.log_test::LogTest::test_unicode_logging")]


@pytest.mark.parametrize(
    "text",
    [
        "`test_unicode_logging` in `tornado/test/options_test.py` is slow.",
        "`LogTest.test_unicode_logging()` in tornado/test/options_test.py is slow.",
        "`LogTest.test_unicode_logging` (defined in `tornado/test/options_test.py`) is slow.",
        "`test_unicode_logging` (in tornado/test/options_test.py) is slow.",
        "`test_unicode_logging` (`tornado/test/options_test.py`) is slow.",
        "In tornado/test/options_test.py, `test_unicode_logging` is slow.",
        "In tornado/test/options_test.py, `self.test_unicode_logging()` is slow.",
        "Lesson.\n\n- In tornado/test/options_test.py, `test_unicode_logging` is slow.",
        "The suite is long. In `tornado/test/options_test.py`, `test_unicode_logging` is slow.",
        "`test_unicode_logging` (declared in tornado/test/options_test.py) is slow.",
        "LogTest.test_unicode_logging() (`tornado/test/options_test.py`) is slow.",
        "Lesson.\n\n- `LogTest.test_unicode_logging` in tornado/test/options_test.py is slow.",
        "tornado/test/options_test.py:LogTest.test_unicode_logging is slow.",
        "`test_unicode_logging` in `tornado/test/options_test.py` is slow; so is "
        "LogTest.test_unicode_logging() in tornado/test/options_test.py.",
    ],
)
def test_a_path_written_as_the_address_of_a_definition_follows_it_out_of_a_kept_file(
    text: str,
) -> None:
    """A definition that left a file the head still has: the path the text gives its
    name is where the definition was, so it takes the new one, as `files` does in the
    link pass's own revision."""
    kw: dict[str, Any] = {"links": [LEFT], "defs": LEFT_DEFS, "files": [LEFT_WAS]}
    planned = _plan(text, keeps_links=True, **kw)
    assert revised(text, planned.edits) == text.replace(LEFT_WAS, LEFT_NOW)
    assert {(e.old, e.new) for e in planned.edits} == {(LEFT_WAS, LEFT_NOW)}
    assert planned.files == (LEFT_NOW,)
    # memory.update keeps `files`: a principal is offered the edit where they name no old path
    assert _plan(text, **kw).reason == "named_in_files"
    assert _plan(text, **kw | {"files": [LEFT_NOW]}).edits == planned.edits
    # the revised text, linked where the code is, has nothing left to edit
    after = _link(LEFT_NOW, LEFT["qualified_name"])
    again = _plan(text.replace(LEFT_WAS, LEFT_NOW), keeps_links=True, **kw | {"links": [after]})
    assert again == Plan(reason="no_code_token")


def test_a_renamed_definition_takes_its_new_name_and_file_in_one_revision() -> None:
    was, now = "marshmallow/fields.py", "marshmallow/utils.py"
    link = _link(now, "marshmallow.utils::flatten", was=(was, "marshmallow.fields::_flatten"))
    kw: dict[str, Any] = {"links": [link], "defs": [_d(now, "marshmallow.utils::flatten")]}
    text = "`_flatten` in `marshmallow/fields.py` is slow on inputs over ten thousand rows."
    planned = _plan(text, files=[was], keeps_links=True, **kw)
    assert revised(text, planned.edits) == (
        "`flatten` in `marshmallow/utils.py` is slow on inputs over ten thousand rows."
    )
    assert planned.files == (now,)
    # a link whose code changed as it moved is kept by the link pass, and revised alike
    edited = link | {"state": "changed", "checked_hash": "h2", "changed_since": "c1"}
    assert _plan(text, files=[was], keeps_links=True, **kw | {"links": [edited]}) == planned


@pytest.mark.parametrize(
    ("text", "reason"),
    [
        # the path on its own, or pointed at: the text may be about the file
        ("`test_unicode_logging` is slow; see tornado/test/options_test.py.", "old_name_remains"),
        ("`tornado/test/options_test.py` holds `test_unicode_logging`.", "old_name_remains"),
        (
            "`test_unicode_logging` in `tornado/test/options_test.py` is slow; "
            "tornado/test/options_test.py is long.",
            "old_name_remains",
        ),
        # an `in` that places something else: only a sentence that opens with In gives
        # the path to the name after it
        (
            "The fixtures live in tornado/test/options_test.py, `test_unicode_logging` uses them.",
            "old_name_remains",
        ),
        (
            "Note that in tornado/test/options_test.py, `test_unicode_logging` is slow.",
            "old_name_remains",
        ),
        # given to a name that is not the definition's
        (
            "`test_unicode_logging` is slow; `OtherTest` in tornado/test/options_test.py is not.",
            "old_name_remains",
        ),
        # a bracket that holds more than the path, a line number, a test id
        (
            "`test_unicode_logging` (in tornado/test/options_test.py, line 9) is slow.",
            "old_name_remains",
        ),
        ("`test_unicode_logging` in tornado/test/options_test.py:9 is slow.", "old_name_remains"),
        (
            "tornado/test/options_test.py::LogTest::test_unicode_logging is slow.",
            "old_name_remains",
        ),
        # one backticked span that is more than a name
        ("`tornado/test/options_test.py:test_unicode_logging` is slow.", "quoted_or_literal"),
        # the new path is there already, and a sentence about the place
        (
            "`test_unicode_logging` in tornado/test/options_test.py belongs in "
            "tornado/test/log_test.py.",
            "new_name_present",
        ),
        (
            "`test_unicode_logging` in tornado/test/options_test.py was moved from web_test.",
            "about_naming",
        ),
    ],
)
def test_a_path_of_a_kept_file_the_text_does_not_give_the_name_withholds(
    text: str, reason: str
) -> None:
    kw: dict[str, Any] = {"links": [LEFT], "defs": LEFT_DEFS, "files": [LEFT_WAS]}
    assert _plan(text, keeps_links=True, **kw).reason == reason


def test_a_path_that_is_also_the_address_of_code_still_in_the_kept_file_withholds() -> None:
    """The path is joined to the definition that left, and the same mention places a
    definition the file still has: edited, it would misplace that one."""
    other = _d(LEFT_WAS, "tornado.test.options_test::OtherTest")
    kw: dict[str, Any] = {"links": [LEFT], "files": [LEFT_WAS], "keeps_links": True}
    for text in (
        "`OtherTest` and `test_unicode_logging` in `tornado/test/options_test.py` are slow.",
        "In tornado/test/options_test.py, `test_unicode_logging` and `OtherTest` are slow.",
        "`OtherTest` lives in tornado/test/options_test.py, `test_unicode_logging` helps it.",
    ):
        assert _plan(text, defs=[*LEFT_DEFS, other], **kw).reason == "old_name_remains", text
        # so does a link of the memory still in that file, however the text names it
        still = _link(LEFT_WAS, "tornado.test.options_test::OtherTest")
        prose = text.replace("`OtherTest`", "OtherTest")
        planned = _plan(prose, defs=[*LEFT_DEFS, other], **kw | {"links": [LEFT, still]})
        assert planned.reason == "old_name_remains", prose
    # a name the trunk defines in another file leaves the path to the one that left
    text = "`test_unicode_logging` in `tornado/test/options_test.py` is slower than `OtherTest`."
    assert _plan(text, defs=[*LEFT_DEFS, other], **kw).reason == "old_name_remains"
    elsewhere = _d("tornado/test/web_test.py", "tornado.test.web_test::OtherTest")
    planned = _plan(text, defs=[*LEFT_DEFS, elsewhere], **kw)
    assert revised(text, planned.edits) == text.replace(LEFT_WAS, LEFT_NOW)
    # a name the index has no definition for may be one of the kept file: a constant, a
    # name of another repository, a method the parser did not read
    assert _plan(text, defs=LEFT_DEFS, **kw).reason == "old_name_remains"
    for name in ("get", "MAX_ROWS"):
        text = f"`{name}` and `test_unicode_logging` in `tornado/test/options_test.py` are slow."
        assert _plan(text, defs=LEFT_DEFS, **kw).reason == "old_name_remains", name
    # and a short name the kept file defines is one of it like any other
    kept = _d(LEFT_WAS, "tornado.test.options_test::OptionsTest::get")
    text = "`get` and `test_unicode_logging` in `tornado/test/options_test.py` are slow."
    assert _plan(text, defs=[*LEFT_DEFS, kept], **kw).reason == "old_name_remains"


def test_a_backticked_path_with_no_directory_is_the_path_and_not_a_name() -> None:
    """`conftest.py` in backticks has the shape of a dotted name. It is the path the
    text gives the definition, not a name of code the index does not know."""
    was, now = "conftest.py", "tests/test_funcs.py"
    link = _link(now, "tests.test_funcs::make_reader", was=(was, "conftest::make_reader"))
    defs = [_d(now, link["qualified_name"])]
    text = "`make_reader` (defined in `conftest.py`) builds the cache key."
    planned = _plan(text, links=[link], defs=defs, files=[was], keeps_links=True)
    assert revised(text, planned.edits) == text.replace(was, now)
    assert planned.files == (now,)


def test_a_name_after_its_path_and_a_colon_must_still_spell_the_definition() -> None:
    """No edit reaches a name written `path:name`: with the path edited, a scope the
    definition no longer has would be left beside the new path."""
    was, now = "tests/test_marshmallow.py", "tests/test_deserialization.py"
    link = _link(
        now,
        "tests.test_deserialization::TestMarshallerDeserialization::test_deserialize",
        was=(was, "tests.test_marshmallow::TestMarshaller::test_deserialize"),
    )
    kw: dict[str, Any] = {
        "links": [link],
        "defs": [_d(now, link["qualified_name"])],
        "files": [was],
        "keeps_links": True,
    }
    text = "tests/test_marshmallow.py:TestMarshaller.test_deserialize drops the slash."
    assert _plan(text, **kw).reason == "old_name_remains"
    # the method's own name is one it still has
    text = "tests/test_marshmallow.py:test_deserialize drops the slash."
    assert _revised(text, **kw) == "tests/test_deserialization.py:test_deserialize drops the slash."
    # written as code beside the path, the name is edited with it
    text = "`TestMarshaller.test_deserialize` in tests/test_marshmallow.py drops the slash."
    assert _revised(text, **kw) == (
        "`TestMarshallerDeserialization.test_deserialize` in tests/test_deserialization.py "
        "drops the slash."
    )
    # renamed as it moved: nothing after the colon still spells it
    renamed = link | {"qualified_name": "tests.test_deserialization::TestMarshaller::test_load"}
    kw |= {"links": [renamed], "defs": [_d(now, renamed["qualified_name"])]}
    text = "tests/test_marshmallow.py:test_deserialize drops the slash."
    assert _plan(text, **kw).reason == "prose_occurrence"


def test_a_kept_file_that_still_defines_the_name_or_feeds_two_files_keeps_its_path() -> None:
    text = "`test_unicode_logging` in `tornado/test/options_test.py` is slow."
    kw: dict[str, Any] = {"links": [LEFT], "files": [LEFT_WAS], "keeps_links": True}
    # another definition of the old file bears the name: the text may still be right
    namesake = _d(LEFT_WAS, "tornado.test.options_test::OptionsTest::test_unicode_logging")
    assert _plan(text, defs=[*LEFT_DEFS, namesake], **kw).reason == "old_name_remains"
    # the key or a tag holds the old path, which an edit of the text leaves
    key = "repo/file/tornado/test/options_test.py"
    assert _plan(text, defs=LEFT_DEFS, memory_key=key, **kw).reason == "named_in_key_or_tags"
    # two definitions the text gives that path went to two files
    other = _link(
        "tornado/test/web_test.py",
        "tornado.test.web_test::LogTest::test_bytes_logging",
        was=(LEFT_WAS, "tornado.test.options_test::LogTest::test_bytes_logging"),
    )
    defs = [*LEFT_DEFS, _d(other["path"], other["qualified_name"])]
    both = text + " `test_bytes_logging` in `tornado/test/options_test.py` is not."
    assert _plan(both, defs=defs, **kw | {"links": [LEFT, other]}).reason == "old_name_remains"
    # to one file, both follow
    other = other | {
        "path": LEFT_NOW,
        "qualified_name": "tornado.test.log_test::LogTest::test_bytes_logging",
    }
    defs = [*LEFT_DEFS, _d(LEFT_NOW, other["qualified_name"])]
    planned = _plan(both, defs=defs, **kw | {"links": [LEFT, other]})
    assert revised(both, planned.edits) == both.replace(LEFT_WAS, LEFT_NOW)


def test_a_name_written_with_its_file_is_not_a_namesake_of_another_file() -> None:
    """Renamed where it is, token for token, while another file defines the old name:
    the path the text gives the name says which one it wrote."""
    path = "flask/testsuite/appctx.py"
    was = "flask.testsuite.appctx::AppContextTestCase::test_basic_support"
    now = "flask.testsuite.appctx::AppContextTestCase::test_basic_url_generation"
    link = _link(path, now, was=(path, was))
    elsewhere = _d(
        "flask/testsuite/basic.py", "flask.testsuite.basic::BasicTestCase::test_basic_support"
    )
    kw: dict[str, Any] = {"links": [link], "defs": [_d(path, now), elsewhere], "files": [path]}
    text = "`test_basic_support` in `flask/testsuite/appctx.py` is slow."
    assert (
        _revised(text, **kw)
        == "`test_basic_url_generation` in `flask/testsuite/appctx.py` is slow."
    )
    assert _revised("In flask/testsuite/appctx.py, `test_basic_support` is slow.", **kw) == (
        "In flask/testsuite/appctx.py, `test_basic_url_generation` is slow."
    )
    # a bare mention, or one beside the path and not joined to it, names the other too
    for bare in (
        "`test_basic_support` is slow.",
        "`test_basic_support` is slow; see flask/testsuite/appctx.py.",
    ):
        assert _plan(bare, **kw).reason == "old_name_still_defined", bare
    # a namesake in the file the text gives is still one
    beside = _d(path, "flask.testsuite.appctx::OtherTestCase::test_basic_support")
    assert _plan(text, **kw | {"defs": [_d(path, now), beside]}).reason == "old_name_still_defined"
    # so is one in the file the definition went to, beside its new name
    there = "typing_tests/converters.py"
    moved = _link(
        there,
        "typing_tests.converters::ClassicConvCToBool",
        was=("typing_tests/mypy.py", "typing_tests.mypy::ConvCToBool"),
    )
    defs = [_d(there, moved["qualified_name"]), _d(there, "typing_tests.converters::ConvCToBool")]
    text = "`ConvCToBool` in `typing_tests/mypy.py` is slow."
    planned = _plan(
        text, links=[moved], defs=defs, files=["typing_tests/mypy.py"], keeps_links=True
    )
    assert planned.reason == "old_name_still_defined"


def test_a_changed_link_beside_another_bearer_withholds_whatever_file_the_text_gives() -> None:
    """A function that became the factory of a nested one of its name, followed on a
    close text: the nested definition may be the one the memory is about, and the path
    in the text does not tell them apart."""
    path = "src/attr/_make.py"
    link = _link(path, "src.attr._make::_make_ne", was=(path, "src.attr._make::__ne__"))
    link |= {"state": "changed", "checked_hash": "h2", "changed_since": "c1"}
    defs = [_d(path, "src.attr._make::_make_ne"), _d(path, "src.attr._make::_make_ne::__ne__")]
    text = "`__ne__` in `src/attr/_make.py` swallows the first timeout."
    planned = _plan(text, links=[link], defs=defs, files=[path], keeps_links=True)
    assert planned.reason == "old_name_still_defined"


def test_a_name_whose_new_spelling_is_its_own_tail_withholds() -> None:
    """A method the index now reads as a function of its module: the new spelling is in
    the old one. The index reads a method that way too when a syntax error above it
    hides its class, so the scope the text wrote is kept."""
    path = "test_requests.py"
    was = "test_requests::RequestsTestCase::test_status_raising"
    link = _link(path, "test_requests::test_status_raising", was=(path, was))
    kw: dict[str, Any] = {"links": [link], "defs": [_d(path, link["qualified_name"])]}
    text = "`RequestsTestCase.test_status_raising` must keep its argument order."
    assert _plan(text, **kw).reason == "new_name_present"
    text = "`RequestsTestCase.test_status_raising` (defined in `test_requests.py`) is slow."
    assert _plan(text, files=[path], **kw).reason == "new_name_present"


def test_files_and_labels_that_name_the_old_path_withhold() -> None:
    was, now = "src/io/reader.py", "src/io/read.py"
    link = _link(now, "", was=(was, ""))
    text = "`src/io/reader.py` holds the retry loop."
    kw: dict[str, Any] = {"links": [link], "defs": [], "gone": (was,)}
    # memory.update keeps `files`: the old entry would stay, and the file link with it
    assert _plan(text, files=[was], **kw).reason == "named_in_files"
    assert _plan(text, files=[now], memory_key="repo/file/src/io/reader.py", **kw).reason == (
        "named_in_key_or_tags"
    )
    # a file moved under its own bare name is still what `files` names
    moved = _link("lib/reader.py", "", was=("src/reader.py", ""))
    kw = {"links": [moved], "defs": [], "gone": ("src/reader.py",)}
    assert _revised("`src/reader.py` holds it.", files=["reader.py"], **kw) == (
        "`lib/reader.py` holds it."
    )
    # no file of the memory names the file link's path any more
    assert _plan("`src/reader.py` holds it.", files=[], **kw).reason == "would_unlink"
    # the new path as a path of its own is there already; inside a longer one it is not
    for also in ("lib/reader.py:12", "`lib/reader.py`", "./lib/reader.py", "/lib/reader.py."):
        text = f"`src/reader.py` holds it; see {also}"
        assert _plan(text, files=["reader.py"], **kw).reason == "new_name_present", text
    for also in ("test/lib/reader.py", "lib/reader.pyc", "https://example.org/lib/reader.py"):
        text = f"`src/reader.py` holds it; see {also}"
        assert _revised(text, files=["reader.py"], **kw) == text.replace("`src/", "`lib/"), text


def test_a_text_that_names_nothing_old_holds_whatever_its_links_and_labels_say() -> None:
    """A reason the links, the key, a tag or `files` give withholds an edit: a text with
    no old name or path in it has none, and its memory is not listed."""
    holds = Plan(reason="no_code_token")
    text = "`Reader` wraps the socket."
    other = _link("src/io/writer.py", "src.io.writer::Writer::flush")
    for fields in ({"state": "changed"}, {"complete": 0}):
        assert _plan(text, links=[RENAMED, other | fields]) == holds
    assert _plan(text, memory_key="repo/lesson/read_rows-retry", tags=["read_rows"]) == holds
    numbered = _link(PATH, NEW, was=(PATH, OLD + "#2"))
    assert _plan(text, links=[numbered]) == holds
    was = "src/io/reader.py"
    kw: dict[str, Any] = {"links": [_link("src/io/read.py", "", was=(was, ""))], "defs": []}
    assert _plan("The retry loop is hot.", files=[was], gone=(was,), **kw) == holds
    # the old name where no edit reaches it is something old: the reason is given
    assert _plan("read_rows retries.", links=[numbered]).reason == "overloaded"
    assert _plan("read_rows retries.", links=[RENAMED, other | {"complete": 0}]).reason == (
        "incomplete"
    )


def test_a_link_back_where_it_was_written_or_reanchored_gets_no_edit() -> None:
    # renamed and renamed back: the text names it
    back = _link(PATH, OLD, state="moved", anchored_name=NEW, former=[_former(PATH, OLD)])
    assert _plan("`read_rows` retries.", links=[back], defs=[_d(PATH, OLD)]) == (
        Plan(reason="no_code_token")
    )
    # re-anchored where the code is by a `holds` verdict: no move is planned from it
    held = _link(PATH, NEW, former=[_former(PATH, OLD)])
    assert held["state"] == "fresh"
    assert _plan("`read_rows` retries.", links=[held]) == Plan(reason="no_code_token")
    # beside a renamed link, the update would drop it: its old name resolves nowhere
    other = _link("src/a.py", "src.a::load_all", was=("src/a.py", "src.a::load"))
    defs = [_d(PATH, NEW), _d("src/a.py", "src.a::load_all")]
    text = "`read_rows` retries and `load` is slow."
    assert _plan(text, links=[held, other], defs=defs).reason == "would_unlink"


def _former(path: str, name: str) -> dict[str, str]:
    return {"path": path, "name": name, "hash": "h1"}


def test_written_as_is_the_oldest_identity_of_the_links_own_kind() -> None:
    link = _link(PATH, NEW, was=(PATH, "src.io.reader::Reader::load"))
    assert written_as(link) == (PATH, "src.io.reader::Reader::load")
    link["former"] = [_former(PATH, OLD), _former(PATH, "src.io.reader::Reader::load")]
    assert written_as(link) == (PATH, OLD)
    # a definition link that replaced a file link was never that file
    link["former"] = [_former(PATH, "")]
    assert written_as(link) == (PATH, "src.io.reader::Reader::load")


def test_every_reason_is_one_the_plan_can_give() -> None:
    assert len(set(REASONS)) == len(REASONS)
    assert REASONS[0] == "not_text" and REASONS[-1] == "no_code_token"


# ---- the listing namespace.validate reads ----------------------------------------------


def _head(mid: str, text: Any, **fields: Any) -> dict[str, Any]:
    head = {
        "mid": mid,
        "namespace": "ns",
        "memory_key": f"k/{mid}",
        "user_id": "-",
        "value": json.dumps(text),
        "tags": ["repo:x"],
        "files": [],
        "sha": "s",
        "status": "active",
        "tombstoned_at": None,
        "sensitivity": "normal",
    }
    return head | fields


@pytest.fixture
def listing(monkeypatch: pytest.MonkeyPatch) -> dict[str, Any]:
    """A store of heads and links, an index and one readable repository."""
    world: dict[str, Any] = {"heads": [], "links": [], "defs": [_d(PATH, NEW)], "live": {}}
    monkeypatch.setattr(code_renames, "fingerprint_version", lambda: RULES)
    monkeypatch.setattr(code_link_reads, "inputs_now", lambda org, memory: "inputs")

    async def stale_links(org: str, ns: str, keys: Any = None, *, limit: int, states: Any) -> Any:
        world["asked"] = (keys, limit, tuple(states))
        moved = [
            a for a in world["links"] if a["state"] == "moved" and a["code_namespace"] == "code"
        ]
        return [{"memory_id": a["memory_id"], "code_namespace": "code"} for a in moved]

    async def memory_heads(org: str, ids: list[str]) -> list[dict[str, Any]]:
        return [h for h in world["heads"] if h["mid"] in ids]

    async def for_memories(org: str, ids: list[str]) -> list[dict[str, Any]]:
        return [a for a in world["links"] if a["memory_id"] in ids]

    async def candidates(org: str, cns: str, *, names: list[str]) -> list[Definition]:
        world["names"] = names
        return [d for d in world["defs"] if d.name in names]

    async def live_paths(org: str, cns: str, refs: list[str]) -> dict[str, str]:
        return {r: world["live"].get(r, r) for r in refs if r not in world.get("gone", ())}

    monkeypatch.setattr(code_link_reads, "stale_links", stale_links)
    monkeypatch.setattr(code_renames.store, "memory_heads", memory_heads)
    monkeypatch.setattr(code_renames.store, "for_memories", for_memories)
    monkeypatch.setattr(code_renames.code, "candidates", candidates)
    monkeypatch.setattr(code_renames.code, "live_paths", live_paths)
    return world


def _stored(
    world: dict[str, Any], mid: str, text: Any, link: dict | None = None, **head: Any
) -> None:
    world["heads"].append(_head(mid, text, **head))
    world["links"].append((link or RENAMED) | {"memory_id": mid, "inputs_hash": "inputs"})


@pytest.mark.asyncio
async def test_the_listing_gives_each_memory_its_edits_or_its_reason(listing: dict) -> None:
    _stored(listing, "m1", "`read_rows` retries twice.")
    _stored(listing, "m2", "read_rows retries twice.")
    _stored(listing, "m3", {"claim": "`read_rows` retries twice."})
    # names nothing old: its text holds as it is, and it is not listed
    _stored(listing, "m4", "`Reader` wraps the socket.")
    rows = await code_renames.planned("o", "ns", ["k"])
    assert rows == [
        {
            "memory_key": "k/m1",
            "memory_id": "m1",
            "edits": [{"start": 1, "end": 10, "old": "read_rows", "new": "fetch_rows"}],
            "content_sha256": served_content_sha256("`read_rows` retries twice."),
        },
        {"memory_key": "k/m2", "memory_id": "m2", "reason": "prose_occurrence"},
        {"memory_key": "k/m3", "memory_id": "m3", "reason": "not_text"},
    ]
    assert listing["asked"] == (["k"], code_renames.SCANNED, ("moved",))
    # the index is asked for the old and new bare names and what the text mentions
    assert {"read_rows", "fetch_rows"} <= set(listing["names"])


@pytest.mark.asyncio
async def test_the_listing_reads_no_memory_it_may_not_quote_or_serve(listing: dict) -> None:
    _stored(listing, "m1", "`read_rows` retries.", sensitivity="high")
    _stored(listing, "m2", "`read_rows` retries.", status="superseded")
    _stored(listing, "m3", "`read_rows` retries.", tombstoned_at="2031-01-01 00:00:00")
    # its links were made from an earlier value: the link pass has not read this one
    _stored(listing, "m4", "`read_rows` retries.")
    listing["links"][-1]["inputs_hash"] = "older"
    assert await code_renames.planned("o", "ns") == []


@pytest.mark.asyncio
async def test_the_listing_gives_no_row_for_a_repository_the_caller_may_not_read(
    listing: dict, monkeypatch: pytest.MonkeyPatch
) -> None:
    _stored(listing, "m1", "`read_rows` retries.", link=RENAMED | {"code_namespace": "secret"})
    assert await code_renames.planned("o", "ns") == []
    # through the real read: nothing is read of a namespace with no readable repository
    monkeypatch.setattr(code_link_reads, "stale_links", _REAL_STALE_LINKS)
    monkeypatch.setattr(code_link_reads.code, "trunk_namespace", lambda org, ns: "secret")

    async def none_readable(org: str, namespaces: set[str]) -> set[str]:
        return set()

    async def unread(*a: Any, **kw: Any) -> Any:
        raise AssertionError("no link, memory or index is read")

    monkeypatch.setattr(code_link_reads, "readable_namespaces", none_readable)
    for name in ("stale_of_served", "memory_heads", "for_memories"):
        monkeypatch.setattr(code_renames.store, name, unread)
    monkeypatch.setattr(code_renames.code, "candidates", unread)
    assert await code_renames.planned("o", "ns") == []


_REAL_STALE_LINKS = code_link_reads.stale_links
_REAL_LIVE_PATHS = code_renames.code.live_paths


@pytest.mark.asyncio
async def test_the_listing_asks_the_index_which_old_paths_are_gone(listing: dict) -> None:
    was, now = "src/io/reader.py", "src/io/read.py"
    link = _link(now, "src.io.read::Reader::get", was=(was, "src.io.reader::Reader::get"))
    listing["defs"] = [_d(now, "src.io.read::Reader::get")]
    _stored(listing, "m1", "`Reader.get` retries; see `src/io/reader.py`.", link=link)
    (row,) = await code_renames.planned("o", "ns")
    assert row["reason"] == "old_name_remains"  # the index still has the old file
    listing["gone"] = (was,)
    (row,) = await code_renames.planned("o", "ns")
    assert [(e["old"], e["new"]) for e in row["edits"]] == [(was, now)]
    # a bare name the index resolves to another file is not the old path
    listing["gone"], listing["live"] = (), {was: "other/src/io/reader.py"}
    (row,) = await code_renames.planned("o", "ns")
    assert [(e["old"], e["new"]) for e in row["edits"]] == [(was, now)]


class _Files:
    """The file table of an index, answering as the store's reads ask it."""

    def __init__(self, live: set[str]) -> None:
        self.live = live
        self.asked: list[int] = []

    async def query_all(self, sql: str, params: dict[str, Any]) -> list[dict[str, Any]]:
        self.asked.append(len(params["paths"]))
        return [{"path": p} for p in params["paths"] if p in self.live]


@pytest.mark.asyncio
async def test_an_old_path_past_the_store_reads_cap_is_still_asked_for(
    listing: dict, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The store answers for 500 paths of one read: a report with more old paths than
    that asks in slices, so the last path, which the head still has, is not read as gone."""
    from server.code.store.index import CodeRepo

    last = 500
    for i in range(last + 1):
        was, now = f"src/old/f{i:03}.py", f"src/new/f{i:03}.py"
        link = _link(now, "", was=(was, ""))
        _stored(listing, f"m{i:03}", f"`{was}` holds it.", link=link, files=[f"f{i:03}.py"])
    files = _Files({f"src/old/f{last}.py"})
    monkeypatch.setattr(code_renames.code, "live_paths", _REAL_LIVE_PATHS)
    monkeypatch.setattr(code_renames.code, "CodeRepo", lambda: CodeRepo(files))
    rows = {r["memory_id"]: r for r in await code_renames.planned("o", "ns")}
    assert files.asked == [500, 1]
    assert rows[f"m{last}"]["reason"] == "old_name_remains"
    assert [(e["old"], e["new"]) for e in rows["m000"]["edits"]] == [
        ("src/old/f000.py", "src/new/f000.py")
    ]
    assert sum("edits" in r for r in rows.values()) == last


# ---- the revision the link pass makes ---------------------------------------------------

TEXT = "`read_rows` retries twice."
# the repository's reads of the pass that revises
FILES = code_link_pass.repo_reads("o", "code")


@pytest.fixture
def writer(listing: dict, monkeypatch: pytest.MonkeyPatch) -> dict[str, Any]:
    """`listing` with its repository indexed on one branch, `code`, and
    memory.update_by_id's write captured: what it was called with, as whom and for whom.
    A write told to fail does so before it commits (`refusal`) or once the text is in
    (`fails_late`), and the head read back is the one last written. The linker makes a
    `fresh` link at each place the memory was linked to (`linked`: the memory it was
    asked to link), `stored` holds the link rows written, and `steps` what ran, in
    order."""
    listing |= {"written": [], "branches": ["code"], "refusal": None, "stored": [], "linked": []}
    listing["steps"] = []

    async def revise_as_pipeline(
        org: str,
        namespace: str,
        memory_id: str,
        value: str,
        *,
        if_match_sha256: str,
        if_match_files: Any,
        files: Any = None,
    ) -> MemoryUpdateByIdOutput:
        listing["steps"].append("write")
        if listing["refusal"] is not None:
            raise listing["refusal"]
        listing["written"].append(
            {
                "at": (org, namespace, memory_id),
                "value": value,
                "if_match": if_match_sha256,
                "if_match_files": if_match_files,
                "files": files,
                "actor": app_provenance.writer_actor(),
                "for": customer.attribution(),
            }
        )
        if listing.get("fails_late") is not None:
            raise listing["fails_late"]
        return MemoryUpdateByIdOutput(updated=True, content_sha256="revised")

    async def get_by_id(memory_id: str, **kw: Any) -> SimpleNamespace:
        listing["steps"].append("read")
        head = {"memory_id": memory_id, "namespace": kw["namespace"], "user_id": "-", "tags": []}
        if not listing["written"]:
            return SimpleNamespace(content_sha256="s", files=[], **head)
        last = listing["written"][-1]
        files = list(last["if_match_files"] if last["files"] is None else last["files"])
        return SimpleNamespace(
            content_sha256=served_content_sha256(last["value"]), files=files, **head
        )

    async def link_each(
        org: str, cns: str, memories: list, existing: dict, files: Any, head: Any = None
    ) -> Any:
        (memory,) = memories
        assert files is FILES  # the pass's reads, with the files it has parsed
        listing["steps"].append("link")
        if listing.get("unlinkable") is not None:
            raise listing["unlinkable"]
        listing["linked"].append(memory)
        made = [
            a | {"state": "fresh", "inputs_hash": memory["inputs"], "former": [], "version": 99}
            for a in existing[memory["mid"]]
        ]
        return made, [], listing.get("unparsed", [])

    async def insert(rows: list) -> None:
        listing["steps"].append("insert")
        listing["stored"] += rows

    def repos() -> list[SimpleNamespace]:
        return [SimpleNamespace(org="o", repo="acme/x", namespace=ns) for ns in listing["branches"]]

    monkeypatch.setattr(update, "revise_as_pipeline", revise_as_pipeline)
    monkeypatch.setattr("server.memory.store.get_by_id", get_by_id)
    monkeypatch.setattr(code_renames.code_links, "link_each", link_each)
    monkeypatch.setattr(code_renames.store, "insert", insert)
    monkeypatch.setattr(code_renames, "configured_repos", repos)
    monkeypatch.setattr(
        code_renames,
        "repo_for_namespace",
        lambda org, ns: next((c for c in repos() if c.namespace == ns), None),
    )
    monkeypatch.setattr(
        code_renames.code,
        "trunk_namespace",
        lambda org, ns: "code" if ns in listing["branches"] else "",
    )
    return listing


async def _revise(world: dict[str, Any], text: Any = TEXT, **head: Any) -> bool:
    """The link pass's revision of one memory holding `text` in the repository's code
    namespace, linked by `RENAMED`."""
    link = head.pop("link", RENAMED) | {"memory_id": "m1", "inputs_hash": "inputs"}
    memory = _head("m1", text, **{"namespace": "code"} | head)
    return await code_renames.revise("o", memory, [link], FILES, code_link_pass.PassResult())


def _read_back(world: dict[str, Any], link: dict) -> list[tuple[str, str]]:
    """(state, inputs hash) of the memory's live links as the link table reads once
    the rows written (`stored`) are merged over `link`: the newest version of each
    place, tombstones left out."""
    rows: dict[tuple[str, str], dict] = {}
    for a in [link | {"inputs_hash": "inputs"}, *world["stored"]]:
        place = (a["path"], a["qualified_name"])
        if place not in rows or a["version"] >= rows[place]["version"]:
            rows[place] = a
    live = [a for a in rows.values() if a.get("tombstoned_at") is None]
    return [(a["state"], a["inputs_hash"]) for a in live]


@pytest.mark.asyncio
async def test_the_link_pass_writes_the_edits_a_plan_offers(writer: dict) -> None:
    assert await _revise(writer, actor="human:alice", user_id="u1")
    (written,) = writer["written"]
    assert written["at"] == ("o", "code", "m1")
    assert written["value"] == "`fetch_rows` retries twice."
    # over the text it was planned for: refused once the memory moved on
    assert written["if_match"] == served_content_sha256(TEXT)
    # the audit row names the pipeline; the embedding is made for the memory's writer
    assert written["actor"] == code_renames.ACTOR
    assert (written["for"].org, written["for"].namespace) == ("o", "code")
    assert (written["for"].subject, written["for"].user_id) == ("alice", "u1")
    # `files` stay the row's own, which the write is conditional on with the text, and
    # the memory is linked as the revision leaves it: before the write, stored after
    assert (written["files"], written["if_match_files"]) == (None, [])
    assert writer["steps"] == ["link", "write", "insert"]
    (memory,) = writer["linked"]
    assert json.loads(memory["value"]) == "`fetch_rows` retries twice."
    assert memory["sha"] == served_content_sha256("`fetch_rows` retries twice.")
    assert memory["inputs"] != "inputs"
    (link,) = writer["stored"]
    assert (link["state"], link["inputs_hash"]) == ("fresh", memory["inputs"])


@pytest.mark.asyncio
@pytest.mark.parametrize("link", [EDITED, CARRIED])
async def test_a_changed_link_keeps_its_baseline_under_the_revised_text(
    writer: dict, link: dict
) -> None:
    """The text takes the new name and the link still says the code changed: made again
    from the new text it would read `fresh` against the code as it is now."""
    text = "`Reader.read_rows` retries twice."
    assert await _revise(writer, text, link=link | {"former": [_former(PATH, OLD)]})
    assert writer["written"][0]["value"] == "`Reader.fetch_rows` retries twice."
    (memory,) = writer["linked"]
    (kept,) = writer["stored"]
    assert (kept["path"], kept["qualified_name"]) == (PATH, NEW)
    assert (kept["state"], kept["changed_since"]) == ("changed", "c1")
    assert (kept["body_hash"], kept["checked_hash"]) == (link["body_hash"], link["checked_hash"])
    assert (kept["carried"], kept["inputs_hash"]) == (link["carried"], memory["inputs"])
    # one version above the row read: a recheck made since wins
    assert kept["version"] == link["version"] + 1 and kept["tombstoned_at"] is None
    # the baseline is still the text the memory was written against
    assert (kept["anchored_commit"], kept["anchored_name"]) == ("c0", OLD)
    # the text says where the link is now: nothing is relocated, nothing left to plan
    assert written_as(kept) == (PATH, NEW)
    assert kept["former"][0] | {"hash": "h1"} == {
        "path": PATH,
        "name": NEW,
        "hash": "h1",
        "baseline_commit": "c0",
        "baseline_path": PATH,
        "baseline_name": OLD,
    }
    revised_head = {"sha": "revised", "namespace": "code"}
    again = kept | {"inputs_hash": "inputs", "memory_id": "m1"}
    assert not await _revise(
        writer, "`Reader.fetch_rows` retries twice.", link=again, **revised_head
    )
    assert len(writer["written"]) == 1


@pytest.mark.asyncio
async def test_a_judgement_of_the_old_text_is_not_kept_under_the_revised_one(
    writer: dict,
) -> None:
    """The suggestion corrects the claim as it was and spells the old name: the kept
    link drops it and is due, so the `revise` policy reads the revised claim."""
    judged = EDITED | {"suggestion": "`Reader.read_rows` retries once.", "judged_hash": "h2"}
    judged |= {"policy_due": 0, "former": [_former(PATH, OLD)]}
    assert await _revise(writer, "`Reader.read_rows` retries twice.", link=judged)
    (kept,) = writer["stored"]
    assert (kept["state"], kept["suggestion"], kept["judged_hash"]) == ("changed", "", "")
    assert kept["policy_due"] == 1
    # one never judged keeps its mark as it was
    writer["stored"].clear()
    unjudged = EDITED | {"policy_due": 0, "former": [_former(PATH, OLD)]}
    assert await _revise(writer, "`Reader.read_rows` retries twice.", link=unjudged)
    assert [a["policy_due"] for a in writer["stored"]] == [0]


@pytest.mark.asyncio
async def test_a_changed_link_edited_where_it_is_stays_changed_beside_a_rename(
    writer: dict,
) -> None:
    edited = _link("src/io/writer.py", "src.io.writer::Writer::flush")
    edited |= {"state": "changed", "checked_hash": "h2", "memory_id": "m1", "inputs_hash": "inputs"}
    renamed = RENAMED | {"memory_id": "m1", "inputs_hash": "inputs"}
    writer["defs"] = [_d(PATH, NEW), _d("src/io/writer.py", "src.io.writer::Writer::flush")]
    head = _head("m1", "`read_rows` retries and `Writer.flush` runs.", namespace="code")
    assert await code_renames.revise(
        "o", head, [renamed, edited], FILES, code_link_pass.PassResult()
    )
    states = {a["qualified_name"]: (a["state"], a["former"]) for a in writer["stored"]}
    assert states == {NEW: ("fresh", []), "src.io.writer::Writer::flush": ("changed", [])}


@pytest.mark.asyncio
async def test_the_revision_swaps_a_gone_path_in_files(writer: dict) -> None:
    was, now = "src/io/reader.py", "src/io/read.py"
    link = _link(now, "src.io.read::Reader::get", was=(was, "src.io.reader::Reader::get"))
    writer["defs"], writer["gone"] = [_d(now, "src.io.read::Reader::get")], (was,)
    text = "`Reader.get` in `src/io/reader.py` retries."
    assert await _revise(writer, text, link=link, files=[was, "docs/io.md"])
    (written,) = writer["written"]
    assert written["value"] == "`Reader.get` in `src/io/read.py` retries."
    assert written["files"] == (now, "docs/io.md")
    # over the files the plan read: a write that changed them since is not overwritten
    assert written["if_match_files"] == [was, "docs/io.md"]
    # linked again from the text and the files it now holds
    assert writer["linked"][0]["files"] == [now, "docs/io.md"]


@pytest.mark.asyncio
async def test_the_revision_follows_a_definition_out_of_a_file_the_head_still_has(
    writer: dict,
) -> None:
    writer["defs"] = LEFT_DEFS
    text = "`test_unicode_logging` in `tornado/test/options_test.py` is slow."
    assert await _revise(writer, text, link=LEFT, files=[LEFT_WAS])
    (written,) = writer["written"]
    assert written["value"] == "`test_unicode_logging` in `tornado/test/log_test.py` is slow."
    assert (written["files"], written["if_match_files"]) == ((LEFT_NOW,), [LEFT_WAS])
    assert writer["linked"][0]["files"] == [LEFT_NOW]
    # the path named apart from the definition is left, with the memory
    writer["written"].clear()
    apart = "`test_unicode_logging` is slow; see tornado/test/options_test.py."
    assert not await _revise(writer, apart, link=LEFT, files=[LEFT_WAS])
    assert writer["written"] == []


@pytest.mark.asyncio
async def test_the_index_is_asked_for_every_name_written_as_code_however_short(
    writer: dict,
) -> None:
    """The linker reads no bare name under four characters. The plan asks the index for
    it all the same: `get` may be a definition the old file keeps."""
    text = "`get` and `test_unicode_logging` in `tornado/test/options_test.py` are slow."
    kept = _d(LEFT_WAS, "tornado.test.options_test::OptionsTest::get")
    writer["defs"] = [*LEFT_DEFS, kept]
    assert not await _revise(writer, text, link=LEFT, files=[LEFT_WAS])
    assert "get" in writer["names"]
    # a name the index has no definition for may be one of that file too
    writer["defs"] = LEFT_DEFS
    constant = text.replace("`get`", "`MAX_ROWS`")
    for unknown in (text, constant):
        assert not await _revise(writer, unknown, link=LEFT, files=[LEFT_WAS])
    assert "MAX_ROWS" in writer["names"] and writer["written"] == []
    # defined in another file only: the path follows the definition that left
    writer["defs"] = [*LEFT_DEFS, _d("tornado/web.py", "tornado.web::RequestHandler::get")]
    assert await _revise(writer, text, link=LEFT, files=[LEFT_WAS])
    assert writer["written"][0]["value"] == text.replace(LEFT_WAS, LEFT_NOW)


@pytest.mark.asyncio
async def test_the_link_pass_reads_a_backticked_cue_whatever_the_index_answers(
    writer: dict,
) -> None:
    """`v2` and `name` are asked of the index like any name written as code, and a
    definition that bears the word does not make the sentence one about code."""
    writer["defs"] = [
        *READ_DEFS,
        _d(FLAGS, "src.io.flags::v2"),
        _d(FLAGS, "src.io.flags::x"),
        _d(FLAGS, "src.io.flags::Flags::name"),
    ]
    writer["gone"] = (READ_WAS,)
    for word, text in (
        ("v2", "As of `v2`, `Reader.get` in `src/io/reader.py` retries twice."),
        ("x", "As of `v2.x`, `Reader.get` in `src/io/reader.py` retries."),
        ("name", "The `name` of `Reader.get` in `src/io/reader.py` is fixed."),
    ):
        assert not await _revise(writer, text, link=READ, files=[READ_WAS]), text
        assert word in writer["names"]
    assert writer["written"] == []
    # a dotted name of a definition is a name of code, cue or not
    text = "`Reader.get` in `src/io/reader.py` reads `Flags.name` first."
    assert await _revise(writer, text, link=READ, files=[READ_WAS])
    assert writer["written"][0]["value"] == text.replace(READ_WAS, READ_NOW)


@pytest.mark.asyncio
async def test_a_memory_naming_a_file_that_does_not_parse_keeps_its_text(writer: dict) -> None:
    """What the revised text links to is not known: written all the same, the queue
    would make every link again, and the one whose code changed would read `fresh`.
    Raised, so the memory stays due for the pass that parses the file."""
    writer["unparsed"] = [({"mid": "m1"}, PATH)]
    with pytest.raises(code_renames.code.ParseFailed, match=PATH):
        await _revise(writer, link=EDITED)
    assert writer["steps"] == ["link"] and writer["written"] == []
    assert _read_back(writer, EDITED) == [("changed", "inputs")]


@pytest.mark.asyncio
async def test_a_link_step_that_fails_raises_before_the_text_is_written(writer: dict) -> None:
    """The index or the mirror is read before the write, so a failure there leaves the
    memory as it was, due for the next pass."""
    writer["unlinkable"] = BackendUnavailableError("clickhouse is away")
    with pytest.raises(BackendUnavailableError):
        await _revise(writer, link=EDITED)
    assert writer["steps"] == ["link"] and writer["written"] == []
    assert _read_back(writer, EDITED) == [("changed", "inputs")]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "text",
    [
        "read_rows retries twice.",  # a word of the prose
        "`read_rows` was renamed last week.",  # a sentence about the name
        {"claim": TEXT},  # not one string
        "`Reader` wraps the socket.",  # names nothing old
    ],
)
async def test_a_text_its_plan_withholds_is_left_as_it_is(writer: dict, text: Any) -> None:
    assert not await _revise(writer, text)
    assert writer["written"] == []
    # a value that is not text is planned for nothing: the index is not read
    assert ("names" in writer) == isinstance(text, str)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "head",
    [
        {"pinned": 1},
        {"lock_mode": "read_only", "lock_until": None},
        {"verified_by": "human:alice", "verified_sha256": "s"},
        # a service account's attestation of this text would be left stale
        {"verified_by": "process:ci", "verified_sha256": "s"},
        {"sensitivity": "high"},
        {"status": "superseded"},
        # flagged against another memory: a revision would drop the flag on its side alone
        {"status": "conflicted"},
        {"tombstoned_at": "2031-01-01 00:00:00"},
    ],
)
async def test_a_memory_someone_stands_behind_or_no_read_serves_is_left(
    writer: dict, head: dict
) -> None:
    assert not await _revise(writer, **head)
    assert writer["written"] == []
    # an attestation of an earlier text binds nothing: the memory is revised
    assert await _revise(writer, verified_by="process:ci", verified_sha256="older")


@pytest.mark.asyncio
async def test_a_memory_of_another_namespace_keeps_its_text_and_stays_listed(writer: dict) -> None:
    """A `repo:` tag links a memory of any namespace to the repository and grants nothing:
    the new name is not written where the namespace's readers may hold no role on it."""
    _stored(writer, "m1", TEXT)  # held in `ns`, linked to `code` by its `repo:x` tag
    (head,), links = writer["heads"], writer["links"]
    assert head["namespace"] == "ns" and head["tags"] == ["repo:x"]
    assert not await code_renames.revise("o", head, links, FILES, code_link_pass.PassResult())
    # decided before the index is read
    assert writer["written"] == [] and "names" not in writer
    # a caller who may read the repository is still offered the edit
    (row,) = await code_renames.planned("o", "ns")
    assert row["edits"] == [{"start": 1, "end": 10, "old": "read_rows", "new": "fetch_rows"}]
    # the same memory held in the repository's code namespace is revised
    assert await code_renames.revise(
        "o", head | {"namespace": "code"}, links, FILES, code_link_pass.PassResult()
    )
    assert [w["at"] for w in writer["written"]] == [("o", "code", "m1")]


@pytest.mark.asyncio
async def test_a_repository_indexed_on_two_branches_keeps_its_memories_text(writer: dict) -> None:
    """Another branch may still define the old name, and the memory linked again from
    its revised text would no longer be served there."""
    writer["branches"] = ["code", "code-release"]
    assert not await _revise(writer)
    writer["branches"] = []  # the repository is no longer configured
    assert not await _revise(writer)
    assert writer["written"] == []


@pytest.mark.asyncio
async def test_links_made_from_an_earlier_text_revise_nothing(writer: dict) -> None:
    link = RENAMED | {"memory_id": "m1", "inputs_hash": "older"}
    assert not await code_renames.revise(
        "o", _head("m1", TEXT), [link], FILES, code_link_pass.PassResult()
    )
    # nor does a memory none of whose links moved
    assert not await _revise(writer, link=_link(PATH, NEW))
    assert writer["written"] == []


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "refusal",
    [
        HTTPException(status_code=409, detail={"code": "PRECONDITION_FAILED"}),
        HTTPException(status_code=423, detail={"code": "LOCKED"}),
        PreconditionFailedError("the memory changed"),
    ],
)
async def test_a_revision_the_write_refuses_leaves_the_text(
    writer: dict, refusal: Exception
) -> None:
    writer["refusal"] = refusal
    assert not await _revise(writer, link=EDITED)
    # the links made for the revised text are not written: those stored still hold
    assert writer["steps"] == ["link", "write"]
    assert _read_back(writer, EDITED) == [("changed", "inputs")]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "failure",
    [
        HTTPException(status_code=503),
        BackendUnavailableError("clickhouse is away"),
        # held for the memory's writer: the policy step leaves it due without an error
        ModelCallRefused("the writer's model calls are refused"),
    ],
)
async def test_a_revision_that_fails_raises_so_the_memory_stays_due(
    writer: dict, failure: Exception
) -> None:
    writer["refusal"] = failure
    with pytest.raises(type(failure)):
        await _revise(writer)
    # the head read back is not the revision: nothing is linked for a text not written
    assert writer["steps"] == ["link", "write", "read"] and writer["stored"] == []


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "failure",
    [BackendUnavailableError("the search document was not written"), RuntimeError("an edge")],
)
async def test_a_revision_that_fails_past_its_commit_is_linked_all_the_same(
    writer: dict, failure: Exception
) -> None:
    """The version row is in and a later step of the write fails (its search document,
    an edge, a stated relation). The text is the revision: raised with its links left
    to the queue, the one whose code changed would read `fresh`."""
    writer["fails_late"] = failure
    ctx = pass_context.begin("memory_code_links")
    try:
        assert await _revise(writer, link=EDITED)
    finally:
        pass_context.clear()
    assert writer["steps"] == ["link", "write", "read", "insert"]
    assert _read_back(writer, EDITED) == [("changed", writer["linked"][0]["inputs"])]
    # the pass counts the failed step
    assert ctx.count == 1 and ctx.failures[0][0] == "revise"


@pytest.mark.asyncio
async def test_a_revision_committed_with_its_publication_pending_is_written(writer: dict) -> None:
    """Under the Postgres authority the text is committed and the delivery worker
    publishes its rows: the memory is revised, not failed and not to be written again."""
    writer["refusal"] = PublicationPending()
    assert await _revise(writer, link=EDITED)
    # its links are written all the same: left to the queue, the changed one would
    # read `fresh`
    assert writer["steps"] == ["link", "write", "insert"]
    assert _read_back(writer, EDITED) == [("changed", writer["linked"][0]["inputs"])]


@pytest.mark.asyncio
async def test_a_revision_that_lost_the_keys_lock_raises_so_the_memory_stays_due(
    writer: dict,
) -> None:
    """Another conditional write held the key past the lock's wait. That is the write's
    409 too, and nothing about the memory forbids the revision."""
    with pytest.raises(PreconditionFailedError) as busy:
        async with key_write_lock.KeyWriteLocks(wait_s=0).hold("o", "code", "-", "-", "-", "k"):
            pass
    writer["refusal"] = busy.value
    with pytest.raises(key_write_lock.KeyBusy):
        await _revise(writer)
    assert writer["written"] == []
