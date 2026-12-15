"""`loom docs drafts`, `diff`, `publish`, `reject`, `protect` and `review-policy`: what
each sends and prints. A person's act needs a terminal and a yes before anything is sent;
publishing approves the text that was read; a draft id finds its document through the
saved listings or `--uri`; a server that does not support an act exits 2."""

from __future__ import annotations

import contextlib
import io
import json
from pathlib import Path
from typing import Any

import pytest
from loom._person_only import LIMIT_TEXT
from loom.cli_docs import CLI_TEXT
from loom.cli_docs_review import actor_label

from tests.unit.cli_commands import parsed, session_of
from tests.unit.cli_notes import NOTED, NOTES
from tests.unit.docs_cli import BASE_URL, ScriptedServer, Wire, docs, terminal, wiring
from tests.unit.test_cli_docs_stale import doc, mark, page

DRAFT = "3f2a9c1e-0000-4000-8000-000000000001"
OTHER = "77777777-0000-4000-8000-000000000002"
HASH = "d" * 64
URI = "runbooks/deploy.md"
ADDRESS = f"knowledge:team/{URI}"


@pytest.fixture
def wired(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> Wire:
    return wiring(monkeypatch, tmp_path)


def _fields(body: dict[str, Any]) -> dict[str, Any]:
    """A sent body without the identity every call of the session carries."""
    return {k: v for k, v in body.items() if k not in {"agent", "user_id", "session_id", "run_id"}}


def _draft(draft_id: str = DRAFT, state: str = "open", **more: Any) -> dict[str, Any]:
    return {
        "draft_id": draft_id,
        "namespace": "team",
        "source_uri": URI,
        "title": "Deploy",
        "author": "process:ci-bot",
        "author_kind": "agent",
        "session_id": "s1",
        "base_revision": 6,
        "content_sha256": HASH,
        "change_note": "waits for the health check​",
        "state": state,
        "note": "",
        "decided_by": "",
        "bytes": 40,
        "created_at": "2026-12-01T10:00:00",
        "updated_at": "2026-12-01T10:00:00",
        **more,
    }


def _review() -> dict[str, Any]:
    return {
        "clears_marks": [{"mark_id": "m1", "section": "Deploy > Wait", "cause": "code"}],
        "after_draft_marks": [{"mark_id": "m2", "section": "Deploy > Rollback", "cause": "code"}],
        "outdates": [
            {"draft_id": OTHER, "author": "human:bo", "author_kind": "person", "age_s": 60}
        ],
        "synced_from": "",
        "live_revision": 6,
        "published_author": "human:dana",
        "published_author_kind": "person",
    }


def _get(**draft: Any) -> dict[str, Any]:
    """knowledge.get with `draft_id`: the published text, and the draft with its text and
    review."""
    return {
        "found": True,
        "revision": 6,
        "content": "# Deploy\nRun it.\n",
        "draft": _draft(content="# Deploy\nRun it​ after the check.\n", review=_review()) | draft,
    }


def _listed() -> dict[str, Any]:
    """knowledge.list with has_open_draft: the document's row and its drafts."""
    row = doc(URI) | {"open_drafts": [{"draft_id": DRAFT, "bytes_delta": 312}]}
    ended = _draft(OTHER, "rejected", decided_by="human:dana", note="the limit is 5")
    return page(row, drafts=[_draft(), ended])


def test_drafts_lists_outdated_ones(
    wired: Wire, capsys: pytest.CaptureFixture[str], tmp_path: Path
) -> None:
    """Fails when an open draft's line misses its author, base, size change or escaped
    note, the drafts decided in the last 30 days are not listed apart, or the numbered
    rows are not saved for `--row`."""
    server = wired(ScriptedServer(knowledge_list=[_listed()]))
    code, out, _ = docs(capsys, "drafts", "--namespace", "team")
    assert code == 0
    assert server.sent("knowledge.list")[0]["has_open_draft"] is True
    lines = out.splitlines()
    assert lines[0].startswith(f"[1] {URI}  3f2a9c1e by ci-bot (agent), ")
    assert lines[0].endswith(', base revision 6, +312 bytes: "waits for the health check⟨U+200B⟩"')
    assert lines[1:] == [
        CLI_TEXT["cli.review.decided_header"],
        f"77777777 {URI}: rejected by human:dana: the limit is 5",
    ]
    saved = json.loads((tmp_path / "docs-drafts.json").read_text())
    assert saved["rows"] == [
        {
            "row": 1,
            "namespace": "team",
            "source_uri": URI,
            "draft_id": DRAFT,
            "content_sha256": HASH,
        }
    ]


def test_drafts_with_none_waiting_is_done(wired: Wire, capsys: pytest.CaptureFixture[str]) -> None:
    """Fails when a namespace with no draft exits other than 0, as `stale` with nothing
    stale does: a script under `set -e` would stop on a healthy namespace."""
    wired(ScriptedServer(knowledge_list=[page()]))
    code, out, _ = docs(capsys, "drafts", "--namespace", "team")
    assert (code, out) == (0, CLI_TEXT["cli.review.none"] + "\n")


@pytest.mark.parametrize("cmd", ["publish", "reject"])
def test_publish_and_reject_need_a_terminal(
    wired: Wire, capsys: pytest.CaptureFixture[str], cmd: str
) -> None:
    """Fails when a person's decision is read or sent without a terminal, or exits other
    than 2."""
    server = wired(ScriptedServer())
    code, out, err = docs(
        capsys, cmd, DRAFT, "--uri", ADDRESS, "--note", "no", "--namespace", "team"
    )
    assert (code, out) == (2, "")
    assert err == CLI_TEXT["cli.no_terminal"].format(cmd=f"loom docs {cmd}") + "\n"
    assert server.bodies == {}


def test_publish_sends_the_hash_it_read(
    wired: Wire, capsys: pytest.CaptureFixture[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fails when publishing does not show the diff stat and the review lines before it
    asks, or approves anything but the content_sha256 of the draft read, or names no
    terminal as its channel."""
    shown = terminal(monkeypatch, "y")
    server = wired(
        ScriptedServer(
            knowledge_get=[_get()],
            knowledge_draft_decide=[
                {"outcome": "published", "revision": 7, "draft": _published(7)}
            ],
        )
    )
    code, out, _ = docs(capsys, "publish", DRAFT, "--uri", ADDRESS, "--note", "checked")
    assert code == 0
    assert _fields(server.sent("knowledge.get")[0]) == {
        "org": "acme",
        "namespace": "team",
        "source_uri": URI,
        "draft_id": DRAFT,
    }
    (body,) = server.sent("knowledge.draft_decide")
    assert _fields(body) == {
        "org": "acme",
        "namespace": "team",
        "source_uri": URI,
        "draft_id": DRAFT,
        "decision": "publish",
        "approved_sha256": HASH,
        "note": "checked",
        "client_channel": "cli",
    }
    assert shown == [f"Publish draft 3f2a9c1e of {URI} as revision 7? [y/N] "]
    assert "1 line added, 1 line removed" in out
    assert "Publishing clears:\n  Deploy > Wait\n" in out
    assert "Opened after this draft; publishing does not address it:\n  Deploy > Rollback\n" in out
    assert "Publishing outdates the open drafts 77777777 (bo (person))" in out
    assert "This draft adds 1 character that does not display" in out
    assert out.endswith(f"published draft 3f2a9c1e of {URI} as revision 7\n")


def _published(revision: int, **more: Any) -> dict[str, Any]:
    """A knowledge.draft_decide answer's draft, published as `revision`."""
    return _draft(state="published", published_revision=revision, **more)


@pytest.mark.parametrize(
    ("over", "review", "revision", "prompt", "done"),
    [
        (
            {},
            {"writes_revision": False, "live_revision": 6},
            6,
            f"Publish the links of draft 3f2a9c1e of {URI}, keeping revision 6? [y/N] ",
            f"published the links of draft 3f2a9c1e of {URI}; revision 6 stays live",
        ),
        (
            {"base_revision": 0, "replaces": ["old.md"]},
            {"live_revision": 0},
            3,
            f"Publish draft 3f2a9c1e, creating {URI}? [y/N] ",
            f"published draft 3f2a9c1e of {URI} as revision 3",
        ),
        (
            {},
            {"live_revision": 6},
            6,
            f"Publish draft 3f2a9c1e of {URI} as revision 7? [y/N] ",
            f"published the links of draft 3f2a9c1e of {URI}; revision 6 stays live",
        ),
    ],
)
def test_publish_names_no_revision_it_does_not_write(
    wired: Wire,
    capsys: pytest.CaptureFixture[str],
    monkeypatch: pytest.MonkeyPatch,
    over: dict[str, Any],
    review: dict[str, Any],
    revision: int,
    prompt: str,
    done: str,
) -> None:
    """Fails when the person confirms a revision that never exists: a draft whose links
    alone publishing applies keeps the live revision, and a new document's draft lands
    past any document deleted at its address, so its prompt names no revision. Fails
    too when the line after the publish says what the review read before it said
    publishing would do, not what the publish answer says it did."""
    shown = terminal(monkeypatch, "y")
    draft = _draft(review=_review() | review, **over)
    answer = {"outcome": "published", "revision": revision, "draft": _published(revision, **over)}
    wired(
        ScriptedServer(knowledge_get=[_get() | {"draft": draft}], knowledge_draft_decide=[answer])
    )
    code, out, _ = docs(capsys, "publish", DRAFT, "--uri", ADDRESS)
    assert code == 0
    assert shown == [prompt]
    assert out.endswith(done + "\n")


def test_the_stat_counts_markdown_lines_that_look_like_diff_headers(
    wired: Wire, capsys: pytest.CaptureFixture[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fails when a removed `---` line (frontmatter, a thematic break) or an added line
    starting `++` drops out of the counts the person approves against."""
    terminal(monkeypatch, "n")
    published = "---\ntitle: Deploy\n---\n# Deploy\n"
    edited = _draft(content="title: Deploy\n# Deploy\n++ more\n", review=_review())
    wired(ScriptedServer(knowledge_get=[_get() | {"content": published, "draft": edited}]))
    code, out, _ = docs(capsys, "publish", DRAFT, "--uri", ADDRESS)
    assert code == 1 and "1 line added, 2 lines removed" in out


def test_a_no_sends_nothing_and_an_outdated_draft_is_not_published(
    wired: Wire, capsys: pytest.CaptureFixture[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    terminal(monkeypatch, "n")
    server = wired(ScriptedServer(knowledge_get=[_get(), _get(state="outdated")]))
    assert docs(capsys, "publish", DRAFT, "--uri", ADDRESS)[0] == 1
    code, _, err = docs(capsys, "publish", DRAFT, "--uri", ADDRESS)
    assert code == 2 and "draft 3f2a9c1e is outdated" in err
    assert server.sent("knowledge.draft_decide") == []


def test_reject_sends_the_note_from_a_listed_row(
    wired: Wire, capsys: pytest.CaptureFixture[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    terminal(monkeypatch, "y")
    server = wired(
        ScriptedServer(
            knowledge_list=[_listed()],
            knowledge_get=[_get()],
            knowledge_draft_decide=[{"outcome": "rejected", "revision": 6, "draft": _draft()}],
        )
    )
    docs(capsys, "drafts", "--namespace", "team")
    code, out, _ = docs(capsys, "reject", "--row", "1", "--note", "the limit is 5")
    assert code == 0 and out.endswith(f"rejected draft 3f2a9c1e of {URI}\n")
    (body,) = server.sent("knowledge.draft_decide")
    assert (body["decision"], body["note"], body["draft_id"]) == ("reject", "the limit is 5", DRAFT)


def test_diff_finds_the_document_from_the_stale_listing_or_asks_for_uri(
    wired: Wire, capsys: pytest.CaptureFixture[str]
) -> None:
    """Fails when the stale listing's draft line is not the command that runs, a draft id
    it named does not find its document, or an id no listing holds is guessed instead of
    asking for --uri."""
    waiting = {"draft_id": DRAFT, "author": "process:ci-bot", "author_kind": "agent", "age_s": 7300}
    row = doc(URI, mark("Wait")) | {"open_drafts": [waiting]}
    server = wired(ScriptedServer(knowledge_list=[page(row)], knowledge_get=[_get()]))
    code, out, _ = docs(capsys, "stale", "--namespace", "team")
    assert code == 0
    waiting_line = f"draft waiting (ci-bot (agent), 2 h): loom docs diff {DRAFT} --uri {ADDRESS}"
    assert f"   {waiting_line} --org acme\n" in out
    code, out, _ = docs(capsys, "diff", DRAFT)
    assert code == 0
    assert server.sent("knowledge.get")[0]["source_uri"] == URI
    assert "--- revision 6 (dana (person))\n+++ draft 3f2a9c1e (ci-bot (agent))\n" in out
    assert "+Run it⟨U+200B⟩ after the check." in out
    code, _, err = docs(capsys, "diff", OTHER)
    assert (code, err) == (2, "loom docs diff: name the document with --uri\n")


def test_a_new_documents_draft_says_what_it_creates_and_replaces(
    wired: Wire, capsys: pytest.CaptureFixture[str]
) -> None:
    """Fails when a draft at an address no document holds reads as an edit of revision 0:
    its listing line, the diff's header and the review lines must say it creates the
    document and name what publishing marks replaced, and one the reader cannot replace,
    named as the draft names it, which refuses the publish."""
    new = "runbooks/deploy-v2.md"
    held = _draft(source_uri=new, base_revision=0, replaces=[URI, "knowledge:ops/old.md"])
    review = _review() | {
        "clears_marks": [],
        "after_draft_marks": [],
        "outdates": [],
        "live_revision": 0,
        "published_author": "",
        "replaces": [
            {"readable": True, "namespace": "team", "source_uri": URI, "title": "Deploy"},
            {"readable": True, "namespace": "ops", "source_uri": "old.md", "title": ""},
            {"readable": False, "namespace": "hr", "source_uri": "pay.md", "title": ""},
        ],
    }
    read = {"found": False, "draft": held | {"content": "# Deploy v2\n", "review": review}}
    wired(ScriptedServer(knowledge_list=[page(drafts=[held])], knowledge_get=[read]))
    code, out, _ = docs(capsys, "drafts", "--namespace", "team")
    assert code == 0
    assert out.splitlines()[0].endswith(
        f", a new document replacing {URI}, knowledge:ops/old.md, 40 bytes: "
        '"waits for the health check⟨U+200B⟩"'
    )
    code, out, _ = docs(capsys, "diff", "--row", "1")
    assert code == 0
    assert "A new document; written " in out
    assert f"Publishing creates {new}\n" in out
    assert (
        f"Publishing marks replaced:\n  {URI}\n  knowledge:ops/old.md\n"
        "  knowledge:hr/pay.md: you cannot replace it, so publishing is refused\n"
    ) in out
    assert "--- no published document\n+++ draft 3f2a9c1e (ci-bot (agent))\n" in out


def test_the_diff_names_the_sources_publishing_records(
    wired: Wire, capsys: pytest.CaptureFixture[str]
) -> None:
    """A draft that names sources, its text the live one: the review lines name each
    source at the revision it names and what changed since, and one the reader cannot
    read, which refuses the publish. Fails when a draft held for its links alone reads as
    publishing nothing."""
    sources = [
        {
            "readable": True,
            "state": "live",
            "namespace": "team",
            "source_uri": "a.md",
            "revision": 2,
        },
        {
            "readable": True,
            "state": "revised",
            "namespace": "ops",
            "source_uri": "b.md",
            "revision": 1,
            "revision_now": 3,
        },
        {
            "readable": True,
            "state": "deleted",
            "namespace": "team",
            "source_uri": "c.md",
            "revision": 4,
            "revision_now": 4,
        },
        {"readable": False, "state": "live"},
    ]
    review = _review() | {"outdates": [], "derived_from": sources}
    read = {"found": True, "revision": 6, "content": "# Deploy\n"}
    read |= {"draft": _draft(content="# Deploy\n", review=review)}
    wired(ScriptedServer(knowledge_get=[read]))
    code, out, _ = docs(capsys, "diff", DRAFT, "--uri", ADDRESS)
    assert code == 0
    assert (
        "Publishing records it built from:\n"
        "  a.md at revision 2\n"
        "  knowledge:ops/b.md at revision 1, since revised to 3\n"
        "  c.md at revision 4, since deleted\n"
        "  a source you cannot read or record: publishing is refused\n"
    ) in out


def test_the_diff_names_the_links_publishing_ends(
    wired: Wire, capsys: pytest.CaptureFixture[str]
) -> None:
    """Fails when a draft whose `replaces` or `derived_from` leaves out links the document
    holds reads as one that ends none: the person must see each document publishing
    stops marking replaced and each source it stops recording, an unreadable one
    without its address."""
    unreplaced = [
        {"readable": True, "declared_by": "field", "namespace": "team", "source_uri": "b.md"},
        {"readable": False, "declared_by": "field"},
    ]
    dropped = [
        {
            "readable": True,
            "state": "live",
            "namespace": "ops",
            "source_uri": "s.md",
            "revision": 2,
        },
        {"readable": False, "state": "live"},
    ]
    review = _review() | {"ends_replaces": unreplaced, "ends_derived_from": dropped}
    read = {"found": True, "revision": 6, "content": "# Deploy\n"}
    read |= {"draft": _draft(content="# Deploy\n", review=review)}
    wired(ScriptedServer(knowledge_get=[read]))
    code, out, _ = docs(capsys, "diff", DRAFT, "--uri", ADDRESS)
    assert code == 0
    assert (
        "Publishing no longer marks replaced:\n"
        "  b.md\n"
        "  a document you cannot read\n"
        "Publishing no longer records it built from:\n"
        "  knowledge:ops/s.md at revision 2\n"
        "  a document you cannot read\n"
    ) in out


def test_older_server_exits_2(
    wired: Wire, capsys: pytest.CaptureFixture[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fails when a server without knowledge.draft_decide reads as a published draft."""
    terminal(monkeypatch, "y")
    wired(ScriptedServer(knowledge_get=[_get()]))
    code, out, err = docs(capsys, "publish", DRAFT, "--uri", ADDRESS)
    assert code == 2 and "published draft" not in out and err


def test_protect_prints_the_limit_and_children_without(
    wired: Wire, capsys: pytest.CaptureFixture[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fails when protecting a collection's prefix does not print the limit of what Loom
    tells apart, replaces the stored prefixes instead of adding to them, or does not name
    the collections inside it that lack the rule."""
    shown = terminal(monkeypatch, "y")
    stored = {"found": True, "document_rules": {"protected_prefixes": [{"prefix": "adr/"}]}}
    server = wired(
        ScriptedServer(
            namespace_get=[stored],
            collection_document_rules_set=[{"children_without": ["col-arch/api"]}],
        )
    )
    code, out, _ = docs(capsys, "protect", "--prefix", "rfc/", "--namespace", "col-arch")
    assert code == 0
    assert out.splitlines()[0] == LIMIT_TEXT
    (body,) = server.sent("collection.document_rules_set")
    assert _fields(body) == {
        "org": "acme",
        "namespace": "col-arch",
        "protected_prefixes": ["adr/", "rfc/"],
        "client_channel": "cli",
    }
    what = "every document of col-arch under 'rfc/', now and later"
    assert shown == [f"Protect {what}? [y/N] "]
    assert out.endswith(
        f"protected {what}\ncollections inside col-arch without this rule: col-arch/api\n"
    )


def test_the_notes_of_a_set_rule_follow_the_children_without(
    wired: Wire, capsys: pytest.CaptureFixture[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fails when the server's notes on a rule it set print between the line of what was
    set and the collections inside that lack the rule, instead of after the output."""
    terminal(monkeypatch, "y")
    answer = {"children_without": ["col-arch/api"], **NOTED}
    wired(
        ScriptedServer(
            namespace_get=[{"found": True, "document_rules": {}}],
            collection_document_rules_set=[answer],
        )
    )
    both = io.StringIO()
    with contextlib.redirect_stdout(both), contextlib.redirect_stderr(both):
        code = docs(capsys, "protect", "--prefix", "rfc/", "--namespace", "col-arch")[0]
    assert code == 0
    assert both.getvalue().endswith(
        "protected every document of col-arch under 'rfc/', now and later\n"
        f"collections inside col-arch without this rule: col-arch/api\n{NOTES}"
    )


@pytest.mark.parametrize(
    "argv",
    [
        ["protect", "--prefix", "rfc/", "--namespace", "tema"],
        ["unprotect", "--prefix", "rfc/", "--namespace", "tema"],
        ["review-policy", "agent_drafts", "--apply", "--namespace", "tema"],
    ],
)
def test_rules_of_an_unregistered_namespace_are_refused_before_anything_is_asked(
    wired: Wire,
    capsys: pytest.CaptureFixture[str],
    monkeypatch: pytest.MonkeyPatch,
    argv: list[str],
) -> None:
    """Fails when a mistyped namespace is asked about or sent a namespace.register, which
    would create it and make the caller its admin."""
    shown = terminal(monkeypatch, "y")
    server = wired(ScriptedServer(namespace_get=[{"found": False, "namespace": "tema"}]))
    code, _, err = docs(capsys, *argv)
    assert (code, shown) == (2, [])
    assert err.endswith(f"loom docs {argv[0]}: tema: no such namespace or collection\n")
    assert server.sent("namespace.register") == []


def test_review_policy_prints_then_applies_with_the_stored_owner_and_tags(
    wired: Wire, capsys: pytest.CaptureFixture[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fails when the preview sends anything, or the register that sets the policy drops
    the namespace's owner or tags (namespace.register replaces the tags whole)."""
    tags = ["billing", "traffic_class:interactive"]
    stored = {
        "found": True,
        "owner_email": "dana@example.com",
        "tags": tags,
        "document_rules": {"document_review": "off"},
    }
    registered = {"document_rules": {"document_review": "agent_drafts"}}
    server = wired(ScriptedServer(namespace_get=[stored, stored], namespace_register=[registered]))
    code, out, _ = docs(capsys, "review-policy", "agent_drafts", "--namespace", "team")
    assert code == 0 and "nothing was changed" in out and server.sent("namespace.register") == []
    terminal(monkeypatch, "y")
    code, out, _ = docs(capsys, "review-policy", "agent_drafts", "--apply", "--namespace", "team")
    assert code == 0 and out.endswith("team: document review is now agent_drafts\n")
    (body,) = server.sent("namespace.register")
    assert _fields(body) == {
        "org": "acme",
        "namespace": "team",
        "owner_email": "dana@example.com",
        "tags": tags,
        "document_review": "agent_drafts",
    }


def test_the_printed_commands_carry_the_session_options(
    wired: Wire, capsys: pytest.CaptureFixture[str]
) -> None:
    """Fails when the diff command of a stale row's draft or the command that sets a
    previewed policy leaves out the `--org` and `--server` the run was given: run as
    printed, it reads or sets a namespace of the default session's server and org."""
    waiting = {"draft_id": DRAFT, "author": "process:ci-bot", "author_kind": "agent", "age_s": 60}
    wired(
        ScriptedServer(knowledge_list=[page(doc(URI, mark("Wait")) | {"open_drafts": [waiting]})])
    )
    code, out, _ = docs(capsys, "stale", "--namespace", "team", "--server", BASE_URL)
    diff = next(text for text in out.splitlines() if "draft waiting" in text).partition(": ")[2]
    assert code == 0 and session_of(diff) == ("acme", BASE_URL, None)
    assert (parsed(diff).draft_id, parsed(diff).uri) == (DRAFT, ADDRESS)
    stored = {"found": True, "document_rules": {"document_review": "off"}}
    wired(ScriptedServer(namespace_get=[stored]))
    argv = ("review-policy", "agent_drafts", "--namespace", "team", "--server", BASE_URL)
    code, out, _ = docs(capsys, *argv)
    apply = out.strip().rpartition("to set it, run ")[2]
    assert code == 0 and session_of(apply) == ("acme", BASE_URL, None)
    assert parsed(apply).apply is True


def test_review_policy_preview_names_the_children_without_agent_drafts(
    wired: Wire, capsys: pytest.CaptureFixture[str]
) -> None:
    """Fails when the preview of Agent drafts on a collection does not name, nearest
    first, the collections below it that hold them off, or names one that holds them or
    sits elsewhere."""
    stored = {"found": True, "document_rules": {"document_review": "off"}}
    on = {"document_review": "agent_drafts"}
    rows = [
        {"namespace": "col-arch", "parent": "team", "document_rules": None},
        {"namespace": "col-api-v1", "parent": "col-api", "document_rules": None},
        {"namespace": "col-web", "parent": "col-arch", "document_rules": on},
        {"namespace": "col-api", "parent": "col-arch", "document_rules": None},
        {"namespace": "col-other", "parent": "team", "document_rules": None},
    ]
    server = wired(
        ScriptedServer(
            namespace_get=[stored],
            collection_list=[
                {"collections": rows[:3], "next_cursor": "c2"},
                {"collections": rows[3:]},
            ],
        )
    )
    code, out, _ = docs(capsys, "review-policy", "agent_drafts", "--namespace", "col-arch")
    assert code == 0 and server.sent("collection.list")[1]["cursor"] == "c2"
    assert "collections inside col-arch without this rule: col-api, col-api-v1\n" in out


def test_publish_under_json_prints_the_answer_alone_on_stdout(
    wired: Wire, capsys: pytest.CaptureFixture[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fails when `--json` prints prose on standard output or leaves the answer out."""
    terminal(monkeypatch, "y")
    answer = {"outcome": "published", "revision": 7, "draft": _published(7)}
    wired(ScriptedServer(knowledge_get=[_get()], knowledge_draft_decide=[answer]))
    code, out, err = docs(capsys, "publish", DRAFT, "--uri", ADDRESS, "--json")
    assert code == 0 and json.loads(out) == answer
    assert "1 line added, 1 line removed" in err and "Publishing clears:" in err


def test_diff_with_uri_finds_a_short_id_among_the_documents_drafts(
    wired: Wire, capsys: pytest.CaptureFixture[str]
) -> None:
    """Fails when `--uri` sends a draft id's first characters as the id, guesses among
    several drafts it starts, or prints what publishing does for a decided draft."""
    listed = {"found": True, "drafts": [_draft(), _draft(OTHER, "rejected")]}
    near = _draft("3f2a0000-0000-4000-8000-000000000003")
    decided = _get(state="rejected", note="the limit is 5")
    server = wired(
        ScriptedServer(knowledge_get=[listed, decided, {"found": True, "drafts": [_draft(), near]}])
    )
    code, out, _ = docs(capsys, "diff", "3f2a9c1e", "--uri", ADDRESS)
    assert code == 0
    first, second = server.sent("knowledge.get")
    assert "draft_id" not in first and second["draft_id"] == DRAFT
    assert "This draft is rejected: the limit is 5\n" in out and "Publishing" not in out
    code, _, err = docs(capsys, "diff", "3f2a", "--uri", ADDRESS)
    assert code == 2 and "3f2a starts more than one draft id of knowledge:team/" in err


@pytest.mark.parametrize(
    ("draft_id", "unread"),
    [
        (DRAFT, {"found": True, "content": "x", "draft": None}),
        ("3f2a9c1e", {"found": True, "content": "x", "drafts": None}),
    ],
)
def test_a_failed_drafts_read_prints_its_note_before_the_missing_draft_line(
    wired: Wire, capsys: pytest.CaptureFixture[str], draft_id: str, unread: dict[str, Any]
) -> None:
    """Fails when a drafts read the server could not make, of the draft or of the
    document's drafts a short id is matched against, reads only as no such draft, without
    the note that says the drafts were not read."""
    wired(ScriptedServer(knowledge_get=[unread | {"degraded": ["drafts_unread"]}]))
    code, out, err = docs(capsys, "diff", draft_id, "--uri", ADDRESS)
    assert (code, out) == (2, "")
    missing = f"loom docs diff: {draft_id[:8]}: no such draft of {ADDRESS}, or you cannot read it"
    assert err == f"degraded: drafts_unread\n{missing}\n"


def test_a_decision_prints_the_notes_of_the_read_it_showed_and_of_its_answer(
    wired: Wire, capsys: pytest.CaptureFixture[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fails when a decision leaves out the notes of the draft read the person decided
    on, or under `--json` prints on standard error the notes its answer there carries."""
    terminal(monkeypatch, "y", "y")
    answer = {"outcome": "rejected", "revision": 6, "draft": _draft(), "degraded": ["zz_decide"]}
    wired(ScriptedServer(knowledge_get=[_get() | NOTED] * 2, knowledge_draft_decide=[answer] * 2))
    argv = ("reject", DRAFT, "--uri", ADDRESS, "--note", "no")
    code, _, err = docs(capsys, *argv)
    assert (code, err) == (0, NOTES + "degraded: zz_decide\n")
    code, out, err = docs(capsys, *argv, "--json")
    assert (code, json.loads(out), err) == (0, answer, NOTES)


def test_an_end_user_author_is_labelled_without_either_kind() -> None:
    """Fails when an end user's `human:user:<id>` keeps its `user:` kind in a label."""
    assert actor_label("human:user:u-42", "person") == "u-42 (person)"
    assert actor_label("process:ci-bot", "agent") == "ci-bot (agent)"
